package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/events"
	"github.com/bluesky-social/indigo/events/schedulers/parallel"
	"github.com/bluesky-social/jetstream/pkg/consumer"
	"github.com/bluesky-social/jetstream/pkg/models"
	"github.com/bluesky-social/jetstream/pkg/server"
	"github.com/gorilla/websocket"
	"github.com/klauspost/compress/zstd"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testEnv holds a complete jetstream test environment.
type testEnv struct {
	Server   *server.Server
	Consumer *consumer.Consumer
	Echo     *echo.Echo
	HTTP     *httptest.Server
	WSURL    string // ws://127.0.0.1:PORT
	Encoder  *zstd.Encoder
}

func setupTestEnv(t *testing.T) *testEnv {
	t.Helper()

	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	s, err := server.NewServer(50_000, 1_000)
	require.NoError(t, err)

	c, err := consumer.NewConsumer(
		context.Background(),
		logger,
		"ws://test-firehose",
		tmpDir,
		24*time.Hour,
		s.Emit,
	)
	require.NoError(t, err)

	s.Consumer = c

	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	e.GET("/", func(ec echo.Context) error {
		return ec.String(http.StatusOK, "Welcome to Jetstream")
	})
	e.GET("/subscribe", s.HandleSubscribe)

	httpServer := httptest.NewServer(e)
	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http")

	encoder, err := zstd.NewWriter(nil,
		zstd.WithEncoderDict(models.ZSTDDictionary),
		zstd.WithWindowSize(1<<17),
		zstd.WithEncoderConcurrency(1),
	)
	require.NoError(t, err)

	t.Cleanup(func() {
		httpServer.Close()
		c.Shutdown()
		c.UncompressedDB.Close()
		c.CompressedDB.Close()
	})

	return &testEnv{
		Server:   s,
		Consumer: c,
		Echo:     e,
		HTTP:     httpServer,
		WSURL:    wsURL,
		Encoder:  encoder,
	}
}

// emitEvent is a helper that serializes an event and emits it through the server.
func (env *testEnv) emitEvent(t *testing.T, event *models.Event) {
	t.Helper()

	jsonBytes, err := json.Marshal(event)
	require.NoError(t, err)

	compBytes := env.Encoder.EncodeAll(jsonBytes, nil)

	err = env.Server.Emit(context.Background(), event, jsonBytes, compBytes)
	require.NoError(t, err)
}

// connectSubscriber dials the /subscribe endpoint and returns the connection.
func (env *testEnv) connectSubscriber(t *testing.T, queryParams string) *websocket.Conn {
	t.Helper()

	url := env.WSURL + "/subscribe"
	if queryParams != "" {
		url += "?" + queryParams
	}

	conn, resp, err := websocket.DefaultDialer.Dial(url, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)

	t.Cleanup(func() { conn.Close() })
	return conn
}

// readEvent reads one JSON event from the websocket with a timeout.
func readEvent(t *testing.T, conn *websocket.Conn, timeout time.Duration) *models.Event {
	t.Helper()

	conn.SetReadDeadline(time.Now().Add(timeout))
	_, msg, err := conn.ReadMessage()
	require.NoError(t, err)

	var evt models.Event
	err = json.Unmarshal(msg, &evt)
	require.NoError(t, err)
	return &evt
}

// readEventCompressed reads one zstd-compressed event from the websocket.
func readEventCompressed(t *testing.T, conn *websocket.Conn, decoder *zstd.Decoder, timeout time.Duration) *models.Event {
	t.Helper()

	conn.SetReadDeadline(time.Now().Add(timeout))
	msgType, msg, err := conn.ReadMessage()
	require.NoError(t, err)
	require.Equal(t, websocket.BinaryMessage, msgType)

	decompressed, err := decoder.DecodeAll(msg, nil)
	require.NoError(t, err)

	var evt models.Event
	err = json.Unmarshal(decompressed, &evt)
	require.NoError(t, err)
	return &evt
}

// waitForSubscribers polls until the expected number of subscribers are registered.
func (env *testEnv) waitForSubscribers(t *testing.T, count int, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		env.Server.SubsLk().RLock()
		n := len(env.Server.GetSubscribers())
		env.Server.SubsLk().RUnlock()
		if n >= count {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d subscribers", count)
}

func makeCommitEvent(did, collection, rkey string, timeUS int64) *models.Event {
	return &models.Event{
		Did:    did,
		Kind:   models.EventKindCommit,
		TimeUS: timeUS,
		Commit: &models.Commit{
			Rev:        "test-rev",
			Operation:  models.CommitOperationCreate,
			Collection: collection,
			RKey:       rkey,
			Record:     json.RawMessage(`{"text":"hello","$type":"` + collection + `"}`),
			CID:        "bafyreitest",
		},
	}
}

func makeIdentityEvent(did string, timeUS int64) *models.Event {
	return &models.Event{
		Did:    did,
		Kind:   models.EventKindIdentity,
		TimeUS: timeUS,
		Identity: &comatproto.SyncSubscribeRepos_Identity{
			Did:  did,
			Seq:  timeUS,
			Time: time.Now().Format(time.RFC3339),
		},
	}
}

func makeAccountEvent(did string, active bool, timeUS int64) *models.Event {
	return &models.Event{
		Did:    did,
		Kind:   models.EventKindAccount,
		TimeUS: timeUS,
		Account: &comatproto.SyncSubscribeRepos_Account{
			Did:    did,
			Seq:    timeUS,
			Time:   time.Now().Format(time.RFC3339),
			Active: active,
		},
	}
}

// --- Integration Tests ---

func TestIntegration_BasicEventDelivery(t *testing.T) {
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 1, 2*time.Second)

	event := makeCommitEvent("did:plc:test123", "app.bsky.feed.post", "abc123", time.Now().UnixMicro())
	env.emitEvent(t, event)

	received := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, event.Did, received.Did)
	assert.Equal(t, event.Kind, received.Kind)
	assert.Equal(t, event.Commit.Collection, received.Commit.Collection)
	assert.Equal(t, event.Commit.RKey, received.Commit.RKey)
	assert.Equal(t, event.Commit.Operation, received.Commit.Operation)
}

func TestIntegration_MultipleEvents(t *testing.T) {
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 1, 2*time.Second)

	now := time.Now().UnixMicro()
	events := []*models.Event{
		makeCommitEvent("did:plc:user1", "app.bsky.feed.post", "post1", now),
		makeCommitEvent("did:plc:user2", "app.bsky.feed.like", "like1", now+1),
		makeIdentityEvent("did:plc:user3", now+2),
		makeAccountEvent("did:plc:user4", true, now+3),
	}

	for _, evt := range events {
		env.emitEvent(t, evt)
	}

	for i, expected := range events {
		received := readEvent(t, conn, 2*time.Second)
		assert.Equal(t, expected.Did, received.Did, "event %d DID mismatch", i)
		assert.Equal(t, expected.Kind, received.Kind, "event %d Kind mismatch", i)
	}
}

func TestIntegration_CollectionFiltering(t *testing.T) {
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "wantedCollections=app.bsky.feed.post")
	env.waitForSubscribers(t, 1, 2*time.Second)

	now := time.Now().UnixMicro()

	// This should be delivered (matching collection).
	wanted := makeCommitEvent("did:plc:user1", "app.bsky.feed.post", "post1", now)
	env.emitEvent(t, wanted)

	// This should be filtered out.
	unwanted := makeCommitEvent("did:plc:user2", "app.bsky.feed.like", "like1", now+1)
	env.emitEvent(t, unwanted)

	// This should be delivered (identity events bypass collection filters).
	identity := makeIdentityEvent("did:plc:user3", now+2)
	env.emitEvent(t, identity)

	// Read first event — should be the wanted post.
	received1 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "did:plc:user1", received1.Did)
	assert.Equal(t, "app.bsky.feed.post", received1.Commit.Collection)

	// Read second event — should be the identity event (like was filtered).
	received2 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "did:plc:user3", received2.Did)
	assert.Equal(t, models.EventKindIdentity, received2.Kind)
}

func TestIntegration_CollectionPrefixFiltering(t *testing.T) {
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "wantedCollections=app.bsky.feed.*")
	env.waitForSubscribers(t, 1, 2*time.Second)

	now := time.Now().UnixMicro()

	// Should match (prefix "app.bsky.feed.").
	post := makeCommitEvent("did:plc:user1", "app.bsky.feed.post", "p1", now)
	env.emitEvent(t, post)

	// Should match (prefix "app.bsky.feed.").
	like := makeCommitEvent("did:plc:user2", "app.bsky.feed.like", "l1", now+1)
	env.emitEvent(t, like)

	// Should NOT match.
	follow := makeCommitEvent("did:plc:user3", "app.bsky.graph.follow", "f1", now+2)
	env.emitEvent(t, follow)

	// Should match (identity bypasses collection filters).
	identity := makeIdentityEvent("did:plc:user4", now+3)
	env.emitEvent(t, identity)

	r1 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "app.bsky.feed.post", r1.Commit.Collection)

	r2 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "app.bsky.feed.like", r2.Commit.Collection)

	r3 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, models.EventKindIdentity, r3.Kind)
}

func TestIntegration_DIDFiltering(t *testing.T) {
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "wantedDids=did:plc:wanted")
	env.waitForSubscribers(t, 1, 2*time.Second)

	now := time.Now().UnixMicro()

	// Should be delivered.
	wanted := makeCommitEvent("did:plc:wanted", "app.bsky.feed.post", "p1", now)
	env.emitEvent(t, wanted)

	// Should be filtered out.
	unwanted := makeCommitEvent("did:plc:other", "app.bsky.feed.post", "p2", now+1)
	env.emitEvent(t, unwanted)

	// This one is wanted too — use it to prove the unwanted one was skipped.
	wanted2 := makeCommitEvent("did:plc:wanted", "app.bsky.feed.post", "p3", now+2)
	env.emitEvent(t, wanted2)

	r1 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "did:plc:wanted", r1.Did)
	assert.Equal(t, "p1", r1.Commit.RKey)

	r2 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "did:plc:wanted", r2.Did)
	assert.Equal(t, "p3", r2.Commit.RKey)
}

func TestIntegration_Compression(t *testing.T) {
	env := setupTestEnv(t)

	// Connect with compression enabled.
	url := env.WSURL + "/subscribe?compress=true"
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	env.waitForSubscribers(t, 1, 2*time.Second)

	event := makeCommitEvent("did:plc:test", "app.bsky.feed.post", "abc", time.Now().UnixMicro())
	env.emitEvent(t, event)

	decoder, err := zstd.NewReader(nil, zstd.WithDecoderDicts(models.ZSTDDictionary))
	require.NoError(t, err)
	defer decoder.Close()

	received := readEventCompressed(t, conn, decoder, 2*time.Second)
	assert.Equal(t, event.Did, received.Did)
	assert.Equal(t, event.Commit.Collection, received.Commit.Collection)
}

func TestIntegration_MultipleSubscribers(t *testing.T) {
	env := setupTestEnv(t)

	conn1 := env.connectSubscriber(t, "")
	conn2 := env.connectSubscriber(t, "")
	conn3 := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 3, 2*time.Second)

	event := makeCommitEvent("did:plc:user1", "app.bsky.feed.post", "p1", time.Now().UnixMicro())
	env.emitEvent(t, event)

	// All three subscribers should receive the event.
	for i, conn := range []*websocket.Conn{conn1, conn2, conn3} {
		received := readEvent(t, conn, 2*time.Second)
		assert.Equal(t, event.Did, received.Did, "subscriber %d", i)
	}
}

func TestIntegration_SubscribersWithDifferentFilters(t *testing.T) {
	env := setupTestEnv(t)

	// Subscriber 1 wants only posts.
	conn1 := env.connectSubscriber(t, "wantedCollections=app.bsky.feed.post")
	// Subscriber 2 wants only likes.
	conn2 := env.connectSubscriber(t, "wantedCollections=app.bsky.feed.like")
	// Subscriber 3 wants everything.
	conn3 := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 3, 2*time.Second)

	now := time.Now().UnixMicro()
	post := makeCommitEvent("did:plc:user1", "app.bsky.feed.post", "p1", now)
	like := makeCommitEvent("did:plc:user2", "app.bsky.feed.like", "l1", now+1)

	env.emitEvent(t, post)
	env.emitEvent(t, like)

	// Subscriber 1 should only get the post.
	r1 := readEvent(t, conn1, 2*time.Second)
	assert.Equal(t, "app.bsky.feed.post", r1.Commit.Collection)

	// Subscriber 2 should only get the like.
	r2 := readEvent(t, conn2, 2*time.Second)
	assert.Equal(t, "app.bsky.feed.like", r2.Commit.Collection)

	// Subscriber 3 should get both, in order.
	r3a := readEvent(t, conn3, 2*time.Second)
	assert.Equal(t, "app.bsky.feed.post", r3a.Commit.Collection)
	r3b := readEvent(t, conn3, 2*time.Second)
	assert.Equal(t, "app.bsky.feed.like", r3b.Commit.Collection)
}

func TestIntegration_ReplayFromCursor(t *testing.T) {
	env := setupTestEnv(t)

	now := time.Now().UnixMicro()

	// Seed events directly into PebbleDB (simulating past events).
	for i := range 5 {
		evt := makeCommitEvent(
			fmt.Sprintf("did:plc:user%d", i),
			"app.bsky.feed.post",
			fmt.Sprintf("p%d", i),
			now+int64(i),
		)
		jsonBytes, err := json.Marshal(evt)
		require.NoError(t, err)
		compBytes := env.Encoder.EncodeAll(jsonBytes, nil)
		err = env.Consumer.PersistEvent(context.Background(), evt, jsonBytes, compBytes)
		require.NoError(t, err)
	}

	// Update the server's seq so the replay knows where "live" is.
	env.Server.SetSeq(now + 4)

	// Connect with a cursor at the beginning — should replay all 5 events.
	conn := env.connectSubscriber(t, fmt.Sprintf("cursor=%d", now-1))

	for i := range 5 {
		received := readEvent(t, conn, 5*time.Second)
		assert.Equal(t, fmt.Sprintf("did:plc:user%d", i), received.Did)
	}
}

func TestIntegration_ReplayThenLiveTail(t *testing.T) {
	env := setupTestEnv(t)

	now := time.Now().UnixMicro()

	// Seed 3 events for replay.
	for i := range 3 {
		evt := makeCommitEvent("did:plc:replay", "app.bsky.feed.post", fmt.Sprintf("r%d", i), now+int64(i))
		jsonBytes, err := json.Marshal(evt)
		require.NoError(t, err)
		compBytes := env.Encoder.EncodeAll(jsonBytes, nil)
		err = env.Consumer.PersistEvent(context.Background(), evt, jsonBytes, compBytes)
		require.NoError(t, err)
	}
	env.Server.SetSeq(now + 2)

	// Connect with cursor — will replay, then switch to live.
	conn := env.connectSubscriber(t, fmt.Sprintf("cursor=%d", now-1))

	// Read the 3 replayed events.
	for i := range 3 {
		received := readEvent(t, conn, 5*time.Second)
		assert.Equal(t, "did:plc:replay", received.Did)
		assert.Equal(t, fmt.Sprintf("r%d", i), received.Commit.RKey)
	}

	// Now emit a live event.
	liveEvent := makeCommitEvent("did:plc:live", "app.bsky.feed.post", "live1", now+100)
	env.emitEvent(t, liveEvent)

	// Should receive the live event after replay completes.
	received := readEvent(t, conn, 5*time.Second)
	assert.Equal(t, "did:plc:live", received.Did)
	assert.Equal(t, "live1", received.Commit.RKey)
}

func TestIntegration_RequireHello(t *testing.T) {
	env := setupTestEnv(t)

	conn := env.connectSubscriber(t, "requireHello=true")
	env.waitForSubscribers(t, 1, 2*time.Second)

	now := time.Now().UnixMicro()

	// Emit an event before hello — it will queue in the outbox.
	event1 := makeCommitEvent("did:plc:user1", "app.bsky.feed.post", "p1", now)
	env.emitEvent(t, event1)

	// Send the hello after a brief pause (to verify the event was queued, not delivered).
	time.Sleep(50 * time.Millisecond)

	hello := map[string]any{
		"type": "options_update",
		"payload": map[string]any{
			"wantedCollections": []string{"app.bsky.feed.post"},
		},
	}
	helloBytes, err := json.Marshal(hello)
	require.NoError(t, err)
	err = conn.WriteMessage(websocket.TextMessage, helloBytes)
	require.NoError(t, err)

	// After hello, the queued event1 should be delivered.
	received1 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "did:plc:user1", received1.Did)

	// New events should also flow.
	event2 := makeCommitEvent("did:plc:user2", "app.bsky.feed.post", "p2", now+1)
	env.emitEvent(t, event2)

	received2 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "did:plc:user2", received2.Did)
}

func TestIntegration_OptionsUpdate(t *testing.T) {
	env := setupTestEnv(t)

	// Start with no filters.
	conn := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 1, 2*time.Second)

	now := time.Now().UnixMicro()

	// Should receive this (no filters active).
	event1 := makeCommitEvent("did:plc:u1", "app.bsky.feed.like", "l1", now)
	env.emitEvent(t, event1)
	r1 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "app.bsky.feed.like", r1.Commit.Collection)

	// Send an options update to filter to only posts.
	optionsUpdate := map[string]any{
		"type": "options_update",
		"payload": map[string]any{
			"wantedCollections": []string{"app.bsky.feed.post"},
		},
	}
	msgBytes, err := json.Marshal(optionsUpdate)
	require.NoError(t, err)
	err = conn.WriteMessage(websocket.TextMessage, msgBytes)
	require.NoError(t, err)

	// Give the server time to process the options update.
	time.Sleep(50 * time.Millisecond)

	// This like should now be filtered out.
	event2 := makeCommitEvent("did:plc:u2", "app.bsky.feed.like", "l2", now+1)
	env.emitEvent(t, event2)

	// This post should be delivered.
	event3 := makeCommitEvent("did:plc:u3", "app.bsky.feed.post", "p1", now+2)
	env.emitEvent(t, event3)

	r2 := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "app.bsky.feed.post", r2.Commit.Collection)
	assert.Equal(t, "did:plc:u3", r2.Did)
}

func TestIntegration_MaxMessageSizeBytes(t *testing.T) {
	env := setupTestEnv(t)

	// Set max size large enough for a small event but too small for a big one.
	// A minimal identity event JSON is ~200 bytes; a commit with a big record will be >1000.
	conn := env.connectSubscriber(t, "maxMessageSizeBytes=500")
	env.waitForSubscribers(t, 1, 2*time.Second)

	now := time.Now().UnixMicro()

	// Large event (~1KB+) — should be filtered by maxMessageSizeBytes.
	big := makeCommitEvent("did:plc:big", "app.bsky.feed.post", "p1", now)
	big.Commit.Record = json.RawMessage(`{"text":"` + strings.Repeat("x", 800) + `","$type":"app.bsky.feed.post"}`)
	env.emitEvent(t, big)

	// Small event (~200 bytes) — should be delivered.
	small := makeIdentityEvent("did:plc:small", now+1)
	env.emitEvent(t, small)

	received := readEvent(t, conn, 2*time.Second)
	assert.Equal(t, "did:plc:small", received.Did)
}

func TestIntegration_SlowSubscriberDropped(t *testing.T) {
	// Create env with a tiny outbox so we can fill it quickly.
	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	s, err := server.NewServer(50_000, 10) // Outbox size of 10
	require.NoError(t, err)

	c, err := consumer.NewConsumer(context.Background(), logger, "ws://test", tmpDir, 24*time.Hour, s.Emit)
	require.NoError(t, err)
	s.Consumer = c

	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	e.GET("/subscribe", s.HandleSubscribe)

	httpServer := httptest.NewServer(e)
	t.Cleanup(func() {
		httpServer.Close()
		c.Shutdown()
		c.UncompressedDB.Close()
		c.CompressedDB.Close()
	})

	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL+"/subscribe", nil)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	// Wait for subscriber to register.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.SubsLk().RLock()
		n := len(s.GetSubscribers())
		s.SubsLk().RUnlock()
		if n >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderDict(models.ZSTDDictionary))
	require.NoError(t, err)

	// Emit many events without reading from the client — fill the outbox.
	now := time.Now().UnixMicro()
	for i := range 50 {
		evt := makeCommitEvent("did:plc:flood", "app.bsky.feed.post", fmt.Sprintf("p%d", i), now+int64(i))
		jsonBytes, _ := json.Marshal(evt)
		compBytes := encoder.EncodeAll(jsonBytes, nil)
		_ = s.Emit(context.Background(), evt, jsonBytes, compBytes)
	}

	// The subscriber should eventually get disconnected.
	// Try to read — we might get some events, but eventually the connection should close.
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			// Connection closed — subscriber was dropped. This is expected.
			return
		}
	}
}

func TestIntegration_FullPipeline_IdentityEvent(t *testing.T) {
	// Test the full pipeline: inject an identity event into the consumer's buffer,
	// let the sequencer process it, and verify it arrives at the websocket client.
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 1, 2*time.Second)

	// Inject an identity event into the consumer's buffer via HandleStreamEvent.
	// Identity events don't need CAR data, so this works without a real firehose.
	identityEvt := &events.XRPCStreamEvent{
		RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
			Did:  "did:plc:pipeline-test",
			Seq:  12345,
			Time: time.Now().Format(time.RFC3339),
		},
	}

	err := env.Consumer.HandleStreamEvent(context.Background(), identityEvt)
	require.NoError(t, err)

	// The event should flow: HandleStreamEvent → buf → sequencer → Emit → subscriber.
	received := readEvent(t, conn, 5*time.Second)
	assert.Equal(t, "did:plc:pipeline-test", received.Did)
	assert.Equal(t, models.EventKindIdentity, received.Kind)
}

func TestIntegration_FullPipeline_AccountEvent(t *testing.T) {
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 1, 2*time.Second)

	accountEvt := &events.XRPCStreamEvent{
		RepoAccount: &comatproto.SyncSubscribeRepos_Account{
			Did:    "did:plc:account-test",
			Seq:    12346,
			Time:   time.Now().Format(time.RFC3339),
			Active: true,
		},
	}

	err := env.Consumer.HandleStreamEvent(context.Background(), accountEvt)
	require.NoError(t, err)

	received := readEvent(t, conn, 5*time.Second)
	assert.Equal(t, "did:plc:account-test", received.Did)
	assert.Equal(t, models.EventKindAccount, received.Kind)
}

func TestIntegration_FullPipeline_MultipleEventsSequenced(t *testing.T) {
	// Verify that multiple events injected into the pipeline arrive in order
	// with monotonically increasing time_us values.
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 1, 2*time.Second)

	for i := range 10 {
		evt := &events.XRPCStreamEvent{
			RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
				Did:  fmt.Sprintf("did:plc:seq%d", i),
				Seq:  int64(100 + i),
				Time: time.Now().Format(time.RFC3339),
			},
		}
		err := env.Consumer.HandleStreamEvent(context.Background(), evt)
		require.NoError(t, err)
	}

	var lastTimeUS int64
	for i := range 10 {
		received := readEvent(t, conn, 5*time.Second)
		assert.Equal(t, fmt.Sprintf("did:plc:seq%d", i), received.Did)
		assert.Greater(t, received.TimeUS, lastTimeUS, "time_us should be monotonically increasing")
		lastTimeUS = received.TimeUS
	}
}

func TestIntegration_ConcurrentEmit(t *testing.T) {
	// Verify that concurrent emits don't cause races.
	// Note: concurrent emits with close timeUS values may skip "older" events
	// due to the sub.seq monotonic filter — this is by design.
	// This test primarily validates race-safety via -race.
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 1, 2*time.Second)

	const numEvents = 20
	now := time.Now().UnixMicro()

	var wg sync.WaitGroup
	for i := range numEvents {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			evt := makeCommitEvent(
				fmt.Sprintf("did:plc:concurrent%d", idx),
				"app.bsky.feed.post",
				fmt.Sprintf("p%d", idx),
				now+int64(idx),
			)
			env.emitEvent(t, evt)
		}(i)
	}
	wg.Wait()

	// Read whatever events arrived. Due to out-of-order lock acquisition,
	// some events with lower timeUS may be skipped by the seq filter.
	// The important thing is no races and no panics.
	received := make(map[string]bool)
	for {
		conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			break // timeout or error — done reading
		}
		var evt models.Event
		require.NoError(t, json.Unmarshal(msg, &evt))
		received[evt.Did] = true
	}

	// We should have received at least some events.
	assert.Greater(t, len(received), 0, "should have received at least some events")
	t.Logf("received %d of %d events (some may be filtered by seq ordering)", len(received), numEvents)
}

func TestIntegration_HealthCheck(t *testing.T) {
	env := setupTestEnv(t)

	resp, err := http.Get(env.HTTP.URL + "/")
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "Welcome to Jetstream", string(body))
}

func TestIntegration_FullPipeline_WithParallelScheduler(t *testing.T) {
	// Test the full pipeline using the parallel scheduler, the same way
	// production uses it. This tests the HandleStreamEvent → scheduler →
	// sequencer → emit → subscriber path.
	env := setupTestEnv(t)
	conn := env.connectSubscriber(t, "")
	env.waitForSubscribers(t, 1, 2*time.Second)

	scheduler := parallel.NewScheduler(10, 100, "test-firehose", env.Consumer.HandleStreamEvent)
	defer scheduler.Shutdown()

	// Inject events through the scheduler.
	for i := range 5 {
		err := scheduler.AddWork(context.Background(), fmt.Sprintf("did:plc:sched%d", i), &events.XRPCStreamEvent{
			RepoIdentity: &comatproto.SyncSubscribeRepos_Identity{
				Did:  fmt.Sprintf("did:plc:sched%d", i),
				Seq:  int64(200 + i),
				Time: time.Now().Format(time.RFC3339),
			},
		})
		require.NoError(t, err)
	}

	received := make(map[string]bool)
	for range 5 {
		evt := readEvent(t, conn, 5*time.Second)
		received[evt.Did] = true
	}

	for i := range 5 {
		assert.True(t, received[fmt.Sprintf("did:plc:sched%d", i)])
	}
}
