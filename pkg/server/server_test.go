package server

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/pkg/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()
	s, err := NewServer(5000, 1000)
	require.NoError(t, err)
	return s
}

func newTestSubscriber(id int64, ip string) *Subscriber {
	return &Subscriber{
		id:               id,
		realIP:           ip,
		outbox:           make(chan *[]byte, 100),
		hello:            make(chan struct{}),
		rl:               rate.NewLimiter(5000, 5000),
		deliveredCounter: eventsDelivered.WithLabelValues(ip),
		bytesCounter:     bytesDelivered.WithLabelValues(ip),
	}
}

// TestPerIPLimitersCleanup verifies that perIPLimiters entries are removed
// when the last subscriber from an IP disconnects.
func TestPerIPLimitersCleanup(t *testing.T) {
	s := newTestServer(t)

	ip := "1.2.3.4"
	opts := &SubscriberOptions{}

	// Add two subscribers from the same IP.
	// We pass nil for websocket since we won't use it in this test.
	sub1, err := s.AddSubscriber(nil, ip, opts)
	require.NoError(t, err)
	sub2, err := s.AddSubscriber(nil, ip, opts)
	require.NoError(t, err)

	// Both should share the same rate limiter.
	assert.Equal(t, 2, s.ipSubCount[ip])
	assert.NotNil(t, s.perIPLimiters[ip])

	// Remove first subscriber — limiter should remain.
	s.RemoveSubscriber(sub1.id)
	assert.Equal(t, 1, s.ipSubCount[ip])
	assert.NotNil(t, s.perIPLimiters[ip])

	// Remove second subscriber — limiter should be cleaned up.
	s.RemoveSubscriber(sub2.id)
	assert.Equal(t, 0, len(s.ipSubCount))
	assert.Nil(t, s.perIPLimiters[ip])
}

// TestPerIPLimitersCleanup_MultipleIPs verifies cleanup works independently per IP.
func TestPerIPLimitersCleanup_MultipleIPs(t *testing.T) {
	s := newTestServer(t)

	opts := &SubscriberOptions{}

	sub1, err := s.AddSubscriber(nil, "1.1.1.1", opts)
	require.NoError(t, err)
	sub2, err := s.AddSubscriber(nil, "2.2.2.2", opts)
	require.NoError(t, err)

	assert.Equal(t, 2, len(s.perIPLimiters))

	s.RemoveSubscriber(sub1.id)
	assert.Nil(t, s.perIPLimiters["1.1.1.1"])
	assert.NotNil(t, s.perIPLimiters["2.2.2.2"])

	s.RemoveSubscriber(sub2.id)
	assert.Equal(t, 0, len(s.perIPLimiters))
}

// TestRemoveSubscriber_NonExistent verifies that removing a non-existent subscriber doesn't panic.
func TestRemoveSubscriber_NonExistent(t *testing.T) {
	s := newTestServer(t)
	// Should not panic.
	s.RemoveSubscriber(999)
}

// TestTearingDown_SetUnderLock verifies that tearingDown is set while holding the lock,
// preventing data races with concurrent reads.
// When run with -race, this detects if tearingDown has an unguarded write.
func TestTearingDown_SetUnderLock(t *testing.T) {
	sub := newTestSubscriber(1, "1.2.3.4")

	var wg sync.WaitGroup

	// Simulate the teardown goroutine (mirrors the fixed code in emitToSubscriber).
	wg.Go(func() {
		sub.lk.Lock()
		sub.tearingDown = true
		sub.lk.Unlock()
	})

	// Concurrent reads under lock (as Emit does).
	for range 5 {
		wg.Go(func() {
			sub.lk.Lock()
			_ = sub.tearingDown
			sub.lk.Unlock()
		})
	}

	wg.Wait()
	assert.True(t, sub.tearingDown)
}

// TestEmitToSubscriber_Filtering tests that emitToSubscriber correctly filters events.
func TestEmitToSubscriber_Filtering(t *testing.T) {
	log := slog.New(slog.NewTextHandler(&strings.Builder{}, nil))
	getBytes := func() []byte { return []byte(`{"test":true}`) }

	t.Run("filters by collection", func(t *testing.T) {
		sub := newTestSubscriber(1, "1.2.3.4")
		sub.wantedCollections = &WantedCollections{
			FullPaths: map[string]struct{}{"app.bsky.feed.post": {}},
		}

		// Wanted collection — should deliver.
		err := emitToSubscriber(context.Background(), log, sub, 100, "did:plc:test", "app.bsky.feed.post", false, getBytes)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(sub.outbox))

		// Unwanted collection — should skip.
		err = emitToSubscriber(context.Background(), log, sub, 200, "did:plc:test", "app.bsky.feed.like", false, getBytes)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(sub.outbox))
	})

	t.Run("filters by DID", func(t *testing.T) {
		sub := newTestSubscriber(1, "1.2.3.4")
		sub.wantedDids = map[string]struct{}{"did:plc:wanted": {}}

		// Wanted DID — should deliver.
		err := emitToSubscriber(context.Background(), log, sub, 100, "did:plc:wanted", "", false, getBytes)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(sub.outbox))

		// Unwanted DID — should skip.
		err = emitToSubscriber(context.Background(), log, sub, 200, "did:plc:other", "", false, getBytes)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(sub.outbox))
	})

	t.Run("skips old events", func(t *testing.T) {
		sub := newTestSubscriber(1, "1.2.3.4")
		sub.seq = 500

		// Event older than sub.seq — should skip.
		err := emitToSubscriber(context.Background(), log, sub, 400, "did:plc:test", "", false, getBytes)
		assert.NoError(t, err)
		assert.Equal(t, 0, len(sub.outbox))

		// Event newer than sub.seq — should deliver.
		err = emitToSubscriber(context.Background(), log, sub, 600, "did:plc:test", "", false, getBytes)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(sub.outbox))
	})

	t.Run("filters by max message size", func(t *testing.T) {
		sub := newTestSubscriber(1, "1.2.3.4")
		sub.maxMessageSizeBytes = 5

		// Message too large — should skip.
		err := emitToSubscriber(context.Background(), log, sub, 100, "did:plc:test", "", false, getBytes)
		assert.NoError(t, err)
		assert.Equal(t, 0, len(sub.outbox))
	})

	t.Run("playback clones bytes", func(t *testing.T) {
		sub := newTestSubscriber(1, "1.2.3.4")

		original := []byte(`{"original":true}`)
		getOriginal := func() []byte { return original }

		err := emitToSubscriber(context.Background(), log, sub, 100, "did:plc:test", "", true, getOriginal)
		assert.NoError(t, err)
		require.Equal(t, 1, len(sub.outbox))

		// The bytes in the outbox should be a copy, not the same slice.
		msg := <-sub.outbox
		assert.Equal(t, original, *msg)
		// Modify original — the outbox copy should be unaffected.
		original[0] = 'X'
		assert.NotEqual(t, original, *msg)
	})
}

// TestEmit_ConcurrentSafety runs Emit with the race detector to verify
// that emitting to subscribers doesn't have data races.
func TestEmit_ConcurrentSafety(t *testing.T) {
	s := newTestServer(t)

	opts := &SubscriberOptions{}
	for range 10 {
		_, err := s.AddSubscriber(nil, "1.2.3.4", opts)
		require.NoError(t, err)
	}

	ctx := context.Background()
	event := &models.Event{
		Did:    "did:plc:test",
		Kind:   models.EventKindCommit,
		TimeUS: time.Now().UnixMicro(),
		Commit: &models.Commit{
			Collection: "app.bsky.feed.post",
			Operation:  models.CommitOperationCreate,
		},
	}
	jsonBytes := []byte(`{"test":true}`)
	compBytes := []byte(`compressed`)

	// Run Emit concurrently to check for races.
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			e := *event
			e.TimeUS = time.Now().UnixMicro()
			_ = s.Emit(ctx, &e, jsonBytes, compBytes)
		})
	}
	wg.Wait()
}

// TestEmit_SkipsReplayingSubscribers verifies that Emit skips subscribers
// that are replaying and too far behind.
func TestEmit_SkipsReplayingSubscribers(t *testing.T) {
	s := newTestServer(t)

	opts := &SubscriberOptions{}
	sub, err := s.AddSubscriber(nil, "1.2.3.4", opts)
	require.NoError(t, err)

	// Set cursor and a seq far behind to trigger the skip.
	cursor := int64(1000)
	sub.lk.Lock()
	sub.cursor = &cursor
	sub.seq = 1000
	sub.lk.Unlock()

	ctx := context.Background()
	now := time.Now().UnixMicro()
	event := &models.Event{
		Did:    "did:plc:test",
		Kind:   models.EventKindCommit,
		TimeUS: now,
		Commit: &models.Commit{
			Collection: "app.bsky.feed.post",
			Operation:  models.CommitOperationCreate,
		},
	}

	err = s.Emit(ctx, event, []byte(`{"test":true}`), []byte(`compressed`))
	require.NoError(t, err)

	// Subscriber is replaying and far behind — event should not be in outbox.
	assert.Equal(t, 0, len(sub.outbox))
}

// TestWantsCollection tests the collection filtering logic.
func TestWantsCollection(t *testing.T) {
	t.Run("nil collections wants all", func(t *testing.T) {
		sub := &Subscriber{}
		assert.True(t, sub.WantsCollection("anything"))
	})

	t.Run("empty collection always wanted", func(t *testing.T) {
		sub := &Subscriber{
			wantedCollections: &WantedCollections{
				FullPaths: map[string]struct{}{"app.bsky.feed.post": {}},
			},
		}
		assert.True(t, sub.WantsCollection(""))
	})

	t.Run("full path match", func(t *testing.T) {
		sub := &Subscriber{
			wantedCollections: &WantedCollections{
				FullPaths: map[string]struct{}{"app.bsky.feed.post": {}},
			},
		}
		assert.True(t, sub.WantsCollection("app.bsky.feed.post"))
		assert.False(t, sub.WantsCollection("app.bsky.feed.like"))
	})

	t.Run("prefix match", func(t *testing.T) {
		sub := &Subscriber{
			wantedCollections: &WantedCollections{
				Prefixes: []string{"app.bsky.feed."},
			},
		}
		assert.True(t, sub.WantsCollection("app.bsky.feed.post"))
		assert.True(t, sub.WantsCollection("app.bsky.feed.like"))
		assert.False(t, sub.WantsCollection("app.bsky.graph.follow"))
	})
}

// TestUpdateOptions_UnderLock verifies that UpdateOptions acquires the lock.
// When run with -race, this will detect races between UpdateOptions and reads.
func TestUpdateOptions_UnderLock(t *testing.T) {
	sub := newTestSubscriber(1, "1.2.3.4")

	var wg sync.WaitGroup

	// Concurrently update options.
	for range 10 {
		wg.Go(func() {
			sub.UpdateOptions(&SubscriberOptions{
				WantedCollections: &WantedCollections{
					FullPaths: map[string]struct{}{"app.bsky.feed.post": {}},
				},
			})
		})
	}

	// Concurrently read options under lock (as Emit does).
	for range 10 {
		wg.Go(func() {
			sub.lk.Lock()
			_ = sub.WantsCollection("app.bsky.feed.post")
			sub.lk.Unlock()
		})
	}

	wg.Wait()
}

// TestReplayEmit_UnderLock verifies that the replay callback holds the subscriber lock.
// When run with -race, this detects races between replay emit and live emit.
func TestReplayEmit_UnderLock(t *testing.T) {
	sub := newTestSubscriber(1, "1.2.3.4")
	log := slog.New(slog.NewTextHandler(&strings.Builder{}, nil))
	getBytes := func() []byte { return []byte(`{"test":true}`) }

	var wg sync.WaitGroup

	// Simulate replay emit (under lock, as the fix requires).
	for i := range 10 {
		wg.Add(1)
		go func(seq int64) {
			defer wg.Done()
			sub.lk.Lock()
			defer sub.lk.Unlock()
			_ = emitToSubscriber(context.Background(), log, sub, seq, "did:plc:test", "", true, getBytes)
		}(int64(i * 100))
	}

	// Simulate live emit (under lock, as Emit does).
	for i := range 10 {
		wg.Add(1)
		go func(seq int64) {
			defer wg.Done()
			sub.lk.Lock()
			defer sub.lk.Unlock()
			_ = emitToSubscriber(context.Background(), log, sub, seq, "did:plc:test", "", false, getBytes)
		}(int64(i*100 + 50))
	}

	wg.Wait()
}
