package consumer

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/pkg/models"
)

// TestReplayEventsShutdownRace reproduces the shutdown race reported in
// bluesky-social/jetstream#64 where HandleSubscribe.func2 calls
// Consumer.ReplayEvents while another goroutine closes the underlying
// pebble DBs. Without the fix, in-flight iterators dereference freed
// sstable readers and the process panics with a nil pointer
// dereference. With the fix, Shutdown waits for every ReplayEvents
// caller to release its iterator before the caller closes the DBs.
func TestReplayEventsShutdownRace(t *testing.T) {
	dataDir, err := os.MkdirTemp("", "jetstream-shutdown-race-")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	defer os.RemoveAll(dataDir)

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	emit := func(ctx context.Context, e *models.Event, asJSON, compBytes []byte) error {
		return nil
	}

	c, err := NewConsumer(context.Background(), logger, "ws://test", dataDir, time.Hour, emit)
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}

	// Seed a few events so the iterator has something to walk.
	now := time.Now().UnixMicro()
	for i := int64(0); i < 100; i++ {
		evt := &models.Event{
			Did:    "did:plc:test",
			TimeUS: now + i,
			Kind:   models.EventKindIdentity,
		}
		if err := c.PersistEvent(context.Background(), evt, []byte("{}"), []byte("{}")); err != nil {
			t.Fatalf("PersistEvent: %v", err)
		}
	}

	// Spawn a swarm of replay callers that exercise both DBs. The
	// emit callback sleeps briefly so the iterator is alive when
	// Shutdown races against DB.Close.
	var wg sync.WaitGroup
	var startedReplays atomic.Int64
	for i := 0; i < 16; i++ {
		compressed := i%2 == 0
		wg.Add(1)
		go func(compressed bool) {
			defer wg.Done()
			startedReplays.Add(1)
			_, err := c.ReplayEvents(
				context.Background(),
				compressed,
				0,
				1000,
				func(ctx context.Context, _ int64, _, _ string, _ func() []byte) error {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Millisecond):
						return nil
					}
				},
			)
			// Once Shutdown has been called we expect either context
			// cancellation or successful completion; we must never
			// observe a panic from pebble being closed underneath us.
			if err != nil && !errors.Is(err, context.Canceled) {
				// Pebble may surface the closed DB as an error rather
				// than a panic; either is acceptable as long as we
				// returned cleanly.
				t.Logf("replay returned error: %v", err)
			}
		}(compressed)
	}

	// Give the replays a moment to actually start iterating.
	time.Sleep(20 * time.Millisecond)
	if startedReplays.Load() == 0 {
		t.Fatalf("no replays started")
	}

	// Shutdown must drain in-flight replays before the caller closes
	// the DBs. After Shutdown returns it is safe to close pebble.
	c.Shutdown()

	if err := c.UncompressedDB.Close(); err != nil {
		t.Errorf("UncompressedDB.Close: %v", err)
	}
	if err := c.CompressedDB.Close(); err != nil {
		t.Errorf("CompressedDB.Close: %v", err)
	}

	// All replay goroutines must have returned (rather than be blocked
	// inside pebble) for the test to exit.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatalf("replay goroutines did not unwind after Shutdown")
	}
}

// TestReplayEventsRejectsAfterShutdown confirms that a ReplayEvents
// call started after Shutdown bails out instead of opening an iterator
// against DBs the caller is about to close.
func TestReplayEventsRejectsAfterShutdown(t *testing.T) {
	dataDir, err := os.MkdirTemp("", "jetstream-shutdown-late-")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	defer os.RemoveAll(dataDir)

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	emit := func(ctx context.Context, e *models.Event, asJSON, compBytes []byte) error { return nil }

	c, err := NewConsumer(context.Background(), logger, "ws://test", dataDir, time.Hour, emit)
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}

	c.Shutdown()

	_, err = c.ReplayEvents(context.Background(), false, 0, 100, func(context.Context, int64, string, string, func() []byte) error {
		t.Fatalf("emit must not be called after Shutdown")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled after Shutdown, got %v", err)
	}

	if err := c.UncompressedDB.Close(); err != nil {
		t.Errorf("UncompressedDB.Close: %v", err)
	}
	if err := c.CompressedDB.Close(); err != nil {
		t.Errorf("CompressedDB.Close: %v", err)
	}
}
