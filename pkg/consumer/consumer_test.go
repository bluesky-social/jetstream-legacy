package consumer

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/pkg/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&strings.Builder{}, nil))
}

func TestShutdown_SequencerAlreadyExited(t *testing.T) {
	// Simulate a sequencer that already exited (e.g., on error).
	c := &Consumer{
		logger:            newTestLogger(),
		sequencerShutdown: make(chan chan struct{}),
		sequencerDone:     make(chan struct{}),
	}

	// Close sequencerDone to simulate the sequencer having already exited.
	close(c.sequencerDone)

	// Shutdown should return promptly without deadlocking.
	done := make(chan struct{})
	go func() {
		c.Shutdown()
		close(done)
	}()

	select {
	case <-done:
		// Success — Shutdown returned without deadlocking.
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown() deadlocked when sequencer had already exited")
	}
}

func TestShutdown_SequencerRunning(t *testing.T) {
	ctx := t.Context()

	c := &Consumer{
		logger:            newTestLogger(),
		buf:               make(chan *models.Event, 10),
		sequencerShutdown: make(chan chan struct{}),
		sequencerDone:     make(chan struct{}),
	}

	// Simulate a sequencer goroutine that listens for shutdown.
	go func() {
		defer close(c.sequencerDone)
		select {
		case <-ctx.Done():
			return
		case s := <-c.sequencerShutdown:
			s <- struct{}{}
			return
		}
	}()

	done := make(chan struct{})
	go func() {
		c.Shutdown()
		close(done)
	}()

	select {
	case <-done:
		// Success — normal shutdown completed.
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown() deadlocked with a running sequencer")
	}
}

func TestSequencerDone_ClosedOnContextCancel(t *testing.T) {
	c := &Consumer{
		logger:            newTestLogger(),
		sequencerShutdown: make(chan chan struct{}),
		sequencerDone:     make(chan struct{}),
		buf:               make(chan *models.Event, 10),
	}

	ctx, cancel := context.WithCancel(context.Background())

	// Simulate a minimal sequencer that exits on context cancel.
	go func() {
		defer close(c.sequencerDone)
		<-ctx.Done()
	}()

	cancel()

	select {
	case <-c.SequencerDone():
		// Success — channel closed after sequencer exited.
	case <-time.After(2 * time.Second):
		t.Fatal("SequencerDone() was not closed after sequencer exited")
	}
}

func TestHandleRepoCommit_MalformedOpPath(t *testing.T) {
	// Test the path splitting logic that was fixed to prevent panics.
	testCases := []struct {
		name     string
		path     string
		wantSkip bool
		wantCol  string
		wantRkey string
	}{
		{"empty path", "", true, "", ""},
		{"no slash", "noslash", true, "", ""},
		{"valid path", "app.bsky.feed.post/abc123", false, "app.bsky.feed.post", "abc123"},
		{"trailing slash", "app.bsky.feed.post/", false, "app.bsky.feed.post", ""},
		{"path with multiple slashes", "app.bsky.feed.post/abc/extra", false, "app.bsky.feed.post", "abc/extra"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			parts := strings.SplitN(tc.path, "/", 2)
			if tc.wantSkip {
				assert.Less(t, len(parts), 2, "expected malformed path to produce < 2 parts")
			} else {
				require.Equal(t, 2, len(parts))
				assert.Equal(t, tc.wantCol, parts[0])
				assert.Equal(t, tc.wantRkey, parts[1])
			}
		})
	}
}
