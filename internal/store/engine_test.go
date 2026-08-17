package store_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/avinash-1707/snapkv/internal/clock"
	"github.com/avinash-1707/snapkv/internal/event"
	"github.com/avinash-1707/snapkv/internal/eventlog"
	"github.com/avinash-1707/snapkv/internal/snapshot"
	"github.com/avinash-1707/snapkv/internal/store"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func startEngine(t *testing.T, cfg store.Config) (*store.Engine, context.CancelFunc) {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = testLogger()
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.RealClock{}
	}

	eng, err := store.Open(cfg)
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go eng.Run(ctx)

	stop := func() {
		cancel()
		eng.Wait()
		if err := eng.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	}
	return eng, stop
}

// readLog replays the raw log from byte zero, ignoring any snapshot.
func readLog(t *testing.T, dir string) []event.Event {
	t.Helper()
	return readLogFrom(t, dir, 0)
}

func readLogFrom(t *testing.T, dir string, offset int64) []event.Event {
	t.Helper()
	l, err := eventlog.Open(filepath.Join(dir, store.LogFileName), testLogger())
	if err != nil {
		t.Fatalf("open log: %v", err)
	}
	defer l.Close()

	events, err := l.ReadFrom(offset)
	if err != nil {
		t.Fatalf("read log from %d: %v", offset, err)
	}
	return events
}

// Concurrent submitters must produce a gapless, duplicate-free index sequence.
// That is the structural evidence of serialization; `go test -race` is what
// proves the map and the log are only touched by the writer goroutine.
func TestConcurrentCommandsAreSerialized(t *testing.T) {
	const (
		clients      = 16
		opsPerClient = 40
		total        = clients * opsPerClient
	)

	dir := t.TempDir()
	eng, stop := startEngine(t, store.Config{Dir: dir, SnapshotInterval: 100})

	ctx := context.Background()
	var wg sync.WaitGroup
	errs := make(chan error, total)

	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < opsPerClient; i++ {
				opID := fmt.Sprintf("c%02d-%03d", c, i)
				key := fmt.Sprintf("key-%03d", (c*opsPerClient+i)%50)
				var err error
				if i%5 == 4 {
					err = eng.Delete(ctx, opID, key)
				} else {
					err = eng.Set(ctx, opID, key, []byte(opID))
				}
				if err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("command failed: %v", err)
	}

	stop()

	events := readLog(t, dir)
	if len(events) != total {
		t.Fatalf("log holds %d events, want %d", len(events), total)
	}
	for i, e := range events {
		if e.Index != uint64(i+1) {
			t.Fatalf("event %d has index %d, want %d", i, e.Index, i+1)
		}
		if e.ID != event.NewID(e.Index) {
			t.Fatalf("event %d has ID %q, want %q", i, e.ID, event.NewID(e.Index))
		}
	}
}

func TestSubmitAfterShutdownIsRejected(t *testing.T) {
	eng, stop := startEngine(t, store.Config{Dir: t.TempDir()})

	if err := eng.Set(context.Background(), "op-1", "k", []byte("v")); err != nil {
		t.Fatalf("set before shutdown: %v", err)
	}
	stop()

	err := eng.Set(context.Background(), "op-2", "k", []byte("v"))
	if !errors.Is(err, store.ErrEngineClosed) {
		t.Fatalf("got %v, want ErrEngineClosed", err)
	}
}

// Commands accepted before cancellation must still be answered, not dropped.
// The channel is unbuffered and the writer is slowed down so submitters are
// provably parked on the send when cancellation arrives — that is the case the
// drain protocol exists for.
func TestShutdownDrainsAcceptedCommands(t *testing.T) {
	const submitters = 32

	dir := t.TempDir()
	queued := make(chan struct{}, submitters)
	eng, err := store.Open(store.Config{
		Dir:           dir,
		Logger:        testLogger(),
		CommandBuffer: 0,
		OnApplied:     func(event.Event) { time.Sleep(time.Millisecond) },
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go eng.Run(ctx)

	var wg sync.WaitGroup
	accepted := make(chan struct{}, submitters)

	for i := 0; i < submitters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			opID := fmt.Sprintf("op-%02d", i)
			queued <- struct{}{}
			err := eng.Set(context.Background(), opID, opID, []byte(opID))
			if err == nil {
				accepted <- struct{}{}
			} else if !errors.Is(err, store.ErrEngineClosed) {
				t.Errorf("unexpected error for %s: %v", opID, err)
			}
		}()
	}

	// Cancel only once every submitter is in flight.
	for i := 0; i < submitters; i++ {
		<-queued
	}
	cancel()

	wg.Wait()
	eng.Wait()
	close(accepted)

	acks := len(accepted)
	if acks == 0 {
		t.Fatal("no command was accepted, the drain path was never exercised")
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	events := readLog(t, dir)
	if len(events) != acks {
		t.Fatalf("acked %d commands but log holds %d events", acks, len(events))
	}
}

func TestAutomaticSnapshotAtInterval(t *testing.T) {
	tests := []struct {
		name          string
		interval      int
		ops           int
		wantLastIndex uint64
	}{
		{"no snapshot yet", 10, 9, 0},
		{"exactly one interval", 10, 10, 10},
		{"snapshot lags behind head", 10, 25, 20},
		{"multiple intervals", 5, 32, 30},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			eng, stop := startEngine(t, store.Config{Dir: dir, SnapshotInterval: tc.interval})

			for i := 0; i < tc.ops; i++ {
				opID := fmt.Sprintf("op-%03d", i)
				if err := eng.Set(context.Background(), opID, opID, []byte(opID)); err != nil {
					t.Fatalf("set: %v", err)
				}
			}
			stop()

			snap, err := snapshot.Load(filepath.Join(dir, store.SnapshotFileName))
			if err != nil {
				t.Fatalf("load snapshot: %v", err)
			}
			if tc.wantLastIndex == 0 {
				if snap != nil {
					t.Fatalf("expected no snapshot, got one at index %d", snap.LastIndex)
				}
				return
			}
			if snap == nil {
				t.Fatal("expected a snapshot")
			}
			if snap.LastIndex != tc.wantLastIndex {
				t.Fatalf("snapshot at index %d, want %d", snap.LastIndex, tc.wantLastIndex)
			}
		})
	}
}

// Restart path: snapshot + tail must rebuild the same state as replaying the
// whole log, and the writer must resume indexing where it left off.
func TestRestartFromSnapshotMatchesFullReplay(t *testing.T) {
	tests := []struct {
		name      string
		opsBefore int
		opsAfter  int
		interval  int
	}{
		{"snapshot then a short tail", 20, 5, 10},
		{"snapshot then a long tail", 120, 90, 50},
		{"tail only, no snapshot", 5, 5, 1000},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()

			first, stopFirst := startEngine(t, store.Config{Dir: dir, SnapshotInterval: tc.interval})
			for i := 0; i < tc.opsBefore; i++ {
				opID := fmt.Sprintf("a-%03d", i)
				if err := first.Set(ctx, opID, fmt.Sprintf("key-%02d", i%7), []byte(opID)); err != nil {
					t.Fatalf("set: %v", err)
				}
			}
			stopFirst()

			// Reopen: this is the snapshot + tail replay path.
			second, stopSecond := startEngine(t, store.Config{Dir: dir, SnapshotInterval: tc.interval})
			for i := 0; i < tc.opsAfter; i++ {
				opID := fmt.Sprintf("b-%03d", i)
				if err := second.Delete(ctx, opID, fmt.Sprintf("key-%02d", i%7)); err != nil {
					t.Fatalf("delete: %v", err)
				}
			}
			// State is only safe to read once the writer goroutine has exited.
			stopSecond()
			restartedHash := second.State().Hash()
			lastIndex := second.State().LastIndex()

			if lastIndex != uint64(tc.opsBefore+tc.opsAfter) {
				t.Fatalf("lastIndex %d, want %d", lastIndex, tc.opsBefore+tc.opsAfter)
			}

			fullHash := store.Rebuild(nil, readLog(t, dir)).Hash()
			if restartedHash != fullHash {
				t.Fatalf("restart hash %s != full replay hash %s", restartedHash, fullHash)
			}
		})
	}
}

func TestSnapshotNowIsHonored(t *testing.T) {
	dir := t.TempDir()
	eng, stop := startEngine(t, store.Config{Dir: dir, SnapshotInterval: 1000})
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		opID := fmt.Sprintf("op-%d", i)
		if err := eng.Set(ctx, opID, opID, []byte(opID)); err != nil {
			t.Fatalf("set: %v", err)
		}
	}
	if err := eng.SnapshotNow(ctx); err != nil {
		t.Fatalf("snapshot now: %v", err)
	}
	stop()
	wantHash := eng.State().Hash()

	snap, err := snapshot.Load(filepath.Join(dir, store.SnapshotFileName))
	if err != nil || snap == nil {
		t.Fatalf("load snapshot: %v (snap=%v)", err, snap)
	}
	if snap.LastIndex != 3 {
		t.Fatalf("snapshot last index %d, want 3", snap.LastIndex)
	}
	if snap.Hash != wantHash {
		t.Fatalf("snapshot hash %s != live hash %s", snap.Hash, wantHash)
	}
	// The recorded offset must be the end of the log at snapshot time.
	info, err := os.Stat(filepath.Join(dir, store.LogFileName))
	if err != nil {
		t.Fatalf("stat log: %v", err)
	}
	if snap.LogOffset != info.Size() {
		t.Fatalf("snapshot offset %d, log size %d", snap.LogOffset, info.Size())
	}
}

// The only test allowed to assert exact timestamps: every event timestamp comes
// from the injected clock, so a fake clock makes them fully predictable.
func TestFakeClockDrivesEventTimestamps(t *testing.T) {
	start := time.Date(2030, 3, 14, 15, 9, 26, 0, time.UTC)
	fake := clock.NewFakeClock(start)

	dir := t.TempDir()
	eng, stop := startEngine(t, store.Config{Dir: dir, Clock: fake})
	ctx := context.Background()

	if err := eng.Set(ctx, "op-1", "k1", []byte("v1")); err != nil {
		t.Fatalf("set: %v", err)
	}
	fake.Advance(90 * time.Second)
	if err := eng.Set(ctx, "op-2", "k2", []byte("v2")); err != nil {
		t.Fatalf("set: %v", err)
	}
	fake.Advance(time.Hour)
	if err := eng.Delete(ctx, "op-3", "k1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	stop()

	want := []time.Time{start, start.Add(90 * time.Second), start.Add(90*time.Second + time.Hour)}
	events := readLog(t, dir)
	if len(events) != len(want) {
		t.Fatalf("got %d events, want %d", len(events), len(want))
	}
	for i, e := range events {
		if !e.Timestamp.Equal(want[i]) {
			t.Fatalf("event %d timestamp %s, want %s", i, e.Timestamp, want[i])
		}
	}
}
