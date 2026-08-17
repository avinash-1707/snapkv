// Command kvstore drives the snapkv engine: a concurrent write workload, an
// optional hard crash, and a replay-equivalence check.
//
// Usage:
//
//	kvstore [demo]                  run a workload in a temp dir, then verify
//	kvstore run -dir DIR [flags]    run a workload, optionally crashing mid-run
//	kvstore verify -dir DIR         compare snapshot+tail replay to full replay
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/avinash-1707/snapkv/internal/clock"
	"github.com/avinash-1707/snapkv/internal/event"
	"github.com/avinash-1707/snapkv/internal/eventlog"
	"github.com/avinash-1707/snapkv/internal/snapshot"
	"github.com/avinash-1707/snapkv/internal/store"
)

type workload struct {
	dir              string
	clients          int
	ops              int
	crashAt          uint64
	snapshotInterval int
	keySpace         int
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	args := os.Args[1:]
	command := "demo"
	if len(args) > 0 {
		command = args[0]
		args = args[1:]
	}

	var err error
	switch command {
	case "demo":
		err = runDemo(logger, args)
	case "run":
		err = runCommand(logger, args)
	case "verify":
		err = verifyCommand(logger, args)
	default:
		err = fmt.Errorf("unknown command %q (want demo, run or verify)", command)
	}

	if err != nil {
		logger.Error("command failed", "component", "cmd", "command", command, "err", err)
		os.Exit(1)
	}
}

func runDemo(logger *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	w := workload{}
	fs.IntVar(&w.clients, "clients", 8, "number of client goroutines")
	fs.IntVar(&w.ops, "ops", 1200, "total operations")
	fs.IntVar(&w.snapshotInterval, "snapshot-every", store.SnapshotInterval, "events per automatic snapshot")
	fs.IntVar(&w.keySpace, "keys", 150, "distinct keys")
	if err := fs.Parse(args); err != nil {
		return err
	}

	dir, err := os.MkdirTemp("", "snapkv-demo-")
	if err != nil {
		return fmt.Errorf("temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	w.dir = dir

	logger.Info("demo started", "component", "cmd", "dir", dir, "ops", w.ops, "clients", w.clients)
	if err := run(context.Background(), logger, w); err != nil {
		return err
	}
	return verify(logger, dir)
}

func runCommand(logger *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	w := workload{}
	fs.StringVar(&w.dir, "dir", "data", "directory holding events.log and snapshot.json")
	fs.IntVar(&w.clients, "clients", 8, "number of client goroutines")
	fs.IntVar(&w.ops, "ops", 1200, "total operations")
	fs.IntVar(&w.snapshotInterval, "snapshot-every", store.SnapshotInterval, "events per automatic snapshot")
	fs.IntVar(&w.keySpace, "keys", 150, "distinct keys")
	crashAt := fs.Uint64("crash-at", 0, "hard-kill the process once this event index is durable (0 disables)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	w.crashAt = *crashAt

	if w.crashAt > 0 && w.crashAt <= uint64(w.snapshotInterval) {
		return fmt.Errorf("crash-at %d must exceed snapshot-every %d so a snapshot exists before the crash",
			w.crashAt, w.snapshotInterval)
	}

	// Ctrl-C exercises the same graceful shutdown path as a cancelled context.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return run(ctx, logger, w)
}

func verifyCommand(logger *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	dir := fs.String("dir", "data", "directory holding events.log and snapshot.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return verify(logger, *dir)
}

func run(ctx context.Context, logger *slog.Logger, w workload) error {
	if w.clients <= 0 || w.ops <= 0 || w.keySpace <= 0 {
		return errors.New("clients, ops and keys must be positive")
	}

	engine, err := store.Open(store.Config{
		Dir:              w.dir,
		Clock:            clock.RealClock{},
		Logger:           logger,
		SnapshotInterval: w.snapshotInterval,
		CommandBuffer:    16,
		OnApplied: func(e event.Event) {
			// Runs on the writer goroutine after the event is durable: no
			// flush, no snapshot, no drain — a real crash, not a shutdown.
			if w.crashAt > 0 && e.Index >= w.crashAt {
				logger.Warn("simulated crash", "component", "cmd", "index", e.Index)
				os.Exit(1)
			}
		},
	})
	if err != nil {
		return err
	}

	writerCtx, cancelWriter := context.WithCancel(ctx)
	go engine.Run(writerCtx)

	var wg sync.WaitGroup
	failures := make(chan error, w.clients)
	for c := 0; c < w.clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := c; i < w.ops; i += w.clients {
				opID := fmt.Sprintf("c%02d-%06d", c, i)
				key := fmt.Sprintf("key-%04d", i%w.keySpace)
				var err error
				if i%9 == 8 {
					err = engine.Delete(ctx, opID, key)
				} else {
					err = engine.Set(ctx, opID, key, []byte(fmt.Sprintf("value-%d", i)))
				}
				if err != nil {
					// Ctrl-C is a clean stop, not a failure.
					if !errors.Is(err, context.Canceled) && !errors.Is(err, store.ErrEngineClosed) {
						failures <- fmt.Errorf("op %s: %w", opID, err)
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(failures)

	cancelWriter()
	engine.Wait()

	logger.Info("workload finished",
		"component", "cmd",
		"last_index", engine.State().LastIndex(),
		"keys", engine.State().Len(),
		"hash", engine.State().Hash())

	if err := engine.Close(); err != nil {
		return err
	}

	return <-failures
}

// verify is the equivalence proof: recover the way a restart does, then replay
// the raw log from event zero, and compare cryptographic state hashes.
func verify(logger *slog.Logger, dir string) error {
	logPath := filepath.Join(dir, store.LogFileName)
	if _, err := os.Stat(logPath); err != nil {
		return fmt.Errorf("no log to verify at %s: %w", logPath, err)
	}

	snap, err := snapshot.Load(filepath.Join(dir, store.SnapshotFileName))
	if err != nil {
		return err
	}
	// Without a snapshot both replays read the same bytes, which would make the
	// comparison below prove nothing.
	if snap == nil {
		return fmt.Errorf("no snapshot in %s: run enough operations to trigger one", dir)
	}

	log, err := eventlog.Open(logPath, logger)
	if err != nil {
		return err
	}
	defer func() { _ = log.Close() }()

	tail, err := log.ReadFrom(snap.LogOffset)
	if err != nil {
		return err
	}
	recovered := store.Rebuild(snap, tail)

	allEvents, err := log.ReadFrom(0)
	if err != nil {
		return err
	}
	full := store.Rebuild(nil, allEvents)

	logger.Info("replay compared",
		"component", "cmd",
		"snapshot_last_index", snap.LastIndex,
		"snapshot_offset", snap.LogOffset,
		"tail_events", len(tail),
		"total_events", len(allEvents),
		"snapshot_tail_hash", recovered.Hash(),
		"full_replay_hash", full.Hash())

	if len(tail) >= len(allEvents) {
		return fmt.Errorf("snapshot covers no events, comparison would be trivial")
	}
	if recovered.Hash() != full.Hash() {
		return fmt.Errorf("hash mismatch: snapshot+tail %s != full replay %s", recovered.Hash(), full.Hash())
	}
	if recovered.LastIndex() != full.LastIndex() {
		return fmt.Errorf("last index mismatch: %d != %d", recovered.LastIndex(), full.LastIndex())
	}

	logger.Info("replay equivalence verified",
		"component", "cmd", "hash", full.Hash(), "last_index", full.LastIndex())
	return nil
}
