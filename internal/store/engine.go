package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"

	"github.com/avinash-1707/snapkv/internal/clock"
	"github.com/avinash-1707/snapkv/internal/event"
	"github.com/avinash-1707/snapkv/internal/eventlog"
	"github.com/avinash-1707/snapkv/internal/snapshot"
)

// SnapshotInterval is how many applied events trigger an automatic snapshot,
// which is what keeps replay time bounded.
const SnapshotInterval = 500

const (
	LogFileName      = "events.log"
	SnapshotFileName = "snapshot.json"
)

// ErrEngineClosed is returned to callers that submit after shutdown began.
var ErrEngineClosed = errors.New("store: engine closed")

// command kinds. cmdSnapshot rides the same channel as mutations so an explicit
// snapshot still runs on the writer goroutine.
const cmdSnapshot = "Snapshot"

type command struct {
	kind   string
	opID   string
	key    string
	value  []byte
	result chan error
}

type Config struct {
	Dir              string
	Clock            clock.Clock
	Logger           *slog.Logger
	SnapshotInterval int
	CommandBuffer    int
	// OnApplied runs on the writer goroutine after an event is durable and
	// applied. Used by the crash scenario to kill the process at a known index.
	OnApplied func(e event.Event)
}

// Engine owns the log and the store. Every mutation funnels through cmds, and
// only the goroutine running Run reads from it — that channel is the entire
// concurrency control, which is why neither the map nor the log needs a mutex.
type Engine struct {
	cmds   chan command
	log    *eventlog.Log
	store  *Store
	clk    clock.Clock
	logger *slog.Logger

	snapshotPath     string
	snapshotInterval int

	// writer-goroutine-only state
	nextIndex     uint64
	sinceSnapshot int
	onApplied     func(e event.Event)

	// lifecycle coordination (the only shared state, hence the only lock)
	mu       sync.RWMutex
	closed   bool
	inflight sync.WaitGroup
	stopped  chan struct{}
}

// Open restores state from the newest snapshot plus the log tail after it, then
// returns an engine ready to run.
func Open(cfg Config) (*Engine, error) {
	if cfg.Dir == "" {
		return nil, errors.New("store: Config.Dir is required")
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.RealClock{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.SnapshotInterval <= 0 {
		cfg.SnapshotInterval = SnapshotInterval
	}
	if cfg.CommandBuffer < 0 {
		cfg.CommandBuffer = 0
	}

	logger := cfg.Logger.With("component", "store")

	log, err := eventlog.Open(filepath.Join(cfg.Dir, LogFileName), cfg.Logger)
	if err != nil {
		return nil, err
	}

	snapshotPath := filepath.Join(cfg.Dir, SnapshotFileName)
	snap, err := snapshot.Load(snapshotPath)
	if err != nil {
		log.Close()
		return nil, err
	}

	var startOffset int64
	if snap != nil {
		startOffset = snap.LogOffset
	}
	tail, err := log.ReadFrom(startOffset)
	if err != nil {
		log.Close()
		return nil, err
	}

	if err := validateRestore(snap, tail); err != nil {
		log.Close()
		return nil, err
	}

	st := Rebuild(snap, tail)
	logger.Info("state restored",
		"from_snapshot", snap != nil,
		"snapshot_last_index", snapshotLastIndex(snap),
		"tail_events", len(tail),
		"last_index", st.LastIndex(),
		"keys", st.Len(),
		"hash", st.Hash())

	return &Engine{
		cmds:             make(chan command, cfg.CommandBuffer),
		log:              log,
		store:            st,
		clk:              cfg.Clock,
		logger:           logger,
		snapshotPath:     snapshotPath,
		snapshotInterval: cfg.SnapshotInterval,
		nextIndex:        st.LastIndex() + 1,
		onApplied:        cfg.OnApplied,
		stopped:          make(chan struct{}),
	}, nil
}

func snapshotLastIndex(snap *snapshot.Snapshot) uint64 {
	if snap == nil {
		return 0
	}
	return snap.LastIndex
}

// validateRestore refuses to start on state that replay cannot vouch for. A
// silently short tail would make the writer reuse indexes already in the log,
// and a snapshot that no longer matches its own hash is corrupt.
func validateRestore(snap *snapshot.Snapshot, tail []event.Event) error {
	if snap != nil {
		if got := Rebuild(snap, nil).Hash(); got != snap.Hash {
			return fmt.Errorf("store: snapshot hash %s does not match its contents (%s)", snap.Hash, got)
		}
	}

	expected := snapshotLastIndex(snap) + 1
	for _, e := range tail {
		if e.Index != expected {
			return fmt.Errorf("store: log tail jumps to index %d, expected %d", e.Index, expected)
		}
		expected++
	}
	return nil
}

// Run is the single writer. It must be called exactly once, from one goroutine;
// it is the only code path that appends to the log or mutates the store.
func (e *Engine) Run(ctx context.Context) {
	defer close(e.stopped)
	e.logger.Info("writer started", "next_index", e.nextIndex)

	for {
		select {
		case cmd := <-e.cmds:
			e.handle(cmd)
		case <-ctx.Done():
			e.drain()
			e.logger.Info("writer stopped", "last_index", e.store.LastIndex(), "hash", e.store.Hash())
			return
		}
	}
}

// drain closes the door on new submissions, then keeps serving commands until
// every caller that already got past the door has been answered. Without this,
// a caller blocked on an unbuffered send would hang forever at shutdown.
func (e *Engine) drain() {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()

	drained := make(chan struct{})
	go func() {
		e.inflight.Wait()
		close(drained)
	}()

	for {
		select {
		case cmd := <-e.cmds:
			e.handle(cmd)
		case <-drained:
			return
		}
	}
}

func (e *Engine) handle(cmd command) {
	if cmd.kind == cmdSnapshot {
		cmd.result <- e.writeSnapshot()
		return
	}

	ev := event.Event{
		ID:        event.NewID(e.nextIndex),
		Type:      cmd.kind,
		Key:       cmd.key,
		Value:     cmd.value,
		Timestamp: e.clk.Now(),
		Index:     e.nextIndex,
	}

	// Append only returns nil once fsync has completed, so the ack below is a
	// genuine durability promise, not just an in-memory one.
	if err := e.log.Append(ev); err != nil {
		// SIMPLIFIED: a real system would halt the writer here, since a failed
		// append may have left a partial frame; replay drops it as a torn tail
		// only if it is the last frame in the log.
		e.logger.Error("append failed", "op_id", cmd.opID, "index", ev.Index, "err", err)
		cmd.result <- err
		return
	}

	e.nextIndex++
	e.store.Apply(ev)
	e.sinceSnapshot++
	cmd.result <- nil

	if e.sinceSnapshot >= e.snapshotInterval {
		if err := e.writeSnapshot(); err != nil {
			e.logger.Error("automatic snapshot failed", "index", ev.Index, "err", err)
		}
	}

	if e.onApplied != nil {
		e.onApplied(ev)
	}
}

// writeSnapshot runs on the writer goroutine, so the exported state and the log
// offset it records cannot drift apart.
func (e *Engine) writeSnapshot() error {
	snap := e.store.Export(e.log.Offset())
	if err := snapshot.Save(e.snapshotPath, snap); err != nil {
		return err
	}
	e.sinceSnapshot = 0
	e.logger.Info("snapshot written",
		"last_index", snap.LastIndex, "log_offset", snap.LogOffset, "keys", len(snap.Data), "hash", snap.Hash)
	return nil
}

func (e *Engine) Set(ctx context.Context, opID, key string, value []byte) error {
	return e.submit(ctx, command{kind: event.TypeSet, opID: opID, key: key, value: value})
}

func (e *Engine) Delete(ctx context.Context, opID, key string) error {
	return e.submit(ctx, command{kind: event.TypeDelete, opID: opID, key: key})
}

// SnapshotNow requests an out-of-band snapshot.
func (e *Engine) SnapshotNow(ctx context.Context) error {
	return e.submit(ctx, command{kind: cmdSnapshot, opID: "snapshot-now"})
}

func (e *Engine) submit(ctx context.Context, cmd command) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// Registering as in-flight before releasing the lock is what makes the
	// writer's drain loop wait for this command.
	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return ErrEngineClosed
	}
	e.inflight.Add(1)
	e.mu.RUnlock()
	defer e.inflight.Done()

	cmd.result = make(chan error, 1)
	select {
	case e.cmds <- cmd:
	case <-ctx.Done():
		return ctx.Err()
	}

	// Once the command is on the channel it will be handled, so the result is
	// awaited unconditionally: abandoning it here would leave the caller unsure
	// whether the write happened.
	return <-cmd.result
}

// Wait blocks until the writer goroutine has exited.
func (e *Engine) Wait() { <-e.stopped }

// State is only safe to read after Wait returns, since the writer owns it while
// Run is executing.
func (e *Engine) State() *Store { return e.store }

// Close flushes and closes the log. Call it after Wait.
func (e *Engine) Close() error {
	if err := e.log.Close(); err != nil {
		return fmt.Errorf("store: close log: %w", err)
	}
	return nil
}
