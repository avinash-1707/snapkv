package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/avinash-1707/snapkv/internal/event"
	"github.com/avinash-1707/snapkv/internal/snapshot"
	"github.com/avinash-1707/snapkv/internal/store"
)

const (
	crashChildEnv = "SNAPKV_CRASH_CHILD"
	crashDirEnv   = "SNAPKV_CRASH_DIR"
	crashInterval = 500
	crashAtIndex  = 730
	// Distinct from 1 so the parent can tell a real simulated crash apart from
	// the child failing for any other reason.
	crashExitCode    = 99
	crashClients     = 8
	crashOpsPerClien = 200
)

// TestCrashRecoveryHashEquivalence re-executes this test binary as a child that
// writes concurrently and is hard-killed with os.Exit past a snapshot. The
// parent then proves snapshot+tail replay and full-log replay agree on a
// sha256 of state — not merely that the state "looks right".
func TestCrashRecoveryHashEquivalence(t *testing.T) {
	if os.Getenv(crashChildEnv) == "1" {
		runCrashChild(t)
		return
	}

	dir := t.TempDir()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashRecoveryHashEquivalence$")
	child.Env = append(os.Environ(), crashChildEnv+"=1", crashDirEnv+"="+dir)
	var out bytes.Buffer
	child.Stdout = &out
	child.Stderr = &out

	err := child.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != crashExitCode {
		t.Fatalf("expected child to die with exit code %d, got %v\nchild output:\n%s",
			crashExitCode, err, out.String())
	}

	// Step 3: recover through the snapshot plus whatever tail survived.
	snap, err := snapshot.Load(filepath.Join(dir, store.SnapshotFileName))
	if err != nil {
		t.Fatalf("load snapshot: %v\nchild output:\n%s", err, out.String())
	}
	if snap == nil {
		t.Fatalf("child died before writing a snapshot\nchild output:\n%s", out.String())
	}
	if snap.LastIndex < crashInterval {
		t.Fatalf("snapshot last index %d, want at least %d", snap.LastIndex, crashInterval)
	}

	allEvents := readLog(t, dir)
	if uint64(len(allEvents)) <= snap.LastIndex {
		t.Fatalf("log holds %d events, expected events appended past snapshot index %d",
			len(allEvents), snap.LastIndex)
	}

	// The tail comes from the snapshot's byte offset, so this exercises the real
	// restart path rather than slicing the already-decoded log.
	tail := readLogFrom(t, dir, snap.LogOffset)
	recovered := store.Rebuild(snap, tail)

	// Step 4: independently replay every event from index zero.
	full := store.Rebuild(nil, allEvents)

	// Step 5: the actual proof.
	if recovered.Hash() != full.Hash() {
		t.Fatalf("snapshot+tail hash %s != full replay hash %s", recovered.Hash(), full.Hash())
	}
	if recovered.LastIndex() != full.LastIndex() {
		t.Fatalf("lastIndex %d != %d", recovered.LastIndex(), full.LastIndex())
	}
	if recovered.LastIndex() != allEvents[len(allEvents)-1].Index {
		t.Fatalf("lastIndex %d does not match final log index %d",
			recovered.LastIndex(), allEvents[len(allEvents)-1].Index)
	}

	// The snapshot's own recorded hash must match the state it restores to.
	if got := store.Rebuild(snap, nil).Hash(); got != snap.Hash {
		t.Fatalf("snapshot hash %s does not match restored state hash %s", snap.Hash, got)
	}

	t.Logf("crash at index %d, snapshot at %d, tail %d events, hash %s",
		allEvents[len(allEvents)-1].Index, snap.LastIndex, len(tail), full.Hash())
}

// runCrashChild is the subprocess half: concurrent writers, then a hard kill
// from inside the writer goroutine once the target index is durable.
func runCrashChild(t *testing.T) {
	dir := os.Getenv(crashDirEnv)
	if dir == "" {
		t.Fatalf("%s not set", crashDirEnv)
	}

	eng, err := store.Open(store.Config{
		Dir:              dir,
		Logger:           testLogger(),
		SnapshotInterval: crashInterval,
		CommandBuffer:    16,
		OnApplied: func(e event.Event) {
			// Hard kill from inside the writer: no flush, no snapshot, no
			// graceful drain — exactly what a power loss looks like.
			if e.Index >= crashAtIndex {
				os.Exit(crashExitCode)
			}
		},
	})
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}

	ctx := context.Background()
	go eng.Run(ctx)

	var wg sync.WaitGroup
	for c := 0; c < crashClients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < crashOpsPerClien; i++ {
				opID := fmt.Sprintf("c%02d-%04d", c, i)
				key := fmt.Sprintf("key-%03d", (c*crashOpsPerClien+i)%150)
				var err error
				if i%9 == 8 {
					err = eng.Delete(ctx, opID, key)
				} else {
					err = eng.Set(ctx, opID, key, []byte(opID))
				}
				if err != nil {
					fmt.Fprintf(os.Stderr, "child submit %s failed: %v\n", opID, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	t.Fatal("child completed without crashing")
}
