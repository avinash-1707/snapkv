package snapshot_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/avinash-1707/snapkv/internal/snapshot"
)

func TestSaveLoadRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		snap snapshot.Snapshot
	}{
		{
			name: "empty state",
			snap: snapshot.Snapshot{Data: map[string][]byte{}, LastIndex: 0, LogOffset: 0, Hash: "h0"},
		},
		{
			name: "some keys",
			snap: snapshot.Snapshot{
				Data:      map[string][]byte{"a": []byte("1"), "b": []byte("2")},
				LastIndex: 500,
				LogOffset: 12345,
				Hash:      "h1",
			},
		},
		{
			name: "binary and empty values",
			snap: snapshot.Snapshot{
				Data:      map[string][]byte{"bin": {0x00, 0xff, 0x10}, "empty": {}},
				LastIndex: 7,
				LogOffset: 99,
				Hash:      "h2",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "snapshot.json")
			if err := snapshot.Save(path, tc.snap); err != nil {
				t.Fatalf("save: %v", err)
			}

			got, err := snapshot.Load(path)
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if got.LastIndex != tc.snap.LastIndex || got.LogOffset != tc.snap.LogOffset || got.Hash != tc.snap.Hash {
				t.Fatalf("metadata mismatch: got %+v", got)
			}
			if len(got.Data) != len(tc.snap.Data) {
				t.Fatalf("got %d keys, want %d", len(got.Data), len(tc.snap.Data))
			}
			for k, want := range tc.snap.Data {
				if !bytes.Equal(got.Data[k], want) {
					t.Fatalf("key %q: got %v, want %v", k, got.Data[k], want)
				}
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	snap, err := snapshot.Load(filepath.Join(t.TempDir(), "snapshot.json"))
	if err != nil {
		t.Fatalf("missing snapshot must not error: %v", err)
	}
	if snap != nil {
		t.Fatalf("expected nil snapshot, got %+v", snap)
	}
}

// Crash simulated between temp write and rename: the previous snapshot must
// still be the one on disk and still be loadable.
func TestSaveInterruptedBeforeRenameKeepsPreviousSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.json")

	good := snapshot.Snapshot{
		Data:      map[string][]byte{"stable": []byte("v1")},
		LastIndex: 500,
		LogOffset: 1000,
		Hash:      "good",
	}
	if err := snapshot.Save(path, good); err != nil {
		t.Fatalf("save good: %v", err)
	}

	crash := errors.New("simulated crash")
	doomed := snapshot.Snapshot{
		Data:      map[string][]byte{"stable": []byte("v2"), "extra": []byte("v2")},
		LastIndex: 1000,
		LogOffset: 2000,
		Hash:      "doomed",
	}
	err := snapshot.SaveWithHook(path, doomed, func() error { return crash })
	if !errors.Is(err, crash) {
		t.Fatalf("expected simulated crash error, got %v", err)
	}

	got, err := snapshot.Load(path)
	if err != nil {
		t.Fatalf("previous snapshot must still load: %v", err)
	}
	if got.Hash != "good" || got.LastIndex != 500 || !bytes.Equal(got.Data["stable"], []byte("v1")) {
		t.Fatalf("previous snapshot was modified: %+v", got)
	}
	if _, ok := got.Data["extra"]; ok {
		t.Fatal("partial write leaked into the live snapshot")
	}

	if _, err := os.Stat(filepath.Join(dir, snapshot.TempName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temp file should be cleaned up, stat err = %v", err)
	}
}

func TestSaveOverwritesPreviousSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.json")

	if err := snapshot.Save(path, snapshot.Snapshot{Data: map[string][]byte{"a": []byte("1")}, LastIndex: 1, Hash: "h1"}); err != nil {
		t.Fatalf("save first: %v", err)
	}
	if err := snapshot.Save(path, snapshot.Snapshot{Data: map[string][]byte{"b": []byte("2")}, LastIndex: 2, Hash: "h2"}); err != nil {
		t.Fatalf("save second: %v", err)
	}

	got, err := snapshot.Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if got.Hash != "h2" || got.LastIndex != 2 {
		t.Fatalf("expected second snapshot, got %+v", got)
	}
	if _, ok := got.Data["a"]; ok {
		t.Fatal("stale key from first snapshot survived")
	}
}
