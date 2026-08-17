// Package snapshot persists a point-in-time copy of store state so replay only
// has to read the log written after that point.
package snapshot

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// TempName lives in the same directory as the final snapshot so os.Rename stays
// within one filesystem, which is what makes it atomic.
const TempName = "snapshot.tmp"

type Snapshot struct {
	Data      map[string][]byte `json:"data"`
	LastIndex uint64            `json:"last_index"`
	LogOffset int64             `json:"log_offset"`
	Hash      string            `json:"hash"`
}

// Save writes to a temp file, fsyncs it, then renames it over the previous
// snapshot. A crash leaves either the old snapshot or the new one, never a
// half-written file — which is why nothing is written in place.
func Save(path string, snap Snapshot) error {
	return save(path, snap, nil)
}

// SaveWithHook runs beforeRename after the temp file is synced, so a test can
// crash inside the exact window the rename protects.
func SaveWithHook(path string, snap Snapshot, beforeRename func() error) error {
	return save(path, snap, beforeRename)
}

func save(path string, snap Snapshot, beforeRename func() error) error {
	payload, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("snapshot: marshal: %w", err)
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("snapshot: create dir: %w", err)
	}
	tmp := filepath.Join(dir, TempName)

	if err := writeTemp(tmp, payload); err != nil {
		_ = os.Remove(tmp)
		return err
	}

	if beforeRename != nil {
		if err := beforeRename(); err != nil {
			_ = os.Remove(tmp)
			return fmt.Errorf("snapshot: interrupted before rename: %w", err)
		}
	}

	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("snapshot: rename: %w", err)
	}

	// The rename is a directory change, so the directory needs its own fsync for
	// the swap to survive a crash.
	return syncDir(dir)
}

func writeTemp(tmp string, payload []byte) error {
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("snapshot: create temp: %w", err)
	}
	if _, err := file.Write(payload); err != nil {
		_ = file.Close()
		return fmt.Errorf("snapshot: write temp: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("snapshot: fsync temp: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("snapshot: close temp: %w", err)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("snapshot: open dir: %w", err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("snapshot: fsync dir: %w", err)
	}
	return nil
}

// Load returns (nil, nil) when no snapshot exists yet — the first-boot case.
func Load(path string) (*Snapshot, error) {
	payload, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("snapshot: read %s: %w", path, err)
	}

	var snap Snapshot
	if err := json.Unmarshal(payload, &snap); err != nil {
		return nil, fmt.Errorf("snapshot: decode %s: %w", path, err)
	}
	if snap.Data == nil {
		snap.Data = make(map[string][]byte)
	}
	return &snap, nil
}
