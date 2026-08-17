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

// TempName is the staging file, deliberately in the same directory as the final
// snapshot so os.Rename stays within one filesystem and therefore atomic.
const TempName = "snapshot.tmp"

type Snapshot struct {
	Data      map[string][]byte `json:"data"`
	LastIndex uint64            `json:"last_index"`
	LogOffset int64             `json:"log_offset"`
	Hash      string            `json:"hash"`
}

// Save writes snap atomically: full contents to a temp file, fsync, then
// rename over the previous snapshot. A crash at any point leaves either the old
// snapshot or the new one intact — never a half-written file, which is why the
// snapshot is never written in place.
func Save(path string, snap Snapshot) error {
	return save(path, snap, nil)
}

// SaveWithHook is Save with an injection point that runs after the temp file is
// synced and before the rename. A hook returning an error simulates a crash in
// exactly the window the atomic rename exists to protect.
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
		os.Remove(tmp)
		return err
	}

	if beforeRename != nil {
		if err := beforeRename(); err != nil {
			os.Remove(tmp)
			return fmt.Errorf("snapshot: interrupted before rename: %w", err)
		}
	}

	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("snapshot: rename: %w", err)
	}

	// The rename is a directory change, so the directory itself needs syncing
	// for the swap to survive a crash.
	return syncDir(dir)
}

func writeTemp(tmp string, payload []byte) error {
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("snapshot: create temp: %w", err)
	}
	if _, err := file.Write(payload); err != nil {
		file.Close()
		return fmt.Errorf("snapshot: write temp: %w", err)
	}
	if err := file.Sync(); err != nil {
		file.Close()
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
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("snapshot: fsync dir: %w", err)
	}
	return nil
}

// Load returns (nil, nil) when no snapshot exists yet, which is the normal
// first-boot case.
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
