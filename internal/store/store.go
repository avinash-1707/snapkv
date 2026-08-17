// Package store holds the in-memory state machine, its replay logic and the
// single-writer engine that is the only thing allowed to mutate it.
package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"sort"

	"github.com/avinash-1707/snapkv/internal/event"
	"github.com/avinash-1707/snapkv/internal/snapshot"
)

// Store is not safe for concurrent use by design: exactly one goroutine (the
// engine's writer) touches it, so it carries no mutex.
type Store struct {
	data      map[string][]byte
	lastIndex uint64
}

func New() *Store {
	return &Store{data: make(map[string][]byte)}
}

// Rebuild restores state from a snapshot (may be nil) and then applies the
// events logged after that snapshot, in order.
func Rebuild(snap *snapshot.Snapshot, tail []event.Event) *Store {
	s := New()
	if snap != nil {
		for k, v := range snap.Data {
			s.data[k] = bytes.Clone(v)
		}
		s.lastIndex = snap.LastIndex
	}
	for _, e := range tail {
		s.Apply(e)
	}
	return s
}

// Apply mutates state for one event. It is total on purpose — replay must never
// fail partway through a log, so an unrecognized type is skipped rather than
// panicking.
func (s *Store) Apply(e event.Event) {
	switch e.Type {
	case event.TypeSet:
		s.data[e.Key] = bytes.Clone(e.Value)
	case event.TypeDelete:
		delete(s.data, e.Key)
	}
	if e.Index > s.lastIndex {
		s.lastIndex = e.Index
	}
}

// Hash is the determinism check the whole project rests on. Go randomizes map
// iteration order, so keys are sorted before hashing; without the sort the same
// state would hash differently on every run.
func (s *Store) Hash() string {
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write(s.data[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Store) LastIndex() uint64 { return s.lastIndex }

func (s *Store) Len() int { return len(s.data) }

func (s *Store) Get(key string) ([]byte, bool) {
	v, ok := s.data[key]
	if !ok {
		return nil, false
	}
	return bytes.Clone(v), true
}

// Export copies current state into a snapshot value. logOffset must be the log
// position matching this state, i.e. taken right after the last applied event
// was appended.
func (s *Store) Export(logOffset int64) snapshot.Snapshot {
	data := make(map[string][]byte, len(s.data))
	for k, v := range s.data {
		data[k] = bytes.Clone(v)
	}
	return snapshot.Snapshot{
		Data:      data,
		LastIndex: s.lastIndex,
		LogOffset: logOffset,
		Hash:      s.Hash(),
	}
}
