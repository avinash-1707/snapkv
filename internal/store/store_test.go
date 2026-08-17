package store_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/avinash-1707/snapkv/internal/event"
	"github.com/avinash-1707/snapkv/internal/store"
)

// fixedEvents builds a reproducible mixed Set/Delete stream.
func fixedEvents(count, keySpace int) []event.Event {
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	events := make([]event.Event, 0, count)
	for i := 0; i < count; i++ {
		idx := uint64(i + 1)
		key := fmt.Sprintf("key-%03d", i%keySpace)
		e := event.Event{
			ID:        event.NewID(idx),
			Type:      event.TypeSet,
			Key:       key,
			Value:     []byte(fmt.Sprintf("value-%d", i)),
			Timestamp: base.Add(time.Duration(i) * time.Millisecond),
			Index:     idx,
		}
		if i%7 == 6 {
			e.Type = event.TypeDelete
			e.Value = nil
		}
		events = append(events, e)
	}
	return events
}

func TestReplayIsDeterministic(t *testing.T) {
	tests := []struct {
		name      string
		count     int
		keySpace  int
		wantEmpty bool
	}{
		{"no events", 0, 1, true},
		{"single set", 1, 1, false},
		{"overwrites same key", 50, 1, false},
		{"wide key space", 750, 200, false},
		{"deletes dominate", 100, 3, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			events := fixedEvents(tc.count, tc.keySpace)

			first := store.Rebuild(nil, events)
			second := store.Rebuild(nil, events)

			if first.Hash() != second.Hash() {
				t.Fatalf("hash differs between replays:\n%s\n%s", first.Hash(), second.Hash())
			}
			if first.LastIndex() != second.LastIndex() {
				t.Fatalf("lastIndex differs: %d vs %d", first.LastIndex(), second.LastIndex())
			}
			if tc.wantEmpty != (first.Len() == 0) {
				t.Fatalf("len = %d, wantEmpty = %v", first.Len(), tc.wantEmpty)
			}
		})
	}
}

// Same final state reached through different insertion orders must hash the
// same — this is what sorting keys before hashing buys.
func TestHashIndependentOfInsertionOrder(t *testing.T) {
	keys := []string{"alpha", "beta", "gamma", "delta"}

	forward := store.New()
	for i, k := range keys {
		forward.Apply(event.Event{Type: event.TypeSet, Key: k, Value: []byte(k), Index: uint64(i + 1)})
	}

	reverse := store.New()
	for i := len(keys) - 1; i >= 0; i-- {
		k := keys[i]
		reverse.Apply(event.Event{Type: event.TypeSet, Key: k, Value: []byte(k), Index: uint64(len(keys) - i)})
	}

	if forward.Hash() != reverse.Hash() {
		t.Fatalf("hash depends on insertion order:\n%s\n%s", forward.Hash(), reverse.Hash())
	}
}

func TestHashDetectsStateDifference(t *testing.T) {
	a := store.New()
	a.Apply(event.Event{Type: event.TypeSet, Key: "k", Value: []byte("v1"), Index: 1})

	b := store.New()
	b.Apply(event.Event{Type: event.TypeSet, Key: "k", Value: []byte("v2"), Index: 1})

	if a.Hash() == b.Hash() {
		t.Fatal("different values produced the same hash")
	}
}

// Snapshot at event k plus the remaining tail must be indistinguishable from
// replaying the whole log.
func TestSnapshotPlusTailEqualsFullReplay(t *testing.T) {
	tests := []struct {
		name       string
		count      int
		keySpace   int
		cutAtEvent int
	}{
		{"cut at start", 40, 5, 0},
		{"cut in middle", 40, 5, 20},
		{"cut before last event", 40, 5, 39},
		{"cut at end", 40, 5, 40},
		{"large log", 1200, 200, 500},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			events := fixedEvents(tc.count, tc.keySpace)

			full := store.Rebuild(nil, events)

			// Snapshot taken after cutAtEvent events, then replay the rest.
			partial := store.Rebuild(nil, events[:tc.cutAtEvent])
			snap := partial.Export(0)
			recovered := store.Rebuild(&snap, events[tc.cutAtEvent:])

			if recovered.Hash() != full.Hash() {
				t.Fatalf("snapshot+tail hash %s != full replay hash %s", recovered.Hash(), full.Hash())
			}
			if recovered.LastIndex() != full.LastIndex() {
				t.Fatalf("lastIndex %d != %d", recovered.LastIndex(), full.LastIndex())
			}
		})
	}
}

func TestApplyDeleteRemovesKey(t *testing.T) {
	s := store.New()
	s.Apply(event.Event{Type: event.TypeSet, Key: "k", Value: []byte("v"), Index: 1})
	if _, ok := s.Get("k"); !ok {
		t.Fatal("key missing after Set")
	}

	s.Apply(event.Event{Type: event.TypeDelete, Key: "k", Index: 2})
	if _, ok := s.Get("k"); ok {
		t.Fatal("key present after Delete")
	}
	if s.LastIndex() != 2 {
		t.Fatalf("lastIndex = %d, want 2", s.LastIndex())
	}
}

// Export must copy, so later mutations cannot reach into a snapshot already
// handed to the caller.
func TestExportIsDetached(t *testing.T) {
	s := store.New()
	s.Apply(event.Event{Type: event.TypeSet, Key: "k", Value: []byte("v1"), Index: 1})

	snap := s.Export(64)
	s.Apply(event.Event{Type: event.TypeSet, Key: "k", Value: []byte("v2"), Index: 2})

	if string(snap.Data["k"]) != "v1" {
		t.Fatalf("snapshot mutated to %q", snap.Data["k"])
	}
	if snap.LastIndex != 1 || snap.LogOffset != 64 {
		t.Fatalf("unexpected snapshot metadata: %+v", snap)
	}
}
