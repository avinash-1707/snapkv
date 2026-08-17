package eventlog_test

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/avinash-1707/snapkv/internal/event"
	"github.com/avinash-1707/snapkv/internal/eventlog"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func openLog(t *testing.T) (*eventlog.Log, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.log")
	l, err := eventlog.Open(path, testLogger())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l, path
}

func makeEvents(count, valueSize int) []event.Event {
	base := time.Date(2024, 5, 1, 12, 0, 0, 0, time.UTC)
	events := make([]event.Event, 0, count)
	for i := 0; i < count; i++ {
		idx := uint64(i + 1)
		events = append(events, event.Event{
			ID:        event.NewID(idx),
			Type:      event.TypeSet,
			Key:       string(rune('a'+i%26)) + event.NewID(idx),
			Value:     bytes.Repeat([]byte{byte('v')}, valueSize),
			Timestamp: base.Add(time.Duration(i) * time.Second),
			Index:     idx,
		})
	}
	return events
}

func assertSameEvents(t *testing.T, want, got []event.Event) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("read %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Index != want[i].Index || got[i].Key != want[i].Key || got[i].Type != want[i].Type {
			t.Fatalf("event %d: got %+v, want %+v", i, got[i], want[i])
		}
		if !bytes.Equal(got[i].Value, want[i].Value) {
			t.Fatalf("event %d: value mismatch", i)
		}
		if !got[i].Timestamp.Equal(want[i].Timestamp) {
			t.Fatalf("event %d: timestamp %v, want %v", i, got[i].Timestamp, want[i].Timestamp)
		}
	}
}

func TestAppendAndReadFrom(t *testing.T) {
	tests := []struct {
		name      string
		count     int
		valueSize int
	}{
		{"empty log", 0, 0},
		{"single small event", 1, 4},
		{"many small events", 250, 8},
		{"few large events", 5, 64 << 10},
		{"empty values", 20, 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l, _ := openLog(t)
			want := makeEvents(tc.count, tc.valueSize)
			for _, e := range want {
				if err := l.Append(e); err != nil {
					t.Fatalf("append %d: %v", e.Index, err)
				}
			}

			got, err := l.ReadFrom(0)
			if err != nil {
				t.Fatalf("read from 0: %v", err)
			}
			assertSameEvents(t, want, got)
		})
	}
}

// A snapshot stores a byte offset, so reading from a mid-log offset must return
// exactly the events appended after that point.
func TestReadFromMidLogOffset(t *testing.T) {
	l, _ := openLog(t)
	events := makeEvents(10, 16)

	var offsetAfterFive int64
	for i, e := range events {
		if err := l.Append(e); err != nil {
			t.Fatalf("append: %v", err)
		}
		if i == 4 {
			offsetAfterFive = l.Offset()
		}
	}

	got, err := l.ReadFrom(offsetAfterFive)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	assertSameEvents(t, events[5:], got)
}

func TestReadFromRejectsOffsetBeyondLog(t *testing.T) {
	l, _ := openLog(t)
	if err := l.Append(makeEvents(1, 4)[0]); err != nil {
		t.Fatalf("append: %v", err)
	}
	if _, err := l.ReadFrom(l.Offset() + 1); err == nil {
		t.Fatal("expected error for offset past end of log")
	}
}

func TestTornTailIsDropped(t *testing.T) {
	const total = 5

	tests := []struct {
		name    string
		cutBack int // bytes removed from the end of the file
	}{
		{"one byte of payload lost", 1},
		{"most of payload lost", 10},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l, path := openLog(t)
			events := makeEvents(total, 32)
			for _, e := range events {
				if err := l.Append(e); err != nil {
					t.Fatalf("append: %v", err)
				}
			}

			if err := os.Truncate(path, l.Offset()-int64(tc.cutBack)); err != nil {
				t.Fatalf("truncate: %v", err)
			}

			got, err := l.ReadFrom(0)
			if err != nil {
				t.Fatalf("torn tail must not error: %v", err)
			}
			assertSameEvents(t, events[:total-1], got)
		})
	}
}

// A crash can also land inside the 4-byte length prefix itself.
func TestTornLengthPrefixIsDropped(t *testing.T) {
	l, path := openLog(t)
	events := makeEvents(3, 32)

	var offsetAfterTwo int64
	for i, e := range events {
		if err := l.Append(e); err != nil {
			t.Fatalf("append: %v", err)
		}
		if i == 1 {
			offsetAfterTwo = l.Offset()
		}
	}

	// Keep two whole frames plus two bytes of the third frame's header.
	if err := os.Truncate(path, offsetAfterTwo+2); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	got, err := l.ReadFrom(0)
	if err != nil {
		t.Fatalf("torn prefix must not error: %v", err)
	}
	assertSameEvents(t, events[:2], got)
}

// A crash can leave zero-filled bytes where a length prefix should be; that
// must not make the log unreadable.
func TestZeroLengthTrailingFrameIsDropped(t *testing.T) {
	l, path := openLog(t)
	events := makeEvents(2, 16)
	for _, e := range events {
		if err := l.Append(e); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	junk, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open for junk write: %v", err)
	}
	if _, err := junk.Write([]byte{0, 0, 0, 0}); err != nil {
		t.Fatalf("write junk: %v", err)
	}
	_ = junk.Close()

	got, err := l.ReadFrom(0)
	if err != nil {
		t.Fatalf("zero-length frame must not error: %v", err)
	}
	assertSameEvents(t, events, got)
}

// After a write failure the log must roll back to the last durable frame and
// refuse further appends, so the tracked offset can never outrun the file.
func TestAppendAfterFailureIsRefused(t *testing.T) {
	l, path := openLog(t)
	events := makeEvents(2, 16)
	if err := l.Append(events[0]); err != nil {
		t.Fatalf("append: %v", err)
	}
	durableOffset := l.Offset()

	// Closing the file underneath the writer is the simplest real write failure.
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := l.Append(events[1]); err == nil {
		t.Fatal("expected append to fail on a closed file")
	}
	if l.Offset() != durableOffset {
		t.Fatalf("offset moved to %d after a failed append, want %d", l.Offset(), durableOffset)
	}
	if err := l.Append(events[1]); err == nil {
		t.Fatal("expected append to be refused after a write failure")
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Size() != durableOffset {
		t.Fatalf("file size %d, want %d", info.Size(), durableOffset)
	}
}

func TestOpenResumesExistingLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "events.log")

	first, err := eventlog.Open(path, testLogger())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	events := makeEvents(4, 16)
	for _, e := range events {
		if err := first.Append(e); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	endOffset := first.Offset()
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	second, err := eventlog.Open(path, testLogger())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = second.Close() }()

	if second.Offset() != endOffset {
		t.Fatalf("reopened offset %d, want %d", second.Offset(), endOffset)
	}
	got, err := second.ReadFrom(0)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	assertSameEvents(t, events, got)
}
