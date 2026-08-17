// Package eventlog implements the write-ahead log: an append-only file of
// length-prefixed JSON events that tolerates a partially written tail.
package eventlog

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/avinash-1707/snapkv/internal/event"
)

// Frame layout on disk: [4-byte big-endian payload length][JSON payload].
const frameHeaderSize = 4

// MaxFrameSize bounds a single event so a corrupt length prefix cannot make
// the reader allocate an absurd buffer.
const MaxFrameSize = 8 << 20

type Log struct {
	path   string
	file   *os.File
	buf    *bufio.Writer
	offset int64
	logger *slog.Logger

	// poisoned is set by the first failed write; every later Append refuses.
	poisoned error
}

// Open creates or reopens the log at path in append mode.
func Open(path string, logger *slog.Logger) (*Log, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("eventlog: create dir: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("eventlog: open %s: %w", path, err)
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("eventlog: stat %s: %w", path, err)
	}
	l := &Log{
		path:   path,
		file:   file,
		buf:    bufio.NewWriter(file),
		offset: info.Size(),
		logger: logger.With("component", "eventlog"),
	}
	// Per-append fsync persists the file's contents, but the directory entry for
	// a freshly created log needs its own fsync — otherwise a crash can lose the
	// whole file along with every event already acknowledged as durable.
	if err := syncDir(filepath.Dir(path)); err != nil {
		file.Close()
		return nil, err
	}

	l.logger.Info("log opened", "path", path, "offset", l.offset)
	return l, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("eventlog: open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("eventlog: fsync dir: %w", err)
	}
	return nil
}

// Offset is the byte position one past the last durable frame, i.e. where the
// next frame will start. Snapshots record this so replay can skip the prefix
// the snapshot already covers.
func (l *Log) Offset() int64 { return l.offset }

func (l *Log) Path() string { return l.path }

// Append writes one event and does not return nil until it is on stable
// storage. Flush pushes the bytes out of the userspace buffer into the kernel;
// Sync forces the kernel to persist them. Returning before Sync would let the
// caller believe an event survived a power loss when it did not.
func (l *Log) Append(e event.Event) error {
	if l.poisoned != nil {
		return fmt.Errorf("eventlog: refusing append after earlier write failure: %w", l.poisoned)
	}

	payload, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("eventlog: marshal event %d: %w", e.Index, err)
	}
	if len(payload) > MaxFrameSize {
		return fmt.Errorf("eventlog: event %d is %d bytes, max %d", e.Index, len(payload), MaxFrameSize)
	}

	var header [frameHeaderSize]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if _, err := l.buf.Write(header[:]); err != nil {
		return l.fail(fmt.Errorf("eventlog: write header: %w", err))
	}
	if _, err := l.buf.Write(payload); err != nil {
		return l.fail(fmt.Errorf("eventlog: write payload: %w", err))
	}
	if err := l.buf.Flush(); err != nil {
		return l.fail(fmt.Errorf("eventlog: flush: %w", err))
	}
	if err := l.file.Sync(); err != nil {
		return l.fail(fmt.Errorf("eventlog: fsync: %w", err))
	}

	l.offset += frameHeaderSize + int64(len(payload))
	l.logger.Debug("event appended", "index", e.Index, "op", e.Type, "key", e.Key, "offset", l.offset)
	return nil
}

// fail rolls the file back to the last durable frame and refuses further
// appends. Without the rollback, l.offset would keep counting from a frame that
// never landed, and every snapshot taken afterwards would record a LogOffset
// pointing into the middle of a frame.
func (l *Log) fail(err error) error {
	l.poisoned = err
	l.buf.Reset(l.file)
	if truncErr := l.file.Truncate(l.offset); truncErr != nil {
		l.logger.Error("rollback to last durable frame failed", "offset", l.offset, "err", truncErr)
	}
	l.logger.Error("log write failed, log is now read-only", "offset", l.offset, "err", err)
	return err
}

// ReadFrom decodes every complete frame starting at offset. A truncated
// trailing frame is dropped without an error: a crash between the length
// prefix and the payload is expected, not corruption.
func (l *Log) ReadFrom(offset int64) ([]event.Event, error) {
	file, err := os.Open(l.path)
	if err != nil {
		return nil, fmt.Errorf("eventlog: open for read: %w", err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("eventlog: stat for read: %w", err)
	}
	size := info.Size()
	if offset < 0 || offset > size {
		return nil, fmt.Errorf("eventlog: offset %d outside log of size %d", offset, size)
	}

	reader := bufio.NewReader(io.NewSectionReader(file, offset, size-offset))
	remaining := size - offset
	pos := offset

	var events []event.Event
	var header [frameHeaderSize]byte
	for remaining > 0 {
		if remaining < frameHeaderSize {
			l.logger.Warn("dropping torn tail: incomplete length prefix", "offset", pos, "remaining", remaining)
			break
		}
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return events, fmt.Errorf("eventlog: read header at %d: %w", pos, err)
		}
		remaining -= frameHeaderSize

		length := int64(binary.BigEndian.Uint32(header[:]))
		// A zero or oversized length means the prefix itself is garbage — e.g.
		// zero-filled bytes from a crash. Treating it as a torn tail keeps
		// startup possible; erroring here would make the store unopenable.
		if length == 0 || length > MaxFrameSize {
			l.logger.Warn("dropping torn tail: implausible frame length", "offset", pos, "declared", length)
			break
		}
		if length > remaining {
			l.logger.Warn("dropping torn tail: payload shorter than declared",
				"offset", pos, "declared", length, "remaining", remaining)
			break
		}

		payload := make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return events, fmt.Errorf("eventlog: read payload at %d: %w", pos, err)
		}
		remaining -= length

		var e event.Event
		if err := json.Unmarshal(payload, &e); err != nil {
			// The frame was complete, so this is real corruption rather than a
			// torn write, and callers should see it.
			return events, fmt.Errorf("eventlog: decode event at %d: %w", pos, err)
		}
		events = append(events, e)
		pos += frameHeaderSize + length
	}

	l.logger.Info("log read", "from_offset", offset, "events", len(events), "end_offset", pos)
	return events, nil
}

func (l *Log) Close() error {
	if err := l.buf.Flush(); err != nil {
		l.file.Close()
		return fmt.Errorf("eventlog: flush on close: %w", err)
	}
	if err := l.file.Sync(); err != nil {
		l.file.Close()
		return fmt.Errorf("eventlog: fsync on close: %w", err)
	}
	return l.file.Close()
}
