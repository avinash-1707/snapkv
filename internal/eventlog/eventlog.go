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
	l.logger.Info("log opened", "path", path, "offset", l.offset)
	return l, nil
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
		return fmt.Errorf("eventlog: write header: %w", err)
	}
	if _, err := l.buf.Write(payload); err != nil {
		return fmt.Errorf("eventlog: write payload: %w", err)
	}
	if err := l.buf.Flush(); err != nil {
		return fmt.Errorf("eventlog: flush: %w", err)
	}
	if err := l.file.Sync(); err != nil {
		return fmt.Errorf("eventlog: fsync: %w", err)
	}

	l.offset += frameHeaderSize + int64(len(payload))
	l.logger.Debug("event appended", "index", e.Index, "op", e.Type, "key", e.Key, "offset", l.offset)
	return nil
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
