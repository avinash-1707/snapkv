// Package event defines the durable record shared by the log, snapshots and
// the in-memory state machine.
package event

import (
	"fmt"
	"time"
)

const (
	TypeSet    = "Set"
	TypeDelete = "Delete"
)

type Event struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	Key       string    `json:"key"`
	Value     []byte    `json:"value,omitempty"`
	Timestamp time.Time `json:"timestamp"`
	Index     uint64    `json:"index"`
}

// NewID derives an ID from the log index instead of generating a UUID: the
// single writer already serializes index assignment, so indexes are unique
// without extra entropy, and the same event stream produces the same IDs on
// every run — a random UUID would make logs differ byte-for-byte between runs.
func NewID(index uint64) string {
	return fmt.Sprintf("evt-%012d", index)
}
