package core

import (
	"time"
)

// Entry represents a cached value with metadata for expiration and memory accounting.
type Entry struct {
	Key       string
	Value     []byte
	CreatedAt time.Time
	ExpiresAt time.Time // Zero value means no expiration
}

// IsExpired checks if the entry has passed its expiration time.
func (e *Entry) IsExpired(now time.Time) bool {
	if e.ExpiresAt.IsZero() {
		return false
	}
	return now.After(e.ExpiresAt)
}

// Size returns the approximate memory footprint in bytes.
func (e *Entry) Size() int64 {
	// Size of key string + value slice header/data + struct overhead
	return int64(len(e.Key) + len(e.Value) + 48)
}
