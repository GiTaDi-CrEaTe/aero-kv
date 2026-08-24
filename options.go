package aerokv

import (
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/wal"
)

// Options defines configuration parameters for an Aero-KV database instance.
type Options struct {
	Capacity        int
	MaxBytes        int64
	Shards          int
	EnableWAL       bool
	WALPath         string
	SyncPolicy      wal.SyncPolicy
	SyncInterval    time.Duration
	SweeperInterval time.Duration
}

// DefaultOptions provides balanced settings for embedded use.
func DefaultOptions(capacity int) Options {
	return Options{
		Capacity:        capacity,
		MaxBytes:        0,
		Shards:          32,
		EnableWAL:       false,
		WALPath:         "aero.wal",
		SyncPolicy:      wal.SyncPeriodic,
		SyncInterval:    50 * time.Millisecond,
		SweeperInterval: 500 * time.Millisecond,
	}
}

// Option configures an Options struct.
type Option func(*Options)

// WithCapacity sets the maximum key count capacity.
func WithCapacity(capacity int) Option {
	return func(o *Options) {
		o.Capacity = capacity
	}
}

// WithMaxBytes sets the maximum memory footprint in bytes.
func WithMaxBytes(maxBytes int64) Option {
	return func(o *Options) {
		o.MaxBytes = maxBytes
	}
}

// WithShards sets the number of concurrent storage shards (normalized to power of 2).
func WithShards(shards int) Option {
	return func(o *Options) {
		o.Shards = shards
	}
}

// WithWAL enables disk-backed Write-Ahead Logging.
func WithWAL(path string, policy wal.SyncPolicy) Option {
	return func(o *Options) {
		o.EnableWAL = true
		o.WALPath = path
		o.SyncPolicy = policy
	}
}

// WithSweeperInterval configures the active TTL cleaner tick rate.
func WithSweeperInterval(d time.Duration) Option {
	return func(o *Options) {
		o.SweeperInterval = d
	}
}
