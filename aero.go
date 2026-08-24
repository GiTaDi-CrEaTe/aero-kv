package aerokv

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
	"github.com/GiTaDi-CrEaTe/aero-kv/wal"
)

var (
	ErrDatabaseClosed = errors.New("aerokv: database is closed")
)

// DB represents an embedded, enterprise-grade, thread-safe key-value database engine.
type DB struct {
	store    *core.Store
	wal      *wal.WAL
	opts     Options
	isClosed atomic.Bool
}

// Open initializes a new embedded database with the given key capacity.
// For full configuration control, use OpenWithOptions.
func Open(capacity int) *DB {
	db, err := OpenWithOptions(WithCapacity(capacity))
	if err != nil {
		panic(fmt.Sprintf("aerokv: failed to initialize database: %v", err))
	}
	return db
}

// OpenWithOptions initializes a database using functional options.
func OpenWithOptions(optFuncs ...Option) (*DB, error) {
	opts := DefaultOptions(100000)
	for _, fn := range optFuncs {
		fn(&opts)
	}

	store := core.NewStoreWithOptions(opts.Capacity, opts.MaxBytes, opts.Shards, opts.SweeperInterval)

	var walLogger *wal.WAL
	if opts.EnableWAL && opts.WALPath != "" {
		// 1. Replay historical mutations into memory
		_, err := wal.Restore(opts.WALPath, store)
		if err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("aerokv: wal replay failed: %w", err)
		}

		// 2. Open WAL in append mode for future mutations
		walLogger, err = wal.Open(opts.WALPath, opts.SyncPolicy, opts.SyncInterval)
		if err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("aerokv: wal open failed: %w", err)
		}
	}

	return &DB{
		store: store,
		wal:   walLogger,
		opts:  opts,
	}, nil
}

// Set stores a string key-value pair safely across concurrent goroutines.
func (db *DB) Set(key, value string) {
	db.SetWithTTL(key, []byte(value), 0)
}

// SetBytes stores a binary key-value pair safely without expiration.
func (db *DB) SetBytes(key string, value []byte) {
	db.SetWithTTL(key, value, 0)
}

// SetWithTTL stores a key-value pair with a specified time-to-live duration.
func (db *DB) SetWithTTL(key string, value []byte, ttl time.Duration) {
	if db.isClosed.Load() {
		return
	}

	if db.wal != nil {
		_ = db.wal.AppendSet(key, value, ttl)
	}

	db.store.Set(key, value, ttl)
}

// Get retrieves a string value by key, returning false if not found or expired.
func (db *DB) Get(key string) (string, bool) {
	val, found := db.GetBytes(key)
	if !found {
		return "", false
	}
	return string(val), true
}

// GetBytes retrieves raw binary value by key, returning false if not found or expired.
func (db *DB) GetBytes(key string) ([]byte, bool) {
	if db.isClosed.Load() {
		return nil, false
	}
	return db.store.Get(key)
}

// Delete removes a key from the database. Returns true if key was found and removed.
func (db *DB) Delete(key string) bool {
	if db.isClosed.Load() {
		return false
	}

	if db.wal != nil {
		_ = db.wal.AppendDel(key)
	}

	return db.store.Delete(key)
}

// Exists checks if a key exists and has not expired.
func (db *DB) Exists(key string) bool {
	if db.isClosed.Load() {
		return false
	}
	return db.store.Exists(key)
}

// Expire sets or updates the TTL for an existing key.
func (db *DB) Expire(key string, ttl time.Duration) bool {
	if db.isClosed.Load() {
		return false
	}
	return db.store.Expire(key, ttl)
}

// TTL returns the remaining duration for a key.
// Returns (ttl, true) if key exists with TTL,
// Returns (-1, true) if key exists without TTL,
// Returns (-2, false) if key does not exist or has expired.
func (db *DB) TTL(key string) (time.Duration, bool) {
	if db.isClosed.Load() {
		return -2, false
	}
	return db.store.TTL(key)
}

// Keys returns all active keys matching a pattern (e.g., "*" or "user:*").
func (db *DB) Keys(pattern string) []string {
	if db.isClosed.Load() {
		return nil
	}
	return db.store.Keys(pattern)
}

// Flush removes all keys and truncates data across all shards.
func (db *DB) Flush() {
	if db.isClosed.Load() {
		return
	}

	if db.wal != nil {
		_ = db.wal.AppendFlush()
	}

	db.store.Flush()
}

// Compact creates a point-in-time snapshot and shrinks the on-disk Write-Ahead Log.
func (db *DB) Compact() error {
	if db.isClosed.Load() {
		return ErrDatabaseClosed
	}
	if db.wal == nil {
		return errors.New("aerokv: WAL is not enabled")
	}
	return db.wal.Compact(db.store)
}

// Stats returns metrics including keys count, memory usage, hit/miss ratios, and evictions.
func (db *DB) Stats() core.StoreStats {
	if db.isClosed.Load() {
		return core.StoreStats{}
	}
	return db.store.Stats()
}

// Close gracefully closes the WAL and shuts down background workers.
func (db *DB) Close() error {
	if !db.isClosed.CompareAndSwap(false, true) {
		return nil
	}

	var walErr error
	if db.wal != nil {
		walErr = db.wal.Close()
	}

	storeErr := db.store.Close()
	if walErr != nil {
		return walErr
	}
	return storeErr
}
