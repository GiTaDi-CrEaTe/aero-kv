package aerokv

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
	"github.com/GiTaDi-CrEaTe/aero-kv/telemetry"
	"github.com/GiTaDi-CrEaTe/aero-kv/wal"
)

var (
	ErrDatabaseClosed = errors.New("aerokv: database is closed")
)

// DB represents an embedded, enterprise-grade, thread-safe key-value database engine.
type DB struct {
	store    *core.Store
	wal      *wal.WAL
	metrics  *telemetry.Metrics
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
		store:   store,
		wal:     walLogger,
		metrics: telemetry.NewMetrics(),
		opts:    opts,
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

// Persist removes the expiration from a key, making it persistent forever.
func (db *DB) Persist(key string) bool {
	if db.isClosed.Load() {
		return false
	}
	ok := db.store.Persist(key)
	if ok && db.wal != nil {
		if val, exists := db.store.Get(key); exists {
			_ = db.wal.AppendSet(key, val, 0)
		}
	}
	return ok
}

// PExpire sets or updates the TTL for an existing key with millisecond precision.
func (db *DB) PExpire(key string, ttl time.Duration) bool {
	return db.Expire(key, ttl)
}

// PTTL returns the remaining millisecond-precision duration for a key.
func (db *DB) PTTL(key string) (time.Duration, bool) {
	return db.TTL(key)
}

// Incr atomically increments an integer value by 1.
func (db *DB) Incr(key string) (int64, error) {
	return db.IncrBy(key, 1)
}

// Decr atomically decrements an integer value by 1.
func (db *DB) Decr(key string) (int64, error) {
	return db.IncrBy(key, -1)
}

// IncrBy atomically increments an integer value by delta.
func (db *DB) IncrBy(key string, delta int64) (int64, error) {
	if db.isClosed.Load() {
		return 0, ErrDatabaseClosed
	}
	val, err := db.store.IncrBy(key, delta)
	if err != nil {
		return 0, err
	}
	if db.wal != nil {
		ttl, _ := db.store.TTL(key)
		if ttl < 0 {
			ttl = 0
		}
		_ = db.wal.AppendSet(key, []byte(strconv.FormatInt(val, 10)), ttl)
	}
	return val, nil
}

// DecrBy atomically decrements an integer value by delta.
func (db *DB) DecrBy(key string, delta int64) (int64, error) {
	return db.IncrBy(key, -delta)
}

// Append appends a binary value to an existing key's value. Returns new length.
func (db *DB) Append(key string, value []byte) int {
	if db.isClosed.Load() {
		return 0
	}
	newLen := db.store.Append(key, value)
	if db.wal != nil {
		if val, ok := db.store.Get(key); ok {
			ttl, _ := db.store.TTL(key)
			if ttl < 0 {
				ttl = 0
			}
			_ = db.wal.AppendSet(key, val, ttl)
		}
	}
	return newLen
}

// GetSet atomically sets a key to value and returns its previous value.
func (db *DB) GetSet(key string, value []byte) ([]byte, bool) {
	if db.isClosed.Load() {
		return nil, false
	}
	if db.wal != nil {
		_ = db.wal.AppendSet(key, value, 0)
	}
	return db.store.GetSet(key, value)
}

// MGet retrieves values for multiple keys in sequential order.
func (db *DB) MGet(keys ...string) [][]byte {
	if db.isClosed.Load() {
		return make([][]byte, len(keys))
	}
	return db.store.MGet(keys...)
}

// MSet inserts or updates multiple key-value pairs without expiration.
func (db *DB) MSet(pairs map[string][]byte) {
	db.MSetWithTTL(pairs, 0)
}

// MSetWithTTL inserts or updates multiple key-value pairs with an optional TTL.
func (db *DB) MSetWithTTL(pairs map[string][]byte, ttl time.Duration) {
	if db.isClosed.Load() {
		return
	}
	kvList := make([]core.KVPair, 0, len(pairs))
	for k, v := range pairs {
		kvList = append(kvList, core.KVPair{Key: k, Value: v, TTL: ttl})
		if db.wal != nil {
			_ = db.wal.AppendSet(k, v, ttl)
		}
	}
	db.store.MSet(kvList)
}

// MSetNX sets multiple keys only if NONE of the given keys exist.
func (db *DB) MSetNX(pairs map[string][]byte) bool {
	if db.isClosed.Load() {
		return false
	}
	kvList := make([]core.KVPair, 0, len(pairs))
	for k, v := range pairs {
		kvList = append(kvList, core.KVPair{Key: k, Value: v, TTL: 0})
	}
	ok := db.store.MSetNX(kvList)
	if ok && db.wal != nil {
		for k, v := range pairs {
			_ = db.wal.AppendSet(k, v, 0)
		}
	}
	return ok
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

// Metrics returns the lock-free telemetry metrics registry.
func (db *DB) Metrics() *telemetry.Metrics {
	return db.metrics
}

// Prometheus writes Prometheus-formatted metrics to the given writer.
func (db *DB) Prometheus(w io.Writer) error {
	if db.isClosed.Load() {
		return ErrDatabaseClosed
	}
	return db.metrics.WritePrometheus(w, db.store)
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
