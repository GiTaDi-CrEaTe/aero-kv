package core

import (
	"sync"
	"sync/atomic"
	"time"
)

// ShardStats holds metrics for an individual storage shard.
type ShardStats struct {
	Keys      int64
	Bytes     int64
	Hits      int64
	Misses    int64
	Writes    int64
	Deletes   int64
	Evictions int64
}

// Shard represents an isolated lock partition with its own LRU cache.
type Shard struct {
	mu        sync.Mutex
	lru       *LRUCache
	hits      int64
	misses    int64
	writes    int64
	deletes   int64
}

// NewShard initializes a single shard with the specified capacity and byte limits.
func NewShard(capacity int, maxBytes int64) *Shard {
	return &Shard{
		lru: NewLRU(capacity, maxBytes),
	}
}

// Get retrieves a key from the shard.
func (s *Shard) Get(key string, now time.Time) (*Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, found := s.lru.Get(key, now)
	if found {
		atomic.AddInt64(&s.hits, 1)
		return entry, true
	}

	atomic.AddInt64(&s.misses, 1)
	return nil, false
}

// Peek retrieves a key without updating its LRU position.
func (s *Shard) Peek(key string, now time.Time) (*Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, found := s.lru.Peek(key)
	if !found || entry.IsExpired(now) {
		return nil, false
	}
	return entry, true
}

// Set inserts or updates a key-value entry in the shard.
func (s *Shard) Set(entry *Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.lru.Put(entry)
	atomic.AddInt64(&s.writes, 1)
}

// Delete removes a key from the shard.
func (s *Shard) Delete(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, deleted := s.lru.Delete(key)
	if deleted {
		atomic.AddInt64(&s.deletes, 1)
	}
	return deleted
}

// Expire sets or updates the expiration for a key.
func (s *Shard) Expire(key string, ttl time.Duration, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, found := s.lru.Peek(key)
	if !found || entry.IsExpired(now) {
		return false
	}

	if ttl > 0 {
		entry.ExpiresAt = now.Add(ttl)
	} else {
		entry.ExpiresAt = time.Time{} // Persist forever
	}
	return true
}

// TTL returns the remaining time to live for a key.
// Returns (ttl, true) if key exists and has TTL,
// Returns (-1, true) if key exists with no TTL,
// Returns (-2, false) if key does not exist or has expired.
func (s *Shard) TTL(key string, now time.Time) (time.Duration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, found := s.lru.Peek(key)
	if !found || entry.IsExpired(now) {
		return -2, false
	}

	if entry.ExpiresAt.IsZero() {
		return -1, true
	}

	remaining := entry.ExpiresAt.Sub(now)
	if remaining <= 0 {
		return -2, false
	}
	return remaining, true
}

// Persist removes expiration from a key in this shard.
func (s *Shard) Persist(key string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.lru.Persist(key, now)
}

// IncrBy atomically increments an integer value in the shard.
func (s *Shard) IncrBy(key string, delta int64, now time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	val, err := s.lru.IncrBy(key, delta, now)
	if err == nil {
		atomic.AddInt64(&s.writes, 1)
	}
	return val, err
}

// Append appends bytes to a key's value in the shard.
func (s *Shard) Append(key string, val []byte, now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	newLen := s.lru.Append(key, val, now)
	atomic.AddInt64(&s.writes, 1)
	return newLen
}

// GetSet atomically sets the key to val and returns its old value.
func (s *Shard) GetSet(key string, val []byte, now time.Time) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	oldVal, found := s.lru.GetSet(key, val, now)
	atomic.AddInt64(&s.writes, 1)
	if found {
		atomic.AddInt64(&s.hits, 1)
	} else {
		atomic.AddInt64(&s.misses, 1)
	}
	return oldVal, found
}

// Flush clears all data in this shard.
func (s *Shard) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.lru.Flush()
}

// Keys returns all active keys in this shard.
func (s *Shard) Keys(now time.Time) []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.lru.Keys(now)
}

// Entries returns all active entries in this shard.
func (s *Shard) Entries(now time.Time) []*Entry {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.lru.Entries(now)
}

// CleanExpired purges expired keys from this shard.
func (s *Shard) CleanExpired(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.lru.CleanExpired(now)
}

// Stats returns a snapshot of metrics for this shard.
func (s *Shard) Stats() ShardStats {
	s.mu.Lock()
	defer s.mu.Unlock()

	return ShardStats{
		Keys:      int64(s.lru.Len()),
		Bytes:     s.lru.Bytes(),
		Hits:      atomic.LoadInt64(&s.hits),
		Misses:    atomic.LoadInt64(&s.misses),
		Writes:    atomic.LoadInt64(&s.writes),
		Deletes:   atomic.LoadInt64(&s.deletes),
		Evictions: s.lru.EvictionCount(),
	}
}
