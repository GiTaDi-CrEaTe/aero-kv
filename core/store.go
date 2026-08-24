package core

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultShards          = 32
	DefaultSweeperInterval = 500 * time.Millisecond
)

// StoreStats aggregates statistics across all shards.
type StoreStats struct {
	Shards         int   `json:"shards"`
	Keys           int64 `json:"keys"`
	Bytes          int64 `json:"bytes"`
	Hits           int64 `json:"hits"`
	Misses         int64 `json:"misses"`
	Writes         int64 `json:"writes"`
	Deletes        int64 `json:"deletes"`
	Evictions      int64 `json:"evictions"`
	ExpiredCleaned int64 `json:"expired_cleaned"`
}

// Store is a highly-concurrent, sharded in-memory key-value database engine.
type Store struct {
	shards         []*Shard
	numShards      uint32
	mask           uint32
	stopSweeper    chan struct{}
	sweeperWg      sync.WaitGroup
	expiredCleaned int64
	mu             sync.Mutex
	isClosed       bool
}

// NewStore creates a new Store with the default shard count and total key capacity.
func NewStore(capacity int) *Store {
	return NewStoreWithOptions(capacity, 0, DefaultShards, DefaultSweeperInterval)
}

// NewStoreWithOptions initializes a Store with fine-grained tuning parameters.
func NewStoreWithOptions(totalCapacity int, totalMaxBytes int64, numShards int, sweeperInterval time.Duration) *Store {
	if numShards <= 0 {
		numShards = DefaultShards
	}
	// Normalize to power of 2 for fast bitwise masking
	numShards = nextPowerOf2(numShards)

	shardCapacity := 0
	if totalCapacity > 0 {
		shardCapacity = totalCapacity / numShards
		if shardCapacity < 1 {
			shardCapacity = 1
		}
	}

	var shardMaxBytes int64 = 0
	if totalMaxBytes > 0 {
		shardMaxBytes = totalMaxBytes / int64(numShards)
	}

	shards := make([]*Shard, numShards)
	for i := 0; i < numShards; i++ {
		shards[i] = NewShard(shardCapacity, shardMaxBytes)
	}

	s := &Store{
		shards:      shards,
		numShards:   uint32(numShards),
		mask:        uint32(numShards - 1),
		stopSweeper: make(chan struct{}),
	}

	if sweeperInterval > 0 {
		s.StartSweeper(sweeperInterval)
	}

	return s
}

func nextPowerOf2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// hashKey calculates a 32-bit FNV-1a hash of the key.
func (s *Store) hashKey(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h
}

func (s *Store) getShard(key string) *Shard {
	idx := s.hashKey(key) & s.mask
	return s.shards[idx]
}

// Get retrieves a binary value for the given key.
func (s *Store) Get(key string) ([]byte, bool) {
	entry, found := s.getShard(key).Get(key, time.Now())
	if !found {
		return nil, false
	}
	return entry.Value, true
}

// GetString retrieves a string value for the given key.
func (s *Store) GetString(key string) (string, bool) {
	val, found := s.Get(key)
	if !found {
		return "", false
	}
	return string(val), true
}

// Set inserts or updates a key-value entry with an optional TTL.
func (s *Store) Set(key string, value []byte, ttl time.Duration) {
	now := time.Now()
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}

	entry := &Entry{
		Key:       key,
		Value:     value,
		CreatedAt: now,
		ExpiresAt: expiresAt,
	}

	s.getShard(key).Set(entry)
}

// Put inserts a string key-value pair without expiration (backwards compatible).
func (s *Store) Put(key, value string) {
	s.Set(key, []byte(value), 0)
}

// Delete removes a key and returns true if it existed.
func (s *Store) Delete(key string) bool {
	return s.getShard(key).Delete(key)
}

// Exists checks whether a non-expired key exists in the store.
func (s *Store) Exists(key string) bool {
	_, found := s.getShard(key).Peek(key, time.Now())
	return found
}

// Expire updates the TTL of an existing key. Returns true if successful.
func (s *Store) Expire(key string, ttl time.Duration) bool {
	return s.getShard(key).Expire(key, ttl, time.Now())
}

// TTL returns the remaining duration for a key.
// Returns (ttl, true) if key exists with TTL,
// Returns (-1, true) if key exists without TTL,
// Returns (-2, false) if key does not exist or has expired.
func (s *Store) TTL(key string) (time.Duration, bool) {
	return s.getShard(key).TTL(key, time.Now())
}

// Keys returns all active keys matching a glob pattern (e.g., "*" or "user:*").
func (s *Store) Keys(pattern string) []string {
	now := time.Now()
	var result []string

	for _, shard := range s.shards {
		keys := shard.Keys(now)
		for _, k := range keys {
			if pattern == "" || pattern == "*" {
				result = append(result, k)
			} else if matched, _ := filepath.Match(pattern, k); matched {
				result = append(result, k)
			}
		}
	}
	return result
}

// Flush removes all items across all shards.
func (s *Store) Flush() {
	for _, shard := range s.shards {
		shard.Flush()
	}
}

// Entries returns a snapshot of all active entries across all shards.
func (s *Store) Entries() []*Entry {
	now := time.Now()
	var result []*Entry
	for _, shard := range s.shards {
		result = append(result, shard.Entries(now)...)
	}
	return result
}

// Stats returns aggregated performance and capacity metrics across all shards.
func (s *Store) Stats() StoreStats {
	var total StoreStats
	total.Shards = int(s.numShards)

	for _, shard := range s.shards {
		st := shard.Stats()
		total.Keys += st.Keys
		total.Bytes += st.Bytes
		total.Hits += st.Hits
		total.Misses += st.Misses
		total.Writes += st.Writes
		total.Deletes += st.Deletes
		total.Evictions += st.Evictions
	}
	total.ExpiredCleaned = atomic.LoadInt64(&s.expiredCleaned)
	return total
}

// StartSweeper initiates the background expiration cleaner goroutine.
func (s *Store) StartSweeper(interval time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isClosed || interval <= 0 {
		return
	}

	s.sweeperWg.Add(1)
	go func() {
		defer s.sweeperWg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-s.stopSweeper:
				return
			case now := <-ticker.C:
				s.cleanExpired(now)
			}
		}
	}()
}

func (s *Store) cleanExpired(now time.Time) {
	var cleaned int64
	for _, shard := range s.shards {
		cleaned += int64(shard.CleanExpired(now))
	}
	if cleaned > 0 {
		atomic.AddInt64(&s.expiredCleaned, cleaned)
	}
}

// Close stops background workers and releases resources.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.isClosed {
		s.mu.Unlock()
		return nil
	}
	s.isClosed = true
	close(s.stopSweeper)
	s.mu.Unlock()

	s.sweeperWg.Wait()
	return nil
}
