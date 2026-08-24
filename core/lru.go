package core

import (
	"errors"
	"strconv"
	"time"
)

var (
	ErrNotAnInteger = errors.New("value is not an integer or out of range")
)

// Node is an element in the doubly-linked LRU list.
type Node struct {
	entry *Entry
	prev  *Node
	next  *Node
}

// LRUCache implements a high-performance, binary-safe, O(1) LRU eviction policy.
// It is designed to be embedded within a synchronized shard or used standalone.
type LRUCache struct {
	capacity      int               // Max number of entries (0 or negative means unlimited)
	maxBytes      int64             // Max memory in bytes (0 or negative means unlimited)
	currentBytes  int64             // Current tracked memory usage in bytes
	items         map[string]*Node  // Hash map for O(1) key lookups
	head          *Node             // Sentinel head (MRU is head.next)
	tail          *Node             // Sentinel tail (LRU is tail.prev)
	evictionCount int64             // Total evictions performed
}

// NewLRU creates a new LRUCache instance.
func NewLRU(capacity int, maxBytes int64) *LRUCache {
	c := &LRUCache{
		capacity:     capacity,
		maxBytes:     maxBytes,
		currentBytes: 0,
		items:        make(map[string]*Node),
		head:         &Node{},
		tail:         &Node{},
	}
	c.head.next = c.tail
	c.tail.prev = c.head
	return c
}

// Len returns the number of active items in the cache.
func (c *LRUCache) Len() int {
	return len(c.items)
}

// Bytes returns the current estimated memory consumption in bytes.
func (c *LRUCache) Bytes() int64 {
	return c.currentBytes
}

// EvictionCount returns the number of evicted keys since creation.
func (c *LRUCache) EvictionCount() int64 {
	return c.evictionCount
}

// Get retrieves an entry by key and marks it as most recently used.
// If the entry has expired, it is removed and (nil, false) is returned.
func (c *LRUCache) Get(key string, now time.Time) (*Entry, bool) {
	node, exists := c.items[key]
	if !exists {
		return nil, false
	}

	if node.entry.IsExpired(now) {
		c.removeNode(node)
		delete(c.items, key)
		c.currentBytes -= node.entry.Size()
		return nil, false
	}

	c.moveToHead(node)
	return node.entry, true
}

// Peek returns an entry without updating its LRU position or checking expiration.
func (c *LRUCache) Peek(key string) (*Entry, bool) {
	node, exists := c.items[key]
	if !exists {
		return nil, false
	}
	return node.entry, true
}

// Put inserts or updates an entry, triggering LRU evictions if capacity or memory thresholds are exceeded.
func (c *LRUCache) Put(entry *Entry) *Entry {
	if entry == nil {
		return nil
	}

	node, exists := c.items[entry.Key]
	if exists {
		oldEntry := node.entry
		c.currentBytes -= oldEntry.Size()
		node.entry = entry
		c.currentBytes += entry.Size()
		c.moveToHead(node)
		c.enforceCapacity()
		return oldEntry
	}

	// New entry insertion
	node = &Node{entry: entry}
	c.items[entry.Key] = node
	c.insertAtHead(node)
	c.currentBytes += entry.Size()

	c.enforceCapacity()
	return nil
}

// Delete removes an entry from the cache by key.
func (c *LRUCache) Delete(key string) (*Entry, bool) {
	node, exists := c.items[key]
	if !exists {
		return nil, false
	}

	c.removeNode(node)
	delete(c.items, key)
	c.currentBytes -= node.entry.Size()
	return node.entry, true
}

// Flush removes all items from the cache.
func (c *LRUCache) Flush() {
	c.items = make(map[string]*Node)
	c.head.next = c.tail
	c.tail.prev = c.head
	c.currentBytes = 0
}

// Keys returns all active non-expired keys.
func (c *LRUCache) Keys(now time.Time) []string {
	keys := make([]string, 0, len(c.items))
	for k, node := range c.items {
		if !node.entry.IsExpired(now) {
			keys = append(keys, k)
		}
	}
	return keys
}

// Entries returns all active non-expired entries.
func (c *LRUCache) Entries(now time.Time) []*Entry {
	entries := make([]*Entry, 0, len(c.items))
	for _, node := range c.items {
		if !node.entry.IsExpired(now) {
			entries = append(entries, node.entry)
		}
	}
	return entries
}

// CleanExpired removes all expired items and returns the number of cleaned entries.
func (c *LRUCache) CleanExpired(now time.Time) int {
	cleaned := 0
	for key, node := range c.items {
		if node.entry.IsExpired(now) {
			c.removeNode(node)
			delete(c.items, key)
			c.currentBytes -= node.entry.Size()
			cleaned++
		}
	}
	return cleaned
}

// IncrBy increments the integer value of a key by delta.
// If key does not exist or has expired, it is created with delta.
func (c *LRUCache) IncrBy(key string, delta int64, now time.Time) (int64, error) {
	node, exists := c.items[key]
	if !exists || node.entry.IsExpired(now) {
		if exists {
			c.removeNode(node)
			delete(c.items, key)
			c.currentBytes -= node.entry.Size()
		}
		newValStr := strconv.FormatInt(delta, 10)
		entry := &Entry{
			Key:       key,
			Value:     []byte(newValStr),
			CreatedAt: now,
			ExpiresAt: time.Time{},
		}
		c.Put(entry)
		return delta, nil
	}

	val, err := strconv.ParseInt(string(node.entry.Value), 10, 64)
	if err != nil {
		return 0, ErrNotAnInteger
	}

	newVal := val + delta
	newValStr := strconv.FormatInt(newVal, 10)
	c.currentBytes -= int64(len(node.entry.Value))
	node.entry.Value = []byte(newValStr)
	c.currentBytes += int64(len(node.entry.Value))
	c.moveToHead(node)
	c.enforceCapacity()

	return newVal, nil
}

// Append appends a binary value to an existing key's value.
// If key does not exist or has expired, it creates the key with the given value.
// Returns the new length of the value.
func (c *LRUCache) Append(key string, val []byte, now time.Time) int {
	node, exists := c.items[key]
	if !exists || node.entry.IsExpired(now) {
		if exists {
			c.removeNode(node)
			delete(c.items, key)
			c.currentBytes -= node.entry.Size()
		}
		entry := &Entry{
			Key:       key,
			Value:     append([]byte(nil), val...),
			CreatedAt: now,
			ExpiresAt: time.Time{},
		}
		c.Put(entry)
		return len(val)
	}

	c.currentBytes -= int64(len(node.entry.Value))
	node.entry.Value = append(node.entry.Value, val...)
	c.currentBytes += int64(len(node.entry.Value))
	c.moveToHead(node)
	c.enforceCapacity()
	return len(node.entry.Value)
}

// GetSet atomically sets key to value and returns its previous value.
func (c *LRUCache) GetSet(key string, val []byte, now time.Time) ([]byte, bool) {
	node, exists := c.items[key]
	if !exists || node.entry.IsExpired(now) {
		if exists {
			c.removeNode(node)
			delete(c.items, key)
			c.currentBytes -= node.entry.Size()
		}
		entry := &Entry{
			Key:       key,
			Value:     append([]byte(nil), val...),
			CreatedAt: now,
			ExpiresAt: time.Time{},
		}
		c.Put(entry)
		return nil, false
	}

	oldVal := append([]byte(nil), node.entry.Value...)
	c.currentBytes -= int64(len(node.entry.Value))
	node.entry.Value = append([]byte(nil), val...)
	c.currentBytes += int64(len(node.entry.Value))
	node.entry.ExpiresAt = time.Time{} // Clear TTL on GetSet
	c.moveToHead(node)
	c.enforceCapacity()
	return oldVal, true
}

// Persist removes the expiration from a key.
// Returns true if expiration was removed, false if key didn't exist, was expired, or had no expiration.
func (c *LRUCache) Persist(key string, now time.Time) bool {
	node, exists := c.items[key]
	if !exists || node.entry.IsExpired(now) {
		return false
	}
	if node.entry.ExpiresAt.IsZero() {
		return false
	}
	node.entry.ExpiresAt = time.Time{}
	return true
}

func (c *LRUCache) insertAtHead(node *Node) {
	node.prev = c.head
	node.next = c.head.next
	c.head.next.prev = node
	c.head.next = node
}

func (c *LRUCache) removeNode(node *Node) {
	if node == nil || node == c.head || node == c.tail {
		return
	}
	if node.prev != nil {
		node.prev.next = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	}
	node.prev = nil
	node.next = nil
}

func (c *LRUCache) moveToHead(node *Node) {
	if node == nil || node == c.head || node == c.tail {
		return
	}
	if c.head.next == node {
		return // Already at head
	}
	// Detach
	if node.prev != nil {
		node.prev.next = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	}
	// Insert at head
	c.insertAtHead(node)
}

func (c *LRUCache) enforceCapacity() {
	// Enforce item count limit
	if c.capacity > 0 {
		for len(c.items) > c.capacity {
			if !c.evictLRU() {
				break
			}
		}
	}

	// Enforce memory byte limit
	if c.maxBytes > 0 {
		for c.currentBytes > c.maxBytes && len(c.items) > 0 {
			if !c.evictLRU() {
				break
			}
		}
	}
}

func (c *LRUCache) evictLRU() bool {
	lruNode := c.tail.prev
	if lruNode == nil || lruNode == c.head {
		return false // Empty cache
	}

	c.removeNode(lruNode)
	delete(c.items, lruNode.entry.Key)
	c.currentBytes -= lruNode.entry.Size()
	c.evictionCount++
	return true
}
