package core

import (
	"strconv"
	"testing"
	"time"
)

func TestLRU_BasicOperations(t *testing.T) {
	cache := NewLRU(5, 0)

	// Test Put and Get
	e1 := &Entry{Key: "user:1", Value: []byte("Alice")}
	cache.Put(e1)

	got, found := cache.Get("user:1", time.Now())
	if !found || string(got.Value) != "Alice" {
		t.Fatalf("Expected 'Alice', got %v (found=%v)", got, found)
	}

	// Test Peek without modifying LRU order
	got, found = cache.Peek("user:1")
	if !found || string(got.Value) != "Alice" {
		t.Fatalf("Expected 'Alice' on Peek, got %v", got)
	}

	// Test Update
	e1Update := &Entry{Key: "user:1", Value: []byte("Alice-Updated")}
	cache.Put(e1Update)

	got, found = cache.Get("user:1", time.Now())
	if !found || string(got.Value) != "Alice-Updated" {
		t.Fatalf("Expected 'Alice-Updated', got %v", got)
	}

	// Test Delete
	deleted, ok := cache.Delete("user:1")
	if !ok || string(deleted.Value) != "Alice-Updated" {
		t.Fatalf("Expected successful deletion of 'user:1', got %v (ok=%v)", deleted, ok)
	}

	_, found = cache.Get("user:1", time.Now())
	if found {
		t.Fatalf("Expected 'user:1' to be deleted")
	}
}

func TestLRU_EvictionOrder(t *testing.T) {
	cache := NewLRU(3, 0)

	cache.Put(&Entry{Key: "k1", Value: []byte("v1")})
	cache.Put(&Entry{Key: "k2", Value: []byte("v2")})
	cache.Put(&Entry{Key: "k3", Value: []byte("v3")})

	// Access k1 so k2 becomes LRU
	cache.Get("k1", time.Now())

	// Insert k4, triggering eviction of k2
	cache.Put(&Entry{Key: "k4", Value: []byte("v4")})

	if _, found := cache.Get("k2", time.Now()); found {
		t.Fatalf("Expected k2 to be evicted")
	}
	if _, found := cache.Get("k1", time.Now()); !found {
		t.Fatalf("Expected k1 to survive")
	}
	if _, found := cache.Get("k3", time.Now()); !found {
		t.Fatalf("Expected k3 to survive")
	}
	if _, found := cache.Get("k4", time.Now()); !found {
		t.Fatalf("Expected k4 to be present")
	}
	if cache.EvictionCount() != 1 {
		t.Fatalf("Expected eviction count 1, got %d", cache.EvictionCount())
	}
}

func TestLRU_ByteCapacityLimit(t *testing.T) {
	// Each entry has size = len(key) + len(val) + 48
	// "k1" + "v1" + 48 = 52 bytes
	// Max bytes = 110 (fits 2 entries, 3rd will evict)
	cache := NewLRU(0, 110)

	cache.Put(&Entry{Key: "k1", Value: []byte("v1")})
	cache.Put(&Entry{Key: "k2", Value: []byte("v2")})

	if cache.Len() != 2 {
		t.Fatalf("Expected 2 items, got %d", cache.Len())
	}

	// Adding k3 should evict k1
	cache.Put(&Entry{Key: "k3", Value: []byte("v3")})

	if _, found := cache.Get("k1", time.Now()); found {
		t.Fatalf("Expected k1 to be evicted due to memory byte limits")
	}
	if cache.Len() > 2 {
		t.Fatalf("Expected length <= 2, got %d", cache.Len())
	}
}

func TestLRU_TTLPassiveExpiration(t *testing.T) {
	cache := NewLRU(10, 0)
	now := time.Now()

	cache.Put(&Entry{
		Key:       "expiring",
		Value:     []byte("temp"),
		ExpiresAt: now.Add(50 * time.Millisecond),
	})

	// Immediate fetch should succeed
	if _, found := cache.Get("expiring", now); !found {
		t.Fatalf("Expected 'expiring' to be found before TTL")
	}

	// Fetch after expiration should fail and prune
	future := now.Add(100 * time.Millisecond)
	if _, found := cache.Get("expiring", future); found {
		t.Fatalf("Expected 'expiring' to have expired")
	}

	if cache.Len() != 0 {
		t.Fatalf("Expected cache to be empty after passive eviction, got %d", cache.Len())
	}
}

func TestLRU_CleanExpired(t *testing.T) {
	cache := NewLRU(10, 0)
	now := time.Now()

	for i := 0; i < 5; i++ {
		cache.Put(&Entry{
			Key:       "exp_" + strconv.Itoa(i),
			Value:     []byte("val"),
			ExpiresAt: now.Add(10 * time.Millisecond),
		})
	}
	for i := 0; i < 5; i++ {
		cache.Put(&Entry{
			Key:   "perm_" + strconv.Itoa(i),
			Value: []byte("val"),
		})
	}

	if cache.Len() != 10 {
		t.Fatalf("Expected 10 items initially, got %d", cache.Len())
	}

	cleaned := cache.CleanExpired(now.Add(50 * time.Millisecond))
	if cleaned != 5 {
		t.Fatalf("Expected 5 cleaned items, got %d", cleaned)
	}
	if cache.Len() != 5 {
		t.Fatalf("Expected 5 remaining items, got %d", cache.Len())
	}
}

func TestLRU_EdgeCases(t *testing.T) {
	// Zero capacity
	cache := NewLRU(0, 0)
	cache.Put(&Entry{Key: "a", Value: []byte("1")})
	cache.Put(&Entry{Key: "b", Value: []byte("2")})
	if cache.Len() != 2 {
		t.Fatalf("Expected 2 items for unbounded cache, got %d", cache.Len())
	}

	// Flush
	cache.Flush()
	if cache.Len() != 0 || cache.Bytes() != 0 {
		t.Fatalf("Expected empty cache after flush")
	}
}

func TestLRU_IncrBy(t *testing.T) {
	cache := NewLRU(10, 0)
	now := time.Now()

	// New key increments from 0
	val, err := cache.IncrBy("counter", 5, now)
	if err != nil || val != 5 {
		t.Fatalf("Expected counter=5, got %d, err=%v", val, err)
	}

	// Increment existing key
	val, err = cache.IncrBy("counter", 10, now)
	if err != nil || val != 15 {
		t.Fatalf("Expected counter=15, got %d, err=%v", val, err)
	}

	// Decrement existing key
	val, err = cache.IncrBy("counter", -3, now)
	if err != nil || val != 12 {
		t.Fatalf("Expected counter=12, got %d, err=%v", val, err)
	}

	// Invalid integer format
	cache.Put(&Entry{Key: "str", Value: []byte("notanumber"), CreatedAt: now})
	_, err = cache.IncrBy("str", 1, now)
	if err == nil {
		t.Fatalf("Expected error for non-integer increment")
	}
}

func TestLRU_AppendAndGetSet(t *testing.T) {
	cache := NewLRU(10, 0)
	now := time.Now()

	// Append to new key
	newLen := cache.Append("msg", []byte("Hello"), now)
	if newLen != 5 {
		t.Fatalf("Expected length 5, got %d", newLen)
	}

	// Append to existing key
	newLen = cache.Append("msg", []byte(" World"), now)
	if newLen != 11 {
		t.Fatalf("Expected length 11, got %d", newLen)
	}

	entry, found := cache.Get("msg", now)
	if !found || string(entry.Value) != "Hello World" {
		t.Fatalf("Expected 'Hello World', got %s", string(entry.Value))
	}

	// GetSet on existing key
	oldVal, found := cache.GetSet("msg", []byte("New Value"), now)
	if !found || string(oldVal) != "Hello World" {
		t.Fatalf("Expected oldVal='Hello World', got %s", string(oldVal))
	}

	entry, _ = cache.Get("msg", now)
	if string(entry.Value) != "New Value" {
		t.Fatalf("Expected 'New Value', got %s", string(entry.Value))
	}

	// GetSet on non-existing key
	oldVal, found = cache.GetSet("brand_new", []byte("Initial"), now)
	if found || oldVal != nil {
		t.Fatalf("Expected found=false for new key")
	}
}

func TestLRU_Persist(t *testing.T) {
	cache := NewLRU(10, 0)
	now := time.Now()

	cache.Put(&Entry{
		Key:       "temp",
		Value:     []byte("data"),
		CreatedAt: now,
		ExpiresAt: now.Add(10 * time.Second),
	})

	if !cache.Persist("temp", now) {
		t.Fatalf("Expected persist to succeed")
	}

	// Calling persist again on already persistent key should return false
	if cache.Persist("temp", now) {
		t.Fatalf("Expected persist to return false on already persistent key")
	}

	// Non-existent key
	if cache.Persist("ghost", now) {
		t.Fatalf("Expected persist to return false for ghost key")
	}
}