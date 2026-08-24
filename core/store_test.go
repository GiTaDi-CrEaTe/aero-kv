package core

import (
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestStore_ConcurrentReadsAndWrites(t *testing.T) {
	store := NewStoreWithOptions(10000, 0, 16, 100*time.Millisecond)
	defer store.Close()

	var wg sync.WaitGroup
	workers := 50
	opsPerWorker := 200

	// Concurrent writes
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				key := fmt.Sprintf("worker_%d_key_%d", workerID, i)
				val := fmt.Sprintf("val_%d", i)
				store.Set(key, []byte(val), 0)
			}
		}(w)
	}

	// Concurrent reads
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				key := fmt.Sprintf("worker_%d_key_%d", workerID, i)
				store.Get(key)
			}
		}(w)
	}

	wg.Wait()

	stats := store.Stats()
	if stats.Writes != int64(workers*opsPerWorker) {
		t.Fatalf("Expected %d writes in stats, got %d", workers*opsPerWorker, stats.Writes)
	}
}

func TestStore_TTLActiveSweeper(t *testing.T) {
	// 50ms sweeper interval for fast test execution
	store := NewStoreWithOptions(1000, 0, 8, 50*time.Millisecond)
	defer store.Close()

	// Write keys with 100ms TTL
	for i := 0; i < 20; i++ {
		store.Set(fmt.Sprintf("temp_%d", i), []byte("val"), 80*time.Millisecond)
	}
	// Write persistent keys
	for i := 0; i < 10; i++ {
		store.Set(fmt.Sprintf("perm_%d", i), []byte("val"), 0)
	}

	stats := store.Stats()
	if stats.Keys != 30 {
		t.Fatalf("Expected 30 initial keys, got %d", stats.Keys)
	}

	// Wait for TTL expiration + sweeper cycle (180ms)
	time.Sleep(200 * time.Millisecond)

	stats = store.Stats()
	if stats.Keys != 10 {
		t.Fatalf("Expected 10 persistent keys after active sweeper, got %d", stats.Keys)
	}

	// Verify persistent keys are intact
	for i := 0; i < 10; i++ {
		val, found := store.GetString(fmt.Sprintf("perm_%d", i))
		if !found || val != "val" {
			t.Fatalf("Persistent key perm_%d missing or corrupted", i)
		}
	}
}

func TestStore_KeysAndPatternMatching(t *testing.T) {
	store := NewStore(100)
	defer store.Close()

	store.Set("user:100", []byte("a"), 0)
	store.Set("user:200", []byte("b"), 0)
	store.Set("session:abc", []byte("c"), 0)

	allKeys := store.Keys("*")
	if len(allKeys) != 3 {
		t.Fatalf("Expected 3 total keys, got %d", len(allKeys))
	}

	userKeys := store.Keys("user:*")
	if len(userKeys) != 2 {
		t.Fatalf("Expected 2 user keys, got %d", len(userKeys))
	}

	store.Flush()
	if len(store.Keys("*")) != 0 {
		t.Fatalf("Expected 0 keys after flush")
	}
}

func TestStore_ExpireAndTTLMethods(t *testing.T) {
	store := NewStore(100)
	defer store.Close()

	store.Set("item", []byte("data"), 0)

	ttl, exists := store.TTL("item")
	if !exists || ttl != -1 {
		t.Fatalf("Expected ttl=-1 (no expiry) for persistent key, got ttl=%v, exists=%v", ttl, exists)
	}

	ok := store.Expire("item", 2*time.Second)
	if !ok {
		t.Fatalf("Expected Expire to succeed")
	}

	ttl, exists = store.TTL("item")
	if !exists || ttl <= 0 || ttl > 2*time.Second {
		t.Fatalf("Expected remaining TTL ~2s, got %v", ttl)
	}
}

func TestStore_AtomicIncrAndDecr(t *testing.T) {
	store := NewStore(100)
	defer store.Close()

	// Initial Incr
	v, err := store.Incr("views")
	if err != nil || v != 1 {
		t.Fatalf("Expected views=1, got %d, err=%v", v, err)
	}

	// IncrBy 10
	v, err = store.IncrBy("views", 10)
	if err != nil || v != 11 {
		t.Fatalf("Expected views=11, got %d, err=%v", v, err)
	}

	// Decr
	v, err = store.Decr("views")
	if err != nil || v != 10 {
		t.Fatalf("Expected views=10, got %d, err=%v", v, err)
	}

	// DecrBy 5
	v, err = store.DecrBy("views", 5)
	if err != nil || v != 5 {
		t.Fatalf("Expected views=5, got %d, err=%v", v, err)
	}
}

func TestStore_AppendAndGetSet(t *testing.T) {
	store := NewStore(100)
	defer store.Close()

	n := store.Append("greeting", []byte("Hello"))
	if n != 5 {
		t.Fatalf("Expected length 5, got %d", n)
	}

	n = store.Append("greeting", []byte(", World!"))
	if n != 13 {
		t.Fatalf("Expected length 13, got %d", n)
	}

	val, found := store.GetString("greeting")
	if !found || val != "Hello, World!" {
		t.Fatalf("Expected 'Hello, World!', got %s", val)
	}

	oldVal, found := store.GetSet("greeting", []byte("Hola"))
	if !found || string(oldVal) != "Hello, World!" {
		t.Fatalf("Expected old value 'Hello, World!', got %s", string(oldVal))
	}

	val, _ = store.GetString("greeting")
	if val != "Hola" {
		t.Fatalf("Expected new value 'Hola', got %s", val)
	}
}

func TestStore_BatchMGetAndMSet(t *testing.T) {
	store := NewStore(100)
	defer store.Close()

	pairs := []KVPair{
		{Key: "k1", Value: []byte("v1")},
		{Key: "k2", Value: []byte("v2")},
		{Key: "k3", Value: []byte("v3")},
	}
	store.MSet(pairs)

	results := store.MGet("k1", "missing", "k3", "k2")
	if len(results) != 4 {
		t.Fatalf("Expected 4 results, got %d", len(results))
	}
	if string(results[0]) != "v1" {
		t.Fatalf("Expected v1, got %s", string(results[0]))
	}
	if results[1] != nil {
		t.Fatalf("Expected nil for missing key, got %s", string(results[1]))
	}
	if string(results[2]) != "v3" {
		t.Fatalf("Expected v3, got %s", string(results[2]))
	}
	if string(results[3]) != "v2" {
		t.Fatalf("Expected v2, got %s", string(results[3]))
	}
}

func TestStore_BatchMSetNX(t *testing.T) {
	store := NewStore(100)
	defer store.Close()

	pairs1 := []KVPair{
		{Key: "a", Value: []byte("1")},
		{Key: "b", Value: []byte("2")},
	}

	// Should succeed
	if !store.MSetNX(pairs1) {
		t.Fatalf("Expected MSetNX to succeed for new keys")
	}

	pairs2 := []KVPair{
		{Key: "c", Value: []byte("3")},
		{Key: "a", Value: []byte("100")}, // 'a' already exists
	}

	// Should fail because 'a' exists
	if store.MSetNX(pairs2) {
		t.Fatalf("Expected MSetNX to fail when a key exists")
	}

	// Verify 'c' was NOT inserted (atomicity)
	if store.Exists("c") {
		t.Fatalf("Expected 'c' to NOT be inserted after aborted MSetNX")
	}
	val, _ := store.GetString("a")
	if val != "1" {
		t.Fatalf("Expected 'a' to retain value '1', got %s", val)
	}
}

func TestStore_Persist(t *testing.T) {
	store := NewStore(100)
	defer store.Close()

	store.Set("tmp", []byte("val"), 1*time.Hour)
	ttl, _ := store.TTL("tmp")
	if ttl <= 0 {
		t.Fatalf("Expected positive TTL")
	}

	if !store.Persist("tmp") {
		t.Fatalf("Expected Persist to return true")
	}

	ttl, exists := store.TTL("tmp")
	if !exists || ttl != -1 {
		t.Fatalf("Expected key to be persistent (ttl=-1), got %v", ttl)
	}
}

func BenchmarkStore_ConcurrentWrites(b *testing.B) {
	store := NewStoreWithOptions(100000, 0, 32, 0)
	defer store.Close()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := "bench_key_" + strconv.Itoa(i)
			store.Set(key, []byte("bench_val"), 0)
			i++
		}
	})
}

func BenchmarkStore_ConcurrentReads(b *testing.B) {
	store := NewStoreWithOptions(100000, 0, 32, 0)
	defer store.Close()

	for i := 0; i < 10000; i++ {
		store.Set("bench_key_"+strconv.Itoa(i), []byte("bench_val"), 0)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			store.Get("bench_key_" + strconv.Itoa(i%10000))
			i++
		}
	})
}