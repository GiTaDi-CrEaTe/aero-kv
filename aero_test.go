package aerokv

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/wal"
)

func TestDB_BasicOperations(t *testing.T) {
	db := Open(1000)
	defer db.Close()

	// Set & Get
	db.Set("key1", "value1")
	val, found := db.Get("key1")
	if !found || val != "value1" {
		t.Fatalf("Expected value1, got %s", val)
	}

	// Exists
	if !db.Exists("key1") {
		t.Fatalf("Expected key1 to exist")
	}

	// Delete
	if !db.Delete("key1") {
		t.Fatalf("Expected successful delete")
	}
	if db.Exists("key1") {
		t.Fatalf("Expected key1 to be deleted")
	}

	// Binary Safety
	binData := []byte{0x00, 0xFF, 0x42, 0x11}
	db.SetBytes("binKey", binData)
	gotBin, found := db.GetBytes("binKey")
	if !found || len(gotBin) != len(binData) {
		t.Fatalf("Failed to store binary data")
	}
}

func TestDB_WALPersistenceAcrossRestarts(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := filepath.Join(tmpDir, "persist.wal")

	// 1. First DB session: write data
	db1, err := OpenWithOptions(
		WithCapacity(5000),
		WithWAL(walPath, wal.SyncAlways),
	)
	if err != nil {
		t.Fatalf("Open DB1 failed: %v", err)
	}

	for i := 0; i < 50; i++ {
		db1.Set(fmt.Sprintf("user:%d", i), fmt.Sprintf("Alice_%d", i))
	}
	db1.Delete("user:10") // Delete one key to test delete replay

	if err := db1.Close(); err != nil {
		t.Fatalf("Close DB1 failed: %v", err)
	}

	// 2. Second DB session: reopen and verify recovered state
	db2, err := OpenWithOptions(
		WithCapacity(5000),
		WithWAL(walPath, wal.SyncAlways),
	)
	if err != nil {
		t.Fatalf("Open DB2 failed: %v", err)
	}
	defer db2.Close()

	if db2.Exists("user:10") {
		t.Fatalf("user:10 should have been deleted")
	}

	for i := 0; i < 50; i++ {
		if i == 10 {
			continue
		}
		val, found := db2.Get(fmt.Sprintf("user:%d", i))
		if !found || val != fmt.Sprintf("Alice_%d", i) {
			t.Fatalf("Mismatch for user:%d. Got %s", i, val)
		}
	}
}

func TestDB_TTLAndSweeper(t *testing.T) {
	db, err := OpenWithOptions(
		WithCapacity(1000),
		WithSweeperInterval(20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	db.SetWithTTL("tempKey", []byte("tempVal"), 50*time.Millisecond)

	val, found := db.Get("tempKey")
	if !found || val != "tempVal" {
		t.Fatalf("Expected tempVal")
	}

	time.Sleep(100 * time.Millisecond)

	_, found = db.Get("tempKey")
	if found {
		t.Fatalf("Expected tempKey to have expired")
	}
}

func TestDB_ConcurrentStress(t *testing.T) {
	db := Open(10000)
	defer db.Close()

	var wg sync.WaitGroup
	routines := 20
	ops := 100

	for r := 0; r < routines; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				k := fmt.Sprintf("r_%d_k_%d", id, i)
				db.Set(k, "v")
				db.Get(k)
			}
		}(r)
	}

	wg.Wait()

	st := db.Stats()
	if st.Writes != int64(routines*ops) {
		t.Fatalf("Expected %d writes, got %d", routines*ops, st.Writes)
	}
}

func TestDB_AtomicIncrDecr(t *testing.T) {
	db := Open(1000)
	defer db.Close()

	val, err := db.Incr("page:views")
	if err != nil || val != 1 {
		t.Fatalf("Expected 1, got %d, err=%v", val, err)
	}

	val, err = db.IncrBy("page:views", 99)
	if err != nil || val != 100 {
		t.Fatalf("Expected 100, got %d, err=%v", val, err)
	}

	val, err = db.Decr("page:views")
	if err != nil || val != 99 {
		t.Fatalf("Expected 99, got %d, err=%v", val, err)
	}

	val, err = db.DecrBy("page:views", 50)
	if err != nil || val != 49 {
		t.Fatalf("Expected 49, got %d, err=%v", val, err)
	}
}

func TestDB_AppendGetSetPersist(t *testing.T) {
	db := Open(1000)
	defer db.Close()

	n := db.Append("log", []byte("INFO: Start\n"))
	if n != 12 {
		t.Fatalf("Expected 12, got %d", n)
	}

	n = db.Append("log", []byte("INFO: End\n"))
	if n != 22 {
		t.Fatalf("Expected 22, got %d", n)
	}

	oldVal, found := db.GetSet("log", []byte("RESET"))
	if !found || string(oldVal) != "INFO: Start\nINFO: End\n" {
		t.Fatalf("Expected old log, got %s", string(oldVal))
	}

	val, _ := db.Get("log")
	if val != "RESET" {
		t.Fatalf("Expected RESET, got %s", val)
	}

	db.SetWithTTL("temp", []byte("data"), 1*time.Hour)
	if !db.Persist("temp") {
		t.Fatalf("Expected persist to return true")
	}
	ttl, _ := db.TTL("temp")
	if ttl != -1 {
		t.Fatalf("Expected persistent ttl=-1, got %v", ttl)
	}
}

func TestDB_BatchOperations(t *testing.T) {
	db := Open(1000)
	defer db.Close()

	pairs := map[string][]byte{
		"alpha": []byte("1"),
		"beta":  []byte("2"),
		"gamma": []byte("3"),
	}
	db.MSet(pairs)

	res := db.MGet("alpha", "beta", "missing", "gamma")
	if len(res) != 4 {
		t.Fatalf("Expected 4 items, got %d", len(res))
	}
	if string(res[0]) != "1" || string(res[1]) != "2" || res[2] != nil || string(res[3]) != "3" {
		t.Fatalf("Unexpected MGet output: %v", res)
	}

	// MSetNX conflict
	conflicting := map[string][]byte{
		"alpha": []byte("100"),
		"delta": []byte("4"),
	}
	if db.MSetNX(conflicting) {
		t.Fatalf("Expected MSetNX to fail on conflict")
	}
	if db.Exists("delta") {
		t.Fatalf("Expected delta not to exist")
	}

	// MSetNX success
	nonConflicting := map[string][]byte{
		"delta":   []byte("4"),
		"epsilon": []byte("5"),
	}
	if !db.MSetNX(nonConflicting) {
		t.Fatalf("Expected MSetNX to succeed")
	}
	if !db.Exists("delta") || !db.Exists("epsilon") {
		t.Fatalf("Expected delta and epsilon to exist")
	}
}

func TestDB_TelemetryAndPrometheus(t *testing.T) {
	db := Open(1000)
	defer db.Close()

	db.Set("tele_key", "tele_val")
	db.Get("tele_key")

	if db.Metrics() == nil {
		t.Fatalf("Expected db.Metrics() to be non-nil")
	}

	var buf bytes.Buffer
	err := db.Prometheus(&buf)
	if err != nil {
		t.Fatalf("db.Prometheus failed: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "aerokv_uptime_seconds") || !strings.Contains(out, "aerokv_keys_total 1") {
		t.Fatalf("Prometheus output missing expected keys. Output:\n%s", out)
	}
}

