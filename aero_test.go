package aerokv

import (
	"fmt"
	"path/filepath"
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
