package wal

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
)

func TestWAL_BinarySafety(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := filepath.Join(tmpDir, "test.wal")

	walLogger, err := Open(walPath, SyncAlways, 0)
	if err != nil {
		t.Fatalf("Failed to open WAL: %v", err)
	}

	// Tricky payloads that broke the old CSV implementation:
	testCases := []struct {
		key string
		val []byte
	}{
		{"json:data", []byte(`{"name":"Aero, KV", "desc":"Fast, reliable\nand concurrent", "count": 100}`)},
		{"csv:line", []byte(`a,b,c,d,123,"quoted,value",456`)},
		{"newline:data", []byte("line1\nline2\r\nline3\n")},
		{"binary:nullbytes", []byte("\x00\x01\x02\xFF\xFE\x00\xAA\x55")},
		{"unicode:emoji", []byte("⚡🚀 Aero-KV database 数据库 データベース")},
	}

	for _, tc := range testCases {
		if err := walLogger.AppendSet(tc.key, tc.val, 0); err != nil {
			t.Fatalf("AppendSet failed for key %s: %v", tc.key, err)
		}
	}

	walLogger.AppendDel("csv:line")
	if err := walLogger.Close(); err != nil {
		t.Fatalf("Failed to close WAL: %v", err)
	}

	// Replay into fresh store
	store := core.NewStore(100)
	defer store.Close()

	loaded, err := Restore(walPath, store)
	if err != nil {
		t.Fatalf("Failed to restore WAL: %v", err)
	}

	if loaded != 6 { // 5 sets + 1 delete
		t.Fatalf("Expected 6 loaded ops, got %d", loaded)
	}

	// Verify data integrity
	for _, tc := range testCases {
		if tc.key == "csv:line" {
			if _, found := store.Get(tc.key); found {
				t.Fatalf("Expected key %s to be deleted", tc.key)
			}
			continue
		}

		val, found := store.Get(tc.key)
		if !found {
			t.Fatalf("Expected key %s to exist in restored store", tc.key)
		}
		if !bytes.Equal(val, tc.val) {
			t.Fatalf("Data mismatch for key %s.\nExpected: %v\nGot:      %v", tc.key, tc.val, val)
		}
	}
}

func TestWAL_Compaction(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := filepath.Join(tmpDir, "compact.wal")

	w, err := Open(walPath, SyncAlways, 0)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	store := core.NewStore(1000)
	defer store.Close()

	// Write 500 keys, then overwrite them 3 times, then delete 200 of them
	for i := 0; i < 500; i++ {
		key := "key"
		val := []byte("val_initial")
		store.Set(key, val, 0)
		_ = w.AppendSet(key, val, 0)
	}

	for i := 0; i < 200; i++ {
		key := "key"
		store.Delete(key)
		_ = w.AppendDel(key)
	}

	fiBefore, _ := os.Stat(walPath)

	// Perform WAL Compaction
	if err := w.Compact(store); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	fiAfter, _ := os.Stat(walPath)
	if fiAfter.Size() >= fiBefore.Size() {
		t.Fatalf("Expected WAL size to shrink after compaction. Before: %d, After: %d", fiBefore.Size(), fiAfter.Size())
	}

	_ = w.Close()

	// Restore from compacted WAL
	freshStore := core.NewStore(1000)
	defer freshStore.Close()

	replayed, err := Restore(walPath, freshStore)
	if err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	if replayed != int(freshStore.Stats().Keys) {
		t.Fatalf("Mismatch in replayed count and store keys: replayed=%d, keys=%d", replayed, freshStore.Stats().Keys)
	}
}

func TestWAL_CorruptedTailRecovery(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := filepath.Join(tmpDir, "corrupt.wal")

	w, err := Open(walPath, SyncAlways, 0)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	_ = w.AppendSet("k1", []byte("v1"), 0)
	_ = w.AppendSet("k2", []byte("v2"), 0)
	_ = w.Close()

	// Append corrupt garbage bytes to simulate sudden crash mid-write
	f, err := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("Open file failed: %v", err)
	}
	_, _ = f.Write([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x01})
	f.Close()

	store := core.NewStore(100)
	defer store.Close()

	// Restore should safely load valid records up to the corrupt tail
	loaded, err := Restore(walPath, store)
	if loaded != 2 {
		t.Fatalf("Expected 2 valid records recovered, got %d (err=%v)", loaded, err)
	}

	v1, _ := store.GetString("k1")
	v2, _ := store.GetString("k2")
	if v1 != "v1" || v2 != "v2" {
		t.Fatalf("Corrupted restored data")
	}
}

func TestWAL_TTLReplay(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := filepath.Join(tmpDir, "ttl.wal")

	w, err := Open(walPath, SyncAlways, 0)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	// Expired key (TTL 10ms)
	_ = w.AppendSet("expired_key", []byte("dead"), 10*time.Millisecond)
	// Persistent key
	_ = w.AppendSet("alive_key", []byte("alive"), 0)
	_ = w.Close()

	time.Sleep(30 * time.Millisecond)

	store := core.NewStore(100)
	defer store.Close()

	loaded, err := Restore(walPath, store)
	if err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	if loaded != 1 {
		t.Fatalf("Expected 1 alive key replayed, got %d", loaded)
	}

	if _, found := store.Get("expired_key"); found {
		t.Fatalf("Expired key should not exist after restore")
	}
	if val, found := store.GetString("alive_key"); !found || val != "alive" {
		t.Fatalf("Alive key not found")
	}
}
