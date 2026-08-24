package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
)

// SyncPolicy defines how aggressively the WAL flushes mutations to physical disk.
type SyncPolicy int

const (
	// SyncAlways calls fsync on every single mutation (maximum durability, lowest throughput).
	SyncAlways SyncPolicy = iota
	// SyncPeriodic flushes buffered mutations at a fixed time interval in the background (recommended for high throughput).
	SyncPeriodic
	// SyncNone relies entirely on the OS filesystem buffer (highest throughput, risk of loss on power failure).
	SyncNone
)

// WAL (also aliased as Logger for backwards compatibility) manages the append-only Write-Ahead Log.
type WAL struct {
	mu           sync.Mutex
	file         *os.File
	writer       *bufio.Writer
	filename     string
	policy       SyncPolicy
	syncInterval time.Duration
	stopFlusher  chan struct{}
	flusherWg    sync.WaitGroup
	isClosed     bool
}

// Logger alias for backwards compatibility
type Logger = WAL

// NewLogger creates or opens a WAL with default periodic sync (50ms).
func NewLogger(filename string) (*Logger, error) {
	return Open(filename, SyncPeriodic, 50*time.Millisecond)
}

// Open initializes or resumes a binary WAL file.
func Open(filename string, policy SyncPolicy, syncInterval time.Duration) (*WAL, error) {
	if syncInterval <= 0 {
		syncInterval = 50 * time.Millisecond
	}

	fileInfo, err := os.Stat(filename)
	isNew := os.IsNotExist(err) || (err == nil && fileInfo.Size() == 0)

	file, err := os.OpenFile(filename, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("wal: open file failed: %w", err)
	}

	w := &WAL{
		file:         file,
		writer:       bufio.NewWriterSize(file, 64*1024), // 64KB write buffer
		filename:     filename,
		policy:       policy,
		syncInterval: syncInterval,
		stopFlusher:  make(chan struct{}),
	}

	if isNew {
		if err := WriteFileHeader(w.writer); err != nil {
			file.Close()
			return nil, fmt.Errorf("wal: write header failed: %w", err)
		}
		if err := w.writer.Flush(); err != nil {
			file.Close()
			return nil, fmt.Errorf("wal: flush header failed: %w", err)
		}
		_ = file.Sync()
	}

	if policy == SyncPeriodic {
		w.flusherWg.Add(1)
		go w.periodicFlusher()
	}

	return w, nil
}

// AppendSet records a SET mutation to the WAL.
func (w *WAL) AppendSet(key string, value []byte, ttl time.Duration) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.isClosed {
		return errors.New("wal: logger is closed")
	}

	now := time.Now()
	var expiresAt int64
	if ttl > 0 {
		expiresAt = now.Add(ttl).UnixNano()
	}

	rec := Record{
		OpType:    OpSet,
		CreatedAt: now.UnixNano(),
		ExpiresAt: expiresAt,
		Key:       key,
		Value:     value,
	}

	encoded := EncodeRecord(rec)
	if _, err := w.writer.Write(encoded); err != nil {
		return fmt.Errorf("wal: write record failed: %w", err)
	}

	if w.policy == SyncAlways {
		if err := w.writer.Flush(); err != nil {
			return err
		}
		return w.file.Sync()
	}

	return nil
}

// AppendDel records a DEL mutation to the WAL.
func (w *WAL) AppendDel(key string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.isClosed {
		return errors.New("wal: logger is closed")
	}

	rec := Record{
		OpType:    OpDelete,
		CreatedAt: time.Now().UnixNano(),
		ExpiresAt: 0,
		Key:       key,
		Value:     nil,
	}

	encoded := EncodeRecord(rec)
	if _, err := w.writer.Write(encoded); err != nil {
		return fmt.Errorf("wal: write record failed: %w", err)
	}

	if w.policy == SyncAlways {
		if err := w.writer.Flush(); err != nil {
			return err
		}
		return w.file.Sync()
	}

	return nil
}

// AppendFlush records a FLUSHDB mutation to the WAL.
func (w *WAL) AppendFlush() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.isClosed {
		return errors.New("wal: logger is closed")
	}

	rec := Record{
		OpType:    OpFlush,
		CreatedAt: time.Now().UnixNano(),
	}

	encoded := EncodeRecord(rec)
	if _, err := w.writer.Write(encoded); err != nil {
		return err
	}

	if w.policy == SyncAlways {
		if err := w.writer.Flush(); err != nil {
			return err
		}
		return w.file.Sync()
	}

	return nil
}

// Sync explicitly flushes buffer and syncs the underlying file to physical disk.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.isClosed {
		return nil
	}

	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *WAL) periodicFlusher() {
	defer w.flusherWg.Done()
	ticker := time.NewTicker(w.syncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopFlusher:
			return
		case <-ticker.C:
			_ = w.Sync()
		}
	}
}

// Compact creates a point-in-time snapshot of active store entries, shrinking the WAL size.
func (w *WAL) Compact(store *core.Store) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.isClosed {
		return errors.New("wal: closed")
	}

	// 1. Flush any pending buffered writes
	if err := w.writer.Flush(); err != nil {
		return err
	}

	// 2. Write snapshot to temporary file
	tmpFile := w.filename + ".compact.tmp"
	f, err := os.OpenFile(tmpFile, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("wal: create compact tmp file failed: %w", err)
	}

	bw := bufio.NewWriterSize(f, 64*1024)
	if err := WriteFileHeader(bw); err != nil {
		f.Close()
		_ = os.Remove(tmpFile)
		return err
	}

	// Snapshot all active non-expired entries
	entries := store.Entries()
	now := time.Now()

	for _, entry := range entries {
		if entry.IsExpired(now) {
			continue
		}

		var expiresAt int64
		if !entry.ExpiresAt.IsZero() {
			expiresAt = entry.ExpiresAt.UnixNano()
		}

		rec := Record{
			OpType:    OpSet,
			CreatedAt: entry.CreatedAt.UnixNano(),
			ExpiresAt: expiresAt,
			Key:       entry.Key,
			Value:     entry.Value,
		}

		encoded := EncodeRecord(rec)
		if _, err := bw.Write(encoded); err != nil {
			f.Close()
			_ = os.Remove(tmpFile)
			return err
		}
	}

	if err := bw.Flush(); err != nil {
		f.Close()
		_ = os.Remove(tmpFile)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmpFile)
		return err
	}
	f.Close()

	// 3. Close the old WAL file
	_ = w.file.Close()

	// 4. Atomically swap files
	if err := os.Rename(tmpFile, w.filename); err != nil {
		return fmt.Errorf("wal: atomic rename failed: %w", err)
	}

	// 5. Re-open WAL in append mode
	newFile, err := os.OpenFile(w.filename, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("wal: reopen compacted file failed: %w", err)
	}

	w.file = newFile
	w.writer = bufio.NewWriterSize(newFile, 64*1024)
	return nil
}

// Restore replays a WAL file from disk into the in-memory Store.
// Returns the number of successfully replayed mutations.
func Restore(filename string, store *core.Store) (int, error) {
	file, err := os.Open(filename)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("wal: open failed: %w", err)
	}
	defer file.Close()

	fi, err := file.Stat()
	if err != nil || fi.Size() == 0 {
		return 0, nil
	}

	r := bufio.NewReaderSize(file, 64*1024)

	// Validate magic header
	if err := ReadFileHeader(r); err != nil {
		return 0, fmt.Errorf("wal: header validation failed: %w", err)
	}

	loaded := 0
	now := time.Now()

	for {
		rec, err := DecodeRecord(r)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				// Clean EOF or partial write at tail (tolerated on sudden crash)
				break
			}
			return loaded, fmt.Errorf("wal: corrupted record at index %d: %w", loaded, err)
		}

		switch rec.OpType {
		case OpSet:
			var ttl time.Duration
			if rec.ExpiresAt > 0 {
				expiresAt := time.Unix(0, rec.ExpiresAt)
				if expiresAt.Before(now) {
					continue // Expired in the past
				}
				ttl = expiresAt.Sub(now)
			}
			store.Set(rec.Key, rec.Value, ttl)
			loaded++

		case OpDelete:
			store.Delete(rec.Key)
			loaded++

		case OpFlush:
			store.Flush()
			loaded++
		}
	}

	return loaded, nil
}

// Close gracefully stops periodic sync and closes the underlying WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	if w.isClosed {
		w.mu.Unlock()
		return nil
	}
	w.isClosed = true
	close(w.stopFlusher)
	w.mu.Unlock()

	w.flusherWg.Wait()

	w.mu.Lock()
	defer w.mu.Unlock()

	var flushErr error
	if w.writer != nil {
		flushErr = w.writer.Flush()
	}

	var syncErr error
	if w.file != nil {
		syncErr = w.file.Sync()
		_ = w.file.Close()
	}

	if flushErr != nil {
		return flushErr
	}
	return syncErr
}