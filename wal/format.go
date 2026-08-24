package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"time"
)

var (
	// MagicBytes identifies an Aero-KV binary WAL file (AKV1)
	MagicBytes = [4]byte{'A', 'K', 'V', '1'}
	// FormatVersion is the current binary format version
	FormatVersion uint16 = 1

	ErrInvalidMagic   = errors.New("wal: invalid magic header")
	ErrInvalidVersion = errors.New("wal: unsupported format version")
	ErrChecksumFailed = errors.New("wal: record crc32 checksum verification failed")
	ErrCorruptRecord  = errors.New("wal: corrupt record format")
)

const (
	OpSet    byte = 1
	OpDelete byte = 2
	OpFlush  byte = 3
)

// Record represents a single persistent mutation log entry.
type Record struct {
	OpType    byte
	CreatedAt int64
	ExpiresAt int64
	Key       string
	Value     []byte
}

// EncodeRecord serializes a record into a binary-framed format with CRC32 checksum.
// Frame format:
// [CRC32: 4 bytes] (calculated over the remaining frame bytes)
// [OpType: 1 byte]
// [CreatedAt: 8 bytes]
// [ExpiresAt: 8 bytes]
// [KeyLen: 4 bytes]
// [Key: KeyLen bytes]
// [ValLen: 4 bytes]
// [Value: ValLen bytes]
func EncodeRecord(rec Record) []byte {
	keyLen := len(rec.Key)
	valLen := len(rec.Value)

	// Payload length without CRC32
	payloadLen := 1 + 8 + 8 + 4 + keyLen + 4 + valLen
	buf := make([]byte, 4+payloadLen)

	payload := buf[4:]
	payload[0] = rec.OpType
	binary.BigEndian.PutUint64(payload[1:9], uint64(rec.CreatedAt))
	binary.BigEndian.PutUint64(payload[9:17], uint64(rec.ExpiresAt))
	binary.BigEndian.PutUint32(payload[17:21], uint32(keyLen))
	copy(payload[21:21+keyLen], rec.Key)

	offset := 21 + keyLen
	binary.BigEndian.PutUint32(payload[offset:offset+4], uint32(valLen))
	if valLen > 0 {
		copy(payload[offset+4:offset+4+valLen], rec.Value)
	}

	// Compute CRC32 checksum over payload
	checksum := crc32.ChecksumIEEE(payload)
	binary.BigEndian.PutUint32(buf[0:4], checksum)

	return buf
}

// DecodeRecord reads a single frame from the reader, verifying its CRC32 checksum.
func DecodeRecord(r io.Reader) (Record, error) {
	var crcBuf [4]byte
	if _, err := io.ReadFull(r, crcBuf[:]); err != nil {
		return Record{}, err
	}
	expectedChecksum := binary.BigEndian.Uint32(crcBuf[:])

	// Read fixed header: OpType (1) + CreatedAt (8) + ExpiresAt (8) + KeyLen (4) = 21 bytes
	var header [21]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Record{}, err
	}

	opType := header[0]
	createdAt := int64(binary.BigEndian.Uint64(header[1:9]))
	expiresAt := int64(binary.BigEndian.Uint64(header[9:17]))
	keyLen := int(binary.BigEndian.Uint32(header[17:21]))

	// Read key
	keyBytes := make([]byte, keyLen)
	if keyLen > 0 {
		if _, err := io.ReadFull(r, keyBytes); err != nil {
			return Record{}, err
		}
	}

	// Read ValLen
	var valLenBuf [4]byte
	if _, err := io.ReadFull(r, valLenBuf[:]); err != nil {
		return Record{}, err
	}
	valLen := int(binary.BigEndian.Uint32(valLenBuf[:]))

	// Read value
	valBytes := make([]byte, valLen)
	if valLen > 0 {
		if _, err := io.ReadFull(r, valBytes); err != nil {
			return Record{}, err
		}
	}

	// Calculate and verify CRC32
	h := crc32.NewIEEE()
	h.Write(header[:])
	h.Write(keyBytes)
	h.Write(valLenBuf[:])
	h.Write(valBytes)

	if h.Sum32() != expectedChecksum {
		return Record{}, ErrChecksumFailed
	}

	return Record{
		OpType:    opType,
		CreatedAt: createdAt,
		ExpiresAt: expiresAt,
		Key:       string(keyBytes),
		Value:     valBytes,
	}, nil
}

// WriteFileHeader writes the 6-byte magic + version header to the WAL.
func WriteFileHeader(w io.Writer) error {
	var buf [6]byte
	copy(buf[0:4], MagicBytes[:])
	binary.BigEndian.PutUint16(buf[4:6], FormatVersion)
	_, err := w.Write(buf[:])
	return err
}

// ReadFileHeader validates the magic and version bytes at the beginning of a WAL file.
func ReadFileHeader(r io.Reader) error {
	var buf [6]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return err
	}
	if [4]byte(buf[0:4]) != MagicBytes {
		return ErrInvalidMagic
	}
	version := binary.BigEndian.Uint16(buf[4:6])
	if version != FormatVersion {
		return ErrInvalidVersion
	}
	return nil
}

// Helper to convert time to unix nano
func ToUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}
