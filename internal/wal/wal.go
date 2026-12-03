package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// FORMAT => [ length: 4 bytes ][ crc32: 4 bytes ][ payload: length bytes ] ...repeated
const (
	headerSize = 8 // 4 bytes length + 4 bytes checksum

	// MaxRecordSize bounds a single record. Without it, a corrupted length
	// field could make us try to allocate gigabytes while recovering.
	MaxRecordSize = 16 << 20
)

var (
	ErrClosed         = errors.New("wal: closed")
	ErrEmptyRecord    = errors.New("wal: empty record")
	ErrRecordTooLarge = errors.New("wal: record too large")
)

// Castagnoli is the CRC polynomial with hardware support on modern CPUs.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// WAL is an append-only log of opaque records. Every Append is fsynced
// before it returns.
type WAL struct {
	mu     sync.Mutex
	f      *os.File
	size   int64
	failed error // sticky: once set, the WAL refuses all further appends
	closed bool
}

// Open opens (or creates) the log at path and returns every valid record in
// it. If the end of the file holds a torn or corrupt record, from a crash
// mid-write, it is cut off so new appends start from a clean boundary.
func Open(path string) (*WAL, [][]byte, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("wal: open: %w", err)
	}

	records, goodOffset, err := scan(f)
	if err != nil {
		f.Close()
		return nil, nil, fmt.Errorf("wal: scan: %w", err)
	}

	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, nil, fmt.Errorf("wal: stat: %w", err)
	}
	if info.Size() != goodOffset {
		if err := f.Truncate(goodOffset); err != nil {
			f.Close()
			return nil, nil, fmt.Errorf("wal: truncate torn tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, nil, fmt.Errorf("wal: sync after truncate: %w", err)
		}
	}
	if _, err := f.Seek(goodOffset, io.SeekStart); err != nil {
		f.Close()
		return nil, nil, fmt.Errorf("wal: seek: %w", err)
	}

	// A newly created file only exists durably once its directory entry is
	// on disk too.
	if err := syncDir(filepath.Dir(path)); err != nil {
		f.Close()
		return nil, nil, fmt.Errorf("wal: sync dir: %w", err)
	}

	return &WAL{f: f, size: goodOffset}, records, nil
}

// scan reads records from the start of r. It returns the valid records and
// the byte offset just past the last valid one. The first record that is
// incomplete or fails its checksum marks the end of the log.
func scan(r io.Reader) ([][]byte, int64, error) {
	br := bufio.NewReader(r)
	var records [][]byte
	var offset int64
	hdr := make([]byte, headerSize)

	for {
		_, err := io.ReadFull(br, hdr)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return records, offset, nil // clean end, or a torn header
		}
		if err != nil {
			return nil, 0, err
		}

		length := binary.BigEndian.Uint32(hdr[0:4])
		sum := binary.BigEndian.Uint32(hdr[4:8])

		// length 0 is rejected on purpose: the CRC of empty data is 0, so a
		// block of zero bytes (common after a crash) would look valid.
		if length == 0 || length > MaxRecordSize {
			return records, offset, nil
		}

		payload := make([]byte, length)
		if _, err := io.ReadFull(br, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return records, offset, nil // torn payload
			}
			return nil, 0, err
		}
		if checksum(hdr[0:4], payload) != sum {
			return records, offset, nil // corrupt
		}

		records = append(records, payload)
		offset += headerSize + int64(length)
	}
}

// Append durably writes one record.
func (w *WAL) Append(payload []byte) error {
	return w.AppendBatch([][]byte{payload})
}

// AppendBatch durably writes several records with a single fsync. fsync is
// the slow part, so batching is how you get throughput. A crash mid-batch
// can leave only a prefix of the batch on disk, so each record must make
// sense on its own.
func (w *WAL) AppendBatch(payloads [][]byte) error {
	if len(payloads) == 0 {
		return nil
	}

	total := 0
	for _, p := range payloads {
		if len(p) == 0 {
			return ErrEmptyRecord
		}
		if len(p) > MaxRecordSize {
			return ErrRecordTooLarge
		}
		total += headerSize + len(p)
	}

	// Build everything first so the file gets one write call.
	buf := make([]byte, 0, total)
	for _, p := range payloads {
		buf = appendRecord(buf, p)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrClosed
	}
	if w.failed != nil {
		return w.failed
	}

	if _, err := w.f.Write(buf); err != nil {
		return w.fail(fmt.Errorf("wal: write: %w", err))
	}
	if err := w.f.Sync(); err != nil {
		return w.fail(fmt.Errorf("wal: fsync: %w", err))
	}
	w.size += int64(len(buf))
	return nil
}

// fail poisons the WAL. After a failed write or fsync we cannot know what
// reached the disk, and on some systems a retried fsync reports success
// even though the data was dropped. The only safe move is to stop and let
// a restart re-read the file. Caller must hold w.mu.
func (w *WAL) fail(err error) error {
	w.failed = err
	return err
}

// Size returns the number of valid bytes in the log.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// Close syncs and closes the file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	syncErr := w.f.Sync()
	closeErr := w.f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func appendRecord(dst, payload []byte) []byte {
	var hdr [headerSize]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(hdr[4:8], checksum(hdr[0:4], payload))
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

// checksum covers the length bytes as well as the payload, so a damaged
// length field is caught instead of misframing every record after it.
func checksum(lenBytes, payload []byte) uint32 {
	c := crc32.Checksum(lenBytes, crcTable)
	return crc32.Update(c, crcTable, payload)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
