package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func openWAL(t *testing.T, path string) (*WAL, [][]byte) {
	t.Helper()
	w, recs, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return w, recs
}

func appendAll(t *testing.T, w *WAL, items ...string) {
	t.Helper()
	for _, s := range items {
		if err := w.Append([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
}

func checkRecords(t *testing.T, got [][]byte, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if string(got[i]) != want[i] {
			t.Fatalf("record %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	w, recs := openWAL(t, path)
	checkRecords(t, recs)
	appendAll(t, w, "one", "two", "three")
	w.Close()

	w, recs = openWAL(t, path)
	defer w.Close()
	checkRecords(t, recs, "one", "two", "three")
}

func TestTornTailIsTruncated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	w, _ := openWAL(t, path)
	appendAll(t, w, "one", "two", "three") // 11 + 11 + 13 = 35 bytes
	w.Close()

	// Simulate a crash partway through writing the third record.
	if err := os.Truncate(path, 30); err != nil {
		t.Fatal(err)
	}

	w, recs := openWAL(t, path)
	checkRecords(t, recs, "one", "two")
	if w.Size() != 22 {
		t.Fatalf("size = %d, want 22", w.Size())
	}

	// New appends must land on a clean boundary and survive another reopen.
	appendAll(t, w, "three-again")
	w.Close()

	w, recs = openWAL(t, path)
	defer w.Close()
	checkRecords(t, recs, "one", "two", "three-again")
}

func TestCorruptRecordEndsLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	w, _ := openWAL(t, path)
	appendAll(t, w, "one", "two", "three")
	w.Close()

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[11+headerSize] ^= 0xFF // flip a bit in the first payload byte of record 2
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}

	w, recs := openWAL(t, path)
	defer w.Close()
	checkRecords(t, recs, "one")
}

func TestZeroedTailIsNotARecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	w, _ := openWAL(t, path)
	appendAll(t, w, "one")
	w.Close()

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	f.Close()

	w, recs := openWAL(t, path)
	defer w.Close()
	checkRecords(t, recs, "one")
	if w.Size() != 11 {
		t.Fatalf("size = %d, want 11", w.Size())
	}
}

func TestBatchAndValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	w, _ := openWAL(t, path)
	if err := w.AppendBatch([][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(nil); err != ErrEmptyRecord {
		t.Fatalf("err = %v, want ErrEmptyRecord", err)
	}
	w.Close()
	if err := w.Append([]byte("x")); err != ErrClosed {
		t.Fatalf("err = %v, want ErrClosed", err)
	}

	w, recs := openWAL(t, path)
	defer w.Close()
	checkRecords(t, recs, "a", "b", "c")
}
