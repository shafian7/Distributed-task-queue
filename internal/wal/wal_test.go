package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

var testFormat = Format{Magic: []byte("TESTLOG\n"), MinBody: 1, MaxBody: 1 << 10}

func sampleBodies() [][]byte {
	return [][]byte{[]byte("first"), []byte("second record"), []byte("3"), bytes.Repeat([]byte("x"), 300), []byte("last")}
}

// writeLog creates a log at path holding bodies and returns the file offset
// just past each frame.
func writeLog(t *testing.T, path string, bodies [][]byte) []int64 {
	t.Helper()
	l, _, err := Open(path, testFormat, func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var ends []int64
	for _, b := range bodies {
		if err := l.Append(b); err != nil {
			t.Fatal(err)
		}
		ends = append(ends, l.Size())
	}
	return ends
}

func readLog(path string) ([][]byte, Info, error) {
	var got [][]byte
	l, info, err := Open(path, testFormat, func(b []byte) error {
		got = append(got, append([]byte(nil), b...)) // body is only valid during the call
		return nil
	})
	if err != nil {
		return got, info, err
	}
	return got, info, l.Close()
}

func TestReopenReadsEverything(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	writeLog(t, path, sampleBodies())
	got, info, err := readLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, sampleBodies()) || info != (Info{Records: 5}) {
		t.Fatalf("got %q, info %+v", got, info)
	}
}

// A crash can stop a write at any byte. Every possible cut must recover
// exactly the complete frames before it, and the log must stay appendable.
func TestTornTailAtEveryOffset(t *testing.T) {
	dir := t.TempDir()
	full := filepath.Join(dir, "full.log")
	ends := writeLog(t, full, sampleBodies())
	data, err := os.ReadFile(full)
	if err != nil {
		t.Fatal(err)
	}
	magic := int64(len(testFormat.Magic))

	for cut := int64(0); cut <= int64(len(data)); cut++ {
		path := filepath.Join(dir, "cut.log")
		if err := os.WriteFile(path, data[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		wantN, boundary := 0, magic
		for i, end := range ends {
			if end <= cut {
				wantN, boundary = i+1, end
			}
		}
		wantTrunc := cut - boundary
		if cut < magic {
			wantTrunc = cut
		}

		got, info, err := readLog(path)
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if len(got) != wantN || info.TruncatedBytes != wantTrunc {
			t.Fatalf("cut %d: %d records truncated %d, want %d truncated %d", cut, len(got), info.TruncatedBytes, wantN, wantTrunc)
		}
		if wantN > 0 && !reflect.DeepEqual(got, sampleBodies()[:wantN]) {
			t.Fatalf("cut %d: wrong records recovered", cut)
		}

		// Appending after recovery must land on a clean boundary.
		l, _, err := Open(path, testFormat, func([]byte) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Append([]byte("after")); err != nil {
			t.Fatal(err)
		}
		l.Close()
		got, _, err = readLog(path)
		if err != nil || len(got) != wantN+1 || string(got[wantN]) != "after" {
			t.Fatalf("cut %d: append after recovery: %d records, err %v", cut, len(got), err)
		}
	}
}

func TestZeroFilledTailIsTruncated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	writeLog(t, path, sampleBodies())
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.Write(make([]byte, 4096)) // filesystem grew the file but data never landed
	f.Close()

	got, info, err := readLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 || info.TruncatedBytes != 4096 {
		t.Fatalf("got %d records, info %+v", len(got), info)
	}
}

func TestDamageBeforeEndRefusesToOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	ends := writeLog(t, path, sampleBodies())
	data, _ := os.ReadFile(path)
	data[ends[1]-1] ^= 0xFF // last byte of record 2; records 3..5 follow
	os.WriteFile(path, data, 0o644)

	if _, _, err := readLog(path); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(after, data) {
		t.Fatal("a refused open must not modify the file")
	}
}

func TestDamagedLastRecordIsTornWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	ends := writeLog(t, path, sampleBodies())
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xFF
	os.WriteFile(path, data, 0o644)

	got, info, err := readLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 || info.TruncatedBytes != ends[4]-ends[3] {
		t.Fatalf("got %d records, info %+v", len(got), info)
	}
}

func TestWrongFileType(t *testing.T) {
	for name, content := range map[string]string{
		"short": "XYZ", // shorter than the magic and not a prefix of it
		"long":  "this is definitely not a log",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x.log")
			os.WriteFile(path, []byte(content), 0o644)
			if _, _, err := readLog(path); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

// A frame with a valid checksum that the caller rejects is a bug or the wrong
// file, never a torn write: refuse to open, and touch nothing.
func TestReplayErrorRefusesToOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	writeLog(t, path, sampleBodies())
	before, _ := os.ReadFile(path)
	_, _, err := Open(path, testFormat, func(b []byte) error {
		if string(b) == "3" {
			return fmt.Errorf("does not fit")
		}
		return nil
	})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(after, before) {
		t.Fatal("file modified")
	}
}

func TestAppendRejectsOutOfBoundsBody(t *testing.T) {
	l, _, err := Open(filepath.Join(t.TempDir(), "x.log"), testFormat, func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Append(nil); err == nil {
		t.Fatal("empty body accepted")
	}
	if err := l.Append(make([]byte, testFormat.MaxBody+1)); err == nil {
		t.Fatal("oversized body accepted")
	}
}

func TestReplaceSwapsContentsAndKeepsAppending(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	l, _, err := Open(path, testFormat, func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range sampleBodies() {
		l.Append(b)
	}
	if fatal, err := l.Replace([][]byte{[]byte("snapshot")}); err != nil || fatal {
		t.Fatalf("Replace = %v, %v", fatal, err)
	}
	if err := l.Append([]byte("after")); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(path); st.Size() != l.Size() {
		t.Fatalf("Size %d, file %d", l.Size(), st.Size())
	}
	l.Close()
	got, _, err := readLog(path)
	if err != nil || fmt.Sprintf("%q", got) != `["snapshot" "after"]` {
		t.Fatalf("after replace: %q, %v", got, err)
	}
}

// A crash mid-Replace leaves a temp file; Open discards it and uses the log.
func TestStaleReplaceFileIsDiscarded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	writeLog(t, path, sampleBodies())
	os.WriteFile(path+replaceSuffix, []byte("TESTLOG\npartial"), 0o644)
	got, _, err := readLog(path)
	if err != nil || len(got) != 5 {
		t.Fatalf("got %d records, %v", len(got), err)
	}
	if _, err := os.Stat(path + replaceSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temp file still present: %v", err)
	}
}

func TestLockIsExclusive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.lock")
	f, err := Lock(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Lock(path); !errors.Is(err, ErrLocked) {
		t.Fatalf("second Lock = %v, want ErrLocked", err)
	}
	f.Close()
	g, err := Lock(path)
	if err != nil {
		t.Fatalf("Lock after release: %v", err)
	}
	g.Close()
}

// A batch is all or nothing: cut the file at every offset inside it, or
// damage any byte of it, and the records before it survive but none of its
// own do. Damaging a byte is what a power loss does when it persists only
// some of a write's pages; it must not look like corruption.
func TestBatchIsAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log")
	start := writeLog(t, path, [][]byte{[]byte("before")})[0]
	l, _, err := Open(path, testFormat, func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	batch := [][]byte{[]byte("one"), []byte("twotwo"), []byte("three")}
	if err := l.Append(batch...); err != nil {
		t.Fatal(err)
	}
	l.Close()
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	got, info, err := readLog(path)
	if err != nil || len(got) != 4 || info.Records != 4 || string(got[1]) != "one" || string(got[3]) != "three" {
		t.Fatalf("intact batch: %q, %+v, %v", got, info, err)
	}

	check := func(what string, data []byte) {
		t.Helper()
		p := filepath.Join(dir, "damaged")
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
		got, _, err := readLog(p)
		if err != nil || len(got) != 1 || string(got[0]) != "before" {
			t.Fatalf("%s: records %q, err %v; want only %q", what, got, err, "before")
		}
	}
	for cut := start; cut < int64(len(full)); cut++ {
		check(fmt.Sprintf("cut at %d", cut), full[:cut])
	}
	for i := start + HeaderSize; i < int64(len(full)); i++ {
		bad := append([]byte(nil), full...)
		bad[i] ^= 0xff
		check(fmt.Sprintf("byte %d damaged", i), bad)
	}
}

// A call too big for one frame is split, and everything still reads back in
// order.
func TestHugeBatchIsSplit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	format := testFormat
	format.MaxBody = 1 << 20
	l, _, err := Open(path, format, func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	var bodies [][]byte
	for i := 0; i < 10; i++ {
		b := make([]byte, 1<<20)
		b[0] = byte(i + 1)
		bodies = append(bodies, b)
	}
	if err := l.Append(bodies...); err != nil {
		t.Fatal(err)
	}
	l.Close()
	next := byte(1)
	l, info, err := Open(path, format, func(b []byte) error {
		if len(b) != 1<<20 || b[0] != next {
			return fmt.Errorf("record %d: %d bytes, tag %d", next, len(b), b[0])
		}
		next++
		return nil
	})
	if err != nil || info.Records != 10 {
		t.Fatalf("reopen: %+v, %v", info, err)
	}
	l.Close()
}
