package queue

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func sampleRecords() []record {
	return []record{
		{kind: kindEnqueue, seq: 1, at: 1700000000000000000, payload: []byte("first")},
		{kind: kindEnqueue, seq: 2, at: 1700000000000000001, payload: []byte("second")},
		{kind: kindClaim, id: "t-00000001", token: 1},
		{kind: kindAck, id: "t-00000001", token: 1},
		{kind: kindClaim, id: "t-00000002", token: 2},
		{kind: kindNack, id: "t-00000002", token: 2},
	}
}

// writeLog creates a log at path holding recs and returns the file offset
// just past each frame.
func writeLog(t *testing.T, path string, recs []record) []int64 {
	t.Helper()
	w, _, err := openWAL(path, func(record) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	var ends []int64
	for _, r := range recs {
		if err := w.append(r); err != nil {
			t.Fatal(err)
		}
		ends = append(ends, w.size)
	}
	return ends
}

func readLog(path string) ([]record, RecoveryInfo, error) {
	var got []record
	w, info, err := openWAL(path, func(r record) error { got = append(got, r); return nil })
	if err != nil {
		return got, info, err
	}
	return got, info, w.close()
}

func TestCodecRoundTrip(t *testing.T) {
	recs := append(sampleRecords(),
		record{kind: kindEnqueue, seq: 3, at: -5}, // negative time, nil payload
		record{kind: kindAck, id: TaskID(bytes.Repeat([]byte("x"), maxIDLen)), token: 1<<64 - 1},
		record{kind: 7, id: "t-1", attempts: 9, done: 12, payload: []byte{0, 1, 2}},
	)
	for _, r := range recs {
		frame, err := appendFrame(nil, r)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeBody(frame[frameHeaderSize:])
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, r) {
			t.Fatalf("round trip:\n got %+v\nwant %+v", got, r)
		}
	}
}

func TestWALReopenReadsEverything(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	writeLog(t, path, sampleRecords())
	got, info, err := readLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, sampleRecords()) || info != (RecoveryInfo{Records: 6}) {
		t.Fatalf("got %d records, info %+v", len(got), info)
	}
}

// A crash can stop a write at any byte. Every possible cut must recover
// exactly the complete frames before it, and the log must stay appendable.
func TestTornTailAtEveryOffset(t *testing.T) {
	dir := t.TempDir()
	full := filepath.Join(dir, "full.log")
	ends := writeLog(t, full, sampleRecords())
	data, err := os.ReadFile(full)
	if err != nil {
		t.Fatal(err)
	}
	magic := int64(len(logMagic))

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
		if !reflect.DeepEqual(got, sampleRecords()[:wantN]) && wantN > 0 {
			t.Fatalf("cut %d: wrong records recovered", cut)
		}

		// Appending after recovery must land on a clean boundary.
		w, _, err := openWAL(path, func(record) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		extra := record{kind: kindEnqueue, seq: 99, payload: []byte("after")}
		if err := w.append(extra); err != nil {
			t.Fatal(err)
		}
		w.close()
		got, _, err = readLog(path)
		if err != nil || len(got) != wantN+1 || !reflect.DeepEqual(got[wantN], extra) {
			t.Fatalf("cut %d: append after recovery: %d records, err %v", cut, len(got), err)
		}
	}
}

func TestZeroFilledTailIsTruncated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	writeLog(t, path, sampleRecords())
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.Write(make([]byte, 4096)) // filesystem grew the file but data never landed
	f.Close()

	got, info, err := readLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 6 || info.TruncatedBytes != 4096 {
		t.Fatalf("got %d records, info %+v", len(got), info)
	}
}

func TestDamageBeforeEndRefusesToOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	ends := writeLog(t, path, sampleRecords())
	data, _ := os.ReadFile(path)
	data[ends[1]-1] ^= 0xFF // last byte of record 2; records 3..6 follow
	os.WriteFile(path, data, 0o644)

	_, _, err := readLog(path)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	after, _ := os.ReadFile(path)
	if !bytes.Equal(after, data) {
		t.Fatal("a refused open must not modify the file")
	}
}

func TestDamagedLastRecordIsTornWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	ends := writeLog(t, path, sampleRecords())
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xFF
	os.WriteFile(path, data, 0o644)

	got, info, err := readLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 || info.TruncatedBytes != ends[5]-ends[4] {
		t.Fatalf("got %d records, info %+v", len(got), info)
	}
}

func TestNotAQueueLog(t *testing.T) {
	for name, content := range map[string]string{
		"short": "hello",
		"long":  "this is definitely not a queue log",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "q.log")
			os.WriteFile(path, []byte(content), 0o644)
			if _, _, err := readLog(path); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

// A frame with a valid checksum that does not fit the state is a bug or the
// wrong file, never a torn write: refuse to open.
func TestRecordThatDoesNotApplyRefusesToOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	writeLog(t, path, []record{{kind: kindAck, id: "t-00000001", token: 1}})
	st := newState()
	_, _, err := openWAL(path, st.apply)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestOversizedPayloadRejectedByCodec(t *testing.T) {
	_, err := appendFrame(nil, record{kind: kindEnqueue, payload: make([]byte, MaxPayload+1)})
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("err = %v", err)
	}
}
