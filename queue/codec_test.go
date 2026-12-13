package queue

import (
	"bytes"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"dtq/internal/wal"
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

// writeLog creates a queue log at path holding recs and returns the file
// offset just past each frame.
func writeLog(t *testing.T, path string, recs []record) []int64 {
	t.Helper()
	l, _, err := wal.Open(path, logFormat, func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := &logSink{log: l}
	var ends []int64
	for _, r := range recs {
		if err := s.append(r); err != nil {
			t.Fatal(err)
		}
		ends = append(ends, l.Size())
	}
	return ends
}

func TestCodecRoundTrip(t *testing.T) {
	recs := append(sampleRecords(),
		record{kind: kindEnqueue, seq: 3, at: -5}, // negative time, nil payload
		record{kind: kindAck, id: TaskID(bytes.Repeat([]byte("x"), maxIDLen)), token: 1<<64 - 1},
		record{kind: kindTask, id: "t-1", seq: 99, attempts: 9, done: 12, payload: []byte{0, 1, 2}},
	)
	for _, r := range recs {
		body, err := encodeBody(nil, r)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeBody(body)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, r) {
			t.Fatalf("round trip:\n got %+v\nwant %+v", got, r)
		}
	}
}

func TestQueueLogReplaysRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	writeLog(t, path, sampleRecords())
	st := newState()
	l, info, err := openLog(path, st)
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	if info.Records != 6 || len(st.pending) != 1 || st.done != 1 {
		t.Fatalf("info %+v, pending %d, done %d", info, len(st.pending), st.done)
	}
}

// A record with a valid checksum that does not fit the state is a bug or the
// wrong file, never a torn write: refuse to open.
func TestRecordThatDoesNotApplyRefusesToOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	writeLog(t, path, []record{{kind: kindAck, id: "t-00000001", token: 1}})
	if _, _, err := openLog(path, newState()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestOversizedPayloadRejectedByCodec(t *testing.T) {
	_, err := encodeBody(nil, record{kind: kindEnqueue, payload: make([]byte, MaxPayload+1)})
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("err = %v", err)
	}
}
