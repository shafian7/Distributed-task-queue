package queue

import (
	"encoding/binary"
	"fmt"

	"dtq/internal/wal"
)

// The queue's log is an internal/wal log whose bodies encode records:
//
//	body := kind:u8 seq:u64 token:u64 at:i64 attempts:u32 done:u64
//	        idLen:u16 id[idLen] payload[rest]                (little endian)
//
// Enqueue and key records carry the idempotency key in the id slot.

const (
	fixedBodySize = 1 + 8 + 8 + 8 + 4 + 8 + 2
	maxIDLen      = 1<<16 - 1
)

var logFormat = wal.Format{
	Magic:   []byte("DTQLOG1\n"),
	MinBody: fixedBodySize,
	MaxBody: fixedBodySize + maxIDLen + MaxPayload,
}

// ErrCorrupt means the log holds damage that is not a torn final write, or a
// record that does not fit the state. Opening refuses rather than discard
// data that may already have been acknowledged.
var ErrCorrupt = wal.ErrCorrupt

// RecoveryInfo describes what opening a log found.
type RecoveryInfo = wal.Info

// keyInIDSlot reports whether k's records store their key in the id slot.
func keyInIDSlot(k kind) bool { return k == kindEnqueue || k == kindKey }

// encodeBody appends the encoding of r to dst.
func encodeBody(dst []byte, r record) ([]byte, error) {
	if keyInIDSlot(r.kind) {
		if r.id != "" {
			return dst, fmt.Errorf("queue: %v record cannot carry a task id", r.kind)
		}
		r.id = TaskID(r.key)
	} else if r.key != "" {
		return dst, fmt.Errorf("queue: %v record cannot carry a key", r.kind)
	}
	if len(r.id) > maxIDLen {
		return dst, fmt.Errorf("queue: task id longer than %d bytes", maxIDLen)
	}
	if len(r.payload) > MaxPayload {
		return dst, ErrPayloadTooLarge
	}
	le := binary.LittleEndian
	dst = append(dst, byte(r.kind))
	dst = le.AppendUint64(dst, r.seq)
	dst = le.AppendUint64(dst, r.token)
	dst = le.AppendUint64(dst, uint64(r.at))
	dst = le.AppendUint32(dst, r.attempts)
	dst = le.AppendUint64(dst, r.done)
	dst = le.AppendUint16(dst, uint16(len(r.id)))
	dst = append(dst, r.id...)
	return append(dst, r.payload...), nil
}

// decodeBody parses a record body. The result does not alias b.
func decodeBody(b []byte) (record, error) {
	if len(b) < fixedBodySize {
		return record{}, fmt.Errorf("body %d bytes, need %d", len(b), fixedBodySize)
	}
	le := binary.LittleEndian
	r := record{
		kind:     kind(b[0]),
		seq:      le.Uint64(b[1:]),
		token:    le.Uint64(b[9:]),
		at:       int64(le.Uint64(b[17:])),
		attempts: le.Uint32(b[25:]),
		done:     le.Uint64(b[29:]),
	}
	idLen := int(le.Uint16(b[37:]))
	rest := b[fixedBodySize:]
	if len(rest) < idLen {
		return record{}, fmt.Errorf("id length %d exceeds body", idLen)
	}
	if keyInIDSlot(r.kind) {
		r.key = string(rest[:idLen])
	} else {
		r.id = TaskID(rest[:idLen])
	}
	if p := rest[idLen:]; len(p) > 0 {
		r.payload = append([]byte(nil), p...)
	}
	return r, nil
}

// openLog opens the queue log at path and replays it into st.
func openLog(path string, st *state) (*wal.Log, RecoveryInfo, error) {
	return wal.Open(path, logFormat, func(body []byte) error {
		r, err := decodeBody(body)
		if err != nil {
			return err
		}
		return st.apply(r)
	})
}

// logSink adapts a wal.Log to the engine's sink interface.
type logSink struct {
	log     *wal.Log
	pending [][]byte // encoded, waiting for flush
}

var _ sink = (*logSink)(nil)

func (s *logSink) append(r record) error {
	body, err := encodeBody(nil, r)
	if err != nil {
		return err
	}
	s.pending = append(s.pending, body)
	return nil
}

func (s *logSink) flush() error {
	err := s.log.Append(s.pending...)
	clear(s.pending) // let the bodies be collected
	s.pending = s.pending[:0]
	return err
}

func (s *logSink) close() error { return s.log.Close() }

// replaceWith rewrites the log to hold exactly recs (see wal.Log.Replace).
func (s *logSink) replaceWith(recs []record) (fatal bool, err error) {
	bodies := make([][]byte, len(recs))
	for i, r := range recs {
		if bodies[i], err = encodeBody(nil, r); err != nil {
			return false, err
		}
	}
	return s.log.Replace(bodies)
}
