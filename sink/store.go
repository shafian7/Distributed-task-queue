// Package sink is the downstream system where task side effects land, made
// idempotent: every effect carries a key, and an effect whose key was already
// applied is not applied again.
//
// This is what closes the hard window (W2): a worker that performs a side
// effect and dies before acking will have its task redelivered, and the retry
// performs the same effect again. Because the check ("has this key been
// applied?") and the write (record the effect) happen under one lock and are
// made durable together, the retry finds the key and gets back the
// original result instead of a second effect. There is no instant at which
// the effect is visible but the key is not, or the other way round.
//
// Effects are stored in a write-ahead log (internal/wal), one record per key.
// Records are never superseded, so the log needs no compaction.
package sink

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"dtq/internal/group"
	"dtq/internal/wal"
)

const (
	// MaxKey is the longest accepted idempotency key, in bytes.
	MaxKey = 256
	// MaxValue is the largest accepted effect value, in bytes.
	MaxValue = 1 << 20
)

var (
	ErrInvalidKey    = errors.New("sink: key must be 1 to 256 bytes")
	ErrValueTooLarge = errors.New("sink: value too large")
	ErrClosed        = errors.New("sink: closed")
	// ErrCorrupt and ErrLocked come from the underlying log.
	ErrCorrupt = wal.ErrCorrupt
	ErrLocked  = wal.ErrLocked
)

// Record body: at:i64 keyLen:u16 key value (little endian).
const fixedBody = 8 + 2

var logFormat = wal.Format{
	Magic:   []byte("DTQSINK1"),
	MinBody: fixedBody + 1,
	MaxBody: fixedBody + MaxKey + MaxValue,
}

// Effect is one applied side effect.
type Effect struct {
	Key   string
	Value []byte
	Seq   uint64    // 1-based order of application
	At    time.Time // when it was first applied
}

// Result is the outcome of Apply.
type Result struct {
	// Applied is true for the call that recorded the effect, false for every
	// later call with the same key.
	Applied bool
	// Effect is what is stored under the key: on a repeat, the original
	// effect, which may differ from the value passed in.
	Effect Effect
}

// Stats describes the store.
type Stats struct {
	Keys       int    // distinct keys applied
	Duplicates uint64 // Apply calls since Open that found their key already applied
}

// Store is a durable set of applied effects. It is safe for concurrent use.
type Store struct {
	mu      sync.Mutex
	group   group.Group[*applyOp]
	log     *wal.Log
	lock    *os.File
	byKey   map[string]*Effect
	order   []*Effect
	dups    uint64
	closed  bool
	broken  error // set when a write failed; the store refuses further writes
	recInfo wal.Info
}

// Open opens or creates the store at path. Only one Store may have a path
// open at a time, across processes; a second Open fails with ErrLocked.
func Open(path string) (*Store, error) {
	lock, err := wal.Lock(path + ".lock")
	if err != nil {
		return nil, err
	}
	s := &Store{lock: lock, byKey: make(map[string]*Effect)}
	l, info, err := wal.Open(path, logFormat, s.replay)
	if err != nil {
		lock.Close()
		return nil, err
	}
	s.log, s.recInfo = l, info
	return s, nil
}

func (s *Store) replay(body []byte) error {
	e, err := decode(body)
	if err != nil {
		return err
	}
	if _, dup := s.byKey[e.Key]; dup {
		return fmt.Errorf("key %q recorded twice", e.Key)
	}
	s.add(e)
	return nil
}

func (s *Store) add(e *Effect) {
	e.Seq = uint64(len(s.order) + 1)
	s.byKey[e.Key] = e
	s.order = append(s.order, e)
}

// Apply records value under key unless key was already applied. It returns
// only after the effect is durable. A repeat returns Applied == false and the
// original effect; it never writes.
func (s *Store) Apply(key string, value []byte) (Result, error) {
	if len(key) == 0 || len(key) > MaxKey {
		return Result{}, ErrInvalidKey
	}
	if len(value) > MaxValue {
		return Result{}, ErrValueTooLarge
	}
	op := &applyOp{key: key, value: value, err: errUnfinished}
	s.group.Do(&s.mu, op, s.applyBatch)
	return op.res, op.err
}

// applyOp is one Apply call in a batch.
type applyOp struct {
	key   string
	value []byte
	res   Result
	err   error
}

// errUnfinished is what callers see if the batch panicked before settling
// their operation.
var errUnfinished = errors.New("sink: internal error, outcome unknown")

// applyBatch settles concurrent Apply calls with one fsync. New effects are
// added to the store only once they are all durable, so nothing ever sees an
// effect that a crash could undo. It must be called with mu held.
func (s *Store) applyBatch(ops []*applyOp) {
	if s.closed {
		for _, op := range ops {
			op.err = ErrClosed
		}
		return
	}
	now := time.Now().UTC()
	fresh := make(map[string]*Effect) // first applied by this batch
	var order []*Effect
	var bodies [][]byte
	if s.broken == nil {
		for _, op := range ops {
			if s.byKey[op.key] != nil || fresh[op.key] != nil {
				continue
			}
			e := &Effect{Key: op.key, Value: append([]byte(nil), op.value...), At: now}
			fresh[op.key] = e
			order = append(order, e)
			bodies = append(bodies, encode(nil, e))
		}
		if len(bodies) > 0 {
			if err := s.log.Append(bodies...); err != nil {
				// The log may hold part of the batch; only a reopen can tell
				// which effects landed. Stop writing until then (fail-stop).
				s.broken = fmt.Errorf("sink: write failed, restart required: %w", err)
			}
		}
	}
	if s.broken == nil {
		for _, e := range order {
			s.add(e)
		}
	}
	for _, op := range ops {
		e, durable := s.byKey[op.key]
		if !durable {
			op.err = s.broken
			continue
		}
		// The first op for a fresh key applied it; the rest are repeats.
		applied := fresh[op.key] != nil
		delete(fresh, op.key)
		if !applied {
			s.dups++
		}
		op.res, op.err = Result{Applied: applied, Effect: e.clone()}, nil
	}
}

// Get returns the effect stored under key.
func (s *Store) Get(key string) (Effect, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Effect{}, false, ErrClosed
	}
	e, ok := s.byKey[key]
	if !ok {
		return Effect{}, false, nil
	}
	return e.clone(), true, nil
}

// Effects returns every applied effect in application order.
func (s *Store) Effects() ([]Effect, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	out := make([]Effect, len(s.order))
	for i, e := range s.order {
		out[i] = e.clone()
	}
	return out, nil
}

// Stats reports the number of keys and duplicate applies.
func (s *Store) Stats() (Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Stats{}, ErrClosed
	}
	return Stats{Keys: len(s.order), Duplicates: s.dups}, nil
}

// Recovery reports what Open found in the log.
func (s *Store) Recovery() wal.Info { return s.recInfo }

// Close closes the log and releases the lock.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	s.closed = true
	err := s.log.Close()
	if lerr := s.lock.Close(); err == nil {
		err = lerr
	}
	return err
}

func (e *Effect) clone() Effect {
	c := *e
	c.Value = append([]byte(nil), e.Value...)
	return c
}

func encode(dst []byte, e *Effect) []byte {
	le := binary.LittleEndian
	dst = le.AppendUint64(dst, uint64(e.At.UnixNano()))
	dst = le.AppendUint16(dst, uint16(len(e.Key)))
	dst = append(dst, e.Key...)
	return append(dst, e.Value...)
}

func decode(b []byte) (*Effect, error) {
	if len(b) < fixedBody {
		return nil, fmt.Errorf("record too short (%d bytes)", len(b))
	}
	le := binary.LittleEndian
	at := int64(le.Uint64(b[0:8]))
	n := int(le.Uint16(b[8:10]))
	if n == 0 || n > MaxKey || fixedBody+n > len(b) {
		return nil, fmt.Errorf("bad key length %d in %d-byte record", n, len(b))
	}
	if len(b)-fixedBody-n > MaxValue {
		return nil, fmt.Errorf("value too large")
	}
	return &Effect{
		Key:   string(b[fixedBody : fixedBody+n]),
		Value: append([]byte(nil), b[fixedBody+n:]...),
		At:    time.Unix(0, at).UTC(),
	}, nil
}
