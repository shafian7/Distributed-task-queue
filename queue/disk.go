package queue

import (
	"errors"
	"fmt"
	"os"

	"dtq/internal/wal"
)

// ErrLocked means another open queue (in this or another process) holds the
// log. Two writers appending to one log would interleave and corrupt it.
var ErrLocked = wal.ErrLocked

// Disk is a Queue persisted in a write-ahead log. Every operation is fsynced
// before it returns, so anything a caller saw succeed survives a crash.
//
// Only one Disk may have a given log open at a time (enforced by a lock file
// next to it). Leases survive a restart: a task in flight when the process
// stopped stays leased until its deadline, so a worker that is still alive
// (talking to a restarted broker) can finish and ack it. If nobody does, it
// expires and is redelivered like any other lost lease.
type Disk struct {
	*engine
	log      *logSink
	lock     *os.File
	recovery RecoveryInfo
}

var _ Queue = (*Disk)(nil)

// OpenDisk opens or creates the queue log at path. A torn tail left by a
// crash is truncated; any other damage fails with ErrCorrupt.
func OpenDisk(path string, opts ...Option) (*Disk, error) {
	lock, err := wal.Lock(path + ".lock")
	if err != nil {
		return nil, err
	}
	st := newState()
	l, info, err := openLog(path, st)
	if err != nil {
		lock.Close()
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	s := &logSink{log: l}
	return &Disk{engine: newEngine(st, s, opts...), log: s, lock: lock, recovery: info}, nil
}

// Compact rewrites the log to hold only live state: one snapshot record, one
// record per idempotency key still inside its dedup window, and one per
// pending or in-flight task. Acked tasks, their history and expired keys are
// dropped. Leases stay valid across compaction, and it is safe to crash at any
// point during it. Other operations wait while it runs.
func (d *Disk) Compact() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.usable(); err != nil {
		return err
	}
	cutoff := d.keyCutoffLocked()
	fatal, err := d.log.replaceWith(d.st.snapshot(cutoff))
	if fatal {
		d.broken = fmt.Errorf("queue: compaction could not be made durable, reopen required: %w", err)
		return d.broken
	}
	if err == nil {
		// Expired keys are gone from the log; drop them from memory too, so
		// the live state still equals what the log replays to.
		d.st.pruneKeys(cutoff)
	}
	return err
}

// LogSize reports the log file's current size in bytes.
func (d *Disk) LogSize() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.log.log.Size()
}

// Recovery reports what opening the log found.
func (d *Disk) Recovery() RecoveryInfo { return d.recovery }

// Close flushes nothing (every write is already durable), closes the log and
// releases the lock.
func (d *Disk) Close() error {
	err := d.engine.Close()
	if errors.Is(err, ErrClosed) {
		return err
	}
	if uerr := d.lock.Close(); err == nil {
		err = uerr
	}
	return err
}
