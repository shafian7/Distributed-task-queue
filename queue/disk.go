package queue

import (
	"errors"
	"fmt"
	"os"
)

// ErrLocked means another open queue (in this or another process) holds the
// log. Two writers appending to one log would interleave and corrupt it.
var ErrLocked = errors.New("queue: log is locked by another opener")

// Disk is a Queue persisted in a write-ahead log. Every operation is fsynced
// before it returns, so anything a caller saw succeed survives a crash.
//
// Only one Disk may have a given log open at a time (enforced by a lock file
// next to it). Tasks that were in flight when the previous opener died are
// returned to the tail of the queue on open, keeping their attempt counts.
type Disk struct {
	*engine
	lock     *os.File
	recovery RecoveryInfo
}

var _ Queue = (*Disk)(nil)

// OpenDisk opens or creates the queue log at path. A torn tail left by a
// crash is truncated; any other damage fails with ErrCorrupt.
func OpenDisk(path string) (*Disk, error) {
	lock, err := lockFile(path + ".lock")
	if err != nil {
		return nil, err
	}
	st := newState()
	w, info, err := openWAL(path, st.apply)
	if err != nil {
		unlockFile(lock)
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	d := &Disk{engine: newEngine(st, w), lock: lock, recovery: info}

	// Whoever held these leases is gone, so release them. This is logged, not
	// just applied, so the next replay sees the same history we act on.
	if len(st.inFlight) > 0 {
		d.mu.Lock()
		err := d.commit(record{kind: kindRecover})
		d.mu.Unlock()
		if err != nil {
			d.Close()
			return nil, fmt.Errorf("open %s: recover in-flight tasks: %w", path, err)
		}
	}
	return d, nil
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
	if uerr := unlockFile(d.lock); err == nil {
		err = uerr
	}
	return err
}
