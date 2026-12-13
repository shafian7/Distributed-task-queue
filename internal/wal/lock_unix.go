//go:build unix

package wal

import (
	"errors"
	"os"
	"syscall"
)

// ErrLocked means another opener (in this or another process) holds the lock.
var ErrLocked = errors.New("log is locked by another opener")

// Lock takes an exclusive, non-blocking flock on path, creating it if needed.
// Use a separate lock file next to the log rather than the log itself, so the
// lock stays valid when Replace renames a new log over the old one. Close the
// returned file to release it.
//
// flock locks belong to the open file description, so a second open in the
// same process is refused too, and the kernel releases the lock when a
// process dies, even by SIGKILL.
func Lock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	return f, nil
}
