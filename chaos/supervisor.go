package chaos

import (
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// ErrNotOurs means a PID was not started by this supervisor (or has already
// been forgotten). The supervisor refuses to signal it.
var ErrNotOurs = errors.New("chaos: refusing to signal a process this supervisor did not start")

// ErrExited means the process has already exited.
var ErrExited = errors.New("chaos: process already exited")

// Supervisor starts processes and signals only those exact processes.
//
// It never looks processes up by name or pattern. Every signal goes through
// the *os.Process of a command it started itself, and only while that
// process is registered and has not been reaped. Go's os.Process refuses to
// signal a process it has already waited for, so a recycled PID can never
// receive a signal meant for an old one.
type Supervisor struct {
	mu    sync.Mutex
	procs map[int]*proc
}

type proc struct {
	name string
	cmd  *exec.Cmd
	done chan struct{} // closed once the process has exited and been reaped
	err  error         // Wait's result, valid after done
}

func NewSupervisor() *Supervisor { return &Supervisor{procs: map[int]*proc{}} }

// Start starts cmd and registers it. It returns the PID.
func (s *Supervisor) Start(name string, cmd *exec.Cmd) (int, error) {
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("start %s: %w", name, err)
	}
	p := &proc{name: name, cmd: cmd, done: make(chan struct{})}
	pid := cmd.Process.Pid
	s.mu.Lock()
	s.procs[pid] = p
	s.mu.Unlock()
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	return pid, nil
}

func (s *Supervisor) get(pid int) (*proc, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.procs[pid]
	if !ok {
		return nil, fmt.Errorf("%w: pid %d", ErrNotOurs, pid)
	}
	return p, nil
}

// Signal sends sig to pid, which must be a live process this supervisor
// started.
func (s *Supervisor) Signal(pid int, sig syscall.Signal) error {
	p, err := s.get(pid)
	if err != nil {
		return err
	}
	select {
	case <-p.done:
		return fmt.Errorf("%w: %s pid %d", ErrExited, p.name, pid)
	default:
	}
	if err := p.cmd.Process.Signal(sig); err != nil {
		return fmt.Errorf("signal %v to %s pid %d: %w", sig, p.name, pid, err)
	}
	return nil
}

// Kill SIGKILLs pid, waits for it to exit, and forgets it.
func (s *Supervisor) Kill(pid int) error {
	if err := s.Signal(pid, syscall.SIGKILL); err != nil {
		return err
	}
	return s.waitAndForget(pid, 0)
}

// Terminate sends SIGTERM and waits up to grace for a clean exit, then
// SIGKILLs. It forgets the process either way.
func (s *Supervisor) Terminate(pid int, grace time.Duration) error {
	if err := s.Signal(pid, syscall.SIGTERM); err != nil {
		return err
	}
	return s.waitAndForget(pid, grace)
}

// waitAndForget waits for pid to exit (forever if grace is 0, else up to
// grace before a SIGKILL), then drops it from the registry.
func (s *Supervisor) waitAndForget(pid int, grace time.Duration) error {
	p, err := s.get(pid)
	if err != nil {
		return err
	}
	if grace > 0 {
		select {
		case <-p.done:
		case <-time.After(grace):
			_ = p.cmd.Process.Signal(syscall.SIGKILL)
			<-p.done
		}
	} else {
		<-p.done
	}
	s.mu.Lock()
	delete(s.procs, pid)
	s.mu.Unlock()
	return nil
}

// Exited returns a channel closed when pid exits.
func (s *Supervisor) Exited(pid int) (<-chan struct{}, error) {
	p, err := s.get(pid)
	if err != nil {
		return nil, err
	}
	return p.done, nil
}

// KillAll SIGKILLs every registered process that is still running, and waits
// for each. Use it as a deferred cleanup: whatever happens, nothing this
// supervisor started outlives it.
func (s *Supervisor) KillAll() {
	s.mu.Lock()
	pids := make([]int, 0, len(s.procs))
	for pid := range s.procs {
		pids = append(pids, pid)
	}
	s.mu.Unlock()
	for _, pid := range pids {
		if p, err := s.get(pid); err == nil {
			_ = p.cmd.Process.Signal(syscall.SIGCONT) // a stopped process still dies on SIGKILL, but be explicit
			_ = p.cmd.Process.Signal(syscall.SIGKILL)
		}
		_ = s.waitAndForget(pid, 0)
	}
}
