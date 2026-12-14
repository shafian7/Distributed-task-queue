package chaos

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestSupervisorSignalsOnlyItsOwn(t *testing.T) {
	s := NewSupervisor()
	defer s.KillAll()

	// Not ours: this test process itself, and our parent. Both refused.
	for _, pid := range []int{os.Getpid(), os.Getppid(), 1} {
		if err := s.Signal(pid, syscall.SIGTERM); !errors.Is(err, ErrNotOurs) {
			t.Fatalf("Signal(%d) = %v, want ErrNotOurs", pid, err)
		}
	}

	pid, err := s.Start("sleeper", exec.Command("sleep", "30"))
	if err != nil {
		t.Fatal(err)
	}
	done, _ := s.Exited(pid)
	if err := s.Signal(pid, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	if err := s.Signal(pid, syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	if err := s.Kill(pid); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	default:
		t.Fatal("Kill returned before the process exited")
	}
	// Forgotten after the kill: its PID could be recycled, so never again.
	if err := s.Signal(pid, syscall.SIGKILL); !errors.Is(err, ErrNotOurs) {
		t.Fatalf("Signal after Kill = %v, want ErrNotOurs", err)
	}
}

func TestSupervisorRefusesExitedProcess(t *testing.T) {
	s := NewSupervisor()
	defer s.KillAll()
	pid, err := s.Start("true", exec.Command("true"))
	if err != nil {
		t.Fatal(err)
	}
	done, _ := s.Exited(pid)
	<-done
	if err := s.Signal(pid, syscall.SIGKILL); !errors.Is(err, ErrExited) {
		t.Fatalf("Signal to exited process = %v, want ErrExited", err)
	}
}

func TestSupervisorTerminateEscalates(t *testing.T) {
	s := NewSupervisor()
	// A shell that ignores SIGTERM must still be gone after the grace period.
	pid, err := s.Start("stubborn", exec.Command("sh", "-c", `trap "" TERM; sleep 30 & wait`))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // let the trap install
	start := time.Now()
	if err := s.Terminate(pid, 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("Terminate did not escalate to SIGKILL")
	}
}

func TestSupervisorKillAll(t *testing.T) {
	s := NewSupervisor()
	var dones []<-chan struct{}
	for i := 0; i < 3; i++ {
		pid, err := s.Start("sleeper", exec.Command("sleep", "30"))
		if err != nil {
			t.Fatal(err)
		}
		d, _ := s.Exited(pid)
		dones = append(dones, d)
		if i == 0 {
			s.Signal(pid, syscall.SIGSTOP) // a frozen one too
		}
	}
	s.KillAll()
	for i, d := range dones {
		select {
		case <-d:
		default:
			t.Fatalf("process %d still running after KillAll", i)
		}
	}
}
