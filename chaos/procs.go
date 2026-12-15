package chaos

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"os/exec"
	"sync/atomic"
	"time"
)

// StartLogged starts cmd like Start and calls onLine for each line it writes
// to stderr, with its PID. onLine runs on the goroutine copying that output,
// so it must not block on anything that waits for the process.
func (s *Supervisor) StartLogged(name string, cmd *exec.Cmd, onLine func(pid int, line []byte)) (int, error) {
	var pidv atomic.Int64 // the copier may see output before Start returns
	cmd.Stderr = &lineWriter{fn: func(line []byte) { onLine(int(pidv.Load()), line) }}
	pid, err := s.Start(name, cmd)
	if err != nil {
		return 0, err
	}
	pidv.Store(int64(pid))
	return pid, nil
}

// StartServer starts a server program and waits for its JSON log line whose
// msg is listening; that line carries the bound address in "addr". It
// returns the PID and the server's base URL.
func (s *Supervisor) StartServer(name string, cmd *exec.Cmd, listening string, onLine func(pid int, line []byte)) (int, string, error) {
	addrC := make(chan string, 1)
	pid, err := s.StartLogged(name, cmd, func(pid int, line []byte) {
		if onLine != nil {
			onLine(pid, line)
		}
		var l struct{ Msg, Addr string }
		if json.Unmarshal(line, &l) == nil && l.Msg == listening {
			select {
			case addrC <- l.Addr:
			default:
			}
		}
	})
	if err != nil {
		return 0, "", err
	}
	exited, _ := s.Exited(pid)
	select {
	case addr := <-addrC:
		return pid, "http://" + addr, nil
	case <-exited:
		_ = s.waitAndForget(pid, 0)
		return 0, "", fmt.Errorf("%s exited at startup", name)
	case <-time.After(15 * time.Second):
		_ = s.Kill(pid)
		return 0, "", fmt.Errorf("%s did not start listening", name)
	}
}

// FreeAddr returns a loopback address that was free a moment ago, for a
// server that must keep the same address across restarts.
func FreeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

// lineWriter calls fn for each complete line written to it. exec runs it on
// one goroutine per process, and cmd.Wait returns only after the last line,
// so nothing a killed process wrote is lost.
type lineWriter struct {
	buf []byte
	fn  func([]byte)
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			return len(p), nil
		}
		w.fn(append([]byte(nil), w.buf[:i]...))
		w.buf = w.buf[i+1:]
	}
}
