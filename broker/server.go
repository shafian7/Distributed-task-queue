package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"dtq/queue"
)

// maxBody bounds request bodies: a MaxPayload payload grows by 4/3 as base64,
// plus room for the JSON around it.
const maxBody = queue.MaxPayload*4/3 + 64<<10

// Server serves a queue.Queue over HTTP. It does not own the queue: the
// caller opens and closes it.
type Server struct {
	q   queue.Queue
	mux *http.ServeMux
	log *slog.Logger
}

// NewServer returns an http.Handler serving q. A nil logger discards logs.
func NewServer(q queue.Queue, log *slog.Logger) *Server {
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Server{q: q, mux: http.NewServeMux(), log: log}
	s.mux.HandleFunc("POST /v1/enqueue", s.enqueue)
	s.mux.HandleFunc("POST /v1/claim", s.claim)
	s.mux.HandleFunc("POST /v1/ack", s.ack)
	s.mux.HandleFunc("POST /v1/nack", s.nack)
	s.mux.HandleFunc("POST /v1/extend", s.extend)
	s.mux.HandleFunc("POST /v1/reap", s.reap)
	s.mux.HandleFunc("GET /v1/stats", s.stats)
	s.mux.HandleFunc("GET /v1/dead", s.dead)
	s.mux.HandleFunc("POST /v1/dead/requeue", s.requeue)
	s.mux.HandleFunc("POST /v1/dead/delete", s.deleteDead)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func (s *Server) enqueue(w http.ResponseWriter, r *http.Request) {
	var req enqueueRequest
	if !s.decode(w, r, &req) {
		return
	}
	var (
		id      queue.TaskID
		created = true
		err     error
	)
	if req.Key == "" {
		id, err = s.q.Enqueue(req.Payload)
	} else {
		id, created, err = s.q.EnqueueIdempotent(req.Key, req.Payload)
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, enqueueResponse{ID: id, Created: created})
}

func (s *Server) claim(w http.ResponseWriter, r *http.Request) {
	c, err := s.q.Claim()
	if errors.Is(err, queue.ErrEmpty) {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, claimResponse{Task: toWireTask(c.Task), Lease: toWireLease(c.Lease)})
}

func (s *Server) ack(w http.ResponseWriter, r *http.Request)  { s.release(w, r, s.q.Ack) }
func (s *Server) nack(w http.ResponseWriter, r *http.Request) { s.release(w, r, s.q.Nack) }

func (s *Server) release(w http.ResponseWriter, r *http.Request, op func(queue.Lease) error) {
	var req leaseRequest
	if !s.decode(w, r, &req) {
		return
	}
	if err := op(req.Lease.lease()); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) extend(w http.ResponseWriter, r *http.Request) {
	var req extendRequest
	if !s.decode(w, r, &req) {
		return
	}
	l, err := s.q.Extend(req.Lease.lease(), time.Duration(req.DurationMS)*time.Millisecond)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, leaseResponse{Lease: toWireLease(l)})
}

func (s *Server) reap(w http.ResponseWriter, r *http.Request) {
	n, err := s.q.Reap()
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, reapResponse{Reaped: n})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	st, err := s.q.Stats()
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, statsResponse{
		Pending: st.Pending, Delayed: st.Delayed, InFlight: st.InFlight, Done: st.Done, Dead: st.Dead,
	})
}

func (s *Server) dead(w http.ResponseWriter, r *http.Request) {
	ds, err := s.q.Dead()
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := deadResponse{Dead: make([]wireDeadTask, len(ds))}
	for i, d := range ds {
		out.Dead[i] = wireDeadTask{Task: toWireTask(d.Task), DiedAt: d.DiedAt, Reason: d.Reason.String()}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) requeue(w http.ResponseWriter, r *http.Request)    { s.deadOp(w, r, s.q.Requeue) }
func (s *Server) deleteDead(w http.ResponseWriter, r *http.Request) { s.deadOp(w, r, s.q.DeleteDead) }

func (s *Server) deadOp(w http.ResponseWriter, r *http.Request, op func(queue.TaskID) error) {
	var req idRequest
	if !s.decode(w, r, &req) {
		return
	}
	if err := op(req.ID); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// decode reads a JSON body into v, answering 413/400 itself on failure.
func (s *Server) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, codePayloadTooLarge, "request body too large")
			return false
		}
		writeError(w, http.StatusBadRequest, codeBadRequest, "invalid JSON: "+err.Error())
		return false
	}
	return true
}

// fail maps a queue error to its wire code. Anything unrecognized means the
// store is unusable (e.g. failed fsync, fail-stop), so it is reported as 503
// and logged: the operator must restart the broker.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	for _, ce := range codeErrors {
		if errors.Is(err, ce.err) {
			writeError(w, ce.status, ce.code, err.Error())
			return
		}
	}
	s.log.Error("queue operation failed", "path", r.URL.Path, "err", err)
	writeError(w, http.StatusServiceUnavailable, codeUnavailable, err.Error())
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		// Headers are gone; the client will see a truncated body.
		fmt.Fprintln(w)
	}
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, errorResponse{Code: code, Message: msg})
}
