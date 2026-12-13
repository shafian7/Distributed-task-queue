// Package broker exposes a queue.Queue over HTTP and provides a client that
// implements queue.Queue against it. One broker process owns the store, its
// leases and its clock; any number of worker processes connect as clients.
//
// Every endpoint is POST with a JSON body, except GET /v1/stats and
// GET /healthz. Errors come back as {"code": ..., "message": ...} with a
// status code, and the client maps codes back to the queue package's errors,
// so errors.Is works the same remotely as in-process.
//
// The client never retries on its own. A request that fails in transit may
// or may not have been applied by the broker: an Ack whose response was lost
// is done, and retrying it returns ErrLeaseLost. Callers that need retries
// must treat that answer as ambiguous. For enqueue, idempotency keys make a
// retry safe: POST /v1/enqueue with the same "key" returns the same task.
package broker

import (
	"errors"
	"net/http"
	"time"

	"dtq/queue"
)

type wireTask struct {
	ID         queue.TaskID `json:"id"`
	Payload    []byte       `json:"payload"`
	Attempts   int          `json:"attempts"`
	EnqueuedAt time.Time    `json:"enqueued_at"`
}

type wireLease struct {
	TaskID   queue.TaskID `json:"task_id"`
	Token    uint64       `json:"token"`
	Deadline time.Time    `json:"deadline"`
	TTLNanos int64        `json:"ttl_ns"`
}

type enqueueRequest struct {
	Payload []byte `json:"payload"`
	Key     string `json:"key,omitempty"` // optional idempotency key
}

type enqueueResponse struct {
	ID      queue.TaskID `json:"id"`
	Created bool         `json:"created"` // false: the key was already used
}

type claimResponse struct {
	Task  wireTask  `json:"task"`
	Lease wireLease `json:"lease"`
}

type leaseRequest struct {
	Lease wireLease `json:"lease"`
}

type extendRequest struct {
	Lease      wireLease `json:"lease"`
	DurationMS int64     `json:"duration_ms"`
}

type leaseResponse struct {
	Lease wireLease `json:"lease"`
}

type reapResponse struct {
	Reaped int `json:"reaped"`
}

type statsResponse struct {
	Pending  int `json:"pending"`
	Delayed  int `json:"delayed"`
	InFlight int `json:"in_flight"`
	Done     int `json:"done"`
	Dead     int `json:"dead"`
}

type wireDeadTask struct {
	Task   wireTask  `json:"task"`
	DiedAt time.Time `json:"died_at"`
	Reason string    `json:"reason"` // "nacked" or "lease_expired"
}

type deadResponse struct {
	Dead []wireDeadTask `json:"dead"`
}

type idRequest struct {
	ID queue.TaskID `json:"id"`
}

type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Error codes on the wire. Each maps to one queue error.
const (
	codeLeaseLost       = "lease_lost"
	codePayloadTooLarge = "payload_too_large"
	codeInvalidDuration = "invalid_duration"
	codeInvalidKey      = "invalid_key"
	codeNotFound        = "not_found"
	codeClosed          = "closed"
	codeBadRequest      = "bad_request"
	codeUnavailable     = "unavailable"
)

// errBadRequest is returned by the client when the broker rejected a request
// as malformed. Seeing it means a client/server version mismatch or a bug.
var errBadRequest = errors.New("broker: bad request")

var codeErrors = []struct {
	code   string
	status int
	err    error
}{
	{codeLeaseLost, http.StatusConflict, queue.ErrLeaseLost},
	{codePayloadTooLarge, http.StatusRequestEntityTooLarge, queue.ErrPayloadTooLarge},
	{codeInvalidDuration, http.StatusBadRequest, queue.ErrInvalidDuration},
	{codeInvalidKey, http.StatusBadRequest, queue.ErrInvalidKey},
	{codeNotFound, http.StatusNotFound, queue.ErrNotFound},
	{codeClosed, http.StatusServiceUnavailable, queue.ErrClosed},
	{codeBadRequest, http.StatusBadRequest, errBadRequest},
}

func toWireTask(t queue.Task) wireTask {
	return wireTask{ID: t.ID, Payload: t.Payload, Attempts: t.Attempts, EnqueuedAt: t.EnqueuedAt}
}

func (w wireTask) task() queue.Task {
	return queue.Task{ID: w.ID, Payload: w.Payload, Attempts: w.Attempts, EnqueuedAt: w.EnqueuedAt}
}

func reasonFromWire(s string) queue.FailReason {
	for _, r := range []queue.FailReason{queue.FailNacked, queue.FailLeaseExpired} {
		if r.String() == s {
			return r
		}
	}
	return 0
}

func toWireLease(l queue.Lease) wireLease {
	return wireLease{TaskID: l.TaskID, Token: l.Token, Deadline: l.Deadline, TTLNanos: int64(l.TTL)}
}

func (w wireLease) lease() queue.Lease {
	return queue.Lease{TaskID: w.TaskID, Token: w.Token, Deadline: w.Deadline, TTL: time.Duration(w.TTLNanos)}
}
