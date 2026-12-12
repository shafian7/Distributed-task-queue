package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"dtq/queue"
	"dtq/queue/queuetest"
)

// serve puts q behind a real HTTP server and returns a client for it.
func serve(t *testing.T, q queue.Queue) (*Client, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(NewServer(q, nil))
	c := NewClient(srv.URL, nil)
	t.Cleanup(func() {
		_ = c.Close()
		srv.Close()
		_ = q.Close()
	})
	return c, srv
}

// The remote client must behave exactly like the in-process queues: same
// FIFO order, fencing, lease expiry, errors. The clock lives in the broker.
func TestClientContractMemory(t *testing.T) {
	queuetest.Run(t, func(t *testing.T, opts ...queue.Option) queue.Queue {
		c, _ := serve(t, queue.NewMemory(opts...))
		return c
	})
}

func TestClientContractDisk(t *testing.T) {
	queuetest.Run(t, func(t *testing.T, opts ...queue.Option) queue.Queue {
		d, err := queue.OpenDisk(filepath.Join(t.TempDir(), "q.log"), opts...)
		if err != nil {
			t.Fatal(err)
		}
		c, _ := serve(t, d)
		return c
	})
}

// Raw HTTP checks of the wire contract, independent of the Go client.
func TestServerStatusCodes(t *testing.T) {
	_, srv := serve(t, queue.NewMemory())
	post := func(path, body string) (int, string) {
		t.Helper()
		resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var e errorResponse
		json.NewDecoder(resp.Body).Decode(&e)
		return resp.StatusCode, e.Code
	}

	cases := []struct {
		name, path, body string
		status           int
		code             string
	}{
		{"claim on empty", "/v1/claim", `{}`, 204, ""},
		{"ack unknown lease", "/v1/ack", `{"lease":{"task_id":"t-1","token":1}}`, 409, codeLeaseLost},
		{"extend zero", "/v1/extend", `{"lease":{"task_id":"t-1","token":1},"duration_ms":0}`, 400, codeInvalidDuration},
		{"malformed JSON", "/v1/enqueue", `{"payload":`, 400, codeBadRequest},
		{"unknown field", "/v1/enqueue", `{"payload":"aGk=","priority":9}`, 400, codeBadRequest},
		{"enqueue ok", "/v1/enqueue", `{"payload":"aGk="}`, 200, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, code := post(tc.path, tc.body)
			if status != tc.status || code != tc.code {
				t.Fatalf("got %d %q, want %d %q", status, code, tc.status, tc.code)
			}
		})
	}

	t.Run("oversized payload checked by the server", func(t *testing.T) {
		big, _ := json.Marshal(enqueueRequest{Payload: make([]byte, queue.MaxPayload+1)})
		resp, err := http.Post(srv.URL+"/v1/enqueue", "application/json", bytes.NewReader(big))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("status %d, want 413", resp.StatusCode)
		}
	})

	t.Run("wrong method", func(t *testing.T) {
		resp, err := http.Get(srv.URL + "/v1/claim")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("GET /v1/claim = %d, want 405", resp.StatusCode)
		}
	})
}

func TestClientReportsUnreachableBroker(t *testing.T) {
	srv := httptest.NewServer(NewServer(queue.NewMemory(), nil))
	srv.Close() // nothing is listening any more
	c := NewClient(srv.URL, nil)
	if _, err := c.Claim(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Claim = %v, want ErrUnavailable", err)
	}
}

// brokenQueue simulates a store that has failed stop (e.g. fsync error).
type brokenQueue struct{ queue.Queue }

var errDisk = errors.New("fsync: input/output error")

func (brokenQueue) Enqueue([]byte) (queue.TaskID, error) { return "", errDisk }

func TestStoreFailureIsUnavailable(t *testing.T) {
	c, _ := serve(t, brokenQueue{queue.NewMemory()})
	_, err := c.Enqueue([]byte("x"))
	if !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "fsync") {
		t.Fatalf("Enqueue = %v, want ErrUnavailable mentioning the cause", err)
	}
}

// Closing the broker's queue is reported as ErrClosed, not a transport error.
func TestClosedQueueBehindBroker(t *testing.T) {
	q := queue.NewMemory()
	c, _ := serve(t, q)
	q.Close()
	if _, err := c.Claim(); !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("Claim = %v, want ErrClosed", err)
	}
}
