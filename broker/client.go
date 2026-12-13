package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"dtq/queue"
)

// ErrUnavailable means the broker could not be reached, or reported that its
// store is unusable. Whether a mutating request was applied is unknown.
var ErrUnavailable = errors.New("broker: unavailable")

// Client is a queue.Queue backed by a remote broker.
type Client struct {
	base   string
	hc     *http.Client
	closed atomic.Bool
}

var _ queue.Queue = (*Client)(nil)

// NewClient returns a client for the broker at baseURL (e.g.
// "http://broker:8080"). A nil hc gets a client with a 30s timeout.
func NewClient(baseURL string, hc *http.Client) *Client {
	if hc == nil {
		hc = &http.Client{
			Timeout:   30 * time.Second,
			Transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second},
		}
	}
	return &Client{base: strings.TrimRight(baseURL, "/"), hc: hc}
}

func (c *Client) Enqueue(payload []byte) (queue.TaskID, error) {
	if len(payload) > queue.MaxPayload {
		return "", queue.ErrPayloadTooLarge
	}
	var resp enqueueResponse
	if _, err := c.do(http.MethodPost, "/v1/enqueue", enqueueRequest{Payload: payload}, &resp); err != nil {
		return "", err
	}
	return resp.ID, nil
}

func (c *Client) EnqueueIdempotent(key string, payload []byte) (queue.TaskID, bool, error) {
	if len(key) == 0 || len(key) > queue.MaxKeyLen {
		return "", false, queue.ErrInvalidKey
	}
	if len(payload) > queue.MaxPayload {
		return "", false, queue.ErrPayloadTooLarge
	}
	var resp enqueueResponse
	if _, err := c.do(http.MethodPost, "/v1/enqueue", enqueueRequest{Payload: payload, Key: key}, &resp); err != nil {
		return "", false, err
	}
	return resp.ID, resp.Created, nil
}

func (c *Client) Claim() (queue.Claimed, error) {
	var resp claimResponse
	status, err := c.do(http.MethodPost, "/v1/claim", struct{}{}, &resp)
	if err != nil {
		return queue.Claimed{}, err
	}
	if status == http.StatusNoContent {
		return queue.Claimed{}, queue.ErrEmpty
	}
	return queue.Claimed{Task: resp.Task.task(), Lease: resp.Lease.lease()}, nil
}

func (c *Client) Ack(l queue.Lease) error {
	_, err := c.do(http.MethodPost, "/v1/ack", leaseRequest{Lease: toWireLease(l)}, nil)
	return err
}

func (c *Client) Nack(l queue.Lease) error {
	_, err := c.do(http.MethodPost, "/v1/nack", leaseRequest{Lease: toWireLease(l)}, nil)
	return err
}

func (c *Client) Extend(l queue.Lease, d time.Duration) (queue.Lease, error) {
	if d <= 0 {
		return queue.Lease{}, queue.ErrInvalidDuration
	}
	// Round up so a sub-millisecond duration never becomes zero on the wire.
	ms := (d + time.Millisecond - 1) / time.Millisecond
	var resp leaseResponse
	if _, err := c.do(http.MethodPost, "/v1/extend", extendRequest{Lease: toWireLease(l), DurationMS: int64(ms)}, &resp); err != nil {
		return queue.Lease{}, err
	}
	return resp.Lease.lease(), nil
}

func (c *Client) Reap() (int, error) {
	var resp reapResponse
	if _, err := c.do(http.MethodPost, "/v1/reap", struct{}{}, &resp); err != nil {
		return 0, err
	}
	return resp.Reaped, nil
}

func (c *Client) Stats() (queue.Stats, error) {
	var resp statsResponse
	if _, err := c.do(http.MethodGet, "/v1/stats", nil, &resp); err != nil {
		return queue.Stats{}, err
	}
	return queue.Stats{
		Pending: resp.Pending, Delayed: resp.Delayed, InFlight: resp.InFlight, Done: resp.Done, Dead: resp.Dead,
	}, nil
}

func (c *Client) Dead() ([]queue.DeadTask, error) {
	var resp deadResponse
	if _, err := c.do(http.MethodGet, "/v1/dead", nil, &resp); err != nil {
		return nil, err
	}
	out := make([]queue.DeadTask, len(resp.Dead))
	for i, d := range resp.Dead {
		out[i] = queue.DeadTask{Task: d.Task.task(), DiedAt: d.DiedAt, Reason: reasonFromWire(d.Reason)}
	}
	return out, nil
}

func (c *Client) Requeue(id queue.TaskID) error {
	_, err := c.do(http.MethodPost, "/v1/dead/requeue", idRequest{ID: id}, nil)
	return err
}

func (c *Client) DeleteDead(id queue.TaskID) error {
	_, err := c.do(http.MethodPost, "/v1/dead/delete", idRequest{ID: id}, nil)
	return err
}

// Close stops this client; the broker and its queue keep running.
func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return queue.ErrClosed
	}
	c.hc.CloseIdleConnections()
	return nil
}

// do sends a request and decodes a 200 body into out. It returns the status
// for successful responses (200 or 204) and a mapped error otherwise.
func (c *Client) do(method, path string, in, out any) (int, error) {
	if c.closed.Load() {
		return 0, queue.ErrClosed
	}
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.base+path, body)
	if err != nil {
		return 0, err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%w: %s %s: %v", ErrUnavailable, method, path, err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		if out != nil {
			if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
				return 0, fmt.Errorf("%w: %s: decoding response: %v", ErrUnavailable, path, err)
			}
		}
		return resp.StatusCode, nil
	case http.StatusNoContent:
		return resp.StatusCode, nil
	}

	var e errorResponse
	_ = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&e)
	for _, ce := range codeErrors {
		if e.Code == ce.code {
			return 0, fmt.Errorf("%w (broker: %s)", ce.err, e.Message)
		}
	}
	return 0, fmt.Errorf("%w: %s returned %d %s: %s", ErrUnavailable, path, resp.StatusCode, e.Code, e.Message)
}
