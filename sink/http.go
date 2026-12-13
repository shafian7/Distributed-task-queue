package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// Wire protocol. Every response that is not 200 carries
// {"code": ..., "message": ...}; the client maps codes back to this package's
// errors so errors.Is works remotely.
//
//	POST /v1/apply    {"key", "value"(base64)} -> {"applied", "effect"}
//	GET  /v1/effects  -> {"effects": [...]}   (application order)
//	GET  /v1/stats    -> {"keys", "duplicates"}
//	GET  /healthz

type wireEffect struct {
	Key   string    `json:"key"`
	Value []byte    `json:"value"`
	Seq   uint64    `json:"seq"`
	At    time.Time `json:"at"`
}

type applyRequest struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

type applyResponse struct {
	Applied bool       `json:"applied"`
	Effect  wireEffect `json:"effect"`
}

type effectsResponse struct {
	Effects []wireEffect `json:"effects"`
}

type statsResponse struct {
	Keys       int    `json:"keys"`
	Duplicates uint64 `json:"duplicates"`
}

type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ErrUnavailable means the sink could not be reached or reported its store
// unusable. Whether an Apply took effect is unknown; retrying it with the
// same key is always safe, which is the point of the sink.
var ErrUnavailable = errors.New("sink: unavailable")

var errBadRequest = errors.New("sink: bad request")

var codeErrors = []struct {
	code   string
	status int
	err    error
}{
	{"invalid_key", http.StatusBadRequest, ErrInvalidKey},
	{"value_too_large", http.StatusRequestEntityTooLarge, ErrValueTooLarge},
	{"closed", http.StatusServiceUnavailable, ErrClosed},
	{"bad_request", http.StatusBadRequest, errBadRequest},
}

// maxBody bounds request bodies: base64 grows a value by 4/3.
const maxBody = MaxValue*4/3 + MaxKey + 64<<10

func toWire(e Effect) wireEffect {
	return wireEffect{Key: e.Key, Value: e.Value, Seq: e.Seq, At: e.At}
}

func (w wireEffect) effect() Effect {
	return Effect{Key: w.Key, Value: w.Value, Seq: w.Seq, At: w.At}
}

// Server serves a Store over HTTP. It does not own the store.
type Server struct {
	st  *Store
	mux *http.ServeMux
	log *slog.Logger
}

// NewServer returns an http.Handler serving st. A nil logger discards logs.
func NewServer(st *Store, log *slog.Logger) *Server {
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Server{st: st, mux: http.NewServeMux(), log: log}
	s.mux.HandleFunc("POST /v1/apply", s.apply)
	s.mux.HandleFunc("GET /v1/effects", s.effects)
	s.mux.HandleFunc("GET /v1/stats", s.stats)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func (s *Server) apply(w http.ResponseWriter, r *http.Request) {
	var req applyRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			s.fail(w, r, ErrValueTooLarge)
			return
		}
		s.fail(w, r, fmt.Errorf("%w: invalid JSON: %v", errBadRequest, err))
		return
	}
	res, err := s.st.Apply(req.Key, req.Value)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, applyResponse{Applied: res.Applied, Effect: toWire(res.Effect)})
}

func (s *Server) effects(w http.ResponseWriter, r *http.Request) {
	es, err := s.st.Effects()
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := effectsResponse{Effects: make([]wireEffect, len(es))}
	for i, e := range es {
		out.Effects[i] = toWire(e)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	st, err := s.st.Stats()
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, statsResponse{Keys: st.Keys, Duplicates: st.Duplicates})
}

// fail maps an error to its wire code. Anything unrecognized (a failed
// fsync, fail-stop) is a 503 and is logged: the operator must restart.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	for _, ce := range codeErrors {
		if errors.Is(err, ce.err) {
			writeJSON(w, ce.status, errorResponse{Code: ce.code, Message: err.Error()})
			return
		}
	}
	s.log.Error("sink operation failed", "path", r.URL.Path, "err", err)
	writeJSON(w, http.StatusServiceUnavailable, errorResponse{Code: "unavailable", Message: err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Client talks to a sink server. It never retries on its own.
type Client struct {
	base string
	hc   *http.Client
}

// NewClient returns a client for the sink at baseURL (e.g.
// "http://sink:8081"). A nil hc gets a client with a 30s timeout.
func NewClient(baseURL string, hc *http.Client) *Client {
	if hc == nil {
		hc = &http.Client{
			Timeout:   30 * time.Second,
			Transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: 90 * time.Second},
		}
	}
	return &Client{base: strings.TrimRight(baseURL, "/"), hc: hc}
}

// Apply records value under key unless key was already applied; see
// Store.Apply. On ErrUnavailable the outcome is unknown, and calling Apply
// again with the same key settles it.
func (c *Client) Apply(ctx context.Context, key string, value []byte) (Result, error) {
	if len(key) == 0 || len(key) > MaxKey {
		return Result{}, ErrInvalidKey
	}
	if len(value) > MaxValue {
		return Result{}, ErrValueTooLarge
	}
	var resp applyResponse
	if err := c.do(ctx, http.MethodPost, "/v1/apply", applyRequest{Key: key, Value: value}, &resp); err != nil {
		return Result{}, err
	}
	return Result{Applied: resp.Applied, Effect: resp.Effect.effect()}, nil
}

// Effects returns every applied effect in application order.
func (c *Client) Effects(ctx context.Context) ([]Effect, error) {
	var resp effectsResponse
	if err := c.do(ctx, http.MethodGet, "/v1/effects", nil, &resp); err != nil {
		return nil, err
	}
	out := make([]Effect, len(resp.Effects))
	for i, e := range resp.Effects {
		out[i] = e.effect()
	}
	return out, nil
}

// Stats returns the sink's key and duplicate counts.
func (c *Client) Stats(ctx context.Context) (Stats, error) {
	var resp statsResponse
	if err := c.do(ctx, http.MethodGet, "/v1/stats", nil, &resp); err != nil {
		return Stats{}, err
	}
	return Stats{Keys: resp.Keys, Duplicates: resp.Duplicates}, nil
}

// Close releases idle connections.
func (c *Client) Close() { c.hc.CloseIdleConnections() }

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("%w: %s %s: %w", ErrUnavailable, method, path, ctx.Err())
		}
		return fmt.Errorf("%w: %s %s: %v", ErrUnavailable, method, path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return fmt.Errorf("%w: %s: decoding response: %v", ErrUnavailable, path, err)
		}
		return nil
	}
	var e errorResponse
	_ = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&e)
	for _, ce := range codeErrors {
		if e.Code == ce.code {
			return fmt.Errorf("%w (sink: %s)", ce.err, e.Message)
		}
	}
	return fmt.Errorf("%w: %s returned %d %s: %s", ErrUnavailable, path, resp.StatusCode, e.Code, e.Message)
}
