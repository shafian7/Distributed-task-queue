package sink

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func serve(t *testing.T) (*Client, *httptest.Server) {
	t.Helper()
	st := open(t, filepath.Join(t.TempDir(), "sink.log"))
	srv := httptest.NewServer(NewServer(st, nil))
	c := NewClient(srv.URL, nil)
	t.Cleanup(func() { c.Close(); srv.Close() })
	return c, srv
}

func TestClientApplyOnce(t *testing.T) {
	c, _ := serve(t)
	ctx := context.Background()
	r, err := c.Apply(ctx, "task-1", []byte("effect"))
	if err != nil || !r.Applied || string(r.Effect.Value) != "effect" || r.Effect.Seq != 1 {
		t.Fatalf("Apply = %+v, %v", r, err)
	}
	r2, err := c.Apply(ctx, "task-1", []byte("other"))
	if err != nil || r2.Applied || string(r2.Effect.Value) != "effect" || !r2.Effect.At.Equal(r.Effect.At) {
		t.Fatalf("repeat = %+v, %v", r2, err)
	}
	es, err := c.Effects(ctx)
	if err != nil || len(es) != 1 || es[0].Key != "task-1" {
		t.Fatalf("Effects = %+v, %v", es, err)
	}
	st, err := c.Stats(ctx)
	if err != nil || st != (Stats{Keys: 1, Duplicates: 1}) {
		t.Fatalf("Stats = %+v, %v", st, err)
	}
}

// Racing over HTTP (separate connections, separate handler goroutines) still
// applies exactly once.
func TestClientConcurrentSameKey(t *testing.T) {
	c, _ := serve(t)
	var wg sync.WaitGroup
	var mu sync.Mutex
	applied := 0
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r, err := c.Apply(context.Background(), "same", []byte(strconv.Itoa(i)))
			if err != nil {
				t.Error(err)
				return
			}
			if r.Applied {
				mu.Lock()
				applied++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if applied != 1 {
		t.Fatalf("%d applied, want 1", applied)
	}
}

func TestClientErrors(t *testing.T) {
	c, srv := serve(t)
	ctx := context.Background()
	if _, err := c.Apply(ctx, "", nil); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("empty key: %v", err)
	}
	// The server checks too, independently of the client.
	resp, err := http.Post(srv.URL+"/v1/apply", "application/json", strings.NewReader(`{"key":""}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty key over the wire: %d", resp.StatusCode)
	}
	resp, err = http.Post(srv.URL+"/v1/apply", "application/json", strings.NewReader(`{"key":"k","extra":1}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown field: %d", resp.StatusCode)
	}

	srv.Close()
	if _, err := c.Apply(ctx, "k", nil); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("sink down: %v", err)
	}
}
