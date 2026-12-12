package queue

import "testing"

func TestMemoryContract(t *testing.T) {
	runContract(t, func(t *testing.T, opts ...Option) Queue {
		q := NewMemory(opts...)
		t.Cleanup(func() { _ = q.Close() })
		return q
	})
}
