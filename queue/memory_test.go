package queue

import "testing"

func TestMemoryContract(t *testing.T) {
	runContract(t, func(t *testing.T) Queue {
		q := NewMemory()
		t.Cleanup(func() { _ = q.Close() })
		return q
	})
}
