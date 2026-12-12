package queue_test

import (
	"path/filepath"
	"testing"

	"dtq/queue"
	"dtq/queue/queuetest"
)

func TestMemoryContract(t *testing.T) {
	queuetest.Run(t, func(t *testing.T, opts ...queue.Option) queue.Queue {
		q := queue.NewMemory(opts...)
		t.Cleanup(func() { _ = q.Close() })
		return q
	})
}

func TestDiskContract(t *testing.T) {
	queuetest.Run(t, func(t *testing.T, opts ...queue.Option) queue.Queue {
		d, err := queue.OpenDisk(filepath.Join(t.TempDir(), "q.log"), opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = d.Close() })
		return d
	})
}
