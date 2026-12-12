package queue

// Memory is an in-process Queue with no persistence. It is the reference
// implementation: every other backend must pass the same contract tests.
type Memory struct{ *engine }

var _ Queue = Memory{}

// NewMemory returns an empty in-memory queue.
func NewMemory(opts ...Option) Memory {
	return Memory{newEngine(newState(), nil, opts...)}
}
