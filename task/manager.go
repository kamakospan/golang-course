package task

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Manager creates, stores, retrieves and processes tasks in memory.
// It is safe for use by many goroutines at once: the main goroutine,
// the workers of a Pool and any other caller.
type Manager struct {
	processor Processor // stateless, safe to call from many goroutines

	// mu protects tasks, nextID and every field of every *Task in the map.
	// Locking only the map would not be enough: a worker changes
	// t.Status and t.Result through the pointer, and that is a write
	// to shared memory too.
	mu     sync.RWMutex
	tasks  map[ID]*Task
	nextID ID
}

// NewManager returns an empty Manager that processes tasks with p.
func NewManager(p Processor) *Manager {
	return &Manager{
		processor: p,
		tasks:     make(map[ID]*Task),
		nextID:    1,
	}
}

// The map stores *Task, not Task: an element of a map is not addressable,
// so with map[ID]Task we could not call pointer methods like Start()
// on it or change its fields in place.

// Create validates the input, stores a new pending task and returns a copy of it.
func (m *Manager) Create(input string) (Task, error) {
	// Validation does not touch shared state, so it runs before the lock.
	if err := m.processor.Validate(input); err != nil {
		return Task{}, fmt.Errorf("create task: %w", err)
	}

	// Reading nextID, storing the task and incrementing nextID must be one
	// atomic step, otherwise two goroutines could get the same ID.
	m.mu.Lock()
	defer m.mu.Unlock()
	t := &Task{ID: m.nextID, Input: input, Status: StatusPending}
	m.tasks[t.ID] = t
	m.nextID++
	return *t, nil
}

// Get returns a copy of the task with the given ID.
// Returning a copy (not *Task) means callers cannot change the stored
// task behind the Manager's back, e.g. set Status to Completed directly.
// The copy is made under the lock, so it is never half-updated.
func (m *Manager) Get(id ID) (Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("get task %d: %w", id, ErrTaskNotFound)
	}
	return *t, nil
}

// List returns copies of all tasks, ordered by ID.
func (m *Manager) List() []Task {
	m.mu.RLock()
	out := make([]Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		out = append(out, *t)
	}
	m.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Process runs a pending task synchronously in the calling goroutine
// (the Checkpoint 1 path). A queued task belongs to the worker pool,
// so it cannot be processed here.
func (m *Manager) Process(id ID) (Task, error) {
	return m.ProcessContext(context.Background(), id)
}

// ProcessContext is Process with a context: if ctx is canceled or times out
// while the text is analyzed, the task ends Canceled or Failed, never Completed.
func (m *Manager) ProcessContext(ctx context.Context, id ID) (Task, error) {
	input, err := m.begin(id, 0)
	if err != nil {
		return Task{}, fmt.Errorf("process: %w", err)
	}
	return m.finish(ctx, id, input)
}

// begin moves the task to Processing and returns its input.
// The status check and the status change happen under one lock, so two
// goroutines can never both start the same task (check-then-act is atomic).
// worker is 0 for the synchronous path, otherwise the pool worker number.
func (m *Manager) begin(id ID, worker int) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return "", fmt.Errorf("task %d: %w", id, ErrTaskNotFound)
	}
	if worker == 0 && t.Status == StatusQueued {
		return "", fmt.Errorf("task %d is queued for a worker: %w", id, ErrInvalidTransition)
	}
	if err := t.Start(); err != nil {
		return "", err
	}
	t.Worker = worker
	return t.Input, nil
}

// finish runs the processor WITHOUT holding the lock (processing can be
// slow, and other goroutines must still be able to Get/Create meanwhile),
// then stores the result under the lock.
//
// Outcome:
//   - processor ok and ctx still alive      -> Completed
//   - ctx deadline exceeded (task timeout)  -> Failed ("processing timed out: ...")
//   - ctx canceled (forced shutdown)        -> Canceled
//   - any other processor error             -> Failed
func (m *Manager) finish(ctx context.Context, id ID, input string) (Task, error) {
	result, procErr := m.processor.Process(ctx, input)
	if procErr == nil && ctx.Err() != nil {
		// The processor ignored the context and finished after the deadline.
		// The result came too late: do not report it as a success.
		procErr = ctx.Err()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.tasks[id] // exists: a task that reached begin() is never removed
	switch {
	case errors.Is(procErr, context.DeadlineExceeded):
		procErr = fmt.Errorf("processing timed out: %w", procErr)
		_ = t.Fail(procErr) // cannot fail: only begin() moves a task to Processing, and only once
		return *t, fmt.Errorf("process task %d: %w", id, procErr)
	case errors.Is(procErr, context.Canceled):
		_ = t.Cancel(procErr)
		return *t, fmt.Errorf("process task %d: %w", id, procErr)
	case procErr != nil:
		_ = t.Fail(procErr)
		return *t, fmt.Errorf("process task %d: %w", id, procErr)
	}
	if err := t.Complete(result); err != nil {
		return Task{}, fmt.Errorf("process: %w", err)
	}
	return *t, nil
}

// enqueue marks a task as accepted by the pool (Pending -> Queued).
func (m *Manager) enqueue(id ID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return fmt.Errorf("task %d: %w", id, ErrTaskNotFound)
	}
	return t.Enqueue()
}

// unqueue rolls back enqueue when the task could not enter the queue.
func (m *Manager) unqueue(id ID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_ = m.tasks[id].Unqueue() // cannot fail: the caller just enqueued it and still owns the submission
}

// cancelQueued moves a queued task that will never be processed (the pool
// was forced to stop) to Canceled, so it does not stay "queued" forever.
func (m *Manager) cancelQueued(id ID, reason error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.tasks[id]; ok {
		_ = t.Cancel(reason)
	}
}

// remove deletes a task that was created but never accepted by the pool
// (queue full or pool closed). Only Pool.Add uses it, so a rejected HTTP
// request does not leave an orphan "pending" task behind.
func (m *Manager) remove(id ID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.tasks[id]; ok && t.Status == StatusPending {
		delete(m.tasks, id)
	}
}
