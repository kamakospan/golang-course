package task

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Manager = in-memory storage of tasks, safe for many goroutines
type Manager struct {
	processor Processor

	// mu guards the map AND the task fields (workers change them via pointer)
	mu     sync.RWMutex
	tasks  map[ID]*Task
	nextID ID
}

func NewManager(p Processor) *Manager {
	return &Manager{
		processor: p,
		tasks:     make(map[ID]*Task),
		nextID:    1,
	}
}

// map holds *Task so we can change tasks in place

func (m *Manager) Create(input string) (Task, error) {
	if err := m.processor.Validate(input); err != nil {
		return Task{}, fmt.Errorf("create task: %w", err)
	}

	// one lock for read id + save + id++, else two tasks could get same id
	m.mu.Lock()
	defer m.mu.Unlock()
	t := &Task{ID: m.nextID, Input: input, Status: StatusPending}
	m.tasks[t.ID] = t
	m.nextID++
	return *t, nil
}

// returns a copy, not a pointer, so nobody changes it from outside
func (m *Manager) Get(id ID) (Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("get task %d: %w", id, ErrTaskNotFound)
	}
	return *t, nil
}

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

// sync version from cp1
func (m *Manager) Process(id ID) (Task, error) {
	return m.ProcessContext(context.Background(), id)
}

func (m *Manager) ProcessContext(ctx context.Context, id ID) (Task, error) {
	input, err := m.begin(id, 0)
	if err != nil {
		return Task{}, fmt.Errorf("process: %w", err)
	}
	return m.finish(ctx, id, input)
}

// check status + set Processing under one lock -> no double start
// worker 0 = sync path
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

// process WITHOUT lock (slow), save result WITH lock
// ok -> Completed, timeout -> Failed, canceled -> Canceled, other err -> Failed
func (m *Manager) finish(ctx context.Context, id ID, input string) (Task, error) {
	result, procErr := m.processor.Process(ctx, input)
	if procErr == nil && ctx.Err() != nil { // finished but too late = not a success
		procErr = ctx.Err()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.tasks[id]
	switch {
	case errors.Is(procErr, context.DeadlineExceeded):
		procErr = fmt.Errorf("processing timed out: %w", procErr)
		_ = t.Fail(procErr)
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

// Pending -> Queued
func (m *Manager) enqueue(id ID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return fmt.Errorf("task %d: %w", id, ErrTaskNotFound)
	}
	return t.Enqueue()
}

// undo enqueue when queue was full
func (m *Manager) unqueue(id ID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_ = m.tasks[id].Unqueue()
}

// forced stop: queued task won't run, mark canceled instead of stuck queued
func (m *Manager) cancelQueued(id ID, reason error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.tasks[id]; ok {
		_ = t.Cancel(reason)
	}
}

// used by Add: delete task the pool didn't accept (only if still Pending)
func (m *Manager) remove(id ID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.tasks[id]; ok && t.Status == StatusPending {
		delete(m.tasks, id)
	}
}
