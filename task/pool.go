package task

import (
	"fmt"
	"sync"
)

// Pool processes tasks of a Manager asynchronously with a fixed number of
// worker goroutines that read task IDs from a bounded channel (the queue).
//
//	Submit(id) ──> [ queue: chan ID, cap N ] ──> worker 1 ─┐
//	                                         ──> worker 2 ─┼──> Manager (mutex) ──> task.Result
//	                                         ──> worker 3 ─┘
//
// Channel ownership: only the Pool sends to queue (in Submit) and only the
// Pool closes it (in Shutdown). Workers only receive.
type Pool struct {
	m       *Manager
	queue   chan ID // bounded queue: buffered channel with a fixed capacity
	workers int
	wg      sync.WaitGroup // counts running workers, Shutdown waits for zero

	// mu protects closed and makes "check closed + send" in Submit and
	// "set closed + close(queue)" in Shutdown atomic with respect to each
	// other. Without it Submit could send to a channel that Shutdown has
	// just closed, and that panics.
	mu     sync.Mutex
	closed bool
}

// NewPool starts `workers` worker goroutines and a queue that holds up to
// `capacity` waiting tasks. Workers run until Shutdown.
func NewPool(m *Manager, workers, capacity int) (*Pool, error) {
	if workers < 1 || capacity < 1 {
		return nil, fmt.Errorf("workers=%d capacity=%d: %w", workers, capacity, ErrInvalidConfig)
	}
	p := &Pool{
		m:       m,
		queue:   make(chan ID, capacity),
		workers: workers,
	}
	p.wg.Add(workers) // before starting goroutines, so Wait cannot run too early
	for i := 1; i <= workers; i++ {
		go p.worker(i)
	}
	return p, nil
}

// Workers returns the number of worker goroutines.
func (p *Pool) Workers() int { return p.workers }

// Capacity returns the maximum number of tasks waiting in the queue.
func (p *Pool) Capacity() int { return cap(p.queue) }

// worker takes task IDs from the queue until the queue is closed AND empty.
// range over a channel ends only after close and after every buffered value
// was received, so tasks accepted before Shutdown are still processed.
func (p *Pool) worker(n int) {
	defer p.wg.Done()
	for id := range p.queue {
		input, err := p.m.begin(id, n)
		if err != nil {
			// Should not happen: Submit enqueued the task and nobody else
			// can start a queued task. Skip it instead of crashing the worker.
			continue
		}
		// Processor errors are stored in the task (status Failed),
		// so the worker just moves on to the next task.
		_, _ = p.m.finish(id, input)
	}
}

// Submit puts a pending task into the queue and returns immediately;
// a worker processes it later. It does not wait for the result.
//
// Errors:
//   - ErrPoolClosed: Shutdown was called, the task stays pending.
//   - ErrQueueFull: no free slot, the task stays pending (submission is
//     rejected, not blocked, so a caller can never hang on a stopped pool).
//   - ErrInvalidTransition: the task is already queued, processing or done.
//   - ErrTaskNotFound: no task with this ID.
func (p *Pool) Submit(id ID) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return fmt.Errorf("submit task %d: %w", id, ErrPoolClosed)
	}
	// Mark first, then send: if we sent first, a worker could receive the
	// ID before the task is marked Queued.
	if err := p.m.enqueue(id); err != nil {
		return fmt.Errorf("submit: %w", err)
	}
	select {
	case p.queue <- id: // free slot: accepted
		return nil
	default: // queue full: roll back so the task is not stuck in Queued
		p.m.unqueue(id)
		return fmt.Errorf("submit task %d: %w", id, ErrQueueFull)
	}
}

// Shutdown stops accepting new tasks, lets the workers finish every task
// already in the queue, and waits until all workers have exited.
// Calling it again is a no-op.
func (p *Pool) Shutdown() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue) // workers drain what is left, then their range loop ends
	}
	p.mu.Unlock() // unlock before Wait: workers never take p.mu, but holding it would block Submit callers for the whole drain

	p.wg.Wait()
}
