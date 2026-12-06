package task

import (
	"context"
	"fmt"
	"sync"
	"time"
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
//
// Contexts (Checkpoint 3):
//
//	baseCtx (created by the pool, canceled only by a forced Shutdown)
//	   └── per-task ctx = context.WithTimeout(baseCtx, TaskTimeout)
//
// The base context belongs to the pool, NOT to any HTTP request, so a client
// that disconnects after its task was accepted does not cancel the task.
type Pool struct {
	m           *Manager
	queue       chan ID // bounded queue: buffered channel with a fixed capacity
	workers     int
	taskTimeout time.Duration
	wg          sync.WaitGroup // counts running workers, Shutdown waits for zero

	baseCtx context.Context    // parent of every task's context
	cancel  context.CancelFunc // cancels baseCtx: aborts running and queued tasks

	// mu protects closed and makes "check closed + send" in Submit and
	// "set closed + close(queue)" in Shutdown atomic with respect to each
	// other. Without it Submit could send to a channel that Shutdown has
	// just closed, and that panics.
	mu     sync.Mutex
	closed bool
}

// Config configures a Pool.
type Config struct {
	Workers       int           // number of worker goroutines, >= 1
	QueueCapacity int           // tasks that can wait in the queue, >= 1
	TaskTimeout   time.Duration // max processing time per task; 0 = no limit
}

// DefaultTaskTimeout is the per-task limit used by NewPool.
const DefaultTaskTimeout = 5 * time.Second

// abortGrace is how long a forced Shutdown waits for workers after canceling
// the base context. Processors return quickly on cancel, so this is only a
// guard against a processor that ignores its context.
const abortGrace = time.Second

// NewPool starts `workers` worker goroutines and a queue that holds up to
// `capacity` waiting tasks, with DefaultTaskTimeout per task.
func NewPool(m *Manager, workers, capacity int) (*Pool, error) {
	return NewPoolConfig(m, Config{Workers: workers, QueueCapacity: capacity, TaskTimeout: DefaultTaskTimeout})
}

// NewPoolConfig starts a pool with the given configuration. Workers run
// until Shutdown.
func NewPoolConfig(m *Manager, cfg Config) (*Pool, error) {
	if cfg.Workers < 1 || cfg.QueueCapacity < 1 || cfg.TaskTimeout < 0 {
		return nil, fmt.Errorf("workers=%d capacity=%d timeout=%v: %w",
			cfg.Workers, cfg.QueueCapacity, cfg.TaskTimeout, ErrInvalidConfig)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		m:           m,
		queue:       make(chan ID, cfg.QueueCapacity),
		workers:     cfg.Workers,
		taskTimeout: cfg.TaskTimeout,
		baseCtx:     ctx,
		cancel:      cancel,
	}
	p.wg.Add(cfg.Workers) // before starting goroutines, so Wait cannot run too early
	for i := 1; i <= cfg.Workers; i++ {
		go p.worker(i)
	}
	return p, nil
}

// Workers returns the number of worker goroutines.
func (p *Pool) Workers() int { return p.workers }

// Capacity returns the maximum number of tasks waiting in the queue.
func (p *Pool) Capacity() int { return cap(p.queue) }

// TaskTimeout returns the processing limit per task (0 = none).
func (p *Pool) TaskTimeout() time.Duration { return p.taskTimeout }

// worker takes task IDs from the queue until the queue is closed AND empty.
// range over a channel ends only after close and after every buffered value
// was received, so tasks accepted before Shutdown are still processed.
func (p *Pool) worker(n int) {
	defer p.wg.Done()
	for id := range p.queue {
		// Forced shutdown: do not start new work, but do not leave the task
		// "queued" forever either. Keep draining so the loop can end.
		if err := p.baseCtx.Err(); err != nil {
			p.m.cancelQueued(id, fmt.Errorf("pool stopped before processing: %w", err))
			continue
		}
		input, err := p.m.begin(id, n)
		if err != nil {
			// Should not happen: Submit enqueued the task and nobody else
			// can start a queued task. Skip it instead of crashing the worker.
			continue
		}
		p.process(id, input)
	}
}

// process runs one task with its own timeout derived from the pool's
// base context. cancel() is always called, so the timer is released.
func (p *Pool) process(id ID, input string) {
	ctx, cancel := p.baseCtx, context.CancelFunc(func() {})
	if p.taskTimeout > 0 {
		ctx, cancel = context.WithTimeout(p.baseCtx, p.taskTimeout)
	}
	defer cancel()
	// Processor errors, timeouts and cancellations are stored in the task
	// (Failed / Canceled), so the worker just moves on to the next task.
	_, _ = p.m.finish(ctx, id, input)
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

// Add validates input, creates a task and submits it in one step. This is
// what the HTTP API uses. If the pool does not accept the task (queue full,
// pool closed) the task is removed again, so a rejected request leaves
// nothing behind. It returns a snapshot of the accepted task.
//
// ctx is the caller's context (for HTTP: the request context). It is only
// checked BEFORE the task is accepted: a canceled request creates nothing.
// After acceptance the task runs under the pool's context, so canceling the
// request later does not affect it.
func (p *Pool) Add(ctx context.Context, input string) (Task, error) {
	if err := ctx.Err(); err != nil {
		return Task{}, fmt.Errorf("add task: %w", err)
	}
	t, err := p.m.Create(input)
	if err != nil {
		return Task{}, err
	}
	if err := p.Submit(t.ID); err != nil {
		p.m.remove(t.ID)
		return Task{}, err
	}
	return p.m.Get(t.ID)
}

// Shutdown stops accepting new tasks, lets the workers finish every task
// already in the queue, and waits until all workers have exited, but not
// longer than ctx allows.
//
//   - Normal case: every accepted task finishes, returns nil.
//   - ctx expires first: the base context is canceled, running tasks are
//     interrupted (-> Canceled), tasks still in the queue are marked Canceled
//     without being processed, workers exit, and the error wrapping
//     ctx.Err() (context.DeadlineExceeded) is returned.
//
// Calling it again is safe.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue) // workers drain what is left, then their range loop ends
	}
	p.mu.Unlock() // unlock before waiting: holding it would block Submit callers for the whole drain

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.cancel() // release the base context's resources
		return nil
	case <-ctx.Done():
		p.cancel() // interrupt running tasks, make workers skip the rest of the queue
		select {
		case <-done:
		case <-time.After(abortGrace):
			return fmt.Errorf("shutdown: workers still running after cancel: %w", ctx.Err())
		}
		return fmt.Errorf("shutdown: %w", ctx.Err())
	}
}
