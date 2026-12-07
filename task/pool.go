package task

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Pool = queue (buffered chan) + N workers reading from it.
// only the pool sends to / closes the queue, workers only read.
// baseCtx is the pool's own ctx (not the request's), each task gets a timeout child of it.
type Pool struct {
	m           *Manager
	queue       chan ID
	workers     int
	taskTimeout time.Duration
	wg          sync.WaitGroup // running workers

	baseCtx context.Context
	cancel  context.CancelFunc // stops all tasks at once

	// mu: so Submit can't send into a queue Shutdown just closed (panic)
	mu     sync.Mutex
	closed bool
}

type Config struct {
	Workers       int
	QueueCapacity int
	TaskTimeout   time.Duration // 0 = no limit
}

const DefaultTaskTimeout = 5 * time.Second

// after cancel, wait max 1s for workers (in case a processor ignores ctx)
const abortGrace = time.Second

func NewPool(m *Manager, workers, capacity int) (*Pool, error) {
	return NewPoolConfig(m, Config{Workers: workers, QueueCapacity: capacity, TaskTimeout: DefaultTaskTimeout})
}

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
	p.wg.Add(cfg.Workers) // Add before go, not inside
	for i := 1; i <= cfg.Workers; i++ {
		go p.worker(i)
	}
	return p, nil
}

func (p *Pool) Workers() int { return p.workers }

func (p *Pool) Capacity() int { return cap(p.queue) }

func (p *Pool) TaskTimeout() time.Duration { return p.taskTimeout }

// range ends only when queue is closed AND empty -> accepted tasks still get done
func (p *Pool) worker(n int) {
	defer p.wg.Done()
	for id := range p.queue {
		// forced shutdown: don't process, just mark canceled
		if err := p.baseCtx.Err(); err != nil {
			p.m.cancelQueued(id, fmt.Errorf("pool stopped before processing: %w", err))
			continue
		}
		input, err := p.m.begin(id, n)
		if err != nil {
			continue // shouldn't happen, just skip
		}
		p.process(id, input)
	}
}

// each task gets its own timeout ctx (child of baseCtx)
func (p *Pool) process(id ID, input string) {
	ctx, cancel := p.baseCtx, context.CancelFunc(func() {})
	if p.taskTimeout > 0 {
		ctx, cancel = context.WithTimeout(p.baseCtx, p.taskTimeout)
	}
	defer cancel()
	_, _ = p.m.finish(ctx, id, input)
}

// doesn't block: queue full -> ErrQueueFull right away
func (p *Pool) Submit(id ID) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return fmt.Errorf("submit task %d: %w", id, ErrPoolClosed)
	}
	// mark Queued before sending, otherwise a worker could grab it first
	if err := p.m.enqueue(id); err != nil {
		return fmt.Errorf("submit: %w", err)
	}
	select {
	case p.queue <- id:
		return nil
	default: // full
		p.m.unqueue(id)
		return fmt.Errorf("submit task %d: %w", id, ErrQueueFull)
	}
}

// Create + Submit together. if Submit fails -> remove, so no ghost pending tasks.
// ctx (request) is only checked before accepting.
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

// stop accepting, let workers finish the queue, wait until ctx deadline.
// deadline hit -> cancel everything, return DeadlineExceeded
func (p *Pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.cancel()
		return nil
	case <-ctx.Done(): // out of time
		p.cancel()
		select {
		case <-done:
		case <-time.After(abortGrace):
			return fmt.Errorf("shutdown: workers still running after cancel: %w", ctx.Err())
		}
		return fmt.Errorf("shutdown: %w", ctx.Err())
	}
}
