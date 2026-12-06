package task

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// Checkpoint 3 tests: context cancellation, timeouts, graceful shutdown.

// blockingProcessor never finishes on its own: it waits for its context.
// It also reports when it starts, so tests never guess with time.Sleep.
type blockingProcessor struct {
	started chan string
}

func (b blockingProcessor) Validate(input string) error { return TextAnalyzer{}.Validate(input) }

func (b blockingProcessor) Process(ctx context.Context, input string) (TextStats, error) {
	b.started <- input
	<-ctx.Done()
	return TextStats{}, ctx.Err()
}

// lateProcessor ignores its context and reports success after the deadline.
type lateProcessor struct{}

func (lateProcessor) Validate(input string) error { return nil }

func (lateProcessor) Process(ctx context.Context, input string) (TextStats, error) {
	<-ctx.Done() // wait until the deadline has passed, then "succeed" anyway
	return TextStats{Words: 1}, nil
}

// waitStatus waits until the task reaches want. Polling with a short tick is
// used only to observe the final state; the deadline is a safety net.
func waitStatus(t *testing.T, m *Manager, id ID, want Status) Task {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		got, err := m.Get(id)
		if err != nil {
			t.Fatalf("Get(%d): %v", id, err)
		}
		if got.Status == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %d status = %s, want %s", id, got.Status, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestTextAnalyzer_RespectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (TextAnalyzer{}).Process(ctx, "hello world"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Process with canceled ctx: err = %v, want context.Canceled", err)
	}
	// A long text is also interrupted inside the loop, not only at the start.
	long := strings.Repeat("word ", 100000)
	ctx2, cancel2 := context.WithTimeout(context.Background(), -time.Second) // already expired
	defer cancel2()
	if _, err := (TextAnalyzer{}).Process(ctx2, long); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("long text with expired ctx: err = %v, want DeadlineExceeded", err)
	}
}

// A task that runs longer than TaskTimeout ends Failed with a timeout
// reason, never Completed, and the worker is free for the next task.
func TestPool_TaskTimeout(t *testing.T) {
	bp := blockingProcessor{started: make(chan string, 10)}
	m := NewManager(bp)
	p, err := NewPoolConfig(m, Config{Workers: 1, QueueCapacity: 5, TaskTimeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())

	id := mustCreate(t, m, "slow text")
	if err := p.Submit(id); err != nil {
		t.Fatal(err)
	}
	got := waitStatus(t, m, id, StatusFailed)
	if !strings.Contains(got.Err, "timed out") || !strings.Contains(got.Err, context.DeadlineExceeded.Error()) {
		t.Fatalf("Err = %q, want a timeout reason", got.Err)
	}
	if got.Result != (TextStats{}) {
		t.Fatalf("timed-out task has a result: %+v", got.Result)
	}

	// The single worker was not leaked: it processes the next task too.
	id2 := mustCreate(t, m, "second")
	if err := p.Submit(id2); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, m, id2, StatusFailed)
}

// A processor that ignores ctx and returns "success" after the deadline
// must not produce a Completed task.
func TestFinish_LateSuccessIsNotCompleted(t *testing.T) {
	m := NewManager(lateProcessor{})
	id := mustCreate(t, m, "x")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	got, err := m.ProcessContext(ctx, id)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if got.Status != StatusFailed {
		t.Fatalf("status = %s, want failed", got.Status)
	}
}

// Canceling the context of the synchronous path ends the task Canceled.
func TestProcessContext_Cancel(t *testing.T) {
	bp := blockingProcessor{started: make(chan string, 1)}
	m := NewManager(bp)
	id := mustCreate(t, m, "cancel me")
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan Task)
	go func() {
		got, _ := m.ProcessContext(ctx, id)
		done <- got
	}()
	<-bp.started // processing really began
	cancel()
	select {
	case got := <-done:
		if got.Status != StatusCanceled {
			t.Fatalf("status = %s, want canceled", got.Status)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ProcessContext did not return after cancel")
	}
}

// Normal shutdown: accepted tasks finish, workers exit, nil error.
func TestShutdown_GracefulFinishesAcceptedTasks(t *testing.T) {
	g := newGate()
	m := NewManager(g)
	p, _ := NewPool(m, 2, 2) // queue exactly full: a late Submit can only be QueueFull or PoolClosed
	ids := []ID{mustCreate(t, m, "a b"), mustCreate(t, m, "c d"), mustCreate(t, m, "e f"), mustCreate(t, m, "g h")}
	for i, id := range ids {
		if err := p.Submit(id); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			waitStarted(t, g, 2) // both workers busy, so the next 2 stay in the queue
		}
	}

	result := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		result <- p.Shutdown(ctx)
	}()

	// New submissions are rejected as soon as shutdown has begun.
	late := mustCreate(t, m, "late")
	waitClosed(t, p, m, late)

	close(g.release) // let the tasks finish
	if err := <-result; err != nil {
		t.Fatalf("Shutdown = %v, want nil", err)
	}
	for _, id := range ids {
		if got, _ := m.Get(id); got.Status != StatusCompleted {
			t.Fatalf("task %d = %s, want completed", id, got.Status)
		}
	}
	if got, _ := m.Get(late); got.Status != StatusPending {
		t.Fatalf("rejected task = %s, want pending", got.Status)
	}
}

// waitClosed waits until Submit reports ErrPoolClosed (Shutdown runs in
// another goroutine, so it may not have closed the pool yet).
func waitClosed(t *testing.T, p *Pool, m *Manager, id ID) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := p.Submit(id)
		if errors.Is(err, ErrPoolClosed) {
			return
		}
		if err == nil {
			t.Fatal("Submit accepted a task during shutdown")
		}
		if !errors.Is(err, ErrQueueFull) { // QueueFull = Shutdown has not closed the pool yet
			t.Fatalf("Submit error = %v, want ErrQueueFull or ErrPoolClosed", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Submit error = %v, want ErrPoolClosed", err)
		}
		time.Sleep(time.Millisecond)
	}
}

// Shutdown deadline expires: running tasks are canceled, queued tasks are
// canceled without running, workers still exit, the timeout is reported.
func TestShutdown_DeadlineCancelsWork(t *testing.T) {
	bp := blockingProcessor{started: make(chan string, 10)}
	m := NewManager(bp)
	p, _ := NewPoolConfig(m, Config{Workers: 1, QueueCapacity: 5}) // no per-task timeout
	running := mustCreate(t, m, "running")
	queued := mustCreate(t, m, "queued")
	_ = p.Submit(running)
	_ = p.Submit(queued)
	<-bp.started // the first task is inside the processor

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := p.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want DeadlineExceeded", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("Shutdown waited far longer than its deadline")
	}
	if got, _ := m.Get(running); got.Status != StatusCanceled {
		t.Fatalf("running task = %s, want canceled", got.Status)
	}
	if got, _ := m.Get(queued); got.Status != StatusCanceled {
		t.Fatalf("queued task = %s, want canceled (never processed)", got.Status)
	}
	if err := p.Submit(mustCreate(t, m, "after")); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Submit after shutdown = %v, want ErrPoolClosed", err)
	}
	// Second call: workers are gone, it returns at once.
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown = %v", err)
	}
}

// Add: a rejected task (queue full / pool closed) is removed, an accepted
// one runs under the pool's context, and a canceled caller context creates
// nothing.
func TestAdd(t *testing.T) {
	g := newGate()
	m := NewManager(g)
	p, _ := NewPool(m, 1, 1)

	reqCtx, cancelReq := context.WithCancel(context.Background())
	first, err := p.Add(reqCtx, "first task")
	if err != nil {
		t.Fatal(err)
	}
	cancelReq()          // the "HTTP request" ends right after acceptance
	waitStarted(t, g, 1) // the worker holds the first task
	if _, err := p.Add(context.Background(), "second task"); err != nil {
		t.Fatal(err) // fills the single queue slot
	}
	_, err = p.Add(context.Background(), "third task")
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Add on full queue = %v, want ErrQueueFull", err)
	}
	if n := len(m.List()); n != 2 {
		t.Fatalf("tasks stored = %d, want 2 (the rejected one is removed)", n)
	}
	if _, err := p.Add(reqCtx, "canceled request"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Add with canceled ctx = %v, want context.Canceled", err)
	}

	close(g.release)
	_ = p.Shutdown(context.Background())
	// Canceling the request context did not cancel the accepted task.
	if got, _ := m.Get(first.ID); got.Status != StatusCompleted {
		t.Fatalf("first task = %s, want completed", got.Status)
	}
	if _, err := p.Add(context.Background(), "after shutdown"); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("Add after shutdown = %v, want ErrPoolClosed", err)
	}
}

func TestCancel_Transitions(t *testing.T) {
	for _, s := range []Status{StatusPending, StatusCompleted, StatusFailed, StatusCanceled} {
		tk := Task{ID: 1, Status: s}
		if err := tk.Cancel(context.Canceled); !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("Cancel from %s: err = %v, want ErrInvalidTransition", s, err)
		}
	}
	for _, s := range []Status{StatusQueued, StatusProcessing} {
		tk := Task{ID: 1, Status: s}
		if err := tk.Cancel(context.Canceled); err != nil || tk.Status != StatusCanceled {
			t.Errorf("Cancel from %s: err = %v status = %s", s, err, tk.Status)
		}
	}
}
