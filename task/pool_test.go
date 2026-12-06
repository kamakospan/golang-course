package task

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// gateProcessor is a fake Processor for concurrency tests. Every call to
// Process reports itself on `started` and then waits until `release` is
// closed. This lets a test hold several tasks "in the middle of processing"
// at the same time and look at them, without guessing with time.Sleep.
type gateProcessor struct {
	started chan string   // receives the input of every task that began processing
	release chan struct{} // closed by the test to let all tasks finish
	running atomic.Int32  // tasks inside Process right now
	maxSeen atomic.Int32  // highest value of running ever observed
}

func newGate() *gateProcessor {
	return &gateProcessor{started: make(chan string, 100), release: make(chan struct{})}
}

func (g *gateProcessor) Validate(input string) error { return TextAnalyzer{}.Validate(input) }

func (g *gateProcessor) Process(ctx context.Context, input string) (TextStats, error) {
	n := g.running.Add(1)
	for { // remember the maximum without a lock: retry if another goroutine changed it
		old := g.maxSeen.Load()
		if n <= old || g.maxSeen.CompareAndSwap(old, n) {
			break
		}
	}
	g.started <- input
	defer g.running.Add(-1)
	select {
	case <-g.release:
	case <-ctx.Done(): // timeout or forced shutdown: give up like a real processor
		return TextStats{}, ctx.Err()
	}
	return TextAnalyzer{}.Process(ctx, input)
}

// waitStarted waits until n tasks have entered Process. The timeout is only
// a safety net so a broken pool fails the test instead of hanging forever.
func waitStarted(t *testing.T, g *gateProcessor, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-g.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d tasks started processing", i, n)
		}
	}
}

// shutdownWithin fails the test if Shutdown does not return (deadlock or leaked worker).
func shutdownWithin(t *testing.T, p *Pool) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		_ = p.Shutdown(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return: workers did not terminate")
	}
}

func mustCreate(t *testing.T, m *Manager, input string) ID {
	t.Helper()
	tk, err := m.Create(input)
	if err != nil {
		t.Fatalf("Create(%q): %v", input, err)
	}
	return tk.ID
}

func statusOf(t *testing.T, m *Manager, id ID) Status {
	t.Helper()
	tk, err := m.Get(id)
	if err != nil {
		t.Fatalf("Get(%d): %v", id, err)
	}
	return tk.Status
}

// 1. Successful worker pool startup (and rejected bad config).
func TestNewPool(t *testing.T) {
	p, err := NewPool(newTestManager(), 3, 5)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if p.Workers() != 3 || p.Capacity() != 5 {
		t.Errorf("Workers=%d Capacity=%d, want 3 and 5", p.Workers(), p.Capacity())
	}
	shutdownWithin(t, p)

	bad := []struct{ workers, capacity int }{{0, 5}, {-1, 5}, {2, 0}}
	for _, tc := range bad {
		t.Run(fmt.Sprintf("workers=%d,cap=%d", tc.workers, tc.capacity), func(t *testing.T) {
			if _, err := NewPool(newTestManager(), tc.workers, tc.capacity); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

// 2. Submit is asynchronous: it returns while the task is still unfinished.
func TestSubmit_ReturnsWithoutWaiting(t *testing.T) {
	g := newGate()
	m := NewManager(g)
	p, _ := NewPool(m, 2, 5)

	id := mustCreate(t, m, "async task")
	if err := p.Submit(id); err != nil { // would hang here if Submit waited for processing
		t.Fatalf("Submit: %v", err)
	}
	if s := statusOf(t, m, id); s != StatusQueued && s != StatusProcessing {
		t.Errorf("status right after Submit = %s, want queued or processing", s)
	}

	waitStarted(t, g, 1)
	if s := statusOf(t, m, id); s != StatusProcessing {
		t.Errorf("status while worker holds it = %s, want processing", s)
	}
	close(g.release)
	shutdownWithin(t, p)
	if s := statusOf(t, m, id); s != StatusCompleted {
		t.Errorf("final status = %s, want completed", s)
	}
}

// 3, 5, 6. Many tasks: all processed, each with its own correct result and state.
func TestPool_ProcessesManyTasksCorrectly(t *testing.T) {
	m := newTestManager()
	p, _ := NewPool(m, 4, 50)

	// Task i has the word "w" repeated i times, so its expected result is
	// unique and a result written to the wrong task would be caught.
	want := make(map[ID]int)
	for i := 1; i <= 50; i++ {
		id := mustCreate(t, m, strings.Repeat("w ", i))
		want[id] = i
		if err := p.Submit(id); err != nil {
			t.Fatalf("Submit(%d): %v", id, err)
		}
	}
	shutdownWithin(t, p) // waits for every accepted task

	for id, n := range want {
		tk, _ := m.Get(id)
		if tk.Status != StatusCompleted {
			t.Errorf("task %d status = %s, want completed", id, tk.Status)
		}
		if tk.Result.Words != n || tk.Result.TopWord != "w" || tk.Result.TopWordCount != n {
			t.Errorf("task %d result = %+v, want %d words of \"w\"", id, tk.Result, n)
		}
		if tk.Worker < 1 || tk.Worker > 4 {
			t.Errorf("task %d processed by worker %d, want 1..4", id, tk.Worker)
		}
	}
}

// 4. Two tasks are really processed at the same time (overlap, not one after another).
func TestPool_TasksOverlap(t *testing.T) {
	g := newGate()
	m := NewManager(g)
	p, _ := NewPool(m, 2, 5)

	a := mustCreate(t, m, "task a")
	b := mustCreate(t, m, "task b")
	_ = p.Submit(a)
	_ = p.Submit(b)

	// Both tasks are inside Process and neither can leave until release
	// is closed. If the pool ran them one by one, the second would never
	// start and waitStarted would fail.
	waitStarted(t, g, 2)
	if sa, sb := statusOf(t, m, a), statusOf(t, m, b); sa != StatusProcessing || sb != StatusProcessing {
		t.Errorf("statuses = %s, %s, want both processing", sa, sb)
	}
	ta, _ := m.Get(a)
	tb, _ := m.Get(b)
	if ta.Worker == tb.Worker {
		t.Errorf("both tasks on worker %d, want different workers", ta.Worker)
	}

	close(g.release)
	shutdownWithin(t, p)
	if got := g.maxSeen.Load(); got != 2 {
		t.Errorf("max tasks in progress = %d, want 2", got)
	}
}

// Concurrency is limited by the number of workers: never more than 3 at once.
func TestPool_RespectsWorkerLimit(t *testing.T) {
	g := newGate()
	m := NewManager(g)
	p, _ := NewPool(m, 3, 10)

	ids := make([]ID, 10)
	for i := range ids {
		ids[i] = mustCreate(t, m, fmt.Sprintf("task %d", i))
		if err := p.Submit(ids[i]); err != nil {
			t.Fatalf("Submit: %v", err)
		}
	}
	waitStarted(t, g, 3) // all 3 workers are now busy and blocked

	counts := map[Status]int{}
	for _, id := range ids {
		counts[statusOf(t, m, id)]++
	}
	if counts[StatusProcessing] != 3 || counts[StatusQueued] != 7 {
		t.Errorf("statuses = %v, want 3 processing and 7 queued", counts)
	}

	close(g.release)
	shutdownWithin(t, p)
	if got := g.maxSeen.Load(); got > 3 {
		t.Errorf("max tasks in progress = %d, want at most 3", got)
	}
	for _, id := range ids {
		if s := statusOf(t, m, id); s != StatusCompleted {
			t.Errorf("task %d status = %s, want completed", id, s)
		}
	}
}

// 7. Invalid and duplicate submissions.
func TestSubmit_InvalidAndDuplicate(t *testing.T) {
	g := newGate()
	m := NewManager(g)
	p, _ := NewPool(m, 2, 5)

	id := mustCreate(t, m, "only once")
	if err := p.Submit(id); err != nil {
		t.Fatalf("first Submit: %v", err)
	}

	// Same task again while it is queued or processing.
	if err := p.Submit(id); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("duplicate Submit error = %v, want ErrInvalidTransition", err)
	}
	// The synchronous path must not steal a task that belongs to the pool.
	waitStarted(t, g, 1)
	if _, err := m.Process(id); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("Process of a pool task error = %v, want ErrInvalidTransition", err)
	}
	// Unknown ID.
	if err := p.Submit(999); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("Submit(999) error = %v, want ErrTaskNotFound", err)
	}

	close(g.release)
	shutdownWithin(t, p)

	// Completed task cannot be submitted again (new pool, old one is closed).
	p2, _ := NewPool(m, 2, 5)
	defer p2.Shutdown(context.Background())
	if err := p2.Submit(id); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("Submit of completed task error = %v, want ErrInvalidTransition", err)
	}
	if s := statusOf(t, m, id); s != StatusCompleted {
		t.Errorf("status = %s, want completed (unchanged)", s)
	}
	if g.maxSeen.Load() != 1 {
		t.Errorf("task was processed more than once at the same time")
	}
}

// 8. Full queue: submission is rejected and the task stays pending.
func TestSubmit_QueueFull(t *testing.T) {
	g := newGate()
	m := NewManager(g)
	p, _ := NewPool(m, 2, 1) // 2 workers, room for 1 waiting task

	busy1 := mustCreate(t, m, "busy one")
	busy2 := mustCreate(t, m, "busy two")
	waiting := mustCreate(t, m, "waiting")
	rejected := mustCreate(t, m, "rejected")

	// Capacity is 1, so submit one at a time and wait until a worker takes it.
	for _, id := range []ID{busy1, busy2} {
		if err := p.Submit(id); err != nil {
			t.Fatalf("Submit(%d): %v", id, err)
		}
		waitStarted(t, g, 1)
	}
	// Now both workers hold a task and the queue is empty again.

	if err := p.Submit(waiting); err != nil {
		t.Fatalf("Submit into the free slot: %v", err)
	}
	err := p.Submit(rejected)
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Submit into a full queue error = %v, want ErrQueueFull", err)
	}
	if s := statusOf(t, m, rejected); s != StatusPending {
		t.Errorf("rejected task status = %s, want pending (not queued, not processing)", s)
	}

	close(g.release)
	shutdownWithin(t, p)
	for _, id := range []ID{busy1, busy2, waiting} {
		if s := statusOf(t, m, id); s != StatusCompleted {
			t.Errorf("accepted task %d status = %s, want completed", id, s)
		}
	}
	if s := statusOf(t, m, rejected); s != StatusPending {
		t.Errorf("rejected task status after shutdown = %s, want pending", s)
	}
}

// 9. Concurrent Create / Get / List while workers are writing results.
// Run with -race: the race detector checks the synchronization.
func TestManager_ConcurrentAccess(t *testing.T) {
	m := newTestManager()
	p, _ := NewPool(m, 4, 200)

	const writers, perWriter = 8, 20
	var wg sync.WaitGroup
	ids := make(chan ID, writers*perWriter)

	// Writers: create and submit tasks from many goroutines.
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				tk, err := m.Create("concurrent words here")
				if err != nil {
					t.Errorf("Create: %v", err)
					return
				}
				if err := p.Submit(tk.ID); err != nil {
					t.Errorf("Submit: %v", err)
					return
				}
				ids <- tk.ID
			}
		}()
	}
	// Readers: Get and List at the same time.
	stopReaders := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					for _, tk := range m.List() {
						got, err := m.Get(tk.ID)
						if err != nil || got.ID != tk.ID {
							t.Errorf("Get(%d) = %+v, %v", tk.ID, got, err)
						}
					}
				}
			}
		}()
	}

	wg.Wait()
	close(ids)
	shutdownWithin(t, p)
	close(stopReaders)
	readers.Wait()

	seen := make(map[ID]bool)
	for id := range ids {
		if seen[id] {
			t.Errorf("ID %d given to two tasks", id)
		}
		seen[id] = true
		tk, _ := m.Get(id)
		if tk.Status != StatusCompleted || tk.Result.Words != 3 {
			t.Errorf("task %d = %s with %d words, want completed with 3", id, tk.Status, tk.Result.Words)
		}
	}
	if len(seen) != writers*perWriter {
		t.Errorf("got %d tasks, want %d", len(seen), writers*perWriter)
	}
}

// 10, 11. Shutdown finishes accepted tasks, stops workers, rejects new submissions.
func TestShutdown_DrainsQueueAndRejectsNew(t *testing.T) {
	g := newGate()
	m := NewManager(g)
	p, _ := NewPool(m, 2, 10)

	var accepted []ID
	for i := 0; i < 8; i++ {
		id := mustCreate(t, m, fmt.Sprintf("accepted %d", i))
		if err := p.Submit(id); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		accepted = append(accepted, id)
	}
	waitStarted(t, g, 2) // 2 processing, 6 still waiting in the queue

	shutdownDone := make(chan struct{})
	go func() {
		_ = p.Shutdown(context.Background())
		close(shutdownDone)
	}()

	// Shutdown must not return while tasks are still being processed.
	select {
	case <-shutdownDone:
		t.Fatal("Shutdown returned before accepted tasks were processed")
	default:
	}

	// After Shutdown started (or finished), new tasks are rejected.
	// Wait until the pool is marked closed so the check is not racy.
	for {
		late := mustCreate(t, m, "too late")
		err := p.Submit(late)
		if errors.Is(err, ErrPoolClosed) {
			if s := statusOf(t, m, late); s != StatusPending {
				t.Errorf("rejected task status = %s, want pending", s)
			}
			break
		}
		if errors.Is(err, ErrQueueFull) {
			continue // pool not closed yet but queue is full: the task stays pending, try again
		}
		if err != nil {
			t.Fatalf("Submit during shutdown: unexpected error %v", err)
		}
		accepted = append(accepted, late) // got in before Shutdown closed the pool
	}

	close(g.release)
	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return: workers did not terminate")
	}

	for _, id := range accepted {
		if s := statusOf(t, m, id); s != StatusCompleted {
			t.Errorf("accepted task %d status = %s, want completed (lost on shutdown)", id, s)
		}
	}

	// Second Shutdown is a safe no-op.
	shutdownWithin(t, p)
}

// Submit and Shutdown at the same time: no panic on a closed channel,
// and every task ends either completed (accepted) or pending (rejected).
func TestSubmitAndShutdown_Concurrently(t *testing.T) {
	m := newTestManager()
	p, _ := NewPool(m, 3, 5)

	var wg sync.WaitGroup
	var accepted atomic.Int32
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				id := mustCreate(t, m, "race me")
				err := p.Submit(id)
				switch {
				case err == nil:
					accepted.Add(1)
				case errors.Is(err, ErrPoolClosed), errors.Is(err, ErrQueueFull):
				default:
					t.Errorf("Submit: unexpected error %v", err)
				}
			}
		}()
	}
	_ = p.Shutdown(context.Background())
	wg.Wait()

	var completed, pending int32
	for _, tk := range m.List() {
		switch tk.Status {
		case StatusCompleted:
			completed++
		case StatusPending:
			pending++
		default:
			t.Errorf("task %d stuck in %s", tk.ID, tk.Status)
		}
	}
	if completed != accepted.Load() {
		t.Errorf("completed = %d, accepted = %d: accepted tasks were lost", completed, accepted.Load())
	}
	if completed+pending != 200 {
		t.Errorf("completed+pending = %d, want 200", completed+pending)
	}
}

// Processor errors in a worker mark the task Failed, and the worker keeps going.
func TestPool_ProcessorErrorMarksFailed(t *testing.T) {
	m := NewManager(failingProcessor{})
	p, _ := NewPool(m, 2, 5)

	a := mustCreate(t, m, "first")
	b := mustCreate(t, m, "second")
	_ = p.Submit(a)
	_ = p.Submit(b)
	shutdownWithin(t, p)

	for _, id := range []ID{a, b} {
		tk, _ := m.Get(id)
		if tk.Status != StatusFailed || tk.Err != "analyzer crashed" {
			t.Errorf("task %d = %s (%q), want failed with reason", id, tk.Status, tk.Err)
		}
	}
}
