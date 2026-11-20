// Command golang-sis is a small in-memory text-analysis task processor
// (SIS project, Checkpoint 2: concurrent processing with a worker pool).
package main

import (
	"errors"
	"fmt"

	"golang-sis/task"
)

const (
	numWorkers    = 3 // worker goroutines
	queueCapacity = 5 // tasks that can wait in the queue
)

func main() {
	m := task.NewManager(task.TextAnalyzer{})

	pool, err := task.NewPool(m, numWorkers, queueCapacity)
	if err != nil {
		fmt.Println("start pool:", err)
		return
	}
	fmt.Printf("worker pool started: %d workers, queue capacity %d\n", pool.Workers(), pool.Capacity())

	inputs := []string{
		"Hello Go world",
		"Go is fast. Go is simple! Is Go fun?",
		"Привет, мир! Қазақстан — Go.",
		"Channels connect goroutines. Mutexes protect memory.",
		"Don't communicate by sharing memory; share memory by communicating.",
		"   ", // invalid: whitespace only
		"!!!", // invalid: no letters or digits
	}

	fmt.Println("\n== Create and submit tasks ==")
	for _, in := range inputs {
		t, err := m.Create(in)
		if err != nil {
			fmt.Printf("rejected %q: %v\n", in, err)
			continue
		}
		// Submit returns right away; a worker processes the task later.
		switch err := pool.Submit(t.ID); {
		case err == nil:
			fmt.Printf("task %d submitted: %q\n", t.ID, t.Input)
		case errors.Is(err, task.ErrQueueFull):
			fmt.Printf("task %d not submitted, queue is full (stays pending)\n", t.ID)
		default:
			fmt.Printf("task %d: %v\n", t.ID, err)
		}
	}

	// Tasks can be read while workers are still processing others.
	fmt.Println("\n== Status right after submitting (workers may still be busy) ==")
	for _, t := range m.List() {
		fmt.Printf("task %d: %s\n", t.ID, t.Status)
	}

	if err := pool.Submit(1); errors.Is(err, task.ErrInvalidTransition) {
		fmt.Println("\nsubmit again ->", err)
	}

	// Stop accepting new tasks, finish the queued ones, wait for the workers.
	pool.Shutdown()

	fmt.Println("\n== Results after shutdown ==")
	for _, t := range m.List() {
		if t.Status != task.StatusCompleted {
			fmt.Printf("task %d (%s)\n", t.ID, t.Status)
			continue
		}
		r := t.Result
		fmt.Printf("task %d (%s by worker %d): words=%d runes=%d bytes=%d letters=%d sentences=%d top=%q x%d\n",
			t.ID, t.Status, t.Worker, r.Words, r.Runes, r.Bytes, r.Letters, r.Sentences, r.TopWord, r.TopWordCount)
	}

	fmt.Println("\n== After shutdown ==")
	late, _ := m.Create("submitted too late")
	if err := pool.Submit(late.ID); errors.Is(err, task.ErrPoolClosed) {
		fmt.Println(err)
	}
	if _, err := m.Get(42); errors.Is(err, task.ErrTaskNotFound) {
		fmt.Println(err)
	}
}
