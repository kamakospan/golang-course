package task

import "fmt"

// ID uniquely identifies a task inside a Manager.
type ID int

// Status is the current lifecycle stage of a task.
type Status int

// Task lifecycle:
//
//	Pending ──Enqueue()──> Queued ──Start()──> Processing ──Complete()──> Completed
//	   ▲                     │                     │
//	   └─────Unqueue()───────┘                     └────Fail()────────> Failed
//	                         │                     │
//	                         └──────Cancel()───────┴──────────────────> Canceled
//
// Pending ──Start()──> Processing is the synchronous path from Checkpoint 1
// (Manager.Process). Unqueue rolls a submission back when the queue is full.
// Completed, Failed and Canceled are final: no transition leaves them.
// Checkpoint 3: a task whose processing was canceled (forced shutdown) is
// Canceled; a task whose processing timed out is Failed. Neither is ever
// marked Completed.
//
// New statuses are added at the end so the old values keep their numbers.
const (
	StatusPending Status = iota
	StatusProcessing
	StatusCompleted
	StatusFailed
	StatusQueued
	StatusCanceled
)

// String implements fmt.Stringer, so statuses print as words, not numbers.
// Value receiver: Status is a small int and the method only reads it.
func (s Status) String() string {
	switch s {
	case StatusPending:
		return "pending"
	case StatusProcessing:
		return "processing"
	case StatusCompleted:
		return "completed"
	case StatusFailed:
		return "failed"
	case StatusQueued:
		return "queued"
	case StatusCanceled:
		return "canceled"
	default:
		return fmt.Sprintf("Status(%d)", int(s))
	}
}

// Task is one unit of work: the input text, its lifecycle status,
// and the statistics produced by processing it.
type Task struct {
	ID     ID
	Input  string
	Status Status
	Result TextStats // zero value until the task is completed
	Err    string    // reason, when Status is StatusFailed
	Worker int       // worker that processed the task; 0 = synchronous Process
}

// The methods below change the task, so they use pointer receivers:
// with a value receiver they would change a copy and the stored task
// would never move to the next status.

// Enqueue marks a pending task as accepted by the worker pool.
func (t *Task) Enqueue() error {
	if t.Status != StatusPending {
		return fmt.Errorf("task %d: enqueue from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Status = StatusQueued
	return nil
}

// Unqueue returns a queued task to pending. It is used when the submission
// is rolled back (queue full, pool stopped), so the task stays valid.
func (t *Task) Unqueue() error {
	if t.Status != StatusQueued {
		return fmt.Errorf("task %d: unqueue from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Status = StatusPending
	return nil
}

// Start moves a pending (synchronous path) or queued (worker pool) task
// to processing.
func (t *Task) Start() error {
	if t.Status != StatusPending && t.Status != StatusQueued {
		return fmt.Errorf("task %d: start from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Status = StatusProcessing
	return nil
}

// Complete stores the result and moves a processing task to completed.
func (t *Task) Complete(r TextStats) error {
	if t.Status != StatusProcessing {
		return fmt.Errorf("task %d: complete from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Result = r
	t.Status = StatusCompleted
	return nil
}

// Fail records why processing failed and moves a processing task to failed.
func (t *Task) Fail(reason error) error {
	if t.Status != StatusProcessing {
		return fmt.Errorf("task %d: fail from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Err = reason.Error()
	t.Status = StatusFailed
	return nil
}

// Cancel records why the task was canceled and moves a queued or processing
// task to canceled. It is used when the pool is forced to stop (shutdown
// deadline expired): the task did not finish, so it must not look completed
// and must not stay stuck in queued/processing either.
func (t *Task) Cancel(reason error) error {
	if t.Status != StatusQueued && t.Status != StatusProcessing {
		return fmt.Errorf("task %d: cancel from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Err = reason.Error()
	t.Status = StatusCanceled
	return nil
}
