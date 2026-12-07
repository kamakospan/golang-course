package task

import "fmt"

type ID int

type Status int

// pending -> queued -> processing -> completed / failed / canceled
// completed, failed, canceled = final
// new statuses go at the end so old numbers don't change
const (
	StatusPending Status = iota
	StatusProcessing
	StatusCompleted
	StatusFailed
	StatusQueued
	StatusCanceled
)

// so statuses print as words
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

type Task struct {
	ID     ID
	Input  string
	Status Status
	Result TextStats
	Err    string // why failed / canceled
	Worker int    // 0 = sync
}

// pointer receivers below, otherwise we'd change a copy

func (t *Task) Enqueue() error {
	if t.Status != StatusPending {
		return fmt.Errorf("task %d: enqueue from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Status = StatusQueued
	return nil
}

func (t *Task) Unqueue() error {
	if t.Status != StatusQueued {
		return fmt.Errorf("task %d: unqueue from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Status = StatusPending
	return nil
}

func (t *Task) Start() error {
	if t.Status != StatusPending && t.Status != StatusQueued {
		return fmt.Errorf("task %d: start from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Status = StatusProcessing
	return nil
}

func (t *Task) Complete(r TextStats) error {
	if t.Status != StatusProcessing {
		return fmt.Errorf("task %d: complete from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Result = r
	t.Status = StatusCompleted
	return nil
}

func (t *Task) Fail(reason error) error {
	if t.Status != StatusProcessing {
		return fmt.Errorf("task %d: fail from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Err = reason.Error()
	t.Status = StatusFailed
	return nil
}

// only from queued or processing
func (t *Task) Cancel(reason error) error {
	if t.Status != StatusQueued && t.Status != StatusProcessing {
		return fmt.Errorf("task %d: cancel from %s: %w", t.ID, t.Status, ErrInvalidTransition)
	}
	t.Err = reason.Error()
	t.Status = StatusCanceled
	return nil
}
