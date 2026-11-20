package task

import "errors"

// Sentinel errors. Callers check them with errors.Is, so every layer
// can add context with fmt.Errorf("...: %w", err) without breaking the check.
var (
	// ErrInvalidInput is returned when task input fails validation.
	ErrInvalidInput = errors.New("invalid task input")

	// ErrTaskNotFound is returned when no task has the requested ID.
	ErrTaskNotFound = errors.New("task not found")

	// ErrInvalidTransition is returned when an operation is not allowed
	// in the task's current status (for example, processing a completed task).
	ErrInvalidTransition = errors.New("invalid status transition")

	// ErrQueueFull is returned when the worker pool queue has no free slot.
	// The task is not accepted and stays pending.
	ErrQueueFull = errors.New("task queue is full")

	// ErrPoolClosed is returned when a task is submitted after Shutdown.
	ErrPoolClosed = errors.New("worker pool is shut down")

	// ErrInvalidConfig is returned for a pool with no workers or no queue.
	ErrInvalidConfig = errors.New("invalid worker pool config")
)
