package task

import "errors"

// sentinel errors, check with errors.Is (they get wrapped with %w)
var (
	ErrInvalidInput      = errors.New("invalid task input")
	ErrTaskNotFound      = errors.New("task not found")
	ErrInvalidTransition = errors.New("invalid status transition")
	ErrQueueFull         = errors.New("task queue is full")
	ErrPoolClosed        = errors.New("worker pool is shut down")
	ErrInvalidConfig     = errors.New("invalid worker pool config")
)
