package worker

import (
	"errors"

	"github.com/publikey/runqy-worker/internal/handler"
)

// SkipRetryError signals that the task should fail permanently without retry.
// Use this for errors where retrying would not help (e.g., invalid input, 4xx HTTP responses).
//
// It is the type the built-in handlers return for a task that answered an error with
// "retry": false. The two used to be distinct types, so IsSkipRetry never recognised
// those errors and every failure was retried.
type SkipRetryError = handler.SkipRetryError

// NewSkipRetryError creates a new SkipRetryError.
func NewSkipRetryError(reason string) *SkipRetryError {
	return handler.NewSkipRetryError(reason)
}

// IsSkipRetry checks if an error is, or wraps, a SkipRetryError.
func IsSkipRetry(err error) bool {
	var skip *SkipRetryError
	return errors.As(err, &skip)
}
