package worker

import (
	"errors"
	"fmt"
	"testing"

	"github.com/publikey/runqy-worker/internal/handler"
)

// The stdio and one-shot handlers report a task that failed with "retry": false as a
// handler.SkipRetryError: the processor must see it as permanent.
func TestIsSkipRetry(t *testing.T) {
	fromHandler := error(handler.NewSkipRetryError("bad payload"))
	if !IsSkipRetry(fromHandler) {
		t.Fatal("an error built by the handlers is not seen as permanent")
	}
	if !IsSkipRetry(NewSkipRetryError("bad payload")) {
		t.Fatal("NewSkipRetryError is not seen as permanent")
	}
	if !IsSkipRetry(fmt.Errorf("active timeout exceeded (30s): %w", fromHandler)) {
		t.Fatal("a wrapped permanent error is not seen as permanent")
	}
	for _, err := range []error{nil, errors.New("boom (will retry)"), fmt.Errorf("queue x supervisor crashed")} {
		if IsSkipRetry(err) {
			t.Fatalf("%v is seen as permanent", err)
		}
	}
}
