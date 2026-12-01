package worker

import (
	"context"
	"io"
	"time"

	"github.com/redis/go-redis/v9"
)

// Task represents a unit of work to be processed.
type Task struct {
	id       string
	typename string
	payload  []byte
	retry    int
	maxRetry int
	queue    string // The queue this task was dequeued from

	// Per-task lifecycle values stamped by the server (negative Duration = absent, the
	// processor falls back to its config default; 0 = explicitly disabled / no expiry).
	pendingSince   int64         // unix seconds when the task entered pending (0 = unknown)
	ttlCompleted   time.Duration // -1 = absent
	ttlArchived    time.Duration // -1 = absent
	pendingTimeout time.Duration // -1 = absent
	activeTimeout  time.Duration // -1 = absent

	startedAt time.Time // when the handler was called for this attempt (zero: never run)
	startedMs int64     // when the attempt was dequeued, on the Redis clock (unix ms)

	// For result writing
	rdb     *redis.Client
	taskKey string // The task hash key: asynq:{queue}:t:{taskID}
}

// ID returns the task ID.
func (t *Task) ID() string {
	return t.id
}

// Type returns the task type name.
func (t *Task) Type() string {
	return t.typename
}

// Payload returns the task payload data.
func (t *Task) Payload() []byte {
	return t.payload
}

// RetryCount returns the current retry count.
func (t *Task) RetryCount() int {
	return t.retry
}

// MaxRetry returns the maximum retry attempts.
func (t *Task) MaxRetry() int {
	return t.maxRetry
}

// Queue returns the queue name this task was dequeued from.
func (t *Task) Queue() string {
	return t.queue
}

// ResultWriter returns a writer that stores the result in Redis.
func (t *Task) ResultWriter() io.Writer {
	return &TaskResultWriter{
		task: t,
	}
}

// TaskResultWriter writes task results to Redis.
type TaskResultWriter struct {
	task   *Task
	ctx    context.Context
}

// TaskID returns the task ID.
func (w *TaskResultWriter) TaskID() string {
	return w.task.id
}

// Write writes data to the task result in Redis.
// Results are stored in the task hash under the "result" field.
func (w *TaskResultWriter) Write(data []byte) (int, error) {
	if w.task.rdb == nil {
		return len(data), nil // No-op if no Redis client
	}
	ctx := w.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	// Write result to task hash field "result"
	err := w.task.rdb.HSet(ctx, w.task.taskKey, "result", data).Err()
	if err != nil {
		return 0, err
	}
	return len(data), nil
}

// SetContext sets the context for Redis operations.
func (w *TaskResultWriter) SetContext(ctx context.Context) {
	w.ctx = ctx
}
