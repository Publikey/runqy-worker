package redis

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

type nopLogger struct{}

func (nopLogger) Info(string, ...any)  {}
func (nopLogger) Warn(string, ...any)  {}
func (nopLogger) Error(string, ...any) {}
func (nopLogger) Debug(string, ...any) {}

func newTestClient(t *testing.T) (*Client, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	return NewClient(rdb, nopLogger{}), mr
}

// The server's enqueue (asynq) stores pending_since in nanoseconds: Dequeue must report it in
// seconds, otherwise pending_timeout never fires on a first attempt.
func TestDequeuePendingSinceNanoseconds(t *testing.T) {
	c, mr := newTestClient(t)
	ctx := context.Background()
	enqueuedAt := time.Now().Add(-90 * time.Second)

	mr.HSet("asynq:{q.default}:t:t1",
		"type", "task", "payload", `{"a":1}`, "retry", "0", "max_retry", "2",
		"queue", "q.default", "state", "pending",
		"pending_since", strconv.FormatInt(enqueuedAt.UnixNano(), 10))
	mr.Lpush("asynq:{q.default}:pending", "t1")

	task, err := c.Dequeue(ctx, []string{"q.default"}, time.Minute)
	if err != nil || task == nil {
		t.Fatalf("Dequeue = %v, %v", task, err)
	}
	if task.PendingSince != enqueuedAt.Unix() {
		t.Fatalf("PendingSince = %d, want %d (unix seconds)", task.PendingSince, enqueuedAt.Unix())
	}
}

// Run durations are kept newest first, in milliseconds, capped and with an expiry.
func TestRecordDuration(t *testing.T) {
	c, mr := newTestClient(t)
	ctx := context.Background()
	for i := 1; i <= durationSamples+5; i++ {
		if err := c.RecordDuration(ctx, "q.default", time.Duration(i)*time.Second); err != nil {
			t.Fatalf("RecordDuration: %v", err)
		}
	}
	got, err := c.Rdb.LRange(ctx, "asynq:{q.default}:durations", 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != durationSamples {
		t.Fatalf("kept %d samples, want %d", len(got), durationSamples)
	}
	if want := strconv.Itoa((durationSamples + 5) * 1000); got[0] != want {
		t.Fatalf("newest sample = %s, want %s", got[0], want)
	}
	if ttl := mr.TTL("asynq:{q.default}:durations"); ttl != durationsTTL {
		t.Fatalf("ttl = %v, want %v", ttl, durationsTTL)
	}
}

// Timings stamped on the task hash: start of the attempt, worker and time waited at
// dequeue; run time, end and history entry when the attempt is over. Waits and run times
// add up over the attempts.
func TestTaskTimings(t *testing.T) {
	c, mr := newTestClient(t)
	c.WorkerID = "host-a:42"
	ctx := context.Background()
	key := "asynq:{q.default}:t:t1"
	enqueue := func(waited time.Duration) {
		mr.HSet(key, "type", "task", "payload", `{}`, "retry", "0", "max_retry", "2",
			"queue", "q.default", "state", "pending",
			"pending_since", strconv.FormatInt(time.Now().Add(-waited).UnixNano(), 10))
		mr.Lpush("asynq:{q.default}:pending", "t1")
	}
	field := func(name string) int64 {
		t.Helper()
		v, err := c.Rdb.HGet(ctx, key, name).Int64()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return v
	}
	near := func(name string, got, want int64) {
		t.Helper()
		if got < want-2000 || got > want+2000 {
			t.Fatalf("%s = %d, want about %d", name, got, want)
		}
	}

	// First attempt: waited 30s (the server had estimated 20s), ran 4s, will be retried.
	enqueue(30 * time.Second)
	mr.HSet(key, "estimated_wait_ms", "20000")
	task, err := c.Dequeue(ctx, []string{"q.default"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	first := field("first_started_at_ms")
	near("started_at_ms", field("started_at_ms"), time.Now().UnixMilli())
	near("pending_ms", field("pending_ms"), 30000)
	if got := mr.HGet(key, "worker"); got != "host-a:42" {
		t.Fatalf("worker = %q", got)
	}
	if task.StartedMs != first {
		t.Fatalf("TaskData.StartedMs = %d, want %d", task.StartedMs, first)
	}
	a1 := Attempt{StartedMs: task.StartedMs, Ran: 4 * time.Second, Outcome: OutcomeRetry, Error: `boom "quoted"`}
	if err := c.RecordRun(ctx, "t1", "q.default", a1, false); err != nil {
		t.Fatal(err)
	}
	if mr.HGet(key, "finished_at_ms") != "" {
		t.Fatal("a task that will be retried must not be marked finished")
	}

	// Second attempt: waited 10s more, ran 6s, finished.
	enqueue(10 * time.Second)
	task, err = c.Dequeue(ctx, []string{"q.default"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if got := field("first_started_at_ms"); got != first {
		t.Fatalf("first_started_at_ms changed: %d -> %d", first, got)
	}
	near("pending_ms", field("pending_ms"), 40000)
	a2 := Attempt{StartedMs: task.StartedMs, Ran: 6 * time.Second, Outcome: OutcomeCompleted}
	if err := c.RecordRun(ctx, "t1", "q.default", a2, true); err != nil {
		t.Fatal(err)
	}
	if got := field("run_ms"); got != 10000 {
		t.Fatalf("run_ms = %d, want 10000 (both attempts)", got)
	}
	if got := field("last_run_ms"); got != 6000 {
		t.Fatalf("last_run_ms = %d, want 6000", got)
	}
	// The end is the start (Redis clock) plus the run time: no host clock involved.
	if got := field("finished_at_ms"); got != task.StartedMs+6000 {
		t.Fatalf("finished_at_ms = %d, want %d", got, task.StartedMs+6000)
	}

	// History: both attempts, valid JSON whatever the error text.
	var attempts []attemptEntry
	if err := json.Unmarshal([]byte(mr.HGet(key, "attempts")), &attempts); err != nil {
		t.Fatalf("attempts %q: %v", mr.HGet(key, "attempts"), err)
	}
	if len(attempts) != 2 || attempts[0].Outcome != OutcomeRetry || attempts[0].Error != `boom "quoted"` ||
		attempts[0].RunMs != 4000 || attempts[0].Worker != "host-a:42" || attempts[0].StartedMs != first ||
		attempts[1].Outcome != OutcomeCompleted || attempts[1].RunMs != 6000 {
		t.Fatalf("attempts = %+v", attempts)
	}

	// Recent waits of the queue, newest first; only the first attempt carries the estimate.
	waits, _ := c.Rdb.LRange(ctx, "asynq:{q.default}:waits", 0, -1).Result()
	if len(waits) != 2 || strings.Contains(waits[0], ":") || !strings.HasSuffix(waits[1], ":20000") {
		t.Fatalf("waits = %v", waits)
	}

	// A task deleted while it ran is not recreated.
	if err := c.RecordRun(ctx, "gone", "q.default", Attempt{Ran: time.Second, Outcome: OutcomeCompleted}, true); err != nil {
		t.Fatal(err)
	}
	if mr.Exists("asynq:{q.default}:t:gone") {
		t.Fatal("RecordRun recreated a deleted task hash")
	}
}

// The history stops growing after 20 attempts; attempts_n keeps counting.
func TestAttemptsHistoryIsCapped(t *testing.T) {
	c, mr := newTestClient(t)
	ctx := context.Background()
	key := "asynq:{q.default}:t:t1"
	mr.HSet(key, "state", "active")
	for i := 0; i < 25; i++ {
		if err := c.RecordRun(ctx, "t1", "q.default", Attempt{StartedMs: 1, Ran: time.Second, Outcome: OutcomeRetry}, false); err != nil {
			t.Fatal(err)
		}
	}
	var attempts []attemptEntry
	if err := json.Unmarshal([]byte(mr.HGet(key, "attempts")), &attempts); err != nil || len(attempts) != 20 {
		t.Fatalf("%d attempts kept (%v), want 20", len(attempts), err)
	}
	if got := mr.HGet(key, "attempts_n"); got != "25" {
		t.Fatalf("attempts_n = %s, want 25", got)
	}
}

// A task back in pending (requeue on shutdown, immediate retry) waits again: its wait is
// measured from that moment.
func TestRequeueRestartsTheWait(t *testing.T) {
	c, task := dequeueRaceTask(t)
	ctx := context.Background()
	if n, err := c.RequeueActive(ctx, task.ID, raceQueue); err != nil || n != 1 {
		t.Fatalf("RequeueActive = %d, %v", n, err)
	}
	since, err := c.Rdb.HGet(ctx, "asynq:{q.default}:t:t1", "pending_since").Int64()
	if err != nil || time.Since(time.Unix(0, since)) > time.Minute {
		t.Fatalf("pending_since = %d (%v), want now in nanoseconds", since, err)
	}
}
