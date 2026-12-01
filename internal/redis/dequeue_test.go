package redis

import (
	"context"
	"strconv"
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

// Timings stamped on the task hash: start of the attempt and time waited at dequeue, run
// time and end when the attempt is over. Waits and run times add up over the attempts.
func TestTaskTimings(t *testing.T) {
	c, mr := newTestClient(t)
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

	// First attempt: waited 30s, ran 4s, will be retried.
	enqueue(30 * time.Second)
	if _, err := c.Dequeue(ctx, []string{"q.default"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	first := field("first_started_at_ms")
	near("started_at_ms", field("started_at_ms"), time.Now().UnixMilli())
	near("pending_ms", field("pending_ms"), 30000)
	if err := c.RecordRun(ctx, "t1", "q.default", 4*time.Second, false); err != nil {
		t.Fatal(err)
	}
	if mr.HGet(key, "finished_at_ms") != "" {
		t.Fatal("a task that will be retried must not be marked finished")
	}

	// Second attempt: waited 10s more, ran 6s, finished.
	enqueue(10 * time.Second)
	if _, err := c.Dequeue(ctx, []string{"q.default"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if got := field("first_started_at_ms"); got != first {
		t.Fatalf("first_started_at_ms changed: %d -> %d", first, got)
	}
	near("pending_ms", field("pending_ms"), 40000)
	if err := c.RecordRun(ctx, "t1", "q.default", 6*time.Second, true); err != nil {
		t.Fatal(err)
	}
	if got := field("run_ms"); got != 10000 {
		t.Fatalf("run_ms = %d, want 10000 (both attempts)", got)
	}
	if got := field("last_run_ms"); got != 6000 {
		t.Fatalf("last_run_ms = %d, want 6000", got)
	}
	near("finished_at_ms", field("finished_at_ms"), time.Now().UnixMilli())

	// A task deleted while it ran is not recreated.
	if err := c.RecordRun(ctx, "gone", "q.default", time.Second, true); err != nil {
		t.Fatal(err)
	}
	if mr.Exists("asynq:{q.default}:t:gone") {
		t.Fatal("RecordRun recreated a deleted task hash")
	}
}
