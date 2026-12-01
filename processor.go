package worker

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	internalredis "github.com/publikey/runqy-worker/internal/redis"
)

// processor handles dequeuing and executing tasks.
type processor struct {
	redis           *redisClient
	redisMu         sync.RWMutex           // protects redis client during reconnection
	handler         Handler                // fallback handler (ServeMux for type-based routing)
	queueHandlers   map[string]HandlerFunc // queue name -> handler (for queue-based routing)
	config          Config
	queues          []string               // Unique queue names (maintenance loops)
	order           *queueOrder            // Per-dequeue polling order (weights / strict priority)
	queueStates     map[string]*QueueState // supervised processes per queue (may be nil)
	subQueueToState map[string]*QueueState // sub-queue name -> parent queue state
	reconnector     *redisReconnector      // for connection recovery

	done     chan struct{}
	stopping chan struct{} // closed to signal "stop dequeuing" (graceful drain)
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	logger   Logger

	// In-flight tasks owned by this processor (taskID -> sub-queue name).
	// Used to renew leases while processing and to requeue leftovers on shutdown.
	inflight   map[string]string
	inflightMu sync.Mutex
	lastTaskAt time.Time // last time a task started or finished (guarded by inflightMu)
	// Same clock per sub-queue (guarded by inflightMu): lets the autoscaler measure
	// idleness on the sub-queues it watches only.
	lastTaskByQueue map[string]time.Time

	// Lease extender lifecycle.
	leaseDone chan struct{}
	leaseWg   sync.WaitGroup

	// Parent queues held by a control command (drain, code update): no new task is
	// dequeued from their sub-queues while in-flight ones finish.
	held   map[string]bool
	heldMu sync.RWMutex

	// Parent queues skipped because their process is down (crashed, restarting or
	// degraded), so their state changes are logged once.
	unhealthy   map[string]bool
	unhealthyMu sync.Mutex
}

// newProcessor creates a new processor.
func newProcessor(rdb *redisClient, handler Handler, cfg Config) *processor {
	order := newQueueOrder(cfg.Queues, cfg.StrictPriority)

	return &processor{
		redis:           rdb,
		handler:         handler,
		queueHandlers:   make(map[string]HandlerFunc),
		config:          cfg,
		queues:          order.names,
		order:           order,
		done:            make(chan struct{}),
		stopping:        make(chan struct{}),
		logger:          cfg.Logger,
		inflight:        make(map[string]string),
		lastTaskByQueue: make(map[string]time.Time),
		leaseDone:       make(chan struct{}),
	}
}

// trackInflight records a task as in-flight (owned by this processor).
func (p *processor) trackInflight(taskID, queueName string) {
	p.inflightMu.Lock()
	p.inflight[taskID] = queueName
	p.lastTaskAt = time.Now()
	p.markQueueActivity(queueName)
	p.inflightMu.Unlock()
}

// untrackInflight removes a task from the in-flight set.
func (p *processor) untrackInflight(taskID string) {
	p.inflightMu.Lock()
	queueName, tracked := p.inflight[taskID]
	delete(p.inflight, taskID)
	p.lastTaskAt = time.Now()
	if tracked {
		p.markQueueActivity(queueName)
	}
	p.inflightMu.Unlock()
}

// markQueueActivity stamps the sub-queue's activity clock (inflightMu held).
func (p *processor) markQueueActivity(queueName string) {
	if p.lastTaskByQueue == nil {
		p.lastTaskByQueue = make(map[string]time.Time)
	}
	p.lastTaskByQueue[queueName] = p.lastTaskAt
}

// snapshotInflight returns a copy of the current in-flight tasks (taskID -> queue).
func (p *processor) snapshotInflight() map[string]string {
	p.inflightMu.Lock()
	defer p.inflightMu.Unlock()
	out := make(map[string]string, len(p.inflight))
	for k, v := range p.inflight {
		out[k] = v
	}
	return out
}

// activity reports the number of in-flight tasks and when a task last started or
// finished (zero if none yet). Published in the heartbeat for the autoscaler.
func (p *processor) activity() (active int, lastTaskAt time.Time) {
	p.inflightMu.Lock()
	defer p.inflightMu.Unlock()
	return len(p.inflight), p.lastTaskAt
}

// queueActivity is one sub-queue's share of the worker's activity.
type queueActivity struct {
	Active     int   `json:"active"`                 // in-flight tasks of this sub-queue
	LastTaskAt int64 `json:"last_task_at,omitempty"` // unix seconds of its last task start/finish
}

// activityByQueue reports the activity per sub-queue: only those that have run a task.
// Published in the heartbeat ("activity") for the autoscaler's idle trigger.
func (p *processor) activityByQueue() map[string]queueActivity {
	p.inflightMu.Lock()
	defer p.inflightMu.Unlock()
	out := make(map[string]queueActivity, len(p.lastTaskByQueue))
	for q, t := range p.lastTaskByQueue {
		out[q] = queueActivity{LastTaskAt: t.Unix()}
	}
	for _, q := range p.inflight {
		a := out[q]
		a.Active++
		out[q] = a
	}
	return out
}

// hold stops dequeuing from the sub-queues of the given parent queues.
func (p *processor) hold(parents ...string) {
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	if p.held == nil {
		p.held = make(map[string]bool)
	}
	for _, parent := range parents {
		p.held[parent] = true
	}
}

// release resumes dequeuing from the given parent queues.
func (p *processor) release(parents ...string) {
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	for _, parent := range parents {
		delete(p.held, parent)
	}
}

// heldParents lists the parent queues currently held.
func (p *processor) heldParents() []string {
	p.heldMu.RLock()
	defer p.heldMu.RUnlock()
	out := make([]string, 0, len(p.held))
	for parent := range p.held {
		out = append(out, parent)
	}
	sort.Strings(out)
	return out
}

// dequeueQueues is the polling order for the next dequeue (weights / strict priority, see
// queueOrder) without the sub-queues of held parents and of parents whose process is down.
// Taking a task the process cannot run would only fail it and burn its retries: left in
// the queue it waits for the restart, and its growing latency can trigger the autoscaler.
func (p *processor) dequeueQueues() []string {
	order := p.order.next()
	p.heldMu.RLock()
	defer p.heldMu.RUnlock()
	out := make([]string, 0, len(order))
	ready := make(map[string]bool, len(order))
	for _, q := range order {
		parent := parentQueueName(q)
		if p.held[parent] {
			continue
		}
		ok, seen := ready[parent]
		if !seen {
			ok = p.processReady(parent)
			ready[parent] = ok
		}
		if ok {
			out = append(out, q)
		}
	}
	return out
}

// processReady reports whether the parent queue's process can take tasks, logging when
// that changes.
func (p *processor) processReady(parent string) bool {
	state, ok := p.queueStates[parent]
	healthy := !ok || state.processHealthy()
	p.unhealthyMu.Lock()
	defer p.unhealthyMu.Unlock()
	if p.unhealthy[parent] == !healthy {
		return healthy
	}
	if p.unhealthy == nil {
		p.unhealthy = make(map[string]bool)
	}
	p.unhealthy[parent] = !healthy
	if healthy {
		p.logger.Info("[%s] Process healthy again — taking tasks", parent)
	} else {
		p.logger.Warn("[%s] Process is down — not taking tasks until it is healthy again (they stay pending)", parent)
	}
	return healthy
}

// activeFor counts in-flight tasks belonging to the given parent queues (all when none
// are given).
func (p *processor) activeFor(parents ...string) int {
	p.inflightMu.Lock()
	defer p.inflightMu.Unlock()
	if len(parents) == 0 {
		return len(p.inflight)
	}
	want := make(map[string]bool, len(parents))
	for _, parent := range parents {
		want[parent] = true
	}
	n := 0
	for _, q := range p.inflight {
		if want[parentQueueName(q)] {
			n++
		}
	}
	return n
}

// SetQueueHandler sets the handler for a specific queue.
func (p *processor) SetQueueHandler(queue string, handler HandlerFunc) {
	p.queueHandlers[queue] = handler
}

// SetQueueStates sets the queue states for per-queue health checks.
func (p *processor) SetQueueStates(queueStates map[string]*QueueState) {
	p.queueStates = queueStates
	// Build reverse lookup from sub-queue names to parent queue state
	p.subQueueToState = make(map[string]*QueueState)
	for _, state := range queueStates {
		for _, sq := range state.SubQueues {
			p.subQueueToState[sq.Name] = state
		}
	}
}

// SetReconnector sets the reconnection manager for the processor.
func (p *processor) SetReconnector(r *redisReconnector) {
	p.reconnector = r
}

// updateClient updates the Redis client after reconnection.
func (p *processor) updateClient(client *redis.Client, logger Logger) {
	p.redisMu.Lock()
	defer p.redisMu.Unlock()
	p.redis = newRedisClient(client, logger)
}

// Note: parentQueueName is defined in worker.go and shared by both files.

// start begins processing tasks with the configured concurrency.
func (p *processor) start() {
	p.ctx, p.cancel = context.WithCancel(context.Background())
	for i := 0; i < p.config.Concurrency; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
	// Renew leases of in-flight tasks so a live worker keeps ownership while a
	// dead worker's leases expire and become recoverable.
	p.leaseWg.Add(1)
	go p.leaseExtenderLoop()
}

// leaseExtenderLoop periodically renews the leases of all in-flight tasks.
func (p *processor) leaseExtenderLoop() {
	defer p.leaseWg.Done()

	interval := p.config.LeaseExtendInterval
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.leaseDone:
			return
		case <-ticker.C:
			p.extendInflightLeases()
		}
	}
}

// extendInflightLeases renews the lease for every currently in-flight task.
func (p *processor) extendInflightLeases() {
	snapshot := p.snapshotInflight()
	if len(snapshot) == 0 {
		return
	}

	p.redisMu.RLock()
	rdb := p.redis
	p.redisMu.RUnlock()

	leaseDuration := p.config.LeaseDuration
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for taskID, queueName := range snapshot {
		if err := rdb.extendLease(ctx, taskID, queueName, leaseDuration); err != nil {
			p.logger.Warn("Failed to extend lease for task %s (queue=%s): %v", taskID, queueName, err)
		}
	}
}

// stop gracefully stops all workers.
// First stops dequeuing, then waits for in-flight tasks up to shutdown_timeout,
// then cancels any remaining tasks.
func (p *processor) stop() {
	// Phase 1: Signal workers to stop dequeuing new tasks
	close(p.stopping)

	// Phase 2: Wait for in-flight tasks to finish (up to shutdown_timeout)
	timeout := p.config.ShutdownTimeout
	if timeout <= 0 {
		timeout = 8 * time.Second
	}

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// All workers finished gracefully
	case <-time.After(timeout):
		// Phase 3: Force cancel remaining tasks
		p.logger.Warn("Shutdown timeout reached, cancelling remaining tasks")
		p.cancel()
		p.wg.Wait()
	}

	// Phase 4: Stop the lease extender now that no task goroutines remain.
	// Any task left in-flight here was force-cancelled; the caller requeues it
	// via snapshotInflight(), and its lease will no longer be renewed.
	close(p.leaseDone)
	p.leaseWg.Wait()
}

// worker is a single worker goroutine.
func (p *processor) worker(id int) {
	defer p.wg.Done()

	p.logger.Info(fmt.Sprintf("Worker %d started", id))
	for {
		// Check if we should stop dequeuing (graceful drain)
		select {
		case <-p.stopping:
			p.logger.Info(fmt.Sprintf("Worker %d stopping (graceful drain)", id))
			return
		default:
		}

		p.processOne(p.ctx)
		if p.ctx.Err() != nil {
			p.logger.Info(fmt.Sprintf("Worker %d stopping", id))
			return
		}
	}
}

// processOne attempts to dequeue and process a single task.
func (p *processor) processOne(ctx context.Context) {
	// Get redis client with read lock
	p.redisMu.RLock()
	redisClient := p.redis
	p.redisMu.RUnlock()

	queues := p.dequeueQueues()
	if len(queues) == 0 {
		// Every queue is held (drained) or its process is down: wait instead of dequeuing.
		select {
		case <-ctx.Done():
		case <-p.stopping:
		case <-time.After(500 * time.Millisecond):
		}
		return
	}

	// Dequeue a task
	task, err := redisClient.dequeue(ctx, queues, p.config.LeaseDuration)
	if err != nil {
		p.logger.Error("Dequeue error: %v", err)

		// Check if this is a connection error and handle reconnection
		if p.reconnector != nil {
			if p.reconnector.handleError(err) {
				// Reconnection was attempted, back off longer
				time.Sleep(5 * time.Second)
			} else {
				time.Sleep(time.Second) // Back off on error
			}
		} else {
			p.logger.Debug("No reconnector configured, cannot auto-recover")
			time.Sleep(time.Second) // Back off on error
		}
		return
	}

	if task == nil {
		// No task available, will retry after BRPOP timeout
		// Note: Don't reset error count here - a successful BRPOP timeout
		// doesn't mean the connection is healthy for write operations
		return
	}

	// Reset consecutive errors only when we actually dequeue a task
	if p.reconnector != nil {
		p.reconnector.resetErrors()
	}

	queueName := task.queue

	// Track as in-flight: the lease extender renews its lease while it runs, and
	// graceful shutdown can requeue it if it doesn't finish. Untracked by the
	// terminal handlers (handleSuccess/handleError) below.
	p.trackInflight(task.id, queueName)

	// Extract parent queue for supervisor health check (sub-queue -> parent)
	parentQueue := parentQueueName(queueName)

	// Safety net: dequeueQueues skips queues whose process is down, but the process can
	// crash while BRPOP waits. Put that task back in pending (no retry spent); the next
	// dequeues skip the queue until the process is healthy again.
	if state, ok := p.queueStates[parentQueue]; ok && !state.processHealthy() {
		n, err := redisClient.requeueActive(context.Background(), task.id, queueName)
		if err == nil && n > 0 {
			p.untrackInflight(task.id)
			p.logger.Warn("Task %s returned to pending: queue %s process is down", task.id, parentQueue)
			return
		}
		p.logger.Error("Queue %s process is down and task %s could not be returned to pending (%v): failing it", parentQueue, task.id, err)
		p.handleError(ctx, task, queueName, fmt.Errorf("queue %s supervisor crashed", parentQueue))
		return
	}

	// Pending timeout: if the task waited too long in :pending before being picked up,
	// archive it directly (no retry, no execution). Lazy enforcement at dequeue time.
	if pt := p.pendingTimeout(task); pt > 0 && task.pendingSince > 0 {
		if age := time.Since(time.Unix(task.pendingSince, 0)); age > pt {
			p.logger.Warn(fmt.Sprintf("Task %s exceeded pending timeout (%v old > %v) — archiving without execution", task.id, age.Truncate(time.Second), pt))
			p.handlePendingTimeout(task, queueName, age)
			return
		}
	}

	p.logger.Info(fmt.Sprintf("Processing task %s (queue=%s, type=%s, retry=%d)", task.id, queueName, task.typename, task.retry))

	// Active timeout: bound task execution. On timeout, taskCtx is cancelled, the handler
	// returns its ctx error, and it flows to handleError as a retriable failure. The stdio
	// handler dispatches responses by task ID, so a late response from the abandoned task is
	// simply dropped ("unknown task") — the protocol is not desynced.
	taskCtx := ctx
	if at := p.activeTimeout(task); at > 0 {
		var cancelTask context.CancelFunc
		taskCtx, cancelTask = context.WithTimeout(ctx, at)
		defer cancelTask()
	}

	// Process the task - try queue handler first, then fall back to type-based handler
	started := time.Now()
	task.startedAt = started
	if handler, ok := p.queueHandlers[queueName]; ok {
		err = handler(taskCtx, task)
	} else if p.handler != nil {
		err = p.handler.ProcessTask(taskCtx, task)
	} else {
		err = fmt.Errorf("no handler configured for queue %q", queueName)
	}

	// Distinguish an active-timeout (task-scoped deadline) from a processor shutdown
	// (processor ctx cancelled): only the latter must leave the task in-flight for requeue.
	if err != nil && taskCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
		err = fmt.Errorf("active timeout exceeded (%v): %w", p.activeTimeout(task), err)
	}

	if err != nil {
		// If the processor is shutting down (context cancelled), the error is just
		// cancellation, not a real task failure. Leave the task in-flight (still in
		// active/lease) so the graceful-shutdown requeue moves it back to pending
		// without counting a retry.
		if ctx.Err() != nil {
			return
		}
		p.handleError(ctx, task, queueName, err)
	} else {
		ran := time.Since(started)
		p.handleSuccess(ctx, task, queueName)
		// Feeds the server's wait-time estimate (queue position of pending tasks).
		recCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := p.redis.recordDuration(recCtx, queueName, ran); err != nil {
			p.logger.Error("Failed to record task duration: %v", err)
		}
	}
}

// redisRetry retries an operation up to 3 times with backoff.
func (p *processor) redisRetry(operation string, taskID string, fn func() error) error {
	delays := []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 1 * time.Second}
	var lastErr error
	for attempt, delay := range delays {
		if err := fn(); err != nil {
			lastErr = err
			p.logger.Warn("Redis %s failed for task %s (attempt %d/3): %v", operation, taskID, attempt+1, err)
			time.Sleep(delay)
			continue
		}
		return nil
	}
	p.logger.Error("Redis %s permanently failed for task %s after 3 attempts: %v — manual investigation required", operation, taskID, lastErr)
	return lastErr
}

// Per-task lifecycle resolvers: use the server-stamped value when present (>= 0),
// otherwise fall back to the worker's config default.
func (p *processor) ttlCompleted(t *Task) time.Duration {
	if t.ttlCompleted >= 0 {
		return t.ttlCompleted
	}
	return p.config.TTLCompleted
}

func (p *processor) ttlArchived(t *Task) time.Duration {
	if t.ttlArchived >= 0 {
		return t.ttlArchived
	}
	return p.config.TTLArchived
}

func (p *processor) activeTimeout(t *Task) time.Duration {
	if t.activeTimeout >= 0 {
		return t.activeTimeout
	}
	return p.config.ActiveTimeout
}

func (p *processor) pendingTimeout(t *Task) time.Duration {
	if t.pendingTimeout >= 0 {
		return t.pendingTimeout
	}
	return p.config.PendingTimeout
}

// handlePendingTimeout archives a task that waited too long in :pending, directly and without
// retry (the task is already in :active/:lease from dequeue; fail() removes it and archives).
func (p *processor) handlePendingTimeout(task *Task, queueName string, age time.Duration) {
	defer p.untrackInflight(task.id)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	storeInRedis := true
	if state, ok := p.subQueueToState[queueName]; ok {
		storeInRedis = state.RedisStorage
	}

	reason := fmt.Sprintf("pending timeout: waited %v before pickup", age.Truncate(time.Second))
	p.recordRun(ctx, task, queueName, internalredis.OutcomePendingTimeout, reason, true)

	if storeInRedis {
		p.redisRetry("fail", task.id, func() error {
			return p.redis.fail(ctx, task, queueName, reason, p.ttlArchived(task))
		})
	} else {
		p.redisRetry("cleanupActive", task.id, func() error {
			return p.redis.cleanupActive(ctx, task, queueName)
		})
	}
	if err := p.redis.incrementFailed(ctx, queueName); err != nil {
		p.logger.Error("Failed to increment failed counter: %v", err)
	}
}

// recordRun stores this attempt in the task's timings and history (best effort): the
// server reports them with the task. finished is false when the task will be retried.
func (p *processor) recordRun(ctx context.Context, task *Task, queueName, outcome, errText string, finished bool) {
	a := internalredis.Attempt{Outcome: outcome, Error: errText}
	if !task.startedAt.IsZero() {
		a.Ran = time.Since(task.startedAt)
	}
	if err := p.redis.recordRun(ctx, task, queueName, a, finished); err != nil {
		p.logger.Error("Failed to record timings of task %s: %v", task.id, err)
	}
}

// handleSuccess handles successful task completion.
func (p *processor) handleSuccess(ctx context.Context, task *Task, queueName string) {
	defer p.untrackInflight(task.id)

	// Use a detached context so completion bookkeeping persists even if the
	// processor context was cancelled during shutdown.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Check if redis storage is enabled for this queue
	storeInRedis := true
	if state, ok := p.subQueueToState[queueName]; ok {
		storeInRedis = state.RedisStorage
	}

	p.recordRun(ctx, task, queueName, internalredis.OutcomeCompleted, "", true)

	if storeInRedis {
		p.redisRetry("complete", task.id, func() error {
			return p.redis.complete(ctx, task, queueName, p.ttlCompleted(task))
		})
	} else {
		// Just clean up the active queue without storing completion
		p.redisRetry("cleanupActive", task.id, func() error {
			return p.redis.cleanupActive(ctx, task, queueName)
		})
	}
	if err := p.redis.incrementProcessed(ctx, queueName); err != nil {
		p.logger.Error("Failed to increment processed counter: %v", err)
	}
	p.logger.Info(fmt.Sprintf("Task %s completed successfully", task.id))
}

// handleError handles task processing errors.
func (p *processor) handleError(ctx context.Context, task *Task, queueName string, err error) {
	defer p.untrackInflight(task.id)

	p.logger.Error(fmt.Sprintf("Task %s failed: %v", task.id, err))

	// Use a detached context so retry/fail bookkeeping persists even if the
	// processor context was cancelled during shutdown.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Check if redis storage is enabled for this queue
	storeInRedis := true
	if state, ok := p.subQueueToState[queueName]; ok {
		storeInRedis = state.RedisStorage
	}

	if IsSkipRetry(err) || task.retry >= task.maxRetry {
		p.recordRun(ctx, task, queueName, internalredis.OutcomeFailed, err.Error(), true)
	} else {
		p.recordRun(ctx, task, queueName, internalredis.OutcomeRetry, err.Error(), false)
	}

	// Check for permanent failure (skip retry)
	if IsSkipRetry(err) {
		p.logger.Warn(fmt.Sprintf("Task %s marked as permanent failure, skipping retry", task.id))
		if storeInRedis {
			p.redisRetry("fail", task.id, func() error {
				return p.redis.fail(ctx, task, queueName, err.Error(), p.ttlArchived(task))
			})
		} else {
			p.redisRetry("cleanupActive", task.id, func() error {
				return p.redis.cleanupActive(ctx, task, queueName)
			})
		}
		if incrErr := p.redis.incrementFailed(ctx, queueName); incrErr != nil {
			p.logger.Error("Failed to increment failed counter: %v", incrErr)
		}
		return
	}

	// Check if we should retry
	if task.retry < task.maxRetry {
		// Calculate retry delay
		var delay time.Duration
		if p.config.RetryDelayFunc != nil {
			delay = p.config.RetryDelayFunc(task.retry+1, err, task)
		} else {
			delay = DefaultRetryDelayFunc(task.retry+1, err, task)
		}

		p.logger.Info(fmt.Sprintf("Task %s will retry in %v (attempt %d/%d)", task.id, delay, task.retry+1, task.maxRetry))

		p.redisRetry("retry", task.id, func() error {
			return p.redis.retry(ctx, task, queueName, delay)
		})
	} else {
		p.logger.Warn(fmt.Sprintf("Task %s exceeded max retries (%d), marking as failed", task.id, task.maxRetry))

		if storeInRedis {
			p.redisRetry("fail", task.id, func() error {
				return p.redis.fail(ctx, task, queueName, err.Error(), p.ttlArchived(task))
			})
		} else {
			p.redisRetry("cleanupActive", task.id, func() error {
				return p.redis.cleanupActive(ctx, task, queueName)
			})
		}
		if incrErr := p.redis.incrementFailed(ctx, queueName); incrErr != nil {
			p.logger.Error("Failed to increment failed counter: %v", incrErr)
		}
	}
}
