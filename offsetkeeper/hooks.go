package offsetkeeper

import (
	"log/slog"
	"runtime/debug"
	"time"
)

// Hooks are optional observers of a Run; nil fields are skipped and the zero
// value observes nothing. Hooks is a value struct with no state of its own; its
// callbacks must be safe for concurrent use. They run on the goroutines that do
// the work, inside the poll batch, so a slow hook delays its lane or the commit:
// they must not block. A panic in a hook is recovered and logged at Error. A
// hook must return normally: runtime.Goexit in a hook (t.FailNow, t.Skip) stops
// Run as it does in a handler (from OnCommit the goroutine that called Run
// exits). No hook starts after Run returns. Events carry no key or value, but
// Err and LastErr come from your handler or the broker and can include user
// data, so do not export them as metric labels.
type Hooks struct {
	// OnSettled fires when a record settles: its handler returned nil, or its DLQ
	// record was acked. The commit follows at the end of the batch; a record
	// settled beyond an unsettled one is not committed and is redelivered after a restart.
	OnSettled func(SettleEvent)
	// OnRetry fires when an attempt failed and another is scheduled.
	OnRetry func(RetryEvent)
	// OnCommit fires once per partition after each commit attempt, on success or failure.
	OnCommit func(CommitEvent)
	// OnWindowFull fires when a partition's fetch is paused because its
	// PartitionWindow is full (streaming ByKey only).
	OnWindowFull func(WindowFullEvent)
	// OnDrain fires once per topic after a revoke, loss or shutdown has drained
	// its partitions (streaming ByKey only).
	OnDrain func(DrainEvent)
}

// WindowFullEvent describes a partition whose fetch was paused.
type WindowFullEvent struct {
	// Topic is the paused partition's topic.
	Topic string
	// Partition is the paused partition.
	Partition int32
	// Limit is the Config.PartitionWindow in effect.
	Limit int
}

// DrainEvent describes how the partitions of one topic were drained.
type DrainEvent struct {
	// Reason is "revoked", "lost" or "shutdown".
	Reason string
	// Topic is the drained topic.
	Topic string
	// Partitions are the drained partitions of Topic.
	Partitions []int32
	// Drained counts the records settled while draining.
	Drained int
	// Cancelled counts the records left unsettled; they are redelivered.
	Cancelled int
	// Stuck counts the handlers or dead-letter produces abandoned past DrainTimeout.
	Stuck int
	// Took is how long the drain lasted.
	Took time.Duration
}

// SettleEvent describes one settled record.
type SettleEvent struct {
	Topic        string
	Partition    int32
	Offset       int64
	Attempts     int           // handler attempts made
	DeadLettered bool          // settled by a DLQ ack, not by the handler
	LastErr      error         // the error of the last failed attempt; nil if the first attempt succeeded
	QueueWait    time.Duration // poll returned -> first attempt started (lane queue and MaxConcurrency wait)
	HandleTime   time.Duration // first attempt started -> settled (retries and backoff included)
}

// RetryEvent describes a failed attempt that will be retried.
type RetryEvent struct {
	Topic     string
	Partition int32
	Offset    int64
	Attempt   int           // the attempt that failed, from 1
	Err       error         // its error
	Backoff   time.Duration // the wait before the next attempt
}

// CommitEvent describes one partition's commit attempt. The commit is one request
// for every partition of the batch, so on failure each of them carries its error.
// Offset, Records, GapWait and InFlight describe the attempted prefix, not
// confirmed progress: check Err before treating them as committed.
type CommitEvent struct {
	Topic     string
	Partition int32
	Offset    int64         // the offset committed or attempted: the next record to read
	Records   int           // records this commit settles past
	GapWait   time.Duration // longest a record of this prefix waited behind a lower offset; records settled beyond the prefix are not counted
	InFlight  int           // records of this partition in the batch that this commit leaves uncommitted
	Err       error         // nil on success
}

// safeHook calls f(e) unless f is nil or Run has returned, and turns a panic into a log line.
func safeHook[E any](w *worker, name string, f func(E), e E) {
	if f == nil || w.closed.Load() {
		return
	}
	defer func() {
		if p := recover(); p != nil {
			w.cfg.Logger.Error("offsetkeeper: hook panic", slog.String("hook", name), "panic", p, "stack", string(debug.Stack()))
		}
	}()
	f(e)
}
