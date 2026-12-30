package offsetkeeper

import (
	"log/slog"
	"runtime/debug"
	"time"
)

// Hooks are optional observers of a Run; nil fields are skipped and the zero
// value observes nothing. Hooks is a value struct with no state of its own; its
// callbacks must be safe for concurrent use and must not block: the work that
// fires one waits for it (a lane, a commit, the poll or a rebalance). The locks
// that handling and committing a record take are released first, but where the
// consumer streams, a revoke and a shutdown take turns, and a revoke's OnCommit and OnDrain
// and a shutdown's OnCommit run inside that turn. Time spent in hooks is outside
// the time bounds of a revoke and a shutdown. A hook must not wait for the Run
// that fired it, nor close, or leave the group with, a client of that Run that
// your code captured: either can deadlock.
// A panic in a hook is recovered and logged at Error. A hook must return
// normally: runtime.Goexit in a hook (t.FailNow, t.Skip) stops Run as it does
// in a handler (on the batch paths, from OnCommit the goroutine that called Run
// exits instead). A hook run for an abandoned handler is only logged. No hook
// starts after Run returns. Events carry no key or value, but Err and LastErr
// come from your handler or the broker and can include user data, so do not
// export them as metric labels.
type Hooks struct {
	// OnSettled fires when a record settles: its handler returned nil, or its DLQ
	// record was acked. On the batch paths the commit follows, at the end of the
	// batch; where the consumer streams the commit may overtake this hook, a
	// settled record's offset being committed before its OnSettled fires. A record
	// settled beyond an unsettled one is not committed and is redelivered after a
	// restart.
	OnSettled func(SettleEvent)
	// OnRetry fires when an attempt failed and another is scheduled.
	OnRetry func(RetryEvent)
	// OnCommit fires once per partition after each commit attempt, on success or
	// failure. A pin (guarantee 1) settles no record and fires no OnCommit. Where
	// the consumer streams, an attempt whose reply does not arrive in time
	// is a failure, and the late reply fires nothing.
	OnCommit func(CommitEvent)
	// OnWindowFull fires when a partition's fetch is paused because its
	// PartitionWindow is full or its byte bound is reached (streaming only).
	OnWindowFull func(WindowFullEvent)
	// OnDrain fires once per topic after a revoke, loss or shutdown has drained
	// partitions of it (streaming only).
	OnDrain func(DrainEvent)
	// OnPollError fires for every error a poll returns, just after Run logged it
	// as "fetch error". Most are outages franz-go retries by itself: alert on
	// events that keep coming. A log reset that stops Run (guarantee 19) fires
	// none, Run returns it, and franz-go does not report every failure to a poll
	// (guarantee 23).
	OnPollError func(PollErrorEvent)
}

// PollErrorEvent describes an error a poll returned.
type PollErrorEvent struct {
	Topic     string // empty for an error of the whole client or of its group
	Partition int32  // -1 when the error is not of one partition
	Err       error  // what franz-go reported, for errors.Is and errors.As
}

// WindowFullEvent describes a partition whose fetch was paused.
type WindowFullEvent struct {
	// Topic is the paused partition's topic.
	Topic string
	// Partition is the paused partition.
	Partition int32
	// Limit is the Config.PartitionWindow in effect. A pause can also come
	// from the byte bound (Config.PartitionWindowBytes); Limit does not show
	// which of the two paused the fetch.
	Limit int
}

// The values of [DrainEvent.Reason].
const (
	DrainReasonRevoked  = "revoked"
	DrainReasonLost     = "lost"
	DrainReasonShutdown = "shutdown"
)

// DrainEvent describes how the partitions of one topic were drained.
type DrainEvent struct {
	// Reason is DrainReasonRevoked, DrainReasonLost or DrainReasonShutdown. A
	// partition lost while a revoke or a shutdown drains it, before its final
	// commit is sent, is reported once, as lost; a loss after that leaves the
	// reason of the revoke or shutdown.
	Reason string
	// Topic is the drained topic.
	Topic string
	// Partitions are the drained partitions of Topic.
	Partitions []int32
	// Drained counts the records settled while draining; those it counts beyond
	// an unsettled one are not committed and are redelivered as well. It is 0 for
	// a loss, whose late results are dropped. A record that settled while
	// draining and was then lost with its partition is in neither Drained nor
	// Cancelled, but is redelivered.
	Drained int
	// Cancelled counts the records left unsettled, those never started and those
	// counted in Stuck included; they are redelivered.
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
	Attempts     int           // counted handler attempts made; where the consumer streams, a try held against an Unavailable error is not counted (guarantee 3); on the batch paths it counts as an ordinary attempt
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
	Backoff   time.Duration // the backoff before the next attempt, which then queues for a handler slot (a held try for a probe token first) and that can add much more: the exact doubling for a counted retry, and for a held try a random duration in [d/2, d] of it
	// Unavailable reports that the handler marked the error with [Unavailable].
	// Where the consumer streams, the try is not counted and Attempt repeats.
	Unavailable bool
}

// CommitEvent describes one partition's commit attempt. One request carries every
// partition of an attempt (where the consumer streams, a second one the topics without
// a topic id), so a failed request is the error of each of its partitions.
// Offset, Records, GapWait and InFlight describe the attempted prefix, not
// confirmed progress: check Err before treating them as committed.
type CommitEvent struct {
	Topic     string
	Partition int32
	Offset    int64         // the offset committed or attempted: the next record to read — one past the last settled record, or, under a reset that can skip, the next record received when a gap lies between the two (guarantee 1)
	Records   int           // records this commit settles past
	GapWait   time.Duration // longest a record of this prefix waited behind a lower offset; records settled beyond the prefix are not counted
	InFlight  int           // records of this partition in the batch (streaming: in the window) that this commit leaves uncommitted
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
