package offsetkeeper

import (
	"cmp"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// errProgressInUse is what a Run returns when its Config.Progress is held by
// another Run: one Progress serves one running Run.
var errProgressInUse = errors.New("offsetkeeper: Config.Progress is in use by another Run")

// The values of [PartitionProgress.State]. A partition with an empty window is
// idle — empty, not caught up: a partition whose fetch is failing reads idle
// too; one whose whole window is settled and not yet confirmed committed is
// waiting-for-commit. The others describe the first unsettled record: queued
// (in its lane's queue, not popped — at the head of the window that can mean an
// older era of the partition is still draining, or a slow OnSettled hook),
// handling (an attempt is running or waiting
// for a handler slot), backoff (a counted retry waits, the OnRetry hook included),
// unavailable (held against an [Unavailable] error), dead-letter (inside its
// dead-letter produce) or stopped (its lane stopped: on an error, or because its
// era ended — the Run was cancelled, or the partition was revoked or lost — and
// the record waits to be delivered again).
const (
	StateIdle          = "idle"
	StateQueued        = "queued"
	StateHandling      = "handling"
	StateBackoff       = "backoff"
	StateUnavailable   = "unavailable"
	StateDeadLetter    = "dead-letter"
	StateStopped       = "stopped"
	StateWaitingCommit = "waiting-for-commit"
)

// The values of an item's phase cell. phaseQueued is the zero value: a cell
// allocated when the item is handed to its lane, read by Snapshot and stored by
// the child that settles the record, atomically and without a lock.
const (
	phaseQueued uint32 = iota
	phaseHandling
	phaseBackoff
	phaseUnavailable
	phaseDeadLetter
	phaseStopped
)

// Progress reports what blocks each streaming partition's commit: give it via
// [Config.Progress] and call Snapshot from any goroutine, including hooks. It
// covers only the partitions the Run currently owns: a revoked, lost or draining
// partition leaves the snapshot at once, and the final commits of a revoke or a
// shutdown are not shown, so an empty snapshot does not mean the Run finished.
// A partition whose topic was recreated or changed its topic id leaves the
// snapshot too, although this Run still owns it, until a reassignment; Run
// logs a Warn in either case, so alert on that log. The two Warn cases differ
// (guarantee 17): fresh metadata that confirms a recreation stops the topic's
// partitions until Run restarts, and a reassignment leaves them paused, idle
// and Paused; a fetched topic id mismatch alone drops and pauses that one
// partition, and a reassignment resumes it, unpaused, and it handles records
// again.
// One Progress serves one running Run: a Run claims it before it creates its
// client, so a Run whose Progress is in use returns an error without creating
// one, and the claim is dropped on every way out of Run. A batch Run holds the
// claim only while its client is created, then releases it, and the batch path
// never fills the Progress: its own Snapshot stays empty, unless another Run
// claims the released Progress after the batch Run releases it. Use one
// Progress per Run.
// The zero value is an unused Progress, ready for use, and a nil receiver is
// safe: both return nil from Snapshot. Do not copy a Progress once it is in
// use: it holds a mutex and a worker pointer. It is safe for concurrent use.
type Progress struct {
	mu sync.Mutex // guards w
	w  *worker    // the streaming Run that fills it; nil when none holds it
}

// PartitionProgress is one partition's checkpoint picture at one instant, as
// [Progress.Snapshot] returns it. Ages are measured when the snapshot is taken.
type PartitionProgress struct {
	// Topic and Partition name the partition.
	Topic string
	// Partition is the partition number.
	Partition int32
	// ConfirmedNextOffset is the next offset the group confirmed for this era,
	// and Confirmed reports whether this Run confirmed one: 0 is never a
	// checkpoint value, so a fresh era after a reassignment reports false and 0
	// whatever the broker holds from another member.
	ConfirmedNextOffset int64
	// Confirmed reports whether ConfirmedNextOffset is this Run's confirmation.
	Confirmed bool
	// FirstUnsettledOffset is the offset of the first record of the window that
	// is not settled, or -1 when every record is settled (and when the window is
	// empty). A record settled past an unsettled one is handled again after a
	// crash, so it is not part of the prefix.
	FirstUnsettledOffset int64
	// SettledPrefixRecords is the length of the leading settled run of the
	// window, the records the next commit would cover.
	SettledPrefixRecords int
	// Age is how long the first unsettled record has been held back, since its
	// poll was admitted, held time included; 0 when nothing is unsettled.
	Age time.Duration
	// WindowRecords is the records admitted into the window, HeldRecords those
	// held beyond it, and BufferedBytes the keys and values of both together.
	WindowRecords int
	// HeldRecords is the records polled beyond a full window.
	HeldRecords int
	// BufferedBytes is the key and value bytes of the window and the held records.
	BufferedBytes int
	// Paused reports whether the partition's fetch is paused. A partition of a
	// recreated topic reports true from its reassignment on, until Run restarts.
	Paused bool
	// State is one of the State* constants: idle, queued, handling, backoff,
	// unavailable, dead-letter, stopped or waiting-for-commit.
	State string
}

// Snapshot returns the current picture of each partition the owning Run still
// owns, sorted by topic and partition: empty when no streaming Run fills p, when
// the Run takes the batch path, before the client exists, after the Run returned
// and for a revoked, lost or draining partition, whose final commits it does not
// show. An empty snapshot does not mean the Run finished. A partition whose
// topic was recreated or changed its topic id leaves the snapshot too,
// although this Run still owns it, until a reassignment; Run logs a Warn in
// either case: a confirmed recreation stays paused until Run restarts, a
// fetched topic id mismatch alone resumes on a reassignment. It is a sample of the
// captured binding: one that a Run that has since returned leaves empty, and it
// copies state under the Run's lock without holding it across user code, so it
// is safe from hooks and from an error's Unwrap. It never reads the broker, so
// it cannot tell whether a commit is in flight or merely unanswered.
func (p *Progress) Snapshot() []PartitionProgress {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	w := p.w
	p.mu.Unlock()
	if w == nil {
		return nil
	}
	w.mu.Lock()
	out := make([]PartitionProgress, 0, len(w.parts))
	now := time.Now() // one clock reading for every age of this snapshot
	for _, part := range w.parts {
		// The recreated flag is read here, under the lock: a recreated topic's
		// partitions stay paused until Run restarts, whatever the era says.
		out = append(out, progressOf(part, w.recreated[part.tp.topic], now))
	}
	w.mu.Unlock() // sort after unlocking: no lock is held across the sort
	slices.SortFunc(out, func(a, b PartitionProgress) int {
		if c := cmp.Compare(a.Topic, b.Topic); c != 0 {
			return c
		}
		return cmp.Compare(a.Partition, b.Partition)
	})
	return out
}

// progressOf copies one era's picture. recreated reports whether the era's
// topic was recreated under this Run: its fetch stays paused until Run
// restarts. mu is held: no user code, client call or
// other lock runs here, so a caller error's methods can call Snapshot.
func progressOf(p *part, recreated bool, now time.Time) PartitionProgress {
	pp := PartitionProgress{
		Topic:                p.tp.topic,
		Partition:            p.tp.partition,
		ConfirmedNextOffset:  p.committed,
		Confirmed:            p.committed > 0,
		SettledPrefixRecords: p.head,
		WindowRecords:        len(p.window),
		HeldRecords:          len(p.held),
		BufferedBytes:        p.bytes,
		Paused:               p.paused || recreated,
	}
	switch {
	case len(p.window) == 0:
		pp.State, pp.FirstUnsettledOffset = StateIdle, -1
	case p.head >= len(p.window):
		pp.State, pp.FirstUnsettledOffset = StateWaitingCommit, -1
	default:
		it := p.window[p.head]
		pp.FirstUnsettledOffset = it.rec.Offset
		pp.Age = now.Sub(it.admitted)
		pp.State = phaseState(it.phase)
	}
	return pp
}

// phaseState names a phase cell's value. A nil cell is a record no lane popped
// yet, which is queued.
func phaseState(cell *uint32) string {
	if cell == nil {
		return StateQueued
	}
	switch atomic.LoadUint32(cell) {
	case phaseHandling:
		return StateHandling
	case phaseBackoff:
		return StateBackoff
	case phaseUnavailable:
		return StateUnavailable
	case phaseDeadLetter:
		return StateDeadLetter
	case phaseStopped:
		return StateStopped
	default:
		return StateQueued
	}
}

// claim binds w to p, or returns errProgressInUse when another Run holds it.
func (p *Progress) claim(w *worker) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.w != nil {
		return errProgressInUse
	}
	p.w = w
	return nil
}

// release drops w from p, unless another Run already holds it.
func (p *Progress) release(w *worker) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.w == w {
		p.w = nil
	}
}
