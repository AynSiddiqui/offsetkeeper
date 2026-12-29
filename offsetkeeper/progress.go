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

// The values of [PartitionProgress.State], the Progress* constants. A
// partition with an empty window is idle — empty, not caught up: a partition
// whose fetch is failing reads idle too; one whose whole window is settled and
// not yet confirmed committed is waiting-for-commit. The others describe the
// first unsettled record: queued (in its lane's queue, not popped — at the head
// of the window that can mean an older era of the partition is still draining,
// an unconfirmed pin gating the partition's records, or a slow OnSettled
// hook), handling (an attempt is running or waiting for a
// Config.MaxConcurrency slot, so with every slot held by one partition the
// others read handling with a growing age although their handlers have not
// started), backoff (a counted retry waits, the OnRetry hook included),
// unavailable (held against an [Unavailable] error), dead-letter (inside its
// dead-letter produce) or stopped (its lane stopped: on an error, or because
// the Run was cancelled and its era ended — a revoked or lost partition leaves
// the snapshot at once, so stopped shows only briefly as Run ends — and the
// record waits to be delivered again). Later versions may add values, so a
// switch on the state needs a default.
const (
	ProgressIdle             = "idle"
	ProgressQueued           = "queued"
	ProgressHandling         = "handling"
	ProgressBackoff          = "backoff"
	ProgressUnavailable      = "unavailable"
	ProgressDeadLetter       = "dead-letter"
	ProgressStopped          = "stopped"
	ProgressWaitingForCommit = "waiting-for-commit"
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
// [Config.Progress] and call Snapshot from any goroutine, including hooks. The
// detail is guarantee 21 of docs/CONTRACT.md: it covers only the partitions the
// Run currently owns, an empty snapshot does not mean the Run finished, and one
// Progress serves one running Run.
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
	// and Confirmed reports whether this Run confirmed one. A confirmed pin
	// (guarantee 1) counts too, at offset 0 included: it reports true and the
	// pinned offset although no record has settled. Under a reset that can skip it
	// moves over a gap to the next record received. A fresh era after a
	// reassignment reports false and 0 whatever the broker holds from another
	// member. A lost commit reply can leave it behind, and it can also be ahead
	// of the broker: under guarantee 17 an old unanswered commit may land later
	// and move the offset back, while this field keeps the maximum.
	ConfirmedNextOffset int64
	// Confirmed reports whether ConfirmedNextOffset is this Run's confirmation.
	Confirmed bool
	// FirstUnsettledOffset is the offset of the first record of the window that
	// is not settled, or -1 when every record of the window is settled (and when
	// the window is empty): records held beyond the window may still be waiting,
	// so -1 does not mean the partition has nothing left. A record settled past
	// an unsettled one is handled again after a crash, so it is not part of the
	// prefix.
	FirstUnsettledOffset int64
	// SettledPrefixRecords is the length of the leading settled run of the
	// window, the records the next commit would cover.
	SettledPrefixRecords int
	// FirstUnsettledAge is how long the first unsettled record has been held
	// back, since its poll was admitted, held time included; 0 when nothing is
	// unsettled. Alert on a stall rather than on this age alone (guarantee 21):
	// WindowRecords above 0 with ConfirmedNextOffset unchanged for minutes.
	// Then diagnose: SettledPrefixRecords above 0 points to commits, and an age
	// growing on the same FirstUnsettledOffset points to a hold, a slow handler,
	// or an unconfirmed pin — look for the commit warning.
	// A held record flips between unavailable and handling on each try, and the
	// age stayed near 0 through a short commit outage with the fetch paused.
	FirstUnsettledAge time.Duration
	// WindowRecords is the records admitted into the window, OverflowRecords
	// those held beyond it, and BufferedBytes the keys and values of both
	// together.
	WindowRecords int
	// OverflowRecords is the records held beyond a full window.
	OverflowRecords int
	// BufferedBytes is the key and value bytes of the window and the overflow records.
	BufferedBytes int
	// Paused reports whether the partition's fetch is paused. A partition of a
	// recreated topic reports true from its reassignment on, until Run restarts.
	Paused bool
	// State is one of the Progress* constants: idle, queued, handling, backoff,
	// unavailable, dead-letter, stopped or waiting-for-commit. It describes the
	// first unsettled record, so it cannot explain why a settled prefix has not
	// committed: a whole window settled and not yet confirmed reads
	// waiting-for-commit. Later versions may add values, so a switch on it needs
	// a default.
	State string
}

// Snapshot returns the current picture of each partition the owning Run still
// owns, sorted by topic and partition: empty when no streaming Run fills p, when
// the Run takes the batch path, before the client exists, after the Run returned
// and for a partition that has left the snapshot (guarantee 21 of
// docs/CONTRACT.md names them, and the Warn Run logs for them). It is a sample
// of the captured binding: one that a Run that has since returned leaves empty,
// and it copies state under the Run's lock without holding it across user code,
// so it is safe from hooks and from an error's Unwrap. It never reads the
// broker, so it cannot tell whether a commit is in flight or merely unanswered.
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
		Confirmed:            p.confirmed,
		SettledPrefixRecords: p.head,
		WindowRecords:        len(p.window),
		OverflowRecords:      len(p.held),
		BufferedBytes:        p.bytes,
		Paused:               p.paused || recreated,
	}
	switch {
	case len(p.window) == 0:
		pp.State, pp.FirstUnsettledOffset = ProgressIdle, -1
	case p.head >= len(p.window):
		pp.State, pp.FirstUnsettledOffset = ProgressWaitingForCommit, -1
	default:
		it := p.window[p.head]
		pp.FirstUnsettledOffset = it.rec.Offset
		pp.FirstUnsettledAge = now.Sub(it.admitted)
		pp.State = phaseState(it.phase)
	}
	return pp
}

// phaseState names a phase cell's value. A nil cell is a record no lane popped
// yet, which is queued.
func phaseState(cell *uint32) string {
	if cell == nil {
		return ProgressQueued
	}
	switch atomic.LoadUint32(cell) {
	case phaseHandling:
		return ProgressHandling
	case phaseBackoff:
		return ProgressBackoff
	case phaseUnavailable:
		return ProgressUnavailable
	case phaseDeadLetter:
		return ProgressDeadLetter
	case phaseStopped:
		return ProgressStopped
	default:
		return ProgressQueued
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
