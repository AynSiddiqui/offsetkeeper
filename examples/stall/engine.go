package main

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// Engine observes one offsetkeeper.Run and prints a diagnosis line per tick
// for every partition that shows a stall signal. It is safe for concurrent
// use: the handler wrapper and the Hooks callbacks only take the engine lock
// briefly and do no I/O, so they never block the Run that fires them.
//
// The engine claims only what its observations prove. Absence of an event is
// never a diagnosis: no Retry or Settled event may mean no fetched record,
// queued work, a first handler, or a DLQ write after MaxAttempts=1 or
// Permanent. A commit is confirmed only by a successful OnCommit, which is a
// historical acknowledgement, not a current checkpoint or ownership
// guarantee. An ambiguous commit outcome is never resolved by guessing.
// Broker read failures are shown as failures with the last known value
// marked stale. Record keys, values and error text never reach a line: the
// events carry no key or value, and the engine stores the fact that an
// attempt failed, never its error.
type Engine struct {
	tick       time.Duration // diagnosis tick; zero means 5s
	stallAfter time.Duration // evidence older than this counts as a stall signal; zero means 5s
	maxOpen    int           // bound on open handler entries tracked; zero means 1024

	out func(line string) // line sink; nil prints to stdout. Called under mu.

	mu         sync.Mutex             // guards everything below
	parts      map[partKey]*partState // observed partitions; bounded by the distinct partitions seen
	reads      map[partKey]*readState // independent broker reads per partition
	openCnt    int                    // open handler entries across parts
	overflow   bool                   // a tracker bound was hit: observations incomplete
	topics     []string               // read targets, set by Run
	group      string                 // checkpoint group, set by Run
	commitSeen bool                   // an OnCommit with Err was seen
	ended      bool                   // Run returned; no more diagnosis lines
	reader     *kgo.Client            // the independent reader client, set by Run before the ticker starts
	done       chan struct{}          // closed by finish; stops the ticker
	wg         sync.WaitGroup         // the ticker goroutine
	ticks      atomic.Int64           // diagnosis ticks run; tests wait on it instead of sleeping
}

type partKey struct {
	topic     string
	partition int32
}

type recKey struct {
	topic     string
	partition int32
	offset    int64
}

// openInfo is one handler call the wrapper tracks. attempts counts the
// handler calls seen for the key: a retry re-enters the wrapper for the same
// record, and the age is of the latest attempt.
type openInfo struct {
	start    time.Time
	attempts int
}

// outcome is one handler return the wrapper recorded.
type outcome struct {
	key      recKey
	returned time.Time
	ok       bool
}

type settleInfo struct {
	offset       int64
	at           time.Time
	attempts     int
	deadLettered bool
}

type retryInfo struct {
	offset  int64
	at      time.Time
	attempt int
	backoff time.Duration
}

type commitFail struct {
	offset int64 // the prefix end the failed attempt carried
	at     time.Time
}

type drainInfo struct {
	reason    string
	at        time.Time
	partCount int
}

type settledEntry struct {
	offset int64
	at     time.Time
	dead   bool // settled by a DLQ ack
}

// The histories are bounded rings: a diagnosis never claims more than the
// bounded history shows, and says "observations incomplete" when a bound was
// hit.
const (
	settledRing = 32 // settled offsets remembered per partition
	outcomeRing = 8  // handler returns remembered per partition
)

// partState is what the engine observed for one partition. Every field is
// guarded by Engine.mu.
type partState struct {
	open        map[recKey]*openInfo // handler calls open now, keyed by record
	outcomes    []outcome            // ring, oldest first
	settled     []settledEntry       // ring, oldest first
	committed   int64                // the offset of the last successful OnCommit
	committedOK bool                 // a successful OnCommit was seen
	commitAt    time.Time
	commitFail  *commitFail // the latest commit attempt failed; cleared by a success
	lastSettle  *settleInfo
	lastRetry   *retryInfo
	windows     int
	lastWindow  time.Time
	drains      int
	lastDrain   *drainInfo
	lastEvent   time.Time // any hook or wrapper event
}

func (p *partState) pushOutcome(o outcome) {
	p.outcomes = append(p.outcomes, o)
	if len(p.outcomes) > outcomeRing {
		p.outcomes = p.outcomes[len(p.outcomes)-outcomeRing:]
	}
}

func (p *partState) pushSettled(offset int64, at time.Time, dead bool) {
	p.settled = append(p.settled, settledEntry{offset, at, dead})
	if len(p.settled) > settledRing {
		p.settled = p.settled[len(p.settled)-settledRing:]
	}
}

// unsettledSettle returns the highest-offset settled entry older than cutoff
// that no confirmed commit covers, if any. Lanes settle in parallel, so the
// last settle is not necessarily the one a gap diagnosis needs: a lower
// offset can settle after a higher one.
func (p *partState) unsettledSettle(cutoff time.Time) (settledEntry, bool) {
	var best settledEntry
	found := false
	for _, s := range p.settled {
		if s.at.After(cutoff) {
			continue // too young to call a stall
		}
		if p.committedOK && p.committed > s.offset {
			continue // covered by the confirmed commit
		}
		if !found || s.offset > best.offset {
			best, found = s, true
		}
	}
	return best, found
}

func (p *partState) lastOutcome() (outcome, bool) {
	if len(p.outcomes) == 0 {
		return outcome{}, false
	}
	return p.outcomes[len(p.outcomes)-1], true
}

// openBelow returns the lowest open handler offset below offset, if any.
func (p *partState) openBelow(offset int64) (recKey, *openInfo, bool) {
	var bk recKey
	var bo *openInfo
	for k, oi := range p.open {
		if k.offset < offset && (bo == nil || k.offset < bk.offset) {
			bk, bo = k, oi
		}
	}
	return bk, bo, bo != nil
}

// readState is the engine's independent view of one partition: the broker end
// offset and the group checkpoint, each with the last successful read. A
// failed read never overwrites the last known value; it marks the failure so
// the line can show it and age the value.
type readState struct {
	end     int64
	endEver bool      // a successful end read was seen
	endAt   time.Time // when the last successful end read happened
	endOK   bool      // the latest end read succeeded
	endFail time.Time // zero: not failing; else when the current failure streak started

	ckpt      int64
	ckptEver  bool      // a successful checkpoint read was seen
	ckptAt    time.Time // when the last successful checkpoint read happened
	ckptHas   bool      // the last successful read returned a committed offset
	ckptOK    bool      // the latest checkpoint read succeeded
	ckptFail  time.Time // zero: not failing; else when the current failure streak started
	ckptSince time.Time // when the current checkpoint value was first seen
}

// part returns the state of one partition, creating it on first sight. It is
// called under mu. The parts map grows only with distinct partitions observed;
// the per-partition histories are bounded rings.
func (e *Engine) part(topic string, partition int32) *partState {
	pk := partKey{topic, partition}
	if ps := e.parts[pk]; ps != nil {
		return ps
	}
	ps := &partState{open: map[recKey]*openInfo{}}
	e.parts[pk] = ps
	if e.reads[pk] == nil {
		e.reads[pk] = &readState{}
	}
	return ps
}

// Hooks returns the offsetkeeper.Hooks the engine records, for
// Config.Hooks. They are safe for concurrent use and never block. The event
// errors are never stored or printed: they come from the handler or the
// broker and can include user data.
func (e *Engine) Hooks() offsetkeeper.Hooks {
	return offsetkeeper.Hooks{
		OnSettled: func(ev offsetkeeper.SettleEvent) {
			now := time.Now()
			e.mu.Lock()
			defer e.mu.Unlock()
			ps := e.part(ev.Topic, ev.Partition)
			ps.lastSettle = &settleInfo{ev.Offset, now, ev.Attempts, ev.DeadLettered}
			ps.pushSettled(ev.Offset, now, ev.DeadLettered)
			ps.lastEvent = now
		},
		OnRetry: func(ev offsetkeeper.RetryEvent) {
			now := time.Now()
			e.mu.Lock()
			defer e.mu.Unlock()
			ps := e.part(ev.Topic, ev.Partition)
			// ev.Backoff is the wait announced; whether it has elapsed and
			// what stage the record is in now is unknown, and the diagnosis
			// says so. ev.Err is not stored.
			ps.lastRetry = &retryInfo{ev.Offset, now, ev.Attempt, ev.Backoff}
			ps.lastEvent = now
		},
		OnCommit: func(ev offsetkeeper.CommitEvent) {
			now := time.Now()
			e.mu.Lock()
			defer e.mu.Unlock()
			ps := e.part(ev.Topic, ev.Partition)
			if ev.Err == nil {
				// A nil result is a historical acknowledgement of this
				// attempt, not a current checkpoint or ownership guarantee.
				ps.committed, ps.committedOK, ps.commitAt, ps.commitFail = ev.Offset, true, now, nil
			} else {
				ps.commitFail = &commitFail{ev.Offset, now}
				e.commitSeen = true
			}
			ps.lastEvent = now
		},
		OnWindowFull: func(ev offsetkeeper.WindowFullEvent) {
			now := time.Now()
			e.mu.Lock()
			defer e.mu.Unlock()
			ps := e.part(ev.Topic, ev.Partition)
			ps.windows++
			ps.lastWindow = now
			ps.lastEvent = now
		},
		OnDrain: func(ev offsetkeeper.DrainEvent) {
			now := time.Now()
			e.mu.Lock()
			defer e.mu.Unlock()
			for _, p := range ev.Partitions {
				ps := e.part(ev.Topic, p)
				ps.drains++
				ps.lastDrain = &drainInfo{ev.Reason, now, len(ev.Partitions)}
				ps.lastEvent = now
			}
		},
	}
}

// wrap returns h bounded by the engine's handler tracker: entry and return of
// every handler call are recorded, keyed by topic, partition and offset, with
// the open count, the attempt count and the age bounded by maxOpen. When the
// bound is hit the engine marks its observations incomplete instead of
// growing. The wrapper never changes the handler's behavior: it passes the
// context and record through and returns the handler's error unchanged.
func (e *Engine) wrap(h offsetkeeper.Handler) offsetkeeper.Handler {
	return func(ctx context.Context, r *kgo.Record) error {
		k := recKey{r.Topic, r.Partition, r.Offset}
		tracked := e.begin(k)
		err := h(ctx, r)
		e.end(k, err == nil, tracked)
		return err
	}
}

// begin records a handler entry and reports whether the open entry was
// tracked. It never blocks: only the lock and map work.
func (e *Engine) begin(k recKey) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	ps := e.part(k.topic, k.partition)
	if e.openCnt >= e.maxOpenOr() {
		e.overflow = true
		return false
	}
	if oi := ps.open[k]; oi != nil {
		oi.start, oi.attempts = time.Now(), oi.attempts+1
	} else {
		ps.open[k] = &openInfo{start: time.Now(), attempts: 1}
	}
	e.openCnt++
	ps.lastEvent = time.Now()
	return true
}

// end records a handler return. The outcome is kept per partition in a
// bounded ring; the open entry is removed only when begin tracked it.
func (e *Engine) end(k recKey, ok, tracked bool) {
	now := time.Now()
	e.mu.Lock()
	defer e.mu.Unlock()
	pc := e.part(k.topic, k.partition)
	if tracked {
		delete(pc.open, k)
		e.openCnt--
	}
	pc.pushOutcome(outcome{k, now, ok})
	pc.lastEvent = now
}

func (e *Engine) maxOpenOr() int {
	if e.maxOpen > 0 {
		return e.maxOpen
	}
	return 1024
}
