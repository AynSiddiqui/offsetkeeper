package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Streaming ByKey: each owned partition has one current era (part) holding its
// ledger of records, one goroutine per key lane with records queued, and for
// each record a child goroutine that settles it.

// laneKey names a key lane of a partition. A nil key is a lane of its own, apart
// from the empty key.
type laneKey struct {
	key   string
	isNil bool
}

// lane is one key's queued records in offset order. running stays true once a
// record of it could not be settled, so no later one ever starts.
type lane struct {
	q       []*item
	running bool
}

// part is one ownership era of a topic-partition. worker.mu guards its fields.
type part struct {
	tp     topicPart
	ctx    context.Context // of its handlers
	cancel context.CancelFunc

	window []*item // the ledger: admitted, not yet committed, in offset order
	held   []*item // polled beyond a full window
	lanes  map[laneKey]*lane
	paused bool

	topicID [16]byte // its records' topic id, zero while it commits by name

	ready  bool // no older era of the partition still runs: lanes may start
	dead   bool // torn down: nothing more starts
	sealed bool // lost, or its final commit was read: later results are dropped
	lost   bool // OnDrain reports it as lost
	active int  // records a lane is waiting for

	ended   chan struct{} // closed by teardown: no record starts after it
	idle    chan struct{} // closed once a dead era is no longer waited for
	abandon chan struct{} // closed when DrainTimeout gives up on its records

	// For OnDrain: the records unsettled at the teardown, those of them settled
	// since, and the ones abandoned.
	left, drained, stuck int
	// uncommitted is len(window) at the teardown, kept when the records are not.
	uncommitted int
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// startStream readies the streaming state. It must come before the client is
// created: kgo can call onAssigned inside NewClient.
func (w *worker) startStream(ctx context.Context) {
	w.ctx, w.cancel = context.WithCancel(ctx)
	w.parts = map[topicPart]*part{}
	w.draining = map[topicPart]map[*part]struct{}{}
	w.kick = make(chan struct{}, 1)
	w.callCtx, w.callCancel = context.WithCancel(context.WithoutCancel(ctx))
	w.unknown, w.noResult = map[string]bool{}, map[string]bool{}
	w.recreated, w.checking = map[string]bool{}, map[string]bool{}
}

// fail records the first error that stops a streaming Run and cancels it.
func (w *worker) fail(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failLocked(err)
}

func (w *worker) failLocked(err error) {
	if w.firstErr == nil {
		w.firstErr = err
	}
	w.cancel()
}

func (w *worker) failure() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.firstErr
}

// pollStream is the streaming poller, on Run's goroutine, until the ctx ends.
func (w *worker) pollStream() {
	for w.ctx.Err() == nil {
		fetches := w.cl.PollRecords(w.ctx, maxPollRecords)
		if fetches.IsClientClosed() || w.ctx.Err() != nil {
			return
		}
		w.logFetchErrors(fetches)
		w.suspectRecreated(fetches)
		// Admit before AllowRebalance, so no callback runs between a poll
		// returning and its records being registered.
		full := w.admit(fetches)
		w.cl.AllowRebalance()
		w.fireWindowFull(full)
	}
}

// admit registers one poll's records: in their partition's window while it has
// room, held beyond that. It pauses the fetch of each partition left full and
// returns the ones it just paused. Records of a recreated topic are dropped.
func (w *worker) admit(fetches kgo.Fetches) (full []WindowFullEvent) {
	now := time.Now()
	ids, mixed := partitionIDs(fetches)
	byPart := byPartition(fetches)
	var changed []topicPart
	defer func() { // after the unlock below
		if len(byPart) > w.cfg.MaxConcurrency && !w.warned {
			w.warned = true
			w.cfg.Logger.Warn("offsetkeeper: Config.MaxConcurrency is below the partitions of one poll", "max_concurrency", w.cfg.MaxConcurrency, "partitions", len(byPart))
		}
		for _, tp := range changed {
			w.cfg.Logger.Warn("offsetkeeper: fetched another topic id; the partition is not consumed until it is assigned again",
				"topic", tp.topic, "partition", tp.partition)
		}
	}()
	w.mu.Lock()
	defer w.mu.Unlock()
	for tp, recs := range byPart {
		if w.recreated[tp.topic] {
			continue // buffered before the topic was stopped
		}
		p := w.parts[tp]
		if p == nil {
			// Committing past it later would skip it, so stop.
			w.failLocked(fmt.Errorf("offsetkeeper: %s/%d offset %d: polled from a partition this member does not own", tp.topic, tp.partition, recs[0].Offset))
			return full
		}
		if mixed[tp] || !w.identify(p, ids[tp]) {
			w.lose(p)
			w.cl.PauseFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
			changed = append(changed, tp)
			continue
		}
		for _, r := range recs {
			it := &item{rec: r, admitted: now}
			if len(p.held) == 0 && len(p.window) < w.path.window {
				w.enqueue(p, it)
			} else {
				p.held = append(p.held, it)
			}
		}
		// A paused partition is not polled again, so held is at most one poll.
		if !p.paused && (len(p.held) > 0 || len(p.window) >= w.path.window) {
			p.paused = true
			w.cl.PauseFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
			full = append(full, WindowFullEvent{Topic: tp.topic, Partition: tp.partition, Limit: w.path.window})
		}
	}
	return full
}

func (w *worker) fireWindowFull(full []WindowFullEvent) {
	for _, e := range full {
		runHookWaited(w, "OnWindowFull", w.cfg.Hooks.OnWindowFull, e)
	}
}

// runHookWaited runs a hook on a goroutine of its own and waits for it, for a
// caller that must survive a runtime.Goexit in it (Run's goroutine, a kgo
// callback). The Goexit stops Run before the caller carries on.
func runHookWaited[E any](w *worker, name string, f func(E), e E) {
	if f == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		returned := false
		defer func() {
			defer close(done)
			if !returned {
				w.fail(fmt.Errorf("offsetkeeper: hook %s did not return (runtime.Goexit)", name))
			}
		}()
		safeHook(w, name, f, e)
		returned = true
	}()
	<-done
}

// enqueue appends it to p's window and its key's lane. mu is held.
func (w *worker) enqueue(p *part, it *item) {
	p.window = append(p.window, it)
	k := laneKey{key: string(it.rec.Key), isNil: it.rec.Key == nil}
	l := p.lanes[k]
	if l == nil {
		l = &lane{}
		p.lanes[k] = l
	}
	l.q = append(l.q, it)
	w.dispatch(p, k, l)
}

// dispatch gives lane l of p a goroutine, unless it has one or may not run. mu
// is held.
func (w *worker) dispatch(p *part, k laneKey, l *lane) {
	if p.ready && !l.running && !w.closing && w.ctx.Err() == nil {
		l.running = true
		w.wg.Go(func() { w.runStreamLane(p, k, l) })
	}
}

// popCommitted drops the first k records of p, which a commit covered, moves
// held records into the room and resumes the fetch once the held ones are gone
// and at most half the window is in use. mu is held.
func (w *worker) popCommitted(p *part, k int) {
	if w.parts[p.tp] != p {
		return
	}
	p.window = slices.Delete(p.window, 0, k)
	n := min(len(p.held), w.path.window-len(p.window))
	for _, it := range p.held[:n] {
		w.enqueue(p, it)
	}
	if p.held = slices.Delete(p.held, 0, n); len(p.held) == 0 {
		p.held = nil
	}
	if p.paused && p.held == nil && len(p.window) <= w.path.window/2 {
		p.paused = false
		w.cl.ResumeFetchPartitions(map[string][]int32{p.tp.topic: {p.tp.partition}})
	}
}

// teardown ends p's era: it is no longer current and nothing more of it starts.
// While records of it still run, it stays in the partition's draining set until
// they return or DrainTimeout abandons them; an era that runs nothing never
// enters it. mu is held.
func (w *worker) teardown(p *part) {
	delete(w.parts, p.tp)
	p.dead = true
	close(p.ended)
	p.uncommitted = len(p.window)
	p.left = len(p.window) + len(p.held)
	for _, it := range p.window {
		if it.done {
			p.left--
		}
	}
	if p.active == 0 {
		close(p.idle)
		p.cancel()
		return
	}
	if w.draining[p.tp] == nil {
		w.draining[p.tp] = map[*part]struct{}{}
	}
	w.draining[p.tp][p] = struct{}{}
	if w.closing {
		return // shutdown waits for it, under its one deadline
	}
	// Read here, not in the goroutine: the budget runs from the teardown.
	deadline := time.Now().Add(w.path.drain)
	w.wg.Go(func() { w.awaitDrain(p, deadline) })
}

// lose ends an era this member no longer owns. mu is held.
func (w *worker) lose(p *part) {
	w.teardown(p)
	drop(p)
}

// drop takes a dead era out of any commit: its later results are dropped, its
// handlers cancelled and its queued, held and settled records released. mu is
// held.
func drop(p *part) {
	p.sealed, p.lost = true, true
	p.cancel()
	release(p)
}

// release frees a dead era's queued, held and settled records. mu is held.
func release(p *part) {
	for _, l := range p.lanes {
		l.q = nil
	}
	p.window, p.held, p.lanes = nil, nil, nil
}

// awaitDrain waits for a dead era's running records until deadline,
// DrainTimeout after its teardown, then abandons them.
func (w *worker) awaitDrain(p *part, deadline time.Time) {
	if w.drainEntry != nil {
		w.drainEntry()
	}
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case <-p.idle:
	case <-t.C:
		w.abandonEra(p)
	}
}

// abandonEra stops waiting for the records a dead era still runs. It alone closes
// p.abandon, and does nothing for an era already left.
func (w *worker) abandonEra(p *part) {
	w.mu.Lock()
	if isClosed(p.idle) {
		w.mu.Unlock()
		return
	}
	p.stuck = p.active
	stuck := p.stuck
	close(p.abandon) // before leave: the next era starts only after it
	w.leave(p)
	w.mu.Unlock()
	w.cfg.Logger.Error("offsetkeeper: abandoned handlers still running after DrainTimeout; they keep their records and slots until they return",
		"topic", p.tp.topic, "partition", p.tp.partition, "count", stuck, "drain_timeout", w.path.drain)
}

// leave takes p, which is idle or abandoned, out of the draining set and cancels
// its ctx; the last one out lets the current era start, so no goroutine waits for
// the set to empty. mu is held.
func (w *worker) leave(p *part) {
	set := w.draining[p.tp]
	if _, ok := set[p]; !ok {
		return
	}
	delete(set, p)
	close(p.idle)
	p.cancel()
	if len(set) > 0 {
		return
	}
	delete(w.draining, p.tp)
	if cur := w.parts[p.tp]; cur != nil {
		cur.ready = true
		for k, l := range cur.lanes {
			w.dispatch(cur, k, l)
		}
	}
}

// runStreamLane settles one key's records in offset order until none is queued,
// the era ends or one cannot be settled.
func (w *worker) runStreamLane(p *part, k laneKey, l *lane) {
	var cur *item
	returned := false
	defer func() {
		if !returned { // runtime.Goexit in OnSettled or a log sink
			w.fail(goexitError(cur.rec))
		}
	}()
	for cur = w.next(p, k, l); cur != nil && w.runRecord(p, cur); cur = w.next(p, k, l) {
	}
	returned = true
}

// next pops the lane's next record. It returns nil, and retires the lane, when
// there is none or none may start.
func (w *worker) next(p *part, k laneKey, l *lane) *item {
	w.mu.Lock()
	defer w.mu.Unlock()
	if p.dead || w.closing || w.ctx.Err() != nil || len(l.q) == 0 {
		l.running = false
		if len(l.q) == 0 {
			delete(p.lanes, k)
		}
		return nil
	}
	it := l.q[0]
	l.q = slices.Delete(l.q, 0, 1)
	p.active++
	return it
}

// outcome is what settling one record came to.
type outcome struct {
	attempts         int
	dead, ok, goexit bool
	err              error
	late             error // why an unsettled record failed when cancellation kept it from stopping Run
}

// runRecord settles it in a child goroutine and publishes the result if its era
// still takes results. It reports whether the lane may go on.
func (w *worker) runRecord(p *part, it *item) bool {
	// The child works on a copy: a late or abandoned one never touches the ledger.
	own := &item{rec: it.rec, admitted: it.admitted, ended: p.ended}
	res := make(chan outcome, 1)
	go w.settleChild(p, own, res)
	var o outcome
	select {
	case o = <-res:
	case <-p.abandon:
		w.mu.Lock() // the child sends under mu, so its result is in res or never will be
		select {
		case o = <-res: // it returned just before the abandonment
		default: // the child sees the abandonment and logs for itself
		}
		w.mu.Unlock()
		w.logLate(own, o) // a zero outcome logs nothing
		return false
	}
	w.mu.Lock()
	p.active--
	takes := !p.sealed && !isClosed(p.abandon)
	switch {
	case !takes:
	case o.goexit: // before leave below: no later era starts after a fatal outcome
		w.failLocked(goexitError(own.rec))
	case o.err != nil:
		w.failLocked(o.err)
	case o.ok:
		it.done, it.settledAt, it.lastErr = true, own.settledAt, own.lastErr
		if p.dead {
			p.drained++
			p.left--
		}
	}
	if p.dead && p.active == 0 {
		w.leave(p)
	}
	w.mu.Unlock()
	if w.published != nil {
		w.published()
	}
	switch {
	case !takes:
		w.logLate(own, o)
	case o.ok:
		if o.dead {
			w.logDeadLettered(own.rec, o.attempts)
		}
		w.wake()
		w.reportSettled(own, o.attempts, o.dead)
		return true
	}
	return false
}

// settleChild runs the whole settle of one record: attempts, backoffs and the
// DLQ produce. Nothing waits for it once its era is abandoned.
func (w *worker) settleChild(p *part, own *item, res chan<- outcome) {
	var o outcome
	returned := false
	defer func() {
		o.goexit = !returned
		w.mu.Lock()
		abandoned := isClosed(p.abandon)
		if !abandoned {
			res <- o // buffered: never blocks
		}
		w.mu.Unlock()
		if abandoned {
			w.logLate(own, o)
		}
	}()
	o.attempts, o.dead, o.ok, o.err = w.resolve(p.ctx, own)
	if !o.ok && o.err == nil && !isCancel(own.lastErr) {
		o.late = own.lastErr
	}
	own.settledAt = time.Now()
	returned = true
}

// logLate reports a failure in an era that takes no more results. The record is
// redelivered, so Run goes on.
func (w *worker) logLate(it *item, o outcome) {
	err := o.err
	if o.goexit {
		err = goexitError(it.rec)
	}
	if err == nil {
		err = o.late
	}
	if err != nil {
		w.cfg.Logger.Error("offsetkeeper: failure after the partition was lost or the handler abandoned",
			"topic", it.rec.Topic, "partition", it.rec.Partition, "offset", it.rec.Offset, "err", err)
	}
}

// isCancel reports whether err is just a context ending.
func isCancel(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
