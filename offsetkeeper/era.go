package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Streaming: each owned partition has one current era (part) holding its
// ledger of records, one goroutine per lane with records queued, and for
// each record a child goroutine that settles it. A lane is a key of ByKey and
// the one constant lane of ByPartition.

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

	window  []*item // the ledger: admitted, not yet committed, in offset order
	held    []*item // polled beyond a full window
	lanes   map[laneKey]*lane
	paused  bool
	next    int64 // offset+1 of the last record received, admitted or held; 0 for a fresh era
	prev    int64 // next, before the last poll that brought records; 0 until then
	bytes   int   // key and value bytes of the window and the held
	settled int   // done records in the window, for the commit at half of it
	head    int   // the leading settled run of the window, in records
	headB   int   // and in key and value bytes, for the commit at half the byte bound

	committed int64 // the offset the group committed for this era; 0 until its first commit
	confirmed bool  // this era has a confirmed commit, a pin at offset 0 included

	warnedSkip int64 // the log start this ownership last warned about; 0 for none
	unread     error // the oversized batch that ends it, see failUnread; nil for none

	// holdLast is the time of the partition's last held dead-letter Warn: at
	// most one per 10s while a dead letter is held. w.mu guards it.
	holdLast time.Time

	// probeLast and probeSuppressed rate-limit the held-try outage Warn like
	// holdLast limits the dead-letter one: at most one per 10s per ownership,
	// counting the tries suppressed between two lines. The two are kept apart:
	// neither silences the other. w.mu guards them.
	probeLast       time.Time
	probeSuppressed int

	topicID [16]byte // its records' topic id, zero while it commits by name

	// pin is set while the group's checkpoint does not reach the first record in
	// the window and nothing received before it is uncommitted: commits then carry
	// its offset, and no lane starts until the broker confirms that commit.
	pin bool
	// skips is worker.pinsStale: a commit then carries the offset of the next
	// record received, see commitRecord.
	skips bool

	ready  bool // no older era of the partition still runs: lanes may start
	dead   bool // torn down: nothing more starts
	sealed bool // lost, or its final commit was read: later results are dropped
	lost   bool // OnDrain reports it as lost
	reset  bool // sealed by a log reset, no final commit read yet: a loss still counts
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

// holdLogAt reports whether p's held dead letter may Warn now: at most once per
// 10s. w.mu is held.
func (p *part) holdLogAt(now time.Time) bool {
	if p.holdLast.IsZero() || now.Sub(p.holdLast) >= 10*time.Second {
		p.holdLast = now
		return true
	}
	return false
}

// probeLogAt reports whether p's held-try outage Warn may go now, and how many
// held tries to count as suppressed with it: at most one per 10s, like
// holdLogAt for the dead letter but kept apart from it. w.mu is held.
func (p *part) probeLogAt(now time.Time) (bool, int) {
	if p.probeLast.IsZero() || now.Sub(p.probeLast) >= 10*time.Second {
		p.probeLast = now
		n := p.probeSuppressed
		p.probeSuppressed = 0
		return true, n
	}
	p.probeSuppressed++
	return false, 0
}

// startStream readies the streaming state. It must come before the client is
// created: kgo can call onAssigned inside NewClient.
func (w *worker) startStream(ctx context.Context) {
	// Both contexts are built before the lock: context.WithCancel and
	// WithoutCancel read the parent ctx (Done, Value), and a caller ctx whose
	// methods run caller code may call Snapshot, which waits on this same mu.
	// Under mu only the publication stays: Run claims its Progress before this
	// runs, and a Snapshot may already read w.parts.
	//
	// stream comes from base, not from the caller's ctx: w.cancel runs under
	// mu (failLocked, sealResets), and cancelling a direct child of the
	// caller's ctx makes Go run the caller's Done and Value there. Cancelling
	// stream stops at base; stopStream cancels base outside any lock.
	base, baseCancel := context.WithCancel(ctx)
	stream, streamCancel := context.WithCancel(base)
	call, callCancel := context.WithCancel(context.WithoutCancel(ctx))
	w.mu.Lock()
	w.ctx, w.cancel = stream, streamCancel
	w.baseCancel = baseCancel
	w.parts = map[topicPart]*part{}
	w.draining = map[topicPart]map[*part]struct{}{}
	w.kick = make(chan struct{}, 1)
	w.callCtx, w.callCancel = call, callCancel
	w.unknown, w.noResult = map[string]bool{}, map[string]bool{}
	w.recreated, w.checking = map[string]bool{}, map[string]bool{}
	w.mu.Unlock()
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
	return errors.Join(w.errsLocked()...)
}

// joinFailures joins to err the recorded failures it does not have yet.
func (w *worker) joinFailures(err error) error {
	w.mu.Lock()
	failures := w.errsLocked()
	w.mu.Unlock()
	for _, e := range failures { // outside mu: errors.Is can call a handler error's own Is
		if e != nil && !errors.Is(err, e) {
			err = errors.Join(err, e)
		}
	}
	return err
}

// errsLocked is the first processing error, then every log reset: a reset must
// reach the caller whatever failed first.
func (w *worker) errsLocked() []error {
	return append([]error{w.firstErr}, w.resets...)
}

// pollStream is the streaming poller, on Run's goroutine, until the ctx ends.
func (w *worker) pollStream() {
	for w.ctx.Err() == nil {
		fetches := w.cl.PollRecords(w.ctx, maxPollRecords)
		if fetches.IsClientClosed() {
			return
		}
		// Even a poll the ctx ended in is admitted, for the resets it may report.
		// Admit before AllowRebalance, so no callback runs between a poll
		// returning and its records being registered.
		full := w.admit(fetches)
		w.cl.AllowRebalance()
		w.firePollErrors()
		w.fireWindowFull(full)
	}
}

// admit registers one poll's records: in their partition's window while it has
// room, held beyond that. It pauses the fetch of each partition left full and
// returns the ones it just paused. Records of a recreated topic are dropped.
// Once Run is ending it admits none, but still tears down a changed topic id.
func (w *worker) admit(fetches kgo.Fetches) (full []WindowFullEvent) {
	over := w.ctx.Err() != nil
	ids, mixed, fatal := w.sealResets(fetches) // first: see there
	w.logFetchErrors(fetches, over, fatal)
	w.warnSkips(fetches, mixed)
	if !over {
		w.suspectRecreated(fetches)
		w.checkResumed(fetches, mixed)
		if err := w.pollErr(fetches); err != nil {
			w.fail(err)
		}
	}
	now := time.Now()
	unread := unreadable(fetches) // before the lock: a fetch error's Unwrap can be caller code
	byPart := byPartition(fetches)
	unpinned := w.unpinned(byPart) // before the lock: it reads the client
	var changed []topicPart
	defer func() { // after the unlock below
		if w.sem != nil && len(byPart) > w.cfg.MaxConcurrency && !w.warned {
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
	done := w.ctx.Err() != nil
	for tp, err := range unread {
		// Kept also when this very poll ended Run: kgo reports the batch only once.
		if p := w.parts[tp]; p != nil && p.unread == nil && !over {
			p.unread = err
			w.wg.Go(func() { w.failUnread(p) })
		}
	}
	for tp, recs := range byPart {
		if w.recreated[tp.topic] {
			continue // buffered before the topic was stopped
		}
		p := w.parts[tp]
		if p == nil {
			if done {
				continue
			}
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
		if done { // sealing a partition ends Run too, so this drops its records
			continue
		}
		p.skips = w.pinsStale
		if p.prev == 0 && unpinned[tp] || p.skips && p.prev > 0 && p.prev < recs[0].Offset {
			// The era's first records, or a gap after the last ones: no checkpoint
			// reaches recs[0]. With an empty window its pin comes before any handler;
			// else the commit that settles the window carries it, see claimsOf.
			p.pin = p.pin || len(p.window) == 0
			if p.pin { // its handlers wait for it: skip the commit floor
				select {
				case w.urgent <- struct{}{}:
				default:
				}
			}
			w.wake()
		}
		for _, r := range recs {
			it := &item{rec: r, admitted: now}
			p.bytes += len(r.Key) + len(r.Value)
			if len(p.held) == 0 && len(p.window) < w.path.window {
				w.enqueue(p, it)
			} else {
				p.held = append(p.held, it)
			}
		}
		// A paused partition is not polled again, so held is at most one poll. The
		// byte bound keeps window x record size x partitions off the heap; at
		// PartitionWindowBytes 0 it bounds a ByPartition Run alone, a ByKey window
		// counting records.
		if !p.paused && (len(p.held) > 0 || len(p.window) >= w.path.window || w.path.bytes > 0 && p.bytes >= w.path.bytes) {
			p.paused = true
			w.cl.PauseFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
			full = append(full, WindowFullEvent{Topic: tp.topic, Partition: tp.partition, Limit: w.path.window})
		}
	}
	return full
}

// sealResets is the first thing done with a poll: the lock it takes is the
// cutoff for new commit claims. A *kgo.ErrDataLoss for an era that holds
// uncommitted records, or one that resets backward, and then any record
// below the next offset expected, mean the log was truncated or diverged: a
// commit past the cursor could skip replaced records. It seals that era, so
// nothing of it commits any more, and fails Run. A backward notice for a
// partition with no era fails Run too. Offset gaps are legal. It returns the
// poll's partitionIDs and the notices it logged as fatal.
func (w *worker) sealResets(fetches kgo.Fetches) (ids map[topicPart][16]byte, mixed map[topicPart]bool, fatal map[*kgo.ErrDataLoss]bool) {
	fatal = map[*kgo.ErrDataLoss]bool{}
	var failed []error
	defer func() { // after the unlock below
		for _, err := range failed {
			w.cfg.Logger.Error("offsetkeeper: log reset", "err", err)
		}
	}()
	// The notices are collected before the lock: errors.AsType walks a fetch
	// error's chain, and a kgo.Dialer error's Unwrap is caller code that may
	// call Snapshot, which waits on this same mu. Every notice is kept, in
	// order: two can read the same partition and differ
	// (TestDistinctNoticesBothKept), and the map keeps the last one per
	// partition, as before.
	var ordered []*kgo.ErrDataLoss
	notices := map[topicPart]*kgo.ErrDataLoss{}
	fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
		for _, dl := range dataLosses(fp.Err) {
			ordered = append(ordered, dl)
			notices[topicPart{dl.Topic, dl.Partition}] = dl
		}
	})
	w.mu.Lock()
	defer w.mu.Unlock()
	ids, mixed = partitionIDs(fetches)
	fail := func(err error) {
		n := len(w.resets)
		if w.resets = appendDistinct(w.resets, err); len(w.resets) > n {
			failed = append(failed, err)
		}
		if dl, ok := errors.AsType[*kgo.ErrDataLoss](err); ok {
			fatal[dl] = true
		}
		w.cancel()
	}
	seal := func(p *part, err error) {
		p.sealed, p.reset = true, true
		fail(err)
	}
	// Every notice first, against the ledger as it was before this poll: kgo
	// returns them after the records.
	for _, dl := range ordered {
		tp := topicPart{dl.Topic, dl.Partition}
		p := w.parts[tp]
		if w.recreated[tp.topic] {
			continue
		}
		if p == nil {
			// Not owned any more: a commit made while it was may sit past replaced
			// records, and its next owner may see no notice.
			if dl.ResetTo < dl.ConsumedTo {
				fail(resetError(dl))
			}
			continue
		}
		// ConsumedTo too: a fresh era has received nothing, and kgo may find its
		// committed offset beyond the log's end.
		if len(p.window)+len(p.held) > 0 || dl.ResetTo < max(p.next, dl.ConsumedTo) {
			seal(p, resetError(dl))
		}
	}
	polled := map[*part]bool{} // a poll may return a partition in several chunks
	fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
		tp := topicPart{fp.Topic, fp.Partition}
		p := w.parts[tp]
		if p == nil || p.sealed || w.recreated[tp.topic] {
			return
		}
		// admit tears this one down: another topic, not a reset (guarantee 17).
		if mixed[tp] || p.topicID != noID && ids[tp] != noID && ids[tp] != p.topicID {
			return
		}
		if len(fp.Records) > 0 && !polled[p] {
			polled[p] = true
			p.prev = p.next // warnSkips compares with the offsets already received
		}
		for _, r := range fp.Records {
			if r.Offset < p.next {
				err := fmt.Errorf("offsetkeeper: %s/%d offset %d: not above %d, the last offset received (%w); reconcile the group's committed offsets, then restart Run", tp.topic, tp.partition, r.Offset, p.next-1, ErrLogReset)
				if dl := notices[tp]; dl != nil {
					err = fmt.Errorf("%w: %w", err, dl)
				}
				seal(p, err)
				return
			}
			p.next = r.Offset + 1
		}
	})
	return ids, mixed, fatal
}

// resetError is what Run returns for a notice that stops it.
func resetError(dl *kgo.ErrDataLoss) error {
	return fmt.Errorf("offsetkeeper: %s/%d: %w (consumed to %d, reset to %d); reconcile the group's committed offsets, then restart Run: %w", dl.Topic, dl.Partition, ErrLogReset, dl.ConsumedTo, dl.ResetTo, dl)
}

// appendDistinct appends err unless errs has it: a notice is the same one only by
// pointer (two can read the same and differ), an error without one by its text.
func appendDistinct(errs []error, err error) []error {
	dl, typed := errors.AsType[*kgo.ErrDataLoss](err)
	if slices.ContainsFunc(errs, func(e error) bool {
		if typed {
			return errors.Is(e, dl)
		}
		return e.Error() == err.Error()
	}) {
		return errs
	}
	return append(errs, err)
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

// enqueue appends it to p's window and its lane's queue. mu is held.
func (w *worker) enqueue(p *part, it *item) {
	p.window = append(p.window, it)
	// One constant lane per partition for ByPartition: its records settle one
	// at a time in offset order. ByKey names a lane by the record's key.
	k := laneKey{}
	if w.cfg.Ordering == ByKey {
		k = laneKey{key: string(it.rec.Key), isNil: it.rec.Key == nil}
	}
	l := p.lanes[k]
	if l == nil {
		l = &lane{}
		p.lanes[k] = l
	}
	l.q = append(l.q, it)
	w.dispatch(p, k, l)
}

// dispatch gives lane l of p a goroutine, unless it has one or may not run. A
// pending pin gates every lane of its partition: nothing starts before the
// broker confirms the offset of the first record received. mu is held.
func (w *worker) dispatch(p *part, k laneKey, l *lane) {
	if p.ready && !p.pin && !l.running && !w.closing && w.ctx.Err() == nil {
		l.running = true
		w.wg.Go(func() { w.runStreamLane(p, k, l) })
	}
}

// advance grows p's leading settled run over what has settled. mu is held.
func (p *part) advance() {
	for ; p.head < len(p.window) && p.window[p.head].done; p.head++ {
		p.headB += len(p.window[p.head].rec.Key) + len(p.window[p.head].rec.Value)
	}
}

// halfBytes is the settled bytes at the head that signal urgent; 0: no byte bound.
func (w *worker) halfBytes() int {
	if w.path.bytes == 0 {
		return 0
	}
	return max(1, w.path.bytes/2)
}

// popCommitted drops the first k records of p, which a commit covered, moves
// held records into the room, resumes the fetch once the held ones are gone
// and at most half the window is in use, and signals urgent again for a
// settled half of the leading settled run the pop leaves in place. mu is held.
func (w *worker) popCommitted(p *part, k int) {
	if w.parts[p.tp] != p {
		return
	}
	for i, it := range p.window[:k] {
		p.bytes -= len(it.rec.Key) + len(it.rec.Value)
		if i < p.head {
			p.headB -= len(it.rec.Key) + len(it.rec.Value)
		}
	}
	p.window = slices.Delete(p.window, 0, k)
	p.settled -= k
	p.head = max(0, p.head-k)
	n := min(len(p.held), w.path.window-len(p.window))
	for _, it := range p.held[:n] {
		w.enqueue(p, it)
	}
	if p.held = slices.Delete(p.held, 0, n); len(p.held) == 0 {
		p.held = nil
	}
	if p.paused && p.held == nil && len(p.window) <= w.path.window/2 && (w.path.bytes == 0 || p.bytes <= w.path.bytes/2) {
		p.paused = false
		w.cl.ResumeFetchPartitions(map[string][]int32{p.tp.topic: {p.tp.partition}})
	}
	// A commit covers the prefix its claims read, and settles that landed while
	// the request was in flight stay settled past the pop: runRecord signals
	// urgent once per crossing, so nothing signals again for those, and they
	// would wait out the floor. Signal urgent for a settled half the pop leaves
	// in place, so the next attempt commits it at once — but only for the
	// leading settled run: records settled behind an unsettled head cannot be
	// committed until that head settles, and signalling for them would have
	// the committer spin on the gap (the default ByKey with one slow key).
	// With large records the window holds too few of them for the record count
	// to cross at all. The byte bound counts the same leading run in bytes
	// (p.headB), so both orderings take one path here.
	if half := w.halfBytes(); p.head >= max(1, w.path.window/2) || half > 0 && p.headB >= half {
		select {
		case w.urgent <- struct{}{}:
		default:
		}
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
	if p.dead || p.pin || w.closing || w.ctx.Err() != nil || len(l.q) == 0 {
		l.running = false
		if len(l.q) == 0 {
			delete(p.lanes, k)
		}
		return nil
	}
	it := l.q[0]
	l.q = slices.Delete(l.q, 0, 1)
	p.active++
	if w.cfg.Progress != nil {
		// The phase cell [Progress.Snapshot] reads, created here: this is where
		// the item is handed to its lane's goroutine, under the existing mu.
		it.phase = new(uint32)
	}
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
	own := &item{rec: it.rec, admitted: it.admitted, ended: p.ended, phase: it.phase, part: p}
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
		// Sealed by a log reset, or abandoned: the record's last attempt must not
		// outlive the stop as handling. The child has returned, so nothing else
		// writes the cell.
		markStopped(it)
	case o.goexit: // before leave below: no later era starts after a fatal outcome
		w.failLocked(goexitError(own.rec))
		markStopped(it)
	case o.err != nil:
		w.failLocked(o.err)
		markStopped(it)
	case o.ok:
		before := p.headB
		it.done, it.settledAt, it.lastErr = true, own.settledAt, own.lastErr
		// Once per crossing, so a failing commit is not hammered: the window is
		// freed by commits, and the floor of an attempt in flight would otherwise
		// cap a partition at about window/10 records per second.
		p.settled++
		p.advance()
		// Half the byte bound counts too: a partition paused on bytes holds fewer
		// than half a window of records and would wait out the floor each time.
		if half := w.halfBytes(); p.settled == max(1, w.path.window/2) || half > 0 && before < half && p.headB >= half {
			select {
			case w.urgent <- struct{}{}:
			default:
			}
		}
		if p.dead {
			p.drained++
			p.left--
		}
	default:
		// takes, not ok, no error: the era ended — a cancel, a revoke or a loss.
		// Mark it stopped so the snapshot does not keep the phase of its last try.
		markStopped(it)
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
	if !o.ok && o.err == nil && !isCancel(own.lastErr) && !isUnavailable(own.lastErr) {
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

// markStopped says the lane stopped: the record and everything behind it wait
// for the shutdown or redelivery that follows. mu is held; the child that
// settled the record has returned, so nothing else writes the cell.
func markStopped(it *item) {
	if it.phase != nil {
		atomic.StoreUint32(it.phase, phaseStopped)
	}
}

// isCancel reports whether err is just a context ending.
func isCancel(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
