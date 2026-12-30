package offsetkeeper

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The group callbacks of a streaming client. They can run inside kgo.NewClient, so
// they use their cl argument, never w.cl. Off the streaming path each does nothing
// but call awaitOffsets. While one runs, kgo lets no poll return.

// awaitOffsets keeps w.unfetched, on every path: the partitions this member was
// assigned and has no offsets for yet. A cooperative session that ends before they
// came leaves them to the next one, whose join then reports nothing new. A join that
// leaves none open is a session that works. assigned is false for partitions taken.
// If ClientOpts hides some of those from us, one entry stands for whatever is open,
// until the offsets come or OnGroupManageError tells that all is lost.
func (w *worker) awaitOffsets(cl *kgo.Client, partitions map[string][]int32, assigned bool) {
	if cl != w.owner.Load() {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for topic, ns := range partitions {
		for _, n := range ns {
			switch tp := (topicPart{topic, n}); {
			case !assigned:
				delete(w.unfetched, tp)
			case w.unseen:
				w.unfetched[topicPart{}] = true
			default:
				w.unfetched[tp] = true
			}
		}
	}
	if assigned && len(w.unfetched) == 0 {
		w.works(cl)
	}
}

// works notes that the group session cl is in works. mu is held.
func (w *worker) works(cl *kgo.Client) {
	_, gen := cl.GroupMetadata()
	w.worked = groupSession{w.worked.n + 1, gen}
}

// onAssigned starts a new era for each partition and opens the commit gate for
// this generation: kgo calls it after every join, also with nothing new. It
// never waits: an era whose partition still has an older one running only queues
// until that one is done. A closing Run takes no new partition.
func (w *worker) onAssigned(ctx context.Context, cl *kgo.Client, assigned map[string][]int32) {
	if w.asked(ctx) {
		return
	}
	w.awaitOffsets(cl, assigned, true)
	if !w.streams(cl) || w.parts == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closing {
		return
	}
	w.resume(cl, assigned) // a pause outlives the era that set it
	for topic, partitions := range assigned {
		for _, n := range partitions {
			tp := topicPart{topic, n}
			if w.parts[tp] != nil {
				w.failLocked(fmt.Errorf("offsetkeeper: %s/%d assigned while already owned", topic, n))
				continue
			}
			p := &part{tp: tp, lanes: map[laneKey]*lane{}, ready: len(w.draining[tp]) == 0,
				ended: make(chan struct{}), idle: make(chan struct{}), abandon: make(chan struct{})}
			p.ctx, p.cancel = context.WithCancel(w.ctx)
			w.parts[tp] = p
		}
	}
	w.ackMember, w.ackGen = cl.GroupMetadata()
	w.wake()
}

// onRevoked drains the revoked partitions, commits their settled prefixes and
// lets them go, within DrainTimeout plus two commit waits. kgo rejoins only once
// it returns, so no other member has them before that commit. A member id that
// changed since the assignment means they were lost.
func (w *worker) onRevoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	if w.asked(ctx) {
		return
	}
	w.awaitOffsets(cl, revoked, false)
	// The empty revoke ends every group session.
	if !w.streams(cl) || w.parts == nil || len(revoked) == 0 {
		return
	}
	w.cbMu.Lock()
	defer w.cbMu.Unlock()
	start := time.Now()
	member, _ := cl.GroupMetadata()
	w.mu.Lock()
	if member != w.ackMember {
		w.mu.Unlock()
		w.forfeit(cl, revoked, false) // the next assignment replaces the ack
		return
	}
	deadline := start.Add(w.path.drain)
	if w.closing && w.drainDeadline.Before(deadline) {
		deadline = w.drainDeadline
	}
	parts := w.takeLocked(revoked)
	w.mu.Unlock()
	w.drain(parts, deadline)
	if err := w.commitFinal(parts); err != nil {
		w.finalFailed(err)
	}
	w.letGo(cl, revoked)
	w.reportDrain(DrainReasonRevoked, parts, start)
}

// takeLocked tears down the current eras of partitions, to be drained and then
// committed. Their held records are never admitted; the final commit reads the
// first one's offset. mu is held.
func (w *worker) takeLocked(partitions map[string][]int32) (parts []*part) {
	for topic, ns := range partitions {
		for _, n := range ns {
			if p := w.parts[topicPart{topic, n}]; p != nil {
				w.teardown(p)
				parts = append(parts, p)
			}
		}
	}
	w.taken = parts
	return parts
}

// letGo lifts the pauses of committed eras. They are all sealed now, so a loss
// has nothing left to reach in w.taken, and keeping it would pin them until the
// next revoke.
func (w *worker) letGo(cl *kgo.Client, partitions map[string][]int32) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.taken = nil
	w.resume(cl, partitions)
}

// drain waits for the dead eras parts until deadline. Their handler contexts are
// cancelled a grace before it, and at it what still runs is abandoned.
func (w *worker) drain(parts []*part, deadline time.Time) {
	grace := time.NewTimer(time.Until(deadline.Add(-w.path.grace)))
	defer grace.Stop()
	last := time.NewTimer(time.Until(deadline))
	defer last.Stop()
	for _, p := range parts {
		for !isClosed(p.idle) {
			select {
			case <-p.idle:
			case <-grace.C:
				for _, q := range parts {
					q.cancel()
				}
			case <-last.C:
				for _, q := range parts {
					w.abandonEra(q)
				}
			}
		}
	}
}

// finalFailed records a final commit failure. A closing Run returns every one
// after its first processing error. An open Run stops on a fatal cause; a
// failure whose every cause an outage caused is only logged, and the records
// are left to the next owner, which may skip them (docs/CONTRACT.md, Not
// promised). Each cause of the joined failure is judged on its own: one fatal
// code stops a Run even when a neighbour's is transient.
func (w *worker) finalFailed(err error) {
	// The causes are classified before the lock: transient walks the error's
	// chain with errors.As, and the commit error can be the caller's own, whose
	// Unwrap or Is runs caller code that may call Snapshot, which waits on this
	// same mu. Only the verdicts below need the lock.
	causes := []error{err}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		causes = j.Unwrap()
	}
	var failed bool
	var warns []error
	for _, e := range causes {
		if !transient(e, w.proven.Load()) {
			failed = true
		} else {
			warns = append(warns, e)
		}
	}
	w.mu.Lock()
	if w.closing {
		w.finalErrs = append(w.finalErrs, err)
		w.mu.Unlock()
		return
	}
	if failed {
		w.failLocked(err)
	}
	w.mu.Unlock()
	for _, e := range warns {
		w.cfg.Logger.Warn("offsetkeeper: final commit failed, the records are left to the next owner", "err", e)
	}
}

// onLost ends the eras of partitions this member no longer owns, committing
// nothing, and shuts the commit gate until the next assignment.
func (w *worker) onLost(ctx context.Context, cl *kgo.Client, lost map[string][]int32) {
	if w.asked(ctx) {
		return
	}
	w.awaitOffsets(cl, lost, false)
	if !w.streams(cl) || w.parts == nil {
		return
	}
	w.forfeit(cl, lost, true)
}

// forfeit is a loss. It waits for nothing, so no record of a lost partition
// starts after it: a commit in hand finds its eras gone. It also takes the eras a
// revoke or a shutdown is still draining. OnDrain reports them all once their
// running records have returned or been abandoned.
func (w *worker) forfeit(cl *kgo.Client, partitions map[string][]int32, clearAck bool) {
	start := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	var gone []*part
	for topic, ns := range partitions {
		for _, n := range ns {
			if p := w.parts[topicPart{topic, n}]; p != nil {
				w.lose(p)
				gone = append(gone, p)
			}
		}
	}
	for _, p := range w.taken {
		if (!p.sealed || p.reset) && !p.lost && slices.Contains(partitions[p.tp.topic], p.tp.partition) {
			drop(p)
			p.drained = 0 // a loss drains nothing
			gone = append(gone, p)
		}
	}
	if clearAck {
		w.ackMember, w.ackGen = "", 0
	}
	w.resume(cl, partitions)
	switch {
	case len(gone) == 0:
	case w.closing: // no goroutine may start now
		w.lostParts = append(w.lostParts, gone...)
	default:
		w.wg.Go(func() {
			for _, p := range gone {
				<-p.idle
			}
			w.reportDrain(DrainReasonLost, gone, start)
		})
	}
}

// resume lets partitions be fetched again, except those of a recreated topic,
// which it pauses: they are not handled until Run restarts. mu is held.
func (w *worker) resume(cl *kgo.Client, partitions map[string][]int32) {
	resumed, paused := map[string][]int32{}, map[string][]int32{}
	for topic, ns := range partitions {
		if w.recreated[topic] {
			paused[topic] = ns
		} else {
			resumed[topic] = ns
		}
	}
	cl.ResumeFetchPartitions(resumed)
	cl.PauseFetchPartitions(paused)
}

// reportDrain fires OnDrain, once per topic, for the drained eras parts. A lost
// one is reported only as lost.
func (w *worker) reportDrain(reason string, parts []*part, start time.Time) {
	took := time.Since(start)
	events := map[string]DrainEvent{}
	w.mu.Lock()
	for _, p := range parts {
		if p.lost && reason != DrainReasonLost {
			continue
		}
		e := events[p.tp.topic]
		e.Reason, e.Topic, e.Took = reason, p.tp.topic, took
		e.Partitions = append(e.Partitions, p.tp.partition)
		e.Drained += p.drained
		e.Cancelled += p.left
		e.Stuck += p.stuck
		events[p.tp.topic] = e
	}
	w.mu.Unlock()
	for _, topic := range slices.Sorted(maps.Keys(events)) {
		slices.Sort(events[topic].Partitions)
		runHookWaited(w, "OnDrain", w.cfg.Hooks.OnDrain, events[topic])
	}
}
