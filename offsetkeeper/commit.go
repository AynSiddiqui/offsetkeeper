package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Streaming commits raw OffsetCommit requests that carry the member and
// generation read together with the prefix, so the broker refuses one that a
// rebalance has overtaken. commitMu is held from that read until the result is
// applied, or until the local wait for it ends.

const (
	// commitFloor spaces background commit attempts.
	commitFloor = 100 * time.Millisecond
	// commitRetry re-arms the committer while a prefix stays uncommitted.
	commitRetry = time.Second
)

// errNoReply is the outcome of a commit whose local wait ended first.
var errNoReply = fmt.Errorf("no reply in time, so it may still be applied: %w", context.DeadlineExceeded)

// errNoResult is the outcome of a claim the response does not mention.
var errNoResult = errors.New("the commit response has no result for the partition")

// errOffsetCommitV0 is the outcome of a commit the broker handled at v0. Another
// attempt would be the same, so it is not transient.
var errOffsetCommitV0 = errors.New("the broker handled OffsetCommit at v0, which carries no member or generation")

// claim is the settled prefix of one part, as one commit attempt sends it. ev is
// what OnCommit gets, with the outcome in ev.Err.
type claim struct {
	p       *part
	topicID [16]byte
	epoch   int32
	ev      CommitEvent
}

// route is 0 with a topic id and 1 without: kgo sends a whole request by name,
// at v9, if any id in it is zero, so the two go in requests of their own.
func (c claim) route() int {
	if c.topicID == noID {
		return 1
	}
	return 0
}

// claimsOf reads the settled prefix of each part that still takes results. mu is
// held.
func claimsOf(parts []*part) (cs []claim) {
	for _, p := range parts {
		if k := prefixLen(p.window); k > 0 && !p.sealed {
			at := commitRecord(p.window, p.held, k, p.skips)
			c := claim{p: p, topicID: p.topicID, epoch: at.LeaderEpoch, ev: commitEvent(p.window, k, nil)}
			c.ev.Offset = at.Offset + 1
			cs = append(cs, c)
		} else if !p.sealed && len(p.window) > 0 && (p.pin || p.skips && p.confirmed && p.committed < p.window[0].rec.Offset) {
			// The pin: the group's checkpoint, if any, does not reach the first
			// record received that is not settled, so commit its offset. It settles
			// no record: Records stays 0.
			r := p.window[0].rec
			cs = append(cs, claim{p: p, topicID: p.topicID, epoch: r.LeaderEpoch, ev: CommitEvent{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset}})
		}
	}
	return cs
}

// commitRecord returns the record a commit of items[:k], k > 0, goes one past: the
// last of them, or under a reset that can skip the offset just before the next
// record received, in items or held. Run never receives the offsets between the
// two (transaction markers, aborted, compacted or deleted records), and once the
// log start passes a checkpoint there, the next start skips that record.
func commitRecord(items, held []*item, k int, skips bool) *kgo.Record {
	last, rest := items[k-1].rec, items[k:]
	if len(rest) == 0 {
		rest = held
	}
	if !skips || len(rest) == 0 || rest[0].rec.Offset == last.Offset+1 {
		return last
	}
	return before(rest[0].rec)
}

// before returns a record to commit r's own offset by, as a commit goes one past
// the record it is given. It keeps r's leader epoch: the one before a gap can end
// inside it, and the next start would then take the checkpoint for data loss.
func before(r *kgo.Record) *kgo.Record {
	return &kgo.Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset - 1, LeaderEpoch: r.LeaderEpoch}
}

// current returns the current era of every owned partition. mu is held.
func (w *worker) current() []*part { return slices.Collect(maps.Values(w.parts)) }

// gate returns the member and generation to commit under, and whether this
// member may commit: it must be the one last assigned, and for a background
// commit still in that generation, so none carries a generation whose
// revocations are not processed yet. mu is held.
func (w *worker) gate(final bool) (member string, gen int32, ok bool) {
	member, gen = w.cl.GroupMetadata()
	return member, gen, member != "" && member == w.ackMember && (final || gen == w.ackGen)
}

// requests builds the commit of cs, one request per route.
func (w *worker) requests(cs []claim, member string, gen int32) (reqs [2]*kmsg.OffsetCommitRequest) {
	var instance *string
	if v := w.cl.OptValues(kgo.InstanceID); len(v) == 2 && v[1] == true {
		id, _ := v[0].(string)
		instance = &id
	}
	for _, c := range cs {
		r := reqs[c.route()]
		if r == nil {
			r = kmsg.NewPtrOffsetCommitRequest()
			r.Group, r.MemberID, r.Generation, r.InstanceID = w.cfg.Group, member, gen, instance
			reqs[c.route()] = r
		}
		i := slices.IndexFunc(r.Topics, func(t kmsg.OffsetCommitRequestTopic) bool { return t.Topic == c.ev.Topic && t.TopicID == c.topicID })
		if i < 0 {
			t := kmsg.NewOffsetCommitRequestTopic()
			t.Topic, t.TopicID = c.ev.Topic, c.topicID
			i, r.Topics = len(r.Topics), append(r.Topics, t)
		}
		p := kmsg.NewOffsetCommitRequestTopicPartition()
		p.Partition, p.Offset, p.LeaderEpoch = c.ev.Partition, c.ev.Offset, c.epoch
		r.Topics[i].Partitions = append(r.Topics[i].Partitions, p)
	}
	return reqs
}

type reply struct {
	route int
	resp  *kmsg.OffsetCommitResponse
	err   error
	at    time.Time // when it arrived
}

// send starts reqs, each on a goroutine of its own that outlives a caller that
// stops waiting at until; their ctx ends only when Run exits. The channel has
// room for every reply. mu is held.
func (w *worker) send(reqs [2]*kmsg.OffsetCommitRequest, until time.Time) <-chan reply {
	n := 0
	for _, r := range reqs {
		if r != nil {
			n++
		}
	}
	out := make(chan reply, n)
	for route, req := range reqs {
		if req == nil {
			continue
		}
		w.inflight.Add(1)
		w.wg.Go(func() {
			resp, err := req.RequestWith(w.callCtx, w.cl)
			at := time.Now()
			// No lock between arrival and post, or a reply that arrived in time
			// could miss the waiter's last look.
			w.inflight.Add(-1)
			out <- reply{route, resp, err, at}
			// A late reply changes nothing else: it frees the committer. A timely
			// one must not kick, or a failure is retried before commitRetry.
			if !at.Before(until) {
				w.wake()
			}
		})
	}
	return out
}

// apply waits until until for the replies on out, records each claim's outcome
// in its event and pops what the broker confirmed. commitMu is held.
func (w *worker) apply(cs []claim, out <-chan reply, until time.Time) {
	if len(cs) == 0 {
		return
	}
	got := [2]reply{{err: errNoReply}, {err: errNoReply}}
	// A reply counts only if it arrived before until, however the select below
	// ordered it against the timer.
	take := func(r reply) {
		if r.at.Before(until) {
			got[r.route] = r
		}
	}
	t := time.NewTimer(time.Until(until))
	defer t.Stop()
wait:
	for range cap(out) {
		select {
		case r := <-out:
			take(r)
		case <-t.C:
			break wait
		}
	}
	for len(out) > 0 {
		take(<-out)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range cs {
		c := &cs[i]
		c.ev.Err = verdict(*c, got[c.route()])
		if c.ev.Err == nil {
			w.proven.Store(true) // this Run has confirmed a commit: its config worked
		}
		current := w.parts[c.p.tp] == c.p
		if current && c.ev.Err == nil {
			// The raw OffsetCommit this path sends updates no kgo cache, so the
			// era keeps the committed offset for the skip warning to compare the
			// log start against.
			if c.ev.Offset > c.p.committed {
				c.p.committed = c.ev.Offset
			}
			// A confirmed commit confirms this era even at offset 0, which no
			// settled prefix can reach: a pin confirmed at offset 0 (guarantee 1).
			c.p.confirmed = true
			if c.ev.Records == 0 {
				// A pin settles no record and pops nothing: its confirmation only
				// opens the partition's dispatch gate. A reply for an old era is not
				// current and never reaches here.
				c.p.pin = false
				for k, l := range c.p.lanes {
					w.dispatch(c.p, k, l)
				}
			} else {
				w.popCommitted(c.p, c.ev.Records)
			}
		}
		// What the window holds now. Nothing pops a detached era's, and its
		// records may be released already.
		c.ev.InFlight = len(c.p.window)
		if !current {
			c.ev.InFlight = c.p.uncommitted
			if c.ev.Err == nil {
				c.ev.InFlight -= c.ev.Records
			}
		}
	}
}

// verdict is what r says about c: nil only for an explicit code 0. A response
// names its topics by id when the request did, else by name. A response may
// repeat a partition, so any nonzero code among its results for the partition
// is the verdict, even one after a code 0; a fatal code among them wins over
// any other error, and any other error wins over a membership code, in either
// order.
func verdict(c claim, r reply) error {
	if r.err != nil {
		return r.err
	}
	if r.resp.Version < 1 { // v0 has no member or generation: nothing fenced it
		return errOffsetCommitV0
	}
	var found bool
	var worst error
	for _, t := range r.resp.Topics {
		if t.TopicID != noID && t.TopicID != c.topicID || t.TopicID == noID && t.Topic != c.ev.Topic {
			continue
		}
		for _, p := range t.Partitions {
			if p.Partition == c.ev.Partition {
				found = true
				e := kerr.ErrorForCode(p.ErrorCode)
				if e == nil {
					continue
				}
				if worst == nil || verdictRank(e) > verdictRank(worst) {
					worst = e
				}
			}
		}
	}
	if !found {
		return errNoResult
	}
	return worst
}

// fatalCode reports whether a broker code stops Run whatever else the response
// says: not retriable, and not one saying ownership moved, which a retry or the
// next owner mends.
func fatalCode(e error) bool { return !transient(e, false) }

// verdictRank orders repeated results for one partition for the verdict: a
// fatal code first, then any other error, then a membership code, which a
// retry or the next owner mends.
func verdictRank(e error) int {
	switch {
	case fatalCode(e):
		return 2
	case ownershipMoved(e):
		return 0
	default:
		return 1
	}
}

// ownershipMoved reports whether the broker refused a commit because the group
// has moved on: the records are left to the next owner, which may skip them
// with no checkpoint and a log-end reset; nothing else is lost.
func ownershipMoved(err error) bool {
	return errors.Is(err, kerr.IllegalGeneration) || errors.Is(err, kerr.UnknownMemberID) ||
		errors.Is(err, kerr.FencedInstanceID) || errors.Is(err, kerr.RebalanceInProgress)
}

// transient reports whether a background commit that failed with err is tried
// again: a retriable broker error or one saying ownership moved, a response that
// confirms nothing, a failed dial, or a request kgo too would retry. Anything
// else, such as a protocol or configuration error, would fail the same way each
// time.
//
// proven says this Run has confirmed a commit already, so its broker addresses,
// TLS and SASL worked at least once. Then an EOF on a connection's first read
// is a broker that died mid-connection rather than a misconfiguration, and is
// retried like the other transient connection errors; before any commit, kgo's
// own verdict decides (kgo.IsRetryableBrokerErr, which kgo.AlwaysRetryEOF
// changes) and an EOF usually stops Run, as documented. A name that does not
// resolve is fatal under the same rule: before a commit it is a configuration
// problem, but once one worked the resolver failing is an outage, so it is
// retried. Permission denied and a fatal code the broker reports stay fatal
// either way: they are configuration problems no amount of retrying mends,
// unlike a broker killed mid-connection.
func transient(err error, proven bool) bool {
	var ke *kerr.Error
	if errors.As(err, &ke) {
		return ke.Retriable || ownershipMoved(err)
	}
	// A first-read EOF first: it may wrap a dial error, and before a commit is
	// proven kgo's policy for it decides — it retries an EOF once any broker of
	// this client has answered and for at most a minute per broker, which
	// kgo.AlwaysRetryEOF extends to every case — not the dial rule below.
	var first *kgo.ErrFirstReadEOF
	if errors.As(err, &first) {
		if proven {
			return true
		}
		return kgo.IsRetryableBrokerErr(err)
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		// A failed dial is an outage, except what kgo's unexported
		// isPermanentDialErr calls permanent. IsRetryableBrokerErr is no guide:
		// it leaves most dial errors to its callers.
		var dns *net.DNSError
		permanent := !proven && errors.As(err, &dns) && dns.IsNotFound || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM)
		return !permanent
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.Is(err, errNoResult) || kgo.IsRetryableBrokerErr(err)
}

func commitError(c claim) error {
	return fmt.Errorf("offsetkeeper: commit: %s/%d offset %d: %w", c.ev.Topic, c.ev.Partition, c.ev.Offset, c.ev.Err)
}

// wake tells the committer there may be something to commit.
func (w *worker) wake() {
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// commitLoop is the committer goroutine: a background attempt per wake, at most
// one per commitFloor and one per commitRetry while a prefix stays uncommitted,
// and at once when w.urgent says a window just reached half full of settled
// records, or that a partition's handlers wait for a pin: at the first record of
// an ownership, or after a gap that nothing uncommitted precedes. It ends with
// the Run's ctx.
func (w *worker) commitLoop() {
	retry := time.NewTimer(commitRetry)
	retry.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-w.kick:
		case <-retry.C:
		}
		w.mu.Lock()
		floor := commitFloor - time.Since(w.launched)
		w.mu.Unlock()
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(floor):
		case <-w.urgent:
		}
		if w.commitBackground() {
			retry.Reset(commitRetry)
		}
	}
}

// commitBackground makes one background attempt, unless the Run is cancelled or
// closing, an earlier request is still outstanding or the gate is shut. It reports whether a
// settled prefix is left.
func (w *worker) commitBackground() (again bool) {
	w.commitMu.Lock()
	w.mu.Lock()
	w.launched = time.Now() // not before the wait for commitMu: the floor runs from here
	var cs []claim
	var out <-chan reply
	until := time.Now().Add(commitTimeout)
	if member, gen, ok := w.gate(false); ok && !w.closing && w.ctx.Err() == nil && w.inflight.Load() == 0 {
		cs = claimsOf(w.current())
		out = w.send(w.requests(cs, member, gen), until)
	}
	w.mu.Unlock()
	w.apply(cs, out, until)
	w.mu.Lock()
	again = len(claimsOf(w.current())) > 0
	w.mu.Unlock()
	w.commitMu.Unlock()
	w.report(cs)
	return again
}

// report logs and publishes a background attempt's outcomes. An error that
// retrying cannot mend stops Run.
func (w *worker) report(cs []claim) {
	var failed []claim
	for _, c := range cs {
		switch err := c.ev.Err; {
		case err == nil:
		case !transient(err, w.proven.Load()):
			w.fail(commitError(c))
		case errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID):
			w.warnOnce(w.unknown, "offsetkeeper: commit for an unknown topic, will retry", c)
		case errors.Is(err, errNoResult):
			w.warnOnce(w.noResult, "offsetkeeper: commit response has no result for a partition, will retry", c)
		default:
			failed = append(failed, c)
		}
	}
	if len(failed) > 0 {
		c := failed[0]
		w.cfg.Logger.Warn("offsetkeeper: commit failed, will retry", "partitions", len(failed),
			"topic", c.ev.Topic, "partition", c.ev.Partition, "offset", c.ev.Offset, "err", c.ev.Err)
	}
	w.fireCommit(cs)
}

// warnOnce logs msg for c's topic unless seen already holds it.
func (w *worker) warnOnce(seen map[string]bool, msg string, c claim) {
	w.mu.Lock()
	done := seen[c.ev.Topic]
	seen[c.ev.Topic] = true
	w.mu.Unlock()
	if !done {
		w.cfg.Logger.Warn(msg, "topic", c.ev.Topic, "err", c.ev.Err)
	}
}

func (w *worker) fireCommit(cs []claim) {
	for _, c := range cs {
		if c.ev.Records == 0 {
			continue // a pin settles nothing and fires no OnCommit
		}
		runHookWaited(w, "OnCommit", w.cfg.Hooks.OnCommit, c.ev)
	}
}

// beginClose starts a shutdown, once: from here no background commit and no
// record starts, and every final commit ends by one deadline. It returns the
// drain deadline.
func (w *worker) beginClose() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closing {
		w.closing = true
		w.drainDeadline = time.Now().Add(w.path.drain)
		w.commitDeadline = w.drainDeadline.Add(2 * commitTimeout)
	}
	return w.drainDeadline
}

// commitFinal commits the settled prefixes of parts for a revoke or a shutdown,
// whether or not a background request is still outstanding, drops their later
// results and releases their records before it waits. A refusal because
// ownership moved is only logged: the records are left to the next owner, which
// may skip them with no checkpoint and a log-end reset. It returns any other
// failure.
func (w *worker) commitFinal(parts []*part) error {
	w.commitMu.Lock()
	w.mu.Lock()
	until := time.Now().Add(commitTimeout)
	if w.closing && w.commitDeadline.Before(until) {
		until = w.commitDeadline
	}
	cs := claimsOf(parts)
	// A topic confirmed recreated gets no further commit, even for an era the
	// caller took out of both maps before that.
	cs = slices.DeleteFunc(cs, func(c claim) bool { return w.recreated[c.p.tp.topic] })
	for _, p := range parts {
		p.sealed, p.reset = true, false
		if p.dead { // a current era still admits
			release(p) // the claims hold all the wait needs
		}
	}
	if len(cs) == 0 {
		// Not even gate: a revoke can run before w.cl is set, but not with a claim.
		w.mu.Unlock()
		w.commitMu.Unlock()
		return nil
	}
	member, gen, ok := w.gate(true)
	late := !time.Now().Before(until)
	var out <-chan reply
	if ok && !late {
		out = w.send(w.requests(cs, member, gen), until)
	}
	w.mu.Unlock()
	if !ok || late {
		w.commitMu.Unlock()
		if !ok {
			w.cfg.Logger.Warn("offsetkeeper: final commit not sent, the group membership moved; records are left to the next owner, which may skip them with no checkpoint and a log-end reset", "partitions", len(cs))
			return nil
		}
		return errors.New("offsetkeeper: commit: no time left before the shutdown deadline")
	}
	w.apply(cs, out, until)
	w.commitMu.Unlock()
	var errs []error
	for _, c := range cs {
		switch err := c.ev.Err; {
		case err == nil:
		case ownershipMoved(err):
			w.cfg.Logger.Warn("offsetkeeper: final commit refused, ownership moved; records are left to the next owner, which may skip them with no checkpoint and a log-end reset",
				"topic", c.ev.Topic, "partition", c.ev.Partition, "offset", c.ev.Offset, "err", err)
		default:
			errs = append(errs, commitError(c))
		}
	}
	w.fireCommit(cs)
	return errors.Join(errs...)
}
