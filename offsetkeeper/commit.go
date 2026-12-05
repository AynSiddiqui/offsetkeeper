package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Streaming ByKey commits raw OffsetCommit requests that carry the member and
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
			cs = append(cs, claim{p: p, topicID: p.topicID, epoch: p.window[k-1].rec.LeaderEpoch, ev: commitEvent(p.window, k, nil)})
		}
	}
	return cs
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
		w.inflight++
		w.wg.Go(func() {
			resp, err := req.RequestWith(w.callCtx, w.cl)
			w.mu.Lock()
			w.inflight--
			w.mu.Unlock()
			out <- reply{route, resp, err}
			// A late reply changes nothing else: it frees the committer. A timely
			// one must not kick, or a failure is retried before commitRetry.
			if !time.Now().Before(until) {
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
	t := time.NewTimer(time.Until(until))
	defer t.Stop()
wait:
	for range cap(out) {
		select {
		case r := <-out:
			got[r.route] = r
		case <-t.C:
			break wait
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range cs {
		c := &cs[i]
		c.ev.Err = verdict(*c, got[c.route()])
		if w.parts[c.p.tp] != c.p {
			continue
		}
		c.ev.InFlight = len(c.p.window) - c.ev.Records
		if c.ev.Err == nil {
			w.popCommitted(c.p, c.ev.Records)
		}
	}
}

// verdict is what r says about c: nil only for an explicit code 0. A response
// names its topics by id when the request did, else by name.
func verdict(c claim, r reply) error {
	if r.err != nil {
		return r.err
	}
	for _, t := range r.resp.Topics {
		if t.TopicID != noID && t.TopicID != c.topicID || t.TopicID == noID && t.Topic != c.ev.Topic {
			continue
		}
		for _, p := range t.Partitions {
			if p.Partition == c.ev.Partition {
				return kerr.ErrorForCode(p.ErrorCode)
			}
		}
	}
	return errors.New("the commit response has no result for the partition")
}

// ownershipMoved reports whether the broker refused a commit because the group
// has moved on: the records are handled again, nothing else is lost.
func ownershipMoved(err error) bool {
	return errors.Is(err, kerr.IllegalGeneration) || errors.Is(err, kerr.UnknownMemberID) ||
		errors.Is(err, kerr.FencedInstanceID) || errors.Is(err, kerr.RebalanceInProgress)
}

// transient reports whether a background commit that failed with err is tried
// again: anything but a broker error that retrying cannot mend.
func transient(err error) bool {
	var ke *kerr.Error
	return !errors.As(err, &ke) || ke.Retriable || ownershipMoved(err)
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
// one per commitFloor, and one per commitRetry while a prefix stays uncommitted.
// It ends with the Run's ctx.
func (w *worker) commitLoop() {
	retry := time.NewTimer(commitRetry)
	retry.Stop()
	var last time.Time
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-w.kick:
		case <-retry.C:
		}
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(commitFloor - time.Since(last)):
		}
		last = time.Now()
		if w.commitBackground() {
			retry.Reset(commitRetry)
		}
	}
}

// commitBackground makes one background attempt, unless the Run is closing, an
// earlier request is still outstanding or the gate is shut. It reports whether a
// settled prefix is left.
func (w *worker) commitBackground() (again bool) {
	w.commitMu.Lock()
	w.mu.Lock()
	var cs []claim
	var out <-chan reply
	until := time.Now().Add(commitTimeout)
	if member, gen, ok := w.gate(false); ok && !w.closing && w.inflight == 0 {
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
		case !transient(err):
			w.fail(commitError(c))
		case errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID):
			w.mu.Lock()
			seen := w.unknown[c.ev.Topic]
			w.unknown[c.ev.Topic] = true
			w.mu.Unlock()
			if !seen {
				w.cfg.Logger.Warn("offsetkeeper: commit for an unknown topic, will retry", "topic", c.ev.Topic, "err", err)
			}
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

func (w *worker) fireCommit(cs []claim) {
	for _, c := range cs {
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
// whether or not a background request is still outstanding, and drops their
// later results. A refusal because ownership moved is only logged: the records
// are handled again. It returns any other failure.
func (w *worker) commitFinal(parts []*part) error {
	w.commitMu.Lock()
	w.mu.Lock()
	until := time.Now().Add(commitTimeout)
	if w.closing && w.commitDeadline.Before(until) {
		until = w.commitDeadline
	}
	cs := claimsOf(parts)
	for _, p := range parts {
		p.sealed = true
	}
	member, gen, ok := w.gate(true)
	late := !time.Now().Before(until)
	var out <-chan reply
	if ok && !late {
		out = w.send(w.requests(cs, member, gen), until)
	}
	w.mu.Unlock()
	if len(cs) == 0 || !ok || late {
		w.commitMu.Unlock()
		switch {
		case len(cs) == 0:
		case !ok:
			w.cfg.Logger.Warn("offsetkeeper: final commit not sent, the group membership moved; records will be handled again", "partitions", len(cs))
		default:
			return errors.New("offsetkeeper: commit: no time left before the shutdown deadline")
		}
		return nil
	}
	w.apply(cs, out, until)
	w.commitMu.Unlock()
	var errs []error
	for _, c := range cs {
		switch err := c.ev.Err; {
		case err == nil:
		case ownershipMoved(err):
			w.cfg.Logger.Warn("offsetkeeper: final commit refused, ownership moved; records will be handled again",
				"topic", c.ev.Topic, "partition", c.ev.Partition, "offset", c.ev.Offset, "err", err)
		default:
			errs = append(errs, commitError(c))
		}
	}
	w.fireCommit(cs)
	return errors.Join(errs...)
}
