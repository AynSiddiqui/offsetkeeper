package offsetkeeper

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// ErrLogReset matches, with [errors.Is], every error [Run] returns because a
// partition's log and the group's committed offset no longer fit: the log was
// truncated or diverged, or the offset is above its end (docs/CONTRACT.md,
// guarantees 19 and 24). Do not restart Run on it unattended. Once the log has
// grown past the offset nothing shows the damage any more, and the records written
// below the offset meanwhile are skipped: reset the group's offset first.
var ErrLogReset = errors.New("the log was truncated or diverged")

// checkpointTimeout bounds the check of the group's offsets against the log ends,
// which every partition newly assigned to Run waits for.
const checkpointTimeout = 5 * time.Second

// onOffsetsFetched stops Run if the group's offset for a partition it was just
// assigned is above the log end. kgo would often resume where
// kgo.ConsumeResetOffset says, with no error, and once the log outgrew the offset a
// restart would skip the records below it. An offset with a leader epoch is no
// exception: kgo checks that only if the broker supports it, knows the epoch, and
// the caller does not seek. kgo has assigned nothing to read yet.
// A failed check still returns nil: Run ends by itself, and an error here would
// cost the partitions it already owns their final commit.
func (w *worker) onOffsetsFetched(ctx context.Context, cl *kgo.Client, resp *kmsg.OffsetFetchResponse) error {
	if cl != w.owner.Load() {
		return nil // a client built from ours with Client.Opts
	}
	w.sessions.Add(1)
	if adjust, _ := cl.OptValue(kgo.AdjustFetchOffsetsFn).(func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error)); adjust != nil {
		return nil // it may keep the offsets elsewhere and ignore the group's
	}
	saved := map[topicPart]int64{}
	for _, g := range resp.Groups {
		for _, t := range g.Topics {
			for _, p := range t.Partitions {
				if p.ErrorCode == 0 && p.Offset > 0 {
					saved[topicPart{t.Topic, p.Partition}] = p.Offset
				}
			}
		}
	}
	w.mu.Lock() // a recreated topic is not read until Run restarts
	maps.DeleteFunc(saved, func(tp topicPart, _ int64) bool { return w.recreated[tp.topic] })
	w.mu.Unlock()
	above := aboveEnd(ctx, cl, saved)
	if ctx.Err() != nil {
		// The session ended first. The error makes kgo fetch these offsets, and so
		// check them, again before it reads the partitions.
		return ctx.Err()
	}
	w.failResets(above)
	return nil
}

// endCheck decides which of the offsets in saved are above their log's end, from
// what the partitions' leaders answer. Each partition is judged by itself:
//
//   - An end at or past the offset clears it for good, whatever came before or
//     comes after: a leader that just took over can tell less than the log holds.
//   - A lower end counts against it until then, however late it comes. Neither
//     refusals nor silence disprove it, and reading on could skip records.
//   - Three answers settle it, and it is not asked about again. An end is an answer,
//     and so is a refusal for good.
//   - Nothing else is an answer: no reply, a reply without the partition, or an error
//     a retry can end, as during an election.
//
// When all are settled or the time is up, a low end that nothing cleared is an
// error, and every other partition is read, checked or not.
type endCheck struct {
	saved   map[topicPart]int64
	cleared map[topicPart]bool
	low     map[topicPart]int64 // the last low end, cleared or not
	answers map[topicPart]int
}

func newEndCheck(saved map[topicPart]int64) *endCheck {
	return &endCheck{saved: saved, cleared: map[topicPart]bool{}, low: map[topicPart]int64{}, answers: map[topicPart]int{}}
}

// judge takes one leader's reply: the end of each partition it answered for, -1
// for a refusal.
func (c *endCheck) judge(ends map[topicPart]int64) {
	for tp, end := range ends {
		c.answers[tp]++
		switch {
		case end >= c.saved[tp]:
			c.cleared[tp] = true
		case end >= 0:
			c.low[tp] = end
		}
	}
}

func (c *endCheck) settled(tp topicPart) bool { return c.cleared[tp] || c.answers[tp] >= 3 }

func (c *endCheck) errs() (errs []error) {
	for _, tp := range slices.SortedFunc(maps.Keys(c.low), func(a, b topicPart) int {
		return cmp.Or(cmp.Compare(a.topic, b.topic), cmp.Compare(a.partition, b.partition))
	}) {
		if !c.cleared[tp] {
			errs = append(errs, fmt.Errorf("offsetkeeper: %s/%d: the group's committed offset %d is above the log end %d (%w, or the offset was never right); reset the group's offset, then restart Run", tp.topic, tp.partition, c.saved[tp], c.low[tp], ErrLogReset))
		}
	}
	return errs
}

// aboveEnd returns an error for each offset in saved that is above its partition's
// log end, as endCheck decides within checkpointTimeout. Each leader has one request
// open at a time, for all its unsettled partitions, and its reply counts at once: a
// slow leader costs the partitions of the others nothing.
func aboveEnd(ctx context.Context, cl *kgo.Client, saved map[topicPart]int64) []error {
	if len(saved) == 0 { // as at nearly every poll
		return nil
	}
	limit, cancel := context.WithTimeout(ctx, checkpointTimeout)
	defer cancel()
	check, leaders := newEndCheck(saved), map[topicPart]int32{}
	next := map[int32]time.Time{} // when a leader may be asked again
	// A request runs on its own goroutine, and what it returns runs here.
	replies, open := make(chan func()), 0
	send := func(request func() func()) {
		open++
		go func() { replies <- request() }()
	}
	// Not kgo's own refresh: a broker that does not answer would block that for long.
	lookUp := func(maxAge time.Duration) {
		send(func() func() {
			found, err := leadersOf(limit, cl, saved, maxAge)
			return func() {
				if err == nil {
					leaders = found
				}
			}
		})
	}
	lookUp(0) // kgo's cache will do
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for ticks := 0; limit.Err() == nil; {
		done, ask := true, map[int32][]topicPart{}
		for tp := range saved {
			if check.settled(tp) {
				continue
			}
			done = false
			if leader, ok := leaders[tp]; ok && time.Now().After(next[leader]) {
				ask[leader] = append(ask[leader], tp)
			}
		}
		if done {
			break
		}
		for leader, of := range ask {
			next[leader] = time.Now().Add(checkpointTimeout) // not before it replied
			send(func() func() {
				ends := logEnds(limit, cl, leader, of)
				return func() {
					check.judge(ends)
					next[leader] = time.Now().Add(200 * time.Millisecond)
				}
			})
		}
		select {
		case reply := <-replies:
			open--
			reply()
		case <-tick.C:
			// What is still unsettled may have another leader by now. The broker that
			// was asked last may not answer: another one is, each second.
			if ticks++; ticks%10 == 1 {
				lookUp(time.Nanosecond)
			}
		case <-limit.Done():
		}
	}
	cancel()
	for ; open > 0; open-- { // they return now, and one may still have an answer
		(<-replies)()
	}
	return check.errs()
}

// leadersOf returns the leader of each partition in saved that has one, from metadata
// at most maxAge old, or kgo.MetadataMinAge for 0.
func leadersOf(ctx context.Context, cl *kgo.Client, saved map[topicPart]int64, maxAge time.Duration) (map[topicPart]int32, error) {
	req, asked := kmsg.NewPtrMetadataRequest(), map[string]bool{}
	for tp := range saved {
		if !asked[tp.topic] {
			asked[tp.topic] = true
			t := kmsg.NewMetadataRequestTopic()
			t.Topic = kmsg.StringPtr(tp.topic)
			req.Topics = append(req.Topics, t)
		}
	}
	resp, err := cl.RequestCachedMetadata(ctx, req, maxAge)
	if err != nil {
		return nil, err
	}
	leaders := map[topicPart]int32{}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if t.Topic != nil && p.ErrorCode == 0 && p.Leader >= 0 {
				leaders[topicPart{*t.Topic, p.Partition}] = p.Leader
			}
		}
	}
	return leaders, nil
}

// logEnds asks leader for the high watermark of each partition in of. A partition is
// -1 if it refused for good, and absent without an answer, see endCheck. A failed
// request is no answer for any of them: aboveEnd does the retries, since kgo's would
// drop what the reply says of the other partitions.
func logEnds(ctx context.Context, cl *kgo.Client, leader int32, of []topicPart) map[topicPart]int64 {
	byTopic := map[string][]kmsg.ListOffsetsRequestTopicPartition{}
	for _, tp := range of {
		p := kmsg.NewListOffsetsRequestTopicPartition()
		p.Partition, p.Timestamp = tp.partition, -1 // latest
		byTopic[tp.topic] = append(byTopic[tp.topic], p)
	}
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1 // a consumer
	for topic, ps := range byTopic {
		t := kmsg.NewListOffsetsRequestTopic()
		t.Topic, t.Partitions = topic, ps
		req.Topics = append(req.Topics, t)
	}
	kresp, err := cl.Broker(int(leader)).Request(ctx, req)
	resp, ok := kresp.(*kmsg.ListOffsetsResponse)
	if err != nil || !ok {
		return nil
	}
	ends := map[topicPart]int64{}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			end := p.Offset
			if len(p.OldStyleOffsets) > 0 { // v0
				end = p.OldStyleOffsets[0]
			}
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				if kerr.IsRetriable(err) {
					continue
				}
				end = -1
			}
			ends[topicPart{t.Topic, p.Partition}] = end
		}
	}
	return ends
}

// checkResumed is the check of onOffsetsFetched for what that one did not see: a
// ClientOpts kgo.OnOffsetsFetched replaces it, and an ask can go unanswered. A poll
// that starts reading a partition below the group's offset, under a high watermark
// below it too, may have resumed from an offset the log does not reach. The
// watermark only says whom to ask about: a follower's lags. The check sees nothing
// of a partition that returns no record, nor of a log that already outgrew the
// offset.
// mixed names the partitions of a changed topic id.
func (w *worker) checkResumed(fetches kgo.Fetches, mixed map[topicPart]bool) {
	offsets := sync.OnceValue(w.cl.CommittedOffsets) // copies a map: 59us for 1000 partitions
	saved := map[topicPart]int64{}
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		tp := topicPart{p.Topic, p.Partition}
		if len(p.Records) == 0 || mixed[tp] || !w.mayResume(tp) {
			return
		}
		at := offsets()[p.Topic][p.Partition].Offset
		if p.Records[0].Offset < p.HighWatermark && p.HighWatermark < at { // an unknown watermark is below any record
			saved[tp] = at
		}
	})
	above := aboveEnd(w.ctx, w.cl, saved)
	if w.ctx.Err() == nil { // else the poll's records are dropped, and the check says nothing
		w.failResets(above)
	}
}

// mayResume reports whether a poll's records of tp may be the first after kgo
// chose an offset for it. Where the consumer streams that is an era's first poll:
// sealResets sees a later one go back. The batch paths keep no eras.
func (w *worker) mayResume(tp topicPart) bool {
	if !w.path.on {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.parts[tp]
	return p != nil && p.prev == 0 && !w.recreated[tp.topic]
}

// dataLosses returns every data-loss notice in err: one error can join several.
// Each names its own partition, which a group error around it does not.
func dataLosses(err error) (found []*kgo.ErrDataLoss) {
	switch e := err.(type) { //nolint:errorlint // this walks the chain itself
	case *kgo.ErrDataLoss:
		return []*kgo.ErrDataLoss{e}
	case interface{ Unwrap() []error }:
		for _, err := range e.Unwrap() {
			found = append(found, dataLosses(err)...)
		}
	case interface{ Unwrap() error }:
		return dataLosses(e.Unwrap())
	}
	return found
}

// failResets records log resets that stop Run and logs each once.
func (w *worker) failResets(errs []error) {
	var added []error
	w.mu.Lock()
	for _, err := range errs {
		n := len(w.resets)
		if w.resets = appendDistinct(w.resets, err); len(w.resets) > n {
			added = append(added, err)
		}
	}
	if len(errs) > 0 {
		w.cancel()
	}
	w.mu.Unlock()
	for _, err := range added {
		w.cfg.Logger.Error("offsetkeeper: log reset", "err", err)
	}
}
