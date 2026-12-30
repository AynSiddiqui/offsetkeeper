package offsetkeeper

import (
	"cmp"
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
// the caller does not seek. kgo has assigned nothing to read yet, and nothing looks
// at these offsets later.
// A failed check still returns nil: Run ends by itself, and an error here would
// cost the partitions it already owns their final commit.
func (w *worker) onOffsetsFetched(ctx context.Context, cl *kgo.Client, resp *kmsg.OffsetFetchResponse) error {
	if cl != w.owner.Load() {
		return nil // a client built from ours with Client.Opts
	}
	w.sessions.Add(1)
	saved := map[topicPart]int64{}
	// A caller's function may keep the offsets elsewhere and ignore the group's.
	if adjust, _ := cl.OptValue(kgo.AdjustFetchOffsetsFn).(func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error)); adjust == nil {
		for _, g := range resp.Groups {
			for _, t := range g.Topics {
				for _, p := range t.Partitions {
					if p.ErrorCode == 0 && p.Offset > 0 {
						saved[topicPart{t.Topic, p.Partition}] = p.Offset
					}
				}
			}
		}
	}
	w.mu.Lock() // a recreated topic is not read until Run restarts
	maps.DeleteFunc(saved, func(tp topicPart, _ int64) bool { return w.recreated[tp.topic] })
	w.mu.Unlock()
	w.checkEnds(ctx, cl, saved)
	if ctx.Err() != nil {
		// The session ended first. The error makes kgo fetch these offsets, and so
		// check them, again before it reads the partitions.
		return ctx.Err()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	clear(w.unfetched) // kgo asks for all of them at once
	return nil
}

// endCheck decides which of the offsets in saved are above their log's end, from
// what the partitions' leaders answer. Each partition is judged by itself:
//
//   - An end at or past the offset clears it, whatever came before: a leader that
//     just took over can tell less than the log holds.
//   - A lower end counts against it until then, however late it comes. Neither
//     refusals nor silence disprove it, and reading on could skip records.
//   - Three answers settle it, and it is not asked about again. An end is an answer,
//     and so is a refusal for good. The offset is above the end if one of them, or a
//     later one, was a low end. So it is if the time is up after a low end.
//   - Nothing else is an answer: no reply, a reply without the partition, or an error
//     a retry can end, as during an election.
//
// Cleared and above are final. A partition that is neither in the end is read.
type endCheck struct {
	saved   map[topicPart]int64
	low     map[topicPart]int64 // the last low end
	answers map[topicPart]int
	final   map[topicPart]bool
}

func newEndCheck(saved map[topicPart]int64) *endCheck {
	return &endCheck{saved: saved, low: map[topicPart]int64{}, answers: map[topicPart]int{}, final: map[topicPart]bool{}}
}

// judge takes one leader's reply: the end of each partition it answered for, -1
// for a refusal. It returns an error for each offset that this proves above the end.
func (c *endCheck) judge(ends map[topicPart]int64) []error {
	for tp, end := range ends {
		c.answers[tp]++
		switch {
		case c.final[tp]:
		case end >= c.saved[tp]:
			c.final[tp] = true
		case end >= 0:
			c.low[tp] = end
		}
	}
	return c.above(3)
}

func (c *endCheck) settled(tp topicPart) bool { return c.final[tp] || c.answers[tp] >= 3 }

// above makes each low end that nothing cleared final, and returns its error, if the
// partition has that many answers: three, or one when the time is up.
func (c *endCheck) above(answers int) (errs []error) {
	for _, tp := range slices.SortedFunc(maps.Keys(c.low), func(a, b topicPart) int {
		return cmp.Or(cmp.Compare(a.topic, b.topic), cmp.Compare(a.partition, b.partition))
	}) {
		if !c.final[tp] && c.answers[tp] >= answers {
			c.final[tp] = true
			errs = append(errs, fmt.Errorf("offsetkeeper: %s/%d: the group's committed offset %d is above the log end %d (%w, or the offset was never right); reset the group's offset, then restart Run", tp.topic, tp.partition, c.saved[tp], c.low[tp], ErrLogReset))
		}
	}
	return errs
}

var errTimeUp = errors.New("the leaders' time is up")

// checkEnds stops Run if an offset in saved is above its partition's log end, as
// endCheck decides within checkpointTimeout. Each leader has one request open at a
// time, for all its unsettled partitions, and its reply counts at once: a slow leader
// costs the partitions of the others nothing.
//
// A verdict goes to w.resets in the step that reaches it, and Run reads those once
// its client has closed, which waits for every check. So nothing that ends this one,
// nor a partition still open, can lose it. If ctx ends first, a partition without a
// verdict has none: kgo reads it only after another check. Run is cancelled only
// here at the end, so that its error names the other partitions too.
func (w *worker) checkEnds(ctx context.Context, cl *kgo.Client, saved map[topicPart]int64) {
	if len(saved) == 0 {
		return
	}
	limit, cancel := context.WithTimeoutCause(ctx, checkpointTimeout, errTimeUp)
	defer cancel()
	stop := false
	record := func(above []error) {
		if len(above) > 0 {
			stop = true
			w.recordResets(above)
		}
	}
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
		now := time.Now() // once: a leader is due for all its partitions or for none
		for tp := range saved {
			if check.settled(tp) {
				continue
			}
			done = false
			if leader, ok := leaders[tp]; ok && now.After(next[leader]) {
				ask[leader] = append(ask[leader], tp)
			}
		}
		if done {
			break
		}
		for leader, of := range ask {
			next[leader] = now.Add(checkpointTimeout) // not before it replied
			send(func() func() {
				ends := logEnds(limit, cl, leader, of)
				return func() {
					record(check.judge(ends))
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
	timeUp := context.Cause(limit) == errTimeUp // and not ctx, which may end meanwhile
	cancel()
	for ; open > 0; open-- { // they return now, and one may still have an answer
		(<-replies)()
	}
	if timeUp {
		record(check.above(1))
	}
	if stop {
		w.cancel()
	}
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
// request is no answer for any of them: checkEnds does the retries, since kgo's would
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

// recordResets adds log resets to Run's error and logs each once. The caller stops Run.
func (w *worker) recordResets(errs []error) {
	var added []error
	w.mu.Lock()
	for _, err := range errs {
		n := len(w.resets)
		if w.resets = appendDistinct(w.resets, err); len(w.resets) > n {
			added = append(added, err)
		}
	}
	w.mu.Unlock()
	for _, err := range added {
		w.cfg.Logger.Error("offsetkeeper: log reset", "err", err)
	}
}
