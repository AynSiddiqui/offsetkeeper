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

// aboveEnd returns an error for each offset in saved that is above its partition's
// log end, within checkpointTimeout. The leaders have the only word, and each
// partition is judged by itself: one end at or past the offset clears it, since a
// leader that just took over can report less than the log holds, and three answers
// without one settle it. A low end that no answer cleared is an error even if the
// others told no end: reading on could skip records. With no end at all the
// partition is let through, unchecked.
func aboveEnd(ctx context.Context, cl *kgo.Client, saved map[topicPart]int64) (errs []error) {
	if len(saved) == 0 { // as at nearly every poll
		return nil
	}
	limit, cancel := context.WithTimeout(ctx, checkpointTimeout)
	defer cancel()
	type answer struct {
		ask  int
		ends map[topicPart]int64
	}
	answers := make(chan answer)
	asked, out := 0, 0 // asks sent, and those of them not yet answered
	open, low := maps.Clone(saved), map[topicPart]int64{}
	told := map[topicPart]struct{ n, asked int }{} // answers counted, and asked at the last one
	judge := func(a answer) {
		out--
		for tp, end := range a.ends {
			if end >= saved[tp] {
				delete(open, tp)
				delete(low, tp)
				continue
			}
			if _, ok := open[tp]; !ok {
				continue
			}
			if end >= 0 {
				low[tp] = end
			}
			// Asks that waited side by side for one leader are one look at its log.
			if t := told[tp]; a.ask > t.asked {
				t.n, t.asked = t.n+1, asked
				if told[tp] = t; t.n == 3 {
					delete(open, tp)
				}
			}
		}
	}
	next := time.NewTimer(0)
	defer next.Stop()
	for len(open) > 0 && limit.Err() == nil {
		select {
		case <-next.C:
			asked++
			out++
			a, of := answer{ask: asked}, slices.Collect(maps.Keys(open))
			go func() {
				a.ends = logEnds(limit, cl, of)
				answers <- a
			}()
			// An ask returns with its slowest leader: do not let that one use up the
			// asks of the others.
			next.Reset(checkpointTimeout / 4)
		case a := <-answers:
			judge(a)
			next.Reset(200 * time.Millisecond)
		case <-limit.Done():
		}
	}
	cancel()
	for out > 0 { // they return now, with what the other leaders told
		judge(<-answers)
	}
	for _, tp := range slices.SortedFunc(maps.Keys(low), func(a, b topicPart) int {
		return cmp.Or(cmp.Compare(a.topic, b.topic), cmp.Compare(a.partition, b.partition))
	}) {
		errs = append(errs, fmt.Errorf("offsetkeeper: %s/%d: the group's committed offset %d is above the log end %d (%w, or the offset was never right); reset the group's offset, then restart Run", tp.topic, tp.partition, saved[tp], low[tp], ErrLogReset))
	}
	return errs
}

// logEnds asks the leaders for the high watermark of each partition in of. A
// partition is -1 if its leader refused for good, and absent without an answer or
// with one that a retry can change, as during an election.
func logEnds(ctx context.Context, cl *kgo.Client, of []topicPart) map[topicPart]int64 {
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
	ends := map[topicPart]int64{}
	for _, shard := range cl.RequestSharded(ctx, req) {
		resp, ok := shard.Resp.(*kmsg.ListOffsetsResponse)
		if shard.Err != nil || !ok {
			continue
		}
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
