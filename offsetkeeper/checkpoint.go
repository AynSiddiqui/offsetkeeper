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

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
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
// assigned is above the log end. With no leader epoch kgo would resume where
// kgo.ConsumeResetOffset says, with no error, and once the log outgrew the offset a
// restart would skip the records below it. kgo has assigned nothing to read yet.
// A failed check still returns nil: Run ends by itself, and an error here would
// cost the partitions it already owns their final commit.
func (w *worker) onOffsetsFetched(ctx context.Context, cl *kgo.Client, resp *kmsg.OffsetFetchResponse) error {
	if cl != w.owner.Load() {
		return nil // a client built from ours with Client.Opts
	}
	if adjust, _ := cl.OptValue(kgo.AdjustFetchOffsetsFn).(func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error)); adjust != nil {
		return nil // it may keep the offsets elsewhere and ignore the group's
	}
	saved := map[topicPart]kgo.EpochOffset{}
	for _, g := range resp.Groups {
		for _, t := range g.Topics {
			for _, p := range t.Partitions {
				if p.ErrorCode == 0 && p.Offset > 0 {
					saved[topicPart{t.Topic, p.Partition}] = kgo.EpochOffset{Epoch: p.LeaderEpoch, Offset: p.Offset}
				}
			}
		}
	}
	if len(saved) == 0 {
		return nil
	}
	w.mu.Lock() // a recreated topic is not read until Run restarts
	maps.DeleteFunc(saved, func(tp topicPart, _ kgo.EpochOffset) bool { return w.recreated[tp.topic] })
	w.mu.Unlock()
	above := aboveEnd(ctx, cl, saved, map[topicPart]int64{}, sync.OnceValue(func() bool { return validatesEpochs(ctx, cl) }))
	if ctx.Err() != nil {
		// The session ended first. The error makes kgo fetch these offsets, and so
		// check them, again before it reads the partitions.
		return ctx.Err()
	}
	w.failResets(above)
	return nil
}

// aboveEnd returns an error for each offset in saved that is above its partition's
// log end. It asks the leaders up to 3 times within checkpointTimeout and judges
// each partition by itself: one end at or past the offset clears it, since a leader
// that just took over can report less than the log holds. A low end that no later
// answer cleared is an error even if the later asks failed: reading on could skip
// records. low holds the ends seen before the call. Without any answer the
// partition is let through, unchecked.
// An offset whose leader epoch kgo will check is left to kgo, whose
// *kgo.ErrDataLoss says more; epochs reports whether kgo checks them at all.
func aboveEnd(ctx context.Context, cl *kgo.Client, saved map[topicPart]kgo.EpochOffset, low map[topicPart]int64, epochs func() bool) (errs []error) {
	if len(saved) == 0 {
		return nil
	}
	open := maps.Clone(saved)
	limit, cancel := context.WithTimeout(ctx, checkpointTimeout)
	defer cancel()
	_, _ = retry(limit, 3, 200*time.Millisecond, func(ctx context.Context) error {
		for tp, end := range logEnds(ctx, cl, open) {
			at, ok := open[tp]
			switch {
			case !ok:
			case end.Offset >= at.Offset, at.Epoch >= 0 && at.Epoch <= end.Epoch && epochs():
				delete(open, tp)
				delete(low, tp)
			default:
				low[tp] = end.Offset
			}
		}
		if len(open) > 0 {
			return errors.New("offsets not cleared") // ask again; nobody reads it
		}
		return nil
	})
	for _, tp := range slices.SortedFunc(maps.Keys(low), func(a, b topicPart) int {
		return cmp.Or(cmp.Compare(a.topic, b.topic), cmp.Compare(a.partition, b.partition))
	}) {
		errs = append(errs, fmt.Errorf("offsetkeeper: %s/%d: the group's committed offset %d is above the log end %d (%w, or the offset was never right); reset the group's offset, then restart Run", tp.topic, tp.partition, saved[tp].Offset, low[tp], ErrLogReset))
	}
	return errs
}

// logEnds asks the leaders for the high watermark and its leader epoch, -1 when
// the version has none, of each partition in of. One that got no answer is absent.
func logEnds(ctx context.Context, cl *kgo.Client, of map[topicPart]kgo.EpochOffset) map[topicPart]kgo.EpochOffset {
	byTopic := map[string][]kmsg.ListOffsetsRequestTopicPartition{}
	for tp := range of {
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
	ends := map[topicPart]kgo.EpochOffset{}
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
				if p.ErrorCode == 0 && end >= 0 {
					ends[topicPart{t.Topic, p.Partition}] = kgo.EpochOffset{Epoch: p.LeaderEpoch, Offset: end}
				}
			}
		}
	}
	return ends
}

// validatesEpochs reports whether kgo uses the leader epoch of a committed offset:
// it drops it where the client or the broker is limited below OffsetForLeaderEpoch
// v2 (kgo client.go, supportsOffsetForLeaderEpoch).
func validatesEpochs(ctx context.Context, cl *kgo.Client) bool {
	key := int16(kmsg.OffsetForLeaderEpoch)
	if limit, _ := cl.OptValue(kgo.MaxVersions).(*kversion.Versions); limit != nil {
		if v, _ := limit.LookupMaxKeyVersion(key); v < 2 { // -1 when the key is omitted
			return false
		}
	}
	req := kmsg.NewPtrApiVersionsRequest()
	req.ClientSoftwareName, req.ClientSoftwareVersion = "offsetkeeper", "0"
	resp, err := req.RequestWith(ctx, cl)
	return err == nil && slices.ContainsFunc(resp.ApiKeys, func(k kmsg.ApiVersionsResponseApiKey) bool {
		return k.ApiKey == key && k.MaxVersion >= 2
	})
}

// checkResumed is the check of onOffsetsFetched for what that one did not see: a
// ClientOpts kgo.OnOffsetsFetched replaces it, and an ask can go unanswered. A poll
// that starts reading a partition below the group's offset, under a high watermark
// below it too, resumed from an offset the log does not reach. A follower's
// watermark can lag, so the leader has the last word. It sees nothing of a
// partition that returns no record, nor of a log that already outgrew the offset.
// mixed names the partitions of a changed topic id.
func (w *worker) checkResumed(fetches kgo.Fetches, mixed map[topicPart]bool) {
	offsets := sync.OnceValue(w.cl.CommittedOffsets) // copies a map: 59us for 1000 partitions
	saved, low := map[topicPart]kgo.EpochOffset{}, map[topicPart]int64{}
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		tp := topicPart{p.Topic, p.Partition}
		if len(p.Records) == 0 || mixed[tp] || !w.mayResume(tp) {
			return
		}
		at := offsets()[p.Topic][p.Partition].Offset
		if p.Records[0].Offset < p.HighWatermark && p.HighWatermark < at { // an unknown watermark is below any record
			saved[tp], low[tp] = kgo.EpochOffset{Epoch: -1, Offset: at}, p.HighWatermark
		}
	})
	above := aboveEnd(w.ctx, w.cl, saved, low, nil)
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
