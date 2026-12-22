package offsetkeeper

import (
	"context"
	"errors"
	"slices"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Topic identity, streaming ByKey. A part commits under the topic id its records
// were fetched with, so a commit at OffsetCommit v10 carries the id of the topic
// as fetched: once the group's coordinator has applied a recreation, the tested
// broker rejects that stale id, while one that has not may still accept the
// commit, and whether it can move the recreated topic's offsets is not
// established (CONTRACT.md guarantee 17). kgo never adopts the new id, so such a
// topic is stopped until Run restarts.

var noID [16]byte

// partitionIDs returns the topic id each polled partition's records were fetched
// under, absent if none, and the partitions whose chunks name two. A poll may
// hold several chunks of one topic, so ids are never merged by name.
func partitionIDs(fetches kgo.Fetches) (ids map[topicPart][16]byte, mixed map[topicPart]bool) {
	ids, mixed = map[topicPart][16]byte{}, map[topicPart]bool{}
	for _, f := range fetches {
		for _, t := range f.Topics {
			for _, p := range t.Partitions {
				if t.TopicID == noID || len(p.Records) == 0 {
					continue
				}
				tp := topicPart{t.Topic, p.Partition}
				if id, ok := ids[tp]; ok && id != t.TopicID {
					mixed[tp] = true
				}
				ids[tp] = t.TopicID
			}
		}
	}
	return ids, mixed
}

// identify checks a fetched topic id against p's, adopting one only while the
// ledger is empty. It reports false when the topic under p changed. mu is held.
func (w *worker) identify(p *part, id [16]byte) bool {
	if w.zeroIDs {
		id = noID
	}
	switch {
	case id == noID || id == p.topicID:
	case p.topicID == noID:
		if len(p.window) == 0 {
			p.topicID = id
		}
	default:
		return false
	}
	return true
}

// suspectRecreated asks about each held topic a fetch calls unknown by id. That
// error alone may be transient, so only fresh metadata with another id counts.
func (w *worker) suspectRecreated(fetches kgo.Fetches) {
	for _, fe := range fetches.Errors() {
		if !errors.Is(fe.Err, kerr.UnknownTopicID) {
			continue
		}
		topic := fe.Topic
		w.mu.Lock()
		for tp, p := range w.parts {
			if tp.topic == topic && p.topicID != noID && !w.checking[topic] && !w.recreated[topic] && !w.closing {
				w.checking[topic] = true
				held := p.topicID
				w.wg.Go(func() { w.checkRecreated(topic, held) })
			}
		}
		w.mu.Unlock()
	}
}

// stopTopic ends every era of a recreated topic without committing, and stops
// fetching it, until Run restarts. mu is held.
func (w *worker) stopTopic(topic string) {
	w.recreated[topic] = true
	var held []int32
	for tp, p := range w.parts {
		if tp.topic == topic {
			w.lose(p)
			held = append(held, tp.partition)
		}
	}
	w.cl.PauseFetchPartitions(map[string][]int32{topic: held})
	for tp, set := range w.draining {
		for p := range set {
			p.sealed = p.sealed || tp.topic == topic
		}
	}
}

// checkRecreated stops topic if the cluster now names it with an id other than
// held.
func (w *worker) checkRecreated(topic string, held [16]byte) {
	ctx, cancel := context.WithTimeout(w.ctx, commitTimeout)
	defer cancel()
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = &topic
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(ctx, w.cl) // not cached metadata: it must be fresh
	changed := err == nil && slices.ContainsFunc(resp.Topics, func(t kmsg.MetadataResponseTopic) bool {
		return t.Topic != nil && *t.Topic == topic && t.ErrorCode == 0 && t.TopicID != noID && t.TopicID != held
	})
	w.mu.Lock()
	delete(w.checking, topic)
	if changed {
		w.stopTopic(topic)
	}
	w.mu.Unlock()
	if changed {
		w.cfg.Logger.Warn("offsetkeeper: topic was deleted and recreated; it is not consumed or committed until Run restarts", "topic", topic)
	}
}
