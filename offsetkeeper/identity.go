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
// were fetched with, so a commit at OffsetCommit v10 cannot move the offsets of
// a topic recreated under the same name. kgo never adopts the new id, so such a
// topic is stopped until Run restarts.

var noID [16]byte

func topicIDs(fetches kgo.Fetches) map[string][16]byte {
	ids := map[string][16]byte{}
	fetches.EachTopic(func(t kgo.FetchTopic) { ids[t.Topic] = t.TopicID })
	return ids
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

// stopTopic ends every era of a recreated topic without committing, until Run
// restarts. mu is held.
func (w *worker) stopTopic(topic string) {
	w.recreated[topic] = true
	for tp, p := range w.parts {
		if tp.topic == topic {
			w.lose(p)
		}
	}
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
