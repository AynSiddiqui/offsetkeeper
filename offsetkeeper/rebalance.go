package offsetkeeper

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The group callbacks of a ByKey client. They can run inside kgo.NewClient, so
// they use their cl argument, never w.cl. Each does nothing off the streaming
// path, or before startStream (Run does not call it yet).

// onAssigned starts a new era for each partition and opens the commit gate for
// this generation: kgo calls it after every join, also with nothing new. It
// never waits: an era whose partition still has an older one running only queues
// until that one is done.
func (w *worker) onAssigned(ctx context.Context, cl *kgo.Client, assigned map[string][]int32) {
	if w.asked(ctx) || !w.streams(cl) || w.parts == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.resume(cl, assigned) // a pause outlives the era that set it
	for topic, partitions := range assigned {
		for _, n := range partitions {
			tp := topicPart{topic, n}
			if w.parts[tp] != nil {
				w.failLocked(fmt.Errorf("offsetkeeper: %s/%d assigned while already owned", topic, n))
				continue
			}
			p := &part{tp: tp, lanes: map[laneKey]*lane{}, ready: len(w.draining[tp]) == 0,
				idle: make(chan struct{}), abandon: make(chan struct{})}
			p.ctx, p.cancel = context.WithCancel(w.ctx)
			w.parts[tp] = p
		}
	}
	w.ackMember, w.ackGen = cl.GroupMetadata()
	w.wake()
}

// onRevoked ends the eras of the revoked partitions. Draining them and the final
// commit are not built yet, so it only ever redelivers. The member is unchanged,
// so the gate stays open for what it keeps.
func (w *worker) onRevoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	if w.asked(ctx) || !w.streams(cl) || w.parts == nil {
		return
	}
	w.end(cl, revoked, false)
}

// onLost ends the eras of partitions this member no longer owns, committing
// nothing, and shuts the commit gate until the next assignment.
func (w *worker) onLost(ctx context.Context, cl *kgo.Client, lost map[string][]int32) {
	if w.asked(ctx) || !w.streams(cl) || w.parts == nil {
		return
	}
	w.end(cl, lost, true)
}

// end tears down the eras of partitions without committing. A revoke waits for
// the commit in hand first. A loss waits for nothing, so no record of a lost
// partition starts after it: the commit in hand finds its eras gone.
func (w *worker) end(cl *kgo.Client, partitions map[string][]int32, lost bool) {
	if !lost {
		w.commitMu.Lock()
		defer w.commitMu.Unlock()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for topic, ns := range partitions {
		for _, n := range ns {
			if p := w.parts[topicPart{topic, n}]; p != nil {
				w.lose(p)
			}
		}
	}
	if lost {
		w.ackMember, w.ackGen = "", 0
	}
	w.resume(cl, partitions)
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
