package offsetkeeper

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The group callbacks of a ByKey client. They can run inside kgo.NewClient, so
// they use their cl argument, never w.cl. Each does nothing off the streaming
// path, or before startStream (Run does not call it yet).

// onAssigned starts a new era for each partition. It never waits: an era whose
// partition still has an older one running only queues until that one is done.
func (w *worker) onAssigned(ctx context.Context, cl *kgo.Client, assigned map[string][]int32) {
	if w.asked(ctx) || !w.streams(cl) || w.parts == nil {
		return
	}
	cl.ResumeFetchPartitions(assigned) // a pause outlives the era that set it
	w.mu.Lock()
	defer w.mu.Unlock()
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
}

// onRevoked treats a revoke as a loss for now, which only ever redelivers.
// Draining and the final commit are not built yet.
func (w *worker) onRevoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	w.onLost(ctx, cl, revoked)
}

// onLost ends the eras of partitions this member no longer owns, committing
// nothing.
func (w *worker) onLost(ctx context.Context, cl *kgo.Client, lost map[string][]int32) {
	if w.asked(ctx) || !w.streams(cl) || w.parts == nil {
		return
	}
	w.mu.Lock()
	for topic, partitions := range lost {
		for _, n := range partitions {
			if p := w.parts[topicPart{topic, n}]; p != nil {
				w.lose(p)
			}
		}
	}
	w.mu.Unlock()
	cl.ResumeFetchPartitions(lost)
}
