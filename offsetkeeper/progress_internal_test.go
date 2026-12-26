package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// TestProgressReleaseIdentity proves release drops only the holder's claim: a
// release by a worker that does not hold p leaves the holder's claim intact, and
// the holder's own release drops it.
func TestProgressReleaseIdentity(t *testing.T) {
	var p Progress
	w1, w2 := &worker{}, &worker{}
	if err := p.claim(w1); err != nil {
		t.Fatalf("claim(w1) = %v, want nil", err)
	}
	p.release(w2) // not the holder: the guard keeps w1's claim
	if err := p.claim(w2); err == nil {
		t.Error("claim(w2) after a non-holder's release = nil, want errProgressInUse")
	}
	p.release(w1)
	if err := p.claim(w2); err != nil {
		t.Errorf("claim(w2) after the holder's release = %v, want nil", err)
	}
	p.release(w2)
}

// TestProgressSnapshotSorted proves Snapshot sorts by topic and partition,
// whatever order the eras sit in under the Run's lock.
func TestProgressSnapshotSorted(t *testing.T) {
	var p Progress
	w := engine(t, newGated(), func(c *Config) { c.Progress = &p })
	if err := p.claim(w); err != nil { // as Run does before its client
		t.Fatalf("claim: %v", err)
	}
	w.onAssigned(context.Background(), w.cl, map[string][]int32{"t": {2, 0, 1}, "u": {0}})
	want := []string{"t/0", "t/1", "t/2", "u/0"}
	for range 30 { // map iteration order varies: one snapshot proves little
		snap := p.Snapshot()
		if len(snap) != len(want) {
			t.Fatalf("Snapshot = %+v, want %d partitions", snap, len(want))
		}
		for i, pp := range snap {
			got := itoa(pp.Topic, pp.Partition)
			if got != want[i] {
				t.Fatalf("Snapshot order %v, want %v", snapKeys(snap), want)
			}
		}
	}
}

func itoa(topic string, partition int32) string {
	return fmt.Sprintf("%s/%d", topic, partition)
}

func snapKeys(snap []PartitionProgress) []string {
	out := make([]string, len(snap))
	for i, pp := range snap {
		out[i] = itoa(pp.Topic, pp.Partition)
	}
	return out
}

// TestProgressStoppedStates proves the snapshot says stopped once a lane stops,
// both when the record failed and when the era ended without an error (a
// cancel): the phase of the last try never outlives the stop. The lane dawdles
// after publishing its outcome, so the test snapshots while the era is still
// owned.
func TestProgressStoppedStates(t *testing.T) {
	for name, tc := range map[string]struct {
		cancel bool
		then   func() error
	}{
		"error":  {then: func() error { return errors.New("boom") }},
		"cancel": {cancel: true, then: func() error { return context.Canceled }},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			g.then["a0"] = tc.then
			var p Progress
			w := engine(t, g, func(c *Config) { c.Progress = &p })
			if err := p.claim(w); err != nil { // as Run does before its client
				t.Fatalf("claim: %v", err)
			}
			pub, released := make(chan struct{}), make(chan struct{})
			w.published = func() { close(pub); <-released }
			assign(w, 0)
			feed(w, 0, 0, "a0", "a1")
			g.await(t, "a0")
			if tc.cancel {
				w.cancel()
			}
			g.release("a0")
			<-pub // the outcome is published, the phase stored, the era still owned
			snap := p.Snapshot()
			if len(snap) != 1 {
				close(released)
				t.Fatalf("Snapshot = %+v, want the one partition", snap)
			}
			pp := snap[0]
			close(released)
			if pp.State != StateStopped || pp.FirstUnsettledOffset != 0 {
				t.Errorf("partition = %+v, want stopped at offset 0", pp)
			}
		})
	}
}
