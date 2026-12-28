package offsetkeeper

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// staleModes are the three paths Run takes: both streaming orderings and the
// batch path. The names match the skip tests' subtests.
var staleModes = []struct {
	name string
	set  func(*Config)
}{
	{"by-key-streaming", func(*Config) {}},
	{"by-partition-streaming", func(c *Config) { c.Ordering = ByPartition }},
	{"by-partition-batch", func(c *Config) { c.Ordering = ByPartition; c.PartitionWindow = 0 }},
}

// A checkpoint below the log start, an AtEnd reset, a record Run two receives
// and fails: retention moved the log start past the checkpoint, so the reset
// skips the surviving records below it and starts at the log end. The stale
// checkpoint counts as none (CONTRACT.md, guarantee 1), so Run pins the first
// record it receives before any handler runs; the restart redelivers it instead
// of finding the checkpoint out of range again and resetting to a later end.
func TestStaleCheckpointRedelivers(t *testing.T) {
	for _, m := range staleModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			staleRedelivers(t, m.set)
		})
	}
}

// The same with an explicit AtStart start offset: the start policy alone
// decides no pin and can skip nothing, so only the checkpoint below the log
// start can skip, and only the pin it triggers redelivers the received record.
func TestStaleCheckpointRedeliversAtStart(t *testing.T) {
	for _, m := range staleModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			staleRedelivers(t, m.set, kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
		})
	}
}

// staleRedelivers runs the scenario for one mode's config: Run one settles
// record 0 and commits 1; retention removes records 1 and 2 while Run is down;
// Run two resets to the end, receives record 5 and fails its handler; Run
// three must redeliver 5 and handle 6.
func staleRedelivers(t *testing.T, set func(*Config), extra ...kgo.Opt) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	cfg := streamConfig(brokers, topic, group, append(append([]kgo.Opt{}, extra...), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))...)
	set(&cfg)
	// Run one: with no checkpoint the start reads the empty log, record 0
	// settles, and the group ends with checkpoint 1.
	ok := newSkipHandler(-1)
	cfg.Handler = ok.handle
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, records(topic, 1)...) // 0
	eventually(t, "the checkpoint", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if err := stop(); err != nil {
		t.Fatalf("Run one: %v", err)
	}
	// While Run is down: four more records, then retention removes the ones
	// below the log start 3, past the checkpoint 1.
	testenv.Produce(t, brokers, records(topic, 4)...) // 1..4
	deleteTo(t, brokers, topic, 3)
	// Run two: the checkpoint 1 is out of range and the AtEnd reset starts at
	// the end 5. Record 5 is received and its handler fails: the stale
	// checkpoint counts as none, so Run pins offset 5 before the handler, and
	// the group ends with checkpoint 5.
	fetch.reset()
	bad := newSkipHandler(-1)
	cfg.MaxAttempts = 1
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error { _ = bad.handle(ctx, r); return errDown }
	stop = run(t, cfg)
	eventually(t, "the fetch after the reset", fetch.atLeast(5))
	testenv.Produce(t, brokers, records(topic, 1)...) // 5: received, and fails
	eventually(t, "5 received", func() bool { return bad.saw(5) })
	if err := stop(); !errors.Is(err, errDown) {
		t.Fatalf("Run two: %v, want the handler error", err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != 5 {
		t.Errorf("committed %d after Run two, want 5: the pin is the received record", got)
	}
	// Run three: the checkpoint 5 is in range, so the restart resumes at 5 and
	// redelivers the record Run two received and failed; record 6 follows.
	fetch.reset()
	last := newSkipHandler(-1)
	cfg.Handler = last.handle
	stop = run(t, cfg)
	eventually(t, "the restart's first fetch", fetch.atLeast(5))
	testenv.Produce(t, brokers, records(topic, 1)...) // 6
	eventually(t, "the restart to handle 6", func() bool { return last.saw(6) })
	if err := stop(); err != nil {
		t.Fatalf("Run three: %v", err)
	}
	if got := slices.Sorted(slices.Values(last.offsets())); !slices.Equal(got, []int64{5, 6}) {
		t.Errorf("handled %v, want 5 6: 5 was received and failed in Run two", got)
	}
}
