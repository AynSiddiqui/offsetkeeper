package offsetkeeper

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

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

// ending runs Run and lets the caller wait for it to end by itself: a cancel
// could beat the failing handler's return and leave Run with no error.
func ending(t *testing.T, cfg Config) (wait, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	wait = sync.OnceValue(func() error { return <-done })
	stop = func() error { cancel(); return wait() }
	t.Cleanup(func() { _ = stop() })
	return wait, stop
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
	wait, _ := ending(t, cfg)
	eventually(t, "the fetch after the reset", fetch.atLeast(5))
	testenv.Produce(t, brokers, records(topic, 1)...) // 5: received, and fails
	if err := wait(); !errors.Is(err, errDown) {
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

// produceAcks1 produces with RequiredAcks 1 (kgo.LeaderAck), so a test's
// produce is not caught by a broker hook that withholds the DLQ's produces:
// those are the ones with a different acks value.
func produceAcks1(t *testing.T, brokers []string, topic string, n int) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite(), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(context.Background(), records(topic, n)...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// TestStaleCheckpointMidRunGap is the outage's shape: an Unavailable hold (or
// a held dead letter) fills the window and pauses the fetch, retention moves
// the log start past the position while Run is live, the outage ends, the
// record from before the gap settles, and the first record received past the
// gap fails for good. Run committed nothing past the gap, so the restart must
// redeliver from the first record past it (CONTRACT.md, guarantee 1). The
// batch paths take no part: an Unavailable error counts as an ordinary failed
// attempt there, and a batch Run rejects PartitionWindowBytes, so neither can
// hold a record while retention passes it.
func TestStaleCheckpointMidRunGap(t *testing.T) {
	for _, hold := range []string{"unavailable", "hold-dlq"} {
		for _, m := range staleModes {
			if m.name == "by-partition-batch" {
				continue
			}
			t.Run(hold+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				staleGapOutage(t, hold, m.set)
			})
		}
	}
}

// staleGapOutage runs one outage shape for one hold and mode.
func staleGapOutage(t *testing.T, hold string, set func(*Config)) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var down atomic.Bool
	down.Store(true)
	cfg := streamConfig(brokers, topic, group, kgo.FetchMaxWait(50*time.Millisecond), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	set(&cfg)
	cfg.PartitionWindowBytes = 1 // the one held record pauses the fetch
	cfg.MaxAttempts = 1
	if hold == "hold-dlq" {
		dlq := testenv.Topic(t, brokers, 1)
		cfg.DLQTopic, cfg.HoldDLQ = dlq, true
		c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			req := r.(*kmsg.ProduceRequest)
			if req.Acks == 1 || !down.Load() { // the test's own produces pass
				return nil, nil, false
			}
			return dlqDown(req), nil, true
		})
	}
	var fetch fetchTracker
	fetch.install(c)
	var full atomic.Int64
	cfg.Hooks.OnWindowFull = func(WindowFullEvent) { full.Add(1) }
	h := newSkipHandler(-1)
	started := make(chan struct{}, 100)
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		started <- struct{}{}
		_ = h.handle(ctx, r)
		switch {
		case r.Offset == 0 && hold == "hold-dlq":
			return errors.New("poison")
		case r.Offset == 0 && down.Load():
			return Unavailable(errDown)
		case r.Offset == 0:
			return nil
		}
		if hold == "hold-dlq" {
			<-ctx.Done() // still handling at the stop
			return ctx.Err()
		}
		return errDown
	}
	wait, stop := ending(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	produceAcks1(t, brokers, topic, 1) // 0, held by the outage
	<-started
	// The fetch is paused with the record held; retention moves the log start
	// past the position while it is.
	eventually(t, "the fetch to pause", func() bool { return full.Load() > 0 })
	produceAcks1(t, brokers, topic, 4) // 1..4
	deleteTo(t, brokers, topic, 3)
	down.Store(false)
	eventually(t, "a record past the gap", func() bool { return h.saw(3) || h.saw(4) })
	eventually(t, "the record from before the gap to commit", func() bool { return committedAt(t, brokers, group, topic, 0) >= 1 })
	if hold == "unavailable" {
		if err := wait(); !errors.Is(err, errDown) {
			t.Fatalf("Run = %v, want the handler error of the record past the gap", err)
		}
	} else {
		// The record past the gap was still handling at the cancel: the
		// shutdown's outcome is the variant's, not the test's.
		_ = stop()
	}
	// Run two: the checkpoint is below the log start 3, so it counts as none
	// and the restart resumes at the first record past the gap, redelivering
	// the record Run failed; 5 follows.
	fetch.reset()
	last := newSkipHandler(-1)
	cfg.Handler = last.handle
	stop = run(t, cfg)
	eventually(t, "the restart's first fetch", fetch.atLeast(3))
	produceAcks1(t, brokers, topic, 1) // 5
	eventually(t, "the restart to handle 5", func() bool { return last.saw(5) })
	if err := stop(); err != nil {
		t.Fatalf("the restart: %v", err)
	}
	if got := slices.Sorted(slices.Values(last.offsets())); !slices.Equal(got, []int64{3, 4, 5}) {
		t.Errorf("the restart handled %v, want 3 4 5: Run received 3 and failed it", got)
	}
}

// TestStaleCheckpointGapInFlight is the common shape: Run resumes a full
// window at half, so records from before the gap are still in flight when the
// first record past it arrives. They settle after it was received; the commit
// must then carry the gap's far side instead of one past the last settled
// record — nothing received lies between the two — and the restart redelivers
// from the first record past the gap (CONTRACT.md, guarantee 1). A partial
// window is a streaming shape: the batch path settles and commits each poll.
func TestStaleCheckpointGapInFlight(t *testing.T) {
	for _, m := range staleModes {
		if m.name == "by-partition-batch" {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			staleGapInFlight(t, m.set)
		})
	}
}

// staleGapInFlight runs one mode's config: 0..3 fill the window and are gated,
// 4..9 are produced while the fetch is paused, retention removes 4..6, and
// 0..3 settle only after 7 past the gap was received. 7 is still handling at
// the stop.
func staleGapInFlight(t *testing.T, set func(*Config)) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	var full atomic.Int64
	cfg := streamConfig(brokers, topic, group, kgo.FetchMaxWait(50*time.Millisecond), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	set(&cfg)
	cfg.PartitionWindow = 4
	cfg.Hooks.OnWindowFull = func(WindowFullEvent) { full.Add(1) }
	first, second := make(chan struct{}), make(chan struct{})
	h := newSkipHandler(-1)
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		gate := first
		if r.Offset >= 2 {
			gate = second
		}
		if r.Offset >= 7 {
			_ = h.handle(ctx, r)
			<-ctx.Done() // still handling at the stop
			return ctx.Err()
		}
		<-gate
		return h.handle(ctx, r)
	}
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, records(topic, 4)...) // 0..3 fill the window
	// The fetch is paused with a full window; retention removes 4..6 while 0..3
	// are still in flight, and 7..9 are what is left past the gap.
	eventually(t, "the window to fill", func() bool { return full.Load() > 0 })
	testenv.Produce(t, brokers, records(topic, 6)...) // 4..9
	deleteTo(t, brokers, topic, 7)
	close(first) // 0 and 1 settle; the fetch resumes at the log start 7
	eventually(t, "the fetch at the log start", fetch.atLeast(7))
	close(second) // 2 and 3 settle, after 7 was received
	eventually(t, "2, 3 to settle and 7 to start", func() bool { return h.saw(2, 3, 7) })
	if err := stop(); err != nil {
		t.Fatalf("Run = %v, want nil: 7 was still handling at the cancel", err)
	}
	// The commit covers the settled 0..3 and the gap's far side: the checkpoint
	// is 7, the first offset received after the gap, not 4.
	if got := committedAt(t, brokers, group, topic, 0); got != 7 {
		t.Errorf("committed %d, want 7: the commit carries the gap's far side, not one past the last settled record 3", got)
	}
	// Run two: the checkpoint 7 is in range, so the restart resumes at 7 and
	// redelivers it; 8, 9 and the new 10 follow.
	fetch.reset()
	last := newSkipHandler(-1)
	cfg.Handler = last.handle
	stop = run(t, cfg)
	eventually(t, "the restart's first fetch", fetch.atLeast(7))
	testenv.Produce(t, brokers, records(topic, 1)...) // 10
	eventually(t, "the restart to handle 10", func() bool { return last.saw(10) })
	if err := stop(); err != nil {
		t.Fatalf("the restart: %v", err)
	}
	if got := slices.Sorted(slices.Values(last.offsets())); !slices.Equal(got, []int64{7, 8, 9, 10}) {
		t.Errorf("the restart handled %v, want 7 8 9 10: Run received 7 and never settled it", got)
	}
}

// TestStaleCheckpointGapUnsettled is the other half of the gap commit: while a
// record received before the gap is unsettled, no commit may carry the gap's
// far side, or a restart would skip that record (CONTRACT.md, guarantee 1).
// 0..3 fill the window, 0 and 1 settle, 7 past the gap is received, then 2
// settles and 3 never does: the checkpoint is 3, not 7.
func TestStaleCheckpointGapUnsettled(t *testing.T) {
	for _, m := range staleModes {
		if m.name == "by-partition-batch" {
			continue // the batch path settles and commits each poll
		}
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			c, brokers, topic := faults(t, 1)
			group := testenv.Group(t)
			var fetch fetchTracker
			fetch.install(c)
			var full atomic.Int64
			cfg := streamConfig(brokers, topic, group, kgo.FetchMaxWait(50*time.Millisecond), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
			m.set(&cfg)
			cfg.PartitionWindow = 4
			cfg.Hooks.OnWindowFull = func(WindowFullEvent) { full.Add(1) }
			first, second := make(chan struct{}), make(chan struct{})
			cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
				switch {
				case r.Offset < 2:
					<-first
				case r.Offset == 2:
					<-second
				default: // 3, and what follows the gap: still handling at the stop
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			}
			stop := run(t, cfg)
			eventually(t, "the first fetch", fetch.atLeast(0))
			testenv.Produce(t, brokers, records(topic, 4)...) // 0..3
			eventually(t, "the window to fill", func() bool { return full.Load() == 1 })
			testenv.Produce(t, brokers, records(topic, 6)...) // 4..9
			deleteTo(t, brokers, topic, 7)
			close(first) // 0 and 1 settle; the fetch resumes past the gap
			eventually(t, "7..9 to fill the window again", func() bool { return full.Load() == 2 })
			close(second)
			eventually(t, "the commit that settles 2", func() bool { return committedAt(t, brokers, group, topic, 0) > 2 })
			if err := stop(); err != nil {
				t.Fatalf("Run = %v, want nil: 3 was still handling at the cancel", err)
			}
			if got := committedAt(t, brokers, group, topic, 0); got != 3 {
				t.Errorf("committed %d, want 3: 3 was received before the gap and never settled", got)
			}
		})
	}
}

// TestStaleCheckpointOtherResets covers the reset policies that can skip a
// received record besides a plain AtEnd: AtEnd().Relative(-1), a far-future
// AfterMilli (franz-go clamps it to the log end) and LookbackOffset(0). As for
// AtEnd, the checkpoint below the log start counts as none, Run pins the first
// record it receives before any handler, and the restart redelivers it
// (CONTRACT.md, guarantee 1).
func TestStaleCheckpointOtherResets(t *testing.T) {
	far := time.Now().Add(24 * time.Hour).UnixMilli()
	for name, tc := range map[string]struct {
		reset func() kgo.Offset
		pin   []int64 // the first record Run two receives: where the reset lands
	}{
		// Relative(-1) lands one before the end 5: record 4.
		"relative-1": {func() kgo.Offset { return kgo.NewOffset().AtEnd().Relative(-1) }, []int64{4}},
		// A far-future AfterMilli is clamped to the end, which holds nothing
		// yet: the record produced after the first fetch, 5.
		"after-far": {func() kgo.Offset { return kgo.NewOffset().AfterMilli(far) }, []int64{5}},
		// LookbackOffset(0) keeps the newest record by time: record 4, or 3
		// when records 3 and 4 share a millisecond timestamp, or 5 where the
		// broker does not answer ListOffsets v7 and the end holds nothing yet.
		"lookback-0": {func() kgo.Offset { return kgo.LookbackOffset(0) }, []int64{3, 4, 5}},
	} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				staleOtherReset(t, tc.reset, tc.pin, m.set)
			})
		}
	}
}

// staleOtherReset runs the restart shape for one reset and mode: Run one
// settles record 0 and commits 1; retention removes the records below the log
// start 3 while Run is down; Run two's reset skips past the checkpoint to a
// later position and the record received there fails; Run three must
// redeliver it.
func staleOtherReset(t *testing.T, reset func() kgo.Offset, pin []int64, set func(*Config)) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	mk := func() Config {
		cfg := streamConfig(brokers, topic, group, kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(reset()))
		set(&cfg)
		return cfg
	}
	cfg := mk()
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, records(topic, 1)...) // 0
	eventually(t, "the checkpoint", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if err := stop(); err != nil {
		t.Fatalf("Run one: %v", err)
	}
	testenv.Produce(t, brokers, records(topic, 4)...) // 1..4
	deleteTo(t, brokers, topic, 3)
	// Run two: the checkpoint 1 is out of range and the reset resolves a later
	// position; the record received there fails its handler. The stale
	// checkpoint counts as none, so Run pins that record before the handler,
	// and the group ends with the pin as its checkpoint.
	fetch.reset()
	bad := newSkipHandler(-1)
	cfg = mk()
	cfg.MaxAttempts = 1
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error { _ = bad.handle(ctx, r); return errDown }
	wait, _ := ending(t, cfg)
	eventually(t, "the fetch after the reset", fetch.atLeast(3))
	testenv.Produce(t, brokers, records(topic, 1)...) // 5: the reset may have resolved to the end
	eventually(t, "a record received and failed", func() bool { return len(bad.offsets()) > 0 })
	if err := wait(); !errors.Is(err, errDown) {
		t.Fatalf("Run two: %v, want the handler error", err)
	}
	pinned := committedAt(t, brokers, group, topic, 0)
	if !slices.Contains(pin, pinned) {
		t.Errorf("committed %d after Run two, want %v: the pin is the first record Run two received", pinned, pin)
		return // no pin, no redelivery to check: keep the failure quick
	}
	// Run three: the checkpoint is the pinned record, in range, so the restart
	// resumes at it and redelivers it; the records after it follow, up to the
	// 9 produced after the restart's first fetch.
	testenv.Produce(t, brokers, records(topic, 3)...) // 6..8, produced while Run two was down
	fetch.reset()
	last := newSkipHandler(-1)
	cfg = mk()
	cfg.Handler = last.handle
	stop = run(t, cfg)
	eventually(t, "the restart's first fetch", fetch.atLeast(3))
	testenv.Produce(t, brokers, records(topic, 1)...) // 9
	eventually(t, "the restart to handle 9", func() bool { return last.saw(9) })
	if err := stop(); err != nil {
		t.Fatalf("Run three: %v", err)
	}
	want := make([]int64, 0, 10)
	for o := pinned; o <= 9; o++ {
		want = append(want, o)
	}
	if got := slices.Sorted(slices.Values(last.offsets())); !slices.Equal(got, want) {
		t.Errorf("the restart handled %v, want %v", got, want)
	}
}

// TestStaleCheckpointSafeResets shows the two resets that cannot skip send no
// stale pin: AtStart reads the whole log, and RewindOffset — also the default —
// resumes at or before the last record consumed. With the checkpoint below the
// log start, Run sends no commit before the handler of the first record it
// receives, and the restart redelivers that record anyway (CONTRACT.md,
// guarantee 1). These two resets behave the same with and without the stale
// pin: the case guards the fix's exemption list, so a reset that cannot skip
// can never gain one.
func TestStaleCheckpointSafeResets(t *testing.T) {
	for name, reset := range map[string]func() kgo.Offset{
		"at-start": func() kgo.Offset { return kgo.NewOffset().AtStart() },
		"rewind":   func() kgo.Offset { return kgo.RewindOffset(time.Minute) },
	} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				staleSafeReset(t, reset, m.set)
			})
		}
	}
}

// staleSafeReset runs the restart shape for one safe reset and mode: Run one
// settles record 0 and commits 1; retention moves the log start to 3 while Run
// is down; Run two's reset skips past the checkpoint and the record received
// there fails; no commit may precede its handler, and Run three redelivers it.
func staleSafeReset(t *testing.T, reset func() kgo.Offset, set func(*Config)) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	mk := func() Config {
		cfg := streamConfig(brokers, topic, group, kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(reset()))
		set(&cfg)
		return cfg
	}
	cfg := mk()
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, records(topic, 1)...) // 0
	eventually(t, "the checkpoint", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if err := stop(); err != nil {
		t.Fatalf("Run one: %v", err)
	}
	testenv.Produce(t, brokers, records(topic, 4)...) // 1..4
	deleteTo(t, brokers, topic, 3)
	// Run two: the checkpoint 1 is out of range and the reset applies, but the
	// reset cannot skip, so the stale checkpoint does not count as none and no
	// commit precedes the handler of the first record received.
	sent := countCommits(c)
	fetch.reset()
	bad := newSkipHandler(-1)
	var atHandler atomic.Int64
	var once atomic.Bool
	cfg = mk()
	cfg.MaxAttempts = 1
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		if once.CompareAndSwap(false, true) { // the first record received
			atHandler.Store(sent.Load())
		}
		_ = bad.handle(ctx, r)
		return errDown
	}
	wait, _ := ending(t, cfg)
	eventually(t, "a record received and failed", func() bool { return len(bad.offsets()) > 0 })
	if err := wait(); !errors.Is(err, errDown) {
		t.Fatalf("Run two: %v, want the handler error", err)
	}
	if got := atHandler.Load(); got != 0 {
		t.Errorf("%d commits preceded the handler with the checkpoint below the log start, want 0: AtStart and RewindOffset send no stale pin", got)
	}
	// Run three: the checkpoint is still the stale 1 and the reset applies
	// again from the same position, so the records Run two received and failed
	// are redelivered. The record whose error stopped Run two is in the set —
	// its handler records before returning — but the other lanes of Run two
	// may still be settling, so the overlap is what is awaited, not one
	// offset.
	failed := map[int64]bool{}
	for _, o := range bad.offsets() {
		failed[o] = true
	}
	fetch.reset()
	last := newSkipHandler(-1)
	cfg = mk()
	cfg.Handler = last.handle
	stop = run(t, cfg)
	eventually(t, "the restart to redeliver a record Run two received and failed", func() bool {
		for _, o := range last.offsets() {
			if failed[o] {
				return true
			}
		}
		return false
	})
	if err := stop(); err != nil {
		t.Fatalf("Run three: %v", err)
	}
}
