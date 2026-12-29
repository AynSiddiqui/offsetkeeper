package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// abortOne writes a gap to partition 0 of topic: one aborted record and its
// marker.
func abortOne(t *testing.T, brokers []string, topic string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.TransactionalID("tx-"+topic), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, records(topic, 1)...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := cl.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatal(err)
	}
}

// wireCommit is the offset and leader epoch of the last commit sent.
type wireCommit struct{ offset, epoch atomic.Int64 }

func (s *wireCommit) install(c *kfake.Cluster) {
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		p := r.(*kmsg.OffsetCommitRequest).Topics[0].Partitions[0]
		s.offset.Store(p.Offset)
		s.epoch.Store(int64(p.LeaderEpoch))
		return nil, nil, false
	})
}

// TestGapRedelivers: record 1 settles, 2 and 3 are an aborted transaction Run
// never receives, 4 is received and fails, and retention removes everything
// below 4. A checkpoint of 2 would then be out of range, and an AtEnd reset
// would skip 4 with no error; the checkpoint is 4 instead, so the restart
// redelivers it (CONTRACT.md, guarantee 1). With an AtEnd start alone the reset
// is the default one, which cannot skip: the commit stays one past the last
// settled record and no pin is sent.
func TestGapRedelivers(t *testing.T) {
	for _, shape := range []string{"same-poll", "next-poll", "restart"} {
		for _, reset := range []string{"at-end", "start-at-end"} {
			for _, m := range staleModes {
				t.Run(shape+"/"+reset+"/"+m.name, func(t *testing.T) {
					t.Parallel()
					gapRedelivers(t, shape, reset == "at-end", m.set)
				})
			}
		}
	}
}

func gapRedelivers(t *testing.T, shape string, atEnd bool, set func(*Config)) {
	c, brokers, topic := faults(t, 1)
	var fetch fetchTracker
	fetch.install(c)
	var sent wireCommit
	sent.install(c)
	cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	want := int64(2) // the checkpoint Run two leaves
	if atEnd {
		cfg.ClientOpts = append(cfg.ClientOpts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
		want = 4
	} else {
		cfg.ClientOpts = append(cfg.ClientOpts, kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd()))
	}
	set(&cfg)
	// Run one leaves a checkpoint: 2 for the restart shape, else 1.
	before := 1
	if shape == "restart" {
		before = 2
	}
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, records(topic, before)...)
	eventually(t, "Run one's checkpoint", func() bool { return committedAt(t, brokers, cfg.Group, topic, 0) == int64(before) })
	if err := stop(); err != nil {
		t.Fatalf("Run one = %v", err)
	}
	testenv.Produce(t, brokers, records(topic, 2-before)...) // 1, unless Run one had it
	gap := func() {
		abortOne(t, brokers, topic) // 2, marker 3
		testenv.Produce(t, brokers, records(topic, 1)...)
	}
	if shape != "next-poll" {
		gap()
	}
	fetch.reset()
	var atHandler, reported atomic.Int64 // the last commit sent before 4's handler; the last one OnCommit saw
	started, release := make(chan struct{}, 1), make(chan struct{})
	cfg.MaxAttempts = 1
	cfg.Hooks.OnCommit = func(e CommitEvent) { reported.Store(e.Offset) }
	good := cfg
	cfg.Handler = func(_ context.Context, r *kgo.Record) error {
		if r.Offset < 4 {
			return nil
		}
		atHandler.Store(sent.offset.Load())
		started <- struct{}{}
		<-release
		return errDown
	}
	wait, _ := ending(t, cfg)
	if shape == "next-poll" {
		eventually(t, "1 to commit", func() bool { return reported.Load() == 2 })
		gap()
	}
	<-started
	deleteTo(t, brokers, topic, 4)
	close(release)
	if err := wait(); !errors.Is(err, errDown) {
		t.Fatalf("Run two = %v, want the handler error of 4", err)
	}
	if got := committedAt(t, brokers, cfg.Group, topic, 0); got != want {
		t.Errorf("committed %d after Run two, want %d", got, want)
	}
	if got := atHandler.Load(); shape != "same-poll" && got != want {
		t.Errorf("the last commit before the handler of 4 was %d, want %d: with nothing before it unsettled, 4 is pinned first", got, want)
	}
	if got := reported.Load(); shape == "same-poll" && got != want {
		t.Errorf("OnCommit reported %d, want the committed %d", got, want)
	}
	fetch.reset()
	last := newSkipHandler(-1)
	good.Handler = last.handle
	stop = run(t, good)
	eventually(t, "the restart's first fetch", fetch.atLeast(4))
	testenv.Produce(t, brokers, records(topic, 1)...) // 5
	eventually(t, "the restart to handle 5", func() bool { return last.saw(5) })
	if err := stop(); err != nil {
		t.Errorf("the restart = %v", err)
	}
	if got := slices.Sorted(slices.Values(last.offsets())); !slices.Equal(got, []int64{4, 5}) {
		t.Errorf("the restart handled %v, want 4 5: Run two received 4 and failed it", got)
	}
}

// TestGapLeaderEpoch: the leader changes inside the gap, so the last settled
// record's epoch ends below the offset committed past the gap. The commit carries
// the next record's epoch: with the older one the restart would report data loss
// and stop, and with none a truncated log would go unnoticed.
func TestGapLeaderEpoch(t *testing.T) {
	for _, m := range staleModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			c, brokers, topic := faults(t, 1)
			var sent wireCommit
			sent.install(c)
			testenv.Produce(t, brokers, records(topic, 1)...) // 0
			if err := c.MoveTopicPartition(topic, 0, 0); err != nil {
				t.Fatal(err)
			}
			abortOne(t, brokers, topic)                       // 1, marker 2
			testenv.Produce(t, brokers, records(topic, 1)...) // 3
			cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
				kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
			m.set(&cfg)
			cfg.MaxAttempts = 1
			var epoch atomic.Int64
			cfg.Handler = func(_ context.Context, r *kgo.Record) error {
				if r.Offset == 0 {
					return nil
				}
				epoch.Store(int64(r.LeaderEpoch))
				return errDown
			}
			wait, _ := ending(t, cfg)
			if err := wait(); !errors.Is(err, errDown) {
				t.Fatalf("Run one = %v, want the handler error of 3", err)
			}
			if o, e := sent.offset.Load(), sent.epoch.Load(); o != 3 || e != epoch.Load() {
				t.Errorf("committed offset %d epoch %d, want 3 and its own epoch %d", o, e, epoch.Load())
			}
			last := newSkipHandler(-1)
			cfg.Handler = last.handle
			stop := run(t, cfg)
			eventually(t, "the restart to handle 3", func() bool { return last.saw(3) })
			if err := stop(); err != nil {
				t.Errorf("the restart = %v, want nil: nothing was lost", err)
			}
		})
	}
}

// TestGapHeldAtStop: the next record received is held beyond a full window, so it
// is never admitted, but the final commit still carries its offset.
func TestGapHeldAtStop(t *testing.T) {
	for _, m := range staleModes[:2] { // the batch path holds nothing back
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			_, brokers, topic := faults(t, 1)
			testenv.Produce(t, brokers, records(topic, 1)...) // 0
			abortOne(t, brokers, topic)                       // 1, marker 2
			testenv.Produce(t, brokers, records(topic, 1)...) // 3
			cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
				kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
			m.set(&cfg)
			cfg.PartitionWindow, cfg.Progress = 1, new(Progress)
			cfg.Handler = func(ctx context.Context, _ *kgo.Record) error {
				<-ctx.Done() // settles while the shutdown drains
				return nil
			}
			stop := run(t, cfg)
			eventually(t, "3 to be held", func() bool {
				s := cfg.Progress.Snapshot()
				// 0 must be in its handler too: a cancel could beat its start.
				return len(s) == 1 && s[0].OverflowRecords == 1 && s[0].State == ProgressHandling
			})
			if err := stop(); err != nil {
				t.Fatalf("Run = %v", err)
			}
			if got := committedAt(t, brokers, cfg.Group, topic, 0); got != 3 {
				t.Errorf("committed %d, want 3: 3 was received and nothing before it is unsettled", got)
			}
		})
	}
}

// TestGapCommitInFlight: 4 arrives after the commit that settles 1 was sent, so
// that commit says 2. Another one must follow with 4, still unsettled then.
func TestGapCommitInFlight(t *testing.T) {
	for _, m := range staleModes[:2] { // a batch commit ends before the next poll
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			c, brokers, topic := faults(t, 1)
			testenv.Produce(t, brokers, records(topic, 2)...) // 0, 1
			parked, answer := make(chan struct{}, 1), make(chan struct{})
			c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				if r.(*kmsg.OffsetCommitRequest).Topics[0].Partitions[0].Offset == 2 {
					select {
					case parked <- struct{}{}:
						c.SleepControl(func() { <-answer })
					default:
					}
				}
				return nil, nil, false
			})
			cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
				kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
			m.set(&cfg)
			started := make(chan struct{}, 1)
			cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
				if r.Offset < 4 {
					return nil
				}
				started <- struct{}{}
				<-ctx.Done()
				return ctx.Err()
			}
			stop := run(t, cfg)
			<-parked
			abortOne(t, brokers, topic)                       // 2, marker 3
			testenv.Produce(t, brokers, records(topic, 1)...) // 4
			<-started
			close(answer)
			eventually(t, "the checkpoint to reach 4", func() bool { return committedAt(t, brokers, cfg.Group, topic, 0) == 4 })
			if err := stop(); err != nil {
				t.Errorf("Run = %v", err)
			}
		})
	}
}

// TestGapClaims is what one era's commit carries, without a broker: the offset,
// its leader epoch and the records it settles.
func TestGapClaims(t *testing.T) {
	const done, open = true, false
	it := func(o int64, settled bool) *item {
		return &item{rec: &kgo.Record{Topic: "t", Offset: o, LeaderEpoch: int32(o * 10)}, done: settled}
	}
	for name, tc := range map[string]struct {
		p    part
		want string
	}{
		"next in the window":      {part{skips: true, window: []*item{it(1, done), it(4, open)}}, "offset 4 epoch 40 records 1"},
		"next held":               {part{skips: true, window: []*item{it(1, done)}, held: []*item{it(4, open)}}, "offset 4 epoch 40 records 1"},
		"settled past the next":   {part{skips: true, window: []*item{it(1, done), it(4, open), it(7, done)}}, "offset 4 epoch 40 records 1"},
		"no next":                 {part{skips: true, window: []*item{it(1, done)}}, "offset 2 epoch 10 records 1"},
		"no gap":                  {part{skips: true, window: []*item{it(1, done), it(2, open)}}, "offset 2 epoch 10 records 1"},
		"reset that cannot skip":  {part{window: []*item{it(1, done), it(4, open)}}, "offset 2 epoch 10 records 1"},
		"unsettled past a commit": {part{skips: true, confirmed: true, committed: 2, window: []*item{it(4, open)}}, "offset 4 epoch 40 records 0"},
		"unsettled at the commit": {part{skips: true, confirmed: true, committed: 4, window: []*item{it(4, open)}}, "none"},
		"unsettled, no commit":    {part{skips: true, window: []*item{it(4, open)}}, "none"},
		"sealed":                  {part{skips: true, sealed: true, window: []*item{it(1, done), it(4, open)}}, "none"},
	} {
		got := "none"
		if cs := claimsOf([]*part{&tc.p}); len(cs) == 1 {
			got = fmt.Sprintf("offset %d epoch %d records %d", cs[0].ev.Offset, cs[0].epoch, cs[0].ev.Records)
		}
		if got != tc.want {
			t.Errorf("%s: claim %s, want %s", name, got, tc.want)
		}
	}
}

// oneKey returns n records of one key: one lane under ByKey too.
func oneKey(topic string, n int) []*kgo.Record {
	rs := records(topic, n)
	for _, r := range rs {
		r.Key = []byte("k0")
	}
	return rs
}

// TestGapLaneOutlivesPop: a lane still inside OnSettled when its record's commit
// pops must not start a record that arrives after a gap before its pin, or the
// partition can be left with a pin nothing clears.
func TestGapLaneOutlivesPop(t *testing.T) {
	for _, m := range staleModes[:2] {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			c, brokers, topic := faults(t, 1)
			var sent wireCommit
			sent.install(c)
			testenv.Produce(t, brokers, oneKey(topic, 1)...) // 0
			cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
				kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
			m.set(&cfg)
			cfg.Progress = new(Progress)
			hold := make(chan struct{})
			var once sync.Once
			cfg.Hooks.OnSettled = func(e SettleEvent) {
				if e.Offset == 0 {
					<-hold
				}
			}
			t.Cleanup(func() { once.Do(func() { close(hold) }) })
			var at3 atomic.Int64
			h := newSkipHandler(-1)
			cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
				if r.Offset == 3 {
					at3.Store(sent.offset.Load())
				}
				return h.handle(ctx, r)
			}
			stop := run(t, cfg)
			eventually(t, "0 committed and popped", func() bool {
				s := cfg.Progress.Snapshot()
				return len(s) == 1 && s[0].ConfirmedNextOffset == 1 && s[0].WindowRecords == 0
			})
			abortOne(t, brokers, topic)                      // 1, marker 2
			testenv.Produce(t, brokers, oneKey(topic, 1)...) // 3
			eventually(t, "3 admitted", func() bool {
				s := cfg.Progress.Snapshot()
				return len(s) == 1 && s[0].WindowRecords == 1
			})
			once.Do(func() { close(hold) })
			eventually(t, "3 handled", func() bool { return h.saw(3) })
			if got := at3.Load(); got != 3 {
				t.Errorf("last commit sent before the handler of 3 = %d, want 3: it is pinned first", got)
			}
			eventually(t, "3 committed", func() bool {
				s := cfg.Progress.Snapshot()
				return len(s) == 1 && s[0].ConfirmedNextOffset == 4
			})
			testenv.Produce(t, brokers, oneKey(topic, 5)...) // 4..8, no gap
			eventually(t, "4..8 handled", func() bool { return h.saw(4, 5, 6, 7, 8) })
			_ = stop()
		})
	}
}
