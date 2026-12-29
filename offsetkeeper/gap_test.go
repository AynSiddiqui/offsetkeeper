package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"math"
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
// and stop, and with none a truncated log would go unnoticed. OffsetCommit has
// the field from v6 on: a Run capped below it commits none.
func TestGapLeaderEpoch(t *testing.T) {
	for _, m := range staleModes {
		for _, v := range []int16{5, 6, math.MaxInt16} {
			t.Run(fmt.Sprintf("%s/v%d", m.name, v), func(t *testing.T) {
				t.Parallel()
				gapLeaderEpoch(t, v, m.set)
			})
		}
	}
}

func gapLeaderEpoch(t *testing.T, version int16, set func(*Config)) {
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
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()), kgo.MaxVersions(capped(version)))
	set(&cfg)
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
	want := epoch.Load()
	if version < 6 {
		want = -1
	}
	if o, e := sent.offset.Load(), sent.epoch.Load(); o != 3 || e != want || epoch.Load() < 1 {
		t.Errorf("committed offset %d epoch %d, want 3 and epoch %d; its record has %d", o, e, want, epoch.Load())
	}
	last := newSkipHandler(-1)
	cfg.Handler = last.handle
	stop := run(t, cfg)
	eventually(t, "the restart to handle 3", func() bool { return last.saw(3) })
	if err := stop(); err != nil {
		t.Errorf("the restart = %v, want nil: nothing was lost", err)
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
			entered := make(chan struct{}, 1)
			cfg.Handler = func(ctx context.Context, _ *kgo.Record) error {
				entered <- struct{}{}
				<-ctx.Done() // settles while the shutdown drains
				return nil
			}
			stop := run(t, cfg)
			select {
			case <-entered: // a cancel could beat the start of 0
			case <-time.After(10 * time.Second):
				t.Fatal("the handler of 0 never ran")
			}
			eventually(t, "3 to be held", func() bool {
				s := cfg.Progress.Snapshot()
				return len(s) == 1 && s[0].OverflowRecords == 1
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
// pops must not start a record that arrives after a gap before the broker
// confirms its pin, or the partition can be left with a pin nothing clears. The
// broker's answer to the pin is parked until the lane has stopped for it.
func TestGapLaneOutlivesPop(t *testing.T) {
	for _, m := range staleModes[:2] {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			c, brokers, topic := faults(t, 1)
			parked, answer := make(chan struct{}, 1), make(chan struct{})
			confirm := sync.OnceFunc(func() { close(answer) })
			c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				if r.(*kmsg.OffsetCommitRequest).Topics[0].Partitions[0].Offset == 3 {
					select {
					case parked <- struct{}{}:
						c.SleepControl(func() { <-answer })
					default:
					}
				}
				return nil, nil, false
			})
			testenv.Produce(t, brokers, oneKey(topic, 1)...) // 0
			cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
				kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
			m.set(&cfg)
			cfg.Progress = new(Progress)
			hold := make(chan struct{})
			settled := sync.OnceFunc(func() { close(hold) })
			cfg.Hooks.OnSettled = func(e SettleEvent) {
				if e.Offset == 0 {
					<-hold
				}
			}
			h := newSkipHandler(-1)
			cfg.Handler = h.handle
			stop := run(t, cfg)
			t.Cleanup(func() { settled(); confirm() }) // runs before run's own cleanup, which waits for Run
			eventually(t, "0 committed and popped", func() bool {
				s := cfg.Progress.Snapshot()
				return len(s) == 1 && s[0].ConfirmedNextOffset == 1 && s[0].WindowRecords == 0
			})
			cfg.Progress.mu.Lock()
			w := cfg.Progress.w
			cfg.Progress.mu.Unlock()
			// lane is whether the partition's one lane runs, and its queued records.
			lane := func() (running bool, queued int) {
				w.mu.Lock()
				defer w.mu.Unlock()
				for _, l := range w.parts[topicPart{topic, 0}].lanes {
					running, queued = l.running, len(l.q)
				}
				return running, queued
			}
			abortOne(t, brokers, topic)                      // 1, marker 2
			testenv.Produce(t, brokers, oneKey(topic, 1)...) // 3
			select {
			case <-parked: // 3 is admitted and its pin sent, not confirmed
			case <-time.After(10 * time.Second):
				t.Fatal("no pin for 3 reached the broker")
			}
			if running, queued := lane(); !running || queued != 1 {
				t.Fatalf("lane running %v with %d queued, want it still inside OnSettled of 0 with 3 queued", running, queued)
			}
			settled()
			eventually(t, "the lane to stop or to take 3", func() bool {
				running, queued := lane()
				return !running || queued == 0
			})
			if _, queued := lane(); queued != 1 || h.saw(3) {
				t.Fatalf("%d queued, 3 handled %v before its pin was confirmed; want 3 to wait", queued, h.saw(3))
			}
			confirm()
			eventually(t, "3 committed", func() bool {
				s := cfg.Progress.Snapshot()
				return len(s) == 1 && s[0].ConfirmedNextOffset == 4
			})
			testenv.Produce(t, brokers, oneKey(topic, 5)...) // 4..8, no gap
			eventually(t, "3..8 handled", func() bool { return h.saw(3, 4, 5, 6, 7, 8) })
			if err := stop(); err != nil {
				t.Errorf("Run = %v", err)
			}
		})
	}
}

// TestNextWaitsForPin: a running lane takes nothing while its partition waits
// for a pin; it stops, keeping its queue for the dispatch the pin's answer makes.
func TestNextWaitsForPin(t *testing.T) {
	w := newWorker(Config{}, nil)
	w.ctx = context.Background()
	it := &item{rec: &kgo.Record{Topic: "t", Offset: 3}}
	l := &lane{q: []*item{it}, running: true}
	p := &part{pin: true, lanes: map[laneKey]*lane{{}: l}}
	if got := w.next(p, laneKey{}, l); got != nil || l.running || len(l.q) != 1 || p.active != 0 || p.lanes[laneKey{}] != l {
		t.Errorf("pinned: took %v, running %v, %d queued, %d active; want the record left in a stopped lane", got, l.running, len(l.q), p.active)
	}
	p.pin, l.running = false, true
	if got := w.next(p, laneKey{}, l); got != it || !l.running || len(l.q) != 0 || p.active != 1 {
		t.Errorf("confirmed: took %v, running %v, %d queued, %d active; want the record", got, l.running, len(l.q), p.active)
	}
}

// TestPinSkipsCommitFloor: handlers wait for a pin, so admitting a record that
// needs one tells the committer not to wait out the commit floor. A record that
// needs none, or whose pin the commit of the window will carry, does not.
func TestPinSkipsCommitFloor(t *testing.T) {
	end := kgo.NewOffset().AtEnd()
	for name, opts := range map[string][]kgo.Opt{
		"no checkpoint": {kgo.ConsumeStartOffset(end)},
		"after a gap":   {kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(end)},
		"default":       nil,
	} {
		for _, m := range staleModes[:2] {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				w := engine(t, nil, func(c *Config) { m.set(c); c.ClientOpts = opts })
				assign(w, 0)
				feed(w, 0, 0, "a0")
				if got, want := urgentToken(w), name == "no checkpoint"; got != want {
					t.Errorf("first record: urgent %v, want %v", got, want)
				}
				if name == "no checkpoint" {
					return
				}
				eventually(t, "a0 to settle", func() bool { return prefix(w, 0) == 1 })
				feed(w, 0, 3, "a3") // a0 is uncommitted: its commit carries 3
				if urgentToken(w) {
					t.Error("a gap with an uncommitted record before it signalled urgent")
				}
				eventually(t, "a3 to settle", func() bool { return prefix(w, 0) == 2 })
				commit(w, 0)
				feed(w, 0, 6, "a6")
				if got, want := urgentToken(w), name == "after a gap"; got != want {
					t.Errorf("a gap after an empty window: urgent %v, want %v", got, want)
				}
			})
		}
	}
}
