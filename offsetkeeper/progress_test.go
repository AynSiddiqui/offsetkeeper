package offsetkeeper_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// seenRec is one handler call.
type seenRec struct {
	topic     string
	partition int32
	offset    int64
}

// pollLog records handler calls as topic/partition/offset, in call order.
type pollLog struct {
	mu sync.Mutex
	xs []seenRec
}

func (l *pollLog) add(r *kgo.Record) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.xs = append(l.xs, seenRec{r.Topic, r.Partition, r.Offset})
}

// count returns how many calls hit topic/partition.
func (l *pollLog) count(topic string, partition int32) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, x := range l.xs {
		if x.topic == topic && x.partition == partition {
			n++
		}
	}
	return n
}

// offsets lists the offsets called for topic/partition, in call order.
func (l *pollLog) offsets(topic string, partition int32) []int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []int64
	for _, x := range l.xs {
		if x.topic == topic && x.partition == partition {
			out = append(out, x.offset)
		}
	}
	return out
}

// TestStreamCrossPollProgress proves that an eligible ByPartition Run streams
// across polls (docs/CONTRACT.md G2): while a record of one partition is held,
// records of other partitions, including ones that arrive only in a later poll,
// are handled and their checkpoints reach their ends, and the held partition
// stays strictly serial with no successor of the held record starting. A
// fallback client (forced with a no-op revoke callback) keeps the batch
// behaviour: the later poll waits for the held batch.
func TestStreamCrossPollProgress(t *testing.T) {
	for name, fallback := range map[string]bool{
		"streaming":      false,
		"fallback waits": true,
	} {
		t.Run(name, func(t *testing.T) {
			if !fallback && testenv.ConsumerProtocol() {
				t.Skip("KIP-848 runs the batch path (ServerSideBalancer); streaming is not eligible")
			}
			brokers := testenv.Brokers(t)
			t1, t2 := testenv.Topic(t, brokers, 2), testenv.Topic(t, brokers, 1) // t2/0 shares A's partition number
			group := testenv.Group(t)
			const nA, nBC = 600, 5 // nA is more than one poll of maxPollRecords
			var rs []*kgo.Record
			for i := range nA {
				r := &kgo.Record{Topic: t1, Partition: 0, Value: fmt.Appendf(nil, "a-%d", i)}
				switch i % 3 { // nil, empty and distinct keys all share the one lane
				case 1:
					r.Key = []byte{}
				case 2:
					r.Key = fmt.Appendf(nil, "k-%d", i)
				}
				rs = append(rs, r)
			}
			for i := range nBC {
				rs = append(rs,
					&kgo.Record{Topic: t1, Partition: 1, Value: fmt.Appendf(nil, "b-%d", i)},
					&kgo.Record{Topic: t2, Partition: 0, Value: fmt.Appendf(nil, "c-%d", i)})
			}
			testenv.Produce(t, brokers, rs[:nA]...)

			started, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			free := func() { releaseOnce.Do(func() { close(release) }) }
			var log pollLog
			var startedOnce sync.Once
			cfg := offsetkeeper.Config{
				Brokers: brokers, Group: group, Topics: []string{t1, t2},
				MaxAttempts: 3, Backoff: time.Millisecond,
				Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
				ClientOpts: testenv.GroupOpts(),
				// The streaming subtest streams; the fallback pins with a callback.
				PartitionWindow: 1000,
				Handler: func(_ context.Context, r *kgo.Record) error {
					log.add(r)
					if r.Topic == t1 && r.Partition == 0 && r.Offset == 0 {
						startedOnce.Do(func() { close(started) })
						<-release
					}
					return nil
				},
			}
			if fallback {
				cfg.ClientOpts = append(cfg.ClientOpts, kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {}))
			}
			ctx := harness.Ctx(t)
			r := harness.Start(t, ctx, cfg)
			t.Cleanup(free) // runs before Start's cleanup waits for Run
			select {
			case <-started:
			case <-time.After(30 * time.Second):
				t.Fatal("offset 0 of t1/0 never started")
			}
			// B and C are produced only after A0 started: they arrive in a
			// later poll than A0's.
			testenv.Produce(t, brokers, rs[nA:]...)

			committed := func() map[int32]int64 {
				c1, c2 := testenv.Committed(t, brokers, group, t1), testenv.Committed(t, brokers, group, t2)
				return map[int32]int64{0: c1[0], 1: c1[1], 2: c2[0]} // 2 stands for t2/0
			}
			drained := func() bool {
				c := committed()
				return c[0] == nA && c[1] == nBC && c[2] == nBC
			}
			if !fallback {
				// B and C progress and commit while A0 is held; A does not.
				testenv.Eventually(t, harness.WaitFor, func() bool {
					c := committed()
					return c[1] == nBC && c[2] == nBC && c[0] == 0
				}, "B and C handled and committed while A0 is held, A not past offset 0")
				pause(ctx, time.Second) // negative window: no successor of A0 may start
				if n := log.count(t1, 0); n != 1 {
					t.Errorf("%d records of t1/0 handled while A0 was held, want only offset 0", n)
				}
			} else {
				pause(ctx, 2*time.Second) // negative window: the batch waits for A0
				if n := log.count(t1, 1); n != 0 {
					t.Errorf("%d records of t1/1 handled while the batch is held, want none", n)
				}
				if n := log.count(t2, 0); n != 0 {
					t.Errorf("%d records of t2/0 handled while the batch is held, want none", n)
				}
			}
			free()
			testenv.Eventually(t, harness.WaitFor, drained, "everything drained")
			r.Cancel()
			if err := r.Wait(t, harness.WaitFor); err != nil {
				t.Fatalf("Run = %v, want nil", err)
			}
			want := make([]int64, nA)
			for i := range want {
				want[i] = int64(i)
			}
			if got := log.offsets(t1, 0); !slices.Equal(got, want) {
				t.Errorf("t1/0 offsets handled = %v..., want 0..%d in order", got[:min(len(got), 8)], nA-1)
			}
		})
	}
}

// TestStreamDLQHoldBlocksOnlyItsPartition: a dead letter in flight stalls only
// its own partition: the failed record's successor and checkpoint wait for the
// DLQ ack, while another partition keeps progressing and committing. Releasing
// the dead letter settles the record and the partition goes on.
func TestStreamDLQHoldBlocksOnlyItsPartition(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("holds the Produce response with kfake's SleepControl; a real broker cannot be told to")
	}
	cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
	brokers := cluster.ListenAddrs()
	topic, dlqTopic, group := testenv.Topic(t, brokers, 2), testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers,
		&kgo.Record{Topic: topic, Partition: 0, Value: []byte("a0")},
		&kgo.Record{Topic: topic, Partition: 0, Value: []byte("a1")},
		&kgo.Record{Topic: topic, Partition: 1, Value: []byte("b0")})

	held, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	free := func() { releaseOnce.Do(func() { close(release) }) }
	var once sync.Once
	cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		once.Do(func() {
			close(held)
			cluster.SleepControl(func() { <-release })
		})
		return nil, nil, false
	})
	var c harness.Calls
	cfg := offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic},
		DLQTopic: dlqTopic, MaxAttempts: 1,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		ClientOpts: testenv.GroupOpts(),
		// ByPartition streams only with a window set.
		PartitionWindow: 1000,
		Handler: func(_ context.Context, r *kgo.Record) error {
			c.Add(r, "")
			if string(r.Value) == "a0" {
				return harness.ErrBoom
			}
			return nil
		},
	}
	r := harness.Start(t, ctx, cfg)
	t.Cleanup(free) // runs before Start's cleanup waits for Run
	select {
	case <-held:
	case <-time.After(30 * time.Second):
		t.Fatal("the dead letter never reached the broker")
	}
	// B finishes while the dead letter is in flight; A stalls behind it.
	testenv.Eventually(t, harness.WaitFor, func() bool {
		return testenv.Committed(t, brokers, group, topic)[1] == 1
	}, "partition 1 committed while the dead letter is in flight")
	pause(ctx, time.Second) // negative window: A does not pass the dead letter
	if n := c.Count(func(s harness.Seen) bool { return s.Partition == 0 && s.Offset == 1 }); n != 0 {
		t.Errorf("%d calls at a1 while a0's dead letter is unsettled, want none", n)
	}
	if got := testenv.Committed(t, brokers, group, topic)[0]; got != 0 {
		t.Errorf("partition 0 committed %d, want nothing past the dead letter", got)
	}
	free()
	testenv.Eventually(t, harness.WaitFor, func() bool {
		c0 := testenv.Committed(t, brokers, group, topic)
		return c0[0] == 2 && c0[1] == 1
	}, "partition 0 drained after the dead letter was acked")
	if got := len(testenv.Records(t, brokers, dlqTopic)); got != 1 {
		t.Errorf("DLQ has %d records, want 1", got)
	}
	r.Cancel()
	if err := r.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// one returns the PartitionProgress of topic/partition from a snapshot, or nil.
func one(xs []offsetkeeper.PartitionProgress, topic string, partition int32) *offsetkeeper.PartitionProgress {
	for i := range xs {
		if xs[i].Topic == topic && xs[i].Partition == partition {
			return &xs[i]
		}
	}
	return nil
}

// TestProgressNilAndUnbound proves Progress is safe while unused: a nil receiver
// and the zero value return nil from Snapshot, and a Run on the batch path holds
// the claim only while its client is created and never fills it, so its Snapshot
// stays empty while the Run is going; the batch fallback of a streaming-eligible
// Run does the same.
func TestProgressNilAndUnbound(t *testing.T) {
	var nilP *offsetkeeper.Progress
	if got := nilP.Snapshot(); got != nil {
		t.Errorf("nil receiver Snapshot = %v, want nil", got)
	}
	var zero offsetkeeper.Progress
	if got := zero.Snapshot(); got != nil {
		t.Errorf("zero value Snapshot = %v, want nil", got)
	}
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.Produce(t, "b1", 5)
	var p offsetkeeper.Progress

	// The batch path: ByPartition without a window.
	cfg := e.Cfg(func(_ context.Context, r *kgo.Record) error { return nil })
	cfg.PartitionWindow = 0 // the batch path
	cfg.Progress = &p
	r := harness.Start(t, ctx, cfg)
	testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "the batch Run to drain")
	if got := p.Snapshot(); len(got) != 0 {
		t.Errorf("batch Run Snapshot = %v, want empty", got)
	}
	r.Cancel()
	if err := r.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if got := p.Snapshot(); len(got) != 0 {
		t.Errorf("batch Run after return Snapshot = %v, want empty", got)
	}

	// The batch fallback of a streaming-eligible Run: a callback of the caller's.
	e2, ctx2 := harness.NewEnv(t, 1), harness.Ctx(t)
	e2.Produce(t, "b2", 5)
	fb := e2.Cfg(func(_ context.Context, r *kgo.Record) error { return nil })
	fb.ClientOpts = append(fb.ClientOpts, kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {}))
	fb.Progress = &p
	r2 := harness.Start(t, ctx2, fb)
	testenv.Eventually(t, harness.WaitFor, func() bool { return e2.Drained(t) }, "the fallback Run to drain")
	if got := p.Snapshot(); len(got) != 0 {
		t.Errorf("batch fallback Snapshot = %v, want empty", got)
	}
	r2.Cancel()
	if err := r2.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("fallback Run = %v, want nil", err)
	}
}

// TestProgressUnavailableHold proves the picture of a record held against an
// outage: the held record is the first unsettled one with the unavailable state
// and an age growing since its admission, the window stays full and paused, the
// held records and their bytes are counted, and the hold keeps retrying.
func TestProgressUnavailableHold(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the outage hold is streaming-only")
	}
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	const n = 8
	var rs []*kgo.Record
	for i := range n {
		rs = append(rs, &kgo.Record{Topic: topic, Partition: 0, Value: fmt.Appendf(nil, "v-%d", i)})
	}
	testenv.Produce(t, brokers, rs...)

	var p offsetkeeper.Progress
	var held atomic.Int64
	cfg := offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic},
		MaxAttempts: 3, Backoff: 100 * time.Millisecond, PartitionWindow: 2,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		ClientOpts: testenv.GroupOpts(),
		Progress:   &p,
		Handler: func(_ context.Context, r *kgo.Record) error {
			if r.Offset == 5 { // the outage: held, uncounted, never dead-lettered
				held.Add(1)
				return offsetkeeper.Unavailable(harness.ErrBoom)
			}
			return nil
		},
	}
	ctx := harness.Ctx(t)
	r := harness.Start(t, ctx, cfg)
	t.Cleanup(r.Cancel)

	var pp *offsetkeeper.PartitionProgress
	testenv.Eventually(t, harness.WaitFor, func() bool {
		pp = one(p.Snapshot(), topic, 0)
		return pp != nil && pp.State == offsetkeeper.StateUnavailable && pp.FirstUnsettledOffset == 5
	}, "offset 5 held against the outage")
	// Records 4 to 7 are the uncommitted ones whatever a commit has popped by
	// now: the window stays full while the hold keeps records beyond it, and
	// only record 4's own commit can leave the set.
	if pp.WindowRecords != 2 {
		t.Errorf("WindowRecords = %d, want 2 (the window stays full while the hold keeps records beyond it)", pp.WindowRecords)
	}
	if n := pp.WindowRecords + pp.HeldRecords; n != 3 && n != 4 {
		t.Errorf("window + held = %d records, want 3 or 4 (records 4 to 7, minus any committed prefix)", n)
	}
	if pp.BufferedBytes < 9 || pp.BufferedBytes > 12 {
		t.Errorf("BufferedBytes = %d, want 9 to 12 (the uncommitted records' bytes)", pp.BufferedBytes)
	}
	if !pp.Paused {
		t.Error("Paused = false, want true while the window is full")
	}
	if pp.Age <= 0 {
		t.Errorf("Age = %s, want a duration since the admission", pp.Age)
	}
	age1 := pp.Age
	pause(ctx, 150*time.Millisecond)
	pp2 := one(p.Snapshot(), topic, 0)
	if pp2 == nil || pp2.Age <= age1 {
		t.Errorf("Age = %s then %s, want it to grow since the admission", age1, pp2Age(pp2))
	}
	testenv.Eventually(t, harness.WaitFor, func() bool { return held.Load() >= 2 }, "the hold to retry")
	if pp3 := one(p.Snapshot(), topic, 0); pp3 == nil || (pp3.State != offsetkeeper.StateUnavailable && pp3.State != offsetkeeper.StateHandling) {
		t.Errorf("state while held = %q, want unavailable (or a try in flight)", pp3State(pp3))
	}
}

// pp2Age and pp3State keep the negative and retry assertions readable above.
func pp2Age(pp *offsetkeeper.PartitionProgress) string {
	if pp == nil {
		return "<gone>"
	}
	return pp.Age.String()
}

func pp3State(pp *offsetkeeper.PartitionProgress) string {
	if pp == nil {
		return "<gone>"
	}
	return pp.State
}

// TestProgressStates walks the states of one partition: queued behind a settled
// record the lane has not popped, handling restored at every attempt entry even
// after an outage, backoff while a counted retry waits, dead-letter while its
// produce runs, and the settled prefix beside the first unsettled offset while a
// later key holds. Snapshot is called from inside OnRetry and from inside a
// handler, with no lock held around them.
func TestProgressStates(t *testing.T) {
	t.Run("handling backoff and unavailable", func(t *testing.T) {
		if testenv.ConsumerProtocol() {
			t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the states are streaming-only")
		}
		e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
		e.ProduceKeyed(t, 0, "a", "b", "a", "b") // offsets 0..3: a-0, b-1, a-2, b-3
		var (
			p       offsetkeeper.Progress
			mu      sync.Mutex
			retryAt []string // the state seen from OnRetry, per attempt
			inHdlr  string   // the state seen from inside the blocked handler
			hAndlrd chan struct{}
		)
		hAndlrd = make(chan struct{})
		var closed sync.Once
		bCalls := atomic.Int64{}
		b3Started := atomic.Bool{}
		release := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
		// a-0's settling, which the first b-1 failure waits for: the OnRetry
		// below snapshots the first unsettled record, which is b-1 only once the
		// settled prefix has advanced past a-0 on its own lane.
		a0Settled := make(chan struct{})
		var a0Once sync.Once
		cfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
			switch string(r.Value) {
			case "a-0", "a-2":
				return nil
			case "b-1":
				switch bCalls.Add(1) {
				case 1:
					select {
					case <-a0Settled:
					case <-hctx.Done():
						return hctx.Err()
					}
					return harness.ErrBoom // a counted retry: backoff
				case 2:
					return offsetkeeper.Unavailable(harness.ErrBoom) // a hold: unavailable
				default:
					// The third try: handling must be restored at the attempt
					// entry, before the slot wait, after both of those.
					mu.Lock()
					inHdlr = one(p.Snapshot(), e.Topic, 0).State
					mu.Unlock()
					closed.Do(func() { close(hAndlrd) })
					<-release
					return nil
				}
			default: // b-3: the lane is serial, it must not start
				b3Started.Store(true)
				return nil
			}
		})
		cfg.Ordering = offsetkeeper.ByKey
		cfg.Progress = &p
		cfg.Hooks.OnSettled = func(ev offsetkeeper.SettleEvent) {
			if ev.Offset == 0 {
				a0Once.Do(func() { close(a0Settled) })
			}
		}
		cfg.Hooks.OnRetry = func(ev offsetkeeper.RetryEvent) {
			// Snapshot from inside OnRetry: the phase is set before the hook.
			mu.Lock()
			retryAt = append(retryAt, one(p.Snapshot(), e.Topic, 0).State)
			mu.Unlock()
		}
		r := harness.Start(t, ctx, cfg)
		t.Cleanup(r.Cancel)
		select {
		case <-hAndlrd:
		case <-time.After(harness.WaitFor):
			t.Fatal("the blocked handler never started")
		}
		mu.Lock()
		gotRetry := slices.Clone(retryAt)
		gotHdlr := inHdlr
		mu.Unlock()
		if !slices.Equal(gotRetry, []string{offsetkeeper.StateBackoff, offsetkeeper.StateUnavailable}) {
			t.Errorf("states seen from OnRetry = %v, want [backoff unavailable]", gotRetry)
		}
		if gotHdlr != offsetkeeper.StateHandling {
			t.Errorf("state seen from the third handler try = %q, want handling", gotHdlr)
		}
		// The settled prefix and the first unsettled record: a-0 settled before
		// the holder, a-2 settled past it but not in the prefix.
		pp := one(p.Snapshot(), e.Topic, 0)
		if pp == nil || pp.FirstUnsettledOffset != 1 || pp.SettledPrefixRecords != 1 || pp.State != offsetkeeper.StateHandling {
			t.Errorf("snapshot = %+v, want first unsettled 1, prefix 1, handling", pp)
		}
		if pp != nil && pp.WindowRecords != 4 {
			t.Errorf("WindowRecords = %d, want 4", pp.WindowRecords)
		}
		if b3Started.Load() {
			t.Error("b-3 started while b-1 was held")
		}
		releaseOnce.Do(func() { close(release) })
		testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "everything drained")
	})

	t.Run("queued", func(t *testing.T) {
		if testenv.ConsumerProtocol() {
			t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the states are streaming-only")
		}
		e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
		e.Produce(t, "q1", 2)
		var (
			p         offsetkeeper.Progress
			mu        sync.Mutex
			gotState  string
			gotUnset  int64
			firstDone sync.Once
		)
		release := make(chan struct{})
		var releaseOnce sync.Once
		cfg := e.Cfg(func(_ context.Context, r *kgo.Record) error { return nil })
		cfg.Progress = &p
		cfg.Hooks.OnSettled = func(offsetkeeper.SettleEvent) {
			firstDone.Do(func() {
				// The lane is stuck in this hook, so the record behind the
				// settled one is still in the lane queue: queued, not popped.
				pp := one(p.Snapshot(), e.Topic, 0)
				mu.Lock()
				if pp != nil {
					gotState, gotUnset = pp.State, pp.FirstUnsettledOffset
				}
				mu.Unlock()
				<-release
			})
		}
		r := harness.Start(t, ctx, cfg)
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(release) })
			r.Cancel()
		})
		testenv.Eventually(t, harness.WaitFor, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return gotState != ""
		}, "the hook to snapshot")
		mu.Lock()
		gs, gu := gotState, gotUnset
		mu.Unlock()
		if gs != offsetkeeper.StateQueued || gu != 1 {
			t.Errorf("state = %q, first unsettled = %d, want queued and 1", gs, gu)
		}
		releaseOnce.Do(func() { close(release) }) // before the drain wait: the hook holds the lane
		testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "everything drained")
	})

	t.Run("dead-letter", func(t *testing.T) {
		if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
			t.Skip("holds the Produce response with kfake's SleepControl; a real broker cannot be told to")
		}
		if testenv.ConsumerProtocol() {
			t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the states are streaming-only")
		}
		cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
		brokers := cluster.ListenAddrs()
		topic, dlqTopic, group := testenv.Topic(t, brokers, 1), testenv.Topic(t, brokers, 1), testenv.Group(t)
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("a0")})
		held, release := make(chan struct{}), make(chan struct{})
		var heldOnce, releaseOnce sync.Once
		cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
			heldOnce.Do(func() { close(held) })
			cluster.SleepControl(func() { <-release })
			return nil, nil, false
		})
		var p offsetkeeper.Progress
		cfg := offsetkeeper.Config{
			Brokers: brokers, Group: group, Topics: []string{topic},
			DLQTopic: dlqTopic, MaxAttempts: 1, PartitionWindow: 1000,
			Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
			ClientOpts: testenv.GroupOpts(),
			Progress:   &p,
			Handler:    func(_ context.Context, r *kgo.Record) error { return harness.ErrBoom },
		}
		r := harness.Start(t, ctx, cfg)
		// Runs before Start's cleanup, so a failed wait still releases the produce.
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
		t.Cleanup(r.Cancel)
		<-heldOrDie(t, held)
		pp := one(p.Snapshot(), topic, 0)
		if pp == nil || pp.State != offsetkeeper.StateDeadLetter || pp.FirstUnsettledOffset != 0 {
			t.Errorf("snapshot = %+v, want dead-letter at offset 0", pp)
		}
		releaseOnce.Do(func() { close(release) })
		testenv.Eventually(t, harness.WaitFor, func() bool {
			return len(testenv.Records(t, brokers, dlqTopic)) == 1 && testenv.Committed(t, brokers, group, topic)[0] == 1
		}, "the dead letter to land and commit")
		r.Cancel()
		if err := r.Wait(t, harness.WaitFor); err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	})
}

// heldOrDie returns ch, failing t if it does not close within WaitFor.
func heldOrDie(t *testing.T, ch <-chan struct{}) <-chan struct{} {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(harness.WaitFor):
		t.Fatal("the held event never fired")
	}
	return ch
}

// TestProgressWaitingForCommit proves the state between a fully settled window
// and its confirmed commit: the partition waits for the commit, nothing is
// unsettled, the checkpoint is still this era's first one, and the confirmed
// offset moves once the reply lands.
func TestProgressWaitingForCommit(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); waiting for the commit is streaming-only")
	}
	cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
	brokers := cluster.ListenAddrs()
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	const n = 3
	var rs []*kgo.Record
	for i := range n {
		rs = append(rs, &kgo.Record{Topic: topic, Partition: 0, Value: fmt.Appendf(nil, "v-%d", i)})
	}
	testenv.Produce(t, brokers, rs...)
	held, release := make(chan struct{}), make(chan struct{})
	var heldOnce, releaseOnce sync.Once
	cluster.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		heldOnce.Do(func() { close(held) })
		cluster.SleepControl(func() { <-release })
		return nil, nil, false
	})
	var p offsetkeeper.Progress
	cfg := offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic},
		PartitionWindow: 1000,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		ClientOpts:      testenv.GroupOpts(),
		Progress:        &p,
		Handler:         func(_ context.Context, r *kgo.Record) error { return nil },
	}
	r := harness.Start(t, ctx, cfg)
	// Runs before Start's cleanup, so a failed wait still releases the commit.
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	t.Cleanup(r.Cancel)
	<-heldOrDie(t, held) // the commit request is in flight
	var pp *offsetkeeper.PartitionProgress
	testenv.Eventually(t, harness.WaitFor, func() bool {
		pp = one(p.Snapshot(), topic, 0)
		return pp != nil && pp.State == offsetkeeper.StateWaitingCommit &&
			pp.FirstUnsettledOffset == -1 && pp.SettledPrefixRecords == n &&
			pp.WindowRecords == n && !pp.Confirmed && pp.ConfirmedNextOffset == 0
	}, "the settled window to wait for its commit")
	releaseOnce.Do(func() { close(release) })
	testenv.Eventually(t, harness.WaitFor, func() bool {
		pp = one(p.Snapshot(), topic, 0)
		return pp != nil && pp.Confirmed && pp.ConfirmedNextOffset == n
	}, "the commit to confirm")
	r.Cancel()
	if err := r.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// TestProgressRevokeAndLoss proves a revoked partition leaves the snapshot at
// once, before its drain ends and its final commit, and a reassignment starts a
// fresh era whose checkpoint this Run has not confirmed, whatever the broker
// holds. Two partitions and a second member make the group move one of them:
// the snapshot is called while A still drains the revoked one.
func TestProgressRevokeAndLoss(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the handoff needs the streaming revoke")
	}
	e, ctx := harness.NewEnv(t, 2), harness.Ctx(t)
	e.Produce(t, "r1", 3)
	var p offsetkeeper.Progress
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	aCfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
		if r.Partition == 0 && r.Offset == 0 { // hold one record of one partition
			select {
			case <-release:
			case <-hctx.Done():
				return hctx.Err()
			}
		}
		return nil
	})
	aCfg.DrainTimeout = 2 * time.Second
	aCfg.Progress = &p
	a := harness.Start(t, ctx, aCfg)
	testenv.Eventually(t, harness.WaitFor, func() bool {
		pp := one(p.Snapshot(), e.Topic, 0)
		return pp != nil && pp.State == offsetkeeper.StateHandling && pp.FirstUnsettledOffset == 0
	}, "A to hold offset 0 of partition 0")

	b := harness.Start(t, ctx, e.Cfg(func(_ context.Context, r *kgo.Record) error { return nil }))
	// A's revoke tears the moved era down at once: the snapshot drops it while
	// A still runs with the partition it keeps (the held one, or the other).
	// Which one moved is the balancer's choice: the one the snapshot no longer shows.
	var moved int32
	a.Until(t, "A to be revoked of a partition", func() bool {
		snap := p.Snapshot()
		if len(snap) != 1 {
			return false
		}
		moved = 1 - snap[0].Partition
		return true
	})
	if !a.Running() {
		t.Fatal("A exited while draining a revoked partition")
	}
	releaseOnce.Do(func() { close(release) }) // let A's kept partition drain
	testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "both members to drain the topic")
	b.Cancel()
	if err := b.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("member B exit error: %v", err)
	}
	// Both partitions are back. The moved one starts a fresh era whose
	// checkpoint this Run has not confirmed, whatever the broker holds from B;
	// the kept one never left, so it keeps its era and its confirmation.
	a.Until(t, "A to own both partitions again", func() bool { return len(p.Snapshot()) == 2 })
	if pp := one(p.Snapshot(), e.Topic, moved); pp.Confirmed || pp.ConfirmedNextOffset != 0 {
		t.Errorf("fresh era of partition %d: Confirmed = %v, ConfirmedNextOffset = %d, want false and 0", moved, pp.Confirmed, pp.ConfirmedNextOffset)
	}
	for _, n := range []int32{0, 1} {
		if pp := one(p.Snapshot(), e.Topic, n); pp.State != offsetkeeper.StateIdle || pp.FirstUnsettledOffset != -1 {
			t.Errorf("state of partition %d = %q at %d, want idle at -1 (everything committed, nothing left to handle)", n, pp.State, pp.FirstUnsettledOffset)
		}
	}
	a.Cancel()
	if err := a.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// TestProgressAfterRun proves the snapshot is empty once the Run returns, both
// after a normal end and after a cancel, and that Snapshot stays callable from
// hooks during the shutdown drain, which shows none of its final commits.
func TestProgressAfterRun(t *testing.T) {
	t.Run("normal", func(t *testing.T) {
		if testenv.ConsumerProtocol() {
			t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the snapshot is streaming-only")
		}
		e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
		e.Produce(t, "a1", 3)
		var (
			p       offsetkeeper.Progress
			mu      sync.Mutex
			drainNs int // Snapshot results seen from OnDrain, which fires in the shutdown drain
		)
		hook := func() {
			mu.Lock()
			drainNs += len(p.Snapshot())
			mu.Unlock()
		}
		cfg := e.Cfg(func(_ context.Context, r *kgo.Record) error { return nil })
		cfg.Progress = &p
		cfg.Hooks.OnDrain = func(offsetkeeper.DrainEvent) { hook() }
		r := harness.Start(t, ctx, cfg)
		testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "everything drained")
		r.Cancel()
		if err := r.Wait(t, harness.WaitFor); err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
		mu.Lock()
		n := drainNs
		mu.Unlock()
		if n != 0 {
			t.Errorf("hooks saw %d partitions during the shutdown drain, want 0", n)
		}
		if got := p.Snapshot(); len(got) != 0 {
			t.Errorf("Snapshot after the Run returned = %v, want empty", got)
		}
	})

	t.Run("held", func(t *testing.T) {
		if testenv.ConsumerProtocol() {
			t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the snapshot is streaming-only")
		}
		e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
		e.Produce(t, "a2", 2)
		var p offsetkeeper.Progress
		held := make(chan struct{})
		once := sync.Once{}
		cfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
			once.Do(func() { close(held) })
			<-hctx.Done()
			return hctx.Err()
		})
		cfg.Progress = &p
		r := harness.Start(t, ctx, cfg)
		heldOrDie(t, held)
		if pp := one(p.Snapshot(), e.Topic, 0); pp == nil || pp.State != offsetkeeper.StateHandling {
			t.Errorf("snapshot = %+v, want the held record handling", pp)
		}
		r.Cancel() // the shutdown drains the held record and commits nothing past it
		if err := r.Wait(t, harness.WaitFor); err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
		if got := p.Snapshot(); len(got) != 0 {
			t.Errorf("Snapshot after the cancelled Run = %v, want empty", got)
		}
	})
}

// TestProgressReuse proves one Progress serves sequential Runs: a second Run
// returns an error before it creates a client while the first holds it, and
// once the first has returned, the next Run claims it again. Both run under
// -race: the claim is dropped on every way out of Run.
func TestProgressReuse(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the claim is streaming-only")
	}
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.Produce(t, "s1", 3)
	var p offsetkeeper.Progress
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	cfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
		if r.Offset == 0 {
			select {
			case <-release:
			case <-hctx.Done():
				return hctx.Err()
			}
		}
		return nil
	})
	cfg.Progress = &p
	r := harness.Start(t, ctx, cfg)
	t.Cleanup(r.Cancel)
	testenv.Eventually(t, harness.WaitFor, func() bool {
		pp := one(p.Snapshot(), e.Topic, 0)
		return pp != nil && pp.State == offsetkeeper.StateHandling
	}, "the first Run to hold offset 0")

	// A second Run while the first holds the Progress: an error, before any
	// client is created.
	ctx2, cancel2 := context.WithTimeout(ctx, 10*time.Second)
	defer cancel2()
	err := offsetkeeper.Run(ctx2, cfg)
	if err == nil {
		t.Fatal("Run with an in-use Config.Progress = nil, want an error")
	}
	harness.MustContain(t, "the second Run error", err.Error(), "Config.Progress is in use")

	releaseOnce.Do(func() { close(release) })
	testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "the first Run to drain")
	r.Cancel()
	if err := r.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("first Run = %v, want nil", err)
	}

	// The next Run claims it again.
	e.Produce(t, "s2", 2)
	r2 := harness.Start(t, ctx, cfg)
	testenv.Eventually(t, harness.WaitFor, func() bool {
		pp := one(p.Snapshot(), e.Topic, 0)
		return pp != nil && pp.Confirmed && pp.ConfirmedNextOffset == 5
	}, "the second Run to claim the Progress and commit")
	r2.Cancel()
	if err := r2.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("second Run = %v, want nil", err)
	}
}

// snapErr calls Snapshot from its Unwrap: errors.As and errors.Is walk an
// error's chain, so a Snapshot that took a lock around a caller error's methods
// would deadlock here instead of returning.
type snapErr struct {
	p     *offsetkeeper.Progress
	calls atomic.Int64
}

func (e *snapErr) Error() string { return "snapshot from Unwrap" }
func (e *snapErr) Unwrap() error {
	e.calls.Add(1)
	e.p.Snapshot()
	return nil
}

// TestProgressSnapshotFromUnwrap proves Snapshot is callable from an error's
// Unwrap, which the retry path reaches while it judges the error: no lock is
// held around caller code.
func TestProgressSnapshotFromUnwrap(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the snapshot is streaming-only")
	}
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.Produce(t, "u1", 1)
	var p offsetkeeper.Progress
	se := &snapErr{p: &p}
	calls := atomic.Int64{}
	cfg := e.Cfg(func(_ context.Context, r *kgo.Record) error {
		if calls.Add(1) == 1 {
			return se // judged by isUnavailable, whose errors.As walks Unwrap
		}
		return nil
	})
	cfg.Progress = &p
	r := harness.Start(t, ctx, cfg)
	t.Cleanup(r.Cancel)
	testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "the record to settle on its second attempt")
	if se.calls.Load() == 0 {
		t.Error("Unwrap never called Snapshot")
	}
	r.Cancel()
	if err := r.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// clientCounter counts the clients a Run creates, as a caller's kgo hook.
type clientCounter struct{ n *atomic.Int64 }

func (h *clientCounter) OnNewClient(*kgo.Client) { h.n.Add(1) }

// TestProgressConcurrentClaim proves two concurrent Runs on one Progress create
// only one client: the claim is taken atomically before the client exists, so
// the loser returns the in-use error without creating a client or joining the
// group, and the winner keeps the claim until the Run ends. The claim is not
// streaming-only — concurrent batch startups race for it too, and one of them
// can lose it — but this test waits for the snapshot, which only a streaming
// Run fills.
func TestProgressConcurrentClaim(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the claim is taken on both paths, but the snapshot wait needs the streaming path")
	}
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.Produce(t, "c1", 3)
	var p offsetkeeper.Progress
	var created atomic.Int64
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	cfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
		select {
		case <-release:
			return nil
		case <-hctx.Done():
			return hctx.Err()
		}
	})
	cfg.ClientOpts = append(cfg.ClientOpts, kgo.WithHooks(&clientCounter{n: &created}))
	cfg.Progress = &p
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	start := make(chan struct{})
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			errs <- offsetkeeper.Run(cctx, cfg)
		}()
	}
	close(start)
	// The winner holds the Progress and its partition until released; the loser
	// returns the in-use error however the race falls.
	testenv.Eventually(t, harness.WaitFor, func() bool {
		return one(p.Snapshot(), e.Topic, 0) != nil
	}, "the winner to own the partition")
	testenv.Eventually(t, harness.WaitFor, func() bool { return len(errs) == 1 }, "the loser to return")
	err := <-errs
	if err == nil {
		t.Fatal("the losing Run = nil, want the in-use error")
	}
	harness.MustContain(t, "the losing Run error", err.Error(), "Config.Progress is in use")
	if n := created.Load(); n != 1 {
		t.Errorf("%d clients created by the two Runs, want 1: the loser must not create one", n)
	}
	releaseOnce.Do(func() { close(release) })
	testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "everything drained")
	cancel()
	if err := <-errs; err != nil {
		t.Fatalf("the winning Run = %v, want nil", err)
	}
}

// TestProgressSnapshotWhileRunning proves Snapshot is safe under -race when one
// goroutine hammers it from before the Run starts until the Run returns, while
// the Run claims and releases the Progress and fills the snapshot.
func TestProgressSnapshotWhileRunning(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.Produce(t, "w1", 3)
	var p offsetkeeper.Progress
	cfg := e.Cfg(func(_ context.Context, r *kgo.Record) error { return nil })
	cfg.Progress = &p
	stop, fin := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(fin)
		for {
			select {
			case <-stop:
				return
			default:
				p.Snapshot()
			}
		}
	}()
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- offsetkeeper.Run(cctx, cfg) }()
	testenv.Eventually(t, harness.WaitFor, func() bool { return e.Drained(t) }, "everything drained")
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	close(stop)
	<-fin
}

// TestExampleProgressStreams proves the published ExampleProgress config takes
// the streaming path: it sets Config.PartitionWindow, because a ByPartition Run
// without a window keeps the batch path and never fills the Progress. The test
// runs exampleProgressConfig, the config the example itself runs.
func TestExampleProgressStreams(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the example streams")
	}
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	var p offsetkeeper.Progress
	held, release := make(chan struct{}), make(chan struct{})
	var heldOnce, releaseOnce sync.Once
	cfg := exampleProgressConfig(&p, func(context.Context, *kgo.Record) error {
		heldOnce.Do(func() { close(held) })
		<-release
		return nil
	})
	cfg.Brokers, cfg.Topics, cfg.Group = brokers, []string{topic}, group
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("x")})
	ctx, cancel := context.WithCancel(harness.Ctx(t))
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- offsetkeeper.Run(ctx, cfg) }()
	select {
	case <-held:
	case <-time.After(harness.WaitFor):
		t.Fatal("the handler never started")
	}
	if got := p.Snapshot(); len(got) != 1 || got[0].State != offsetkeeper.StateHandling {
		t.Errorf("the example config's Snapshot while a record is held = %+v, want one partition handling: the example must set PartitionWindow so the Run streams", got)
	}
	releaseOnce.Do(func() { close(release) })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// BenchmarkProgressRecord times the per-record cost of Config.Progress against
// the same streaming Run without it: the phase cell every admitted record
// allocates and its atomic phase stores. Produce and the group commit are timed
// too, as in BenchmarkKeyLanes, so the difference between the sub-benchmarks is
// the Progress path alone. Settings: kfake, one partition, a nil handler cost,
// benchRecords per iteration; run with -benchtime=5x so every case gets the
// same iteration count.
func BenchmarkProgressRecord(b *testing.B) {
	for _, set := range []bool{false, true} {
		name := "Progress-nil"
		if set {
			name = "Progress-set"
		}
		b.Run(name, func(b *testing.B) { benchProgressRecord(b, set) })
	}
}

func benchProgressRecord(b *testing.B, set bool) {
	brokers := testenv.Brokers(b)
	topic, group := testenv.Topic(b, brokers, 1), testenv.Group(b)
	var handled, want atomic.Int64
	var progress offsetkeeper.Progress
	cfg := offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic},
		MaxAttempts: 3, PartitionWindow: 1000,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		ClientOpts: testenv.GroupOpts(),
		Handler:    func(_ context.Context, r *kgo.Record) error { handled.Add(1); return nil },
	}
	if set {
		cfg.Progress = &progress
	}
	ctx, cancel := context.WithTimeout(context.Background(), benchTimeout)
	defer cancel()
	runDone := make(chan struct{})
	var runErr error
	go func() { runErr = offsetkeeper.Run(ctx, cfg); close(runDone) }()
	b.Cleanup(func() {
		cancel()
		<-runDone
		if runErr != nil {
			b.Errorf("Run returned %v", runErr)
		}
	})
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(cl.Close)
	produce := func(n int) {
		rs := make([]*kgo.Record, n)
		for i := range rs {
			rs[i] = &kgo.Record{Topic: topic, Partition: 0, Value: fmt.Appendf(nil, "v-%d", i)}
		}
		want.Add(int64(n))
		if err := cl.ProduceSync(ctx, rs...).FirstErr(); err != nil {
			b.Fatal(err)
		}
	}
	wait := func() {
		for handled.Load() < want.Load() {
			select {
			case <-time.After(2 * time.Millisecond):
			case <-runDone:
				b.Fatalf("Run stopped early: %v", runErr)
			case <-ctx.Done():
				b.Fatalf("not all records handled within %s", benchTimeout)
			}
		}
	}
	produce(8)
	wait() // the group join and the first poll are not part of the measurement
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		produce(benchRecords)
		wait()
	}
	ns := b.Elapsed()
	b.ReportMetric(float64(ns)/float64(b.N*benchRecords), "ns/record")
}
