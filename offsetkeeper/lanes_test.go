package offsetkeeper_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// byKey returns e's config with key lanes on.
func byKey(e harness.Env, h offsetkeeper.Handler) offsetkeeper.Config {
	cfg := e.Cfg(h)
	cfg.Ordering = offsetkeeper.ByKey
	return cfg
}

// laneCheck flags a lane entered while it is already running, or out of offset order.
type laneCheck struct {
	mu   sync.Mutex
	in   map[string]int
	last map[string]int64
	bad  []string
}

func (c *laneCheck) enter(lane string, off int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.in == nil {
		c.in, c.last = map[string]int{}, map[string]int64{}
	}
	if c.in[lane]++; c.in[lane] > 1 {
		c.bad = append(c.bad, fmt.Sprintf("lane %q ran two handlers at once (offset %d)", lane, off))
	}
	if prev, ok := c.last[lane]; ok && off < prev {
		c.bad = append(c.bad, fmt.Sprintf("lane %q handled offset %d after %d", lane, off, prev))
	}
	c.last[lane] = off
}

func (c *laneCheck) exit(lane string) {
	c.mu.Lock()
	c.in[lane]--
	c.mu.Unlock()
}

func (c *laneCheck) note(s string) {
	c.mu.Lock()
	c.bad = append(c.bad, s)
	c.mu.Unlock()
}

func (c *laneCheck) problems() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.bad...)
}

// meet blocks each caller of wait until n have arrived: it proves n handlers ran at once.
type meet struct {
	n    atomic.Int32
	want int32
	ch   chan struct{}
}

func newMeet(want int) *meet { return &meet{want: int32(want), ch: make(chan struct{})} }

func (m *meet) wait(ctx context.Context) bool {
	if m.n.Add(1) == m.want {
		close(m.ch)
	}
	select {
	case <-m.ch:
		return true
	case <-time.After(5 * time.Second):
		return false
	case <-ctx.Done():
		return false
	}
}

// pause is a context-aware short wait. The remaining uses are negative windows: a
// wrongly overlapping or wrongly admitted handler is not an event we can await,
// so the test holds a handler open or waits briefly for it to show.
func pause(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// Keys a, b and c each run one at a time in offset order, and different keys run
// together: the first record of a and of b wait for each other.
func TestKeyOrder(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	var keys []string
	for range 20 {
		keys = append(keys, "a", "b", "c")
	}
	e.ProduceKeyed(t, 0, keys...)
	var chk laneCheck
	var c harness.Calls
	together := newMeet(2)
	r := harness.Start(t, ctx, byKey(e, func(ctx context.Context, rec *kgo.Record) error {
		c.Add(rec, "")
		lane := string(rec.Key)
		chk.enter(lane, rec.Offset)
		defer chk.exit(lane)
		if rec.Offset < 2 && !together.wait(ctx) { // a-0 and b-0
			chk.note("keys a and b never ran at the same time")
		}
		pause(ctx, time.Millisecond)
		return nil
	}))
	r.Until(t, "partition drained", func() bool { return e.Drained(t) })
	for _, p := range chk.problems() {
		t.Error(p)
	}
	if n := c.Total(); n != 60 {
		t.Errorf("handled %d records, want 60", n)
	}
}

// All nil-key records of a partition are one serial lane; an empty non-nil key is
// a different lane, so the two run together.
func TestKeylessSerialLane(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	var rs []*kgo.Record
	for i := range 10 {
		rs = append(rs,
			&kgo.Record{Topic: e.Topic, Value: fmt.Appendf(nil, "nil-%d", i)},
			&kgo.Record{Topic: e.Topic, Key: []byte{}, Value: fmt.Appendf(nil, "empty-%d", i)})
	}
	testenv.Produce(t, e.Brokers, rs...)
	var chk laneCheck
	var c harness.Calls
	together := newMeet(2)
	r := harness.Start(t, ctx, byKey(e, func(ctx context.Context, rec *kgo.Record) error {
		c.Add(rec, "")
		lane := "nil"
		if rec.Key != nil {
			lane = "empty"
		}
		chk.enter(lane, rec.Offset)
		defer chk.exit(lane)
		if rec.Offset < 2 && !together.wait(ctx) {
			chk.note("the nil lane and the empty-key lane never ran at the same time")
		}
		pause(ctx, time.Millisecond)
		return nil
	}))
	r.Until(t, "partition drained", func() bool { return e.Drained(t) })
	for _, p := range chk.problems() {
		t.Error(p)
	}
	if n := c.Total(); n != 20 {
		t.Errorf("handled %d records, want 20", n)
	}
}

// MaxConcurrency=3 over 6 keys on each of two partitions: three handlers run in
// the whole Run, a fourth never does (a bound per partition would allow six).
func TestMaxConcurrencyBound(t *testing.T) {
	e, ctx := harness.NewEnv(t, 2), harness.Ctx(t)
	for p := range int32(2) {
		var keys []string
		for i := range 6 {
			keys = append(keys, fmt.Sprintf("p%dk%d", p, i))
		}
		e.ProduceKeyed(t, p, keys...)
	}
	var cur, peak atomic.Int32
	full, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cfg := byKey(e, func(ctx context.Context, _ *kgo.Record) error {
		n := cur.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		if n == 3 {
			once.Do(func() { close(full) })
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
		cur.Add(-1)
		return nil
	})
	cfg.MaxConcurrency = 3
	r := harness.Start(t, ctx, cfg)
	r.Until(t, "three handlers running", func() bool { return closed(full) })
	pause(ctx, 200*time.Millisecond) // negative window: time for a wrongly admitted fourth handler to show
	if got := peak.Load(); got != 3 {
		t.Errorf("peak concurrent handlers = %d, want 3 (MaxConcurrency)", got)
	}
	close(release)
	r.Until(t, "partition drained", func() bool { return e.Drained(t) })
	if got := peak.Load(); got != 3 {
		t.Errorf("peak concurrent handlers = %d after the run, want 3", got)
	}
}

// A zero-length key comes back from the broker as non-nil, and a nil key as nil:
// guarantee 9 treats them as different lanes.
func TestEmptyKeyArrivesNonNil(t *testing.T) {
	e := harness.NewEnv(t, 1)
	testenv.Produce(t, e.Brokers,
		&kgo.Record{Topic: e.Topic, Value: []byte("nil")},
		&kgo.Record{Topic: e.Topic, Key: []byte{}, Value: []byte("empty")})
	recs := testenv.Records(t, e.Brokers, e.Topic)
	if len(recs) != 2 {
		t.Fatalf("read %d records, want 2", len(recs))
	}
	if recs[0].Key != nil || recs[1].Key == nil || len(recs[1].Key) != 0 {
		t.Errorf("keys = %#v, %#v, want nil then a non-nil empty slice", recs[0].Key, recs[1].Key)
	}
}

// Key a retries and is dead-lettered while keys b run to completion; a's next
// record waits for the dead letter and then runs.
func TestFailingKeyIsolated(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	dlqTopic := testenv.Topic(t, e.Brokers, 1)
	e.ProduceKeyed(t, 0, "a", "a", "b", "b", "b", "b", "b") // a-0 is the poison
	var c harness.Calls
	var bDone atomic.Int32
	allB, aStarted := make(chan struct{}), make(chan struct{})
	var startedOnce sync.Once
	var attempts atomic.Int32
	var blocked atomic.Bool
	cfg := byKey(e, func(ctx context.Context, rec *kgo.Record) error {
		c.Add(rec, "")
		switch string(rec.Key) {
		case "b":
			select { // b waits for a's first attempt: a lane that holds up the others shows either way round
			case <-aStarted:
			case <-time.After(5 * time.Second):
				blocked.Store(true)
			case <-ctx.Done():
			}
			if bDone.Add(1) == 5 {
				close(allB)
			}
		case "a":
			if rec.Offset != 0 {
				return nil
			}
			startedOnce.Do(func() { close(aStarted) })
			if attempts.Add(1) == 2 { // mid-retry, every b must still get through
				select {
				case <-allB:
				case <-time.After(5 * time.Second):
					blocked.Store(true)
				case <-ctx.Done():
				}
			}
			return harness.ErrBoom
		}
		return nil
	})
	cfg.DLQTopic = dlqTopic
	r := harness.Start(t, ctx, cfg)
	r.Until(t, "partition drained", func() bool { return e.Drained(t) })
	if blocked.Load() {
		t.Error("keys b did not finish while key a was retrying: a's failure blocked other lanes")
	}
	if n := c.Offset(0); n != 3 {
		t.Errorf("a-0 handled %d times, want MaxAttempts=3", n)
	}
	for off := int64(1); off < 7; off++ {
		if n := c.Offset(off); n != 1 {
			t.Errorf("offset %d handled %d times, want once", off, n)
		}
	}
	if got := c.Offsets(0); slices.Index(got, 1) < lastIndexOf(got, 0) {
		t.Errorf("handler offsets %v: a-1 ran before a-0's attempts were over", got)
	}
	recs := testenv.Records(t, e.Brokers, dlqTopic)
	if len(recs) != 1 || string(recs[0].Value) != "a-0" {
		t.Errorf("DLQ has %d records, want exactly one, a-0", len(recs))
	}
}

func lastIndexOf(xs []int64, x int64) int {
	for i := len(xs) - 1; i >= 0; i-- {
		if xs[i] == x {
			return i
		}
	}
	return -1
}

// With key lanes the DLQ ack still precedes the first commit, and a DLQ write
// that fails leaves the source unsettled.
func TestKeyedDLQConfirmedBeforeCommit(t *testing.T) {
	t.Run("ack before commit", func(t *testing.T) {
		e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
		dlqTopic := testenv.Topic(t, e.Brokers, 1)
		e.ProduceKeyed(t, 0, "a", "b", "c") // a-0 is the poison; every commit covers it
		log := &eventLog{}
		cfg := byKey(e, func(_ context.Context, rec *kgo.Record) error {
			if rec.Offset == 0 {
				return harness.ErrBoom
			}
			return nil
		})
		cfg.DLQTopic = dlqTopic
		cfg.ClientOpts = append(cfg.ClientOpts, kgo.WithHooks(log))
		r := harness.Start(t, ctx, cfg)
		r.Until(t, "source drained", func() bool { return e.Drained(t) })
		// The broker checkpoint is visible before OnBrokerWrite logs the commit:
		// wait for the commit event, then compare the two positions below.
		testenv.Eventually(t, 10*time.Second, func() bool {
			for _, ev := range log.snapshot() {
				if ev == "commit" {
					return true
				}
			}
			return false
		}, "the commit event")
		ack, commit := -1, -1
		for i, ev := range log.snapshot() {
			switch {
			case ev == "ack:"+dlqTopic && ack < 0:
				ack = i
			case ev == "commit" && commit < 0:
				commit = i
			}
		}
		if ack < 0 || commit < 0 || ack > commit {
			t.Errorf("want DLQ ack before first OffsetCommit, got events %v", log.snapshot())
		}
	})
	t.Run("dlq write fails", func(t *testing.T) {
		e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
		e.ProduceKeyed(t, 0, "a", "b", "c") // b-1 is the poison
		var c harness.Calls
		deleted := make(chan struct{})
		cfg := byKey(e, func(_ context.Context, rec *kgo.Record) error {
			c.Add(rec, "")
			select {
			case <-deleted:
			case <-ctx.Done():
			}
			if rec.Offset == 1 {
				return harness.ErrBoom
			}
			return nil
		})
		cfg.DLQTopic = testenv.Topic(t, e.Brokers, 1) // there at the start, gone by the first dead letter
		cfg.ClientOpts = append(cfg.ClientOpts, kgo.UnknownTopicRetries(1))
		run := harness.Start(t, ctx, cfg)
		run.Until(t, "the first handler call", func() bool { return c.Total() > 0 })
		testenv.DeleteTopic(t, e.Brokers, cfg.DLQTopic)
		close(deleted)
		err := run.Wait(t, harness.WaitFor)
		if err == nil {
			t.Fatal("Run returned nil though the DLQ write failed")
		}
		harness.MustContain(t, "Run error", err.Error(), fmt.Sprintf("%s/0 offset 1", e.Topic))
		// Offset 0 settled before the poison; 1 is unsettled, so the prefix stops at 1.
		if got := e.Committed(t)[0]; got != 1 {
			t.Errorf("committed %d, want exactly 1 (offset 1's DLQ write failed)", got)
		}
	})
}

// ackGate holds the ack of the first record produced to topic until release is
// closed, so a test sees what runs while a dead letter is in flight. acked is set
// once the ack goes through.
type ackGate struct {
	topic         string
	held, release chan struct{}
	once          sync.Once
	acked         atomic.Bool
}

func (g *ackGate) OnProduceRecordUnbuffered(r *kgo.Record, err error) {
	if r.Topic != g.topic || err != nil {
		return
	}
	g.once.Do(func() { close(g.held) })
	select {
	case <-g.release:
	case <-time.After(10 * time.Second):
	}
	g.acked.Store(true)
}

// With one slot: a-0's dead letter holds none, so b-2 runs while the ack is held,
// and a-1, the next record of a's lane, waits for that ack.
func TestDLQHoldsNoSlotAndWaitsForAck(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	dlqTopic := testenv.Topic(t, e.Brokers, 1)
	e.ProduceKeyed(t, 0, "a", "a", "b") // a-0 is the poison
	g := &ackGate{topic: dlqTopic, held: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(g.release) }) }
	t.Cleanup(release)
	var c harness.Calls
	bDone := make(chan struct{})
	var a1BeforeAck atomic.Bool
	cfg := byKey(e, func(_ context.Context, rec *kgo.Record) error {
		c.Add(rec, "")
		switch rec.Offset {
		case 0:
			return harness.ErrBoom
		case 1:
			a1BeforeAck.Store(!g.acked.Load())
		case 2:
			close(bDone)
		}
		return nil
	})
	cfg.DLQTopic, cfg.MaxConcurrency = dlqTopic, 1
	cfg.ClientOpts = append(cfg.ClientOpts, kgo.WithHooks(g))
	r := harness.Start(t, ctx, cfg)
	r.Until(t, "the dead letter in flight", func() bool { return closed(g.held) })
	r.Until(t, "b-2 handled while the dead letter is unacked", func() bool { return closed(bDone) })
	pause(ctx, 100*time.Millisecond) // negative window: a-1 wrongly started before the ack would have run by now
	if n := c.Offset(1); n != 0 {
		t.Errorf("a-1 handled %d times before a-0's dead letter was acked", n)
	}
	release()
	r.Until(t, "partition drained", func() bool { return e.Drained(t) })
	if n := c.Offset(1); n != 1 || a1BeforeAck.Load() {
		t.Errorf("a-1 handled %d times, before the ack: %v; want once, after it", n, a1BeforeAck.Load())
	}
}

// closed reports whether ch is closed.
func closed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// prefixRun runs the scenario of guarantee 12 once: offsets 0:a 1:a 2:b 3:c 4:a,
// where a-1 fails for good (no DLQ) only after b-2 and c-3 have settled (their
// OnSettled has fired). It
// returns Run's error; the lanes of b and c settled beyond the gap at 1.
func prefixRun(t *testing.T, e harness.Env, c *harness.Calls) error {
	t.Helper()
	e.ProduceKeyed(t, 0, "a", "a", "b", "c", "a")
	var others atomic.Int32
	both := make(chan struct{})
	h := func(ctx context.Context, rec *kgo.Record) error {
		c.Add(rec, "")
		if rec.Offset == 1 {
			select {
			case <-both:
			case <-time.After(5 * time.Second):
				t.Error("b-2 and c-3 did not settle while a-1 was failing")
			case <-ctx.Done():
			}
			return harness.ErrBoom
		}
		return nil
	}
	cfg := byKey(e, h)
	cfg.Hooks.OnSettled = func(ev offsetkeeper.SettleEvent) {
		if (ev.Offset == 2 || ev.Offset == 3) && others.Add(1) == 2 {
			close(both)
		}
	}
	return harness.Start(t, harness.Ctx(t), cfg).Wait(t, harness.WaitFor)
}

// b-2 and c-3 settled past the unsettled a-1, but the commit stops at the prefix.
func TestKeyCommitContiguousPrefix(t *testing.T) {
	e := harness.NewEnv(t, 1)
	var c harness.Calls
	err := prefixRun(t, e, &c)
	if !errors.Is(err, harness.ErrBoom) {
		t.Fatalf("Run returned %v, want the handler error", err)
	}
	if c.Offset(2) != 1 || c.Offset(3) != 1 {
		t.Fatalf("b-2 handled %d times and c-3 %d, want once each before a-1 failed", c.Offset(2), c.Offset(3))
	}
	if n := c.Offset(4); n != 0 {
		t.Errorf("a-4 handled %d times, though a-1 in its lane never settled", n)
	}
	if got := e.Committed(t)[0]; got != 1 {
		t.Errorf("committed %d, want 1 (the prefix is offset 0; b-2 and c-3 settled beyond the gap)", got)
	}
}

// After that stop, a new Run handles b-2 and c-3 again and finishes the log.
func TestCrashRedeliversBeyondPrefix(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	var c harness.Calls
	if err := prefixRun(t, e, &c); err == nil {
		t.Fatal("first Run returned nil, want the handler error")
	}
	r := harness.Start(t, ctx, byKey(e, func(_ context.Context, rec *kgo.Record) error { c.Add(rec, "second"); return nil }))
	r.Until(t, "partition drained", func() bool { return e.Drained(t) })
	// a-1 failed its 3 attempts in the first Run and settles in the second.
	for off, want := range map[int64]int{0: 1, 1: 4, 2: 2, 3: 2, 4: 1} {
		if got := c.Offset(off); got != want {
			t.Errorf("offset %d handled %d times, want %d", off, got, want)
		}
	}
}

type hookLog struct {
	mu      sync.Mutex
	settled []offsetkeeper.SettleEvent
	retries []offsetkeeper.RetryEvent
	commits []offsetkeeper.CommitEvent
}

func (h *hookLog) hooks() offsetkeeper.Hooks {
	return offsetkeeper.Hooks{
		OnSettled: func(e offsetkeeper.SettleEvent) { h.mu.Lock(); h.settled = append(h.settled, e); h.mu.Unlock() },
		OnRetry:   func(e offsetkeeper.RetryEvent) { h.mu.Lock(); h.retries = append(h.retries, e); h.mu.Unlock() },
		OnCommit:  func(e offsetkeeper.CommitEvent) { h.mu.Lock(); h.commits = append(h.commits, e); h.mu.Unlock() },
	}
}

func (h *hookLog) counts() (int, int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.settled), len(h.retries), len(h.commits)
}

// Records: a-0 settles first try, b-1 on the second attempt, c-2 is dead-lettered.
func TestHooksSettledRetryCommit(t *testing.T) {
	for name, o := range map[string]offsetkeeper.Ordering{"ByPartition": offsetkeeper.ByPartition, "ByKey": offsetkeeper.ByKey} {
		t.Run(name, func(t *testing.T) {
			e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
			dlqTopic := testenv.Topic(t, e.Brokers, 1)
			e.ProduceKeyed(t, 0, "a", "b", "c")
			var hl hookLog
			var bTries atomic.Int32
			cfg := e.Cfg(func(_ context.Context, rec *kgo.Record) error {
				switch rec.Offset {
				case 1:
					if bTries.Add(1) == 1 {
						return harness.ErrBoom
					}
				case 2:
					return harness.ErrBoom
				}
				return nil
			})
			cfg.Ordering, cfg.DLQTopic, cfg.Hooks = o, dlqTopic, hl.hooks()
			r := harness.Start(t, ctx, cfg)
			r.Until(t, "source drained", func() bool { return e.Drained(t) })
			r.Cancel()
			if err := r.Wait(t, harness.WaitFor); err != nil {
				t.Fatalf("Run returned %v", err)
			}
			hl.mu.Lock()
			defer hl.mu.Unlock()

			if len(hl.settled) != 3 {
				t.Fatalf("OnSettled fired %d times, want 3: %+v", len(hl.settled), hl.settled)
			}
			byOff := map[int64]offsetkeeper.SettleEvent{}
			for _, s := range hl.settled {
				byOff[s.Offset] = s
				if s.Topic != e.Topic || s.Partition != 0 || s.QueueWait < 0 || s.HandleTime < 0 {
					t.Errorf("SettleEvent %+v: want topic %s, partition 0 and non-negative durations", s, e.Topic)
				}
			}
			if s := byOff[0]; s.Attempts != 1 || s.DeadLettered || s.LastErr != nil {
				t.Errorf("a-0 SettleEvent = %+v, want 1 attempt, not dead-lettered, no error", s)
			}
			if s := byOff[1]; s.Attempts != 2 || s.DeadLettered || !errors.Is(s.LastErr, harness.ErrBoom) || s.HandleTime < time.Millisecond {
				t.Errorf("b-1 SettleEvent = %+v, want 2 attempts, the retried error and a handle time of at least the 1ms backoff", s)
			}
			if s := byOff[2]; s.Attempts != 3 || !s.DeadLettered || !errors.Is(s.LastErr, harness.ErrBoom) {
				t.Errorf("c-2 SettleEvent = %+v, want 3 attempts, dead-lettered, the handler error", s)
			}

			// b-1 retries once (backoff 1ms), c-2 twice (1ms, then 2ms).
			want := map[string]time.Duration{"1/1": time.Millisecond, "2/1": time.Millisecond, "2/2": 2 * time.Millisecond}
			if len(hl.retries) != len(want) {
				t.Fatalf("OnRetry fired %d times, want %d: %+v", len(hl.retries), len(want), hl.retries)
			}
			seen := map[string]int{}
			for _, rt := range hl.retries {
				k := fmt.Sprintf("%d/%d", rt.Offset, rt.Attempt)
				seen[k]++
				if d, ok := want[k]; !ok || rt.Backoff != d || !errors.Is(rt.Err, harness.ErrBoom) || rt.Topic != e.Topic || rt.Partition != 0 {
					t.Errorf("RetryEvent %+v (offset/attempt %s), want one of %v on partition 0 with a 1ms-doubling Backoff and the handler error", rt, k, want)
				}
			}
			for k := range want {
				if seen[k] != 1 {
					t.Errorf("offset/attempt %s fired OnRetry %d times, want once", k, seen[k])
				}
			}

			total, last := 0, offsetkeeper.CommitEvent{}
			for _, ce := range hl.commits {
				total += ce.Records
				last = ce
				if ce.Err != nil || ce.Topic != e.Topic || ce.Partition != 0 {
					t.Errorf("CommitEvent %+v, want topic %s, partition 0 and no error", ce, e.Topic)
				}
			}
			if total != 3 || last.Offset != 3 || last.InFlight != 0 {
				t.Errorf("OnCommit events %+v, want Records summing to 3 and the last at Offset 3 with InFlight 0", hl.commits)
			}
		})
	}
}

// A failed commit still fires OnCommit, with the error. Needs fault injection: kfake only.
// The batch path (a caller callback keeps it) commits the batch once; streaming
// commits as records settle, so only the errors are fixed.
func TestCommitHookReportsError(t *testing.T) {
	for name, batch := range map[string]bool{"batch": true, "streaming": false} {
		t.Run(name, func(t *testing.T) { commitHookReportsError(t, batch) })
	}
}

func commitHookReportsError(t *testing.T, batch bool) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("injects an OffsetCommit failure with kfake's ControlKey; a real broker cannot be told to fail")
	}
	cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
	brokers := cluster.ListenAddrs()
	e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 1), Group: testenv.Group(t), Partitions: 1}
	e.Produce(t, "r", 3)
	cluster.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, rt := range req.(*kmsg.OffsetCommitRequest).Topics {
			st := kmsg.NewOffsetCommitResponseTopic()
			st.Topic, st.TopicID = rt.Topic, rt.TopicID // v10 names a topic by id only
			for _, rp := range rt.Partitions {
				sp := kmsg.NewOffsetCommitResponseTopicPartition()
				sp.Partition = rp.Partition
				sp.ErrorCode = kerr.OffsetMetadataTooLarge.Code
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	var hl hookLog
	cfg := byKey(e, func(context.Context, *kgo.Record) error { return nil })
	cfg.Hooks = hl.hooks()
	if batch {
		cfg.ClientOpts = append(cfg.ClientOpts, kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {}))
	}
	if err := harness.Start(t, ctx, cfg).Wait(t, harness.WaitFor); !errors.Is(err, kerr.OffsetMetadataTooLarge) {
		t.Fatalf("Run returned %v, want the commit error", err)
	}
	hl.mu.Lock()
	defer hl.mu.Unlock()
	if batch && (len(hl.commits) != 1 || hl.commits[0].Offset != 3) {
		t.Errorf("OnCommit events = %+v, want one at Offset 3", hl.commits)
	}
	if len(hl.commits) == 0 || slices.ContainsFunc(hl.commits, func(e offsetkeeper.CommitEvent) bool { return !errors.Is(e.Err, kerr.OffsetMetadataTooLarge) }) {
		t.Errorf("OnCommit events = %+v, want each carrying the commit error", hl.commits)
	}
}

// Every hook panics; Run carries on, handles and commits everything, and logs each panic.
func TestHookPanicDoesNotStopRun(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.ProduceKeyed(t, 0, "a", "b", "c", "d")
	var tries atomic.Int32
	cfg := byKey(e, func(_ context.Context, rec *kgo.Record) error {
		if rec.Offset == 0 && tries.Add(1) == 1 {
			return harness.ErrBoom
		}
		return nil
	})
	cfg.Hooks = offsetkeeper.Hooks{
		OnSettled: func(offsetkeeper.SettleEvent) { panic("settled hook") },
		OnRetry:   func(offsetkeeper.RetryEvent) { panic("retry hook") },
		OnCommit:  func(offsetkeeper.CommitEvent) { panic("commit hook") },
	}
	logs := &syncBuf{}
	cfg.Logger = slog.New(slog.NewJSONHandler(logs, nil))
	r := harness.Start(t, ctx, cfg)
	r.Until(t, "source drained", func() bool { return e.Drained(t) })
	// Settlement publication precedes OnSettled and the broker commit precedes
	// OnCommit: wait for all three panic logs. r.Until fails at once if Run
	// exits meanwhile, and the check below catches an exit during the wait.
	r.Until(t, "the recovered panic logs", func() bool {
		s := logs.String()
		return strings.Contains(s, "settled hook") && strings.Contains(s, "retry hook") && strings.Contains(s, "commit hook")
	})
	if !r.Running() {
		t.Fatalf("Run stopped: %v", r.Err)
	}
	for _, p := range []string{"settled hook", "retry hook", "commit hook"} {
		if !strings.Contains(logs.String(), p) {
			t.Errorf("log lacks the recovered panic %q; log:\n%s", p, logs)
		}
	}
}

// Nothing fires after Run returns, even though a retry backoff was pending at cancel.
func TestNoHookAfterRun(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.ProduceKeyed(t, 0, "a")
	var hl hookLog
	cfg := byKey(e, func(context.Context, *kgo.Record) error { return harness.ErrBoom })
	cfg.Backoff, cfg.Hooks = time.Hour, hl.hooks()
	r := harness.Start(t, ctx, cfg)
	r.Until(t, "the first retry", func() bool { _, n, _ := hl.counts(); return n == 1 })
	r.Cancel()
	if err := r.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	s0, r0, c0 := hl.counts()
	pause(ctx, 200*time.Millisecond) // negative window: a stray hook would fire within it
	if s, rt, c := hl.counts(); s != s0 || rt != r0 || c != c0 {
		t.Errorf("hooks fired after Run returned: counts went from %d/%d/%d to %d/%d/%d", s0, r0, c0, s, rt, c)
	}
}
