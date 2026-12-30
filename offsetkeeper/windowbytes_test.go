package offsetkeeper

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// Config.PartitionWindowBytes: a per-partition bound on the keys and values a
// streaming Run holds. 0 keeps the default (a streaming
// ByPartition pauses at 4 MiB, ByKey is unbounded by bytes); above 0 it
// replaces that bound for both orderings.

const (
	wbBound = 1 << 20 // the bound under test
	wbHalf  = wbBound / 2
)

// wbRecord is one record of n value bytes under key.
func wbRecord(partition int32, offset int64, key string, n int) *kgo.Record {
	return &kgo.Record{Topic: "t", Partition: partition, Offset: offset, Key: []byte(key), Value: make([]byte, n)}
}

// wbFeed admits n records of n bytes each to the partition as one poll.
func wbFeed(w *worker, partition int32, from int64, key string, size, n int) []WindowFullEvent {
	rs := make([]*kgo.Record, n)
	for i := range rs {
		rs[i] = wbRecord(partition, from+int64(i), key, size)
	}
	return w.admit(fetchOf(partition, rs))
}

// wbPop plays the committer: the first k records of the window were committed.
func wbPop(w *worker, partition int32, k int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.popCommitted(w.parts[topicPart{"t", partition}], k)
}

// The bound holds and resumes for both orderings: the fetch pauses at the
// bound with records still in the window, and resumes once a commit leaves at
// most half the bound held.
func TestWindowBytesHoldsAndResumes(t *testing.T) {
	for _, ord := range []Ordering{ByKey, ByPartition} {
		t.Run(orderingName(ord), func(t *testing.T) {
			w := engine(t, nil, func(c *Config) { c.Ordering, c.PartitionWindow, c.PartitionWindowBytes = ord, 1000, wbBound })
			assign(w, 0)
			const size = 300 << 10 // 300 KiB: three are below the bound, a fourth crosses it
			if full := wbFeed(w, 0, 0, "k", size, 3); len(full) != 0 {
				t.Fatalf("admit reported %v, want no pause below the bound", full)
			}
			if v := look(w, 0); v.paused || v.window != 3 || v.held != 0 || fetchPaused(w, 0) {
				t.Fatalf("below the bound: %+v, client paused %v; want three records, unpaused", v, fetchPaused(w, 0))
			}
			if full := wbFeed(w, 0, 3, "k", size, 1); len(full) != 1 {
				t.Fatalf("admit reported %v, want the bound crossed to pause partition 0", full)
			}
			if v := look(w, 0); !v.paused || v.window != 4 || v.held != 0 || !fetchPaused(w, 0) {
				t.Fatalf("at the bound: %+v, client paused %v; want four records, paused", v, fetchPaused(w, 0))
			}
			eventually(t, "all 4 settled", func() bool { return prefix(w, 0) == 4 })
			// Two of them are 600 KiB, above the 512 KiB half: still paused.
			wbPop(w, 0, 2)
			if !fetchPaused(w, 0) {
				t.Error("resumed above half the bound")
			}
			wbPop(w, 0, 2) // the rest empties the window
			if fetchPaused(w, 0) {
				t.Error("still paused at half the bound and below")
			}
			if v := look(w, 0); v.window != 0 || v.held != 0 || v.paused {
				t.Errorf("after the commits: %+v; want empty and resumed", v)
			}
		})
	}
}

// One record larger than the bound is still handled: admitted and dispatched,
// never stranded by the pause, and the fetch resumes once it commits.
func TestWindowBytesOneHugeRecord(t *testing.T) {
	w := engine(t, nil, func(c *Config) { c.Ordering, c.PartitionWindow, c.PartitionWindowBytes = ByKey, 1000, wbBound })
	assign(w, 0)
	if full := wbFeed(w, 0, 0, "k", 2*wbBound, 1); len(full) != 1 {
		t.Fatalf("admit reported %v, want the huge record to pause the fetch", full)
	}
	if v := look(w, 0); !v.paused || v.window != 1 || v.held != 0 {
		t.Fatalf("huge record: %+v; want one record in the window, paused", v)
	}
	eventually(t, "the huge record settled", func() bool { return prefix(w, 0) == 1 })
	commit(w, 0)
	if fetchPaused(w, 0) {
		t.Error("still paused after the huge record committed")
	}
	if v := look(w, 0); v.window != 0 || v.held != 0 {
		t.Errorf("after the commit: %+v; want empty", v)
	}
}

// A ByKey bound crosses on the leading settled run alone. Records settled
// behind a gap must not signal urgent from the pop: only the leading settled
// run counts (p.headB), and a signal for records behind an unsettled head
// would have the committer spin on the gap.
func TestWindowBytesGapDoesNotResignal(t *testing.T) {
	g := newGated()
	w := engine(t, g, func(c *Config) { c.Ordering, c.PartitionWindow, c.PartitionWindowBytes = ByKey, 1000, 4096 })
	assign(w, 0)
	big := func(v string) string { return v + strings.Repeat("x", 1000) }
	feed(w, 0, 0, "a0", "s0", big("c1"), big("c2"), big("c3"))
	// Release everything but the slow key s0: c1 to c3 settle behind it,
	// 3000 bytes past the 2048-byte half of the bound. The head run is a0
	// alone, so no settle signals.
	g.release("a0", big("c1"), big("c2"), big("c3"))
	eventually(t, "the records behind s0 settled", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		p := w.parts[topicPart{"t", 0}]
		return p != nil && p.settled == 4
	})
	if urgentToken(w) {
		t.Fatal("settling behind a gap signalled urgent; the committer would spin on the gap")
	}
	wbPop(w, 0, 1) // the commit covered a0: c1 to c3 stay settled behind s0
	if urgentToken(w) {
		t.Error("a pop leaving settled bytes behind an unsettled head signalled urgent; the committer would spin on the gap")
	}
	// Once s0 settles too, the leading settled run crosses half the bound and
	// the settle signals again: the next commit goes at once.
	g.release("s0")
	eventually(t, "s0 settled", func() bool { return prefix(w, 0) == 4 })
	if !urgentToken(w) {
		t.Error("the leading settled run crossing half the bound signalled no urgent")
	}
	wbPop(w, 0, 4) // the commit covered them all
	if urgentToken(w) {
		t.Error("a pop emptying the window signalled urgent with nothing settled")
	}
}

// The same gap on a live committer: one slow key holding the prefix with many
// settled records behind it must not spin commits. The committed prefix stops
// at the slow key, so only a few OffsetCommit requests may go out.
func TestWindowBytesGapDoesNotSpinCommits(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	slow := make(chan struct{})
	l := consume(t, brokers, topic, group, liveOpts{
		mut: func(c *Config) {
			c.PartitionWindowBytes = wbBound
			c.Handler = func(_ context.Context, r *kgo.Record) error {
				if string(r.Value) == "s0" {
					<-slow // the one slow key: ignores ctx, as a stuck handler does
				}
				return nil
			}
		},
	})
	t.Cleanup(func() { close(slow) }) // before the engine's cleanup (LIFO)
	l.assigned(1)
	rs := []*kgo.Record{
		{Topic: topic, Partition: 0, Key: []byte("a"), Value: []byte("a0")},
		{Topic: topic, Partition: 0, Key: []byte("s"), Value: []byte("s0")},
	}
	for i := range 6 {
		rs = append(rs, &kgo.Record{Topic: topic, Partition: 0, Offset: int64(2 + i), Key: []byte("b"), Value: make([]byte, 200<<10)})
	}
	testenv.Produce(t, brokers, rs...)
	eventually(t, "the records behind s0 settled", func() bool {
		l.w.mu.Lock()
		defer l.w.mu.Unlock()
		p := l.w.parts[topicPart{topic, 0}]
		return p != nil && p.settled == 7
	})
	// Not before: a commit of a0 takes it out of the count, and out of the gap test.
	l.w.wg.Go(l.w.commitLoop)
	eventually(t, "the prefix committed", func() bool { return l.committed(0) == 1 })
	<-time.After(500 * time.Millisecond) // quiet: nothing may commit past the gap
	if n := l.sent.n.Load(); n > 3 {
		t.Errorf("%d OffsetCommit requests with one slow key holding the prefix; want at most 3, no spin on the gap", n)
	}
}

// Validation: negative rejected, nonzero with a batch ByPartition Run rejected
// like MaxConcurrency, ByKey and streaming ByPartition accept it.
func TestWindowBytesValidation(t *testing.T) {
	base := validConfig()
	neg := base
	neg.Ordering, neg.PartitionWindowBytes = ByKey, -1
	if _, err := neg.withDefaults(); err == nil || !strings.Contains(err.Error(), "PartitionWindowBytes must be >= 0") {
		t.Errorf("ByKey negative: withDefaults = %v, want it rejected naming PartitionWindowBytes", err)
	}
	batch := base
	batch.Ordering, batch.PartitionWindow, batch.PartitionWindowBytes = ByPartition, 0, 1
	if _, err := batch.withDefaults(); err == nil || !strings.Contains(err.Error(), "PartitionWindowBytes") {
		t.Errorf("batch ByPartition: withDefaults = %v, want the bound rejected like MaxConcurrency", err)
	}
	key := base
	key.Ordering, key.PartitionWindow, key.PartitionWindowBytes = ByKey, 0, 1
	if got, err := key.withDefaults(); err != nil {
		t.Errorf("ByKey with a bound: withDefaults = %v, want it accepted (ByKey streams with window 0)", err)
	} else if got.PartitionWindowBytes != 1 {
		t.Errorf("PartitionWindowBytes = %d, want 1 kept", got.PartitionWindowBytes)
	}
	stream := base
	stream.Ordering, stream.PartitionWindow, stream.PartitionWindowBytes = ByPartition, 1000, 1
	if _, err := stream.withDefaults(); err != nil {
		t.Errorf("streaming ByPartition with a bound: %v", err)
	}
}

// The batch fallback ignores a nonzero bound and names it in the same log as
// PartitionWindow.
func TestWindowBytesBatchFallbackIgnored(t *testing.T) {
	buf := &syncBuf{}
	cfg := streamConfig(testenv.Brokers(t), "t", testenv.Group(t),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {}))
	cfg.Ordering, cfg.PartitionWindowBytes = ByKey, 1
	logTo(buf)(&cfg)
	w := selected(t, cfg)
	if w.path.on {
		t.Fatal("a caller partition callback keeps the batch path")
	}
	w.logPath()
	if lines := buf.lines("keeps the batch path", "Config.PartitionWindowBytes"); len(lines) != 1 {
		t.Errorf("batch fallback log %v; want one line naming Config.PartitionWindowBytes as ignored", lines)
	}
}

// 0 keeps the default: ByKey is not bounded by bytes at
// all (not a ByKey default), and a streaming ByPartition pauses at 4 MiB.
func TestWindowBytesZeroUnchanged(t *testing.T) {
	w := engine(t, nil, func(c *Config) { c.Ordering, c.PartitionWindow = ByKey, 1000 })
	assign(w, 0)
	if w.path.bytes != 0 {
		t.Errorf("path.bytes = %d, want 0: ByKey at 0 is not bounded by bytes", w.path.bytes)
	}
	big := make([]*kgo.Record, 5)
	for i := range big {
		big[i] = &kgo.Record{Topic: "t", Partition: 0, Offset: int64(i), Key: []byte("k"), Value: make([]byte, 1<<20)}
	}
	if full := w.admit(fetchOf(0, big)); len(full) != 0 {
		t.Errorf("admit reported %v, want no pause: ByKey counts records, not bytes", full)
	}
	if v := look(w, 0); v.paused || v.window != 5 || v.held != 0 {
		t.Errorf("partition 0 = %+v, want unpaused with the 5 records in the window", v)
	}
	w = engine(t, nil, func(c *Config) { c.Ordering, c.PartitionWindow = ByPartition, 1000 })
	assign(w, 0)
	if w.path.bytes != windowBytes {
		t.Errorf("path.bytes = %d, want the %d default", w.path.bytes, windowBytes)
	}
	if full := wbFeed(w, 0, 0, "k", 1<<20, 4); len(full) != 1 {
		t.Errorf("admit reported %v, want the 4 MiB default to pause at 4 MiB held", full)
	}
}

// Either ordering, custom bound: a settled half at the head signals at once, a
// pop that leaves such a half signals again, and an emptying pop does not.
func TestWindowBytesHalfOfBoundSignals(t *testing.T) {
	for _, ord := range []Ordering{ByKey, ByPartition} {
		t.Run(orderingName(ord), func(t *testing.T) {
			g := newGated()
			w := engine(t, g, func(c *Config) { c.Ordering, c.PartitionWindow, c.PartitionWindowBytes = ord, 1000, 12 })
			assign(w, 0)
			feed(w, 0, 0, "a0", "a1", "a2", "a3", "a4") // 3 bytes each; half is 6
			g.release("a0")
			eventually(t, "1", func() bool { return prefix(w, 0) == 1 })
			if urgentToken(w) {
				t.Fatal("signalled below half")
			}
			g.release("a1", "a2", "a3")
			eventually(t, "4", func() bool { return prefix(w, 0) == 4 })
			if !urgentToken(w) {
				t.Error("a settled half signalled nothing")
			}
			wbPop(w, 0, 2) // the commit claimed two; two more settled meanwhile
			if !urgentToken(w) {
				t.Error("the half a pop left signalled nothing")
			}
			wbPop(w, 0, 2)
			if urgentToken(w) {
				t.Error("an emptying pop signalled")
			}
		})
	}
}

// A bound of 1 does not invert the signal: half the bound rounds up to one
// byte, so a pop that empties the window signals nothing. With bytes/2 = 0
// every pop would signal, even an emptying one, and the next commit would
// skip the floor of guarantee 17.
func TestWindowBytesBoundOfOneEmptiesQuiet(t *testing.T) {
	w := engine(t, nil, func(c *Config) { c.Ordering, c.PartitionWindow, c.PartitionWindowBytes = ByKey, 1000, 1 })
	assign(w, 0)
	feed(w, 0, 0, "a0") // 3 bytes, past the bound and its rounded-up half
	eventually(t, "the record settled", func() bool { return prefix(w, 0) == 1 })
	urgentToken(w) // the settle crossed the half; take the token
	wbPop(w, 0, 1) // the pop empties the window
	if urgentToken(w) {
		t.Error("a pop emptying the window signalled urgent with a bound of 1")
	}
}
