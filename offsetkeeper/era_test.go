package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// The engine tests play kgo and the committer themselves: they call the
// callbacks and admit on a worker whose client consumes a topic that does not
// exist, so kgo assigns it nothing. Records are labelled by their value, whose
// first letter is the key; "n.." has a nil key and "e.." an empty one.

// gated is a handler that holds each record until the test releases its value,
// ignoring ctx, as a stuck handler does.
type gated struct {
	mu      sync.Mutex
	gates   map[string]chan struct{}
	started []string
	then    map[string]func() error // what the handler does once released
	free    bool
}

func newGated() *gated {
	return &gated{gates: map[string]chan struct{}{}, then: map[string]func() error{}}
}

func (g *gated) gate(v string) chan struct{} {
	if g.gates[v] == nil {
		g.gates[v] = make(chan struct{})
		if g.free {
			close(g.gates[v])
		}
	}
	return g.gates[v]
}

func (g *gated) handle(_ context.Context, r *kgo.Record) error {
	v := string(r.Value)
	g.mu.Lock()
	g.started = append(g.started, v)
	gate := g.gate(v)
	g.mu.Unlock()
	<-gate
	g.mu.Lock()
	then := g.then[v]
	g.mu.Unlock()
	if then != nil {
		return then()
	}
	return nil
}

func (g *gated) release(vs ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, v := range vs {
		select {
		case <-g.gate(v):
		default:
			close(g.gate(v))
		}
	}
}

func (g *gated) releaseAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.free = true
	for _, c := range g.gates {
		select {
		case <-c:
		default:
			close(c)
		}
	}
}

func (g *gated) ran(v string) bool { return slices.Contains(g.log(), v) }

func (g *gated) log() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.started)
}

func (g *gated) await(t *testing.T, vs ...string) {
	t.Helper()
	testenv.Eventually(t, 10*time.Second, func() bool {
		return !slices.ContainsFunc(vs, func(v string) bool { return !g.ran(v) })
	}, "handlers to start: "+strings.Join(vs, " "))
}

// startEngine builds a streaming worker as Run will: state first, then client.
// before sees the worker while it has no client yet.
func startEngine(t *testing.T, cfg Config, g *gated, before ...func(*worker)) *worker {
	t.Helper()
	cfg, err := cfg.withDefaults()
	if err != nil {
		t.Fatalf("withDefaults: %v", err)
	}
	w := newWorker(cfg, nil)
	ctx, cancel := context.WithCancel(context.Background())
	w.startStream(ctx)
	for _, f := range before {
		f(w)
	}
	cl, err := w.newClient()
	if err != nil {
		cancel()
		t.Fatalf("newClient: %v", err)
	}
	t.Cleanup(func() {
		if g != nil {
			g.releaseAll()
		}
		cancel()
		w.callCancel()
		done := make(chan struct{})
		go func() { defer close(done); w.wg.Wait() }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Error("lanes did not stop")
		}
		cl.CloseAllowingRebalance()
	})
	return w
}

func engine(t *testing.T, g *gated, mut func(*Config)) *worker {
	t.Helper()
	group := testenv.Group(t)
	cfg := streamConfig(testenv.Brokers(t), "absent-"+group, group)
	cfg.MaxAttempts = 1
	if g != nil {
		cfg.Handler = g.handle
	}
	if mut != nil {
		mut(&cfg)
	}
	return startEngine(t, cfg, g)
}

func tpMap(ps []int32) map[string][]int32 { return map[string][]int32{"t": ps} }

func assign(w *worker, ps ...int32) { w.onAssigned(context.Background(), w.cl, tpMap(ps)) }
func lose(w *worker, ps ...int32)   { w.onLost(context.Background(), w.cl, tpMap(ps)) }
func revoke(w *worker, ps ...int32) { w.onRevoked(context.Background(), w.cl, tpMap(ps)) }

func record(partition int32, offset int64, v string) *kgo.Record {
	r := &kgo.Record{Topic: "t", Partition: partition, Offset: offset, Value: []byte(v), Key: []byte(v[:1])}
	switch v[0] {
	case 'n':
		r.Key = nil
	case 'e':
		r.Key = []byte{}
	}
	return r
}

func fetchOf(partition int32, rs []*kgo.Record) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "t", Partitions: []kgo.FetchPartition{{Partition: partition, Records: rs}}}}}}
}

// feed admits values as offsets from.. of partition, as one poll.
func feed(w *worker, partition int32, from int64, values ...string) []WindowFullEvent {
	rs := make([]*kgo.Record, len(values))
	for i, v := range values {
		rs[i] = record(partition, from+int64(i), v)
	}
	return w.admit(fetchOf(partition, rs))
}

func values(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	return out
}

type view struct {
	window, held, running, active, lanes int
	paused, ready                        bool
}

func current(w *worker, partition int32) *part {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.parts[topicPart{"t", partition}]
}

func look(w *worker, partition int32) view {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.parts[topicPart{"t", partition}]
	if p == nil {
		return view{}
	}
	v := view{window: len(p.window), held: len(p.held), active: p.active, lanes: len(p.lanes), paused: p.paused, ready: p.ready}
	for _, l := range p.lanes {
		if l.running {
			v.running++
		}
	}
	return v
}

// commit plays the committer: the settled prefix was committed. It returns its length.
func commit(w *worker, partition int32) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.parts[topicPart{"t", partition}]
	if p == nil {
		return 0
	}
	k := prefixLen(p.window)
	if k > 0 {
		w.popCommitted(p, k)
	}
	return k
}

func fetchPaused(w *worker, partition int32) bool {
	return slices.Contains(w.cl.PauseFetchPartitions(nil)["t"], partition)
}

func prefix(w *worker, partition int32) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	if p := w.parts[topicPart{"t", partition}]; p != nil {
		return prefixLen(p.window)
	}
	return 0
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	testenv.Eventually(t, 10*time.Second, cond, what)
}

func logTo(buf *syncBuf) func(*Config) {
	return func(c *Config) { c.Logger = slog.New(slog.NewTextHandler(buf, nil)) }
}

func short(c *Config) { c.DrainTimeout = 200 * time.Millisecond }

func TestStreamingKeyOrder(t *testing.T) {
	g := newGated()
	w := engine(t, g, nil)
	assign(w, 0)
	feed(w, 0, 0, "a1", "a2", "b1", "n1", "n2", "e1")
	g.await(t, "a1", "b1", "n1", "e1") // one lane per key; nil and empty differ
	if v := look(w, 0); v.lanes != 4 || v.running != 4 || g.ran("a2") || g.ran("n2") {
		t.Fatalf("view %+v, started %v; want 4 lanes and no second record of a key", v, g.log())
	}
	g.release("a1", "n1")
	g.await(t, "a2", "n2")
	g.releaseAll()
	eventually(t, "all settled", func() bool { return prefix(w, 0) == 6 })
	// A lane retires in next() only after its last record is published, so a
	// settled prefix does not yet mean the lanes are gone.
	eventually(t, "the lanes to retire", func() bool { v := look(w, 0); return v.lanes == 0 && v.active == 0 })
}

// TestStreamingPartitionSerial is TestStreamingKeyOrder's ByPartition half:
// one lane per partition runs its records one at a time in offset order, across
// nil, empty and distinct keys, sparse offsets and polls, beyond the window,
// while no other record of the partition starts early.
func TestStreamingPartitionSerial(t *testing.T) {
	g := newGated()
	w := engine(t, g, func(c *Config) { c.Ordering, c.PartitionWindow = ByPartition, 2 })
	assign(w, 0, 1)
	feed(w, 0, 0, "a0")
	feed(w, 0, 5, "e1") // sparse offsets, empty key
	feed(w, 0, 9, "n2") // nil key: the same lane, held beyond the window
	if v := look(w, 0); v.window != 2 || v.held != 1 || v.lanes != 1 || v.running != 1 || !v.paused || !fetchPaused(w, 0) {
		t.Fatalf("view %+v (client paused %v), want 2 in window, 1 held, one lane running, paused", v, fetchPaused(w, 0))
	}
	if v := look(w, 1); v.window != 0 || v.lanes != 0 {
		t.Errorf("partition 1 view %+v, want nothing: it was not polled", v)
	}
	g.await(t, "a0")
	if g.ran("e1") || g.ran("n2") {
		t.Errorf("started %v, want only a0: one record of a partition at a time", g.log())
	}
	g.release("a0")
	g.await(t, "e1") // serial through the settled record, the empty key aside
	if g.ran("n2") {
		t.Error("n2 started while e1 ran")
	}
	g.release("e1")
	eventually(t, "a0 and e1 settled", func() bool { return prefix(w, 0) == 2 })
	if k := commit(w, 0); k != 2 {
		t.Fatalf("committed %d, want 2", k)
	}
	// The room the commit made takes the held record into the window.
	g.await(t, "n2")
	g.releaseAll()
	eventually(t, "n2 settled and the fetch resumed", func() bool { return prefix(w, 0) == 1 && !look(w, 0).paused })
	if k := commit(w, 0); k != 1 {
		t.Errorf("committed %d more, want 1", k)
	}
}

// TestStreamSlotBound: MaxConcurrency bounds the streaming Handler calls across
// partitions for both orderings: at most cap at once, and cap of them whenever
// the Run owns at least cap partitions.
func TestStreamSlotBound(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cap   int
		parts int32
	}{
		{"one slot, three partitions", 1, 3},
		{"two slots, four partitions", 2, 4},
		{"default slots, sixty-six partitions", 64, 66},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, o := range []Ordering{ByPartition, ByKey} {
				t.Run(orderingName(o), func(t *testing.T) {
					g := newGated()
					w := engine(t, g, func(c *Config) { c.Ordering, c.MaxConcurrency = o, tc.cap })
					var mu sync.Mutex
					active, peak := 0, 0
					gatedHandler := w.cfg.Handler
					w.cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
						mu.Lock()
						active++
						peak = max(peak, active)
						mu.Unlock()
						err := gatedHandler(ctx, r)
						mu.Lock()
						active--
						mu.Unlock()
						return err
					}
					var ps []int32
					for p := range tc.parts {
						ps = append(ps, int32(p))
					}
					assign(w, ps...)
					for _, p := range ps {
						feed(w, p, 0, fmt.Sprintf("v%d", p))
					}
					want := min(tc.cap, int(tc.parts))
					eventually(t, fmt.Sprintf("%d handlers in flight", want), func() bool {
						mu.Lock()
						defer mu.Unlock()
						return peak >= want
					})
					g.releaseAll()
					for _, p := range ps {
						eventually(t, fmt.Sprintf("partition %d settled", p), func() bool { return prefix(w, p) == 1 })
					}
					mu.Lock()
					defer mu.Unlock()
					if peak != want {
						t.Errorf("peak %d handlers at once, want %d (MaxConcurrency %d)", peak, want, tc.cap)
					}
				})
			}
		})
	}
}

// TestStreamByteBoundPauses: a streaming ByPartition partition holding 4 MiB
// of keys and values is paused like a full window, so window x record size x
// partitions cannot grow the heap without bound. Five 1 MiB records pass the
// bound with 995 window slots left; a commit that covers them all resumes the
// fetch. The bound pauses a ByPartition fetch only (see
// TestStreamBytesDoNotPauseKey).
func TestStreamByteBoundPauses(t *testing.T) {
	w := engine(t, newGated(), func(c *Config) { c.PartitionWindow = 1000; c.Ordering = ByPartition })
	assign(w, 0, 1)
	big := make([]*kgo.Record, 5)
	for i := range big {
		big[i] = &kgo.Record{Topic: "t", Partition: 0, Offset: int64(i), Key: []byte("k"), Value: make([]byte, 1<<20)}
	}
	full := w.admit(fetchOf(0, big))
	if len(full) != 1 || full[0].Partition != 0 {
		t.Fatalf("admit reported %v, want partition 0 paused", full)
	}
	if v := look(w, 0); !v.paused || v.window != 5 || v.held != 0 {
		t.Errorf("partition 0 = %+v, want paused with the 5 records in the window", v)
	}
	// Five small records on another partition are no bytes worth pausing for.
	feed(w, 1, 0, values("a", 5)...)
	if v := look(w, 1); v.paused {
		t.Errorf("partition 1 = %+v, want unpaused", v)
	}
	// A commit covering the big records drops their bytes and resumes.
	w.mu.Lock()
	p := w.parts[topicPart{"t", 0}]
	w.popCommitted(p, 5)
	w.mu.Unlock()
	if v := look(w, 0); v.paused || v.window != 0 {
		t.Errorf("partition 0 after the commit = %+v, want resumed and empty", v)
	}
}

// TestStreamBytesDoNotPauseKey: the byte bound pauses a ByPartition fetch
// only. A ByKey window counts records, so a partition holding 5 MiB of keys
// and values in 5 windows' worth of slots is not paused and reports no
// WindowFull: the bound cannot slow the default streaming ordering.
func TestStreamBytesDoNotPauseKey(t *testing.T) {
	w := engine(t, newGated(), func(c *Config) { c.PartitionWindow = 1000 })
	assign(w, 0)
	big := make([]*kgo.Record, 5)
	for i := range big {
		big[i] = &kgo.Record{Topic: "t", Partition: 0, Offset: int64(i), Key: []byte("k"), Value: make([]byte, 1<<20)}
	}
	if full := w.admit(fetchOf(0, big)); len(full) != 0 {
		t.Fatalf("admit reported %v, want no paused partition: ByKey counts records, not bytes", full)
	}
	if v := look(w, 0); v.paused || v.window != 5 || v.held != 0 {
		t.Errorf("partition 0 = %+v, want unpaused with the 5 records in the window", v)
	}
}

// urgentToken takes the worker's urgent token, if any, and reports whether one
// was there.
func urgentToken(w *worker) bool {
	select {
	case <-w.urgent:
		return true
	default:
		return false
	}
}

// TestPopCommittedResignalsUrgent: a commit covers the prefix its claims read,
// and settles that landed while the request was in flight stay settled past
// the pop. runRecord signals urgent once per crossing of half the window or of
// half the byte bound, and a pop that leaves that much settled never lets a
// later record cross again: the settled records would wait out the 100ms floor
// for want of a signal. popCommitted signals urgent again for what is still
// settled, so the next attempt commits it at once. With large records the
// window holds too few of them for the record count to cross at all: there
// only the byte bound can fire, and ByPartition alone counts bytes.
func TestPopCommittedResignalsUrgent(t *testing.T) {
	t.Run("half the byte bound", func(t *testing.T) {
		w := engine(t, nil, func(c *Config) { c.Ordering, c.PartitionWindow = ByPartition, 1000 })
		assign(w, 0)
		big := make([]*kgo.Record, 3)
		for i := range big {
			big[i] = &kgo.Record{Topic: "t", Partition: 0, Offset: int64(i), Key: []byte("k"), Value: make([]byte, 1<<20)}
		}
		w.admit(fetchOf(0, big))
		eventually(t, "all 3 settled", func() bool { return prefix(w, 0) == 3 })
		// The second settle crossed half the bound and signalled once; the third
		// found the bound already crossed and signalled nothing.
		if !urgentToken(w) {
			t.Fatal("crossing half the byte bound signalled no urgent")
		}
		w.mu.Lock()
		p := w.parts[topicPart{"t", 0}]
		w.popCommitted(p, 1) // the commit covered a0: 2 MiB stay settled
		w.mu.Unlock()
		if !urgentToken(w) {
			t.Error("a pop leaving half the byte bound settled signalled no urgent; the settled records would wait out the floor")
		}
		w.mu.Lock()
		w.popCommitted(p, 2) // the rest: nothing is settled
		w.mu.Unlock()
		if urgentToken(w) {
			t.Error("a pop emptying the window signalled urgent with nothing settled")
		}
	})
	for _, ord := range []Ordering{ByPartition, ByKey} {
		t.Run("half the window "+orderingName(ord), func(t *testing.T) {
			w := engine(t, nil, func(c *Config) { c.Ordering, c.PartitionWindow = ord, 4 })
			assign(w, 0)
			feed(w, 0, 0, "a0", "b1", "c2", "d3")
			eventually(t, "all 4 settled", func() bool { return prefix(w, 0) == 4 })
			if !urgentToken(w) {
				t.Fatal("settling half the window signalled no urgent")
			}
			w.mu.Lock()
			p := w.parts[topicPart{"t", 0}]
			w.popCommitted(p, 2) // half stay settled
			w.mu.Unlock()
			if !urgentToken(w) {
				t.Error("a pop leaving half the window settled signalled no urgent")
			}
			w.mu.Lock()
			w.popCommitted(p, 2) // the rest: nothing is settled
			w.mu.Unlock()
			if urgentToken(w) {
				t.Error("a pop emptying the window signalled urgent with nothing settled")
			}
		})
	}
}

// TestPopCommittedGapDoesNotResignal: settled records stuck behind an
// unsettled one cannot be committed until the one ahead of them settles, so a
// pop that leaves settled records behind an unsettled head must not signal
// urgent: the committer would spin on the gap. This is exactly the default
// ByKey with one slow key: records of other keys settle behind the held one,
// and the settled count alone cannot tell that the window cannot advance.
// Once the gap closes and the leading settled run crosses half the window,
// the pop signals again.
func TestPopCommittedGapDoesNotResignal(t *testing.T) {
	g := newGated()
	w := engine(t, g, func(c *Config) { c.Ordering, c.PartitionWindow = ByKey, 4 })
	assign(w, 0)
	feed(w, 0, 0, "a0", "b1", "c2", "d3")
	// Release everything but b1: a0, c2 and d3 settle around the held one.
	// The second settle crosses half the window and signals once: drain that
	// token before the pop.
	g.release("a0", "c2", "d3")
	eventually(t, "a0, c2 and d3 settled behind the held b1", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		p := w.parts[topicPart{"t", 0}]
		return p != nil && p.settled == 3
	})
	if !urgentToken(w) {
		t.Fatal("crossing half the window signalled no urgent")
	}
	w.mu.Lock()
	p := w.parts[topicPart{"t", 0}]
	w.popCommitted(p, 1) // the commit covered a0: c2 and d3 stay settled behind b1
	w.mu.Unlock()
	if urgentToken(w) {
		t.Error("a pop leaving settled records behind an unsettled head signalled urgent; the committer would spin on the gap")
	}
	// Once b1 settles too, the leading settled run crosses half the window and
	// the pop signals again.
	g.release("b1")
	eventually(t, "b1 settled", func() bool { return prefix(w, 0) == 3 })
	w.mu.Lock()
	p = w.parts[topicPart{"t", 0}]
	w.popCommitted(p, 1) // the commit covered b1: c2 and d3 lead the window
	w.mu.Unlock()
	if !urgentToken(w) {
		t.Error("a pop leaving half the window settled in a row signalled no urgent")
	}
}

// TestBatchSlotBound: the batch path honours MaxConcurrency for ByKey; a
// ByPartition batch runs uncapped, and Run rejects MaxConcurrency with it.
func TestBatchSlotBound(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 4), testenv.Group(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	const slots = 2
	var mu sync.Mutex
	active, peak := 0, 0
	var wg sync.WaitGroup
	gates := [4]chan struct{}{}
	for i := range gates {
		gates[i] = make(chan struct{})
	}
	cfg := validConfig()
	cfg.Ordering, cfg.MaxConcurrency = ByKey, slots
	cfg.MaxAttempts, cfg.Backoff = 1, time.Millisecond
	cfg.Logger = quietLogger()
	cfg.Handler = func(_ context.Context, r *kgo.Record) error {
		mu.Lock()
		active++
		peak = max(peak, active)
		mu.Unlock()
		<-gates[r.Partition]
		mu.Lock()
		active--
		mu.Unlock()
		return nil
	}
	w := newWorker(cfg, cl)
	ft := kgo.FetchTopic{Topic: topic}
	for p := range int32(4) {
		ft.Partitions = append(ft.Partitions, kgo.FetchPartition{Partition: p, Records: []*kgo.Record{{Topic: topic, Partition: p, Offset: 0}}})
	}
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{ft}}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	wg.Go(func() {
		if err := w.batch(ctx, fetches); err != nil {
			t.Errorf("batch returned %v", err)
		}
	})
	eventually(t, "two handlers in flight", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return peak >= slots
	})
	for _, g := range gates {
		close(g)
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if peak != slots {
		t.Errorf("peak %d handlers at once, want %d (MaxConcurrency %d)", peak, slots, slots)
	}
}

// TestStreamDefaultSlotCapPublicRun: the default MaxConcurrency bounds handler
// calls through public Run with more than 64 partitions for ByKey: nothing sets
// the cap, the peak reaches the default 64 and never passes it, and the
// partitions beyond the cap make progress once handlers return. Streaming
// ByPartition has no default cap: its partitions are the bound.
func TestStreamDefaultSlotCapPublicRun(t *testing.T) {
	const (
		parts = 66
		cap   = 64 // the ByKey default; nothing here sets it
	)
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, parts)
	rs := make([]*kgo.Record, parts)
	for p := range parts {
		rs[p] = &kgo.Record{Topic: topic, Partition: int32(p), Key: []byte("k"), Value: fmt.Appendf(nil, "v%d", p)}
	}
	testenv.Produce(t, brokers, rs...)
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) {
			var mu sync.Mutex
			active, peak, over := 0, 0, 0
			release := make(chan struct{})
			cfg := streamConfig(brokers, topic, testenv.Group(t))
			cfg.Ordering = o // MaxConcurrency stays 0: the default cap, or none
			want := cap
			if o == ByPartition {
				want = parts // streaming ByPartition with no cap: 66 partitions, 66 handlers
			}
			cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
				mu.Lock()
				active++
				peak = max(peak, active)
				if active > cap {
					over++
				}
				mu.Unlock()
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				mu.Lock()
				active--
				mu.Unlock()
				return nil
			}
			stop := run(t, cfg)
			testenv.Eventually(t, 30*time.Second, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return peak >= want
			}, fmt.Sprintf("%d handlers in flight", want))
			close(release)
			// Every partition, including the two that waited out the cap, commits
			// while Run is still going: a cancel starts no new record.
			testenv.Eventually(t, 30*time.Second, func() bool {
				got := testenv.Committed(t, brokers, cfg.Group, topic)
				if len(got) != parts {
					return false
				}
				for _, n := range got {
					if n != 1 {
						return false
					}
				}
				return true
			}, "all 66 partitions committed")
			if err := stop(); err != nil {
				t.Fatalf("Run = %v, want nil", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if over != 0 && o == ByKey {
				t.Errorf("%d handler runs started past the default cap of %d", over, cap)
			}
			if peak != want {
				t.Errorf("peak %d handlers at once, want %d", peak, want)
			}
		})
	}
}

// TestStreamRetryBlocksOwnPartitionOnly: a retrying record holds back only its
// own partition. With one slot, its successor cannot start while it backs off
// or waits for the slot the other partition holds, and that partition progresses.
func TestStreamRetryBlocksOwnPartitionOnly(t *testing.T) {
	g := newGated()
	var attempts atomic.Int32
	w := engine(t, g, func(c *Config) {
		c.Ordering, c.MaxConcurrency = ByPartition, 1
		c.MaxAttempts, c.Backoff = 2, 300*time.Millisecond
	})
	gatedHandler := w.cfg.Handler
	w.cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		if string(r.Value) == "a0" && attempts.Add(1) == 1 {
			return errors.New("boom")
		}
		return gatedHandler(ctx, r)
	}
	assign(w, 0, 1)
	feed(w, 0, 0, "a0", "a1") // the failing record and its successor
	eventually(t, "the first attempt to fail", func() bool { return attempts.Load() == 1 })
	feed(w, 1, 0, "b0") // b0 takes the free slot while a0 backs off
	g.await(t, "b0")
	if g.ran("a1") {
		t.Error("a1 started while a0 had not settled")
	}
	// a0's retry fires after the backoff and waits for the slot b0 holds: the
	// attempt count stays 1 and a1 still cannot start.
	<-time.After(500 * time.Millisecond)
	if n := attempts.Load(); n != 1 {
		t.Errorf("a0 made %d attempts while b0 holds the only slot, want 1", n)
	}
	if g.ran("a1") {
		t.Error("a1 started while a0 had not settled")
	}
	g.release("b0", "a0") // b0 settles, freeing the slot for a0's retry
	g.await(t, "a1")
	eventually(t, "a0 settled", func() bool { return prefix(w, 0) == 1 })
	if k := commit(w, 0); k != 1 {
		t.Errorf("committed %d, want 1: a1 holds the prefix back", k)
	}
	g.releaseAll()
	eventually(t, "a1 and b0 settled", func() bool { return prefix(w, 0) == 1 && prefix(w, 1) == 1 })
	if k := commit(w, 0); k != 1 {
		t.Errorf("committed %d of partition 0, want 1", k)
	}
	if k := commit(w, 1); k != 1 {
		t.Errorf("committed %d of partition 1, want 1", k)
	}
	if n := attempts.Load(); n != 2 {
		t.Errorf("a0 made %d attempts, want 2", n)
	}
}

func TestWindowBound(t *testing.T) {
	for name, tc := range map[string]struct{ set, window, records int }{
		"small":   {4, 4, 10},
		"default": {0, 1000, 1500},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			w := engine(t, g, func(c *Config) { c.PartitionWindow = tc.set })
			assign(w, 0, 1)
			full := feed(w, 0, 0, values("a", tc.window-1)...)
			if v := look(w, 0); v.paused || fetchPaused(w, 0) || len(full) != 0 {
				t.Fatalf("below the window: view %+v, events %v; want no pause", v, full)
			}
			full = feed(w, 0, int64(tc.window-1), values("b", tc.records-tc.window+1)...)
			if v := look(w, 0); v.window != tc.window || v.held != tc.records-tc.window || !v.paused || !fetchPaused(w, 0) {
				t.Fatalf("view %+v (client paused %v), want window %d, %d held, paused", v, fetchPaused(w, 0), tc.window, tc.records-tc.window)
			}
			if want := (WindowFullEvent{Topic: "t", Partition: 0, Limit: tc.window}); len(full) != 1 || full[0] != want {
				t.Errorf("events %v, want one %+v", full, want)
			}
			if fetchPaused(w, 1) {
				t.Error("partition 1 paused too")
			}
		})
	}
	// Exactly full pauses as well: nothing is held yet.
	g := newGated()
	w := engine(t, g, func(c *Config) { c.PartitionWindow = 2 })
	assign(w, 0)
	if full := feed(w, 0, 0, "a1", "b1"); len(full) != 1 || !fetchPaused(w, 0) {
		t.Errorf("a full window with nothing held: events %v, paused %v; want paused", full, fetchPaused(w, 0))
	}
}

func TestWindowResumesAfterCommit(t *testing.T) {
	t.Run("hysteresis", func(t *testing.T) {
		g := newGated()
		w := engine(t, g, func(c *Config) { c.PartitionWindow = 4 })
		assign(w, 0)
		feed(w, 0, 0, values("a", 6)...) // one lane: settles in offset order
		step := func(release string, wantWindow, wantHeld int, wantPaused bool) {
			t.Helper()
			g.release(release)
			eventually(t, release+" settled", func() bool { return prefix(w, 0) == 1 })
			commit(w, 0)
			if v := look(w, 0); v.window != wantWindow || v.held != wantHeld || v.paused != wantPaused || fetchPaused(w, 0) != wantPaused {
				t.Fatalf("after committing %s: view %+v, client paused %v; want window %d held %d paused %v", release, v, fetchPaused(w, 0), wantWindow, wantHeld, wantPaused)
			}
		}
		step("a0", 4, 1, true)  // a held record takes the free slot
		step("a1", 4, 0, true)  // held drained, window full
		step("a2", 3, 0, true)  // still above half
		step("a3", 2, 0, false) // half: resume
	})
	t.Run("one slot", func(t *testing.T) {
		g := newGated()
		w := engine(t, g, func(c *Config) { c.PartitionWindow = 1 })
		assign(w, 0)
		feed(w, 0, 0, "a0")
		g.release("a0")
		eventually(t, "a0 settled", func() bool { return prefix(w, 0) == 1 })
		commit(w, 0)
		if fetchPaused(w, 0) {
			t.Error("still paused with an empty window")
		}
	})
	t.Run("consumes everything through pauses", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
		testenv.Produce(t, brokers, records(topic, 40)...)
		var handled, full atomic.Int64
		cfg := streamConfig(brokers, topic, group)
		cfg.PartitionWindow = 4
		cfg.Handler = func(context.Context, *kgo.Record) error { handled.Add(1); return nil }
		cfg.Hooks.OnWindowFull = func(WindowFullEvent) { full.Add(1) }
		w := startEngine(t, cfg, nil)
		poll(t, w)
		eventually(t, "a full window", func() bool { return handled.Load() == 4 && full.Load() == 1 })
		<-time.After(300 * time.Millisecond) // negative window: nothing past W without a commit
		if n := handled.Load(); n != 4 {
			t.Fatalf("handled %d records with nothing committed, want W = 4", n)
		}
		eventually(t, "all 40 handled", func() bool {
			w.mu.Lock()
			if p := w.parts[topicPart{topic, 0}]; p != nil {
				if len(p.window) > 4 {
					t.Errorf("window holds %d records, want at most 4", len(p.window))
				}
				if k := prefixLen(p.window); k > 0 {
					w.popCommitted(p, k)
				}
			}
			w.mu.Unlock()
			return handled.Load() == 40
		})
	})
}

// poll runs the streaming poller until the test ends.
func poll(t *testing.T, w *worker) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); w.pollStream() }()
	t.Cleanup(func() { // runs before startEngine's cleanup (LIFO)
		w.cancel()
		<-done
	})
}

func TestResumeAfterRevokeWhilePaused(t *testing.T) {
	for name, end := range map[string]func(*worker, ...int32){"revoke": revoke, "lost": lose} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			w := engine(t, g, func(c *Config) { c.PartitionWindow = 1 })
			assign(w, 0)
			feed(w, 0, 0, "a0", "a1")
			if !fetchPaused(w, 0) {
				t.Fatal("not paused")
			}
			end(w, 0)
			if fetchPaused(w, 0) {
				t.Errorf("still paused after %s", name)
			}
		})
	}
	t.Run("assign", func(t *testing.T) {
		w := engine(t, newGated(), nil)
		w.cl.PauseFetchPartitions(tpMap([]int32{3})) // left over from an earlier era
		assign(w, 3)
		if fetchPaused(w, 3) {
			t.Error("still paused after assign")
		}
	})
}

// A paused partition keeps at most the one poll that filled it, however many
// partitions stall and whenever they do.
func TestHeldBoundManyPartitions(t *testing.T) {
	const partitions, each = 6, 700
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, partitions), testenv.Group(t)
	g := newGated()
	cfg := streamConfig(brokers, topic, group)
	cfg.PartitionWindow, cfg.Handler = 2, g.handle
	w := startEngine(t, cfg, g)
	poll(t, w)
	state := func() (held []int, window int) {
		w.mu.Lock()
		defer w.mu.Unlock()
		for tp, p := range w.parts {
			if tp.topic == topic && p.paused {
				held = append(held, len(p.held))
				window = max(window, len(p.window))
			}
		}
		return held, window
	}
	for i := range int32(partitions) { // one partition stalls after another
		rs := records(topic, each)
		for _, r := range rs {
			r.Partition = i
		}
		testenv.Produce(t, brokers, rs...)
		eventually(t, fmt.Sprintf("%d paused partitions", i+1), func() bool { h, _ := state(); return len(h) == int(i)+1 })
	}
	<-time.After(500 * time.Millisecond) // negative window: a paused partition is not polled again
	held, window := state()
	total := 0
	for _, n := range held {
		if total += n; n > maxPollRecords {
			t.Errorf("a partition holds %d records, want at most %d", n, maxPollRecords)
		}
	}
	if len(held) != partitions || window > 2 || total > partitions*maxPollRecords {
		t.Errorf("held %v, largest window %d; want %d partitions, windows of 2", held, window, partitions)
	}
}

func TestDeadEraDropsQueued(t *testing.T) {
	g := newGated()
	g.release("b0")
	w := engine(t, g, func(c *Config) { c.PartitionWindow = 3 })
	assign(w, 0)
	// a0 runs, a1 is queued, b0 settles behind the gap, a2 and a3 are held.
	refs := func() (out []weak.Pointer[kgo.Record]) {
		var rs []*kgo.Record
		for i, v := range []string{"a0", "a1", "b0", "a2", "a3"} {
			rs = append(rs, record(0, int64(i), v))
			out = append(out, weak.Make(rs[i]))
		}
		w.admit(fetchOf(0, rs))
		return out
	}()
	eventually(t, "b0 settled and a0 running", func() bool { v := look(w, 0); return g.ran("a0") && v.active == 1 && v.running == 1 })
	p := current(w, 0)
	lose(w, 0)
	if current(w, 0) != nil || p.window != nil || p.held != nil || p.lanes != nil {
		t.Errorf("after the loss: current %v, window %d, held %d, lanes %d; want all released", current(w, 0), len(p.window), len(p.held), len(p.lanes))
	}
	eventually(t, "queued, settled and held records to be collected", func() bool {
		runtime.GC()
		return refs[1].Value() == nil && refs[2].Value() == nil && refs[3].Value() == nil && refs[4].Value() == nil
	})
	if refs[0].Value() == nil {
		t.Error("the running record was collected: the test does not hold what it thinks")
	}
	g.releaseAll()
	eventually(t, "the running record to be released too", func() bool { runtime.GC(); return refs[0].Value() == nil })
	runtime.KeepAlive(p)
	if g.ran("a1") {
		t.Error("a queued record of the dead era ran")
	}
}

// goroutinesIn counts goroutines whose stack holds fn.
func goroutinesIn(fn string) int {
	buf := make([]byte, 1<<22)
	n := 0
	for _, s := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(s, fn) {
			n++
		}
	}
	return n
}

// Each lost era keeps its unfinished dead-letter produces, up to W, until they
// return; DrainTimeout stops waiting for them and says how many.
func TestRepeatedLossStuckDLQRetention(t *testing.T) {
	c := kfakeOnly(t, kfake.SeedTopics(1, "dlq"))
	release := make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	var sent atomic.Bool // the broker has a dead-letter produce
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		sent.Store(true)
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	var buf syncBuf
	var settled atomic.Int64
	cfg := streamConfig(c.ListenAddrs(), "absent", "g")
	cfg.MaxAttempts, cfg.DLQTopic, cfg.PartitionWindow = 1, "dlq", 2
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	cfg.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) }
	short(&cfg)
	logTo(&buf)(&cfg)
	w := startEngine(t, cfg, nil)
	t.Cleanup(free) // before startEngine's cleanup (LIFO)
	const rounds = 3
	for i := range rounds {
		assign(w, 0)
		feed(w, 0, int64(10*i), "a0", "b0", "c0") // c0 is held: it never starts
		// kgo fails a record it has not sent yet as soon as its ctx ends, so
		// nothing is stuck until the broker has the first produce. The later ones
		// wait behind it. (Idempotence stays on: without it a sent one is
		// cancelled too.)
		eventually(t, "this era's dead letters buffered behind a sent one", func() bool {
			return sent.Load() && w.cl.BufferedProduceRecords() == int64(2*(i+1))
		})
		lose(w, 0)
		eventually(t, "this era to be abandoned", func() bool { return len(buf.lines("level=ERROR", "abandoned", "count=2")) == i+1 })
	}
	if n := goroutinesIn("(*worker).deadLetter("); n != 2*rounds {
		t.Errorf("%d dead-letter produces outstanding after %d losses, want %d", n, rounds, 2*rounds)
	}
	waited := make(chan struct{})
	go func() { defer close(waited); w.wg.Wait() }()
	select {
	case <-waited:
	case <-time.After(10 * time.Second):
		t.Fatal("still waiting for the abandoned produces after DrainTimeout")
	}
	free()
	eventually(t, "the produces to return", func() bool { return goroutinesIn("(*worker).deadLetter(") == 0 })
	if n := settled.Load(); n != 0 || w.failure() != nil || len(buf.lines("dead-lettered")) != 0 {
		t.Errorf("late dead-letter acks: %d OnSettled, error %v, log %v; want all dropped", n, w.failure(), buf.lines("dead-lettered"))
	}
}

// A poll's records are registered before the rebalance gate opens: a callback in
// between could end their era first, and they would look unowned.
func TestRebalanceWaitsForAdmission(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	var buf syncBuf
	revokes := func() int { return len(buf.lines("entering OnPartitionsRevoked")) }
	w := startEngine(t, streamConfig(brokers, topic, group, kgo.HeartbeatInterval(100*time.Millisecond),
		kgo.WithLogger(kgo.BasicLogger(&buf, kgo.LogLevelDebug, nil))), nil)
	poll(t, w)
	eventually(t, "both partitions", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return len(w.parts) == 2 && len(w.unfetched) == 0 // the offsets callback takes mu too
	})
	before := revokes()
	w.mu.Lock() // admit now waits
	unlock := sync.OnceFunc(w.mu.Unlock)
	defer unlock()
	testenv.Produce(t, brokers, records(topic, 10)...)
	eventually(t, "the poller to be admitting", func() bool { return goroutinesIn("(*worker).admit(") == 1 })
	other, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Close)
	<-time.After(2 * time.Second) // negative window: the second member forces a rebalance
	if n := revokes() - before; n != 0 {
		t.Errorf("%d revoke callbacks entered while a poll was being admitted", n)
	}
	unlock()
	eventually(t, "the held rebalance to go on", func() bool { return revokes() > before })
}

func TestWindowFullHookOncePerPause(t *testing.T) {
	g := newGated()
	var events []WindowFullEvent
	w := engine(t, g, func(c *Config) {
		c.PartitionWindow = 2
		c.Hooks.OnWindowFull = func(e WindowFullEvent) { events = append(events, e) }
	})
	assign(w, 0)
	w.fireWindowFull(feed(w, 0, 0, "a0", "a1", "a2"))
	w.fireWindowFull(feed(w, 0, 3, "a3")) // still paused
	if len(events) != 1 {
		t.Fatalf("%d events for one pause", len(events))
	}
	g.release("a0", "a1", "a2", "a3")
	eventually(t, "the window to drain", func() bool { commit(w, 0); v := look(w, 0); return v.window == 0 && !v.paused })
	w.fireWindowFull(feed(w, 0, 4, "a4", "a5"))
	if len(events) != 2 {
		t.Errorf("%d events after a second pause, want 2", len(events))
	}
}

// Hooks run without the library lock: one that takes it must not deadlock.
func TestStreamingHooksRunUnlocked(t *testing.T) {
	var w *worker
	var ran atomic.Int64
	touch := func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		ran.Add(1)
	}
	w = engine(t, nil, func(c *Config) {
		c.PartitionWindow = 1
		c.Hooks.OnSettled = func(SettleEvent) { touch() }
		c.Hooks.OnWindowFull = func(WindowFullEvent) { touch() }
	})
	assign(w, 0)
	done := make(chan struct{})
	go func() { defer close(done); w.fireWindowFull(feed(w, 0, 0, "a0")) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("OnWindowFull deadlocked")
	}
	eventually(t, "both hooks", func() bool { return ran.Load() == 2 })
}

func stopped(t *testing.T, w *worker, want string) {
	t.Helper()
	eventually(t, "the failure", func() bool { return w.failure() != nil })
	if err := w.failure(); !strings.Contains(err.Error(), want) || w.ctx.Err() == nil {
		t.Errorf("failure %q, ctx %v; want %q and a cancelled ctx", err, w.ctx.Err(), want)
	}
}

func TestStreamingFailureStopsRun(t *testing.T) {
	boom := errors.New("boom")
	t.Run("no DLQ", func(t *testing.T) {
		g := newGated()
		g.then["a0"] = func() error { return boom }
		w := engine(t, g, nil)
		assign(w, 0)
		feed(w, 0, 0, "a0", "a1", "b0")
		g.await(t, "a0", "b0")
		g.release("a0")
		stopped(t, w, "t/0 offset 0 failed after 1 attempt(s): boom")
		g.releaseAll()
		eventually(t, "b0 to settle", func() bool { return look(w, 0).active == 0 })
		if g.ran("a1") {
			t.Error("a1 ran after a0 failed")
		}
		if v := look(w, 0); prefix(w, 0) != 0 || v.window != 3 {
			t.Errorf("prefix %d, view %+v; want the failed record to end the prefix", prefix(w, 0), v)
		}
	})
	t.Run("handler Goexit", func(t *testing.T) {
		g := newGated()
		g.then["a0"] = func() error { runtime.Goexit(); return nil }
		g.release("a0")
		w := engine(t, g, nil)
		assign(w, 0)
		feed(w, 0, 0, "a0")
		stopped(t, w, "t/0 offset 0 did not return (runtime.Goexit)")
	})
	t.Run("OnSettled Goexit", func(t *testing.T) {
		w := engine(t, nil, func(c *Config) { c.Hooks.OnSettled = func(SettleEvent) { runtime.Goexit() } })
		assign(w, 0)
		feed(w, 0, 0, "a0")
		stopped(t, w, "t/0 offset 0 did not return (runtime.Goexit)")
	})
	t.Run("OnWindowFull Goexit", func(t *testing.T) {
		g := newGated()
		w := engine(t, g, func(c *Config) {
			c.PartitionWindow = 1
			c.Hooks.OnWindowFull = func(WindowFullEvent) { runtime.Goexit() }
		})
		assign(w, 0)
		w.fireWindowFull(feed(w, 0, 0, "a0")) // must return: the poller survives
		stopped(t, w, "OnWindowFull did not return (runtime.Goexit)")
	})
	t.Run("record of an unowned partition", func(t *testing.T) {
		g := newGated()
		w := engine(t, g, nil)
		feed(w, 7, 0, "a0")
		stopped(t, w, "t/7 offset 0: polled from a partition this member does not own")
		if g.ran("a0") {
			t.Error("it ran")
		}
	})
	t.Run("partition assigned twice", func(t *testing.T) {
		w := engine(t, nil, nil)
		assign(w, 0)
		assign(w, 0)
		stopped(t, w, "t/0 assigned while already owned")
	})
}

// oldAndNew assigns partition 0, leaves value running in it, loses it and
// assigns it again with key a admitted.
func oldAndNew(w *worker, g *gated, t *testing.T) (old *part) {
	t.Helper()
	assign(w, 0)
	feed(w, 0, 0, "a-old")
	g.await(t, "a-old")
	old = current(w, 0)
	lose(w, 0)
	assign(w, 0)
	return old
}

func waiting(t *testing.T, w *worker, g *gated) {
	t.Helper()
	if v := look(w, 0); v.ready || v.running != 0 || g.ran("a-new") {
		t.Fatalf("view %+v, started %v; want the new era waiting", v, g.log())
	}
}

func TestNewEraWaitsForOldEra(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) {
			g := newGated()
			w := engine(t, g, func(c *Config) { c.Ordering = o })
			oldAndNew(w, g, t)
			feed(w, 0, 0, "a-new")
			waiting(t, w, g)
			g.release("a-old")
			g.await(t, "a-new")
		})
	}
}

func TestAdmitDuringEraWaitDoesNotDispatch(t *testing.T) {
	g := newGated()
	w := engine(t, g, func(c *Config) { c.PartitionWindow = 2 })
	oldAndNew(w, g, t)
	feed(w, 0, 0, "a-new", "b-new", "c-new")
	if v := look(w, 0); v.window != 2 || v.held != 1 || v.lanes != 2 || !v.paused {
		t.Errorf("view %+v, want 2 queued, 1 held, paused", v)
	}
	waiting(t, w, g)
	g.release("a-old")
	g.await(t, "a-new", "b-new")
}

func TestEraWaitDoesNotBlockCallback(t *testing.T) {
	g := newGated()
	w := engine(t, g, nil) // DrainTimeout 40s: a callback that waited would time out
	assign(w, 0)
	feed(w, 0, 0, "a-old")
	g.await(t, "a-old")
	done := make(chan struct{})
	go func() { defer close(done); lose(w, 0); assign(w, 0) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("lost or assigned waited for the old handler")
	}
}

// Tearing down an era that never started adds nothing to the draining set and
// removes nothing: the next era still waits for the busy one.
func chainKept(t *testing.T, o Ordering, end func(*worker, ...int32)) {
	t.Helper()
	g := newGated()
	w := engine(t, g, func(c *Config) { c.Ordering = o })
	oldAndNew(w, g, t)
	feed(w, 0, 0, "b-never")
	end(w, 0)
	assign(w, 0)
	feed(w, 0, 0, "a-new")
	waiting(t, w, g)
	g.release("a-old")
	g.await(t, "a-new")
	if g.ran("b-never") {
		t.Error("a record of the torn down waiting era ran")
	}
}

func TestRevokeOfWaitingEraKeepsChain(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) { chainKept(t, o, revoke) })
	}
}

func TestLostOfWaitingEraKeepsChain(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) { chainKept(t, o, lose) })
	}
}

func TestLostAssignLostAssignOneStuck(t *testing.T) {
	g := newGated()
	var buf syncBuf
	w := engine(t, g, func(c *Config) { c.DrainTimeout = 500 * time.Millisecond; logTo(&buf)(c) })
	old := oldAndNew(w, g, t)
	lose(w, 0)
	assign(w, 0)
	feed(w, 0, 0, "a-new")
	waiting(t, w, g)
	g.await(t, "a-new") // once DrainTimeout abandons the stuck handler
	if !isClosed(old.abandon) {
		t.Error("the new era started before the stuck one was abandoned")
	}
	eventually(t, "one abandonment log with count=1", func() bool { return len(buf.lines("level=ERROR", "abandoned", "count=1")) == 1 })
}

// The drain budget runs from the teardown, however late the goroutine that
// enforces it is scheduled.
func TestDrainDeadlineFromTeardown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const d = time.Second
		w := &worker{cfg: Config{Logger: quietLogger()}, path: path{drain: d}}
		w.startStream(t.Context())
		defer w.cancel()
		w.drainEntry = func() { <-time.After(d) } // a whole budget late
		p := &part{active: 1, ended: make(chan struct{}), idle: make(chan struct{}), abandon: make(chan struct{})}
		p.ctx, p.cancel = context.WithCancel(w.ctx)
		w.mu.Lock()
		w.parts[p.tp] = p
		w.lose(p)
		w.mu.Unlock()
		<-time.After(d + time.Millisecond)
		synctest.Wait()
		if !isClosed(p.abandon) {
			t.Error("not abandoned DrainTimeout after the teardown")
		}
		w.wg.Wait()
	})
}

func TestExpiryAbandonsBeforeNewEraStarts(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) {
			g := newGated()
			var old atomic.Pointer[part]
			abandonedFirst := make(chan bool, 1)
			g.release("a-new")
			g.then["a-new"] = func() error { abandonedFirst <- isClosed(old.Load().abandon); return nil }
			w := engine(t, g, func(c *Config) { c.Ordering = o; short(c) })
			old.Store(oldAndNew(w, g, t))
			start := time.Now()
			feed(w, 0, 0, "a-new")
			select {
			case first := <-abandonedFirst:
				if !first {
					t.Error("the new era ran before the old one was abandoned")
				}
				if d := time.Since(start); d < 150*time.Millisecond {
					t.Errorf("the new era ran %s after the loss, want about DrainTimeout (200ms)", d)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the new era never started: DrainTimeout did not abandon the old one")
			}
		})
	}
}

func TestAbandonedHandlerKeepsSlot(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) {
			g := newGated()
			var buf syncBuf
			w := engine(t, g, func(c *Config) { c.Ordering, c.MaxConcurrency = o, 1; short(c); logTo(&buf)(c) })
			oldAndNew(w, g, t)
			feed(w, 0, 0, "b-new")
			eventually(t, "the abandonment", func() bool { return len(buf.lines("level=ERROR", "abandoned")) == 1 })
			<-time.After(100 * time.Millisecond) // negative window: the only slot is still taken
			if g.ran("b-new") {
				t.Fatal("a second handler ran beside the abandoned one with MaxConcurrency 1")
			}
			g.release("a-old")
			g.await(t, "b-new")
		})
	}
}

func TestLateSuccessAfterAbandonDropped(t *testing.T) {
	for name, abandon := range map[string]bool{"lost": false, "abandoned": true} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			var buf syncBuf
			var settled atomic.Int64
			w := engine(t, g, func(c *Config) {
				c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) }
				if abandon {
					short(c)
				}
				logTo(&buf)(c)
			})
			assign(w, 0)
			feed(w, 0, 0, "a-old")
			g.await(t, "a-old")
			old := current(w, 0)
			w.mu.Lock()
			it := old.window[0]
			w.mu.Unlock()
			lose(w, 0)
			if abandon {
				eventually(t, "the abandonment", func() bool { return isClosed(old.abandon) })
			}
			g.release("a-old")
			eventually(t, "the handler to return", func() bool { return goroutinesIn("(*worker).resolve(") == 0 })
			w.wg.Wait()
			if n := settled.Load(); n != 0 || it.done {
				t.Errorf("late success: %d OnSettled, done %v; want dropped", n, it.done)
			}
		})
	}
}

func TestLostCancelsHandlers(t *testing.T) {
	cancelled := make(chan struct{})
	started := make(chan struct{})
	w := engine(t, nil, func(c *Config) {
		c.Handler = func(ctx context.Context, _ *kgo.Record) error {
			close(started)
			<-ctx.Done()
			close(cancelled)
			return ctx.Err()
		}
	})
	assign(w, 0)
	feed(w, 0, 0, "a0")
	<-started
	lose(w, 0)
	select {
	case <-cancelled: // at once, not after DrainTimeout (40s)
	case <-time.After(10 * time.Second):
		t.Fatal("the lost partition's handler was not cancelled")
	}
}

// An era torn down but still committable (a revoke or shutdown drain) takes results.
func TestDrainingEraStillPublishes(t *testing.T) {
	g := newGated()
	var settled atomic.Int64
	w := engine(t, g, func(c *Config) { c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) } })
	assign(w, 0)
	feed(w, 0, 0, "a0", "a1")
	g.await(t, "a0")
	p := current(w, 0)
	w.mu.Lock()
	window := p.window
	w.teardown(p)
	w.mu.Unlock()
	if isClosed(p.idle) {
		t.Fatal("idle with a handler running")
	}
	g.release("a0")
	eventually(t, "idle", func() bool { return isClosed(p.idle) })
	w.wg.Wait()
	if p.ctx.Err() == nil {
		t.Error("the idle era's ctx is still registered under the Run's")
	}
	if !window[0].done || settled.Load() != 1 || g.ran("a1") {
		t.Errorf("done %v, %d OnSettled, started %v; want a0 published and a1 never started", window[0].done, settled.Load(), g.log())
	}
}

func TestGoexitAfterAbandonDoesNotStopRun(t *testing.T) {
	for name, abandon := range map[string]bool{"lost": false, "abandoned": true} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			g.then["a-old"] = func() error { runtime.Goexit(); return nil }
			var buf syncBuf
			w := engine(t, g, func(c *Config) {
				if abandon {
					short(c)
				}
				logTo(&buf)(c)
			})
			assign(w, 0)
			feed(w, 0, 0, "a-old")
			g.await(t, "a-old")
			old := current(w, 0)
			lose(w, 0)
			if abandon {
				eventually(t, "the abandonment", func() bool { return isClosed(old.abandon) })
			}
			g.release("a-old")
			eventually(t, "the Error log", func() bool { return len(buf.lines("level=ERROR", "Goexit", "offset=0")) == 1 })
			w.wg.Wait()
			if w.failure() != nil || w.ctx.Err() != nil {
				t.Errorf("failure %v, ctx %v: a dead era's Goexit must not stop Run", w.failure(), w.ctx.Err())
			}
		})
	}
}

// An ordinary handler error that arrives after loss or abandonment is logged too
// (guarantee 13): the record is redelivered and Run goes on. A handler that gives
// up with the cancellation is not news.
func TestLateHandlerErrorLogged(t *testing.T) {
	for name, abandon := range map[string]bool{"lost": false, "abandoned": true} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			g.then["a-old"] = func() error { return errors.New("storage rejected invoice") }
			g.then["b-old"] = func() error { return context.Canceled }
			var buf syncBuf
			w := engine(t, g, func(c *Config) {
				if abandon {
					short(c)
				}
				logTo(&buf)(c)
			})
			assign(w, 0)
			feed(w, 0, 0, "a-old", "b-old")
			g.await(t, "a-old", "b-old")
			old := current(w, 0)
			lose(w, 0)
			if abandon {
				eventually(t, "the abandonment", func() bool { return isClosed(old.abandon) })
			}
			g.release("a-old", "b-old")
			eventually(t, "the Error log", func() bool {
				return len(buf.lines("level=ERROR", "storage rejected invoice", "offset=0")) == 1
			})
			w.wg.Wait()
			if n := len(buf.lines("level=ERROR", "offset=1")); n != 0 || w.failure() != nil || w.ctx.Err() != nil {
				t.Errorf("%d logs for the cancelled handler, failure %v, ctx %v; want none and Run going", n, w.failure(), w.ctx.Err())
			}
		})
	}
}

// An earlier failed attempt is not a late failure when the record then settles.
func TestLateSuccessNotLogged(t *testing.T) {
	var calls atomic.Int32
	gate := make(chan struct{})
	var buf syncBuf
	w := engine(t, nil, func(c *Config) {
		c.MaxAttempts, c.Backoff = 2, time.Millisecond
		c.Handler = func(context.Context, *kgo.Record) error {
			if calls.Add(1) == 1 {
				return errors.New("first try")
			}
			<-gate
			return nil
		}
		logTo(&buf)(c)
	})
	assign(w, 0)
	feed(w, 0, 0, "a0")
	eventually(t, "the second attempt", func() bool { return calls.Load() == 2 })
	lose(w, 0)
	close(gate)
	w.wg.Wait()
	if n := len(buf.lines("level=ERROR")); n != 0 {
		t.Errorf("%d Error logs for a record that settled, want none", n)
	}
}

// A dead-letter produce that fails for its own reason after the loss is logged.
func TestLateDLQErrorLogged(t *testing.T) {
	c := kfakeOnly(t, kfake.SeedTopics(1, "dlq"))
	release := make(chan struct{})
	var sent atomic.Bool
	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		sent.Store(true)
		c.SleepControl(func() { <-release })
		resp := r.(*kmsg.ProduceRequest).ResponseKind().(*kmsg.ProduceResponse)
		for _, rt := range r.(*kmsg.ProduceRequest).Topics {
			st := kmsg.NewProduceResponseTopic()
			st.Topic, st.TopicID = rt.Topic, rt.TopicID
			for _, rp := range rt.Partitions {
				sp := kmsg.NewProduceResponseTopicPartition()
				sp.Partition = rp.Partition
				sp.ErrorCode = kerr.TopicAuthorizationFailed.Code
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	var buf syncBuf
	cfg := streamConfig(c.ListenAddrs(), "absent", "g")
	cfg.MaxAttempts, cfg.DLQTopic = 1, "dlq"
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	logTo(&buf)(&cfg)
	w := startEngine(t, cfg, nil)
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	t.Cleanup(free) // before startEngine's cleanup (LIFO)
	assign(w, 0)
	feed(w, 0, 0, "a0")
	eventually(t, "the dead letter at the broker", sent.Load)
	lose(w, 0)
	free()
	eventually(t, "the Error log", func() bool { return len(buf.lines("level=ERROR", "offset=0", "dead-letter")) == 1 })
	w.wg.Wait()
	if w.failure() != nil || w.ctx.Err() != nil {
		t.Errorf("failure %v, ctx %v: a dead era's DLQ error must not stop Run", w.failure(), w.ctx.Err())
	}
}

// Results are published while the committer reads and pops the window.
func TestSettleConcurrentWithSnapshot(t *testing.T) {
	var settled atomic.Int64
	w := engine(t, nil, func(c *Config) {
		c.PartitionWindow = 64
		c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) }
	})
	assign(w, 0)
	var vs []string
	for i := range 400 {
		vs = append(vs, string(rune('a'+i%20))+"v")
	}
	feed(w, 0, 0, vs...)
	total := 0
	eventually(t, "all 400 committed", func() bool { total += commit(w, 0); return total == 400 })
	eventually(t, "400 OnSettled", func() bool { return settled.Load() == 400 })
}

// Off the streaming path (fallback or budget error) our callbacks do nothing.
func TestCallbacksInertOffStreaming(t *testing.T) {
	for name, mut := range map[string]func(*Config){
		"batch fallback": func(c *Config) { c.ClientOpts = []kgo.Opt{kgo.Balancers(kgo.RangeBalancer())} },
		"budget error":   func(c *Config) { c.DrainTimeout = 41 * time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			w := engine(t, nil, mut)
			w.cl.PauseFetchPartitions(tpMap([]int32{0}))
			assign(w, 0)
			if current(w, 0) != nil || !fetchPaused(w, 0) {
				t.Errorf("assign created %v, paused %v; want nothing done", current(w, 0), fetchPaused(w, 0))
			}
			lose(w, 0)
			revoke(w, 0)
		})
	}
	t.Run("another client", func(t *testing.T) {
		w, other := engine(t, nil, nil), engine(t, nil, nil)
		w.onAssigned(context.Background(), other.cl, tpMap([]int32{0}))
		if current(w, 0) != nil {
			t.Error("a callback for another client created a part")
		}
		assign(w, 0)
		w.onLost(context.Background(), other.cl, tpMap([]int32{0}))
		w.onRevoked(context.Background(), other.cl, tpMap([]int32{0}))
		if current(w, 0) == nil {
			t.Error("a callback for another client ended a part")
		}
	})
}
