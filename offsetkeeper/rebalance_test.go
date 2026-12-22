package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// drains records OnDrain events, with Took checked and zeroed.
type drains struct {
	mu sync.Mutex
	ev []DrainEvent
}

func (d *drains) add(e DrainEvent) {
	if e.Took > 0 {
		e.Took = 0
	} else {
		e.Took = -1 // shows up in a comparison
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ev = append(d.ev, e)
}

func (d *drains) all() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := []string{}
	for _, e := range d.ev {
		out = append(out, fmt.Sprintf("%+v", e))
	}
	return out
}

func (d *drains) hook(c *Config) { c.Hooks.OnDrain = d.add }

// drainOf is the OnDrain event of one topic, as drains.all prints it.
func drainOf(reason, topic string, partitions []int32, drained, cancelled, stuck int) string {
	return fmt.Sprintf("%+v", DrainEvent{Reason: reason, Topic: topic, Partitions: partitions, Drained: drained, Cancelled: cancelled, Stuck: stuck})
}

func (d *drains) want(t *testing.T, want ...string) {
	t.Helper()
	if got := d.all(); !slices.Equal(got, want) {
		t.Errorf("OnDrain = %v, want %v", got, want)
	}
}

// background runs f on a goroutine of its own and returns a channel closed when it ends.
func background(f func()) <-chan struct{} {
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	return done
}

func ends(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// stays fails the test if done closes within a negative window.
func stays(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
		t.Fatalf("%s returned early", what)
	case <-time.After(150 * time.Millisecond):
	}
}

func all(fs ...func(*Config)) func(*Config) {
	return func(c *Config) {
		for _, f := range fs {
			f(c)
		}
	}
}

func drainFor(d time.Duration) func(*Config) { return func(c *Config) { c.DrainTimeout = d } }

func TestEmptyRevokeIsNoop(t *testing.T) {
	g := newGated()
	var d drains
	w := engine(t, g, d.hook)
	assign(w, 0)
	feed(w, 0, 0, "a0")
	g.await(t, "a0")
	ends(t, background(func() { w.onRevoked(context.Background(), w.cl, map[string][]int32{}) }), "an empty revoke")
	if current(w, 0) == nil {
		t.Error("an empty revoke ended a part")
	}
	d.want(t)
}

// A revoke waits for the running records of the revoked partitions, starts no
// other, releases what the era held and reports it.
func TestRevokeDrainsLanes(t *testing.T) {
	g := newGated()
	var d drains
	w := engine(t, g, all(d.hook, func(c *Config) { c.PartitionWindow = 3 }))
	assign(w, 0, 1)
	feed(w, 0, 0, "a0", "a1", "b0", "c0") // c0 is held beyond the window
	g.await(t, "a0", "b0")
	old := current(w, 0)
	done := background(func() { revoke(w, 0) })
	eventually(t, "the teardown", func() bool { return current(w, 0) == nil })
	stays(t, done, "the revoke with handlers running")
	g.release("b0")
	stays(t, done, "the revoke with a handler running")
	g.release("a0")
	ends(t, done, "the revoke")
	if g.ran("a1") || g.ran("c0") {
		t.Errorf("started %v, want nothing after the revoke began", g.log())
	}
	w.mu.Lock()
	if old.window != nil || old.held != nil || old.lanes != nil {
		t.Errorf("window %d, held %d, lanes %d after the revoke; want all released", len(old.window), len(old.held), len(old.lanes))
	}
	w.mu.Unlock()
	if current(w, 1) == nil {
		t.Error("the revoke ended a partition it did not name")
	}
	d.want(t, drainOf("revoked", "t", []int32{0}, 2, 2, 0))
}

// Handler contexts are cancelled a grace before DrainTimeout, not at the start.
func TestRevokeCancelsBeforeAbandon(t *testing.T) {
	var d drains
	started := make(chan struct{})
	cancelled := make(chan time.Time, 1)
	w := engine(t, nil, all(d.hook, drainFor(time.Second), func(c *Config) {
		c.Handler = func(ctx context.Context, _ *kgo.Record) error {
			close(started)
			<-ctx.Done()
			cancelled <- time.Now()
			return ctx.Err()
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	<-started
	from := time.Now()
	ends(t, background(func() { revoke(w, 0) }), "the revoke")
	if after := (<-cancelled).Sub(from); after < 700*time.Millisecond || after >= time.Second {
		t.Errorf("handler cancelled %s into the revoke, want about DrainTimeout less its grace (750ms)", after)
	}
	d.want(t, drainOf("revoked", "t", []int32{0}, 0, 1, 0))
	if err := w.failure(); err != nil {
		t.Errorf("a handler giving up on the cancel stopped Run: %v", err)
	}
}

func TestRevokeAbandonsStuck(t *testing.T) {
	g := newGated()
	var d drains
	var buf syncBuf
	w := engine(t, g, all(d.hook, drainFor(300*time.Millisecond), logTo(&buf)))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	g.await(t, "a0")
	from := time.Now()
	ends(t, background(func() { revoke(w, 0) }), "the revoke")
	if after := time.Since(from); after < 300*time.Millisecond || after > 5*time.Second {
		t.Errorf("revoke took %s, want about DrainTimeout", after)
	}
	d.want(t, drainOf("revoked", "t", []int32{0}, 0, 1, 1))
	eventually(t, "one abandonment log", func() bool { return len(buf.lines("level=ERROR", "abandoned", "count=1")) == 1 })
}

// A record that was popped but has no slot yet must not start once its era ends.
func TestRevokedChildDoesNotHandle(t *testing.T) {
	for name, end := range map[string]func(*worker, ...int32){"revoke": revoke, "lost": lose} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			w := engine(t, g, func(c *Config) { c.MaxConcurrency = 1 })
			assign(w, 0, 1)
			feed(w, 1, 0, "x0") // holds the only slot, on a partition that stays
			g.await(t, "x0")
			feed(w, 0, 0, "b0")
			eventually(t, "b0 waiting for the slot", func() bool { return look(w, 0).active == 1 })
			ends(t, background(func() { end(w, 0) }), "the "+name+", which only a slot waiter is in")
			g.releaseAll()
			eventually(t, "x0 settled", func() bool { return prefix(w, 1) == 1 })
			if g.ran("b0") {
				t.Error("b0 started after its era ended")
			}
			if err := w.failure(); err != nil {
				t.Errorf("a record that never started stopped Run: %v", err)
			}
		})
	}
}

func TestAcquireRefusesEndedEra(t *testing.T) {
	w := &worker{sem: make(chan struct{}, 1)}
	ended := make(chan struct{})
	close(ended)
	for range 100 { // select picks at random between a free slot and the end
		if err := w.acquireUnless(context.Background(), ended); err == nil || len(w.sem) != 0 {
			t.Fatalf("acquire for an ended era = %v with %d slots taken", err, len(w.sem))
		}
	}
}

// A record already started keeps its retries while the revoke drains.
func TestRevokeDrainKeepsRetrying(t *testing.T) {
	var d drains
	var tries atomic.Int64
	w := engine(t, nil, all(d.hook, func(c *Config) {
		c.MaxAttempts, c.Backoff = 2, 200*time.Millisecond
		c.Handler = func(context.Context, *kgo.Record) error {
			if tries.Add(1) == 1 {
				return errors.New("once")
			}
			return nil
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	eventually(t, "the first attempt", func() bool { return tries.Load() == 1 })
	ends(t, background(func() { revoke(w, 0) }), "the revoke")
	d.want(t, drainOf("revoked", "t", []int32{0}, 1, 0, 0))
}

func TestChangedMemberRevokeCleansPart(t *testing.T) {
	var d drains
	cancelled := make(chan struct{})
	started := make(chan struct{})
	w := engine(t, nil, all(d.hook, func(c *Config) {
		c.Handler = func(ctx context.Context, _ *kgo.Record) error {
			close(started)
			<-ctx.Done()
			close(cancelled)
			return ctx.Err()
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	<-started
	w.mu.Lock()
	w.ackMember = "another member"
	w.mu.Unlock()
	from := time.Now()
	ends(t, background(func() { revoke(w, 0) }), "the revoke")
	ends(t, cancelled, "the handler")
	if after := time.Since(from); after > 5*time.Second {
		t.Errorf("a changed member's revoke drained for %s, want the loss", after)
	}
	w.mu.Lock()
	ack := w.ackMember
	w.mu.Unlock()
	if current(w, 0) != nil || ack != "another member" {
		t.Errorf("part %v, ack %q; want the part gone and the ack left for the next assignment", current(w, 0), ack)
	}
	eventually(t, "the loss report", func() bool { return len(d.all()) == 1 })
	d.want(t, drainOf("lost", "t", []int32{0}, 0, 1, 0))
}

// A loss reports its drain once the handlers return, reassigned or not.
func TestLostWithoutReassignmentReportsDrain(t *testing.T) {
	g := newGated()
	var d drains
	w := engine(t, g, d.hook)
	assign(w, 0)
	feed(w, 0, 0, "a0", "a1")
	g.await(t, "a0")
	ends(t, background(func() { lose(w, 0) }), "the loss")
	<-time.After(150 * time.Millisecond) // negative window
	d.want(t)
	g.release("a0")
	eventually(t, "the report", func() bool { return len(d.all()) == 1 })
	d.want(t, drainOf("lost", "t", []int32{0}, 0, 2, 0))
}

// One event per topic and cause, with that topic's partitions in order.
func TestDrainHookReasons(t *testing.T) {
	var d drains
	w := engine(t, newGated(), d.hook)
	both := map[string][]int32{"u": {1, 0}, "t": {2}}
	w.onAssigned(context.Background(), w.cl, both)
	w.onRevoked(context.Background(), w.cl, both)
	d.want(t, drainOf("revoked", "t", []int32{2}, 0, 0, 0), drainOf("revoked", "u", []int32{0, 1}, 0, 0, 0))
	d.ev = nil
	w.onAssigned(context.Background(), w.cl, both)
	w.onLost(context.Background(), w.cl, both)
	eventually(t, "the loss report", func() bool { return len(d.all()) == 2 })
	d.want(t, drainOf("lost", "t", []int32{2}, 0, 0, 0), drainOf("lost", "u", []int32{0, 1}, 0, 0, 0))
	d.ev = nil
	w.onAssigned(context.Background(), w.cl, both)
	if err := w.shutdown(); err != nil {
		t.Errorf("shutdown = %v", err)
	}
	d.want(t, drainOf("shutdown", "t", []int32{2}, 0, 0, 0), drainOf("shutdown", "u", []int32{0, 1}, 0, 0, 0))
}

func TestStreamingMaxConcurrencyWarn(t *testing.T) {
	for limit, want := range map[int]int{1: 1, 2: 0} {
		var buf syncBuf
		w := engine(t, nil, all(logTo(&buf), func(c *Config) { c.MaxConcurrency = limit }))
		assign(w, 0, 1)
		for i := range int64(2) {
			w.admit(kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "t", Partitions: []kgo.FetchPartition{
				{Partition: 0, Records: []*kgo.Record{record(0, i, "a0")}},
				{Partition: 1, Records: []*kgo.Record{record(1, i, "b0")}},
			}}}}})
		}
		if got := len(buf.lines("level=WARN", "MaxConcurrency")); got != want {
			t.Errorf("MaxConcurrency=%d over 2 partitions: %d Warn lines, want %d", limit, got, want)
		}
	}
}

func TestAssignWhileClosingCreatesNoParts(t *testing.T) {
	w := engine(t, nil, nil)
	w.beginClose()
	assign(w, 0)
	if current(w, 0) != nil {
		t.Error("a partition assigned while closing got a part")
	}
}

// From the start of a shutdown no drain goroutine starts: shutdown itself
// waits for what is torn down, and abandons it at its deadline.
func TestShutdownWaitsDrainingEras(t *testing.T) {
	g := newGated()
	var buf syncBuf
	var d drains
	w := engine(t, g, all(d.hook, drainFor(400*time.Millisecond), logTo(&buf)))
	assign(w, 0, 1)
	feed(w, 0, 0, "a0")
	g.await(t, "a0")
	from := time.Now()
	w.beginClose()
	lose(w, 0)
	if n := goroutinesIn("(*worker).awaitDrain("); n != 0 {
		t.Errorf("%d drain goroutines started while closing", n)
	}
	done := background(func() { _ = w.shutdown() })
	stays(t, done, "shutdown with a draining era")
	ends(t, done, "shutdown")
	if after := time.Since(from); after < 400*time.Millisecond {
		t.Errorf("shutdown returned after %s, before DrainTimeout", after)
	}
	if len(buf.lines("level=ERROR", "abandoned", "count=1")) != 1 {
		t.Errorf("log lacks the abandonment: %s", buf.String())
	}
	d.want(t, drainOf("shutdown", "t", []int32{1}, 0, 0, 0), drainOf("lost", "t", []int32{0}, 0, 1, 1))
}

// A revoke that arrives while shutdown drains returns only after shutdown has
// committed, so the group cannot hand the partition on before that.
func TestRevokeDuringShutdownWaitsForIt(t *testing.T) {
	g := newGated()
	w := engine(t, g, nil)
	assign(w, 0)
	feed(w, 0, 0, "a0")
	g.await(t, "a0")
	down := background(func() { _ = w.shutdown() })
	eventually(t, "the teardown", func() bool { return current(w, 0) == nil })
	revoked := background(func() { revoke(w, 0) })
	stays(t, revoked, "a revoke during the shutdown drain")
	g.release("a0")
	ends(t, down, "shutdown")
	ends(t, revoked, "the revoke")
}

func TestShutdownResumesFetches(t *testing.T) {
	w := engine(t, newGated(), all(drainFor(100*time.Millisecond), func(c *Config) { c.PartitionWindow = 1 }))
	assign(w, 0)
	feed(w, 0, 0, "a0", "a1")
	if !fetchPaused(w, 0) {
		t.Fatal("not paused")
	}
	if err := w.shutdown(); err != nil {
		t.Fatalf("shutdown = %v", err)
	}
	if fetchPaused(w, 0) {
		t.Error("still paused after shutdown")
	}
}

// A fatal outcome of a draining era must not release the partition's next era.
func TestFatalOutcomeStartsNoSuccessor(t *testing.T) {
	g := newGated()
	g.then["a-old"] = func() error { return errors.New("boom") }
	w := engine(t, g, nil)
	// The failing lane dawdles after publishing: a successor released before the
	// failure was recorded would run meanwhile.
	w.published = func() { <-time.After(200 * time.Millisecond) }
	assign(w, 0)
	feed(w, 0, 0, "a-old")
	g.await(t, "a-old")
	w.mu.Lock()
	w.teardown(w.parts[topicPart{"t", 0}]) // as a revoke drain leaves it
	w.mu.Unlock()
	assign(w, 0)
	feed(w, 0, 1, "a-new")
	g.release("a-old")
	eventually(t, "the failure", func() bool { return w.failure() != nil })
	<-time.After(100 * time.Millisecond) // negative window
	if v := look(w, 0); g.ran("a-new") || v.running != 0 {
		t.Errorf("view %+v, started %v: the next era started after a fatal outcome", v, g.log())
	}
}

// The tests below use a real group: the broker rebalances and the callbacks
// are kgo's own calls.

// second joins another member to the group, which takes one of two partitions.
func second(t *testing.T, brokers []string, topic, group string, handle func(context.Context, *kgo.Record) error, opts ...kgo.Opt) {
	t.Helper()
	cfg := streamConfig(brokers, topic, group, append(opts, kgo.HeartbeatInterval(100*time.Millisecond))...)
	if handle != nil {
		cfg.Handler = handle
	}
	run(t, cfg)
}

func TestRevokeCommitsPrefix(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	g := newGated()
	var d drains
	a := consume(t, brokers, topic, group, liveOpts{g: g, mut: d.hook})
	a.assigned(2)
	for p := range int32(2) {
		a.produce(p, "a0", "b0", "c0")
		g.release("a0")
	}
	g.release("c0") // settled behind the held b0
	for p := range int32(2) {
		a.settled(p, 1, 3)
	}
	var mu sync.Mutex
	firsts := map[int32]int64{}
	second(t, brokers, topic, group, func(_ context.Context, r *kgo.Record) error {
		mu.Lock()
		defer mu.Unlock()
		if _, ok := firsts[r.Partition]; !ok {
			firsts[r.Partition] = r.Offset
		}
		return nil
	})
	eventually(t, "the revoke to begin", func() bool { return len(a.parts()) == 1 })
	kept := a.parts()[0].tp.partition
	moved := 1 - kept
	g.release("b0")
	eventually(t, "the new owner", func() bool {
		mu.Lock()
		defer mu.Unlock()
		_, ok := firsts[moved]
		return ok || a.committed(moved) == 3
	})
	if got := a.committed(moved); got != 3 {
		t.Errorf("revoked partition committed %d, want 3: the whole prefix drained", got)
	}
	if got := a.committed(kept); got != -1 {
		t.Errorf("kept partition committed %d by a revoke", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if first, ok := firsts[moved]; ok && first != 3 {
		t.Errorf("the new owner started at %d, want 3", first)
	}
	eventually(t, "the report", func() bool { return len(d.all()) == 1 })
}

// No record is polled while a revoke drains.
func TestRevokeDrainBlocksPoll(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	g := newGated()
	a := consume(t, brokers, topic, group, liveOpts{g: g})
	a.assigned(2)
	a.produce(0, "a0")
	a.produce(1, "b0")
	g.await(t, "a0", "b0")
	second(t, brokers, topic, group, nil)
	eventually(t, "the revoke to begin", func() bool { return len(a.parts()) == 1 })
	kept := a.parts()[0].tp.partition
	a.produce(kept, "c0")
	<-time.After(time.Second) // negative window
	if _, n := a.state(kept); n != 1 || g.ran("c0") {
		t.Errorf("window %d, started %v: polled while the revoke drained", n, g.log())
	}
	g.releaseAll()
	g.await(t, "c0")
}

func TestRevokeCommitErrorStopsRun(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.RequestRetries(0)}})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	answer(c, 1, kerr.GroupAuthorizationFailed.Code)
	l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	stopped(t, l.w, "offsetkeeper: commit: "+topic+"/0 offset 1: GROUP_AUTHORIZATION_FAILED")
	if got := l.commits(); len(got) != 1 || got[0].Err == nil {
		t.Errorf("OnCommit = %+v, want the failed final commit", got)
	}
}

// kgo calls onLost, not onRevoked, when the broker no longer knows a member
// that owns partitions, and a loss commits nothing.
func TestUnknownMemberOwnedCallsLost(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	var d drains
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{mut: d.hook})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	var once atomic.Bool
	c.ControlKey(int16(kmsg.Heartbeat), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !once.CompareAndSwap(false, true) {
			return nil, nil, false
		}
		resp := r.ResponseKind().(*kmsg.HeartbeatResponse)
		resp.ErrorCode = kerr.UnknownMemberID.Code
		return resp, nil, true
	})
	eventually(t, "the loss report", func() bool { return len(d.all()) == 1 })
	d.want(t, drainOf("lost", topic, []int32{0}, 0, 0, 0))
	if n := l.sent.n.Load(); n != 0 {
		t.Errorf("%d commit requests for a lost partition", n)
	}
}

// A hook that never returns, run on kgo's callback goroutine, stops Run and
// still lets the rebalance finish.
func TestRevokeHookGoexitReleasesPollGate(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	var assigned atomic.Int64
	cfg := streamConfig(brokers, topic, group, kgo.HeartbeatInterval(100*time.Millisecond))
	cfg.Hooks.OnDrain = func(e DrainEvent) {
		if e.Reason == "revoked" {
			runtime.Goexit()
		}
	}
	cfg.Handler = func(context.Context, *kgo.Record) error { assigned.Add(1); return nil }
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	go func() { done <- Run(ctx, cfg) }()
	testenv.Produce(t, brokers, records(topic, 4)...)
	eventually(t, "the first member consuming", func() bool { return assigned.Load() > 0 })
	second(t, brokers, topic, group, nil)
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "hook OnDrain did not return") {
			t.Errorf("Run = %v, want the Goexit", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return: the poll gate stayed held")
	}
}

// B1: shut down in the middle of a revoke drain. The other member takes the
// partition only after the final commit, which can therefore not rewind it.
func TestShutdownDuringRevokeNoRewind(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	g := newGated()
	var held atomic.Int64
	cfg := streamConfig(brokers, topic, group, kgo.HeartbeatInterval(100*time.Millisecond))
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		if r.Offset == 1 {
			held.Add(1)
			return g.handle(ctx, r)
		}
		return nil
	}
	stop := run(t, cfg)
	t.Cleanup(g.releaseAll) // LIFO: released before run's cleanup waits for Run
	for p := range int32(2) {
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Partition: p, Key: []byte("a"), Value: []byte("a0")},
			&kgo.Record{Topic: topic, Partition: p, Key: []byte("b"), Value: []byte("b0")})
	}
	eventually(t, "both second records running", func() bool { return held.Load() == 2 })
	var mu sync.Mutex
	var theirs []int64
	var drainsLog syncBuf
	other := streamConfig(brokers, topic, group, kgo.HeartbeatInterval(100*time.Millisecond), kgo.WithLogger(kgo.BasicLogger(&drainsLog, kgo.LogLevelInfo, nil)))
	other.Handler = func(_ context.Context, r *kgo.Record) error {
		mu.Lock()
		defer mu.Unlock()
		theirs = append(theirs, r.Offset)
		return nil
	}
	run(t, other)
	testenv.Eventually(t, 30*time.Second, func() bool { return len(drainsLog.lines("joined")) > 0 }, "the second member to join")
	<-time.After(500 * time.Millisecond) // let the first member's revoke begin
	returned := background(func() {
		if err := stop(); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
	stays(t, returned, "Run with handlers running")
	mu.Lock()
	early := len(theirs)
	mu.Unlock()
	if early != 0 {
		t.Errorf("the second member handled %d records while the first still held them", early)
	}
	g.releaseAll()
	ends(t, returned, "Run")
	testenv.Eventually(t, 30*time.Second, func() bool {
		at := testenv.Committed(t, brokers, group, topic)
		return at[0] == 2 && at[1] == 2
	}, "both partitions committed")
	mu.Lock()
	defer mu.Unlock()
	if len(theirs) != 0 {
		t.Errorf("the second member redid offsets %v after the first committed them all", theirs)
	}
}

// A revoke that starts while closing ends by the shutdown's drain deadline, not
// by one of its own.
func TestRevokeWhileClosingUsesShutdownDeadline(t *testing.T) {
	g := newGated()
	w := engine(t, g, drainFor(800*time.Millisecond))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	g.await(t, "a0") // a record not yet popped would not be waited for
	deadline := w.beginClose()
	<-time.After(500 * time.Millisecond)
	ends(t, background(func() { revoke(w, 0) }), "the revoke")
	if late := time.Since(deadline); late < 0 || late > 300*time.Millisecond {
		t.Errorf("the revoke ended %s after the shutdown's drain deadline, want at it", late)
	}
}

// While closing, a revoke's commit failure does not replace the processing error:
// Run returns both.
func TestRevokeErrorWhileClosingIsReturned(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.RequestRetries(0)}})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	answer(c, 1, kerr.GroupAuthorizationFailed.Code)
	boom := errors.New("boom")
	l.w.fail(boom)
	l.w.beginClose()
	l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	err := l.w.shutdown()
	if !errors.Is(err, boom) || !errors.Is(err, kerr.GroupAuthorizationFailed) || strings.Index(err.Error(), "boom") > strings.Index(err.Error(), "commit: ") {
		t.Errorf("shutdown = %v, want the processing error then the commit error", err)
	}
}

// A loss reaches the eras a shutdown or a revoke has taken and not yet
// committed, running or idle: nothing of them settles or is reported twice.
// Once a revoke or a shutdown has committed its eras, the worker no longer holds
// them.
func TestTakenReleasedAfterHandoff(t *testing.T) {
	for name, end := range map[string]func(*worker){
		"shutdown": func(w *worker) { _ = w.shutdown() },
		"revoke":   func(w *worker) { revoke(w, 0, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			w := engine(t, nil, nil)
			assign(w, 0, 1)
			feed(w, 0, 0, "a0")
			eventually(t, "a0 settled", func() bool { return prefix(w, 0) == 1 })
			end(w)
			w.mu.Lock()
			defer w.mu.Unlock()
			if len(w.taken) != 0 {
				t.Errorf("%d eras still held after %s, want 0", len(w.taken), name)
			}
		})
	}
}

func TestLossReachesTakenEras(t *testing.T) {
	for name, end := range map[string]func(*worker){
		"shutdown": func(w *worker) { _ = w.shutdown() },
		"revoke":   func(w *worker) { revoke(w, 0, 1, 2) },
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			var d drains
			var settled atomic.Int64
			w := engine(t, g, all(d.hook, drainFor(5*time.Second), func(c *Config) {
				c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) }
			}))
			assign(w, 0, 1, 2)
			feed(w, 0, 0, "a0", "b0") // b0 settles while draining, before the loss
			feed(w, 1, 0, "c0")       // idle at the loss
			feed(w, 2, 0, "d0")       // kept
			g.release("c0")
			g.await(t, "a0", "b0", "d0")
			eventually(t, "c0 settled", func() bool { return settled.Load() == 1 })
			a := current(w, 0)
			done := background(func() { end(w) })
			eventually(t, "the teardown", func() bool { return current(w, 0) == nil })
			g.release("b0")
			eventually(t, "b0 settled", func() bool { return settled.Load() == 2 })
			lose(w, 0, 1)
			w.mu.Lock()
			if !a.sealed || a.window != nil || a.lanes != nil {
				t.Errorf("lost era: sealed %t, window %d, lanes %d; want sealed and released", a.sealed, len(a.window), len(a.lanes))
			}
			w.mu.Unlock()
			if a.ctx.Err() == nil {
				t.Error("the lost era's handlers were not cancelled")
			}
			g.release("a0", "d0")
			ends(t, done, name)
			// The teardown may return while the released lanes are still
			// running, and each record's OnSettled fires inside its lane: join
			// the lanes under a deadline so the count below is the final one.
			waited := make(chan struct{})
			go func() { defer close(waited); w.wg.Wait() }()
			select {
			case <-waited:
			case <-time.After(10 * time.Second):
				t.Fatal("the released lanes did not stop")
			}
			if n := settled.Load(); n != 3 { // c0, b0 before the loss and the kept d0
				t.Errorf("OnSettled ran %d times, want 3: none for a0 after the loss", n)
			}
			reason := map[string]string{"shutdown": DrainReasonShutdown, "revoke": DrainReasonRevoked}[name]
			kept := drainOf(reason, "t", []int32{2}, 1, 0, 0)
			lost := drainOf("lost", "t", []int32{0, 1}, 0, 1, 0)
			eventually(t, "both drain events", func() bool { return len(d.all()) >= 2 })
			got := d.all()
			slices.Sort(got)
			want := []string{kept, lost}
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Errorf("OnDrain = %v, want %v", got, want)
			}
		})
	}
}

type manageErrors chan error

func (h manageErrors) OnGroupManageError(err error) {
	select {
	case h <- err:
	default:
	}
}

// The same with a broker's UNKNOWN_MEMBER_ID while a shutdown drains: the lost
// era gets no OnSettled and no final commit.
func TestBrokerLossDuringShutdown(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	g := newGated()
	var armed atomic.Bool
	var settled atomic.Int64
	var d drains
	events := make(manageErrors, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{
		g: g, opts: []kgo.Opt{kgo.WithHooks(events)},
		mut: all(d.hook, drainFor(3*time.Second), func(c *Config) {
			c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) }
		}),
	})
	l.assigned(1)
	l.produce(0, "a0", "b0")
	g.await(t, "a0", "b0")
	g.release("a0")
	l.settled(0, 1, 2) // a prefix a final commit would send
	c.ControlKey(int16(kmsg.Heartbeat), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !armed.CompareAndSwap(true, false) {
			return nil, nil, false
		}
		resp := req.ResponseKind().(*kmsg.HeartbeatResponse)
		resp.ErrorCode = kerr.UnknownMemberID.Code
		return resp, nil, true
	})
	l.w.cancel()
	// As in Run: a poll still running would keep the rebalance, and so the loss, blocked.
	eventually(t, "the poller to end", func() bool { return goroutinesIn("(*worker).pollStream(") == 0 })
	done := background(func() { _ = l.w.shutdown() })
	defer func() { g.release("b0"); ends(t, done, "shutdown") }()
	eventually(t, "the teardown", func() bool { return len(l.parts()) == 0 })
	armed.Store(true)
	select {
	case err := <-events:
		if !errors.Is(err, kerr.UnknownMemberID) {
			t.Fatalf("group error %v, want UNKNOWN_MEMBER_ID", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no loss while the handler ran")
	}
	g.release("b0")
	ends(t, done, "shutdown")
	if n, sent := settled.Load(), l.sent.n.Load(); n != 1 || sent != 0 {
		t.Errorf("%d OnSettled and %d commits, want a0's only and none", n, sent)
	}
	d.want(t, drainOf("lost", topic, []int32{0}, 0, 1, 0))
}

// Once the final prefix is frozen the era keeps counts, not records: the queued
// one and the one settled behind a gap are released while the reply is awaited.
func TestFinalCommitReleasesRecordsBeforeReply(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	g := newGated()
	var d drains
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{g: g, mut: all(d.hook, drainFor(300*time.Millisecond))})
	l.assigned(1)
	l.produce(0, "a0", "b0", "b1", "c0")
	g.release("a0", "c0")
	g.await(t, "b0") // never released: abandoned, so the gap stays
	l.settled(0, 1, 4)
	eventually(t, "c0 settled behind b0", func() bool {
		l.w.mu.Lock()
		defer l.w.mu.Unlock()
		return l.w.parts[topicPart{topic, 0}].window[3].done
	})
	p := l.parts()[0]
	l.w.mu.Lock()
	b := p.lanes[laneKey{key: "b"}]
	l.w.mu.Unlock()
	release := hold(t, c)
	done := background(func() { l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{topic: {0}}) })
	defer func() { release(); ends(t, done, "revoke") }()
	eventually(t, "the final commit written", func() bool { return l.sent.n.Load() == 1 })
	l.w.mu.Lock()
	if p.window != nil || p.held != nil || p.lanes != nil || b.q != nil {
		t.Errorf("awaiting the reply: window %d, held %d, lanes %d, queued %d; want all released", len(p.window), len(p.held), len(p.lanes), len(b.q))
	}
	l.w.mu.Unlock()
	// Too late for this era: its commit is on the wire, so it stays revoked.
	l.w.onLost(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	release()
	ends(t, done, "revoke")
	if e := l.commits(); len(e) != 1 || e[0].Err != nil || e[0].Records != 1 || e[0].InFlight != 3 {
		t.Errorf("OnCommit %+v, want 1 record and 3 in flight", e)
	}
	d.want(t, drainOf("revoked", topic, []int32{0}, 0, 2, 1))
}
