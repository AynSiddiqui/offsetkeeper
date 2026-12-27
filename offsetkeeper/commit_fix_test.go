package offsetkeeper

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// A revoke or a shutdown may hold an era that is in neither map when the topic is
// confirmed recreated: its final commit must not go out.
func TestFinalSkipsRecreatedDetachedEra(t *testing.T) {
	_, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{zeroIDs: true})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	w := l.w
	w.mu.Lock()
	p := w.parts[topicPart{topic, 0}]
	w.teardown(p) // idle: in neither map, and still held by the caller
	w.stopTopic(topic)
	w.mu.Unlock()
	if err := w.commitFinal([]*part{p}); err != nil {
		t.Errorf("commitFinal = %v", err)
	}
	if n, e := l.sent.n.Load(), l.commits(); n != 0 || len(e) != 0 {
		t.Errorf("%d requests, events %+v after the recreation, want none", n, e)
	}
}

// committedOK is a response confirming offset commits of partition 0 of topic.
func committedOK(topic string, id [16]byte) *kmsg.OffsetCommitResponse {
	return &kmsg.OffsetCommitResponse{Version: 1, Topics: []kmsg.OffsetCommitResponseTopic{
		{Topic: topic, TopicID: id, Partitions: []kmsg.OffsetCommitResponseTopicPartition{{Partition: 0}}},
	}}
}

func TestLateBufferedReplyNeverPops(t *testing.T) {
	for range 100 {
		p := &part{tp: topicPart{"t", 0}, window: []*item{{rec: record(0, 0, "a0"), done: true}}}
		w := &worker{parts: map[topicPart]*part{p.tp: p}, path: path{window: 1}}
		cs := claimsOf([]*part{p})
		until := time.Now().Add(-time.Second)
		out := make(chan reply, 1)
		out <- reply{route: 1, resp: committedOK("t", noID), at: time.Now()}
		w.apply(cs, out, until)
		if len(p.window) != 1 || !errors.Is(cs[0].ev.Err, context.DeadlineExceeded) {
			t.Fatalf("a late reply: window %d, event error %v; want it discarded", len(p.window), cs[0].ev.Err)
		}
	}
}

// Each route is judged by when its own reply arrived, not by which the waiter
// happened to receive before its timer.
func TestTimelyRouteKeptLateRouteDropped(t *testing.T) {
	for range 100 {
		a := &part{tp: topicPart{"a", 0}, topicID: [16]byte{1}, window: []*item{{rec: &kgo.Record{Topic: "a"}, done: true}}}
		b := &part{tp: topicPart{"b", 0}, window: []*item{{rec: &kgo.Record{Topic: "b"}, done: true}}}
		w := &worker{parts: map[topicPart]*part{a.tp: a, b.tp: b}, path: path{window: 2}}
		cs := claimsOf([]*part{a, b})
		until := time.Now().Add(-time.Second)
		out := make(chan reply, 2)
		out <- reply{route: 1, resp: committedOK("b", noID), at: until.Add(time.Millisecond)}
		out <- reply{route: 0, resp: committedOK("", [16]byte{1}), at: until.Add(-time.Millisecond)}
		w.apply(cs, out, until)
		if cs[0].ev.Err != nil || cs[1].ev.Err == nil || len(a.window) != 0 || len(b.window) != 1 {
			t.Fatalf("errors %v and %v, windows %d and %d; want only the timely route popped", cs[0].ev.Err, cs[1].ev.Err, len(a.window), len(b.window))
		}
	}
}

// Of two requests, one is answered late: it is dropped, wakes the committer and
// reports nothing more.
func TestOneRouteLateKicksOnce(t *testing.T) {
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 2)
	var settled atomic.Int64
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{
		mut: func(c *Config) { c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) } },
	})
	l.assigned(2)
	l.produce(0, "a0")
	l.produce(1, "b0")
	l.settled(0, 1, 1)
	l.settled(1, 1, 1)
	// OnSettled runs after each settle's wake, so once both have reported, the
	// setup's three wakes (the assignment and the two settles) have all been
	// posted; the cap-1 channel holds one token, which the drain below takes.
	eventually(t, "the settles to report", func() bool { return settled.Load() == 2 })
	l.w.mu.Lock()
	l.w.parts[topicPart{topic, 1}].topicID = noID
	l.w.mu.Unlock()
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	var seen int
	c.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if seen++; seen == 2 {
			c.SleepControl(func() { <-release })
		}
		return nil, nil, false
	})
	drain := func() bool {
		select {
		case <-l.w.kick:
			return true
		default:
			return false
		}
	}
	drain() // the settles'
	l.w.commitBackground()
	_, n0 := l.state(0)
	_, n1 := l.state(1)
	if n0+n1 != 1 || len(l.commits()) != 2 {
		t.Fatalf("windows %d and %d, events %+v; want one popped and one timed out", n0, n1, l.commits())
	}
	if drain() {
		t.Error("the timely reply kicked the committer")
	}
	free()
	eventually(t, "the late reply", func() bool { return l.w.inflight.Load() == 0 })
	eventually(t, "its kick", drain)
	if n := len(l.commits()); n != 2 {
		t.Errorf("%d events after the late reply, want 2", n)
	}
}

func TestLossStopsLaneWhileCommitHeld(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	g := newGated()
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{g: g})
	l.assigned(1)
	l.produce(0, "a0", "a1", "a2")
	g.release("a0")
	l.settled(0, 1, 3)
	g.await(t, "a1")
	release := hold(t, c)
	background := make(chan struct{})
	go func() { defer close(background); l.w.commitBackground() }()
	eventually(t, "the in-flight request", func() bool { return l.sent.n.Load() == 1 })
	lost := make(chan struct{})
	go func() {
		defer close(lost)
		l.w.onLost(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	}()
	defer func() { release(); <-background; <-lost }()
	select {
	case <-lost:
	case <-time.After(5 * time.Second):
		t.Error("the loss waited for the commit in hand")
	}
	g.release("a1")
	<-time.After(200 * time.Millisecond) // negative window
	if g.ran("a2") {
		t.Error("a2 started after the loss while a commit was held")
	}
}

// One poll may hold chunks of a topic under different ids: only the partition
// whose id changed is torn down.
func TestMixedFetchedTopicIDsPartitionLocal(t *testing.T) {
	for _, changed := range []int32{0, 1} {
		w := engine(t, nil, nil)
		kept := 1 - changed
		assign(w, 0, 1)
		w.admit(fetchWithID(1, 0, 0, "a0"))
		w.admit(fetchWithID(1, 1, 0, "b0"))
		w.admit(append(fetchWithID(1, kept, 1, "b1"), fetchWithID(2, changed, 1, "a1")...))
		if current(w, changed) != nil || current(w, kept) == nil {
			t.Errorf("changed %d held %v, partition %d held %v; want only the second", changed, current(w, changed) != nil, kept, current(w, kept) != nil)
		}
	}
}

func TestConflictingTopicIDsAdmitNeither(t *testing.T) {
	for name, first := range map[string]byte{"changed first": 2, "changed last": 1} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			w := engine(t, g, nil)
			assign(w, 0)
			w.admit(append(fetchWithID(first, 0, 0, "a0"), fetchWithID(3-first, 0, 1, "b0")...))
			<-time.After(100 * time.Millisecond) // negative window
			if current(w, 0) != nil || !fetchPaused(w, 0) || len(g.log()) != 0 {
				t.Errorf("held %v, paused %v, started %v; want neither chunk and the partition paused", current(w, 0) != nil, fetchPaused(w, 0), g.log())
			}
		})
	}
}

func TestTransientCommitErrors(t *testing.T) {
	missing := verdict(claim{ev: CommitEvent{Topic: "t"}}, reply{resp: &kmsg.OffsetCommitResponse{Version: 1}})
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"retriable broker error":    {kerr.NotCoordinator, true},
		"ownership moved":           {kerr.IllegalGeneration, true},
		"authorization":             {kerr.GroupAuthorizationFailed, false},
		"local expiry":              {errNoReply, true},
		"cancel":                    {context.Canceled, true},
		"connection closed":         {io.EOF, true},
		"torn response":             {io.ErrUnexpectedEOF, true},
		"refused dial":              {&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, true},
		"no result":                 {missing, true},
		"version below MinVersions": {errors.New("request key 8 version returned has max version 9 below the user defined min of 10"), false},
		"anything else":             {errors.New("broker is too old"), false},
	} {
		// A first-read EOF is the one error the proven commit changes; kgo's own
		// classification is what the rest of the table pins, so proven is off.
		if got := transient(tc.err, false); got != tc.want {
			t.Errorf("%s: transient(%v) = %v, want %v", name, tc.err, got, tc.want)
		}
		if got := transient(tc.err, true); got != tc.want {
			t.Errorf("%s: transient(%v, proven) = %v, want %v", name, tc.err, got, tc.want)
		}
	}
}

// MinVersions that demands v10 can never send the by-name commit of a zero id.
func TestPermanentCommitErrorStopsRun(t *testing.T) {
	_, brokers, topic := faults(t, 1)
	min := new(kversion.Versions)
	min.SetMaxKeyVersion(int16(kmsg.OffsetCommit), 10)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{zeroIDs: true, opts: []kgo.Opt{kgo.MinVersions(min)}})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	l.w.commitBackground()
	stopped(t, l.w, "offsetkeeper: commit: "+topic+"/0 offset 1: ")
}

func TestMissingResultWarnsOnce(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		return respond(r.(*kmsg.OffsetCommitRequest), nil), nil, true
	})
	for range 3 {
		if !l.w.commitBackground() {
			t.Fatal("nothing to retry")
		}
	}
	if warns, all := l.buf.lines("level=WARN", "no result"), l.buf.lines("level=WARN"); len(warns) != 1 || len(all) != 1 || l.w.failure() != nil {
		t.Errorf("failure %v, log %s; want one Warn for the topic and a retry", l.w.failure(), l.buf.String())
	}
}

type commitTimes chan time.Time

func (c commitTimes) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if key == int16(kmsg.OffsetCommit) && err == nil {
		c <- time.Now()
	}
}

// The floor runs from when an attempt starts, not from before its wait for the
// commit in hand.
func TestCommitFloorAfterLockWait(t *testing.T) {
	_, brokers, topic := faults(t, 1)
	g := newGated()
	times := make(commitTimes, 2)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{
		g: g, opts: []kgo.Opt{kgo.WithHooks(times)},
		hook: func(e CommitEvent) {
			if e.Offset == 1 {
				g.release("a1")
			}
		},
	})
	l.assigned(1)
	l.produce(0, "a0", "a1")
	g.release("a0")
	l.settled(0, 1, 2)
	l.w.commitMu.Lock()
	unlock := sync.OnceFunc(l.w.commitMu.Unlock)
	defer unlock()
	l.w.wg.Go(l.w.commitLoop)
	eventually(t, "the committer waiting for commitMu", func() bool { return goroutinesIn("(*worker).commitBackground(") > 0 })
	<-time.After(2 * commitFloor)
	unlock()
	var sent [2]time.Time
	for i := range sent {
		select {
		case sent[i] = <-times:
		case <-time.After(5 * time.Second):
			t.Fatal("missing commit")
		}
	}
	// The hook is stamped after the write, so allow it a little.
	if d := sent[1].Sub(sent[0]); d < commitFloor-5*time.Millisecond {
		t.Errorf("background commits %s apart, want %s", d, commitFloor)
	}
}

// The window is freed by commits, and one commit per 100ms caps a partition at
// about window/10 records per second however fast the handlers are. A commit
// goes out at once when half the window is settled, without waiting out the
// floor of an attempt already in flight.
func TestHalfWindowSettledCommitsAtOnce(t *testing.T) {
	_, brokers, topic := faults(t, 1)
	g := newGated()
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{
		g:   g,
		mut: func(c *Config) { c.PartitionWindow = 4 },
	})
	l.assigned(1)
	l.w.wg.Go(l.w.commitLoop)
	l.produce(0, "a0", "b1", "c2", "d3")
	g.await(t, "a0", "b1", "c2", "d3")

	// The first commit covers a0 alone and starts the floor: the next one waits
	// it out unless the half window settles first.
	g.release("a0")
	eventually(t, "the first commit", func() bool {
		for _, e := range l.commits() {
			if e.Offset == 1 {
				return true
			}
		}
		return false
	})

	settledHalf := time.Now()
	g.release("b1", "c2")
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	var d time.Duration
	for d == 0 {
		select {
		case <-deadline.C:
			t.Fatal("no commit after half the window settled")
		case <-tick.C:
			for _, e := range l.commits() {
				if e.Offset == 3 { // a0, b1 and c2: the window's settled half
					d = time.Since(settledHalf)
				}
			}
		}
	}
	if d > 60*time.Millisecond {
		t.Errorf("commit came %s after half the window settled, want under %s (the floor of an attempt in flight is %s)", d, 60*time.Millisecond, commitFloor)
	}
	g.releaseAll()
}

// A partition paused on bytes holds fewer than half a window of records and
// would wait out the commit floor each time: half the byte bound counts as a
// crossing too. With a window far above the records settled, only the byte
// bound can fire, and the commit covering the crossing goes out at once.
func TestHalfByteBoundSettledCommitsAtOnce(t *testing.T) {
	_, brokers, topic := faults(t, 1)
	// The records are near the 1 MiB message cap, too big for the gated
	// handler's value-keyed gates: one gate per offset instead.
	var gmu sync.Mutex
	gates := map[int64]chan struct{}{}
	gate := func(off int64) chan struct{} {
		gmu.Lock()
		defer gmu.Unlock()
		if gates[off] == nil {
			gates[off] = make(chan struct{})
		}
		return gates[off]
	}
	release := func(off int64) { close(gate(off)) }
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{
		bp: true,
		mut: func(c *Config) {
			c.PartitionWindow = 1000
			c.Handler = func(ctx context.Context, r *kgo.Record) error {
				select {
				case <-gate(r.Offset):
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		},
	})
	l.assigned(1)
	l.w.wg.Go(l.w.commitLoop)
	const big = 700000 // below the 1 MiB message cap: three of them pass half the 4 MiB byte bound
	l.produce(0, "a0", "b1"+strings.Repeat("x", big), "c2"+strings.Repeat("y", big), "d3"+strings.Repeat("z", big))

	// The first commit covers a0 alone and starts the floor: the next one waits
	// it out unless half the byte bound settles first.
	release(0)
	eventually(t, "the first commit", func() bool {
		for _, e := range l.commits() {
			if e.Offset == 1 {
				return true
			}
		}
		return false
	})

	// b1 and c2 settle below half the bound; d3's settle crosses it. Only the
	// byte bound can fire here: three settled records never reach the window's
	// half (500 of 1000).
	settledHalf := time.Now()
	release(1)
	release(2)
	release(3)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	var d time.Duration
	for d == 0 {
		select {
		case <-deadline.C:
			t.Fatal("no commit after half the byte bound settled")
		case <-tick.C:
			for _, e := range l.commits() {
				if e.Offset == 4 { // a0..d3: the settled bytes crossed half the bound
					d = time.Since(settledHalf)
				}
			}
		}
	}
	if d > 60*time.Millisecond {
		t.Errorf("commit came %s after half the byte bound settled, want under %s (the floor of an attempt in flight is %s)", d, 60*time.Millisecond, commitFloor)
	}
	// No releaseAll: an early failure leaves gates open, and the handler ends
	// on the cancelled ctx the engine cleanup takes.
}

// InFlight is what the window holds once the outcome is applied, and for a final
// commit what it held at the teardown, less what was committed.
func TestCommitEventReportsRetainedWindow(t *testing.T) {
	for name, tc := range map[string]struct {
		code     int16
		produce  []string
		window   int
		inFlight int
		final    bool
	}{
		"failed":                    {kerr.RebalanceInProgress.Code, []string{"a0"}, 1, 1, false},
		"failed final":              {kerr.RebalanceInProgress.Code, []string{"a0"}, 1, 1, true},
		"succeeded and refilled":    {0, []string{"a0", "a1", "a2"}, 2, 2, false},
		"succeeded, nothing beyond": {0, []string{"a0"}, 1, 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			c, brokers, topic := faults(t, 1)
			g := newGated()
			g.release("a0")
			l := consume(t, brokers, topic, testenv.Group(t), liveOpts{g: g, opts: []kgo.Opt{kgo.RequestRetries(0)},
				mut: func(c *Config) { c.PartitionWindow = tc.window }})
			l.assigned(1)
			testenv.Produce(t, brokers, keyed(topic, 0, tc.produce...)...)
			l.settled(0, 1, min(tc.window, len(tc.produce)))
			if tc.code != 0 {
				answer(c, 1, tc.code)
			}
			if tc.final {
				l.w.mu.Lock()
				parts := l.w.takeLocked(map[string][]int32{topic: {0}})
				l.w.mu.Unlock()
				if err := l.w.commitFinal(parts); err != nil {
					t.Errorf("commitFinal = %v", err)
				}
			} else {
				l.w.commitBackground()
			}
			if e := l.commits(); len(e) != 1 || (e[0].Err == nil) != (tc.code == 0) || e[0].InFlight != tc.inFlight {
				t.Errorf("events %+v, want InFlight %d", e, tc.inFlight)
			}
		})
	}
}

func keyed(topic string, partition int32, values ...string) []*kgo.Record {
	rs := make([]*kgo.Record, len(values))
	for i, v := range values {
		rs[i] = &kgo.Record{Topic: topic, Partition: partition, Key: []byte(v[:1]), Value: []byte(v)}
	}
	return rs
}

// Two topics in one by-id request share a partition number: each takes the code
// under its own id.
func TestCommitResultMatchedByTopicID(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	other := testenv.Topic(t, brokers, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{mut: func(c *Config) { c.Topics = append(c.Topics, other) }})
	l.assigned(2)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
	testenv.Produce(t, brokers, keyed(other, 0, "b0")...)
	window := func(topic string) (settled, n int) {
		l.w.mu.Lock()
		defer l.w.mu.Unlock()
		p := l.w.parts[topicPart{topic, 0}]
		if p == nil {
			return 0, 0
		}
		return prefixLen(p.window), len(p.window)
	}
	eventually(t, "both settled", func() bool { a, _ := window(topic); b, _ := window(other); return a == 1 && b == 1 })
	l.w.mu.Lock()
	confirmed := l.w.parts[topicPart{topic, 0}].topicID
	l.w.mu.Unlock()
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		req := r.(*kmsg.OffsetCommitRequest)
		if len(req.Topics) != 2 || req.GetVersion() != 10 {
			t.Errorf("%d topics at v%d, want both in one v10 request", len(req.Topics), req.GetVersion())
		}
		resp := respond(req, map[int32]int16{0: kerr.RebalanceInProgress.Code})
		slices.SortFunc(resp.Topics, func(a, _ kmsg.OffsetCommitResponseTopic) int {
			if a.TopicID == confirmed {
				return -1
			}
			return 1
		})
		resp.Topics[0].Partitions[0].ErrorCode = 0
		return resp, nil, true
	})
	l.w.commitBackground()
	_, a := window(topic)
	_, b := window(other)
	if a != 0 || b != 1 {
		t.Errorf("windows %d and %d, want only the confirmed topic popped", a, b)
	}
}

// A recreated topic is not fetched again, whether its partition was held when
// the topic was stopped or is assigned later.
func TestRecreatedPartitionsStayPaused(t *testing.T) {
	w := engine(t, nil, nil)
	assign(w, 0)
	w.mu.Lock()
	w.stopTopic("t")
	w.mu.Unlock()
	if !fetchPaused(w, 0) {
		t.Error("stopping the topic left its partition fetched")
	}
	revoke(w, 0)
	lose(w, 0)
	if !fetchPaused(w, 0) {
		t.Error("a revoke or loss resumed a recreated topic")
	}
	assign(w, 0, 1)
	if !fetchPaused(w, 0) || !fetchPaused(w, 1) {
		t.Errorf("paused %v and %v after the assignment, want both", fetchPaused(w, 0), fetchPaused(w, 1))
	}
}

// kgo's permanent dial errors are terminal; any other failed dial is retried.
// A proven commit changes one: "no such host" is fatal only before the first
// confirmed commit, the rule a first-read EOF has, because a name that stopped
// resolving after a commit worked is an outage of the resolver, not a
// misconfiguration. Permission denied stays fatal either way: it is a local
// configuration problem.
func TestPermanentDialClassification(t *testing.T) {
	dial := func(err error) error { return &net.OpError{Op: "dial", Err: err} }
	for name, tc := range map[string]struct {
		err              error
		unproven, proven bool
	}{
		"no such host":     {dial(&net.DNSError{Err: "no such host", Name: "broker", IsNotFound: true}), false, true},
		"EACCES":           {dial(syscall.EACCES), false, false},
		"EPERM":            {dial(os.NewSyscallError("connect", syscall.EPERM)), false, false},
		"refused":          {dial(os.NewSyscallError("connect", syscall.ECONNREFUSED)), true, true},
		"unreachable":      {dial(syscall.ENETUNREACH), true, true},
		"temporary DNS":    {dial(&net.DNSError{Err: "server misbehaving", Name: "broker", IsTemporary: true}), true, true},
		"dial timeout":     {dial(os.ErrDeadlineExceeded), true, true},
		"connection reset": {&net.OpError{Op: "read", Err: os.NewSyscallError("read", syscall.ECONNRESET)}, true, true},
		"read timeout":     {&net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}, true, true},
		"closed":           {net.ErrClosed, true, true},
	} {
		for _, proven := range []bool{false, true} {
			want := tc.unproven
			if proven {
				want = tc.proven
			}
			if got := transient(tc.err, proven); got != want {
				t.Errorf("%s: transient(%v, proven %v) = %v, want %v", name, tc.err, proven, got, want)
			}
		}
	}
}

// An EOF on a connection's first read often means TLS or SASL is wrong: before
// a commit is proven, kgo decides whether to retry it and AlwaysRetryEOF
// changes that; once one succeeded, the configuration worked, so the EOF is a
// broker that died mid-connection and is retried whatever kgo says.
func TestFirstReadEOFClassification(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, tc := range []struct {
		always bool
		dial   error // what the caller's dialer returns
	}{{false, io.EOF}, {true, io.EOF}, {false, &net.OpError{Op: "dial", Net: "tcp", Err: io.EOF}}, {true, &net.OpError{Op: "dial", Net: "tcp", Err: io.EOF}}} {
		always := tc.always
		opts := []kgo.Opt{kgo.SeedBrokers("localhost:9092"), kgo.RequestRetries(0), kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
			return nil, tc.dial
		})}
		if always {
			opts = append(opts, kgo.AlwaysRetryEOF())
		}
		cl, err := kgo.NewClient(opts...)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		_, err = cl.Request(ctx, kmsg.NewPtrMetadataRequest())
		var first *kgo.ErrFirstReadEOF
		if !errors.As(err, &first) {
			t.Fatalf("error %T %v, want a *kgo.ErrFirstReadEOF", err, err)
		}
		if got := transient(err, false); got != always {
			t.Errorf("AlwaysRetryEOF %v, dialer error %T: transient(%v, unproven) = %v, want %v", always, tc.dial, err, got, always)
		}
		if !transient(err, true) {
			t.Errorf("AlwaysRetryEOF %v, dialer error %T: transient(%v, proven) = false, want true", always, tc.dial, err)
		}
	}
}

// A coordinator the metadata does not list is a typed error kgo itself retries.
func TestMissingCoordinatorUsesTypedRetry(t *testing.T) {
	c := kfakeOnly(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c.ControlKey(int16(kmsg.FindCoordinator), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.FindCoordinatorRequest)
		resp := req.ResponseKind().(*kmsg.FindCoordinatorResponse)
		resp.NodeID, resp.Host, resp.Port = 4242, "localhost", 1
		for _, key := range req.CoordinatorKeys {
			resp.Coordinators = append(resp.Coordinators, kmsg.FindCoordinatorResponseCoordinator{Key: key, NodeID: 4242, Host: "localhost", Port: 1})
		}
		return resp, nil, true
	})
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = testenv.Group(t)
	if _, err = req.RequestWith(ctx, cl); err == nil || !transient(err, false) {
		t.Fatalf("error %T %v, want a retried coordinator lookup failure", err, err)
	}
}

// waitingForMu reports whether a goroutine in fn is blocked on a mutex.
func waitingForMu(fn string) bool {
	buf := make([]byte, 1<<20)
	for _, stack := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(stack, fn) && strings.Contains(stack, "Mutex).Lock") {
			return true
		}
	}
	return false
}

// A reply that arrives before the cutoff counts even if state work holds mu past
// it: nothing between its arrival and the waiter takes mu.
func TestTimelyReplyBlockedByStateLock(t *testing.T) {
	shortCommits(t, 750*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	var settled atomic.Int64
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{
		mut: func(c *Config) { c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) } },
	})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	// OnSettled runs after the settle's wake, so once it has reported the
	// setup's two wakes (the assignment and the settle) are all posted; the
	// cap-1 channel holds one token, which the receive below takes.
	eventually(t, "the settle to report", func() bool { return settled.Load() == 1 })
	select {
	case <-l.w.kick: // the settle's
	default:
	}
	release := hold(t, c)
	background := make(chan struct{})
	go func() { defer close(background); l.w.commitBackground() }()
	defer func() { release(); <-background }()
	eventually(t, "request written", func() bool { return l.sent.n.Load() == 1 })
	w := l.w
	w.mu.Lock()
	unlock := sync.OnceFunc(w.mu.Unlock)
	defer unlock()
	deadline := w.launched.Add(commitTimeout)
	release()
	eventually(t, "the waiter holding the reply", func() bool { return waitingForMu("(*worker).apply") })
	if !time.Now().Before(deadline) {
		t.Fatal("test did not get the broker reply before the deadline")
	}
	<-time.After(time.Until(deadline) + 100*time.Millisecond) // mu is held across the cutoff
	unlock()
	<-background
	if events := l.commits(); len(events) != 1 || events[0].Err != nil {
		t.Errorf("timely reply got %+v, want successful confirmation", events)
	}
	if _, n := l.state(0); n != 0 || l.sent.n.Load() != 1 || len(w.kick) != 0 {
		t.Errorf("window %d, %d requests, %d kicks; want popped, nothing resent, no kick", n, l.sent.n.Load(), len(w.kick))
	}
}

// A contradictory response that repeats a partition — code 0 then a failure —
// fails the commit on the nonzero code instead of reporting the first result's
// success: the batch path, whose commit a full Run makes.
func TestPriorDuplicateResult(t *testing.T) {
	cluster := testenv.Kfake(t)
	bs := cluster.ListenAddrs()
	topic := testenv.Topic(t, bs, 1)
	group := testenv.Group(t)
	testenv.Produce(t, bs, records(topic, 1)...)
	cluster.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		q := req.(*kmsg.OffsetCommitRequest).Topics[0]
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		resp.Topics = []kmsg.OffsetCommitResponseTopic{{Topic: q.Topic, TopicID: q.TopicID,
			Partitions: []kmsg.OffsetCommitResponseTopicPartition{{Partition: 0}, {Partition: 0, ErrorCode: kerr.TopicAuthorizationFailed.Code}}}}
		return resp, nil, true
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := streamConfig(bs, topic, group, kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {}))
	cfg.Ordering = ByPartition
	var ev CommitEvent
	cfg.Hooks.OnCommit = func(e CommitEvent) { ev = e; cancel() }
	err := Run(ctx, cfg)
	got := testenv.Committed(t, bs, group, topic)
	t.Log("event", ev, "commit", got, "err", err)
	if err == nil || ev.Err == nil {
		t.Fail()
	}
}

// The streaming verdict takes the same rule: any nonzero code among a
// partition's results is the verdict, even after a code 0.
func TestDuplicateCommitResultFails(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.OffsetCommitRequest)
		q := req.Topics[0]
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		resp.Topics = []kmsg.OffsetCommitResponseTopic{{Topic: q.Topic, TopicID: q.TopicID,
			Partitions: []kmsg.OffsetCommitResponseTopicPartition{{Partition: 0}, {Partition: 0, ErrorCode: kerr.TopicAuthorizationFailed.Code}}}}
		return resp, nil, true
	})
	l.w.commitBackground()
	if got := l.commits(); len(got) != 1 || !errors.Is(got[0].Err, kerr.TopicAuthorizationFailed) {
		t.Errorf("events %+v, want the duplicate's failure, not its first result", got)
	}
	if _, n := l.state(0); n != 1 {
		t.Errorf("window %d, want the record kept uncommitted", n)
	}
	stopped(t, l.w, "offsetkeeper: commit: "+topic+"/0 offset 1: TOPIC_AUTHORIZATION_FAILED")
}
