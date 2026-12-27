package offsetkeeper

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// The commit tests consume a real topic. The poller runs; commits happen only
// when a test calls commitBackground or commitFinal, or starts commitLoop.

// wire counts the OffsetCommit requests a client writes.
type wire struct{ n atomic.Int64 }

func (h *wire) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if key == int16(kmsg.OffsetCommit) && err == nil {
		h.n.Add(1)
	}
}

type live struct {
	t            *testing.T
	w            *worker
	brokers      []string
	topic, group string
	sent         *wire
	buf          *syncBuf

	mu     sync.Mutex
	events []CommitEvent
}

type liveOpts struct {
	zeroIDs bool
	g       *gated // nil: every record settles at once
	bp      bool   // ByPartition instead of the ByKey default
	mut     func(*Config)
	opts    []kgo.Opt
	hook    func(CommitEvent)
}

// streamOrder names the ordering liveOpts.bp selects, for a subtest name.
func streamOrder(bp bool) string {
	if bp {
		return orderingName(ByPartition)
	}
	return orderingName(ByKey)
}

// consume starts a streaming consumer of topic and waits for its assignment.
func consume(t *testing.T, brokers []string, topic, group string, o liveOpts) *live {
	t.Helper()
	l := &live{t: t, brokers: brokers, topic: topic, group: group, sent: &wire{}, buf: &syncBuf{}}
	opts := append([]kgo.Opt{kgo.WithHooks(l.sent), kgo.HeartbeatInterval(100 * time.Millisecond)}, o.opts...)
	cfg := streamConfig(brokers, topic, group, opts...)
	cfg.MaxAttempts = 1
	if o.bp {
		cfg.Ordering = ByPartition
	}
	if o.g != nil {
		cfg.Handler = o.g.handle
	}
	cfg.Hooks.OnCommit = func(e CommitEvent) {
		l.mu.Lock()
		l.events = append(l.events, e)
		l.mu.Unlock()
		if o.hook != nil {
			o.hook(e)
		}
	}
	logTo(l.buf)(&cfg)
	if o.mut != nil {
		o.mut(&cfg)
	}
	l.w = startEngine(t, cfg, o.g, func(w *worker) { w.zeroIDs = o.zeroIDs })
	poll(t, l.w)
	return l
}

// assigned waits until l owns n partitions and may commit them.
func (l *live) assigned(n int) {
	l.t.Helper()
	eventually(l.t, "the assignment", func() bool {
		l.w.mu.Lock()
		defer l.w.mu.Unlock()
		_, _, ok := l.w.gate(false)
		return ok && len(l.w.parts) == n
	})
}

func (l *live) commits() []CommitEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// produce sends values to partition, keyed by their first letter.
func (l *live) produce(partition int32, values ...string) {
	l.t.Helper()
	rs := make([]*kgo.Record, len(values))
	for i, v := range values {
		rs[i] = &kgo.Record{Topic: l.topic, Partition: partition, Key: []byte(v[:1]), Value: []byte(v)}
	}
	testenv.Produce(l.t, l.brokers, rs...)
}

// state returns partition's settled prefix and window lengths.
func (l *live) state(partition int32) (settled, window int) {
	l.w.mu.Lock()
	defer l.w.mu.Unlock()
	p := l.w.parts[topicPart{l.topic, partition}]
	if p == nil {
		return 0, 0
	}
	return prefixLen(p.window), len(p.window)
}

// settled waits for partition's window to hold window records, the first k settled.
func (l *live) settled(partition int32, k, window int) {
	l.t.Helper()
	eventually(l.t, "the settled prefix", func() bool { s, n := l.state(partition); return s == k && n == window })
}

func (l *live) parts() []*part {
	l.w.mu.Lock()
	defer l.w.mu.Unlock()
	return slices.Collect(maps.Values(l.w.parts))
}

func (l *live) committed(partition int32) int64 {
	l.t.Helper()
	at, ok := testenv.Committed(l.t, l.brokers, l.group, l.topic)[partition]
	if !ok {
		return -1
	}
	return at
}

// snapshot builds the by-id (or, with zero ids, by-name) request a commit would
// send now.
func (l *live) snapshot() *kmsg.OffsetCommitRequest {
	l.t.Helper()
	l.w.mu.Lock()
	defer l.w.mu.Unlock()
	member, gen, ok := l.w.gate(false)
	reqs := l.w.requests(claimsOf(slices.Collect(maps.Values(l.w.parts))), member, gen)
	for _, r := range reqs {
		if r != nil && ok {
			return r
		}
	}
	l.t.Fatal("nothing to snapshot")
	return nil
}

// land sends req as it was built: how an earlier attempt reaches the broker late.
func (l *live) land(req *kmsg.OffsetCommitRequest) (version int16, code error) {
	l.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := req.RequestWith(ctx, l.w.cl)
	if err != nil {
		l.t.Fatalf("commit request: %v", err)
	}
	if len(resp.Topics) == 0 || len(resp.Topics[0].Partitions) == 0 {
		l.t.Fatalf("empty commit response %+v", resp)
	}
	return resp.Version, kerr.ErrorForCode(resp.Topics[0].Partitions[0].ErrorCode)
}

// shortCommits shortens commitTimeout. Call it before the engine is built, so
// that it is restored after the engine has stopped.
func shortCommits(t *testing.T, d time.Duration) {
	old := commitTimeout
	commitTimeout = d
	t.Cleanup(func() { commitTimeout = old })
}

// faults is a one-partition-or-more kfake with a topic, whose OffsetCommit
// requests the test controls.
func faults(t *testing.T, partitions int32) (*kfake.Cluster, []string, string) {
	t.Helper()
	c := kfakeOnly(t)
	return c, c.ListenAddrs(), testenv.Topic(t, c.ListenAddrs(), partitions)
}

// respond answers req with one code per partition; a partition codes lacks is
// left out of the response.
func respond(req *kmsg.OffsetCommitRequest, codes map[int32]int16) *kmsg.OffsetCommitResponse {
	resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
	for _, t := range req.Topics {
		rt := kmsg.NewOffsetCommitResponseTopic()
		rt.Topic, rt.TopicID = t.Topic, t.TopicID
		var ps []int32
		for _, p := range t.Partitions {
			ps = append(ps, p.Partition)
		}
		slices.Sort(ps) // kgo retries on the first partition's code only
		for _, p := range ps {
			if code, ok := codes[p]; ok {
				rp := kmsg.NewOffsetCommitResponseTopicPartition()
				rp.Partition, rp.ErrorCode = p, code
				rt.Partitions = append(rt.Partitions, rp)
			}
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

// answer makes the next n commits get code for every partition, unapplied.
func answer(c *kfake.Cluster, n int, code int16) *atomic.Int64 {
	var seen atomic.Int64
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if seen.Add(1) > int64(n) {
			return nil, nil, false
		}
		req := r.(*kmsg.OffsetCommitRequest)
		codes := map[int32]int16{}
		for _, t := range req.Topics {
			for _, p := range t.Partitions {
				codes[p.Partition] = code
			}
		}
		return respond(req, codes), nil, true
	})
	return &seen
}

// hold parks the first commit at the broker until release; the broker then
// handles it as usual.
func hold(t *testing.T, c *kfake.Cluster) (release func()) {
	ch := make(chan struct{})
	release = sync.OnceFunc(func() { close(ch) })
	t.Cleanup(release)
	var seen atomic.Int64
	c.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if seen.Add(1) == 1 {
			c.SleepControl(func() { <-ch })
		}
		return nil, nil, false
	})
	return release
}

func TestCommitSettledPrefix(t *testing.T) {
	brokers := testenv.Brokers(t)
	g := newGated()
	l := consume(t, brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), liveOpts{g: g})
	l.w.wg.Go(l.w.commitLoop)
	l.assigned(1)
	l.produce(0, "a0", "b0", "c0", "d0")
	l.settled(0, 0, 4)
	g.release("b0") // settled behind the unsettled a0
	<-time.After(300 * time.Millisecond)
	if n := l.sent.n.Load(); n != 0 || len(l.commits()) != 0 {
		t.Fatalf("%d commit requests and events %v with no settled prefix", n, l.commits())
	}
	g.release("a0")
	eventually(t, "a commit up to c0", func() bool { return l.committed(0) == 2 })
	eventually(t, "the window to pop", func() bool { _, n := l.state(0); return n == 2 })
	// The pop lands before OnCommit fires: wait for the event the check reads.
	eventually(t, "the OnCommit event", func() bool { return len(l.commits()) >= 1 })
	got := l.commits()
	want := CommitEvent{Topic: l.topic, Partition: 0, Offset: 2, Records: 2, InFlight: 2}
	if len(got) != 1 || got[0].Err != nil || got[0].GapWait <= 0 {
		t.Fatalf("OnCommit = %+v, want one success with a gap wait", got)
	}
	got[0].GapWait = 0
	if got[0] != want {
		t.Errorf("OnCommit = %+v, want %+v", got[0], want)
	}
	g.release("c0", "d0")
	eventually(t, "all four committed", func() bool { return l.committed(0) == 4 })
}

func TestCommitFloor(t *testing.T) {
	brokers := testenv.Brokers(t)
	g := newGated()
	l := consume(t, brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), liveOpts{g: g})
	l.w.wg.Go(l.w.commitLoop)
	l.assigned(1)
	vs := values("a", 20)
	l.produce(0, vs...)
	l.settled(0, 0, 20)
	start := time.Now()
	for _, v := range vs {
		g.release(v)
		<-time.After(10 * time.Millisecond)
	}
	eventually(t, "all committed", func() bool { return l.committed(0) == 20 })
	most := int64(time.Since(start)/commitFloor) + 2
	if n := l.sent.n.Load(); n > most || n < 1 {
		t.Errorf("%d commit requests, want at most %d: one per %s", n, most, commitFloor)
	}
}

// Records settled behind an unsettled head leave nothing to retry.
func TestCommitTimerNotArmedForGap(t *testing.T) {
	brokers := testenv.Brokers(t)
	g := newGated()
	l := consume(t, brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), liveOpts{g: g})
	l.assigned(1)
	l.produce(0, "a0", "b0")
	g.release("b0")
	eventually(t, "b0 settled", func() bool {
		l.w.mu.Lock()
		defer l.w.mu.Unlock()
		p := l.w.parts[topicPart{l.topic, 0}]
		return p != nil && len(p.window) == 2 && p.window[1].done
	})
	if again := l.w.commitBackground(); again || l.sent.n.Load() != 0 {
		t.Errorf("again %v, %d requests; want nothing sent and nothing to retry", again, l.sent.n.Load())
	}
}

func TestStaleSnapshotCommitFenced(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) { testStaleSnapshotCommitFenced(t, bp) })
	}
}

func testStaleSnapshotCommitFenced(t *testing.T, bp bool) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	l := consume(t, brokers, topic, group, liveOpts{opts: []kgo.Opt{kgo.InstanceID("fence-" + group)}, bp: bp})
	l.assigned(2)
	l.produce(0, "a0", "a1", "a2")
	l.settled(0, 3, 3)
	member, gen := l.w.cl.GroupMetadata()
	req := l.snapshot()
	if req.Group != group || req.MemberID != member || req.Generation != gen || req.InstanceID == nil || *req.InstanceID != "fence-"+group {
		t.Errorf("request group %q member %q generation %d instance %v, want %q %q %d fence-%s", req.Group, req.MemberID, req.Generation, req.InstanceID, group, member, gen, group)
	}
	tp := req.Topics[0]
	l.w.mu.Lock()
	p := l.w.parts[topicPart{topic, 0}]
	id, epoch := p.topicID, p.window[2].rec.LeaderEpoch
	l.w.mu.Unlock()
	if id == ([16]byte{}) || tp.Topic != topic || tp.TopicID != id || tp.Partitions[0].Offset != 3 || tp.Partitions[0].LeaderEpoch != epoch {
		t.Errorf("topic %q id %x partition %+v, want %q %x offset 3 epoch %d", tp.Topic, tp.TopicID, tp.Partitions[0], topic, id, epoch)
	}

	other := consume(t, brokers, topic, group, liveOpts{})
	other.assigned(1)
	eventually(t, "a new generation here", func() bool { _, g2 := l.w.cl.GroupMetadata(); return g2 > gen })
	if _, err := l.land(req); !errors.Is(err, kerr.IllegalGeneration) {
		t.Errorf("the overtaken snapshot got %v, want ILLEGAL_GENERATION", err)
	}
	if got := l.committed(0); got != -1 {
		t.Errorf("committed %d by a stale snapshot", got)
	}
}

func TestZeroTopicIDCommitsByName(t *testing.T) {
	brokers := testenv.Brokers(t)
	l := consume(t, brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), liveOpts{zeroIDs: true})
	l.assigned(1)
	l.produce(0, "a0", "a1")
	l.settled(0, 2, 2)
	req := l.snapshot()
	if tp := req.Topics[0]; tp.Topic != l.topic || tp.TopicID != ([16]byte{}) {
		t.Errorf("request topic %q id %x, want the name and no id", tp.Topic, tp.TopicID)
	}
	if v, err := l.land(req); err != nil || v > 9 {
		t.Errorf("version %d, error %v; want a by-name commit at v9 or lower", v, err)
	}
	l.produce(0, "a2")
	l.settled(0, 3, 3)
	if again := l.w.commitBackground(); again {
		t.Error("something left to commit")
	}
	if got := l.committed(0); got != 3 {
		t.Errorf("committed %d, want 3", got)
	}
}

// In one attempt, partitions with and without a topic id go in requests of their
// own: together, kgo would send both by name.
func TestMixedIdentityCommitsSeparately(t *testing.T) {
	brokers := testenv.Brokers(t)
	l := consume(t, brokers, testenv.Topic(t, brokers, 2), testenv.Group(t), liveOpts{})
	l.assigned(2)
	l.produce(0, "a0")
	l.produce(1, "b0")
	l.settled(0, 1, 1)
	l.settled(1, 1, 1)
	l.w.mu.Lock()
	l.w.parts[topicPart{l.topic, 1}].topicID = [16]byte{}
	member, gen, _ := l.w.gate(false)
	reqs := l.w.requests(claimsOf(l.w.current()), member, gen)
	l.w.mu.Unlock()
	for route, partition := range []int32{0, 1} {
		r := reqs[route]
		if r == nil || len(r.Topics) != 1 || len(r.Topics[0].Partitions) != 1 || r.Topics[0].Partitions[0].Partition != partition || (r.Topics[0].TopicID == [16]byte{}) != (route == 1) {
			t.Fatalf("route %d = %+v, want only partition %d", route, r, partition)
		}
	}
	if again := l.w.commitBackground(); again || l.sent.n.Load() != 2 {
		t.Errorf("again %v, %d requests; want both popped from two requests", again, l.sent.n.Load())
	}
	if a, b := l.committed(0), l.committed(1); a != 1 || b != 1 {
		t.Errorf("committed %d and %d, want 1 and 1", a, b)
	}
}

// A member takes a partition over: it starts at the committed offset and the
// old member's snapshot cannot move it back. Both commit routes.
func TestForcedZeroIDTakeover(t *testing.T) {
	for name, zero := range map[string]bool{"by topic id": false, "by name": true} {
		t.Run(name, func(t *testing.T) {
			brokers := testenv.Brokers(t)
			topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
			ga := newGated()
			a := consume(t, brokers, topic, group, liveOpts{zeroIDs: zero, g: ga, mut: func(c *Config) { c.DrainTimeout = 200 * time.Millisecond }})
			a.assigned(2)
			a.produce(0, "a0", "a1")
			a.produce(1, "b0", "b1")
			ga.release("a0", "a1", "b0", "b1")
			a.settled(0, 2, 2)
			a.settled(1, 2, 2)
			a.w.commitBackground()
			a.produce(0, "a2", "a3") // a3 and b3 stay unsettled on a
			a.produce(1, "b2", "b3")
			ga.release("a2", "b2")
			a.settled(0, 1, 2)
			a.settled(1, 1, 2)
			stale := a.snapshot() // would commit 3 on both

			var mu sync.Mutex
			first := map[int32]int64{}
			gb := newGated()
			b := consume(t, brokers, topic, group, liveOpts{zeroIDs: zero, g: gb, mut: func(c *Config) {
				c.Handler = func(_ context.Context, r *kgo.Record) error {
					mu.Lock()
					defer mu.Unlock()
					if _, ok := first[r.Partition]; !ok {
						first[r.Partition] = r.Offset
					}
					return nil
				}
			}})
			b.assigned(1)
			var moved int32
			eventually(t, "b to handle the moved partition", func() bool {
				mu.Lock()
				defer mu.Unlock()
				for p := range first {
					moved = p
				}
				return len(first) == 1
			})
			if mu.Lock(); first[moved] != 3 {
				t.Errorf("b started partition %d at %d, want 3, which a's revoke committed", moved, first[moved])
			}
			mu.Unlock()
			b.settled(moved, 1, 1)
			b.w.commitBackground()
			if _, err := a.land(stale); err == nil {
				t.Error("the old member's snapshot was accepted after the takeover")
			}
			if got := b.committed(moved); got != 4 {
				t.Errorf("committed %d on the moved partition, want 4", got)
			}
		})
	}
}

func TestStreamingStaticMembershipFenced(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	static := liveOpts{opts: []kgo.Opt{kgo.InstanceID("one-" + group)}}
	a := consume(t, brokers, topic, group, static)
	a.assigned(1)
	a.produce(0, "a0")
	a.settled(0, 1, 1)
	req := a.snapshot()
	member, _ := a.w.cl.GroupMetadata()
	b := consume(t, brokers, topic, group, static) // takes the instance over
	eventually(t, "b to join", func() bool { m, _ := b.w.cl.GroupMetadata(); return m != "" && m != member })
	if _, err := a.land(req); !errors.Is(err, kerr.FencedInstanceID) || !ownershipMoved(err) || !transient(err, false) {
		t.Errorf("the replaced instance's commit got %v, want a retried, logged-only FENCED_INSTANCE_ID", err)
	}
}

func TestCommitDoesNotCrossTopicRecreation(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) { testCommitDoesNotCrossTopicRecreation(t, bp) })
	}
}

func testCommitDoesNotCrossTopicRecreation(t *testing.T, bp bool) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	answered := &commitResponder{}
	l := consume(t, brokers, topic, group, liveOpts{opts: []kgo.Opt{kgo.WithHooks(answered)}, bp: bp})
	l.assigned(1)
	l.produce(0, "a0", "a1")
	l.settled(0, 2, 2)
	req := l.snapshot()
	oldID := req.Topics[0].TopicID
	recreate(t, brokers, topic)
	// The fence holds only once the coordinating broker has applied the
	// recreation: until then it still resolves oldID and MAY accept the commit.
	awaitCoordinatorApplied(t, brokers, group, topic, oldID)
	v, err := l.land(req)
	// A v10-or-above response is itself proof the commit went by id, so the
	// fence is always asserted there and never skipped. A below-v10 response
	// may skip only once the broker that actually answered it is known: query
	// that broker, and fail on a client downgrade or an unknown capability.
	if v < 10 {
		node, ok := answered.last()
		if !ok {
			t.Fatalf("the commit negotiated v%d, but no broker answered it on the client, so its capability is unknown", v)
		}
		max, err := maxOffsetCommitOn(l.w.cl, node)
		if err != nil {
			t.Fatalf("the broker that answered the commit (node %d) capability is unknown: %v", node, err)
		}
		if max < 10 {
			t.Skipf("the broker that answered the commit (node %d) offers OffsetCommit v%d, so the commit negotiated v%d: commits go by name there (documented)", node, max, v)
		}
		t.Errorf("the broker that answered (node %d) offers OffsetCommit v%d but the commit negotiated v%d: a client downgrade must not skip the fence", node, max, v)
	}
	if oldID == noID {
		t.Error("the commit carries no topic id, want the pre-recreation topic id")
	}
	if !errors.Is(err, kerr.UnknownTopicID) {
		t.Errorf("a commit built before the recreation got %v, want UNKNOWN_TOPIC_ID", err)
	}
	if got := l.committed(0); got != -1 {
		t.Errorf("the new topic's checkpoint is %d, want none", got)
	}
}

// commitResponder records the node of the broker that last answered an
// OffsetCommit on its client. kgo fires OnBrokerRead before the response is
// decoded and dispatched on the same goroutine, so once land returns, the last
// OffsetCommit read is that commit's own answer.
type commitResponder struct {
	mu   sync.Mutex
	node int32
	seen bool
}

func (h *commitResponder) OnBrokerRead(meta kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if key == int16(kmsg.OffsetCommit) && err == nil {
		h.mu.Lock()
		h.node, h.seen = meta.NodeID, true
		h.mu.Unlock()
	}
}

// last returns the node that last answered an OffsetCommit, false if none did.
func (h *commitResponder) last() (int32, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.node, h.seen
}

// maxOffsetCommitOn asks the broker on node for its maximum OffsetCommit
// version. An error means the capability is unknown: the test must fail, never
// skip, on an unknown capability.
func maxOffsetCommitOn(cl *kgo.Client, node int32) (int16, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := kmsg.NewPtrApiVersionsRequest()
	// Kafka 4.x answers an ApiVersions request without a software name or
	// version with INVALID_REQUEST and no keys, so set both as kadm does.
	req.ClientSoftwareName = "offsetkeeper-test"
	req.ClientSoftwareVersion = "0.0.0"
	resp, err := req.RequestWith(ctx, cl.Broker(int(node)))
	if err != nil {
		return 0, fmt.Errorf("ask node %d for its ApiVersions: %w", node, err)
	}
	if e := kerr.ErrorForCode(resp.ErrorCode); e != nil {
		return 0, fmt.Errorf("node %d ApiVersions error: %w", node, e)
	}
	for _, a := range resp.ApiKeys {
		if a.ApiKey == int16(kmsg.OffsetCommit) {
			return a.MaxVersion, nil
		}
	}
	return 0, fmt.Errorf("node %d does not list OffsetCommit", node)
}

// awaitCoordinatorApplied waits until the broker that coordinates group has
// applied topic's recreation: that coordinator's own metadata answers the
// topic with an id that is neither noID nor oldID. The commit lands on
// whichever broker coordinates the group when it is sent, so the coordinator
// is re-resolved after the wait and any broker the group moves to is waited
// for too; a bounded deadline fails a thrashing coordinator instead of
// hanging. oldID == noID means commits go by name, so there is no id fence to
// wait for.
func awaitCoordinatorApplied(t *testing.T, brokers []string, group, topic string, oldID [16]byte) {
	t.Helper()
	if oldID == noID {
		return
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		coord := groupCoordinator(t, cl, group)
		t.Logf("the coordinator of %s is node %d (%s:%d)", group, coord.NodeID, coord.Host, coord.Port)
		testenv.Eventually(t, 30*time.Second, func() bool {
			cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer ccancel()
			req := kmsg.NewPtrMetadataRequest()
			req.Topics = append(req.Topics, kmsg.MetadataRequestTopic{Topic: &topic})
			resp, err := cl.Broker(int(coord.NodeID)).RetriableRequest(cctx, req)
			if err != nil {
				return false
			}
			// A fresh id for the name is the observed convergence signal; the
			// p26 frozen experiment did not prove it entails the commit handler
			// having dropped the old id, so this waits, it does not prove.
			for _, rt := range resp.(*kmsg.MetadataResponse).Topics {
				if rt.ErrorCode == 0 && rt.TopicID != noID && rt.TopicID != oldID {
					return true
				}
			}
			return false
		}, "the coordinator of "+group+" to apply the recreation of "+topic)
		if groupCoordinator(t, cl, group).NodeID == coord.NodeID {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the coordinator of %s kept moving for %s", group, 2*time.Minute)
		}
		t.Logf("the coordinator of %s moved; waiting for the new one too", group)
	}
}

// groupCoordinator returns the broker that coordinates group, failing t if it
// cannot be found.
func groupCoordinator(t *testing.T, cl *kgo.Client, group string) kadm.FindCoordinatorResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	coord := kadm.NewClient(cl).FindGroupCoordinators(ctx, group)[group]
	if coord.Err != nil {
		t.Fatalf("find the coordinator of %s: %v", group, coord.Err)
	}
	return coord
}

// recreate deletes topic and creates it again with one partition.
func recreate(t *testing.T, brokers []string, topic string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if resp, err := adm.DeleteTopics(ctx, topic); err != nil || resp.Error() != nil {
		t.Fatalf("delete %s: %v %v", topic, err, resp.Error())
	}
	eventually(t, "the topic to be created again", func() bool {
		resp, err := adm.CreateTopic(ctx, 1, -1, nil, topic)
		return err == nil && resp.Err == nil
	})
	testenv.AwaitPartitions(t, brokers, topic, 1)
}

// A bare UNKNOWN_TOPIC_ID from a fetch proves nothing.
func TestTransientUnknownTopicIDRecovers(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	g := newGated()
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{g: g, opts: []kgo.Opt{kgo.KeepRetryableFetchErrors(), kgo.DisableFetchSessions(), kgo.MetadataMinAge(100 * time.Millisecond), kgo.FetchMaxWait(100 * time.Millisecond)}})
	l.assigned(1)
	l.produce(0, "a0", "a1")
	l.settled(0, 0, 2)
	before := l.parts()[0]
	var bad atomic.Int64
	bad.Store(2)
	c.ControlKey(int16(kmsg.Fetch), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.FetchRequest)
		if len(req.Topics) == 0 || bad.Add(-1) < 0 {
			return nil, nil, false
		}
		resp := req.ResponseKind().(*kmsg.FetchResponse)
		for _, t := range req.Topics {
			rt := kmsg.NewFetchResponseTopic()
			rt.Topic, rt.TopicID = t.Topic, t.TopicID
			for _, p := range t.Partitions {
				rp := kmsg.NewFetchResponseTopicPartition()
				rp.Partition, rp.ErrorCode = p.Partition, kerr.UnknownTopicID.Code
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})
	eventually(t, "the fetch errors to pass", func() bool {
		return bad.Load() < 0 && len(l.buf.lines("fetch error", "UNKNOWN_TOPIC_ID")) > 0
	})
	eventually(t, "the metadata check to finish", func() bool { l.w.mu.Lock(); defer l.w.mu.Unlock(); return len(l.w.checking) == 0 })
	if ps := l.parts(); len(ps) != 1 || ps[0] != before {
		t.Fatalf("the era was torn down on a transient error")
	}
	l.produce(0, "a2")
	g.release("a0", "a1", "a2")
	l.settled(0, 3, 3)
	l.w.commitBackground()
	if got := l.committed(0); got != 3 {
		t.Errorf("committed %d, want 3: commits go on", got)
	}
}

func TestRecreatedTopicStaysStopped(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	g := newGated()
	// A fetch session can reach the new log at the old offset; that reset stops Run (guarantee 19) before the id is confirmed.
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{g: g, opts: []kgo.Opt{kgo.KeepRetryableFetchErrors(), kgo.DisableFetchSessions(), kgo.FetchMaxWait(100 * time.Millisecond)}})
	l.assigned(1)
	l.produce(0, "a0", "a1")
	g.release("a0")
	l.settled(0, 1, 2) // a settled prefix that must not be committed to the new topic
	old := l.parts()[0]
	recreate(t, brokers, topic)
	eventually(t, "the recreation to be confirmed", func() bool { l.w.mu.Lock(); defer l.w.mu.Unlock(); return l.w.recreated[topic] })
	if len(l.parts()) != 0 || !old.sealed || old.ctx.Err() == nil {
		t.Errorf("parts %d, sealed %v, ctx %v; want the era torn down", len(l.parts()), old.sealed, old.ctx.Err())
	}
	before := l.sent.n.Load()
	// Sticky across assignment: buffered records are dropped, not unowned ones.
	l.w.onAssigned(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	for _, partition := range []int32{0, 7} {
		l.w.admit(kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{{Partition: partition,
			Records: []*kgo.Record{{Topic: topic, Partition: partition, Offset: 5, Key: []byte("z"), Value: []byte("z0")}}}}}}}})
	}
	g.release("a1", "z0")
	l.w.commitBackground()
	<-time.After(300 * time.Millisecond)
	if err := l.w.failure(); err != nil || g.ran("z0") || l.sent.n.Load() != before {
		t.Errorf("failure %v, z0 ran %v, %d new commit requests; want the topic stopped", err, g.ran("z0"), l.sent.n.Load()-before)
	}
	if n := len(l.buf.lines("level=WARN", "recreated")); n != 1 {
		t.Errorf("%d recreation warnings, want one: %s", n, l.buf.String())
	}
}

// fetchWithID is one poll's records of partition under a topic id.
func fetchWithID(id byte, partition int32, offset int64, v string) kgo.Fetches {
	f := fetchOf(partition, []*kgo.Record{record(partition, offset, v)})
	f[0].Topics[0].TopicID = [16]byte{id}
	return f
}

func TestChangedTopicIDTearsDownOnePartition(t *testing.T) {
	g := newGated()
	w := engine(t, g, nil)
	assign(w, 0, 1)
	w.admit(fetchWithID(1, 0, 0, "a0"))
	w.admit(fetchWithID(1, 1, 0, "b0"))
	g.await(t, "a0", "b0")
	old := current(w, 0)
	w.mu.Lock()
	w.ackMember, w.ackGen = "m", 3
	w.mu.Unlock()
	w.admit(fetchWithID(2, 0, 9, "c0"))
	if current(w, 0) != nil || !old.sealed || old.ctx.Err() == nil || !fetchPaused(w, 0) {
		t.Errorf("current %v, sealed %v, ctx %v, paused %v; want the partition torn down and paused", current(w, 0), old.sealed, old.ctx.Err(), fetchPaused(w, 0))
	}
	w.mu.Lock()
	member, gen := w.ackMember, w.ackGen
	w.mu.Unlock()
	if v := look(w, 1); v.window != 1 || v.active != 1 || fetchPaused(w, 1) || member != "m" || gen != 3 || w.failure() != nil {
		t.Errorf("partition 1 %+v, ack %s/%d, failure %v; want both untouched", v, member, gen, w.failure())
	}
	if g.ran("c0") {
		t.Error("a record of the other topic ran")
	}
}

func TestZeroIDAdoptsOnlyOnEmptyLedger(t *testing.T) {
	w := engine(t, nil, nil)
	assign(w, 0)
	id := func() byte { w.mu.Lock(); defer w.mu.Unlock(); return w.parts[topicPart{"t", 0}].topicID[0] }
	w.admit(fetchWithID(0, 0, 0, "a0"))
	w.admit(fetchWithID(1, 0, 1, "a1"))
	if got := id(); got != 0 || w.failure() != nil || current(w, 0) == nil {
		t.Fatalf("id %d with a ledger, failure %v; want the part to stay name-routed", got, w.failure())
	}
	eventually(t, "both settled", func() bool { return prefix(w, 0) == 2 })
	commit(w, 0)
	w.admit(fetchWithID(1, 0, 2, "a2"))
	if got := id(); got != 1 {
		t.Errorf("id %d on an empty ledger, want the fetched one adopted", got)
	}
}

func TestPartialCommitResponsePopsOnlyConfirmed(t *testing.T) {
	for _, bp := range []bool{false, true} {
		for name, zero := range map[string]bool{"by topic id": false, "by name": true} {
			t.Run(streamOrder(bp)+"/"+name, func(t *testing.T) { testPartialCommitResponsePopsOnlyConfirmed(t, bp, zero) })
		}
	}
}

func testPartialCommitResponsePopsOnlyConfirmed(t *testing.T, bp, zero bool) {
	c, brokers, topic := faults(t, 3)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{zeroIDs: zero, bp: bp})
	l.assigned(3)
	for p := range int32(3) {
		l.produce(p, "a0")
		l.settled(p, 1, 1)
	}
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		return respond(r.(*kmsg.OffsetCommitRequest), map[int32]int16{0: 0, 1: kerr.RebalanceInProgress.Code}), nil, true
	})
	if !l.w.commitBackground() {
		t.Error("nothing to retry")
	}
	for p, want := range map[int32]int{0: 0, 1: 1, 2: 1} {
		if _, n := l.state(p); n != want {
			t.Errorf("partition %d window %d, want %d", p, n, want)
		}
	}
	failed := map[int32]bool{}
	for _, e := range l.commits() {
		failed[e.Partition] = e.Err != nil
	}
	if want := map[int32]bool{0: false, 1: true, 2: true}; !maps.Equal(failed, want) {
		t.Errorf("failed partitions %v, want %v (%+v)", failed, want, l.commits())
	}
}

func TestAckGateSuspendsCommit(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) { testAckGateSuspendsCommit(t, bp) })
	}
}

func testAckGateSuspendsCommit(t *testing.T, bp bool) {
	brokers := testenv.Brokers(t)
	l := consume(t, brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), liveOpts{bp: bp})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	l.w.mu.Lock()
	l.w.ackGen-- // as between a join and its onAssigned
	l.w.mu.Unlock()
	if again := l.w.commitBackground(); !again || l.sent.n.Load() != 0 || len(l.commits()) != 0 {
		t.Fatalf("again %v, %d requests, events %v; want the commit suspended", again, l.sent.n.Load(), l.commits())
	}
	l.w.onAssigned(context.Background(), l.w.cl, nil)
	if again := l.w.commitBackground(); again || l.committed(0) != 1 {
		t.Errorf("again %v, committed %d; want 1 after onAssigned", again, l.committed(0))
	}
	// A revoke's or shutdown's commit needs the same member only: a cooperative
	// rebalance has already bumped the generation by then.
	l.produce(0, "a1")
	l.settled(0, 1, 1)
	l.w.mu.Lock()
	l.w.ackGen--
	l.w.mu.Unlock()
	if err := l.w.commitFinal(l.parts()); err != nil || l.committed(0) != 2 {
		t.Errorf("final commit in a newer generation: %v, committed %d; want 2", err, l.committed(0))
	}
}

func TestCommitSkipsEmptyMember(t *testing.T) {
	c := kfakeOnly(t, kfake.SeedTopics(1, "t"))
	release := make(chan struct{})
	c.ControlKey(int16(kmsg.JoinGroup), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	var sent wire
	var events atomic.Int64
	cfg := streamConfig(c.ListenAddrs(), "t", "g", kgo.WithHooks(&sent))
	cfg.Hooks.OnCommit = func(CommitEvent) { events.Add(1) }
	w := startEngine(t, cfg, nil)
	t.Cleanup(func() { close(release) }) // before the engine's: its close waits for the join
	assign(w, 0)
	feed(w, 0, 0, "a0")
	eventually(t, "a0 settled", func() bool { return prefix(w, 0) == 1 })
	p := current(w, 0)
	w.commitBackground()
	if err := w.commitFinal([]*part{p}); err != nil {
		t.Errorf("final commit without a member: %v, want it only logged", err)
	}
	if n := sent.n.Load(); n != 0 || events.Load() != 0 {
		t.Errorf("%d commit requests and %d events without a member id", n, events.Load())
	}
}

func TestLostCommitsNothing(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) { testLostCommitsNothing(t, bp) })
	}
}

func testLostCommitsNothing(t *testing.T, bp bool) {
	brokers := testenv.Brokers(t)
	l := consume(t, brokers, testenv.Topic(t, brokers, 2), testenv.Group(t), liveOpts{bp: bp})
	l.assigned(2)
	l.produce(0, "a0")
	l.produce(1, "b0")
	l.settled(0, 1, 1)
	l.settled(1, 1, 1)
	l.w.onLost(context.Background(), l.w.cl, map[string][]int32{l.topic: {0}})
	// The loss also clears the ack: nothing goes out until the next assignment.
	l.w.commitBackground()
	if n := l.sent.n.Load(); n != 0 {
		t.Fatalf("%d commit requests after a loss", n)
	}
	l.w.onAssigned(context.Background(), l.w.cl, nil)
	l.w.commitBackground()
	if a, b := l.committed(0), l.committed(1); a != -1 || b != 1 {
		t.Errorf("committed %d and %d, want nothing for the lost partition and 1 for the kept one", a, b)
	}
}

// A revoke leaves the member's ack alone; late completions commit nothing.
func TestLateCompletionAfterRevokeDropped(t *testing.T) {
	brokers := testenv.Brokers(t)
	g := newGated()
	var settled atomic.Int64
	l := consume(t, brokers, testenv.Topic(t, brokers, 2), testenv.Group(t), liveOpts{g: g, mut: func(c *Config) {
		c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) }
		c.DrainTimeout = 200 * time.Millisecond // a0 is abandoned
	}})
	l.assigned(2)
	l.produce(0, "a0")
	g.await(t, "a0")
	l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{l.topic: {0}})
	g.release("a0")
	eventually(t, "the handler to return", func() bool { return goroutinesIn("(*worker).resolve(") == 0 })
	l.w.commitBackground()
	if n := l.sent.n.Load(); n != 0 || settled.Load() != 0 {
		t.Errorf("%d commit requests, %d OnSettled for a revoked partition", n, settled.Load())
	}
	l.produce(1, "b0")
	g.release("b0")
	l.settled(1, 1, 1)
	l.w.commitBackground()
	if got := l.committed(1); got != 1 {
		t.Errorf("committed %d on the kept partition, want 1: a revoke keeps the ack", got)
	}
}

func TestNoRewindAfterRevoke(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	ga := newGated()
	a := consume(t, brokers, topic, group, liveOpts{g: ga, mut: func(c *Config) { c.DrainTimeout = 300 * time.Millisecond }})
	a.w.wg.Go(a.w.commitLoop)
	a.assigned(2)
	a.produce(0, "a0", "b0")
	a.produce(1, "c0", "d0")
	ga.release("b0", "d0") // settled behind the held head on both
	ga.await(t, "a0", "c0")
	b := consume(t, brokers, topic, group, liveOpts{})
	b.w.wg.Go(b.w.commitLoop)
	b.assigned(1)
	moved := b.parts()[0].tp.partition
	eventually(t, "b to commit the moved partition", func() bool { return b.committed(moved) == 2 })
	b.produce(moved, "e0")
	eventually(t, "b to move on", func() bool { return b.committed(moved) == 3 })
	ga.release("a0", "c0") // late completions on a, for the moved partition too
	for range 10 {
		if got := b.committed(moved); got < 3 {
			t.Fatalf("committed offset went back to %d", got)
		}
		<-time.After(50 * time.Millisecond)
	}
	if err := a.w.failure(); err != nil {
		t.Errorf("a failed: %v", err)
	}
}

func TestCommitErrorRearms(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	seen := answer(c, 1, kerr.RebalanceInProgress.Code)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{mut: func(c *Config) { c.PartitionWindow = 1 }})
	l.w.wg.Go(l.w.commitLoop)
	l.assigned(1)
	start := time.Now()
	l.produce(0, "a0") // a full window: after its settle nothing kicks a retry
	eventually(t, "the retry to commit", func() bool { return l.committed(0) == 1 })
	if d := time.Since(start); d < commitRetry {
		t.Errorf("retried after %s, want the %s re-arm: a timely reply must not kick", d, commitRetry)
	}
	// The success event fires after the broker move: wait for it, then check the list.
	eventually(t, "the success event", func() bool { got := l.commits(); return len(got) >= 2 && got[len(got)-1].Err == nil })
	if got := l.commits(); seen.Load() < 2 || len(got) < 2 || !errors.Is(got[0].Err, kerr.RebalanceInProgress) || got[len(got)-1].Err != nil {
		t.Errorf("%d requests, events %+v; want a failure then a success", seen.Load(), got)
	}
	if err := l.w.failure(); err != nil {
		t.Errorf("a retriable commit error stopped Run: %v", err)
	}
}

func TestCommitRPCErrorPopsNothing(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.RequestRetries(0)}})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	c.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		return nil, errors.New("drop the connection"), true
	})
	if again := l.w.commitBackground(); !again {
		t.Error("nothing to retry")
	}
	if _, n := l.state(0); n != 1 {
		t.Errorf("window %d, want the record kept", n)
	}
	if got := l.commits(); len(got) != 1 || got[0].Err == nil || l.w.failure() != nil {
		t.Errorf("events %+v, failure %v; want one failed attempt, retried", got, l.w.failure())
	}
}

func TestCommitFatalErrorStopsRun(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	answer(c, 1, kerr.GroupAuthorizationFailed.Code)
	l.w.commitBackground()
	stopped(t, l.w, "offsetkeeper: commit: "+topic+"/0 offset 1: GROUP_AUTHORIZATION_FAILED")
}

// killBroker stands for a broker killed mid-connection: the connection carrying
// an OffsetCommit drops, and no new connection survives api versions
// negotiation. The returned func lets both through again. The tests using it
// keep the heartbeat interval above the test window: heartbeats share the
// commit's connection, and kgo reads a failed group request as a lost
// assignment, which would tear the era down before the commit is judged.
func killBroker(t *testing.T, c *kfake.Cluster) (restore func()) {
	t.Helper()
	var armed atomic.Bool
	armed.Store(true)
	kill := func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !armed.Load() {
			return nil, nil, false
		}
		return nil, errors.New("broker killed mid-connection"), true // kfake closes the connection
	}
	c.ControlKey(int16(kmsg.OffsetCommit), kill)
	c.ControlKey(int16(kmsg.ApiVersions), kill)
	return sync.OnceFunc(func() { armed.Store(false) })
}

// A broker killed mid-connection: once this Run has confirmed a commit, its
// configuration is proven, so the EOF on a new connection's first read is
// retried like any other transient failure and the record stays uncommitted
// until the broker answers again. franz-go v1.22.5 retries the request itself
// while the broker is down (before it failed with a first-read EOF), so the
// attempt runs out its deadline instead: either way Run must not stop.
func TestFirstReadEOFRetriedAfterProvenCommit(t *testing.T) {
	shortCommits(t, 2*time.Second)
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.HeartbeatInterval(10 * time.Second)}})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	l.w.commitBackground()
	eventually(t, "the first commit", func() bool { return l.committed(0) == 1 })

	l.produce(0, "a1")
	l.settled(0, 1, 1)
	restore := killBroker(t, c)
	defer restore()

	// The attempt is retried inside franz-go while the broker is dead, so it
	// runs out its deadline; the EOF must not stop Run, and the record must
	// stay uncommitted.
	l.w.commitBackground()
	if err := l.w.failure(); err != nil {
		t.Fatalf("Run stopped on a first-read EOF after a proven commit: %v", err)
	}
	if evs := l.commits(); len(evs) < 2 || evs[len(evs)-1].Err == nil {
		t.Errorf("events %+v, want the killed attempt to fail", evs)
	}
	if _, n := l.state(0); n != 1 {
		t.Errorf("window %d, want the record kept uncommitted", n)
	}
	restore()
	if got := l.committed(0); got != 1 {
		t.Fatalf("committed %d while the broker was dead, want the first offset", got)
	}
	eventually(t, "the commit to go through", func() bool {
		l.w.commitBackground()
		return l.committed(0) == 2
	})
	if err := l.w.failure(); err != nil {
		t.Errorf("Run stopped after the broker recovered: %v", err)
	}
}

// Before any commit has succeeded, a first-read EOF no longer stops Run
// either: franz-go v1.22.5 retries it while the broker has answered at least
// once, so only a broker that never answered — a TLS or SASL
// misconfiguration, pinned by TestFirstReadEOFClassification — fails it. The
// record stays uncommitted until the broker answers again.
func TestFirstReadEOFBeforeCommitKeepsRun(t *testing.T) {
	shortCommits(t, 2*time.Second)
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.HeartbeatInterval(10 * time.Second)}})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	restore := killBroker(t, c)
	defer restore()
	l.w.commitBackground()
	if err := l.w.failure(); err != nil {
		t.Fatalf("Run stopped on an unproven first-read EOF: %v", err)
	}
	if l.w.proven.Load() {
		t.Error("proven set without a confirmed commit")
	}
	if _, n := l.state(0); n != 1 {
		t.Errorf("window %d, want the record kept uncommitted", n)
	}
	restore()
	eventually(t, "the commit to go through", func() bool {
		l.w.commitBackground()
		return l.committed(0) == 1
	})
	if err := l.w.failure(); err != nil {
		t.Errorf("Run stopped after the broker recovered: %v", err)
	}
}

func TestCommitTimeoutPopsNothing(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) { testCommitTimeoutPopsNothing(t, bp) })
	}
}

func testCommitTimeoutPopsNothing(t *testing.T, bp bool) {
	shortCommits(t, 300*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{bp: bp})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	hold(t, c)
	start := time.Now()
	again := l.w.commitBackground()
	if d := time.Since(start); d < 300*time.Millisecond || d > 5*time.Second {
		t.Errorf("returned after %s, want about commitTimeout", d)
	}
	if _, n := l.state(0); n != 1 || !again {
		t.Errorf("window %d, again %v; want nothing popped", n, again)
	}
	if got := l.commits(); len(got) != 1 || !errors.Is(got[0].Err, context.DeadlineExceeded) {
		t.Errorf("events %+v, want one expired attempt", got)
	}
}

// pending starts a commit that the broker holds until release and lets its local
// wait expire.
func pending(t *testing.T, bp bool) (*live, func()) {
	t.Helper()
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	var settled atomic.Int64
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{
		bp:  bp,
		mut: func(c *Config) { c.Hooks.OnSettled = func(SettleEvent) { settled.Add(1) } },
	})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	// OnSettled runs after the settle's wake, so once it has reported, the
	// setup's wakes have all been posted and a drain cannot miss one.
	eventually(t, "the settle to report", func() bool { return settled.Load() == 1 })
	release := hold(t, c)
	l.w.commitBackground()
	return l, release
}

func TestNoSecondCommitWhileFirstOutstanding(t *testing.T) {
	l, release := pending(t, false)
	l.produce(0, "a1")
	l.settled(0, 2, 2)
	if again := l.w.commitBackground(); !again || l.sent.n.Load() != 1 {
		t.Fatalf("again %v, %d requests; want none while the first is outstanding", again, l.sent.n.Load())
	}
	release()
	eventually(t, "the next commit", func() bool { l.w.commitBackground(); return l.committed(0) == 2 })
}

// An attempt that gets its turn after the cancel, before the shutdown is
// published, sends nothing.
func TestNoBackgroundCommitAfterCancel(t *testing.T) {
	brokers := testenv.Brokers(t)
	l := consume(t, brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), liveOpts{})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	l.w.commitMu.Lock()
	done := background(func() { l.w.commitBackground() })
	eventually(t, "the attempt parked on commitMu", func() bool { return goroutinesIn("(*worker).commitBackground(") == 1 })
	l.w.cancel()
	l.w.commitMu.Unlock()
	ends(t, done, "the attempt")
	if n := l.sent.n.Load(); n != 0 {
		t.Errorf("%d commit requests after the cancel, want none", n)
	}
}

func TestFinalCommitDuringOutstandingBackground(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) { testFinalCommitDuringOutstandingBackground(t, bp) })
	}
}

func testFinalCommitDuringOutstandingBackground(t *testing.T, bp bool) {
	l, release := pending(t, bp)
	done := make(chan error, 1)
	go func() { done <- l.w.commitFinal(l.parts()) }()
	eventually(t, "the final request on the wire", func() bool { return l.sent.n.Load() == 2 })
	release()
	if err := <-done; err != nil {
		t.Errorf("final commit: %v", err)
	}
	if got := l.committed(0); got != 1 {
		t.Errorf("committed %d, want 1", got)
	}
}

func TestLateCommitSuccessPopsNothing(t *testing.T) {
	l, release := pending(t, false)
	select {
	case <-l.w.kick: // the settle's
	default:
	}
	release()
	eventually(t, "the late reply", func() bool { return l.w.inflight.Load() == 0 })
	if _, n := l.state(0); n != 1 || len(l.commits()) != 1 || l.committed(0) != 1 {
		t.Fatalf("window %d, events %+v, committed %d; want the broker moved and nothing popped or reported", n, l.commits(), l.committed(0))
	}
	// The inflight drop lands before the wake is posted: wait for the kick itself.
	eventually(t, "the kick after the late reply", func() bool {
		select {
		case <-l.w.kick: // the late return wakes the committer
			return true
		default:
			return false
		}
	})
	l.w.commitBackground()
	if _, n := l.state(0); n != 0 {
		t.Errorf("window %d after the retry, want it popped", n)
	}
}

// replayed checks what an earlier attempt landing after a newer commit costs:
// the checkpoint goes back, nothing is skipped and the member recovers.
func replayed(t *testing.T, l *live, early *kmsg.OffsetCommitRequest) {
	t.Helper()
	if got := l.committed(0); got != 4 {
		t.Fatalf("committed %d before the late arrival, want 4", got)
	}
	if _, err := l.land(early); err != nil {
		t.Fatalf("the late attempt: %v (same member and generation)", err)
	}
	if got := l.committed(0); got != 2 {
		t.Fatalf("committed %d, want the checkpoint back at 2", got)
	}
	if _, n := l.state(0); n != 0 || l.w.failure() != nil {
		t.Errorf("window %d, failure %v; the local state must not move back", n, l.w.failure())
	}
	l.produce(0, "a4")
	l.settled(0, 1, 1)
	l.w.commitBackground()
	if got := l.committed(0); got != 5 {
		t.Errorf("committed %d, want 5: the next commit restores it, skipping nothing", got)
	}
}

func TestLateOwnCommitReplaysButNeverSkips(t *testing.T) {
	brokers := testenv.Brokers(t)
	l := consume(t, brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), liveOpts{})
	l.assigned(1)
	l.produce(0, "a0", "a1")
	l.settled(0, 2, 2)
	early := l.snapshot() // an attempt for 2 that the broker has not seen yet
	l.produce(0, "a2", "a3")
	l.settled(0, 4, 4)
	l.w.commitBackground()
	replayed(t, l, early)
}

// kgo retries inside one commit: the commit succeeds while an earlier attempt of
// it may still arrive.
func TestRetriedCommitEarlierAttemptLandsLate(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{})
	l.assigned(1)
	l.produce(0, "a0", "a1")
	l.settled(0, 2, 2)
	early := l.snapshot()
	seen := answer(c, 1, kerr.NotCoordinator.Code) // unapplied, so kgo sends it again
	l.w.commitBackground()
	if _, n := l.state(0); n != 0 || seen.Load() < 2 {
		t.Fatalf("window %d after %d attempts, want a success on kgo's retry", n, seen.Load())
	}
	l.produce(0, "a2", "a3")
	l.settled(0, 2, 2)
	l.w.commitBackground()
	replayed(t, l, early)
}

func TestRunWaitsOutstandingCommitCall(t *testing.T) {
	l, _ := pending(t, false)
	l.w.cancel()
	done := make(chan struct{})
	go func() { defer close(done); l.w.wg.Wait() }()
	select {
	case <-done:
		t.Fatal("did not wait for the outstanding commit request")
	case <-time.After(500 * time.Millisecond):
	}
	l.w.callCancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the request outlived its cancel")
	}
}

func TestSlowCommitHookDoesNotDelayRevoke(t *testing.T) {
	brokers := testenv.Brokers(t)
	entered, release := make(chan struct{}), make(chan struct{})
	enter := sync.OnceFunc(func() { close(entered) })
	free := sync.OnceFunc(func() { close(release) })
	l := consume(t, brokers, testenv.Topic(t, brokers, 2), testenv.Group(t), liveOpts{hook: func(CommitEvent) { enter(); <-release }})
	t.Cleanup(free)
	l.w.wg.Go(l.w.commitLoop)
	l.assigned(2)
	l.produce(0, "a0")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("OnCommit never ran")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{l.topic: {0}})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the revoke waited for a slow OnCommit")
	}
}

func TestCommitHookGoexitStopsRun(t *testing.T) {
	brokers := testenv.Brokers(t)
	l := consume(t, brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), liveOpts{hook: func(CommitEvent) { runtime.Goexit() }})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	l.w.commitBackground() // returns: the committer survives the hook
	stopped(t, l.w, "OnCommit did not return (runtime.Goexit)")
}

func TestFinalCommitFencingLoggedOnly(t *testing.T) {
	for name, tc := range map[string]struct {
		code int16
		want string
	}{
		"illegal generation":    {kerr.IllegalGeneration.Code, ""},
		"unknown member":        {kerr.UnknownMemberID.Code, ""},
		"fenced instance":       {kerr.FencedInstanceID.Code, ""},
		"rebalance in progress": {kerr.RebalanceInProgress.Code, ""},
		"authorization":         {kerr.GroupAuthorizationFailed.Code, "GROUP_AUTHORIZATION_FAILED"},
		"retriable":             {kerr.RequestTimedOut.Code, "REQUEST_TIMED_OUT"},
		"member changed":        {-1, ""},
	} {
		t.Run(name, func(t *testing.T) {
			c, brokers, topic := faults(t, 1)
			l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.RequestRetries(0)}})
			l.assigned(1)
			l.produce(0, "a0")
			l.settled(0, 1, 1)
			p := l.parts()[0]
			if tc.code < 0 {
				l.w.mu.Lock()
				l.w.ackMember = "someone else"
				l.w.mu.Unlock()
			} else {
				answer(c, 1, tc.code)
			}
			err := l.w.commitFinal([]*part{p})
			if tc.want == "" && (err != nil || len(l.buf.lines("level=WARN", "commit")) != 1) {
				t.Errorf("error %v, log %s; want one Warn and no error", err, l.buf.String())
			}
			if tc.want != "" && (err == nil || !strings.HasPrefix(err.Error(), "offsetkeeper: commit: ") || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("error %v, want offsetkeeper: commit: … %s", err, tc.want)
			}
			if !p.sealed {
				t.Error("the part still takes results after its final snapshot")
			}
			sent := l.sent.n.Load()
			l.w.mu.Lock()
			l.w.ackMember, _ = l.w.cl.GroupMetadata()
			l.w.mu.Unlock()
			if l.w.commitBackground(); l.sent.n.Load() != sent {
				t.Error("a background commit sent a part its final commit had taken")
			}
			if tc.code < 0 && (l.sent.n.Load() != 0 || len(l.commits()) != 0) {
				t.Errorf("%d requests and events %+v for a refused send", l.sent.n.Load(), l.commits())
			}
		})
	}
}

// One commit at a time: a final commit, or a revoke, waits until the one in hand
// has applied its reply. A loss waits for nothing.
func TestCommitHeldUntilApplied(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{})
	l.assigned(1)
	l.produce(0, "a0", "a1")
	l.settled(0, 2, 2)
	parts := l.parts()
	release := hold(t, c)
	background, final, lost := make(chan struct{}), make(chan error, 1), make(chan struct{})
	go func() { defer close(background); l.w.commitBackground() }()
	eventually(t, "the request on the wire", func() bool { return l.sent.n.Load() == 1 })
	go func() { final <- l.w.commitFinal(parts) }()
	revoked := make(chan struct{})
	go func() {
		defer close(revoked)
		l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	}()
	<-time.After(100 * time.Millisecond) // for the two to queue for commitMu
	go func() {
		defer close(lost)
		l.w.onLost(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	}()
	select {
	case <-lost:
	case <-time.After(5 * time.Second):
		t.Error("the loss waited for the commit in hand")
	}
	l.w.mu.Lock()
	ack, owned := l.w.ackMember, len(l.w.parts)
	l.w.mu.Unlock()
	if ack != "" || owned != 0 || parts[0].ctx.Err() == nil {
		t.Errorf("ack %q, %d parts, ctx %v during the held commit; want the era gone and the ack cleared", ack, owned, parts[0].ctx.Err())
	}
	<-time.After(300 * time.Millisecond) // negative window
	select {
	case err := <-final:
		t.Errorf("the final commit ran beside the one in hand: %v", err)
	case <-revoked:
		t.Error("the revoke returned while a commit was in hand")
	default:
	}
	if n := l.sent.n.Load(); n != 1 {
		t.Errorf("%d requests, want one at a time", n)
	}
	release()
	<-background
	<-lost
	<-revoked
	if err := <-final; err != nil {
		t.Errorf("final: %v", err)
	}
	if got := l.committed(0); got != 2 || l.w.failure() != nil {
		t.Errorf("committed %d, failure %v; want 2", got, l.w.failure())
	}
}

func TestClosingStartsNothing(t *testing.T) {
	g := newGated()
	w := engine(t, g, nil)
	assign(w, 0)
	feed(w, 0, 0, "a0", "a1")
	g.await(t, "a0")
	w.beginClose()
	g.release("a0")
	eventually(t, "a0 settled", func() bool { return prefix(w, 0) == 1 })
	feed(w, 0, 2, "b0")
	<-time.After(100 * time.Millisecond) // negative window
	if g.ran("a1") || g.ran("b0") {
		t.Errorf("started %v while closing, want only a0", g.log())
	}
	// dispatch is the only start gate: while closing it adds nothing to wg.
	p, l := current(w, 0), &lane{}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dispatch(p, laneKey{}, l); l.running {
		t.Error("dispatch started a lane goroutine while closing")
	}
}

// A draining era of a recreated topic may no longer be committed.
func TestRecreationSealsDrainingEras(t *testing.T) {
	g := newGated()
	w := engine(t, g, nil)
	assign(w, 0, 1)
	feed(w, 0, 0, "a0")
	g.await(t, "a0")
	draining, live := current(w, 0), current(w, 1)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.teardown(draining) // as a revoke drain leaves it: still committable
	w.stopTopic("t")
	if !draining.sealed || !live.sealed || len(w.parts) != 0 || !w.recreated["t"] {
		t.Errorf("draining sealed %v, current sealed %v, %d parts, recreated %v; want all stopped", draining.sealed, live.sealed, len(w.parts), w.recreated["t"])
	}
}

// From the start of a shutdown no background commit or record starts, and every
// final commit ends by one deadline.
func TestClosingSharesOneCommitDeadline(t *testing.T) {
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 3)
	g := newGated()
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{g: g, mut: func(c *Config) { c.DrainTimeout = 200 * time.Millisecond }})
	l.assigned(3)
	for p, v := range []string{"a0", "b0", "c0"} {
		l.produce(int32(p), v)
		g.release(v)
		l.settled(int32(p), 1, 1)
	}
	parts := map[int32]*part{}
	for _, p := range l.parts() {
		parts[p.tp.partition] = p
	}
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	c.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})

	start := time.Now()
	drainBy := l.w.beginClose()
	if d := drainBy.Sub(start); d < 200*time.Millisecond || d > time.Second || !l.w.beginClose().Equal(drainBy) {
		t.Errorf("drain deadline %s ahead, want DrainTimeout once", d)
	}
	if l.w.commitBackground(); l.sent.n.Load() != 0 {
		t.Error("a background commit started while closing")
	}
	l.produce(0, "d0")
	eventually(t, "d0 admitted", func() bool { _, n := l.state(0); return n == 2 })
	<-time.After(100 * time.Millisecond)
	if g.ran("d0") {
		t.Error("a record started while closing")
	}
	final := func(p int32) (time.Duration, error) {
		t0 := time.Now()
		err := l.w.commitFinal([]*part{parts[p]})
		return time.Since(t0), err
	}
	if d, err := final(0); d < 400*time.Millisecond || err == nil {
		t.Errorf("first final commit: %s, %v; want its own timeout", d, err)
	}
	// The deadline is DrainTimeout + 2 commit timeouts = 1.2s after the close.
	<-time.After(time.Until(start.Add(time.Second)))
	if d, err := final(1); d > 400*time.Millisecond || err == nil {
		t.Errorf("second final commit: %s, %v; want it cut at the shared deadline", d, err)
	}
	<-time.After(time.Until(start.Add(1300 * time.Millisecond)))
	before := l.sent.n.Load()
	if d, err := final(2); d > 100*time.Millisecond || err == nil || !strings.Contains(err.Error(), "offsetkeeper: commit: ") || l.sent.n.Load() != before {
		t.Errorf("past the deadline: %s, %v, %d new requests; want a failure and nothing sent", d, err, l.sent.n.Load()-before)
	}
}

const (
	crashEnvStream  = "OFFSETKEEPER_STREAM_CRASH" // brokers|topic|group
	crashW          = 10
	crashGap        = 20 // the handler never returns for this offset
	crashStreamRecs = 60
)

func crashConfig(brokers []string, topic, group string, handle func(context.Context, *kgo.Record) error) Config {
	cfg := streamConfig(brokers, topic, group, kgo.SessionTimeout(6*time.Second), kgo.HeartbeatInterval(500*time.Millisecond))
	cfg.PartitionWindow, cfg.Handler = crashW, handle
	return cfg
}

// TestStreamingCrashChild is the consumer TestCrashReplayWithinWindow kills.
func TestStreamingCrashChild(t *testing.T) {
	env := os.Getenv(crashEnvStream)
	if env == "" {
		t.Skip("helper process of TestCrashReplayWithinWindow")
	}
	f := strings.Split(env, "|")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	err := Run(ctx, crashConfig(strings.Split(f[0], " "), f[1], f[2], func(ctx context.Context, r *kgo.Record) error {
		fmt.Printf("started %d\n", r.Offset)
		if r.Offset == crashGap {
			<-ctx.Done()
		}
		return ctx.Err()
	}))
	t.Fatalf("not killed: Run = %v", err)
}

// A SIGKILL with the window full behind a gap: the restart begins at the
// committed offset, skips nothing and repeats at most PartitionWindow records.
func TestCrashReplayWithinWindow(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, records(topic, crashStreamRecs)...)

	cmd := exec.Command(os.Args[0], "-test.run=^TestStreamingCrashChild$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), crashEnvStream+"="+strings.Join([]string{strings.Join(brokers, " "), topic, group}, "|"))
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	var mu sync.Mutex
	started := map[int64]bool{}
	read := make(chan struct{})
	go func() {
		defer close(read)
		for sc := bufio.NewScanner(out); sc.Scan(); {
			if s, ok := strings.CutPrefix(sc.Text(), "started "); ok {
				if o, err := strconv.ParseInt(s, 10, 64); err == nil {
					mu.Lock()
					started[o] = true
					mu.Unlock()
				}
			}
		}
	}()
	committed := func() int64 { return testenv.Committed(t, brokers, group, topic)[0] }
	// The window holds crashGap..crashGap+crashW-1, all started, and no more.
	testenv.Eventually(t, 40*time.Second, func() bool {
		mu.Lock()
		n := len(started)
		mu.Unlock()
		return n >= crashGap+crashW && committed() == crashGap
	}, "a full window behind the gap")
	<-time.After(500 * time.Millisecond) // negative window: nothing past the window starts
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-read
	_ = cmd.Wait()
	from := committed()
	if from != crashGap || len(started) != crashGap+crashW {
		t.Fatalf("restart point %d after %d started records, want %d and %d", from, len(started), crashGap, crashGap+crashW)
	}

	again := map[int64]bool{}
	run(t, crashConfig(brokers, topic, group, func(_ context.Context, r *kgo.Record) error {
		mu.Lock()
		defer mu.Unlock()
		again[r.Offset] = true
		return nil
	}))
	testenv.Eventually(t, 40*time.Second, func() bool { return committed() == crashStreamRecs }, "the restart to finish the log")
	mu.Lock()
	defer mu.Unlock()
	replayed := 0
	for o := range int64(crashStreamRecs) {
		if o >= from && !again[o] {
			t.Errorf("offset %d skipped: not handled after the crash", o)
		}
		if started[o] && again[o] {
			replayed++
		}
	}
	if replayed > crashW {
		t.Errorf("%d started records repeated, want at most the window %d", replayed, crashW)
	}
}
