package oracle_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

func eachOrdering(t *testing.T, f func(*testing.T, offsetkeeper.Ordering)) {
	for _, o := range orderings {
		t.Run(orderingName(o), func(t *testing.T) {
			t.Parallel()
			f(t, o)
		})
	}
}

// pinBatch keeps members on the batch path: offsetkeeper keeps the batch path
// when ClientOpts sets kgo.OnPartitionsAssigned, and cannot tell that callback
// from a caller's. The oracle's recorder watches the wire instead, so streaming
// scenarios take the streaming path unless their own opts pin them to batch.
var pinBatch = []kgo.Opt{
	kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {}),
}

// engine is the path a scenario's members run on: its name part of each
// history's name, and the opts pinning them to that path (nil streams).
type engine struct {
	name string
	opts []kgo.Opt
}

var engines = []engine{{"batch", pinBatch}, {"streaming", nil}}

// eachEngine runs f on both paths. Scenarios whose expectations only hold on
// one path stay pinned to it instead.
func eachEngine(t *testing.T, f func(*testing.T, engine)) {
	for _, e := range engines {
		e := e
		t.Run(e.name, func(t *testing.T) {
			t.Parallel()
			f(t, e)
		})
	}
}

func ok(context.Context, *kgo.Record) error { return nil }

// poll waits for cond and reports false if ctx ends first. Unlike
// testenv.Eventually it never calls t.Fatal, so a handler may use it.
func poll(ctx context.Context, cond func() bool) bool {
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !cond() {
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
		}
	}
	return true
}

// keyed starts a history over one partition holding keys a, b, a, b.
func keyed(t *testing.T, name string, o offsetkeeper.Ordering) (harness.Env, *history) {
	t.Helper()
	e := harness.NewEnv(t, 1)
	h := newHistory(t, name, e, o)
	e.ProduceKeyed(t, 0, "a", "b", "a", "b")
	h.source(4)
	return e, h
}

// keyedDLQ is keyed with a DLQ topic. The topic is created before newHistory
// registers the observe cleanup: cleanups run last-registered-first, so the
// topic's deletion (registered by testenv.Topic) must run after observe has
// read the dead letters.
func keyedDLQ(t *testing.T, name string, o offsetkeeper.Ordering) (harness.Env, *history, string) {
	t.Helper()
	e := harness.NewEnv(t, 1)
	dlqTopic := testenv.Topic(t, e.Brokers, 1)
	h := newHistory(t, name, e, o)
	h.dlq = dlqTopic
	e.ProduceKeyed(t, 0, "a", "b", "a", "b")
	h.source(4)
	return e, h, dlqTopic
}

// index is where partition 0's first op event with a matching offset is, or -1.
func (h *history) index(op string, match func(offset int64) bool) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.IndexFunc(h.tr.Events, func(e Event) bool { return e.Op == op && e.P == 0 && match(e.Offset) })
}

// first is index for exactly offset o.
func (h *history) first(op string, o int64) int {
	return h.index(op, func(got int64) bool { return got == o })
}

// before fails unless both events happened, a first.
func before(t *testing.T, h *history, what string, a, b int) {
	t.Helper()
	if a < 0 || b < 0 || a > b {
		t.Errorf("%s: event indexes %d, %d; want both, in that order", what, a, b)
	}
}

// settledOnce fails unless member settled exactly the offsets [from, to), once each.
func settledOnce(t *testing.T, h *history, member string, p int32, from, to int64) {
	t.Helper()
	want := map[int64]int{}
	for o := from; o < to; o++ {
		want[o] = 1
	}
	if got := h.settles(member, p); !maps.Equal(got, want) {
		t.Errorf("settles by %q on partition %d = %v, want offsets [%d,%d) once", member, p, got, from, to)
	}
}

// commits is what the wire saw of a one-partition consumer's offset commits.
type commits struct {
	mu            sync.Mutex
	sent          []int64 // offsets requested, retries included
	lost, applied []int64 // per dropped reply: its request's offset, and the broker's right then
}

// lose drops the replies of the first n commits (all if n < 0).
func (c *commits) lose(h *history, n int) func(frame) bool {
	return func(f frame) bool {
		req, isCommit := f.req.(*kmsg.OffsetCommitRequest)
		if !isCommit {
			return false
		}
		offset := req.Topics[0].Partitions[0].Offset
		c.mu.Lock()
		defer c.mu.Unlock()
		if !f.reply {
			c.sent = append(c.sent, offset)
			return false
		}
		if n >= 0 && len(c.lost) >= n {
			return false
		}
		offs, err := h.committed() // a separate client: what the broker holds, before the consumer learns anything
		if err != nil {
			h.t.Errorf("fetch offsets at a lost reply: %v", err)
		}
		c.lost, c.applied = append(c.lost, offset), append(c.applied, offs[0])
		return true
	}
}

// check fails unless the first lost reply's commit was already applied at the
// broker and kgo then re-sent the same commit.
func (c *commits) check(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.lost) == 0 || c.lost[0] <= 0 || c.applied[0] != c.lost[0] {
		t.Fatalf("lost replies of commits %v, broker held %v then; want the first applied", c.lost, c.applied)
	}
	if len(c.sent) < 2 || c.sent[0] != c.lost[0] || c.sent[1] != c.sent[0] {
		t.Errorf("commit requests %v, want offset %d sent and then re-sent", c.sent, c.lost[0])
	}
}

// The broker applies an offset commit and the consumer loses the reply.
// Pinned to batch: streaming retries these commits (G17) and may take 65s to
// stop (G18); the harness waits 15s.
func TestCommitReplyLost(t *testing.T) {
	t.Parallel()
	t.Run("once, kgo retries", func(t *testing.T) {
		eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
			e, h := keyed(t, "commit_reply_lost_once", o)
			var c commits
			r := harness.Start(t, harness.Ctx(t), h.cfg("A", ok, c.lose(h, 1), pinBatch...))
			h.drain(r)
			r.Cancel()
			if err := r.Wait(t, harness.WaitFor); err != nil {
				t.Fatalf("Run = %v, want nil: the retry's reply arrived", err)
			}
			c.check(t)
			settledOnce(t, h, "A", 0, 0, e.Committed(t)[0])
		})
	})
	t.Run("every time, Run stops", func(t *testing.T) {
		eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
			e, h := keyed(t, "commit_reply_lost", o)
			ctx := harness.Ctx(t)
			var c commits
			a := harness.Start(t, ctx, h.cfg("A", ok, c.lose(h, -1), pinBatch...))
			err := a.Wait(t, harness.WaitFor)
			if err == nil || !strings.Contains(err.Error(), "offsetkeeper: commit") {
				t.Fatalf("Run = %v, want a commit error", err)
			}
			h.restart()
			c.check(t)
			at := c.applied[0]
			if got := e.Committed(t)[0]; got != at {
				t.Fatalf("committed %d at the lost reply, %d after Run", at, got)
			}
			h.source(1, func() { e.ProduceKeyed(t, 0, "a") })
			h.drain(harness.Start(t, ctx, h.cfg("B", ok, nil, pinBatch...)))
			settledOnce(t, h, "B", 0, at, 5) // nothing the broker applied comes back
		})
	})
}

// The commit request never reaches the broker. Pinned to batch: streaming
// retries the commit (G17) instead of stopping Run on it within the harness's
// 15s.
func TestCommitLostBeforeApply(t *testing.T) {
	t.Parallel()
	eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
		e, h := keyed(t, "commit_lost_before_apply", o)
		ctx := harness.Ctx(t)
		lose := func(f frame) bool { return f.key == int16(kmsg.OffsetCommit) && !f.reply }
		a := harness.Start(t, ctx, h.cfg("A", ok, lose, pinBatch...))
		err := a.Wait(t, harness.WaitFor)
		if err == nil || !strings.Contains(err.Error(), "offsetkeeper: commit") {
			t.Fatalf("Run = %v, want a commit error", err)
		}
		h.restart()
		if got, found := e.Committed(t)[0]; found {
			t.Fatalf("committed %d, want none: no commit reached the broker", got)
		}
		h.drain(harness.Start(t, ctx, h.cfg("B", ok, nil, pinBatch...)))
		settledOnce(t, h, "B", 0, 0, 4) // all redelivered
	})
}

func failOne(_ context.Context, rec *kgo.Record) error {
	if rec.Offset == 1 {
		return offsetkeeper.Permanent(harness.ErrBoom)
	}
	return nil
}

// ackedFirst fails unless offset 1's DLQ ack arrived before the library reported
// it settled and before any commit request covering it. The model enforces the
// same on every history; this makes sure the events it judges exist.
func ackedFirst(t *testing.T, h *history) {
	t.Helper()
	ack := h.first("ack", 1)
	before(t, h, "DLQ ack, then OnSettled", ack, h.first("settled", 1))
	before(t, h, "DLQ ack, then commit request past offset 1", ack, h.index("send", func(o int64) bool { return o > 1 }))
}

// The DLQ ack is slow or lost: nothing at or past the dead-lettered record is
// committed until an ack has arrived.
func TestSlowDLQAck(t *testing.T) {
	t.Parallel()
	t.Run("held", func(t *testing.T) {
		eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
			eachEngine(t, func(t *testing.T, eng engine) {
				_, h, _ := keyedDLQ(t, "slow_dlq_ack_"+eng.name, o)
				held, release := make(chan struct{}), make(chan struct{})
				var holdOnce, freeOnce sync.Once
				free := func() { freeOnce.Do(func() { close(release) }) }
				hold := func(f frame) bool {
					if f.key == int16(kmsg.Produce) && f.reply { // the consumer produces only dead letters
						holdOnce.Do(func() { close(held); <-release })
					}
					return false
				}
				r := harness.Start(t, harness.Ctx(t), h.cfg("A", failOne, hold, eng.opts...))
				t.Cleanup(free) // runs before Start's cleanup waits for Run
				select {
				case <-held:
				case <-time.After(harness.WaitFor):
					t.Fatal("no dead letter produced")
				}
				// Room for a library that does not wait for the ack to act. The verdict
				// is the order of the events, not this wait: a correct one passes
				// however long it is.
				select {
				case <-r.Exited:
					t.Fatalf("Run = %v with the DLQ ack outstanding", r.Err)
				case <-time.After(200 * time.Millisecond):
				}
				h.observe()
				free()
				h.drain(r)
				ackedFirst(t, h)
			})
		})
	})
	t.Run("reply lost once", func(t *testing.T) {
		eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
			eachEngine(t, func(t *testing.T, eng engine) {
				_, h, _ := keyedDLQ(t, "lost_dlq_ack_"+eng.name, o)
				var dropped atomic.Bool
				lose := func(f frame) bool {
					return f.key == int16(kmsg.Produce) && f.reply && dropped.CompareAndSwap(false, true)
				}
				h.drain(harness.Start(t, harness.Ctx(t), h.cfg("A", failOne, lose, eng.opts...)))
				if !dropped.Load() {
					t.Error("no DLQ produce reply was dropped")
				}
				ackedFirst(t, h)
			})
		})
	})
}

// The handler's own view of order, held open so that a library running a lane
// concurrently, or lanes serially, shows it.
func TestHandlerStartOrder(t *testing.T) {
	t.Parallel()
	eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
		eachEngine(t, func(t *testing.T, eng engine) {
			_, h := keyed(t, "start_order_"+eng.name, o)
			r := harness.Start(t, harness.Ctx(t), h.cfg("A", func(ctx context.Context, rec *kgo.Record) error {
				if rec.Offset != 0 {
					return nil
				}
				if o == offsetkeeper.ByKey { // key b's lane runs while key a's first record is open
					wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					if !poll(wctx, func() bool { return h.first("start", 1) >= 0 }) {
						t.Error("offset 1 (another key) never started while offset 0 was running")
					}
				}
				select { // room for a later record of the same lane to start too early
				case <-ctx.Done():
				case <-time.After(100 * time.Millisecond):
				}
				return nil
			}, nil, eng.opts...))
			h.drain(r)
			anyOffset := func(int64) bool { return true }
			before(t, h, "commit reply on the wire, then OnCommit", h.index("reply", anyOffset), h.index("commit", anyOffset))
			if o == offsetkeeper.ByKey {
				before(t, h, "offset 0 returned, then offset 2 of its key", h.first("returned", 0), h.first("start", 2))
			} else {
				before(t, h, "offset 0 returned, then offset 1", h.first("returned", 0), h.first("start", 1))
			}
		})
	})
}

// groupIs reports whether the group is Stable with n members.
func groupIs(t *testing.T, e harness.Env, n int) bool {
	state, members := harness.GroupState(t, e.Brokers, e.Group)
	return state == "Stable" && members == n
}

// midBatch starts member A over partitions of two records and returns once A is
// blocked on offset 1 of each of the first held partitions, until free is called.
// On the batch path held is 1: A handles one partition of a batch at a time, and
// the batch may hold no other.
func midBatch(t *testing.T, name string, o offsetkeeper.Ordering, partitions, held int32, opts ...kgo.Opt) (e harness.Env, h *history, a *harness.Runner, free func()) {
	t.Helper()
	if testenv.ConsumerProtocol() {
		t.Skip("uses classic-protocol balancers")
	}
	e = harness.NewEnv(t, partitions)
	h = newHistory(t, name, e, o)
	for p := range partitions {
		e.ProduceKeyed(t, p, "a", "b")
	}
	h.source(int(2 * partitions))
	blocked, release := make(chan struct{}, held), make(chan struct{})
	var freeOnce sync.Once
	free = func() { freeOnce.Do(func() { close(release) }) }
	a = harness.Start(t, harness.Ctx(t), h.cfg("A", func(_ context.Context, rec *kgo.Record) error {
		if rec.Partition < held && rec.Offset == 1 {
			select {
			case blocked <- struct{}{}:
			default: // redelivered: the checks below report it
			}
			<-release
		}
		return nil
	}, nil, opts...))
	t.Cleanup(free)
	for range held {
		select {
		case <-blocked:
		case <-time.After(harness.WaitFor):
			t.Fatalf("A never reached offset 1 of each of its first %d partitions", held)
		}
	}
	return e, h, a, free
}

// A rebalance that starts mid-batch waits for the batch to be settled and
// committed: the new member redelivers nothing. A cooperative member streams, and
// its revoke waits only for the partitions that move (guarantee 16). Either may,
// so A holds a record of both.
func TestRevokeMidBatchHeld(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		balancer kgo.GroupBalancer
		held     int32
	}{"eager": {kgo.RangeBalancer(), 1}, "cooperative": {kgo.CooperativeStickyBalancer(), 2}} {
		t.Run(name, func(t *testing.T) {
			eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
				opts := []kgo.Opt{kgo.Balancers(tc.balancer), kgo.HeartbeatInterval(200 * time.Millisecond)}
				e, h, a, free := midBatch(t, "revoke_held_"+name, o, 2, tc.held, opts...)
				b := harness.Start(t, harness.Ctx(t), h.cfg("B", ok, nil, opts...))
				a.Until(t, "B to be in the group", func() bool { _, n := harness.GroupState(t, e.Brokers, e.Group); return n == 2 })
				select { // negative window: a revoke that did not wait would hand B records
				case <-b.Exited:
					t.Fatalf("B: Run = %v", b.Err)
				case <-time.After(time.Second):
				}
				if got := h.settles("B", 0); len(got)+len(h.settles("B", 1)) != 0 {
					t.Errorf("B settled %v and %v while A's batch was in flight", got, h.settles("B", 1))
				}
				free()
				a.Until(t, "the rebalance to finish", func() bool { return groupIs(t, e, 2) })
				h.source(2, func() {
					e.ProduceKeyed(t, 0, "a")
					e.ProduceKeyed(t, 1, "a")
				})
				h.drain(a)
				for p := range int32(2) {
					settledOnce(t, h, "", p, 0, 3) // exactly once each: A committed before handing over
				}
				if n := len(h.settles("B", 0)) + len(h.settles("B", 1)); n == 0 {
					t.Error("B settled nothing: no partition moved, so this run proves no handover")
				}
			})
		})
	}
}

// A member that cannot rejoin within the rebalance timeout is evicted: the new
// owner redelivers its batch, and its late commit must not move the group back
// or past anything unsettled.
func TestRevokeMidBatchEvicted(t *testing.T) {
	t.Parallel()
	eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
		opts := []kgo.Opt{
			kgo.Balancers(kgo.RangeBalancer()), // eager: A cannot rejoin while it holds its batch
			kgo.RebalanceTimeout(3 * time.Second), kgo.HeartbeatInterval(200 * time.Millisecond),
		}
		// One partition: with two, A may commit the other in an earlier poll.
		_, h, a, free := midBatch(t, "revoke_evicted", o, 1, 1, opts...)
		// A is blocked, so this checkpoint is what B starts from (offset 1 is
		// unsettled, so it is at most 1).
		from := max(h.observe()[0], 0)
		b := harness.Start(t, harness.Ctx(t), h.cfg("B", ok, nil, opts...))
		h.drain(b) // B takes the partition over while A still holds it
		settledOnce(t, h, "B", 0, from, 2)
		free()
		err := a.Wait(t, harness.WaitFor)
		if err == nil || !strings.Contains(err.Error(), "offsetkeeper: commit") {
			t.Fatalf("A: Run = %v, want its late commit to fail", err)
		}
		if got := h.observe(); got[0] != 2 {
			t.Errorf("committed %v after A's late commit, want B's {0:2}", got)
		}
		if !b.Running() {
			t.Errorf("B: Run = %v", b.Err)
		}
	})
}

// childCfg is what the crash child needs, passed in ORACLE_CHILD.
type childCfg struct {
	Env      harness.Env
	DLQ      string
	Ordering offsetkeeper.Ordering
	Engine   string // the parent's engine: "batch" or "streaming"
}

// crashOpts keep the dead child's session short, so the restart is not slow.
// Classic protocol only: under KIP-848 the broker sets the session timeout.
var crashOpts = []kgo.Opt{
	kgo.SessionTimeout(6 * time.Second), kgo.HeartbeatInterval(500 * time.Millisecond), kgo.RebalanceTimeout(6 * time.Second),
}

// TestCrashChild is the consumer TestCrashAfterDLQAck kills. It prints its
// history and holds, unsent, the first commit request past the acked dead letter:
// the parent kills it there. A commit of only the record before it goes through,
// though on a slow host it can come after the ack: streaming sends the next commit
// only once that one is answered.
func TestCrashChild(t *testing.T) {
	env := os.Getenv("ORACLE_CHILD")
	if env == "" {
		t.Skip("helper process of TestCrashAfterDLQAck")
	}
	var c childCfg
	if err := json.Unmarshal([]byte(env), &c); err != nil {
		t.Fatal(err)
	}
	ctx := harness.Ctx(t)
	h := &history{t: t, env: c.Env, dlq: c.DLQ, tr: Trace{Ordering: orderingName(c.Ordering)}, echo: true}
	var acked atomic.Bool
	hold := func(f frame) bool {
		switch {
		case f.key == int16(kmsg.Produce) && f.reply:
			acked.Store(true)
		case f.key == int16(kmsg.OffsetCommit) && !f.reply && acked.Load() &&
			f.req.(*kmsg.OffsetCommitRequest).Topics[0].Partitions[0].Offset > 1:
			<-ctx.Done()
		}
		return false
	}
	opts := crashOpts
	if c.Engine == "batch" {
		opts = slices.Concat(crashOpts, pinBatch)
	}
	err := offsetkeeper.Run(ctx, h.cfg("A", failOne, hold, opts...))
	t.Fatalf("Run = %v, want to be killed first", err)
}

// The DLQ write is acked, then the process dies before its commit.
func TestCrashAfterDLQAck(t *testing.T) {
	t.Parallel()
	eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
		eachEngine(t, func(t *testing.T, eng engine) {
			e, h, dlqTopic := keyedDLQ(t, "crash_after_dlq_ack_"+eng.name, o)
			ctx := harness.Ctx(t)
			env, err := json.Marshal(childCfg{Env: e, DLQ: dlqTopic, Ordering: o, Engine: eng.name})
			if err != nil {
				t.Fatal(err)
			}
			child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashChild$")
			child.Env = append(os.Environ(), "ORACLE_CHILD="+string(env))
			out, err := child.StdoutPipe()
			if err == nil {
				err = child.Start()
			}
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = child.Process.Kill(); _ = child.Wait() }() // errors expected: it is killed
			var seen []string
			sc := bufio.NewScanner(out)
			acked, committing := false, false
			for !committing && sc.Scan() {
				seen = append(seen, sc.Text())
				line, found := strings.CutPrefix(sc.Text(), "oracle:")
				if !found {
					continue
				}
				var ev Event
				if err := json.Unmarshal([]byte(line), &ev); err != nil {
					t.Fatal(err)
				}
				h.add(ev)
				acked = acked || ev.Op == "ack"
				committing = acked && ev.Op == "send" && ev.Offset > 1
			}
			if !committing {
				t.Fatalf("child exited before committing past its acked dead letter: %q", seen)
			}
			if err := child.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			h.restart()
			from := e.Committed(t)[0]
			if from > 1 {
				t.Fatalf("committed %d, want at most 1: the child died before that commit left", from)
			}
			if testenv.ConsumerProtocol() {
				// The dead child keeps the partition for the broker's session
				// timeout: 45s by default, 60s at most unless the broker raises it.
				// h.adm, not harness.GroupState: a new client per poll for this long
				// runs the host out of ports.
				testenv.Eventually(t, 75*time.Second, func() bool {
					gs, err := h.adm.DescribeConsumerGroups(t.Context(), e.Group)
					g := gs[e.Group]
					return err == nil && g.Err == nil && len(g.Members) == 0
				}, "the broker to drop the killed child")
			}
			// A fresh context: that wait can outlast ctx.
			h.drain(harness.Start(t, harness.Ctx(t), h.cfg("B", failOne, nil, append(slices.Clone(crashOpts), eng.opts...)...)))
			settledOnce(t, h, "B", 0, from, 4)
			// The documented cost of at-least-once: the dead letter is written twice.
			if n := len(testenv.Records(t, e.Brokers, h.dlq)); n != 2 {
				t.Errorf("DLQ has %d records, want 2", n)
			}
		})
	})
}

// buffered counts the records the client has fetched.
type buffered struct{ n atomic.Int32 }

func (b *buffered) OnFetchRecordBuffered(*kgo.Record) { b.n.Add(1) }

// One OffsetCommit request, two answers: partition 0 applied, partition 1 refused.
// Pinned to batch: the scenario needs one commit request covering both
// partitions; streaming commits each partition's settled prefix on its own.
func TestMixedPartitionResults(t *testing.T) {
	t.Parallel()
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("refuses one partition with kfake's Fault; a real broker cannot be told to")
	}
	eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
		cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
		brokers := cluster.ListenAddrs()
		e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 2), Group: testenv.Group(t), Partitions: 2}
		h := newHistory(t, "mixed_partition_results", e, o)
		h.source(1, func() { e.ProduceKeyed(t, 0, "a") })
		fault := cluster.Fault(kfake.Fault{
			Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: e.Topic, Partitions: []int32{1},
			Err: kerr.OffsetMetadataTooLarge, Count: -1,
		})
		// A is held on the first record until the rest are all fetched, so its
		// second poll, and that commit, cover both partitions.
		var fetched buffered
		opts := append(slices.Clone(pinBatch), kgo.WithHooks(&fetched))
		cfg := h.cfg("A", func(ctx context.Context, rec *kgo.Record) error {
			if rec.Partition == 0 && rec.Offset == 0 {
				poll(ctx, func() bool { return fetched.n.Load() == 5 })
			}
			return nil
		}, nil, opts...)
		var failed sync.Map // partitions whose commit event carried an error
		record := cfg.Hooks.OnCommit
		cfg.Hooks.OnCommit = func(ev offsetkeeper.CommitEvent) {
			if ev.Err != nil {
				failed.Store(ev.Partition, true)
			}
			record(ev)
		}
		a := harness.Start(t, ctx, cfg)
		a.Until(t, "the first record to be fetched", func() bool { return fetched.n.Load() == 1 })
		h.source(4, func() { // one produce request, so one fetch carries both partitions
			var rs []*kgo.Record
			for p := range int32(2) {
				for _, k := range []string{"a", "b"} {
					rs = append(rs, &kgo.Record{Topic: e.Topic, Partition: p, Key: []byte(k)})
				}
			}
			testenv.Produce(t, brokers, rs...)
		})
		if err := a.Wait(t, harness.WaitFor); !errors.Is(err, kerr.OffsetMetadataTooLarge) {
			t.Fatalf("Run = %v, want OFFSET_METADATA_TOO_LARGE", err)
		}
		h.restart()
		_, p0 := failed.Load(int32(0))
		_, p1 := failed.Load(int32(1))
		if !p0 || !p1 {
			t.Fatalf("commit events with an error: p0 %t, p1 %t; want one batch covering both", p0, p1)
		}
		if got := e.Committed(t); !maps.Equal(got, map[int32]int64{0: 3}) {
			t.Fatalf("committed %v, want only partition 0 applied", got)
		}
		fault.Remove()
		h.drain(harness.Start(t, ctx, h.cfg("B", ok, nil, pinBatch...)))
		settledOnce(t, h, "B", 0, 0, 0) // applied despite the error event: not redelivered
		settledOnce(t, h, "B", 1, 0, 2)
	})
}

// Fetched offsets have holes: the prefix is over the records fetched, not over
// consecutive numbers.
func TestSparseOffsets(t *testing.T) {
	t.Parallel()
	// Transaction markers take offsets on every broker; compaction is
	// deterministic only on kfake.
	t.Run("transaction markers", func(t *testing.T) {
		eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
			eachEngine(t, func(t *testing.T, eng engine) {
				e := harness.NewEnv(t, 1)
				cl, err := kgo.NewClient(kgo.SeedBrokers(e.Brokers...), kgo.TransactionalID(e.Group))
				if err != nil {
					t.Fatal(err)
				}
				defer cl.Close()
				ctx := harness.Ctx(t)
				for _, k := range []string{"a", "b", "c", "d"} {
					if err := cl.BeginTransaction(); err != nil {
						t.Fatal(err)
					}
					if err := cl.ProduceSync(ctx, &kgo.Record{Topic: e.Topic, Key: []byte(k)}).FirstErr(); err != nil {
						t.Fatal(err)
					}
					if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
						t.Fatal(err)
					}
				}
				// Where the markers land differs by broker.
				sparse(t, "sparse_markers_"+eng.name, e, o, 4, eng.opts...)
			})
		})
	})
	t.Run("compaction", func(t *testing.T) {
		if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
			t.Skip("compacts on demand with kfake's Compact; a real broker cannot be told to")
		}
		eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
			eachEngine(t, func(t *testing.T, eng engine) {
				cluster := testenv.Kfake(t)
				policy := "compact"
				e := harness.Env{Brokers: cluster.ListenAddrs(), Topic: "compacted", Group: testenv.Group(t), Partitions: 1}
				if err := cluster.CreateTopic(e.Topic, 1, map[string]string{"cleanup.policy": policy}); err != nil {
					t.Fatal(err)
				}
				for _, k := range []string{"a", "x", "b", "x", "c", "x", "d"} { // one batch each
					testenv.Produce(t, e.Brokers, &kgo.Record{Topic: e.Topic, Key: []byte(k), Value: []byte(k)})
				}
				cluster.Compact()
				got := sparse(t, "sparse_compacted_"+eng.name, e, o, 5, eng.opts...)
				if want := []int64{0, 2, 4, 5, 6}; !slices.Equal(got, want) {
					t.Errorf("log offsets after compaction = %v, want %v", got, want)
				}
			})
		})
	})
}

// sparse runs a consumer that fails for good on the third fetched record, then a
// second one that finishes, over a topic of n records with holes between their
// offsets. It returns those offsets.
func sparse(t *testing.T, name string, e harness.Env, o offsetkeeper.Ordering, n int, opts ...kgo.Opt) []int64 {
	t.Helper()
	h := newHistory(t, name, e, o)
	h.source(n)
	want := h.tr.Events[0].Offsets
	if want[n-1]-want[0] == int64(n-1) {
		t.Fatalf("log offsets = %v, want holes", want)
	}
	ctx := harness.Ctx(t)
	err := harness.Start(t, ctx, h.cfg("A", func(ctx context.Context, rec *kgo.Record) error {
		if rec.Offset == want[2] {
			// With ByKey (distinct keys) the other lanes run at once: fail only
			// once every other record has settled, which leaves settled records
			// beyond the hole. With ByPartition only the lower two can.
			need := want[:2]
			if o == offsetkeeper.ByKey {
				need = slices.Concat(want[:2], want[3:])
			}
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			if !poll(wctx, func() bool {
				got := h.settles("A", 0)
				return !slices.ContainsFunc(need, func(off int64) bool { return got[off] == 0 })
			}) {
				t.Errorf("settled %v, still waiting for %v", h.settles("A", 0), need)
			}
			return offsetkeeper.Permanent(harness.ErrBoom)
		}
		return nil
	}, nil, opts...)).Wait(t, harness.WaitFor)
	if !errors.Is(err, harness.ErrBoom) {
		t.Fatalf("Run = %v, want the handler error", err)
	}
	h.restart()
	// One past the last settled record, not the failed record's offset.
	if got := e.Committed(t)[0]; got != want[1]+1 {
		t.Errorf("committed %d, want %d", got, want[1]+1)
	}
	h.drain(harness.Start(t, ctx, h.cfg("B", ok, nil, opts...)))
	for _, off := range want {
		n := h.settles("B", 0)[off]
		if redelivered := off > want[1]; (n == 1) != redelivered {
			t.Errorf("B settled offset %d %d times, want redelivery %t", off, n, redelivered)
		}
	}
	return want
}

// The oracle's recorder watches the wire, so nothing forces the batch
// fallback; the streaming scenarios must really run the streaming engine.
// Streaming fetches on and starts another partition's record while one
// handler is stuck; the batch path's next poll waits for the whole batch to
// settle, so the new record could not start. If this fails, a Run fell back:
// check that no cfg opt sets kgo.OnPartitionsAssigned or an eager balancer.
func TestStreamingRunsStream(t *testing.T) {
	t.Parallel()
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 has only the batch path")
	}
	eachOrdering(t, func(t *testing.T, o offsetkeeper.Ordering) {
		e := harness.NewEnv(t, 2)
		h := newHistory(t, "streaming_runs_stream", e, o)
		h.source(1, func() { e.ProduceKeyed(t, 0, "a") })
		stuck, release := make(chan struct{}), make(chan struct{})
		var stuckOnce, releaseOnce sync.Once
		unstick := func() { releaseOnce.Do(func() { close(release) }) }
		r := harness.Start(t, harness.Ctx(t), h.cfg("A", func(ctx context.Context, rec *kgo.Record) error {
			if rec.Partition == 0 && rec.Offset == 0 {
				stuckOnce.Do(func() { close(stuck) })
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return nil
		}, nil))
		t.Cleanup(unstick) // runs before Start's cleanup waits for Run
		select {
		case <-stuck:
		case <-time.After(harness.WaitFor):
			t.Fatal("the handler never reached partition 0 offset 0")
		}
		h.source(1, func() { e.ProduceKeyed(t, 1, "a") })
		started := func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return slices.ContainsFunc(h.tr.Events, func(e Event) bool { return e.Op == "start" && e.P == 1 })
		}
		ctx, cancel := context.WithTimeout(harness.Ctx(t), harness.WaitFor)
		defer cancel()
		if !poll(ctx, started) {
			t.Error("partition 1's record never started while partition 0's handler was stuck: the run took the batch path")
		}
		unstick()
		h.drain(r)
		settledOnce(t, h, "A", 0, 0, 1)
		settledOnce(t, h, "A", 1, 0, 1)
	})
}
