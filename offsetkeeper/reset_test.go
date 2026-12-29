package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// B1: a fetch reset or backward offsets fail the Run closed. B2: OffsetCommit
// below v1 carries no member or generation, so no path may use it. The engine
// tests play the poller by calling admit; the wire and Run tests are kfake-only.

// lossOf is a poll in which kgo reports data loss on partition of topic t, shaped
// as kgo returns it: any records first, then the notice in a fetch of its own.
func lossOf(partition int32, consumed, reset int64, rs ...*kgo.Record) kgo.Fetches {
	f := fetchOf(partition, nil)
	f[0].Topics[0].Partitions[0].Err = &kgo.ErrDataLoss{Topic: "t", Partition: partition, ConsumedTo: consumed, ResetTo: reset}
	if len(rs) > 0 {
		return append(fetchOf(partition, rs), f...)
	}
	return f
}

// failed asserts that Run is failing with an error that names t/partition, and
// that it wraps *kgo.ErrDataLoss exactly when loss.
func failed(t *testing.T, w *worker, partition string, loss bool) {
	t.Helper()
	if w.ctx.Err() == nil {
		t.Error("Run is not cancelled")
	}
	err := w.failure()
	var dl *kgo.ErrDataLoss
	switch {
	case err == nil:
		t.Fatal("Run is not failing")
	case !strings.Contains(err.Error(), partition) || !errors.Is(err, ErrLogReset):
		t.Errorf("failure %q does not name %s, or is no ErrLogReset", err, partition)
	case errors.As(err, &dl) != loss:
		t.Errorf("failure %q wraps *kgo.ErrDataLoss = %v, want %v", err, !loss, loss)
	}
}

func TestFetchResetSealsEra(t *testing.T) {
	for name, tc := range map[string]struct {
		reset int64
		recs  []*kgo.Record // in the same poll as the error
	}{
		"error only, below":     {reset: 5},
		"error only, at cursor": {reset: 11}, // records below the cursor may be replaced all the same
		"same poll":             {reset: 5, recs: []*kgo.Record{record(0, 5, "b5")}},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			w := engine(t, g, nil)
			assign(w, 0, 1)
			feed(w, 0, 10, "a10")
			feed(w, 1, 0, "c0")
			g.await(t, "a10", "c0")
			w.admit(lossOf(0, 11, tc.reset, tc.recs...))
			failed(t, w, "t/0", true)
			g.release("a10", "c0")
			w.wg.Wait()
			if g.ran("b5") {
				t.Error("a replacement record started")
			}
			if n := look(w, 0).window; n != 1 {
				t.Errorf("window holds %d records, want only the old one: the poll's records for it are dropped", n)
			}
			w.mu.Lock()
			defer w.mu.Unlock()
			cs := claimsOf(w.current())
			if len(cs) != 1 || cs[0].ev.Partition != 1 {
				t.Errorf("claims %+v, want only partition 1's", cs)
			}
		})
	}
}

func TestFetchCoordinatesMustIncrease(t *testing.T) {
	two := func(c *Config) { c.PartitionWindow = 2 }
	for name, tc := range map[string]struct {
		mut  func(*Config)
		run  func(t *testing.T, w *worker, g *gated)
		fail bool
		ran  []string
	}{
		"duplicate": {fail: true, run: func(_ *testing.T, w *worker, _ *gated) {
			feed(w, 0, 10, "a10")
			feed(w, 0, 10, "b10")
		}},
		"reversal across polls": {fail: true, run: func(_ *testing.T, w *worker, _ *gated) {
			feed(w, 0, 10, "a10")
			feed(w, 0, 5, "b5")
		}},
		"reversal within a poll": {fail: true, run: func(_ *testing.T, w *worker, _ *gated) {
			w.admit(fetchOf(0, []*kgo.Record{record(0, 10, "a10"), record(0, 5, "b5")}))
		}},
		"held records count": {mut: two, fail: true, run: func(_ *testing.T, w *worker, _ *gated) {
			feed(w, 0, 0, "a0", "b1", "c2", "d3") // c2 and d3 are held
			feed(w, 0, 2, "e2")
		}},
		"empty ledger after a commit": {fail: true, run: func(t *testing.T, w *worker, g *gated) {
			feed(w, 0, 0, "a0", "b1")
			g.releaseAll()
			eventually(t, "both settled", func() bool { return prefix(w, 0) == 2 })
			commit(w, 0)
			feed(w, 0, 1, "c1")
		}},
		"forward gap": {ran: []string{"a0", "b5"}, run: func(_ *testing.T, w *worker, _ *gated) {
			feed(w, 0, 0, "a0")
			feed(w, 0, 5, "b5")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			w := engine(t, g, tc.mut)
			assign(w, 0)
			tc.run(t, w, g)
			if !tc.fail {
				if err := w.failure(); err != nil {
					t.Fatalf("Run failed: %v", err)
				}
				g.await(t, tc.ran...)
				return
			}
			failed(t, w, "t/0", false)
			if name == "reversal within a poll" && len(g.log()) > 0 {
				t.Errorf("started %v before the check, want nothing", g.log())
			}
			for _, v := range []string{"b10", "b5", "e2", "c1"} {
				if g.ran(v) {
					t.Errorf("%s started", v)
				}
			}
		})
	}
}

func TestDataLossNothingUncommittedContinues(t *testing.T) {
	for name, tc := range map[string]struct {
		reset int64
		rec   string
	}{
		"resumes at the cursor": {reset: 2, rec: "c2"},
		"forward":               {reset: 7, rec: "c7"},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			g.releaseAll()
			w := engine(t, g, nil)
			assign(w, 0)
			feed(w, 0, 0, "a0", "b1")
			eventually(t, "both settled", func() bool { return prefix(w, 0) == 2 })
			commit(w, 0) // nothing is uncommitted now
			w.admit(lossOf(0, 2, tc.reset, record(0, tc.reset, tc.rec)))
			if err := w.failure(); err != nil {
				t.Fatalf("Run failed: %v", err)
			}
			g.await(t, tc.rec)
		})
	}
}

// A backward reset stops Run even with nothing uncommitted: the stored checkpoint
// may be ahead of replacement records that are still to be processed.
func TestBackwardResetEmptyLedgerFails(t *testing.T) {
	for name, recs := range map[string][]*kgo.Record{
		"error only":  nil,
		"with replay": {record(0, 5, "b5")},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			g.releaseAll()
			w := engine(t, g, nil)
			assign(w, 0)
			feed(w, 0, 10, "a10")
			eventually(t, "it to settle", func() bool { return prefix(w, 0) == 1 })
			commit(w, 0)
			w.admit(lossOf(0, 11, 5, recs...))
			failed(t, w, "t/0", true)
			feed(w, 0, 5, "b5")
			w.wg.Wait()
			if g.ran("b5") {
				t.Error("a replacement record started")
			}
		})
	}
}

// ResetTo is also held against the era's own watermark: a notice that claims
// less was consumed than the era received still resets below it.
func TestResetBelowReceivedFails(t *testing.T) {
	g := newGated()
	g.releaseAll()
	w := engine(t, g, nil)
	assign(w, 0)
	feed(w, 0, 0, "a0", "b1")
	eventually(t, "both settled", func() bool { return prefix(w, 0) == 2 })
	commit(w, 0)
	w.admit(lossOf(0, 1, 1))
	failed(t, w, "t/0", true)
}

// A freshly assigned partition has received nothing, but kgo resumes it at the
// committed offset and may find on validation that the log ends before it.
func TestFreshEraBackwardResetFails(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	testenv.Produce(t, brokers, records(topic, 3)...)
	stop := run(t, streamConfig(brokers, topic, group))
	eventually(t, "the first commit", func() bool { return testenv.Committed(t, brokers, group, topic)[0] == 3 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	truncatedAt(c, 1)
	var calls atomic.Int32
	cfg := streamConfig(brokers, topic, group, resetOpts()...)
	cfg.Handler = func(context.Context, *kgo.Record) error { calls.Add(1); return nil }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := Run(ctx, cfg)
	if _, ok := errors.AsType[*kgo.ErrDataLoss](err); !ok || ctx.Err() != nil {
		t.Errorf("Run = %v (ctx %v), want it to stop on the notice", err, ctx.Err())
	}
	if n, at := calls.Load(), testenv.Committed(t, brokers, group, topic)[0]; n != 0 || at != 3 {
		t.Errorf("%d handler calls and checkpoint %d, want 0 and 3", n, at)
	}
}

// truncatedAt makes offset validation report that the log now ends at end.
func truncatedAt(c *kfake.Cluster, end int64) {
	c.ControlKey(int16(kmsg.OffsetForLeaderEpoch), func(r kmsg.Request) (kmsg.Response, error, bool) {
		req := r.(*kmsg.OffsetForLeaderEpochRequest)
		resp := req.ResponseKind().(*kmsg.OffsetForLeaderEpochResponse)
		for _, t := range req.Topics {
			rt := kmsg.NewOffsetForLeaderEpochResponseTopic()
			rt.Topic = t.Topic
			for _, p := range t.Partitions {
				rp := kmsg.NewOffsetForLeaderEpochResponseTopicPartition()
				rp.Partition, rp.LeaderEpoch, rp.EndOffset = p.Partition, p.LeaderEpoch, end
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})
}

// A record that overlaps in a poll with a notice that seals nothing by itself
// still names that notice.
func TestOverlapWithNoticeWrapsIt(t *testing.T) {
	g := newGated()
	g.releaseAll()
	w := engine(t, g, nil)
	assign(w, 0)
	feed(w, 0, 0, "a0", "b1")
	eventually(t, "both settled", func() bool { return prefix(w, 0) == 2 })
	commit(w, 0)
	w.admit(lossOf(0, 2, 2, record(0, 1, "c1")))
	failed(t, w, "t/0", true)
}

// A partition whose topic id changed is torn down by itself (guarantee 9), even
// if its offsets went backward, and even by a cancelled poll.
func TestOtherTopicIDBelowNextTearsDown(t *testing.T) {
	first := fetchWithID(1, 0, 5, "a5")
	for name, poll := range map[string]func(w *worker){
		"changed id": func(w *worker) { w.admit(first); w.admit(fetchWithID(2, 0, 0, "c0")) },
		"two ids in the first poll": func(w *worker) {
			w.admit(append(fetchWithID(1, 0, 5, "a5"), fetchWithID(2, 0, 0, "c0")...))
		},
		"cancelled poll": func(w *worker) { w.admit(first); w.cancel(); w.admit(fetchWithID(2, 0, 0, "c0")) },
	} {
		t.Run(name, func(t *testing.T) {
			w := engine(t, newGated(), nil)
			assign(w, 0, 1)
			poll(w)
			if err := w.failure(); err != nil {
				t.Fatalf("Run failed: %v", err)
			}
			if current(w, 0) != nil || current(w, 1) == nil {
				t.Error("want partition 0 alone torn down")
			}
		})
	}
}

// A fresh era has no topic id yet: its first poll is checked and sets the watermark.
func TestFreshEraWithTopicIDChecksOffsets(t *testing.T) {
	for name, polls := range map[string][]kgo.Fetches{
		"within the first poll": {append(fetchWithID(1, 0, 10, "a10"), fetchWithID(1, 0, 5, "b5")...)},
		"after the first poll":  {fetchWithID(1, 0, 10, "a10"), fetchWithID(1, 0, 5, "b5")},
	} {
		t.Run(name, func(t *testing.T) {
			w := engine(t, newGated(), nil)
			assign(w, 0)
			for _, f := range polls {
				w.admit(f)
			}
			failed(t, w, "t/0", false)
		})
	}
}

func TestCancelledPollNotAdmitted(t *testing.T) {
	buf := &syncBuf{}
	w := engine(t, newGated(), logTo(buf))
	assign(w, 0)
	w.cancel()
	w.admit(kgo.NewErrFetch(context.Canceled)) // what kgo returns once the ctx ends
	if n := len(buf.lines("fetch error")); n != 0 {
		t.Errorf("%d fetch errors logged for a cancel, want none", n)
	}
	if n := len(w.pollErrors); n != 0 {
		t.Errorf("%d events for OnPollError, want none", n)
	}
	feed(w, 0, 0, "a0")
	feed(w, 1, 0, "b0") // not owned: no failure either, Run is already ending
	if n := look(w, 0).window; n != 0 {
		t.Errorf("window holds %d records, want none", n)
	}
	if err := w.failure(); err != nil {
		t.Errorf("failure %v after a cancel, want none", err)
	}
}

// The tests below take their polls from kgo itself.

// resetOpts make kgo notice an injected reset quickly.
func resetOpts(more ...kgo.Opt) []kgo.Opt {
	return append([]kgo.Opt{kgo.DisableFetchSessions(), kgo.FetchMaxWait(25 * time.Millisecond), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())}, more...)
}

// gateLog blocks the first log record that carries a data-loss notice until
// release is closed, and keeps its message.
type gateLog struct {
	slog.Handler
	once          sync.Once
	seen, release chan struct{}
	first         string
}

func (g *gateLog) Handle(ctx context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if err, _ := a.Value.Any().(error); err != nil {
			if _, ok := errors.AsType[*kgo.ErrDataLoss](err); ok {
				g.once.Do(func() { g.first = r.Message; close(g.seen); <-g.release })
			}
		}
		return true
	})
	return g.Handler.Handle(ctx, r)
}

// pollHooks holds every poll after the first record until release is closed, and
// calls onSecond when a poll returns a second record.
type pollHooks struct {
	polled   atomic.Bool
	release  chan struct{}
	onSecond func()
}

func (h *pollHooks) OnPollStart(ctx context.Context) {
	if ctx != nil && h.polled.Load() && h.release != nil { // Close polls with a nil ctx
		select {
		case <-h.release:
		case <-ctx.Done():
		}
	}
}

func (h *pollHooks) OnFetchRecordUnbuffered(_ *kgo.Record, polled bool) {
	if polled && h.polled.Swap(true) && h.onSecond != nil {
		h.onSecond()
	}
}

// The lock that inspects a poll is the cutoff for new commits: nothing, a logger
// included, runs between the poll and it.
func TestResetNoticeSealsBeforeLogging(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	g := newGated()
	log := &gateLog{seen: make(chan struct{}), release: make(chan struct{})}
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{g: g, opts: resetOpts(), mut: func(cfg *Config) {
		log.Handler = cfg.Logger.Handler()
		cfg.Logger = slog.New(log)
	}})
	defer close(log.release)
	l.assigned(1)
	l.produce(0, "a0")
	g.await(t, "a0")
	injectReset(c, 1)
	eventually(t, "the poller to log the notice", func() bool { return isClosed(log.seen) })
	if log.first != "offsetkeeper: log reset" {
		t.Errorf("the notice was first logged as %q, want the fatal entry", log.first)
	}
	g.release("a0")
	eventually(t, "the handler to return", func() bool {
		l.w.mu.Lock()
		defer l.w.mu.Unlock()
		return l.w.parts[topicPart{topic, 0}].active == 0
	})
	l.w.commitBackground()
	if at := l.committed(0); at != -1 {
		t.Errorf("checkpoint %d after kgo returned the notice, want none", at)
	}
	failed(t, l.w, topic+"/0", true)
}

// The poll that returns a notice is inspected even when the ctx ended during it.
// Both orderings stream, so both see the overlap of the cancel and the notice.
func TestResetInCancelledPoll(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) {
			c, brokers, topic := faults(t, 1)
			h := &pollHooks{release: make(chan struct{})}
			cfg := streamConfig(brokers, topic, testenv.Group(t), resetOpts(kgo.WithHooks(h))...)
			cfg.Ordering = o
			w := startEngine(t, cfg, nil)
			h.onSecond = w.cancel
			done := make(chan struct{})
			go func() { defer close(done); w.pollStream() }()
			t.Cleanup(func() { w.cancel(); <-done })
			eventually(t, "the assignment", func() bool {
				w.mu.Lock()
				defer w.mu.Unlock()
				_, _, ok := w.gate(false)
				return ok && len(w.parts) == 1
			})
			injectReset(c, 1)
			testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("a0")})
			eventually(t, "a0 settled and the replay buffered", func() bool {
				w.mu.Lock()
				defer w.mu.Unlock()
				return prefixLen(w.parts[topicPart{topic, 0}].window) == 1 && w.cl.BufferedFetchRecords() > 0
			})
			close(h.release)
			eventually(t, "the poller to end", func() bool { return isClosed(done) })
			if _, ok := errors.AsType[*kgo.ErrDataLoss](w.shutdown()); !ok {
				t.Errorf("shutdown = %v, want the notice of the last poll", w.failure())
			}
			if at := testenv.Committed(t, brokers, cfg.Group, topic)[0]; at != 0 {
				t.Errorf("shutdown committed %d after kgo returned the notice", at)
			}
		})
	}
}

// The batch paths too check the poll that a cancel interrupted. The timing that
// makes the cancel the last word is the batch path's; a streaming Run fails on
// the notice itself (TestResetInCancelledPoll).
func TestBatchResetInCancelledPoll(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	testenv.Produce(t, brokers, records(topic, 1)...)
	injectReset(c, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var client atomic.Pointer[kgo.Client]
	h := &pollHooks{onSecond: cancel}
	cfg := streamConfig(brokers, topic, testenv.Group(t), resetOpts(kgo.WithHooks(h, newClientHook(client.Store)), noopRevoked())...)
	cfg.Ordering = ByPartition
	buf := &syncBuf{}
	logTo(buf)(&cfg)
	cfg.Handler = func(context.Context, *kgo.Record) error {
		awaitBuffered(ctx, client.Load()) // the replay, behind its notice
		return nil
	}
	err := Run(ctx, cfg)
	if _, ok := errors.AsType[*kgo.ErrDataLoss](err); !ok || !errors.Is(ctx.Err(), context.Canceled) {
		t.Errorf("Run = %v (ctx %v), want the notice of the cancelled poll", err, ctx.Err())
	}
	loggedOnce(t, buf, 1, 0)
}

// awaitBuffered returns once cl holds a fetched record, or ctx ends.
func awaitBuffered(ctx context.Context, cl *kgo.Client) {
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for cl.BufferedFetchRecords() == 0 {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

type newClientHook func(*kgo.Client)

func (f newClientHook) OnNewClient(cl *kgo.Client) { f(cl) }

// noopRevoked is a caller partition callback: any of them keeps the client on
// the batch path, which is how the batch-only tests below pin their path.
func noopRevoked() kgo.Opt {
	return kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {})
}

// twoPolls returns a worker that admitted a0, and the next poll: the record
// refetched after kgo reset to reset, followed by the notice.
func twoPolls(t *testing.T, o Ordering, reset kgo.Offset, replay bool) (*worker, kgo.Fetches) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	testenv.Produce(t, brokers, records(topic, 1)...)
	injectReset(c, 1)
	cfg := streamConfig(brokers, topic, testenv.Group(t), resetOpts(kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(reset))...)
	cfg.Ordering = o
	w := startEngine(t, cfg, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	w.admit(w.cl.PollRecords(ctx, maxPollRecords))
	w.cl.AllowRebalance()
	eventually(t, "a0 to settle", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		p := w.parts[topicPart{topic, 0}]
		return p != nil && prefixLen(p.window) == 1
	})
	if !replay { // commit a0, and give the cursor a new record to fetch
		w.commitBackground()
		if at := testenv.Committed(t, brokers, w.cfg.Group, topic)[0]; at != 1 {
			t.Fatalf("committed %d, want 1", at)
		}
		testenv.Produce(t, brokers, records(topic, 1)...)
	}
	eventually(t, "the next fetch", func() bool { return w.cl.BufferedFetchRecords() > 0 })
	f := w.cl.PollRecords(ctx, maxPollRecords)
	if f.NumRecords() != 1 || len(f.Errors()) != 1 {
		t.Fatalf("poll of %d records and errors %v, want one of each", f.NumRecords(), f.Errors())
	}
	return w, f
}

func TestNoticeAtCursorWithNewRecordContinues(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) {
			w, f := twoPolls(t, o, kgo.NewOffset().At(1), false)
			w.admit(f)
			if err := w.failure(); err != nil {
				t.Errorf("Run failed with nothing uncommitted and a reset to the cursor: %v", err)
			}
		})
	}
}

func TestReplayWithNoticeWrapsIt(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) {
			w, f := twoPolls(t, o, kgo.NewOffset().AtStart(), true)
			w.admit(f)
			var dl *kgo.ErrDataLoss
			if err := w.failure(); !errors.As(err, &dl) {
				t.Errorf("failure %v, want it to wrap the poll's notice", err)
			}
		})
	}
}

// With a0 committed the ledger is empty, and the replay still stops Run.
func TestCommittedReplayWithNoticeFails(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	h := &pollHooks{release: make(chan struct{})}
	var calls atomic.Int32
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: resetOpts(kgo.WithHooks(h)), mut: func(cfg *Config) {
		cfg.Handler = func(context.Context, *kgo.Record) error { calls.Add(1); return nil }
	}})
	l.assigned(1)
	injectReset(c, 1)
	l.produce(0, "a0")
	l.settled(0, 1, 1) // not just handled: the result must be in before the one commit
	l.w.commitBackground()
	eventually(t, "the commit", func() bool { _, n := l.state(0); return n == 0 })
	sent := l.sent.n.Load()
	eventually(t, "the replay buffered", func() bool { return l.w.cl.BufferedFetchRecords() > 0 })
	close(h.release)
	eventually(t, "Run to fail", func() bool { return l.w.failure() != nil })
	failed(t, l.w, topic+"/0", true)
	l.w.commitBackground()
	if n, at := l.sent.n.Load(), l.committed(0); n != sent || at != 1 || calls.Load() != 1 {
		t.Errorf("%d commit requests after the notice, checkpoint %d, %d handler calls", n-sent, at, calls.Load())
	}
}

func TestFetchResetKeepsOtherPartitions(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) { testFetchResetKeepsOtherPartitions(t, bp) })
	}
}

func testFetchResetKeepsOtherPartitions(t *testing.T, bp bool) {
	_, brokers, topic := faults(t, 2)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{bp: bp})
	l.assigned(2)
	l.produce(0, "a0")
	l.produce(1, "b0")
	l.settled(0, 1, 1)
	l.settled(1, 1, 1)
	f := lossOf(0, 1, 0)
	f[0].Topics[0].Topic = topic
	f[0].Topics[0].Partitions[0].Err = &kgo.ErrDataLoss{Topic: topic, Partition: 0, ConsumedTo: 1, ResetTo: 0}
	l.w.admit(f)
	failed(t, l.w, topic+"/0", true)
	if err := l.w.commitFinal(l.parts()); err != nil {
		t.Fatal(err)
	}
	if a, b := l.committed(0), l.committed(1); a != -1 || b != 1 {
		t.Errorf("committed %d and %d, want nothing for the sealed partition and 1 for the other", a, b)
	}
}

// Astra's wire probe: kgo resets in place while the old records still run.
func TestFetchResetWire(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	finishOld, finishReplay := make(chan struct{}), make(chan struct{})
	defer close(finishReplay)
	var a, b atomic.Int32
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{
		opts: []kgo.Opt{kgo.DisableFetchSessions(), kgo.FetchMaxWait(50 * time.Millisecond), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())},
		mut: func(cfg *Config) {
			cfg.Handler = func(_ context.Context, r *kgo.Record) error {
				switch {
				case r.Offset == 0 && a.Add(1) == 2:
					<-finishReplay
				case r.Offset == 1 && b.Add(1) == 1:
					<-finishOld
				}
				return nil
			}
		},
	})
	l.assigned(1)
	l.produce(0, "a0", "b1")
	l.settled(0, 1, 2)
	injectReset(c, 2)
	defer func() {
		select {
		case <-finishOld:
		default:
			close(finishOld)
		}
	}()
	eventually(t, "the reset to fail Run", func() bool { return l.w.failure() != nil })
	failed(t, l.w, topic+"/0", true)
	close(finishOld)
	l.w.commitBackground()
	if got := l.committed(0); got > 0 {
		t.Fatalf("broker checkpoint %d while offset 0 of the reset fetch is unsettled", got)
	}
}

// injectReset answers the first fetch at offset at with OFFSET_OUT_OF_RANGE.
func injectReset(c *kfake.Cluster, at int64) {
	c.ControlKey(int16(kmsg.Fetch), func(r kmsg.Request) (kmsg.Response, error, bool) {
		req := r.(*kmsg.FetchRequest)
		if len(req.Topics) == 0 || len(req.Topics[0].Partitions) == 0 || req.Topics[0].Partitions[0].FetchOffset != at {
			return nil, nil, false
		}
		resp := req.ResponseKind().(*kmsg.FetchResponse)
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic, rt.TopicID = req.Topics[0].Topic, req.Topics[0].TopicID
		rp := kmsg.NewFetchResponseTopicPartition()
		rp.Partition, rp.ErrorCode = 0, kerr.OffsetOutOfRange.Code
		rt.Partitions = append(rt.Partitions, rp)
		resp.Topics = append(resp.Topics, rt)
		return resp, nil, true
	})
}

func TestFetchResetWhileCommitOutstanding(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) { testFetchResetWhileCommitOutstanding(t, bp) })
	}
}

func testFetchResetWhileCommitOutstanding(t *testing.T, bp bool) {
	c, brokers, topic := faults(t, 1)
	release := hold(t, c)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{bp: bp})
	l.assigned(1)
	l.produce(0, "a0", "b1")
	l.settled(0, 2, 2)
	done := make(chan struct{})
	go func() { defer close(done); l.w.commitBackground() }()
	eventually(t, "the commit to be outstanding", func() bool { return l.w.inflight.Load() == 1 })
	f := lossOf(0, 2, 0)
	f[0].Topics[0].Topic = topic
	f[0].Topics[0].Partitions[0].Err = &kgo.ErrDataLoss{Topic: topic, Partition: 0, ConsumedTo: 2, ResetTo: 0}
	l.w.admit(f)
	failed(t, l.w, topic+"/0", true)
	release()
	<-done
	l.w.commitBackground()
	if err := l.w.commitFinal(l.parts()); err != nil {
		t.Fatal(err)
	}
	if n := l.sent.n.Load(); n != 1 {
		t.Errorf("%d commit requests, want only the one sent before the reset", n)
	}
}

// resetRun runs a batch Run over a topic whose log is reset after its two
// records were handled and committed, and returns Run's error and the number of
// handler calls.
func resetRun(t *testing.T, ordering Ordering, opts ...kgo.Opt) (int64, error) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	testenv.Produce(t, brokers, records(topic, 2)...)
	var handled atomic.Int64
	cfg := streamConfig(brokers, topic, testenv.Group(t), append(opts, kgo.DisableFetchSessions(), kgo.FetchMaxWait(50*time.Millisecond), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)
	cfg.Ordering = ordering
	cfg.Handler = func(context.Context, *kgo.Record) error {
		if handled.Add(1) == 2 {
			injectReset(c, 2)
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := Run(ctx, cfg)
	return handled.Load(), err
}

func TestBatchResetStopsRun(t *testing.T) {
	for name, tc := range map[string]struct {
		ordering Ordering
		opts     []kgo.Opt
	}{
		"ByPartition streaming": {ordering: ByPartition},
		"ByPartition batch":     {ordering: ByPartition, opts: []kgo.Opt{noopRevoked()}},
		"ByKey streaming":       {ordering: ByKey},
		"ByKey batch":           {ordering: ByKey, opts: []kgo.Opt{kgo.Balancers(kgo.RangeBalancer())}},
	} {
		t.Run(name, func(t *testing.T) {
			handled, err := resetRun(t, tc.ordering, tc.opts...)
			if _, ok := errors.AsType[*kgo.ErrDataLoss](err); !ok {
				t.Fatalf("Run = %v, want an error wrapping *kgo.ErrDataLoss", err)
			}
			if handled != 2 {
				t.Errorf("handled %d records, want 2: the replacements are not handled", handled)
			}
		})
	}
}

// A notice for a partition with no current era, as after a revoke's final commit,
// is the only sign that commit may sit past replaced records.
func TestUnownedBackwardResetFails(t *testing.T) {
	for name, tc := range map[string]struct {
		reset     int64
		recreated bool
		fail      bool
	}{
		"backward":                     {reset: 5, fail: true},
		"at the cursor":                {reset: 11},
		"forward":                      {reset: 20},
		"backward, of a stopped topic": {reset: 5, recreated: true},
	} {
		t.Run(name, func(t *testing.T) {
			w := engine(t, nil, nil)
			assign(w, 0)
			w.mu.Lock()
			w.recreated["t"] = tc.recreated
			w.mu.Unlock()
			w.admit(lossOf(1, 11, tc.reset))
			if tc.fail {
				failed(t, w, "t/1", true)
			} else if err := w.failure(); err != nil {
				t.Errorf("Run failed: %v", err)
			}
		})
	}
}

// causeOf returns the notice a lossOf poll carries.
func causeOf(f kgo.Fetches) error { return f.Errors()[0].Err }

// An earlier processing error does not hide a reset, in Run's error or in the log.
func TestResetJoinsEarlierFailure(t *testing.T) {
	for name, poll := range map[string]kgo.Fetches{
		"notice":       lossOf(0, 11, 5),
		"overlap only": fetchOf(0, []*kgo.Record{record(0, 5, "b5")}),
	} {
		t.Run(name, func(t *testing.T) {
			buf := &syncBuf{}
			w := engine(t, newGated(), logTo(buf))
			assign(w, 0)
			feed(w, 0, 10, "a10")
			boom := errors.New("boom")
			w.fail(boom)
			w.admit(poll)
			err := w.shutdown()
			if !errors.Is(err, boom) || !strings.HasPrefix(err.Error(), "boom") || !strings.Contains(err.Error(), "t/0") {
				t.Errorf("shutdown = %v, want boom first and then the reset of t/0", err)
			}
			if name == "notice" && !errors.Is(err, causeOf(poll)) {
				t.Errorf("shutdown = %v, want it to wrap the notice", err)
			}
			if len(buf.lines("level=ERROR", "log reset", "t/0")) == 0 {
				t.Errorf("the reset of t/0 is not logged:\n%s", buf)
			}
		})
	}
}

func TestEveryResetNamed(t *testing.T) {
	w := engine(t, newGated(), nil)
	assign(w, 0, 1)
	feed(w, 0, 10, "a10")
	feed(w, 1, 8, "b8")
	w.cancel()
	n0, n1, n2 := lossOf(0, 11, 5), lossOf(1, 9, 3), lossOf(2, 7, 1) // 2 is not owned
	w.admit(append(append(append(n0, n1...), n2...), n0...))
	err := w.failure()
	if err == nil {
		t.Fatal("Run is not failing")
	}
	for i, f := range []kgo.Fetches{n0, n1, n2} {
		if !errors.Is(err, causeOf(f)) || strings.Count(err.Error(), fmt.Sprintf("t/%d:", i)) != 1 {
			t.Errorf("failure %q, want t/%d once with its notice", err, i)
		}
	}
}

func TestForwardNoticeInCancelledPollLogged(t *testing.T) {
	buf := &syncBuf{}
	w := engine(t, nil, logTo(buf))
	assign(w, 0)
	w.cancel()
	w.admit(lossOf(0, 5, 9))
	if len(buf.lines("fetch error", "lost records")) != 1 {
		t.Errorf("the notice is not logged:\n%s", buf)
	}
}

func TestBatchResetErrNamesEvery(t *testing.T) {
	n0, n1 := lossOf(0, 5, 3), lossOf(1, 9, 3)
	err := resetErr(append(n0, n1...))
	if err == nil || !errors.Is(err, causeOf(n0)) || !errors.Is(err, causeOf(n1)) {
		t.Fatalf("resetErr = %v, want both notices", err)
	}
	for _, sub := range []string{"t/0", "t/1", "reconcile the group's committed offsets"} {
		if !strings.Contains(err.Error(), sub) {
			t.Errorf("resetErr = %q, want it to contain %q", err, sub)
		}
	}
}

// A loss of an era a reset sealed, taken for a revoke or shutdown whose final
// commit has not been read, is reported as a loss (guarantee 13).
func TestLossOfResetSealedEraReportsLost(t *testing.T) {
	for name, end := range map[string]func(*worker){
		"shutdown": func(w *worker) { _ = w.shutdown() },
		"revoke":   func(w *worker) { revoke(w, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			var d drains
			w := engine(t, g, all(d.hook, drainFor(5*time.Second)))
			assign(w, 0)
			feed(w, 0, 0, "a0")
			g.await(t, "a0")
			w.admit(lossOf(0, 1, 0))
			done := background(func() { end(w) })
			eventually(t, "the teardown", func() bool { return current(w, 0) == nil })
			lose(w, 0)
			lose(w, 0) // still one event
			g.release("a0")
			ends(t, done, name)
			eventually(t, "the loss report", func() bool { return len(d.all()) > 0 })
			d.want(t, drainOf("lost", "t", []int32{0}, 0, 1, 0))
		})
	}
}

func TestLossAfterFinalCommitOfResetSealedEra(t *testing.T) {
	g := newGated()
	w := engine(t, g, nil)
	assign(w, 0)
	feed(w, 0, 0, "a0")
	g.await(t, "a0")
	w.admit(lossOf(0, 1, 0))
	w.mu.Lock()
	parts := w.takeLocked(map[string][]int32{"t": {0}})
	w.mu.Unlock()
	if err := w.commitFinal(parts); err != nil {
		t.Fatal(err)
	}
	lose(w, 0)
	w.mu.Lock()
	defer w.mu.Unlock()
	if parts[0].lost {
		t.Error("a loss after the final commit was read turned the era lost")
	}
}

// loggedOnce asserts the lines that carry a notice: fatal ones at Error, warn-only
// ones at Warn.
func loggedOnce(t *testing.T, buf *syncBuf, fatal, warn int) {
	t.Helper()
	e, w := len(buf.lines("level=ERROR", "log reset")), len(buf.lines("level=WARN", "fetch error", "lost records"))
	if e != fatal || w != warn {
		t.Errorf("%d error and %d warn lines for the notices, want %d and %d:\n%s", e, w, fatal, warn, buf)
	}
}

func TestNoticeLoggedOnce(t *testing.T) {
	twice := func(f kgo.Fetches) kgo.Fetches { return append(f, f...) } // the same notice again
	for name, tc := range map[string]struct {
		poll        kgo.Fetches
		fatal, warn int
	}{
		"fatal":                 {twice(lossOf(0, 3, 0)), 1, 0},
		"unowned, fatal":        {twice(lossOf(1, 3, 0)), 1, 0},
		"overlap with a notice": {lossOf(0, 2, 2, record(0, 1, "c1")), 1, 0},
		"warn only":             {twice(lossOf(0, 2, 9)), 0, 1},
		"unowned, warn only":    {twice(lossOf(1, 2, 9)), 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			g, buf := newGated(), &syncBuf{}
			g.releaseAll()
			w := engine(t, g, logTo(buf))
			assign(w, 0)
			feed(w, 0, 0, "a0", "b1")
			eventually(t, "both settled", func() bool { return prefix(w, 0) == 2 })
			commit(w, 0)
			w.admit(tc.poll)
			loggedOnce(t, buf, tc.fatal, tc.warn)
			if n := len(w.pollErrors); n != tc.warn {
				t.Errorf("%d events for OnPollError, want %d: one per Warn, none for a fatal notice", n, tc.warn)
			}
		})
	}
}

// Notices that differ only in ResetToEpoch read the same, and are two causes.
func TestDistinctNoticesBothKept(t *testing.T) {
	poll := func() (f kgo.Fetches, causes []error) {
		a, b := lossOf(0, 1, 1), lossOf(0, 1, 1)
		b.Errors()[0].Err.(*kgo.ErrDataLoss).ResetToEpoch = 1
		return append(a, b...), []error{causeOf(a), causeOf(b)}
	}
	for name, stop := range map[string]func(*testing.T, kgo.Fetches) error{
		"streaming": func(t *testing.T, f kgo.Fetches) error {
			w := engine(t, newGated(), nil)
			assign(w, 0)
			feed(w, 0, 0, "a0")
			w.admit(f)
			return w.failure()
		},
		"batch": func(_ *testing.T, f kgo.Fetches) error {
			f[0].Topics[0].Partitions[0].Err.(*kgo.ErrDataLoss).ConsumedTo = 2 // backward
			f[1].Topics[0].Partitions[0].Err.(*kgo.ErrDataLoss).ConsumedTo = 2
			return resetErr(f)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f, causes := poll()
			err := stop(t, f)
			for i, cause := range causes {
				if !errors.Is(err, cause) {
					t.Errorf("notice %d is not reachable in %v", i, err)
				}
			}
		})
	}
}

// A notice is the same one only by pointer; errors without one, by their text.
func TestAppendDistinct(t *testing.T) {
	dl := &kgo.ErrDataLoss{Topic: "t"}
	other := *dl
	var errs []error
	for _, err := range []error{
		resetError(dl), resetError(dl), resetError(&other),
		errors.New("overlap"), errors.New("overlap"),
	} {
		errs = appendDistinct(errs, err)
	}
	if len(errs) != 3 {
		t.Errorf("kept %q, want one per notice and one overlap", errs)
	}
}

// The batch paths warn of a reset that does not go backward and carry on. A
// streaming Run with an uncommitted ledger fails on it instead (G19); the
// streaming warn-only case with an empty ledger is
// TestNoticeAtCursorWithNewRecordContinues.
func TestBatchWarnOnlyNoticeLogged(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	testenv.Produce(t, brokers, records(topic, 2)...)
	var handled atomic.Int64
	buf := &syncBuf{}
	// Start at the beginning; reset to the cursor.
	cfg := streamConfig(brokers, topic, testenv.Group(t), resetOpts(kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NewOffset().At(2)), noopRevoked())...)
	cfg.Ordering = ByPartition
	logTo(buf)(&cfg)
	cfg.Handler = func(context.Context, *kgo.Record) error {
		if handled.Add(1) == 2 {
			injectReset(c, 2)
		}
		return nil
	}
	stop := run(t, cfg)
	eventually(t, "the notice", func() bool { return len(buf.lines("lost records")) > 0 })
	if err := stop(); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	loggedOnce(t, buf, 0, 1)
}

// B2.

// capped is kversion.Stable with OffsetCommit at most max, or removed when max < 0.
func capped(max int16) *kversion.Versions {
	v := kversion.Stable()
	v.SetMaxKeyVersion(int16(kmsg.OffsetCommit), max)
	return v
}

// commitsAt records the versions of the OffsetCommit requests a broker gets.
func commitsAt(c *kfake.Cluster) func() []int16 {
	var mu sync.Mutex
	var seen []int16
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, r.GetVersion())
		return nil, nil, false
	})
	return func() []int16 { mu.Lock(); defer mu.Unlock(); return slices.Clone(seen) }
}

// startErr runs a Run that must not start and returns its error, with how many
// handler calls and OffsetCommit writes it made.
func startErr(t *testing.T, cfg Config, w *wire, handled *atomic.Int64) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := Run(ctx, cfg)
	if n := handled.Load(); n != 0 {
		t.Errorf("handler ran %d times, want 0", n)
	}
	if n := w.n.Load(); n != 0 {
		t.Errorf("%d OffsetCommit writes, want 0", n)
	}
	return err
}

func TestOffsetCommitV0CapRejected(t *testing.T) {
	paths := map[string]struct {
		ordering Ordering
		opts     []kgo.Opt
	}{
		"ByPartition streaming": {ordering: ByPartition},
		"ByPartition batch":     {ordering: ByPartition, opts: []kgo.Opt{noopRevoked()}},
		"ByKey streaming":       {ordering: ByKey},
		"ByKey batch":           {ordering: ByKey, opts: []kgo.Opt{kgo.Balancers(kgo.RangeBalancer())}},
	}
	for pname, path := range paths {
		for cname, cap := range map[string]int16{"capped at v0": 0, "key omitted": -1} {
			t.Run(pname+"/"+cname, func(t *testing.T) {
				brokers := testenv.Brokers(t)
				topic := testenv.Topic(t, brokers, 1)
				testenv.Produce(t, brokers, records(topic, 2)...)
				var handled atomic.Int64
				var w wire
				opts := append([]kgo.Opt{kgo.WithHooks(&w), kgo.MaxVersions(capped(cap))}, path.opts...)
				cfg := streamConfig(brokers, topic, testenv.Group(t), opts...)
				cfg.Ordering = path.ordering
				cfg.Handler = func(context.Context, *kgo.Record) error { handled.Add(1); return nil }
				err := startErr(t, cfg, &w, &handled)
				if err == nil || !strings.Contains(err.Error(), "OffsetCommit") || !strings.Contains(err.Error(), "kgo.MaxVersions") {
					t.Errorf("Run = %v, want a start error naming OffsetCommit and kgo.MaxVersions", err)
				}
			})
		}
	}
}

func TestOffsetCommitMinVersions(t *testing.T) {
	floor := func(v int16) *kversion.Versions {
		m := &kversion.Versions{}
		m.SetMaxKeyVersion(int16(kmsg.OffsetCommit), v)
		return m
	}
	other := &kversion.Versions{}
	other.SetMaxKeyVersion(int16(kmsg.Fetch), 4) // an unrelated minimum the caller keeps
	for name, tc := range map[string]struct {
		min  *kversion.Versions
		want string // start error; "" starts
		atLe int16  // the least OffsetCommit version the broker must see
	}{
		"default":                       {atLe: 1},
		"replaced without OffsetCommit": {min: other, want: "add OffsetCommit v1 to kgo.MinVersions"},
		"replaced with nil":             {min: (*kversion.Versions)(nil), want: "add OffsetCommit v1 to kgo.MinVersions"},
		"replaced with v0":              {min: floor(0), want: "add OffsetCommit v1 to kgo.MinVersions"},
		"replaced with v1":              {min: floor(1), atLe: 1},
		"stricter minimum is kept":      {min: floor(3), atLe: 3},
	} {
		t.Run(name, func(t *testing.T) {
			var brokers []string
			var topic string
			var seen func() []int16
			if tc.want == "" { // only a Run that starts needs the broker watched
				var c *kfake.Cluster
				c, brokers, topic = faults(t, 1)
				seen = commitsAt(c)
			} else {
				brokers = testenv.Brokers(t)
				topic = testenv.Topic(t, brokers, 1)
			}
			testenv.Produce(t, brokers, records(topic, 1)...)
			var handled atomic.Int64
			var w wire
			opts := []kgo.Opt{kgo.WithHooks(&w)}
			if name != "default" {
				opts = append(opts, kgo.MinVersions(tc.min))
			}
			group := testenv.Group(t)
			cfg := streamConfig(brokers, topic, group, opts...)
			cfg.Handler = func(context.Context, *kgo.Record) error { handled.Add(1); return nil }
			if tc.want != "" {
				if err := startErr(t, cfg, &w, &handled); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Run = %v, want %q", err, tc.want)
				}
				return
			}
			stop := run(t, cfg)
			eventually(t, "the commit", func() bool { return testenv.Committed(t, brokers, group, topic)[0] == 1 })
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			if len(seen()) == 0 {
				t.Fatal("no OffsetCommit seen")
			}
			for _, v := range seen() {
				if v < tc.atLe {
					t.Errorf("OffsetCommit v%d, want at least v%d", v, tc.atLe)
				}
			}
		})
	}
}

// A broker that offers OffsetCommit only at v0 gets no write, on every path.
func TestOffsetCommitBrokerFloor(t *testing.T) {
	for name, tc := range map[string]struct {
		ordering Ordering
		opts     []kgo.Opt
	}{
		"ByPartition streaming": {ordering: ByPartition},
		"ByPartition batch":     {ordering: ByPartition, opts: []kgo.Opt{noopRevoked()}},
		"ByKey streaming":       {ordering: ByKey},
		"ByKey batch":           {ordering: ByKey, opts: []kgo.Opt{kgo.Balancers(kgo.RangeBalancer())}},
	} {
		t.Run(name, func(t *testing.T) {
			c := kfakeOnly(t, kfake.MaxVersions(capped(0)))
			brokers := c.ListenAddrs()
			topic := testenv.Topic(t, brokers, 1)
			testenv.Produce(t, brokers, records(topic, 2)...)
			var w wire
			opts := append([]kgo.Opt{kgo.WithHooks(&w)}, tc.opts...)
			cfg := streamConfig(brokers, topic, testenv.Group(t), opts...)
			cfg.Ordering = tc.ordering
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			err := Run(ctx, cfg)
			if err == nil || ctx.Err() != nil {
				t.Fatalf("Run = %v (ctx %v), want it to stop on its own with an error", err, ctx.Err())
			}
			if !strings.Contains(err.Error(), "below the user defined min of 1") {
				t.Errorf("Run = %v, want kgo's version error", err)
			}
			if n := w.n.Load(); n != 0 {
				t.Errorf("%d OffsetCommit writes, want 0", n)
			}
		})
	}
}

// A response below v1 is no confirmation, and retrying it would repeat it.
func TestVerdictRejectsV0Response(t *testing.T) {
	c := claim{ev: CommitEvent{Topic: "t", Partition: 0}}
	resp := kmsg.NewPtrOffsetCommitResponse()
	resp.Version = 0
	rt := kmsg.NewOffsetCommitResponseTopic()
	rt.Topic = "t"
	rt.Partitions = append(rt.Partitions, kmsg.NewOffsetCommitResponseTopicPartition())
	resp.Topics = append(resp.Topics, rt)
	err := verdict(c, reply{resp: resp})
	if err == nil || transient(err, false) {
		t.Errorf("verdict = %v (transient %v), want a permanent error", err, err != nil && transient(err, false))
	}
	resp.Version = 1
	if err := verdict(c, reply{resp: resp}); err != nil {
		t.Errorf("verdict of a v1 code 0 = %v, want nil", err)
	}
}

// The batch paths stop only on a backward reset; a forward one is a gap.
func TestResetErrBackwardOnly(t *testing.T) {
	loss := func(consumed, reset int64) kgo.Fetches { return lossOf(0, consumed, reset) }
	for name, tc := range map[string]struct {
		f    kgo.Fetches
		stop bool
	}{
		"backward":      {loss(5, 3), true},
		"at the cursor": {loss(5, 5), false},
		"forward":       {loss(5, 9), false},
		"no error":      {fetchOf(0, []*kgo.Record{record(0, 0, "a0")}), false},
		"another error": {kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "t", Partitions: []kgo.FetchPartition{{Partition: 0, Err: kerr.OffsetOutOfRange}}}}}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			err := resetErr(tc.f)
			if (err != nil) != tc.stop {
				t.Errorf("resetErr = %v, want stop=%v", err, tc.stop)
			}
			if tc.stop && (!strings.Contains(err.Error(), "t/0") || !errors.Is(err, ErrLogReset)) {
				t.Errorf("error %q does not name t/0, or is no ErrLogReset", err)
			}
		})
	}
}
