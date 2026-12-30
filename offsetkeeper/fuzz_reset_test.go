// TestRandomReset runs randomized fault schedules of the whole engine: several
// partitions, up to two members joining, leaving and restarting, transactions,
// retention that never deletes a record at or above the checkpoint, clean
// stops only, no refused commit. Invariants: no commit on the wire passes a
// record that is owed and never settled; the runs that follow settle every such
// record; nothing sticks.
//
// Owed is what guarantee 1 protects under the AtEnd reset. A Run owes each record
// it polled until the partition is assigned again. From then on a polled record is
// owed if its handler ever started, since a pin is confirmed first, or if the
// checkpoint leads to it: there is none, and Run starts at the log's start, or it
// names a record at or below it, which this test's retention keeps. Any other may
// be skipped: Run was cancelled, or lost the partition, between the poll and the
// pin, and retention then passed a checkpoint that named no record.
//
// That excuse is no licence to commit such a checkpoint. Where the consumer streams,
// a commit that ends in a gap names the next record Run holds, in its window or
// beyond it. What it holds is read from Config.Progress while the record before the
// gap is still unsettled: the hook also fires for records of a paused partition,
// which kgo then drops. It is read when a handler starts and when it succeeds, and
// for every Run just before one joins or stops, since a partition that drains is in
// no snapshot; what was seen counts until the partition is assigned again. So a record
// received after the last look is missed, and the batch path, which fills no
// Progress, is not judged by this rule.
//
// OFFSETKEEPER_RANDOM_CUTS=1 runs the same schedules with the default start
// and reset policy and members' networks cut past the session timeout instead
// of the AtEnd reset; then every record produced is owed, polled before or not.
//
// It is skipped unless OFFSETKEEPER_RANDOM_N is set, so ordinary test runs
// never see it. A failure prints its seed, its first violation and the whole
// trace. The seed fixes the random numbers, but not the timing of the goroutines
// and the broker, which changes what the numbers are used for: a replay can get
// another workload and pass, so the trace is the evidence. To run one seed:
//
//	OFFSETKEEPER_RANDOM_N=1 OFFSETKEEPER_RANDOM_FROM=<seed> go test -race -run 'TestRandomReset$' ./offsetkeeper/
//
// The nightly workflow derives its seeds from the run id.

package offsetkeeper

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

type sfKey struct {
	p int32
	o int64
}

type sfPolled func(*kgo.Record)

func (f sfPolled) OnFetchRecordUnbuffered(r *kgo.Record, polled bool) {
	if polled {
		f(r)
	}
}

// sfLink is one member's network: while it is cut, its connections die and its
// dials are refused, so its session expires and it goes on as a zombie.
type sfLink struct {
	mu    sync.Mutex
	down  bool
	conns []net.Conn
}

func (l *sfLink) dial(ctx context.Context, network, host string) (net.Conn, error) {
	l.mu.Lock()
	down := l.down
	l.mu.Unlock()
	if down {
		return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
	}
	c, err := (&net.Dialer{}).DialContext(ctx, network, host)
	if err == nil {
		l.mu.Lock()
		l.conns = append(l.conns, c)
		l.mu.Unlock()
	}
	return c, err
}

func (l *sfLink) set(down bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.down = down
	if down {
		for _, c := range l.conns {
			_ = c.Close()
		}
		l.conns = nil
	}
}

// sfTrace is what one schedule did, and the first thing that went wrong: a later
// line can be the harmless end of the run. mu also guards the test's own books;
// the methods ending in L want it held.
type sfTrace struct {
	mu    sync.Mutex
	t0    time.Time
	lines []string
	first string
}

// newTrace prints its trace once t, and with it every Run, has ended in failure.
func newTrace(t *testing.T, seed int64) *sfTrace {
	l := &sfTrace{t0: time.Now()}
	t.Cleanup(func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.first != "" || t.Failed() {
			t.Errorf("seed %d: first violation: %s\n%s", seed, l.first, strings.Join(l.lines, "\n"))
		}
	})
	return l
}

func (l *sfTrace) noteL(f string, a ...any) {
	l.lines = append(l.lines, fmt.Sprintf("%5dms ", time.Since(l.t0).Milliseconds())+fmt.Sprintf(f, a...))
}

func (l *sfTrace) note(f string, a ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.noteL(f, a...)
}

// badL notes a violation and counts it in n.
func (l *sfTrace) badL(n *atomic.Int64, f string, a ...any) {
	n.Add(1)
	l.noteL(f, a...)
	if l.first == "" {
		l.first = l.lines[len(l.lines)-1]
	}
}

// sfCuts: OFFSETKEEPER_RANDOM_CUTS=1 cuts members' networks, under the default
// start and reset policy; then every record produced is owed, polled before or not.
var sfCuts = os.Getenv("OFFSETKEEPER_RANDOM_CUTS") == "1"

var sfTotal struct{ runs, commits, passed, short, lost, stuck, starts, deletes, polled, excused, cuts, eraLost, eraRevoked, runErr atomic.Int64 }

func TestRandomReset(t *testing.T) {
	from, _ := strconv.ParseInt(os.Getenv("OFFSETKEEPER_RANDOM_FROM"), 10, 64)
	n, _ := strconv.ParseInt(os.Getenv("OFFSETKEEPER_RANDOM_N"), 10, 64)
	if n == 0 {
		t.Skip("OFFSETKEEPER_RANDOM_N not set")
	}
	t.Run("all", func(t *testing.T) {
		for seed := from; seed < from+n; seed++ {
			m := staleModes[seed%3]
			t.Run(fmt.Sprintf("%s/%d", m.name, seed), func(t *testing.T) {
				t.Parallel()
				scanFuzz(t, seed, m.name == "by-partition-batch", m.set)
			})
		}
	})
	t.Logf("RESULT partitions lost %d, revoked %d, Run errors %d, cuts %d, seeds %d, member starts %d, records polled %d (%d not owed later), log deletions %d, commits %d: PASSED %d SHORT %d LOST %d STUCK %d", sfTotal.eraLost.Load(), sfTotal.eraRevoked.Load(), sfTotal.runErr.Load(), sfTotal.cuts.Load(), sfTotal.runs.Load(), sfTotal.starts.Load(), sfTotal.polled.Load(), sfTotal.excused.Load(), sfTotal.deletes.Load(), sfTotal.commits.Load(), sfTotal.passed.Load(), sfTotal.short.Load(), sfTotal.lost.Load(), sfTotal.stuck.Load())
}

func scanFuzz(t *testing.T, seed int64, batch bool, set func(*Config)) {
	sfTotal.runs.Add(1)
	rng := rand.New(rand.NewSource(seed))
	const parts = 3
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.BrokerConfigs(map[string]string{"group.min.session.timeout.ms": "500"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	brokers := c.ListenAddrs()
	topic := testenv.Topic(t, brokers, parts)
	group := testenv.Group(t)
	log := newTrace(t, seed)
	mu, note, noteL := &log.mu, log.note, log.noteL
	var (
		data    = map[int32][]int64{}
		polled  = map[sfKey]bool{}
		started = map[sfKey]bool{} // a handler ran for it
		owed    = map[sfKey]bool{} // see the top of this file
		settled = map[sfKey]bool{}
		next    = map[sfKey]int64{} // the record its Run was last seen to hold after this one
		final   atomic.Bool
	)
	if !sfCuts {
		// A member fetches a partition's checkpoint when it is assigned, before it reads
		// it. A Fault, since its When can ask kfake for the checkpoint; it may run
		// several times per request, always with the same result.
		c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetFetch}, Count: -1, Observe: true, When: func(r kmsg.Request) bool {
			for _, g := range r.(*kmsg.OffsetFetchRequest).Groups {
				if g.MemberID == nil { // retain asks too
					continue
				}
				var saved map[int32]kfake.GroupCommit
				if info := c.GroupInfo(group); info != nil {
					saved = info.Commits[topic]
				}
				mu.Lock()
				for _, t := range g.Topics {
					maps.DeleteFunc(next, func(k sfKey, _ int64) bool { return slices.Contains(t.Partitions, k.p) })
					for k := range polled {
						if !slices.Contains(t.Partitions, k.p) || settled[k] {
							continue
						}
						at, ok := saved[k.p]
						leads := !ok || at.Offset <= k.o && (polled[sfKey{k.p, at.Offset}] || slices.Contains(data[k.p], at.Offset))
						was := owed[k]
						owed[k] = started[k] || leads
						if was && !owed[k] {
							sfTotal.excused.Add(1)
							noteL("p%d/%d no longer owed: checkpoint %d, no handler started", k.p, k.o, at.Offset)
						}
					}
				}
				mu.Unlock()
			}
			return false
		}})
	}
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.OffsetCommitRequest)
		mu.Lock()
		defer mu.Unlock()
		sfTotal.commits.Add(1)
		for _, rt := range req.Topics {
			for _, p := range rt.Partitions {
				noteL("commit p%d -> %d (gen %d)", p.Partition, p.Offset, req.Generation)
				for k := range owed {
					if k.p == p.Partition && k.o < p.Offset && owed[k] && !settled[k] {
						log.badL(&sfTotal.passed, "PASSED p%d: commit %d over the unsettled %d", p.Partition, p.Offset, k.o)
					}
				}
				if o := next[sfKey{p.Partition, p.Offset - 1}]; !sfCuts && o > p.Offset {
					log.badL(&sfTotal.short, "SHORT p%d: commit %d names no record, and Run holds %d", p.Partition, p.Offset, o)
				}
			}
		}
		return nil, nil, false
	})
	opts := []kgo.Opt{kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.HeartbeatInterval(100 * time.Millisecond)}
	if sfCuts {
		opts = append(opts, kgo.SessionTimeout(700*time.Millisecond), kgo.RetryBackoffFn(func(int) time.Duration { return 30 * time.Millisecond }))
	} else {
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()), kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
	}
	base := streamConfig(brokers, topic, group, opts...)
	set(&base)
	base.MaxAttempts, base.Backoff = 1, 20*time.Millisecond
	if !batch {
		base.DrainTimeout = 400 * time.Millisecond
		if seed%2 == 0 {
			base.PartitionWindow = 1 + rng.Intn(4)
		}
	}
	slowSettle := time.Duration(rng.Intn(3)*15) * time.Millisecond
	base.Hooks.OnSettled = func(SettleEvent) { time.Sleep(slowSettle) }
	base.Hooks.OnDrain = func(e DrainEvent) {
		switch e.Reason {
		case DrainReasonLost:
			sfTotal.eraLost.Add(int64(len(e.Partitions)))
		case DrainReasonRevoked:
			sfTotal.eraRevoked.Add(int64(len(e.Partitions)))
		}
	}
	type live struct {
		id   int
		stop func() error
		link *sfLink
		over *atomic.Bool
		prog *Progress
	}
	id := 0
	var runs []live
	lookL := func(prog *Progress) { // what its Run holds now
		for _, pp := range prog.Snapshot() {
			if pp.FirstUnsettledOffset < 0 {
				continue
			}
			// Run receives the visible records in order, so it holds the first of them
			// from the unsettled one on. None of these is in a commit yet.
			var held []int64
			for k := range polled {
				if k.p == pp.Partition && k.o >= pp.FirstUnsettledOffset {
					held = append(held, k.o)
				}
			}
			slices.Sort(held)
			held = held[:min(len(held), pp.WindowRecords-pp.SettledPrefixRecords+pp.OverflowRecords)]
			for i, o := range held {
				next[sfKey{pp.Partition, o}] = 0
				if i+1 < len(held) {
					next[sfKey{pp.Partition, o}] = held[i+1]
				}
			}
		}
	}
	lookAll := func() {
		mu.Lock()
		defer mu.Unlock()
		for _, r := range runs {
			lookL(r.prog)
		}
	}
	launch := func() {
		lookAll()
		id++
		me := id
		sfTotal.starts.Add(1)
		cfg := base
		ctx, cancel := context.WithCancel(context.Background())
		link, over := new(sfLink), new(atomic.Bool)
		if !batch { // the batch path fills none
			cfg.Progress = new(Progress)
		}
		cfg.ClientOpts = append(slices.Clone(base.ClientOpts), kgo.Dialer(link.dial), kgo.WithHooks(sfPolled(func(r *kgo.Record) {
			if ctx.Err() != nil {
				return // the poll the cancel ended: Run admits none of it
			}
			mu.Lock()
			k := sfKey{r.Partition, r.Offset}
			owed[k] = true
			if !polled[k] {
				polled[k] = true
				sfTotal.polled.Add(1)
				noteL("run%d polled p%d/%d", me, r.Partition, r.Offset)
			}
			mu.Unlock()
		})))
		cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
			k := sfKey{r.Partition, r.Offset}
			mu.Lock()
			started[k], owed[k] = true, true
			lookL(cfg.Progress)
			mu.Unlock()
			h := rand.New(rand.NewSource(seed*100000 + int64(r.Partition)*1000 + r.Offset + int64(me)*7))
			if !final.Load() {
				d := time.Duration(0)
				switch v := h.Intn(10); {
				case v < 5:
				case v < 8:
					d = time.Duration(h.Intn(40)) * time.Millisecond
				default:
					d = time.Duration(100+h.Intn(400)) * time.Millisecond
				}
				select {
				case <-ctx.Done():
					if h.Intn(2) == 0 {
						return ctx.Err()
					}
					time.Sleep(time.Duration(h.Intn(80)) * time.Millisecond) // it settles while Run drains
				case <-time.After(d):
				}
				if !batch && h.Intn(6) == 0 {
					return Unavailable(errDown)
				}
			}
			mu.Lock()
			if !settled[k] {
				noteL("run%d settles p%d/%d", me, r.Partition, r.Offset)
				settled[k] = true
			}
			lookL(cfg.Progress)
			mu.Unlock()
			return nil
		}
		done := make(chan error, 1)
		go func() {
			err := Run(ctx, cfg)
			note("run%d ended: %v", me, err)
			over.Store(true)
			if err != nil {
				sfTotal.runErr.Add(1)
			}
			done <- err
		}()
		t.Cleanup(cancel)
		runs = append(runs, live{me, sync.OnceValue(func() error { cancel(); return <-done }), link, over, cfg.Progress})
		note("run%d starts", me)
	}
	halt := func(i int) {
		lookAll()
		r := runs[i]
		r.link.set(false)
		runs = slices.Delete(runs, i, i+1)
		note("run%d stopping", r.id)
		if err := r.stop(); err != nil {
			note("run%d stopped with %v", r.id, err)
		}
	}
	reap := func() { // a Run that ended by itself makes room
		runs = slices.DeleteFunc(runs, func(l live) bool { return l.over.Load() })
	}
	plain, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	tx, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.TransactionalID("tx-"+topic), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()
	bg, stopBg := context.WithTimeout(context.Background(), 60*time.Second)
	defer stopBg()
	batchOf := func(p int32, n int) []*kgo.Record {
		rs := make([]*kgo.Record, n)
		for i := range rs {
			rs[i] = &kgo.Record{Topic: topic, Partition: p, Key: fmt.Appendf(nil, "k%d", rng.Intn(3))}
		}
		return rs
	}
	// mu is never held over a broker call: kfake runs the control function, which
	// takes it, on its only loop.
	produce := func(p int32, n int) {
		rs := batchOf(p, n)
		if err := plain.ProduceSync(bg, rs...).FirstErr(); err != nil {
			t.Errorf("produce: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, r := range rs {
			data[p] = append(data[p], r.Offset)
			if sfCuts {
				owed[sfKey{p, r.Offset}] = true
			}
		}
		noteL("produced p%d %d..%d", p, rs[0].Offset, rs[n-1].Offset)
	}
	transact := func(p int32, n int, how kgo.TransactionEndTry) {
		rs := batchOf(p, n)
		if err := tx.BeginTransaction(); err != nil {
			t.Error(err)
			return
		}
		if err := tx.ProduceSync(bg, rs...).FirstErr(); err != nil {
			t.Errorf("tx produce: %v", err)
		}
		if err := tx.EndTransaction(bg, how); err != nil {
			t.Errorf("end tx: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if how == kgo.TryCommit {
			for _, r := range rs {
				data[p] = append(data[p], r.Offset)
				if sfCuts {
					owed[sfKey{p, r.Offset}] = true
				}
			}
		}
		noteL("tx p%d %d..%d commit=%v", p, rs[0].Offset, rs[n-1].Offset, bool(how))
	}
	adm := kadm.NewClient(plain)
	// Retention may pass the checkpoint only over offsets Run never receives: it
	// stops at the first data record at or above the checkpoint, so every record
	// the group has not committed is still in the log.
	retain := func(p int32) {
		ends, err := adm.ListEndOffsets(bg, topic)
		if err != nil {
			t.Error(err)
			return
		}
		cs, err := adm.FetchOffsets(bg, group)
		if err != nil {
			t.Error(err)
			return
		}
		at := int64(0)
		if o, ok := cs.Lookup(topic, p); ok && o.At > 0 {
			at = o.At
		}
		mu.Lock()
		to := ends[topic][p].Offset
		for _, o := range data[p] {
			if o >= at {
				to = min(to, o)
				break
			}
		}
		noteL("retention p%d to %d (checkpoint %d)", p, to, at)
		mu.Unlock()
		sfTotal.deletes.Add(1)
		if _, err := adm.DeleteRecords(bg, kadm.Offsets{topic: {p: {Topic: topic, Partition: p, At: to}}}); err != nil {
			t.Error(err)
		}
	}
	for p := range int32(parts) {
		produce(p, 1)
	}
	launch()
	steps, pace := 26, 70
	if sfCuts {
		steps, pace = 40, 160
	}
	for range steps {
		time.Sleep(time.Duration(5+rng.Intn(pace)) * time.Millisecond)
		p := int32(rng.Intn(parts))
		reap()
		if sfCuts && len(runs) > 0 && rng.Intn(4) == 0 {
			r := runs[rng.Intn(len(runs))]
			r.link.mu.Lock()
			down := !r.link.down
			r.link.mu.Unlock()
			r.link.set(down)
			note("run%d network down=%v", r.id, down)
			sfTotal.cuts.Add(1)
			continue
		}
		switch k := rng.Intn(100); {
		case k < 10:
			if len(runs) < 2 {
				launch()
			}
		case k < 22:
			if len(runs) > 0 {
				halt(rng.Intn(len(runs)))
			}
		case k < 30:
			if len(runs) == 0 {
				launch()
			}
		case k < 54:
			produce(p, 1+rng.Intn(4))
		case k < 78:
			how := kgo.TryAbort
			if rng.Intn(3) == 0 {
				how = kgo.TryCommit
			}
			transact(p, 1+rng.Intn(2), how)
		default:
			retain(p)
		}
	}
	reap()
	for len(runs) > 0 {
		halt(0)
	}
	for p := range int32(parts) {
		retain(p)
	}
	final.Store(true)
	launch()
	// A checkpoint out of range resets to the end, so keep producing until each
	// partition has handled a record of this phase.
	deadline := time.Now().Add(20 * time.Second)
	sent := map[int32]int64{}
	for p := range int32(parts) {
		sent[p] = -1
	}
	for {
		mu.Lock()
		left := 0
		for p := range int32(parts) {
			ok := false
			for _, o := range data[p] {
				if sent[p] >= 0 && o >= sent[p] && settled[sfKey{p, o}] {
					ok = true
				}
			}
			if !ok {
				left++
			}
		}
		mu.Unlock()
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			mu.Lock()
			log.badL(&sfTotal.stuck, "STUCK: %d partitions handled nothing in the final phase", left)
			mu.Unlock()
			break
		}
		for p := range int32(parts) {
			produce(p, 1)
			if sent[p] < 0 {
				mu.Lock()
				sent[p] = data[p][len(data[p])-1]
				mu.Unlock()
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	// A resumed partition can wait a whole FetchMaxWait for its next fetch, so
	// give the tail far more than that. Judge before the last Run stops: it would
	// have settled what it still polls.
	for end := time.Now().Add(6 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		var open []sfKey
		for k := range owed {
			if owed[k] && !settled[k] {
				open = append(open, k)
			}
		}
		late := time.Now().After(end)
		if late {
			for _, k := range open {
				log.badL(&sfTotal.lost, "LOST: p%d/%d, polled %v, never settled", k.p, k.o, polled[k])
			}
		}
		mu.Unlock()
		if late || len(open) == 0 {
			break
		}
	}
	halt(0)
}
