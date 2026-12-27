//go:build failover

package failover

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/internal/dlq"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Settings from the 2026-12-23 pass (.agents/work/p28-next/failover.report.md),
// where every run was green with hold 15s and settle 10s.
const (
	chaosRate    = 600 // records per second per variant
	chaosParts   = 12
	chaosPlan    = "kill,pause,stop" // faults, each aimed at the groups' coordinator
	chaosHold    = 15 * time.Second  // how long a killed or paused broker stays away
	chaosSettle  = 10 * time.Second  // between faults
	chaosMembers = 2                 // group members per variant
	chaosPoison  = 499               // every chaosPoison'th record is a poison record
)

// rec is one record of a variant's source topic.
type rec struct {
	p int32
	o int64
}

// variant is one consumer configuration under test, with everything its
// reconciliation needs. Not safe for concurrent use except through mu.
type variant struct {
	name, topic, dlq, group string
	ordering                offsetkeeper.Ordering
	window                  int // Config.PartitionWindow: nonzero streams ByPartition
	opts                    []kgo.Opt

	mu              sync.Mutex
	stream          bool             // a streaming Run: it must never return by itself
	unplanned       []string         // streaming Runs that returned without a cancellation
	acked           map[rec]int64    // source coordinate -> the record id acked there
	produceErr      int              // produce callbacks that failed
	started         map[rec]bool     // the handler was entered for the coordinate, at any attempt
	handled         map[rec]int      // settled successfully by the handler
	prefix          map[int32]int64  // contiguous offsets started from 0, per partition (ByPartition variants)
	checked         map[int32]int64  // furthest offset a successful commit hook covered
	pending         map[rec]bool     // a commit or sample covered the coordinate with no handler entered and no ack yet: reconciled once the producers stop
	violations      []string         // early commits and order breaks, from hooks and the observer
	overcommits     map[int32]string // partitions committed past the log end
	restarts        []string
	commits         int
	commitErrs      map[string]int
	lastCommit      time.Time
	maxGap          time.Duration
	gapAt           time.Time
	observerSamples int // polls where the broker-commit observer saw the group
	finalLag        int64
}

// groupOn returns a group name whose __consumer_offsets partition is want, so
// all groups share a coordinator and one fault hits all of them.
func groupOn(prefix string, want int32) string {
	for i := 0; ; i++ {
		g := prefix + strconv.Itoa(i)
		var h int32
		for _, c := range g {
			h = 31*h + int32(c)
		}
		if h < 0 {
			h = -h
		}
		if h%50 == want {
			return g
		}
	}
}

// member runs one member of a variant until ctx ends, restarting Run whenever
// it returns; every return is recorded.
func (v *variant) member(ctx context.Context, n int) {
	for ctx.Err() == nil {
		err := offsetkeeper.Run(ctx, offsetkeeper.Config{
			Brokers: brokers, Group: v.group, Topics: []string{v.topic}, DLQTopic: v.dlq,
			MaxAttempts: 2, Backoff: 10 * time.Millisecond, Ordering: v.ordering, PartitionWindow: v.window, ClientOpts: v.opts,
			Logger: slog.New(slog.DiscardHandler),
			Handler: func(ctx context.Context, r *kgo.Record) error {
				time.Sleep(2 * time.Millisecond) // stand-in for handler work
				k := rec{r.Partition, r.Offset}
				id, _ := strconv.ParseInt(string(r.Value), 10, 64)
				v.mu.Lock()
				defer v.mu.Unlock()
				// Handler entry is the settlement floor the commit oracles use:
				// a commit may never cover a coordinate no handler was entered
				// for. Hook arrival is not that floor: a settle is published
				// before its hooks run, so a commit hook or a broker-commit
				// sample can observe a settled record before its OnSettled hook
				// fires, which would be a false violation (the kfake oracle in
				// test/oracle pins the settlement-level oracles).
				v.started[k] = true
				if v.ordering != offsetkeeper.ByKey {
					// Per-partition order: a record is entered only after every
					// lower offset of its partition was entered at least once.
					// The prefix tracks the contiguous offsets started from 0;
					// a redelivery re-enters an offset already inside it.
					for v.started[rec{r.Partition, v.prefix[r.Partition]}] {
						v.prefix[r.Partition]++
					}
					if v.prefix[r.Partition] <= r.Offset {
						v.violations = append(v.violations, fmt.Sprintf("handler entered %d/%d: a lower offset of the partition was never started (contiguous prefix %d)", r.Partition, r.Offset, v.prefix[r.Partition]))
					}
				}
				if id%chaosPoison == 0 {
					// A poison record is settled only once its DLQ record is acked;
					// the DLQ payload reconciliation in countDLQ is the
					// settlement-level oracle for it.
					return offsetkeeper.Permanent(fmt.Errorf("poison %d", id))
				}
				v.handled[k]++
				return nil
			},
			Hooks: offsetkeeper.Hooks{
				OnCommit: func(e offsetkeeper.CommitEvent) {
					v.mu.Lock()
					defer v.mu.Unlock()
					if e.Err != nil {
						v.commitErrs[short(e.Err)]++
						return
					}
					v.commits++
					now := time.Now()
					if !v.lastCommit.IsZero() && now.Sub(v.lastCommit) > v.maxGap {
						v.maxGap, v.gapAt = now.Sub(v.lastCommit), v.lastCommit
					}
					v.lastCommit = now
					for o := v.checked[e.Partition]; o < e.Offset; o++ {
						k := rec{e.Partition, o}
						if v.started[k] {
							continue
						}
						if _, acked := v.acked[k]; acked {
							v.violations = append(v.violations, fmt.Sprintf("commit %d/%d covers %d, which no handler ever started", e.Partition, e.Offset, o))
						} else {
							// The produce ack may still be in flight: recorded at
							// observation time and reconciled once it cannot be.
							v.pending[k] = true
						}
					}
					v.checked[e.Partition] = max(v.checked[e.Partition], e.Offset)
				},
			},
		})
		if ctx.Err() != nil {
			logf("%s member %d stopped: %v", v.name, n, err)
			return
		}
		logf("%s member %d: Run RETURNED: %v", v.name, n, err)
		v.mu.Lock()
		v.restarts = append(v.restarts, fmt.Sprintf("%.1fs %s", time.Since(t0).Seconds(), short(err)))
		if v.stream {
			// A streaming Run ends only on a cancellation: a broker fault must
			// not stop it, so a return of its own is a failure, recorded here
			// and failed at the end (the restart would hide it). A fault over
			// 30s with a dead letter still pending in the DLQ would fail this
			// check correctly: the pending dead letter can stop Run.
			v.unplanned = append(v.unplanned, fmt.Sprintf("%.1fs %s", time.Since(t0).Seconds(), short(err)))
		}
		v.mu.Unlock()
		time.Sleep(time.Second)
	}
}

// watchCommits polls the group's actual committed offsets and checks them
// against the handler-entry floor: a commit the broker applied must not cover
// an acked record no handler was ever entered for. A coordinate covered with
// no handler entered and no ack yet is recorded and reconciled once the
// producers stop (see TestChaosFailover). This also catches a commit
// whose hook reply timed out but that the broker applied anyway, which the
// OnCommit hooks, seeing no reply at all when a commit times out, cannot.
// Sampling is at 500ms: the observer sees the committed offsets as the broker
// reports them between polls, so it can miss a commit that was applied and
// superseded within one interval. The kfake oracle in test/oracle captures the
// commit sends and the DLQ acks independently for a stronger, deterministic
// oracle.
func (v *variant) watchCommits(ctx context.Context, adm *kadm.Client) {
	last := map[int32]int64{}
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		<-tick.C
		cs, err := adm.FetchOffsetsForTopics(ctx, v.group, v.topic)
		if err != nil || cs.Error() != nil {
			continue // the cluster may be faulted; the next tick retries
		}
		v.mu.Lock()
		v.observerSamples++
		cs.Each(func(or kadm.OffsetResponse) {
			if or.Topic != v.topic {
				return
			}
			prev := last[or.Partition]
			for off := prev; off < or.At; off++ {
				k := rec{p: or.Partition, o: off}
				if v.started[k] {
					continue
				}
				if _, ok := v.acked[k]; ok {
					v.violations = append(v.violations, fmt.Sprintf("broker commit %d/%d observed at %.1fs covers %d, which no handler ever started", or.Partition, or.At, time.Since(t0).Seconds(), off))
				} else {
					v.pending[k] = true // the ack may still be in flight; reconciled once the producers stop
				}
			}
			last[or.Partition] = or.At
		})
		v.mu.Unlock()
	}
}

// produce writes rate records per second to the variant's topic until ctx
// ends; every acked record lands in v.acked.
func (v *variant) produce(ctx context.Context, cl *kgo.Client, rate int) {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	var id int64
	var wg sync.WaitGroup
	for ctx.Err() == nil {
		<-tick.C
		for range max(1, rate/50) {
			id++
			n := id
			wg.Add(1)
			cl.Produce(context.Background(), &kgo.Record{Topic: v.topic, Key: []byte("k" + strconv.FormatInt(n%300, 10)), Value: []byte(strconv.FormatInt(n, 10))}, func(r *kgo.Record, err error) {
				defer wg.Done()
				v.mu.Lock()
				defer v.mu.Unlock()
				if err != nil {
					v.produceErr++
					return
				}
				v.acked[rec{r.Partition, r.Offset}] = n
			})
		}
	}
	wg.Wait()
}

// countDLQ reads the variant's DLQ topic and reconciles every record against
// the source: its partition and offset headers must name a coordinate this
// variant acked, and the payload must be the very value acked at that
// coordinate, so a swapped or foreign pair of poison values fails. The
// partition header is parsed with width 32: a value that does not fit an int32
// is malformed, not a partition. Every acked poison record must be in the DLQ
// at least once: the groups drained to lag 0, and a commit may not cover a
// poison record before its DLQ ack.
func countDLQ(t *testing.T, adm *kadm.Client, v *variant) map[rec]int {
	t.Helper()
	counts := map[rec]int{}
	bad := map[string]int{}
	dctx, dc := context.WithTimeout(context.Background(), 60*time.Second)
	defer dc()
	ends, err := adm.ListEndOffsets(dctx, v.dlq)
	if err != nil {
		t.Fatalf("ListEndOffsets(%s) = %v", v.dlq, err)
	}
	var want int64
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err != nil || o.Offset < 0 {
			bad["end offset of DLQ partition "+strconv.Itoa(int(o.Partition))]++
			return
		}
		want += o.Offset
	})
	if len(bad) > 0 {
		t.Fatalf("ListEndOffsets(%s): %d partitions with an error or a negative offset", v.dlq, len(bad))
	}
	dcl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(v.dlq))
	if err != nil {
		t.Fatalf("kgo.NewClient for the DLQ = %v", err)
	}
	defer dcl.Close()
	v.mu.Lock()
	acked := make(map[rec]int64, len(v.acked))
	for k, n := range v.acked {
		acked[k] = n
	}
	v.mu.Unlock()
	// Read until the topic goes quiet twice: every record the log holds is
	// attributed, and the read is exact against the end offsets above.
	var n int64
	quiet := 0
	for dctx.Err() == nil && quiet < 2 {
		got := int64(0)
		dcl.PollFetches(dctx).EachRecord(func(r *kgo.Record) {
			got++
			n++
			var (
				k        rec
				topic    string
				okP, okO bool
			)
			for _, h := range r.Headers {
				switch h.Key {
				case dlq.HeaderSourceTopic:
					topic = string(h.Value)
				case dlq.HeaderSourcePartition:
					if x, err := strconv.ParseInt(string(h.Value), 10, 32); err == nil && x >= 0 {
						k.p, okP = int32(x), true
					}
				case dlq.HeaderSourceOffset:
					if x, err := strconv.ParseInt(string(h.Value), 10, 64); err == nil && x >= 0 {
						k.o, okO = x, true
					}
				}
			}
			switch {
			case topic != v.topic || !okP || !okO:
				bad["missing, malformed, wrong-topic or invalid source headers"]++
			case acked[k] == 0:
				bad[fmt.Sprintf("source %d/%d was never acked", k.p, k.o)]++
			default:
				id := acked[k]
				if pid, perr := strconv.ParseInt(string(r.Value), 10, 64); perr != nil || pid != id {
					bad[fmt.Sprintf("payload %q at source %d/%d is not the value %d acked there", r.Value, k.p, k.o, id)]++
				} else if id%chaosPoison != 0 {
					bad[fmt.Sprintf("source %d/%d (id %d) is not a poison record", k.p, k.o, id)]++
				} else {
					counts[k]++
				}
			}
		})
		if got == 0 {
			quiet++
		} else {
			quiet = 0
		}
	}
	if n < want {
		t.Errorf("DLQ %s: read %d of %d records (incomplete)", v.dlq, n, want)
	}
	for _, what := range sortedKeys(bad) {
		t.Errorf("DLQ %s: %dx %s", v.dlq, bad[what], what)
	}
	// Every acked poison record must have reached the DLQ.
	var missing int
	for k, id := range acked {
		if id%chaosPoison == 0 && counts[k] == 0 {
			missing++
			if missing <= 5 {
				t.Errorf("DLQ %s: poison record %d at source %d/%d never reached the DLQ", v.dlq, id, k.p, k.o)
			}
		}
	}
	if missing > 5 {
		t.Errorf("DLQ %s: %d poison records never reached the DLQ", v.dlq, missing)
	}
	return counts
}

// sortedKeys returns the keys of m sorted, for deterministic reporting.
func sortedKeys(m map[string]int) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// dumpDiagnostics writes the process goroutine stacks (once) and the group's
// broker-side state to the test log, for a variant that failed to drain.
func dumpDiagnostics(dumped *bool, adm *kadm.Client, ctx context.Context, v *variant) {
	if !*dumped {
		*dumped = true
		buf := make([]byte, 8<<20)
		n := runtime.Stack(buf, true)
		fmt.Printf("\n=== goroutine dump (%s failed to drain) ===\n%s\n", v.name, buf[:n])
	}
	dctx, dc := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer dc()
	if ds, err := adm.DescribeGroups(dctx, v.group); err == nil {
		for _, g := range ds {
			fmt.Printf("=== group %s: state=%s coordinator=node%d err=%v members=%d\n", g.Group, g.State, g.Coordinator.NodeID, g.Err, len(g.Members))
			for _, m := range g.Members {
				fmt.Printf("    member %s client=%s host=%s\n", m.MemberID, m.ClientID, m.ClientHost)
			}
		}
	} else {
		fmt.Printf("=== group %s: DescribeGroups failed: %v\n", v.group, err)
	}
	if cs, err := adm.FetchOffsetsForTopics(dctx, v.group, v.topic); err == nil {
		cs.Each(func(o kadm.OffsetResponse) {
			if o.Topic == v.topic {
				fmt.Printf("    committed %s/%d = %d\n", o.Topic, o.Partition, o.At)
			}
		})
	}
}

// readLag returns the group's lag to zero for v and notes any partition
// committed past the log end in v.overcommits. ok is false while the cluster
// does not answer, a partition carries an end error, or the end offsets do not
// cover every partition of the topic: with no produced data all ends are zero
// and an empty reconciliation must not pass as a clean drain.
func readLag(ctx context.Context, adm *kadm.Client, v *variant) (lag int64, ok bool) {
	ends, e1 := adm.ListEndOffsets(ctx, v.topic)
	cs, e2 := adm.FetchOffsetsForTopics(ctx, v.group, v.topic)
	if e1 != nil || e2 != nil || ends.Error() != nil || cs.Error() != nil {
		return 0, false
	}
	lag, ok, n := 0, true, 0
	ends.Each(func(o kadm.ListedOffset) {
		n++
		if o.Err != nil || o.Offset < 0 {
			ok = false // no end offset for the partition: retry
			return
		}
		c, found := cs.Lookup(v.topic, o.Partition)
		if !found {
			ok = false
			return
		}
		at := max(c.At, 0)
		if at > o.Offset {
			if _, seen := v.overcommits[o.Partition]; !seen {
				v.overcommits[o.Partition] = fmt.Sprintf("partition %d: committed %d > log end %d", o.Partition, at, o.Offset)
			}
			ok = false
			return
		}
		lag += o.Offset - at
	})
	if n != chaosParts {
		ok = false // the topic does not hold every partition: retry
	}
	return lag, ok
}

// verifyProtocol checks that each group runs the broker-side protocol its
// variant promises. The broker lists a KIP-848 group under group type
// "consumer" and a classic group under "classic" (kadm's sharded DescribeGroups
// does not answer for KIP-848 groups, so the type listing is the check there);
// the classic variants additionally describe as cooperative-sticky. A silent
// downgrade to another protocol would void the variant, so the run fails
// instead of measuring the wrong path.
func verifyProtocol(t *testing.T, adm *kadm.Client, v *variant, want848 bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	types := "classic"
	if want848 {
		types = "consumer"
	}
	for time.Now().Before(deadline) {
		if ls, err := adm.ListGroupsByType(context.Background(), []string{types}); err == nil {
			if g, ok := ls[v.group]; ok {
				if want848 {
					logf("%s: group listed as KIP-848 (broker type consumer), state %s", v.name, g.State)
					return
				}
				if ds, err := adm.DescribeGroups(context.Background(), v.group); err == nil && ds[v.group].Err == nil {
					got := ds[v.group].Protocol
					if got != "cooperative-sticky" {
						t.Errorf("%s: the group runs protocol %q on the broker, want cooperative-sticky", v.name, got)
						return
					}
					logf("%s: group protocol %q on the classic protocol", v.name, got)
					return
				}
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Errorf("%s: the group never appeared under broker group type %q within 60s", v.name, types)
}

// TestChaosFailover faults the brokers of a replicated cluster under load and
// reconciles every acked record. It fails on any lost record, any commit that
// covers a record no handler was entered for (from the hooks or from the
// broker-commit observer), any partition-order break, any partition committed
// past the log end, any streaming Run that returned by itself (only a
// cancellation ends one), any variant that does not drain to final lag 0
// (re-read after every member has exited), or any variant whose run was
// vacuous: no acked records, no successful observer sample, or no
// dead-lettered poison record. The entry check is a sampled first-entry check: it samples commits
// at the hooks and every 500ms, so a commit applied and superseded between
// samples can be missed, and it establishes neither settlement (the loss and
// DLQ reconciliation does that) nor the order of redeliveries.
// Duplicates are reported, not failed: the contract is
// at-least-once.
func TestChaosFailover(t *testing.T) {
	if err := ensureCluster(); err != nil {
		t.Fatalf("the chaos cluster did not start: %v", err)
	}
	t0 = time.Now()
	run := strconv.FormatInt(time.Now().Unix()%100000, 10) + "p" + strconv.Itoa(os.Getpid())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordDeliveryTimeout(90*time.Second))
	if err != nil {
		t.Fatalf("kgo.NewClient = %v", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	// A no-op partition callback keeps a Run on the batch path (the library
	// treats a caller callback as ineligible for streaming) while the default
	// cooperative-sticky balancer keeps the group on the classic protocol: the
	// path the rebalance-loop bug lived on, which the weekly run must keep
	// covering next to the streaming variants.
	vs := []*variant{
		{name: "ByPartition-stream", ordering: offsetkeeper.ByPartition, window: 1000, stream: true},
		{name: "ByKey-stream", ordering: offsetkeeper.ByKey, stream: true},
		{name: "ByPartition-848", ordering: offsetkeeper.ByPartition, opts: []kgo.Opt{kgo.ServerSideBalancer()}},
		{name: "ByPartition-batch", ordering: offsetkeeper.ByPartition, opts: []kgo.Opt{kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {})}},
	}
	var members, producers, watchers sync.WaitGroup
	pctx, pstop := context.WithCancel(ctx)
	for i, v := range vs {
		v.topic, v.dlq = fmt.Sprintf("chaos-%s-%d", run, i), fmt.Sprintf("chaos-%s-%d.dlq", run, i)
		v.group = groupOn(fmt.Sprintf("chaos-%s-%d-", run, i), 7)
		v.acked, v.started, v.handled, v.prefix = map[rec]int64{}, map[rec]bool{}, map[rec]int{}, map[int32]int64{}
		v.checked, v.commitErrs, v.overcommits = map[int32]int64{}, map[string]int{}, map[int32]string{}
		v.pending = map[rec]bool{}
		for _, tp := range []string{v.topic, v.dlq} {
			if _, err := adm.CreateTopic(ctx, chaosParts, 3, nil, tp); err != nil {
				t.Fatalf("CreateTopic %s = %v", tp, err)
			}
		}
		for n := range chaosMembers {
			members.Go(func() { v.member(ctx, n) })
		}
		producers.Go(func() { v.produce(pctx, cl, chaosRate) })
		watchers.Go(func() { v.watchCommits(ctx, adm) })
	}
	time.Sleep(chaosSettle)
	for _, v := range vs {
		verifyProtocol(t, adm, v, v.name == "ByPartition-848")
	}
	coordinator := func() int {
		for {
			ds, err := adm.DescribeGroups(ctx, vs[0].group)
			if err == nil && ds[vs[0].group].Err == nil && ds[vs[0].group].Coordinator.NodeID > 0 {
				return int(ds[vs[0].group].Coordinator.NodeID)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	for _, f := range strings.Split(chaosPlan, ",") {
		// Fault this run's container by name: the name carries the run id, so
		// it can only ever name a container this run created.
		target := broker(coordinator())
		logf("CHAOS %s coordinator %s", f, target)
		// Every operation is judged on its own, and the intended state
		// transition is verified: a failed kill followed by a successful
		// start must not pass as if the fault had happened.
		switch f {
		case "kill":
			if err := docker("kill", "-s", "KILL", target); err != nil {
				t.Errorf("fault %s: kill %s: %v", f, target, err)
			}
			if !waitForState(target, false, false) {
				t.Errorf("fault %s: %s did not stop after kill", f, target)
			}
			time.Sleep(chaosHold)
			if err := docker("start", target); err != nil {
				t.Errorf("fault %s: start %s: %v", f, target, err)
			}
			if !waitForState(target, true, false) {
				t.Errorf("fault %s: %s did not run after start", f, target)
			}
		case "pause":
			if err := docker("pause", target); err != nil {
				t.Errorf("fault %s: pause %s: %v", f, target, err)
			}
			if !waitForState(target, true, true) {
				t.Errorf("fault %s: %s did not pause", f, target)
			}
			time.Sleep(chaosHold)
			if err := docker("unpause", target); err != nil {
				t.Errorf("fault %s: unpause %s: %v", f, target, err)
			}
			if !waitForState(target, true, false) {
				t.Errorf("fault %s: %s did not unpause", f, target)
			}
		case "stop":
			if err := docker("stop", "-t", "30", target); err != nil {
				t.Errorf("fault %s: stop %s: %v", f, target, err)
			}
			if !waitForState(target, false, false) {
				t.Errorf("fault %s: %s did not stop", f, target)
			}
			time.Sleep(5 * time.Second)
			if err := docker("start", target); err != nil {
				t.Errorf("fault %s: start %s: %v", f, target, err)
			}
			if !waitForState(target, true, false) {
				t.Errorf("fault %s: %s did not run after start", f, target)
			}
		default:
			t.Errorf("unknown fault %q", f)
			continue
		}
		time.Sleep(chaosSettle)
	}
	pstop()
	producers.Wait()
	logf("producers done")
	var dumpedGoroutines bool
	for _, v := range vs {
		v.finalLag = -1
		// A fresh window per variant: one variant that fails to drain must not
		// consume the deadline and leave the others reporting a misleading -1.
		deadline := time.Now().Add(150 * time.Second)
		for time.Now().Before(deadline) {
			if lag, ok := readLag(ctx, adm, v); ok {
				v.finalLag = lag
				if lag == 0 {
					break
				}
			}
			time.Sleep(time.Second)
		}
		logf("%s final lag %d", v.name, v.finalLag)
		if v.finalLag != 0 || len(v.overcommits) > 0 {
			dumpDiagnostics(&dumpedGoroutines, adm, ctx, v)
		}
	}
	cancel()
	members.Wait()
	watchers.Wait()
	// Reconcile the coordinates a commit or sample covered with no handler
	// entered and no ack yet: the producers have stopped, so one acked by now
	// was covered by a commit before any handler started for it, and one never
	// acked was a produce error, not a commit issue.
	for _, v := range vs {
		v.mu.Lock()
		for k := range v.pending {
			if _, acked := v.acked[k]; acked {
				v.violations = append(v.violations, fmt.Sprintf("commit covered %d/%d before any handler started for it; its produce ack landed later", k.p, k.o))
			}
		}
		v.mu.Unlock()
	}
	// Re-read every partition after every member has exited: a late rewind or a
	// commit landing after the drain loop must not pass as lag 0.
	rctx, rcancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer rcancel()
	for _, v := range vs {
		lag, ok := readLag(rctx, adm, v)
		switch {
		case !ok:
			t.Errorf("%s: the re-read after every member exited did not answer for all %d partitions", v.name, chaosParts)
		case lag != 0:
			t.Errorf("%s: lag after every member exited = %d, want 0 (a late rewind must not pass)", v.name, lag)
		}
	}
	for _, v := range vs {
		dlqCounts := countDLQ(t, adm, v)
		lost, dup, dlqDup := 0, 0, 0
		v.mu.Lock()
		for k := range v.acked {
			if v.handled[k] == 0 && dlqCounts[k] == 0 {
				lost++
			}
		}
		for _, n := range v.handled {
			dup += n - 1
		}
		for _, n := range dlqCounts {
			dlqDup += n - 1
		}
		acked, started, samples := len(v.acked), len(v.started), v.observerSamples
		v.mu.Unlock()
		fmt.Printf("\n== %s acked=%d produce-errors=%d lost=%d duplicates=%d dlq=%d dlq-duplicates=%d commits=%d longest-commit-gap=%s (from %.1fs) Run-returned=%d violations=%d final-lag=%d observer-samples=%d\n",
			v.name, acked, v.produceErr, lost, dup, len(dlqCounts), dlqDup, v.commits, v.maxGap.Round(100*time.Millisecond), v.gapAt.Sub(t0).Seconds(), len(v.restarts), len(v.violations), v.finalLag, samples)
		for _, r := range v.restarts {
			fmt.Println("   returned:", r)
		}
		var es []string
		for e, n := range v.commitErrs {
			es = append(es, fmt.Sprintf("%dx %s", n, e))
		}
		sort.Strings(es)
		for _, e := range es {
			fmt.Println("   OnCommit err:", e)
		}
		for _, x := range v.violations[:min(5, len(v.violations))] {
			fmt.Println("   VIOLATION:", x)
		}
		// A vacuous run proves nothing: require real production, a successful
		// broker-commit observation, and poison actually dead-lettered.
		if acked == 0 {
			t.Errorf("%s: no record was acked: the run produced nothing to reconcile", v.name)
		}
		if started == 0 {
			t.Errorf("%s: no handler was ever entered", v.name)
		}
		if samples == 0 {
			t.Errorf("%s: the broker-commit observer never saw the group's offsets", v.name)
		}
		if len(dlqCounts) == 0 {
			t.Errorf("%s: no poison record was dead-lettered", v.name)
		}
		if lost > 0 {
			t.Errorf("%s: lost %d acked records", v.name, lost)
		}
		if len(v.violations) > 0 {
			t.Errorf("%s: %d commit or order violations (first: %s)", v.name, len(v.violations), v.violations[0])
		}
		if len(v.unplanned) > 0 {
			t.Errorf("%s: a streaming Run returned by itself %d time(s) (first: %s): an outage must not stop it; only a cancellation ends a streaming Run", v.name, len(v.unplanned), v.unplanned[0])
		}
		if v.finalLag != 0 {
			t.Errorf("%s: final lag = %d, want 0", v.name, v.finalLag)
		}
		if len(v.overcommits) > 0 {
			var first string
			for _, d := range v.overcommits {
				first = d
				break
			}
			t.Errorf("%s: %d partitions committed past the log end (%s)", v.name, len(v.overcommits), first)
		}
	}
}
