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
	opts                    []kgo.Opt

	mu          sync.Mutex
	acked       map[rec]int64
	produceErr  int
	handled     map[rec]int
	dlqSettled  map[rec]int       // settled by an acked DLQ record, not by the handler
	settledAt   map[rec]time.Time // settlement timeline for the commit observer
	checked     map[int32]int64   // furthest offset a successful commit hook covered
	violations  []string          // early commits, from hooks and the observer
	overcommits map[int32]string  // partitions committed past the log end
	restarts    []string
	commits     int
	commitErrs  map[string]int
	lastCommit  time.Time
	maxGap      time.Duration
	gapAt       time.Time
	finalLag    int64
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
			MaxAttempts: 2, Backoff: 10 * time.Millisecond, Ordering: v.ordering, ClientOpts: v.opts,
			Logger: slog.New(slog.DiscardHandler),
			Handler: func(ctx context.Context, r *kgo.Record) error {
				time.Sleep(2 * time.Millisecond) // stand-in for handler work
				k := rec{r.Partition, r.Offset}
				id, _ := strconv.ParseInt(string(r.Value), 10, 64)
				v.mu.Lock()
				defer v.mu.Unlock()
				if id%499 == 0 {
					// Handler entry is not settlement: a poison record counts
					// as settled only once its DLQ record is acked (OnSettled
					// below), so a commit covering it before that ack is a
					// violation.
					return offsetkeeper.Permanent(fmt.Errorf("poison %d", id))
				}
				v.handled[k]++
				return nil
			},
			Hooks: offsetkeeper.Hooks{
				OnSettled: func(e offsetkeeper.SettleEvent) {
					v.mu.Lock()
					defer v.mu.Unlock()
					k := rec{e.Partition, e.Offset}
					if e.DeadLettered {
						v.dlqSettled[k]++
					}
					if _, ok := v.settledAt[k]; !ok {
						v.settledAt[k] = time.Now()
					}
				},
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
						if v.handled[k] == 0 && v.dlqSettled[k] == 0 {
							v.violations = append(v.violations, fmt.Sprintf("commit %d/%d covers unsettled %d", e.Partition, e.Offset, o))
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
		v.mu.Unlock()
		time.Sleep(time.Second)
	}
}

// watchCommits polls the group's actual committed offsets and checks them
// against the settlement timeline: a commit the broker applied must not cover a
// record that was still unsettled when the observer saw it. This also catches a
// commit whose hook reply timed out but that the broker applied anyway. The
// observer is independent of the OnCommit hooks, which see no reply at all when
// a commit times out.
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
		now := time.Now()
		v.mu.Lock()
		cs.Each(func(or kadm.OffsetResponse) {
			if or.Topic != v.topic {
				return
			}
			prev := last[or.Partition]
			for off := prev; off < or.At; off++ {
				k := rec{p: or.Partition, o: off}
				if _, ok := v.acked[k]; !ok {
					continue // never acked: a produce error, not a commit issue
				}
				if st, ok := v.settledAt[k]; !ok {
					v.violations = append(v.violations, fmt.Sprintf("broker commit %d/%d observed at %.1fs covers unsettled %d", or.Partition, or.At, now.Sub(t0).Seconds(), off))
				} else if st.After(now) {
					v.violations = append(v.violations, fmt.Sprintf("broker commit %d/%d observed at %.1fs covers %d, settled after the observation", or.Partition, or.At, now.Sub(t0).Seconds(), off))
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

// countDLQ reads the variant's DLQ topic and counts records per source record.
// An incomplete read, or a record whose source identity headers are missing,
// malformed, wrong-topic or invalid, fails the test: a partial or
// unattributable DLQ makes the loss verdict meaningless.
func countDLQ(t *testing.T, adm *kadm.Client, dlqTopic, sourceTopic string) map[rec]int {
	t.Helper()
	counts := map[rec]int{}
	dctx, dc := context.WithTimeout(context.Background(), 20*time.Second)
	defer dc()
	ends, err := adm.ListEndOffsets(dctx, dlqTopic)
	if err != nil {
		t.Fatalf("ListEndOffsets(%s) = %v", dlqTopic, err)
	}
	var want int64
	ends.Each(func(o kadm.ListedOffset) { want += o.Offset })
	dcl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlqTopic))
	if err != nil {
		t.Fatalf("kgo.NewClient for the DLQ = %v", err)
	}
	defer dcl.Close()
	var n, malformed int64
	for n < want {
		if dctx.Err() != nil {
			break
		}
		dcl.PollFetches(dctx).EachRecord(func(r *kgo.Record) {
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
					if x, err := strconv.Atoi(string(h.Value)); err == nil && x >= 0 {
						k.p, okP = int32(x), true
					}
				case dlq.HeaderSourceOffset:
					if x, err := strconv.ParseInt(string(h.Value), 10, 64); err == nil && x >= 0 {
						k.o, okO = x, true
					}
				}
			}
			if topic != sourceTopic || !okP || !okO {
				malformed++
				return
			}
			counts[k]++
		})
	}
	if n < want {
		t.Errorf("DLQ %s: read %d of %d records (incomplete)", dlqTopic, n, want)
	}
	if malformed > 0 {
		t.Errorf("DLQ %s: %d records with missing, malformed, wrong-topic or invalid source headers", dlqTopic, malformed)
	}
	return counts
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

// TestChaosFailover faults the brokers of a replicated cluster under load and
// reconciles every acked record. It fails on any lost record, any commit that
// covers an unsettled record (from the hooks or from the broker-commit
// observer), any partition committed past the log end, or any variant that
// does not drain to final lag 0. Duplicates are reported, not failed: the
// contract is at-least-once.
func TestChaosFailover(t *testing.T) {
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
	vs := []*variant{
		{name: "ByPartition", ordering: offsetkeeper.ByPartition},
		{name: "ByKey-stream", ordering: offsetkeeper.ByKey},
		{name: "ByPartition-848", ordering: offsetkeeper.ByPartition, opts: []kgo.Opt{kgo.ServerSideBalancer()}},
	}
	var members, producers, watchers sync.WaitGroup
	pctx, pstop := context.WithCancel(ctx)
	for i, v := range vs {
		v.topic, v.dlq = fmt.Sprintf("chaos-%s-%d", run, i), fmt.Sprintf("chaos-%s-%d.dlq", run, i)
		v.group = groupOn(fmt.Sprintf("chaos-%s-%d-", run, i), 7)
		v.acked, v.handled, v.dlqSettled, v.settledAt = map[rec]int64{}, map[rec]int{}, map[rec]int{}, map[rec]time.Time{}
		v.checked, v.commitErrs, v.overcommits = map[int32]int64{}, map[string]int{}, map[int32]string{}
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
	coordinator := func() string {
		for {
			ds, err := adm.DescribeGroups(ctx, vs[0].group)
			if err == nil && ds[vs[0].group].Err == nil && ds[vs[0].group].Coordinator.NodeID > 0 {
				return "okw-fo-k" + strconv.Itoa(int(ds[vs[0].group].Coordinator.NodeID))
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	time.Sleep(chaosSettle)
	for _, f := range strings.Split(chaosPlan, ",") {
		c := coordinator()
		logf("CHAOS %s coordinator %s", f, c)
		// Every operation is judged on its own, and the intended state
		// transition is verified: a failed kill followed by a successful
		// start must not pass as if the fault had happened.
		switch f {
		case "kill":
			if err := docker("kill", "-s", "KILL", c); err != nil {
				t.Errorf("fault %s: kill %s: %v", f, c, err)
			}
			if !waitForState(c, false, false) {
				t.Errorf("fault %s: %s did not stop after kill", f, c)
			}
			time.Sleep(chaosHold)
			if err := docker("start", c); err != nil {
				t.Errorf("fault %s: start %s: %v", f, c, err)
			}
			if !waitForState(c, true, false) {
				t.Errorf("fault %s: %s did not run after start", f, c)
			}
		case "pause":
			if err := docker("pause", c); err != nil {
				t.Errorf("fault %s: pause %s: %v", f, c, err)
			}
			if !waitForState(c, true, true) {
				t.Errorf("fault %s: %s did not pause", f, c)
			}
			time.Sleep(chaosHold)
			if err := docker("unpause", c); err != nil {
				t.Errorf("fault %s: unpause %s: %v", f, c, err)
			}
			if !waitForState(c, true, false) {
				t.Errorf("fault %s: %s did not unpause", f, c)
			}
		case "stop":
			if err := docker("stop", "-t", "30", c); err != nil {
				t.Errorf("fault %s: stop %s: %v", f, c, err)
			}
			if !waitForState(c, false, false) {
				t.Errorf("fault %s: %s did not stop", f, c)
			}
			time.Sleep(5 * time.Second)
			if err := docker("start", c); err != nil {
				t.Errorf("fault %s: start %s: %v", f, c, err)
			}
			if !waitForState(c, true, false) {
				t.Errorf("fault %s: %s did not run after start", f, c)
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
			ends, e1 := adm.ListEndOffsets(ctx, v.topic)
			cs, e2 := adm.FetchOffsetsForTopics(ctx, v.group, v.topic)
			if e1 == nil && e2 == nil && ends.Error() == nil && cs.Error() == nil {
				lag, valid := int64(0), true
				// Validate each partition on its own: summing signed lags
				// could cancel an overcommit in one partition against lag in
				// another.
				ends.Each(func(o kadm.ListedOffset) {
					c, ok := cs.Lookup(v.topic, o.Partition)
					if !ok || o.Offset < 0 {
						valid = false // no end offset for the partition: retry
						return
					}
					at := max(c.At, 0)
					if at > o.Offset {
						if _, seen := v.overcommits[o.Partition]; !seen {
							v.overcommits[o.Partition] = fmt.Sprintf("partition %d: committed %d > log end %d", o.Partition, at, o.Offset)
						}
						valid = false
						return
					}
					lag += o.Offset - at
				})
				if valid {
					v.finalLag = lag
					if lag == 0 {
						break
					}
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
	for _, v := range vs {
		dlqCounts := countDLQ(t, adm, v.dlq, v.topic)
		lost, dup, dlqDup := 0, 0, 0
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
		fmt.Printf("\n== %s acked=%d produce-errors=%d lost=%d duplicates=%d dlq=%d dlq-duplicates=%d commits=%d longest-commit-gap=%s (from %.1fs) Run-returned=%d early-commit-violations=%d final-lag=%d\n",
			v.name, len(v.acked), v.produceErr, lost, dup, len(dlqCounts), dlqDup, v.commits, v.maxGap.Round(100*time.Millisecond), v.gapAt.Sub(t0).Seconds(), len(v.restarts), len(v.violations), v.finalLag)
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
		if lost > 0 {
			t.Errorf("%s: lost %d acked records", v.name, lost)
		}
		if len(v.violations) > 0 {
			t.Errorf("%s: %d commits covered unsettled records (first: %s)", v.name, len(v.violations), v.violations[0])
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
