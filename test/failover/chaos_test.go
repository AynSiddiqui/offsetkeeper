//go:build failover

package failover

import (
	"context"
	"fmt"
	"log/slog"
	"os"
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

	mu         sync.Mutex
	acked      map[rec]int64
	produceErr int
	handled    map[rec]int
	poison     map[rec]bool
	checked    map[int32]int64
	violations []string
	restarts   []string
	commits    int
	commitErrs map[string]int
	lastCommit time.Time
	maxGap     time.Duration
	gapAt      time.Time
	finalLag   int64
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
					v.poison[k] = true
					return offsetkeeper.Permanent(fmt.Errorf("poison %d", id))
				}
				v.handled[k]++
				return nil
			},
			Hooks: offsetkeeper.Hooks{OnCommit: func(e offsetkeeper.CommitEvent) {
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
					if v.handled[k] == 0 && !v.poison[k] {
						v.violations = append(v.violations, fmt.Sprintf("commit %d/%d covers unhandled %d", e.Partition, e.Offset, o))
					}
				}
				v.checked[e.Partition] = max(v.checked[e.Partition], e.Offset)
			}},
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
// A DLQ that cannot be read makes the loss verdict meaningless, so it fails.
func countDLQ(t *testing.T, adm *kadm.Client, dlqTopic string) map[rec]int {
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
	for n := int64(0); n < want && dctx.Err() == nil; {
		dcl.PollFetches(dctx).EachRecord(func(r *kgo.Record) {
			n++
			var k rec
			for _, h := range r.Headers {
				switch h.Key {
				case dlq.HeaderSourcePartition:
					x, _ := strconv.Atoi(string(h.Value))
					k.p = int32(x)
				case dlq.HeaderSourceOffset:
					k.o, _ = strconv.ParseInt(string(h.Value), 10, 64)
				}
			}
			counts[k]++
		})
	}
	return counts
}

// TestChaosFailover faults the brokers of a replicated cluster under load and
// reconciles every acked record. It fails on any lost record, any commit that
// covers an unhandled record, or any variant that does not drain to final lag
// 0. Duplicates are reported, not failed: the contract is at-least-once.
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
	var members, producers sync.WaitGroup
	pctx, pstop := context.WithCancel(ctx)
	for i, v := range vs {
		v.topic, v.dlq = fmt.Sprintf("chaos-%s-%d", run, i), fmt.Sprintf("chaos-%s-%d.dlq", run, i)
		v.group = groupOn(fmt.Sprintf("chaos-%s-%d-", run, i), 7)
		v.acked, v.handled, v.poison, v.checked, v.commitErrs = map[rec]int64{}, map[rec]int{}, map[rec]bool{}, map[int32]int64{}, map[string]int{}
		for _, tp := range []string{v.topic, v.dlq} {
			if _, err := adm.CreateTopic(ctx, chaosParts, 3, nil, tp); err != nil {
				t.Fatalf("CreateTopic %s = %v", tp, err)
			}
		}
		for n := range chaosMembers {
			members.Go(func() { v.member(ctx, n) })
		}
		producers.Go(func() { v.produce(pctx, cl, chaosRate) })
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
		var err error
		switch f {
		case "kill":
			err = docker("kill", "-s", "KILL", c)
			time.Sleep(chaosHold)
			err = docker("start", c)
		case "pause":
			err = docker("pause", c)
			time.Sleep(chaosHold)
			err = docker("unpause", c)
		case "stop":
			err = docker("stop", "-t", "30", c)
			time.Sleep(5 * time.Second)
			err = docker("start", c)
		default:
			t.Errorf("unknown fault %q", f)
			continue
		}
		if err != nil {
			t.Errorf("fault %s on %s: %v", f, c, err)
		}
		time.Sleep(chaosSettle)
	}
	pstop()
	producers.Wait()
	logf("producers done")
	for _, v := range vs {
		v.finalLag = -1
		// A fresh window per variant: one variant that fails to drain must not
		// consume the deadline and leave the others reporting a misleading -1.
		deadline := time.Now().Add(150 * time.Second)
		for time.Now().Before(deadline) {
			ends, e1 := adm.ListEndOffsets(ctx, v.topic)
			cs, e2 := adm.FetchOffsetsForTopics(ctx, v.group, v.topic)
			if e1 == nil && e2 == nil && ends.Error() == nil && cs.Error() == nil {
				v.finalLag = 0
				ends.Each(func(o kadm.ListedOffset) {
					c, _ := cs.Lookup(v.topic, o.Partition)
					v.finalLag += o.Offset - max(c.At, 0)
				})
				if v.finalLag == 0 {
					break
				}
			}
			time.Sleep(time.Second)
		}
		logf("%s final lag %d", v.name, v.finalLag)
	}
	cancel()
	members.Wait()
	for _, v := range vs {
		dlqCounts := countDLQ(t, adm, v.dlq)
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
			t.Errorf("%s: %d commits covered unhandled records (first: %s)", v.name, len(v.violations), v.violations[0])
		}
		if v.finalLag != 0 {
			t.Errorf("%s: final lag = %d, want 0", v.name, v.finalLag)
		}
	}
}
