//go:build failover

package failover

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// captureHandler collects a Run's log lines, so the test can assert which
// consumption path the library selected for each group.
type captureHandler struct {
	mu   sync.Mutex
	msgs []string
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.msgs = append(h.msgs, r.Message)
	return nil
}
func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

// contains reports whether any logged line contains sub.
func (h *captureHandler) contains(sub string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, m := range h.msgs {
		if strings.Contains(m, sub) {
			return true
		}
	}
	return false
}

// TestTruncation makes a real unclean leader election truncate the log under
// three running consumers (CONTRACT.md guarantee 19): the two streaming
// orderings under the new default, and a forced cooperative batch variant on
// the classic protocol, the path the slow-rejoin stall lived on, which must
// keep its coverage. Every Run must stop with ErrLogReset within 45s of the
// observed election (its return time is compared with the election, not just the
// wait): for franz-go's *kgo.ErrDataLoss, whose reset must land within the
// truncated log, or, if the member rejoined first, for its committed offset above
// the log end (guarantee 24). The log end must have shrunk below the committed
// 150, and a sample of the group's committed offsets must not catch one off
// the value it held at the truncation (150): the check claims no more than
// its samples, and samples that cannot answer are reported as inconclusive.
//
// Then three members join groups whose checkpoint, 150, names no leader epoch.
// franz-go reports nothing for those, so Run's own check must stop them
// (guarantee 24) before they handle a record.
func TestTruncation(t *testing.T) {
	if err := ensureCluster(); err != nil {
		t.Fatalf("the chaos cluster did not start: %v", err)
	}
	t0 = time.Now()
	topic := fmt.Sprintf("trunc-%d", time.Now().Unix())
	// Replicas on nodes 1 and 2 only, min ISR 1, unclean election on: killing
	// both in turn leaves node 2 leading with a stale, shorter log.
	if err := docker("exec", broker(3), "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", broker(3)+":19092", "--create", "--topic", topic,
		"--replica-assignment", "1:2", "--config", "min.insync.replicas=1", "--config", "unclean.leader.election.enable=true"); err != nil {
		t.Fatalf("create topic %s: %v", topic, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite(), kgo.MetadataMinAge(200*time.Millisecond))
	if err != nil {
		t.Fatalf("kgo.NewClient = %v", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	wait := func(what string, f func() bool) {
		t.Helper()
		for !f() {
			if ctx.Err() != nil {
				t.Fatalf("timeout waiting for %s", what)
			}
			time.Sleep(300 * time.Millisecond)
		}
		logf("%s", what)
	}
	produce := func(from, n int) {
		t.Helper()
		var rs []*kgo.Record
		for i := from; i < from+n; i++ {
			rs = append(rs, &kgo.Record{Topic: topic, Key: []byte(fmt.Sprint(i % 9)), Value: []byte(fmt.Sprintf("gen-%d", i))})
		}
		if err := cl.ProduceSync(ctx, rs...).FirstErr(); err != nil {
			t.Fatalf("produce %d..%d = %v", from, from+n-1, err)
		}
	}
	// The forced-batch variant keeps the batch path with a caller partition
	// callback while the default cooperative-sticky balancer keeps the group on
	// the classic protocol.
	batchLog := &captureHandler{}
	partLog, keyLog := &captureHandler{}, &captureHandler{}
	groups := map[string]struct {
		ord    offsetkeeper.Ordering
		opts   []kgo.Opt
		log    *captureHandler
		window int
	}{
		topic + "-part": {ord: offsetkeeper.ByPartition, log: partLog, window: 1000},
		topic + "-key":  {ord: offsetkeeper.ByKey, log: keyLog},
		topic + "-batch": {ord: offsetkeeper.ByPartition,
			opts: []kgo.Opt{kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {})},
			log:  batchLog},
	}
	var mu sync.Mutex
	returned := map[string]error{}       // group -> the error its Run returned
	returnedAt := map[string]time.Time{} // group -> when its Run returned
	var wg sync.WaitGroup
	for g, tc := range groups {
		wg.Go(func() {
			err := offsetkeeper.Run(ctx, offsetkeeper.Config{Brokers: brokers, Group: g, Topics: []string{topic}, Ordering: tc.ord, PartitionWindow: tc.window, ClientOpts: tc.opts,
				Logger: slog.New(tc.log), Handler: func(context.Context, *kgo.Record) error { return nil }})
			mu.Lock()
			returned[g], returnedAt[g] = err, time.Now()
			mu.Unlock()
		})
	}
	committed := func(at int64) func() bool {
		return func() bool {
			for g := range groups {
				os, err := adm.FetchOffsetsForTopics(ctx, g, topic)
				if err != nil {
					return false
				}
				if o, _ := os.Lookup(topic, 0); o.At != at {
					return false
				}
			}
			return true
		}
	}
	state := func(f func(kadm.PartitionDetail) bool) func() bool {
		return func() bool {
			ts, err := adm.ListTopics(ctx, topic)
			if err != nil {
				return false
			}
			p, ok := ts[topic].Partitions[0]
			return ok && f(p)
		}
	}
	produce(0, 100)
	wait("all groups committed 100", committed(100))
	// The forced-batch variant must really run the batch path, and the streaming
	// variants must not: the library logs the selected path once per Run.
	if !batchLog.contains("keeps the batch path") {
		t.Error("the forced-batch variant did not log the batch path")
	}
	for g, tc := range groups {
		if g == topic+"-batch" {
			continue
		}
		if tc.log.contains("keeps the batch path") {
			t.Errorf("group %s logged the batch path; it must stream", g)
		}
		// The groups run on the classic protocol, client-driven and cooperative.
		ds, err := adm.DescribeGroups(ctx, g)
		if err == nil && ds[g].Err == nil && ds[g].Protocol != "cooperative-sticky" {
			t.Errorf("group %s runs protocol %q on the broker, want cooperative-sticky", g, ds[g].Protocol)
		}
	}
	// Fault this run's containers by name: the names carry the run id, so they
	// can only ever name containers this run created.
	k1, k2 := broker(1), broker(2)
	if err := docker("kill", "-s", "KILL", k2); err != nil {
		t.Fatalf("kill %s: %v", k2, err)
	}
	wait("ISR is only node 1", state(func(p kadm.PartitionDetail) bool { return len(p.ISR) == 1 && p.ISR[0] == 1 }))
	produce(100, 50)
	wait("all groups committed 150", committed(150))
	seed := kadm.Offsets{}
	seed.AddOffset(topic, 0, 150, -1) // no leader epoch
	for g := range groups {
		if resp, err := adm.CommitOffsets(ctx, g+"-late", seed); err != nil || resp.Error() != nil {
			t.Fatalf("seed %s-late = %v, %v", g, err, resp.Error())
		}
	}
	if err := docker("kill", "-s", "KILL", k1); err != nil {
		t.Fatalf("kill %s: %v", k1, err)
	}
	if err := docker("start", k2); err != nil {
		t.Fatalf("start %s: %v", k2, err)
	}
	wait("node 2 leads after an unclean election", state(func(p kadm.PartitionDetail) bool { return p.Leader == 2 }))
	// The 45s clock starts at the observed election, not after the replacement
	// records are produced.
	electionAt := time.Now()
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("ListEndOffsets = %v", err)
	}
	// The shrink proof needs a valid end: a partition error or a negative
	// offset proves nothing about the log, however far below 150 it sits.
	if e, ok := ends.Lookup(topic, 0); !ok {
		t.Fatalf("ListEndOffsets did not answer for the truncated topic")
	} else if e.Err != nil {
		t.Fatalf("ListEndOffsets for the truncated topic: %v", e.Err)
	} else if e.Offset < 0 {
		t.Fatalf("log end after the election is %d, want a valid non-negative end: the shrink proof needs an end", e.Offset)
	} else if e.Offset >= 150 {
		t.Fatalf("log end after the election is %d, want a shrink below 150: the truncation did not happen", e.Offset)
	} else {
		logf("log end after truncation: %d (the groups had committed 150)", e.Offset)
	}
	// Sample the committed offsets while the Runs stop: no group may move off
	// 150. Each sample uses a fresh client: a coordinator migration can leave a
	// long-lived client's route stale, and one stale read must not fail the
	// run. A deviation is only recorded when the first read and two re-reads
	// agree on it: a real backward commit persists, a migration read does not,
	// and G17 allows rewinds, so a lone deviating read is only a hypothesis. A
	// missing checkpoint (-1) that agrees across all three reads is a
	// confirmed deviation too, so the agreement is tracked with its own boolean
	// and not with a -1 sentinel. A sample that cannot answer (a faulted
	// broker, a partition error, re-reads that do not agree) is inconclusive
	// and counted, not failed: the check claims no more than the confirmed
	// samples.
	type deviation struct {
		group string
		at    time.Duration
		off   int64
	}
	var devMu sync.Mutex
	var deviations []deviation
	var inconclusive int // written by the sampler, read after it is joined
	sampleStop := make(chan struct{})
	sampleDone := make(chan struct{})
	go func() {
		defer close(sampleDone)
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-sampleStop:
				return
			case <-tick.C:
				scl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
				if err != nil {
					inconclusive++
					continue
				}
				sadm := kadm.NewClient(scl)
				for g := range groups {
					os, err := sadm.FetchOffsetsForTopics(context.Background(), g, topic)
					if err != nil {
						inconclusive++ // the cluster may be faulted; the sample cannot answer
						continue
					}
					o, ok := os.Lookup(topic, 0)
					if !ok || o.Err != nil {
						inconclusive++
						continue
					}
					if o.At == 150 {
						continue
					}
					confirmed, agreed := o.At, true
					for range 2 {
						time.Sleep(300 * time.Millisecond)
						os2, err := sadm.FetchOffsetsForTopics(context.Background(), g, topic)
						o2, ok2 := os2.Lookup(topic, 0)
						if err != nil || !ok2 || o2.Err != nil || o2.At != confirmed {
							agreed = false
							break
						}
					}
					if agreed {
						devMu.Lock()
						deviations = append(deviations, deviation{g, time.Since(electionAt).Round(10 * time.Millisecond), confirmed})
						devMu.Unlock()
					} else {
						inconclusive++
					}
				}
				scl.Close()
			}
		}
	}()
	produce(1000, 10) // fresh records on the truncated log
	deadline := electionAt.Add(45 * time.Second)
	for {
		mu.Lock()
		n := len(returned)
		mu.Unlock()
		if n == len(groups) || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	close(sampleStop)
	<-sampleDone // join the sampler before reporting: it may be mid re-read
	if inconclusive > 0 {
		logf("%d committed-offset samples were inconclusive (a faulted broker, a partition error or re-reads that disagreed); the stay-at-150 check claims no more than the confirmed samples", inconclusive)
	}
	// Snapshot who has returned before cancelling: a Run that is still going is
	// one the truncation failed to stop, and cancelling would let it exit nil.
	mu.Lock()
	stalled := map[string]bool{}
	for g := range groups {
		if _, ok := returned[g]; !ok {
			stalled[g] = true
		}
	}
	mu.Unlock()
	cancel()
	wg.Wait()
	late := map[string]error{}
	var handled atomic.Int64
	lctx, lcancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer lcancel()
	for g, tc := range groups {
		wg.Go(func() {
			err := offsetkeeper.Run(lctx, offsetkeeper.Config{Brokers: brokers, Group: g + "-late", Topics: []string{topic}, Ordering: tc.ord, PartitionWindow: tc.window, ClientOpts: tc.opts,
				Logger: slog.New(&captureHandler{}), Handler: func(context.Context, *kgo.Record) error { handled.Add(1); return nil }})
			mu.Lock()
			late[g+"-late"] = err
			mu.Unlock()
		})
	}
	wg.Wait()
	for g, err := range late {
		if !errors.Is(err, offsetkeeper.ErrLogReset) || !strings.Contains(err.Error(), "committed offset 150 is above the log end") {
			t.Errorf("%s: Run returned %v, want ErrLogReset for a checkpoint above the log end", g, err)
			continue
		}
		logf("%s: %v", g, err)
	}
	if n := handled.Load(); n != 0 {
		t.Errorf("the late members handled %d records, want none", n)
	}
	mu.Lock()
	for g := range groups {
		if stalled[g] {
			t.Errorf("%s: Run did not return within 45s of the observed election", g)
			continue
		}
		// The wait ending on time is not enough: a Run that returns after the
		// deadline still counts as returned. Compare the return itself.
		if d := returnedAt[g].Sub(electionAt); d > 45*time.Second {
			t.Errorf("%s: Run returned %s after the observed election, want within 45s", g, d.Round(100*time.Millisecond))
		}
		err := returned[g]
		var dl *kgo.ErrDataLoss
		switch {
		case !errors.Is(err, offsetkeeper.ErrLogReset):
			t.Errorf("%s: Run returned %v, want ErrLogReset", g, err)
		case !errors.As(err, &dl):
			if !strings.Contains(err.Error(), "committed offset 150 is above the log end") {
				t.Errorf("%s: Run returned %v, want *kgo.ErrDataLoss or the committed 150 above the log end", g, err)
			}
			logf("%s: Run stopped after a rejoin: %v", g, err)
		default:
			logf("%s: Run stopped on the truncation (consumed to %d, reset to %d)", g, dl.ConsumedTo, dl.ResetTo)
			if dl.ConsumedTo < 150 {
				t.Errorf("%s: ErrDataLoss consumed to %d, want at least 150: the groups had committed 150", g, dl.ConsumedTo)
			}
			if dl.ResetTo >= 150 {
				t.Errorf("%s: ErrDataLoss reset to %d, want below 150: a reset at or past the committed offset would not honour the truncation", g, dl.ResetTo)
			}
		}
	}
	mu.Unlock()
	devMu.Lock()
	for _, d := range deviations {
		if d.off < 0 {
			t.Errorf("%s: its committed offset went missing at %.1fs after the election, want it to stay at 150", d.group, d.at.Seconds())
			continue
		}
		t.Errorf("%s: committed %d at %.1fs after the election, want it to stay at 150", d.group, d.off, d.at.Seconds())
	}
	devMu.Unlock()
	fctx, fcancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer fcancel()
	for _, g := range slices.Concat(slices.Collect(maps.Keys(groups)), slices.Collect(maps.Keys(late))) {
		os, err := adm.FetchOffsetsForTopics(fctx, g, topic)
		if err != nil {
			t.Errorf("FetchOffsetsForTopics(%s) = %v", g, err)
			continue
		}
		o, _ := os.Lookup(topic, 0)
		logf("group %s committed=%d", g, o.At)
		if o.At != 150 {
			t.Errorf("%s: committed %d after the truncation, want it to stay at 150", g, o.At)
		}
	}
}
