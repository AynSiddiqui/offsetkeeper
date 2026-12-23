//go:build failover

package failover

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestTruncation makes a real unclean leader election truncate the log under
// two running consumers (CONTRACT.md guarantee 19). Both Runs must stop with an
// error wrapping *kgo.ErrDataLoss within 45s of the truncation, and neither
// group may move the committed offset it held at the truncation (150).
func TestTruncation(t *testing.T) {
	t0 = time.Now()
	topic := fmt.Sprintf("trunc-%d", time.Now().Unix())
	// Replicas on nodes 1 and 2 only, min ISR 1, unclean election on: killing
	// both in turn leaves node 2 leading with a stale, shorter log.
	if err := docker("exec", "okw-fo-k3", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "okw-fo-k3:19092", "--create", "--topic", topic,
		"--replica-assignment", "1:2", "--config", "min.insync.replicas=1", "--config", "unclean.leader.election.enable=true"); err != nil {
		t.Fatalf("create topic %s: %v", topic, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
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
	groups := map[string]offsetkeeper.Ordering{topic + "-part": offsetkeeper.ByPartition, topic + "-key": offsetkeeper.ByKey}
	var mu sync.Mutex
	returned := map[string]error{} // group -> the error its Run returned
	var wg sync.WaitGroup
	for g, ord := range groups {
		wg.Go(func() {
			err := offsetkeeper.Run(ctx, offsetkeeper.Config{Brokers: brokers, Group: g, Topics: []string{topic}, Ordering: ord,
				Logger: slog.New(slog.DiscardHandler), Handler: func(context.Context, *kgo.Record) error { return nil }})
			mu.Lock()
			returned[g] = err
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
	wait("both groups committed 100", committed(100))
	if err := docker("kill", "-s", "KILL", "okw-fo-k2"); err != nil {
		t.Fatalf("kill okw-fo-k2: %v", err)
	}
	wait("ISR is only node 1", state(func(p kadm.PartitionDetail) bool { return len(p.ISR) == 1 && p.ISR[0] == 1 }))
	produce(100, 50)
	wait("both groups committed 150", committed(150))
	if err := docker("kill", "-s", "KILL", "okw-fo-k1"); err != nil {
		t.Fatalf("kill okw-fo-k1: %v", err)
	}
	if err := docker("start", "okw-fo-k2"); err != nil {
		t.Fatalf("start okw-fo-k2: %v", err)
	}
	wait("node 2 leads after an unclean election", state(func(p kadm.PartitionDetail) bool { return p.Leader == 2 }))
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("ListEndOffsets = %v", err)
	}
	if e, ok := ends.Lookup(topic, 0); ok {
		logf("log end after truncation: %d (both groups had committed 150)", e.Offset)
	}
	produce(1000, 10) // fresh records on the truncated log
	deadline := time.Now().Add(45 * time.Second)
	for {
		mu.Lock()
		n := len(returned)
		mu.Unlock()
		if n == len(groups) || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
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
	mu.Lock()
	for g := range groups {
		if stalled[g] {
			t.Errorf("%s: Run did not return within 45s of the truncation", g)
			continue
		}
		err := returned[g]
		var dl *kgo.ErrDataLoss
		if !errors.As(err, &dl) {
			t.Errorf("%s: Run returned %v, want an error wrapping *kgo.ErrDataLoss", g, err)
		} else {
			logf("%s: Run stopped on the truncation (consumed to %d, reset to %d)", g, dl.ConsumedTo, dl.ResetTo)
		}
	}
	mu.Unlock()
	fctx, fcancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer fcancel()
	for g := range groups {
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
