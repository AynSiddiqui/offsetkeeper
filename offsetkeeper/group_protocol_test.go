package offsetkeeper_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// The KIP-848 probe, run with OFFSETKEEPER_GROUP_PROTOCOL=consumer: for each
// Ordering, two members share a group, one joins while the other's batch is
// open, a record is dead-lettered, and a restart redelivers nothing. The broker
// must say the group is a consumer-protocol group (kgo falls back to classic
// silently). Run with -v to keep that evidence in the log.
func TestConsumerProtocolProbe(t *testing.T) {
	if !testenv.ConsumerProtocol() {
		t.Skip("set OFFSETKEEPER_GROUP_PROTOCOL=consumer to probe KIP-848")
	}
	for name, o := range map[string]offsetkeeper.Ordering{"ByPartition": offsetkeeper.ByPartition, "ByKey": offsetkeeper.ByKey} {
		t.Run(name, func(t *testing.T) { consumerProtocolProbe(t, o) })
	}
}

func consumerProtocolProbe(t *testing.T, o offsetkeeper.Ordering) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	e := harness.NewEnv(t, 4)
	dlqTopic := testenv.Topic(t, e.Brokers, 1)
	e.Produce(t, "w1", 6)

	var c harness.Calls
	var blocking atomic.Bool
	release := make(chan struct{})
	member := func(who string) *harness.Runner {
		cfg := e.Cfg(func(ctx context.Context, rec *kgo.Record) error {
			c.Add(rec, who)
			if who == "probe-a" && blocking.CompareAndSwap(false, true) {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if string(rec.Value) == "w1-0-0" {
				return harness.ErrBoom
			}
			return nil
		})
		cfg.Ordering, cfg.MaxAttempts, cfg.DLQTopic = o, 1, dlqTopic
		cfg.ClientOpts = append(cfg.ClientOpts, kgo.ClientID(who))
		return harness.Start(t, ctx, cfg)
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(e.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	// describe returns the broker's view of the group (ConsumerGroupDescribe,
	// API key 69) and how many partitions each member's client ID is assigned.
	describe := func() (kadm.DescribedConsumerGroup, map[string]int) {
		gs, err := adm.DescribeConsumerGroups(ctx, e.Group)
		if err != nil {
			t.Fatalf("ConsumerGroupDescribe: %v", err)
		}
		g, assigned := gs[e.Group], map[string]int{}
		for _, m := range g.Members {
			assigned[m.ClientID] = len(m.Assignment[e.Topic])
		}
		return g, assigned
	}
	evidence := func(when string) {
		g, _ := describe()
		t.Logf("ConsumerGroupDescribe %s: group=%s state=%s assignor=%s epoch=%d err=%v", when, g.Group, g.State, g.AssignorName, g.Epoch, g.Err)
		for _, m := range g.Members {
			t.Logf("  member id=%s client=%s epoch=%d type=%d assigned=%v", m.MemberID, m.ClientID, m.MemberEpoch, m.MemberType, m.Assignment[e.Topic])
		}
		gs, err := adm.DescribeGroups(ctx, e.Group)
		if err != nil {
			t.Logf("DescribeGroups %s: request error %v", when, err)
		}
		got := gs[e.Group]
		t.Logf("DescribeGroups %s: state=%q members=%d err=%v", when, got.State, len(got.Members), got.Err)
		if !errors.Is(got.Err, kerr.GroupIDNotFound) {
			t.Errorf("DescribeGroups %s = err %v, want GROUP_ID_NOT_FOUND (the group must not be a classic group)", when, got.Err)
		}
	}

	a := member("probe-a")
	a.Until(t, "member A to block in a handler", blocking.Load)
	if _, assigned := describe(); assigned["probe-a"] == 0 {
		t.Fatalf("ConsumerGroupDescribe does not list Run's member probe-a with partitions: %v", assigned)
	}
	evidence("with A alone")
	b := member("probe-b")
	a.Until(t, "the broker to list member B", func() bool { _, m := describe(); return len(m) == 2 })
	pause(ctx, time.Second) // negative window: B wrongly handed A's partitions would handle by now
	if n := c.Count(func(s harness.Seen) bool { return s.Who == "probe-b" }); n != 0 {
		t.Errorf("B handled %d records while A's batch was open: the rebalance did not wait", n)
	}
	close(release)
	a.Until(t, "two partitions each", func() bool {
		g, m := describe()
		return g.State == "Stable" && m["probe-a"] == 2 && m["probe-b"] == 2
	})
	b.Until(t, "wave 1 committed", func() bool { return e.Drained(t) })
	evidence("with A and B")

	e.Produce(t, "w2", 4)
	a.Until(t, "wave 2 committed", func() bool { return e.Drained(t) })
	for _, who := range []string{"probe-a", "probe-b"} {
		if n := c.Count(func(s harness.Seen) bool { return s.Who == who }); n == 0 {
			t.Errorf("%s handled no records", who)
		}
	}
	for p := range e.Partitions {
		for _, w := range []struct {
			name string
			n    int
		}{{"w1", 6}, {"w2", 4}} {
			for i := range w.n {
				v := fmt.Sprintf("%s-%d-%d", w.name, p, i)
				// The rebalance waited for the commit and nothing failed after it: once each.
				if n := c.Value(v); n != 1 {
					t.Errorf("%s handled %d times, want once", v, n)
				}
			}
		}
	}
	if n := len(testenv.Records(t, e.Brokers, dlqTopic)); n != 1 {
		t.Errorf("DLQ has %d records, want 1", n)
	}

	for _, r := range []*harness.Runner{a, b} {
		r.Cancel()
		if err := r.Wait(t, harness.WaitFor); err != nil {
			t.Errorf("Run returned %v", err)
		}
	}
	if _, m := describe(); len(m) != 0 {
		t.Errorf("members %v left in the group after both Runs returned", m)
	}

	e.Produce(t, "w3", 1)
	before := c.Total()
	again := member("probe-c")
	again.Until(t, "wave 3 committed", func() bool { return e.Drained(t) })
	if got := c.Total() - before; got != int(e.Partitions) {
		t.Errorf("after a restart %d records were handled, want the %d new ones", got, e.Partitions)
	}
	if offs := c.Offsets(0); slices.Index(offs, 10) < 0 {
		t.Errorf("partition 0 offsets %v lack the wave 3 record", offs)
	}
}
