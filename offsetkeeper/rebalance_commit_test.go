package offsetkeeper_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// During a cooperative rebalance (the default balancer) a member keeps consuming
// its partitions while its rejoin is in flight. On the batch path (pinned here
// with a no-op partition callback) that batch's commit waits for the join and
// sync to end. On a healthy cluster, a join that ends within the 10s
// commit limit only delays the commit; a longer one fails it, Run returns the
// error and the batch is redelivered. An eligible streaming client instead
// commits as records settle, under the generation it was last assigned.
func TestCommitDuringSlowRebalance(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("holds a JoinGroup with kfake's SleepControl; a real broker cannot be told to")
	}
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 has no JoinGroup")
	}
	for name, tooSlow := range map[string]bool{"join ends within the commit limit": false, "join outlasts the commit limit": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
			brokers := cluster.ListenAddrs()
			e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 2), Group: testenv.Group(t), Partitions: 2}
			e.Produce(t, "r", 2)

			var armed atomic.Bool // report only the commits made during the rebalance
			commits := make(chan error, 1)
			cfg := e.Cfg(func(context.Context, *kgo.Record) error { return nil })
			cfg.ClientOpts = append(cfg.ClientOpts, kgo.HeartbeatInterval(100*time.Millisecond),
				kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {})) // the batch path
			cfg.Hooks.OnCommit = func(ev offsetkeeper.CommitEvent) {
				if armed.CompareAndSwap(true, false) {
					commits <- ev.Err
				}
			}
			a := harness.Start(t, ctx, cfg)
			a.Until(t, "wave 1 committed", func() bool { return e.Drained(t) })

			cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(cl.Close)
			gs, err := kadm.NewClient(cl).DescribeGroups(ctx, e.Group)
			if err != nil || len(gs[e.Group].Members) != 1 {
				t.Fatalf("describe group: %v, members %v", err, gs[e.Group].Members)
			}
			aID := gs[e.Group].Members[0].MemberID

			held, release := make(chan struct{}), make(chan struct{})
			var heldOnce, releaseOnce sync.Once
			free := func() { releaseOnce.Do(func() { close(release) }) }
			cluster.ControlKey(int16(kmsg.JoinGroup), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				if req.(*kmsg.JoinGroupRequest).MemberID == aID {
					heldOnce.Do(func() {
						close(held)
						cluster.SleepControl(func() { <-release })
					})
				}
				return nil, nil, false // the cluster then answers as usual
			})
			b := e.Cfg(func(context.Context, *kgo.Record) error { return nil })
			harness.Start(t, ctx, b)
			t.Cleanup(free) // runs before the Start cleanups wait for the Runs
			a.Until(t, "A's rejoin to be in flight", func() bool { return closed(held) })

			wave1 := e.Committed(t)
			// A rejoins only after AllowRebalance, so wave 1's hooks have all fired.
			armed.Store(true)
			e.Produce(t, "during", 2) // A still owns both partitions: it polls these while the join is held
			if !tooSlow {
				pause(ctx, time.Second) // negative window: a commit that did not wait would have reported
				select {
				case err := <-commits:
					t.Fatalf("commit returned %v while A's join was in flight", err)
				default:
				}
				free()
				if err := <-commits; err != nil {
					t.Fatalf("commit after the join = %v, want nil", err)
				}
				a.Until(t, "partitions drained", func() bool { return e.Drained(t) })
				if !a.Running() {
					t.Fatalf("Run returned %v, want it still consuming", a.Err)
				}
				return
			}
			select {
			case err := <-commits:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("commit = %v, want context.DeadlineExceeded", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("commit still waiting after twice its limit")
			}
			if got := e.Committed(t); !maps.Equal(got, wave1) {
				t.Errorf("committed %v though the commit timed out, want still %v", got, wave1)
			}
			free() // Run leaves the group only once the join is answered
			err = a.Wait(t, harness.WaitFor)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Run returned %v, want the commit deadline error", err)
			}
			harness.MustContain(t, "Run error", err.Error(), "offsetkeeper: commit")
		})
	}
	t.Run("streaming commits during the rebalance", func(t *testing.T) {
		t.Parallel()
		cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
		brokers := cluster.ListenAddrs()
		e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 2), Group: testenv.Group(t), Partitions: 2}
		e.Produce(t, "r", 2)
		var c harness.Calls
		cfg := e.Cfg(func(_ context.Context, rec *kgo.Record) error { c.Add(rec, ""); return nil })
		cfg.ClientOpts = append(cfg.ClientOpts, kgo.HeartbeatInterval(100*time.Millisecond)) // eligible: it streams
		a := harness.Start(t, ctx, cfg)
		a.Until(t, "wave 1 committed", func() bool { return e.Drained(t) })

		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cl.Close)
		gs, err := kadm.NewClient(cl).DescribeGroups(ctx, e.Group)
		if err != nil || len(gs[e.Group].Members) != 1 {
			t.Fatalf("describe group: %v, members %v", err, gs[e.Group].Members)
		}
		aID := gs[e.Group].Members[0].MemberID

		held, release := make(chan struct{}), make(chan struct{})
		var heldOnce, releaseOnce sync.Once
		free := func() { releaseOnce.Do(func() { close(release) }) }
		cluster.ControlKey(int16(kmsg.JoinGroup), func(req kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			if req.(*kmsg.JoinGroupRequest).MemberID == aID {
				heldOnce.Do(func() {
					close(held)
					cluster.SleepControl(func() { <-release })
				})
			}
			return nil, nil, false // the cluster then answers as usual
		})
		b := e.Cfg(func(context.Context, *kgo.Record) error { return nil })
		harness.Start(t, ctx, b)
		t.Cleanup(free) // runs before the Start cleanups wait for the Runs
		a.Until(t, "A's rejoin to be in flight", func() bool { return closed(held) })

		e.Produce(t, "during", 2) // A still owns both partitions while the join is held
		// The streaming commits carry the generation A was last assigned: they
		// land during the rebalance instead of waiting for the join, and nothing
		// is skipped or fenced away.
		testenv.Eventually(t, 10*time.Second, func() bool {
			got := e.Committed(t)
			return got[0] == 4 && got[1] == 4
		}, "the during-wave committed while the join is still held")
		free()
		if !a.Running() {
			t.Fatalf("Run returned %v, want it still consuming", a.Err)
		}
		a.Until(t, "partitions drained", func() bool { return e.Drained(t) })
		for p := range int32(2) {
			for o := range int64(4) {
				if n := c.Count(func(s harness.Seen) bool { return s.Partition == p && s.Offset == o }); n == 0 {
					t.Errorf("%d/%d was never handled", p, o)
				}
			}
		}
	})
}
