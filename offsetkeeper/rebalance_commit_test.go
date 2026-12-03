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
// its partitions while its rejoin is in flight, and that batch's commit waits for
// the join and sync to end. On a healthy cluster, a join that ends within the 10s
// commit limit only delays the commit; a longer one fails it, Run returns the
// error and the batch is redelivered.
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
			cfg.ClientOpts = append(cfg.ClientOpts, kgo.HeartbeatInterval(100*time.Millisecond))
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
}
