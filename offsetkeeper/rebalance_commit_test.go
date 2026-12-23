package offsetkeeper_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// During a cooperative rebalance (the default balancer) a member keeps consuming
// its partitions while its rejoin is in flight. On the batch paths (pinned here
// with a no-op partition callback, since both orderings stream by default) the
// batch's commit waits for the join and sync to end, up to the batch's budget:
// a rejoin within that budget must not fail the batch simply because it
// outlasts the wire commit timeout, and one beyond it fails the commit with a
// deadline error and the batch is redelivered. A streaming client of either
// ordering instead commits as records settle, under the generation it was last
// assigned.
func TestCommitDuringSlowRebalance(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("holds a JoinGroup with kfake's SleepControl; a real broker cannot be told to")
	}
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 has no JoinGroup")
	}
	for name, tc := range map[string]struct {
		order                                                   offsetkeeper.Ordering
		fallback, slow, joinTimeout, wireTimeout, cancelWaiting bool
	}{
		// fallback pins the batch path with a no-op partition callback: both
		// orderings stream by default, and these cases are the batch guarantees.
		"quick join":                           {fallback: true},
		"join exceeds commit and leave limits": {fallback: true, slow: true},
		"ByPartition streaming":                {slow: true},
		"ByKey callback fallback":              {order: offsetkeeper.ByKey, fallback: true, slow: true},
		"ByKey streaming":                      {order: offsetkeeper.ByKey, slow: true},
		"wire timeout after slow join":         {fallback: true, slow: true, wireTimeout: true},
		"cancel during slow join":              {fallback: true, slow: true, cancelWaiting: true},
		"join exhausts configured budget":      {fallback: true, slow: true, joinTimeout: true},
	} {
		t.Run(name, func(t *testing.T) {
			stream := !tc.fallback
			t.Parallel()
			cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
			brokers := cluster.ListenAddrs()
			e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 2), Group: testenv.Group(t), Partitions: 2}
			e.Produce(t, "r", 2)

			var reportOnce, settledOnce sync.Once
			settled := make(chan struct{})
			var aLeaves, aCommits, precommits atomic.Int32
			commits := make(chan error, 1)
			cfg := e.Cfg(func(context.Context, *kgo.Record) error { return nil })
			cfg.Ordering = tc.order
			cfg.ClientOpts = append(cfg.ClientOpts, kgo.HeartbeatInterval(100*time.Millisecond))
			if tc.joinTimeout {
				cfg.ClientOpts = append(cfg.ClientOpts, kgo.RebalanceTimeout(12*time.Second))
			}
			if tc.fallback {
				cfg.ClientOpts = append(cfg.ClientOpts, kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {}))
			}
			cfg.Hooks.OnSettled = func(ev offsetkeeper.SettleEvent) {
				if ev.Offset >= 2 {
					settledOnce.Do(func() { close(settled) })
				}
			}
			cfg.Hooks.OnCommit = func(ev offsetkeeper.CommitEvent) {
				if ev.Offset > 2 {
					reportOnce.Do(func() { commits <- ev.Err })
				}
			}
			// Preserve a caller's kgo pre-commit context function through the
			// new two-phase timeout.
			actx := kgo.PreCommitFnContext(ctx, func(req *kmsg.OffsetCommitRequest) error {
				for _, topic := range req.Topics {
					for _, p := range topic.Partitions {
						if p.Offset > 2 {
							precommits.Add(1)
							return nil
						}
					}
				}
				return nil
			})
			a := harness.Start(t, actx, cfg)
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
			cluster.ControlKey(int16(kmsg.LeaveGroup), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				r := req.(*kmsg.LeaveGroupRequest)
				for _, member := range r.Members {
					if member.MemberID == aID {
						aLeaves.Add(1)
					}
				}
				return nil, nil, false
			})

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
			wireSeen, wireRelease := make(chan struct{}), make(chan struct{})
			var wireOnce, releaseWireOnce sync.Once
			freeWire := func() { releaseWireOnce.Do(func() { close(wireRelease) }) }
			cluster.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				r := req.(*kmsg.OffsetCommitRequest)
				if r.MemberID == aID {
					aCommits.Add(1)
					if stream && !closed(release) {
						resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
						for _, topic := range r.Topics {
							rt := kmsg.NewOffsetCommitResponseTopic()
							rt.Topic, rt.TopicID = topic.Topic, topic.TopicID
							for _, part := range topic.Partitions {
								rp := kmsg.NewOffsetCommitResponseTopicPartition()
								rp.Partition, rp.ErrorCode = part.Partition, kerr.RebalanceInProgress.Code
								rt.Partitions = append(rt.Partitions, rp)
							}
							resp.Topics = append(resp.Topics, rt)
						}
						return resp, nil, true
					}
					if tc.wireTimeout {
						wireOnce.Do(func() {
							close(wireSeen)
							cluster.SleepControl(func() { <-wireRelease })
						})
					}
				}
				return nil, nil, false
			})
			b := e.Cfg(func(context.Context, *kgo.Record) error { return nil })
			b.Ordering = tc.order
			harness.Start(t, ctx, b)
			t.Cleanup(free)
			t.Cleanup(freeWire) // run before the Start cleanups wait for the Runs
			a.Until(t, "A's rejoin to be in flight", func() bool { return closed(held) })

			wave1 := e.Committed(t)
			e.Produce(t, "during", 2) // A still owns both partitions
			a.Until(t, "A settled a record during rejoin", func() bool { return closed(settled) })
			if !tc.slow {
				pause(ctx, time.Second)
			} else {
				// Keep the join blocked longer than the old 10s commit and
				// 5s leave limits, after A actually settled work.
				pause(ctx, 16*time.Second)
			}
			if stream {
				select {
				case err := <-commits:
					if !errors.Is(err, kerr.RebalanceInProgress) {
						t.Fatalf("streaming commit during held join = %v, want rebalance error", err)
					}
					t.Logf("streaming commit during held join: %v, requests: %d", err, aCommits.Load())
				default:
					t.Fatal("streaming did not try committing while JoinGroup was held")
				}
				free()
				a.Until(t, "streaming partitions drained after slow join", func() bool { return e.Drained(t) })
				if !a.Running() || aLeaves.Load() != 0 {
					t.Fatalf("streaming A running=%v, leaves=%d", a.Running(), aLeaves.Load())
				}
				return
			}
			if tc.joinTimeout {
				select {
				case err := <-commits:
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("commit after join budget = %v, want deadline", err)
					}
				default:
					t.Fatal("join outlasted budget without commit timeout")
				}
				free()
				if err := a.Wait(t, harness.WaitFor); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Run after join budget = %v, want deadline", err)
				}
				return
			}
			var early error
			select {
			case early = <-commits:
				t.Errorf("commit returned %v while A's join was in flight", early)
			default:
			}
			if got := e.Committed(t); !maps.Equal(got, wave1) {
				t.Errorf("committed %v while join held, want still %v", got, wave1)
			}
			if aCommits.Load() != 0 {
				t.Errorf("A sent %d OffsetCommit requests while join held", aCommits.Load())
			}
			if early != nil {
				free()
				err := a.Wait(t, harness.WaitFor)
				groups, describeErr := kadm.NewClient(cl).DescribeGroups(ctx, e.Group)
				ghost := slices.ContainsFunc(groups[e.Group].Members, func(m kadm.DescribedGroupMember) bool { return m.MemberID == aID })
				t.Logf("Run returned %v, LeaveGroup requests for A: %d, A still in group: %v, describe error: %v", err, aLeaves.Load(), ghost, describeErr)
				t.FailNow()
			}
			if tc.cancelWaiting {
				cancelledAt := time.Now()
				a.Cancel()
				select {
				case err := <-commits:
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("commit after cancel with join held = %v, want deadline", err)
					}
					t.Logf("cancelled commit returned in %s", time.Since(cancelledAt))
				case <-time.After(12 * time.Second):
					t.Fatal("commit wait exceeded shutdown deadline")
				}
				free()
				if err := a.Wait(t, harness.WaitFor); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Run after cancel = %v, want deadline", err)
				}
				return
			}
			free()
			if tc.wireTimeout {
				select {
				case <-wireSeen:
				case <-time.After(5 * time.Second):
					t.Fatal("no OffsetCommit after release of join")
				}
				select {
				case err := <-commits:
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("held wire commit = %v, want deadline", err)
					}
				case <-time.After(12 * time.Second):
					t.Fatal("wire commit exceeded deadline")
				}
				freeWire()
				if err := a.Wait(t, harness.WaitFor); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Run after held wire commit = %v, want deadline", err)
				}
				return
			}
			select {
			case err := <-commits:
				if err != nil {
					t.Fatalf("commit after join = %v, want nil", err)
				}
			case <-ctx.Done():
				t.Fatal("commit never completed")
			}
			a.Until(t, "partitions drained after join", func() bool { return e.Drained(t) })
			if !a.Running() || aLeaves.Load() != 0 {
				t.Fatalf("A running=%v, leaves=%d, want running with no leave", a.Running(), aLeaves.Load())
			}
			if precommits.Load() == 0 {
				t.Fatal("caller pre-commit callback was skipped")
			}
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
