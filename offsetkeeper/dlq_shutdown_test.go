package offsetkeeper_test

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// A cancel that lands while the DLQ produce is in flight never commits past an
// unacked record. Offsets 0, 1, 2 share a key; 1 is dead-lettered and the cancel
// arrives while the broker holds the produce response, or just after the ack.
func TestShutdownDuringDLQProduce(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("holds the Produce response with kfake's SleepControl; a real broker cannot be told to")
	}
	for _, tc := range []struct {
		name        string
		afterAck    bool    // cancel after the client has the ack, not before the response
		reject      bool    // the held response is NOT_ENOUGH_REPLICAS
		committed   int64   // after the first Run returned
		dlqRecords  int     // written by the first Run
		redelivered []int64 // handled by the second Run
	}{
		{name: "cancel before a response that rejects", reject: true, committed: 1, redelivered: []int64{1, 2}},
		{name: "cancel before a response that acks", committed: 2, dlqRecords: 1, redelivered: []int64{2}},
		{name: "cancel after the ack", afterAck: true, committed: 2, dlqRecords: 1, redelivered: []int64{2}},
	} {
		for ordering, o := range map[string]offsetkeeper.Ordering{"ByPartition": offsetkeeper.ByPartition, "ByKey": offsetkeeper.ByKey} {
			t.Run(tc.name+"/"+ordering, func(t *testing.T) {
				cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
				brokers := cluster.ListenAddrs()
				e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 1), Group: testenv.Group(t), Partitions: 1}
				dlqTopic := testenv.Topic(t, brokers, 1)
				e.ProduceKeyed(t, 0, "a", "a", "a")

				held, release := make(chan struct{}), make(chan struct{})
				var releaseOnce sync.Once
				free := func() { releaseOnce.Do(func() { close(release) }) }
				var first harness.Calls
				cfg := e.Cfg(func(_ context.Context, rec *kgo.Record) error {
					first.Add(rec, "")
					if rec.Offset == 1 {
						return harness.ErrBoom
					}
					return nil
				})
				cfg.Ordering, cfg.DLQTopic, cfg.MaxAttempts = o, dlqTopic, 1
				if tc.afterAck {
					g := &ackGate{topic: dlqTopic, held: held, release: release}
					cfg.ClientOpts = append(cfg.ClientOpts, kgo.WithHooks(g))
				} else {
					var once sync.Once // installed after ProduceKeyed: the next Produce is the dead letter
					cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (resp kmsg.Response, err error, handled bool) {
						once.Do(func() {
							close(held)
							cluster.SleepControl(func() { <-release })
							if tc.reject {
								resp, handled = rejectProduce(req, kerr.NotEnoughReplicas), true
							}
						})
						return resp, err, handled
					})
				}

				r := harness.Start(t, ctx, cfg)
				t.Cleanup(free) // runs before Start's cleanup waits for Run
				r.Until(t, "the dead letter in flight", func() bool { return closed(held) })
				r.Cancel()
				if got := e.Committed(t); got[0] > 1 {
					t.Errorf("committed %v while the dead letter is unsettled", got)
				}
				pause(ctx, 100*time.Millisecond) // negative window: a Run that stops waiting for the produce would exit
				if !r.Running() {
					t.Fatalf("Run returned %v with the DLQ produce still in flight", r.Err)
				}
				free()
				if err := r.Wait(t, harness.WaitFor); err != nil {
					t.Fatalf("Run returned %v, want nil after the cancel", err)
				}
				if got := e.Committed(t)[0]; got != tc.committed {
					t.Errorf("committed %d, want %d", got, tc.committed)
				}
				if got := len(testenv.Records(t, brokers, dlqTopic)); got != tc.dlqRecords {
					t.Errorf("DLQ has %d records, want %d", got, tc.dlqRecords)
				}
				if n := first.Offset(2); n != 0 {
					t.Errorf("offset 2 handled %d times after the cancel", n)
				}

				var second harness.Calls
				again := e.Cfg(func(_ context.Context, rec *kgo.Record) error { second.Add(rec, ""); return nil })
				again.Ordering = o
				r2 := harness.Start(t, ctx, again)
				r2.Until(t, "partition drained", func() bool { return e.Drained(t) })
				if got := second.Offsets(0); !slices.Equal(got, tc.redelivered) {
					t.Errorf("second Run handled offsets %v, want %v", got, tc.redelivered)
				}
			})
		}
	}
}

// rejectProduce answers every partition of req with code.
func rejectProduce(req kmsg.Request, code *kerr.Error) kmsg.Response {
	resp := req.ResponseKind().(*kmsg.ProduceResponse)
	for _, rt := range req.(*kmsg.ProduceRequest).Topics {
		st := kmsg.NewProduceResponseTopic()
		st.Topic, st.TopicID = rt.Topic, rt.TopicID
		for _, rp := range rt.Partitions {
			sp := kmsg.NewProduceResponseTopicPartition()
			sp.Partition, sp.ErrorCode = rp.Partition, code.Code
			st.Partitions = append(st.Partitions, sp)
		}
		resp.Topics = append(resp.Topics, st)
	}
	return resp
}

// The DLQ write is acked before the source commit, so a stop between the two
// (here failed commits, which a crash looks like to the broker) writes a second
// dead letter for the same source record on redelivery. A failed background
// commit does not promise the stop leaves no checkpoint: the final commit may
// still land, so the duplicate case fails every commit of the first Run.
func TestDLQDuplicatedWhenCommitIsLost(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("injects an OffsetCommit failure with kfake's ControlKey; a real broker cannot be told to fail")
	}
	// failCommits refuses OffsetCommit while on; it returns the func that lifts
	// the fault. With onlyFirst, just the first request is refused.
	failCommits := func(cluster *kfake.Cluster, onlyFirst bool) (lift func()) {
		var on atomic.Bool
		on.Store(true)
		cluster.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			refuse := on.Load()
			if onlyFirst {
				on.Store(false)
			}
			if !refuse {
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
			for _, rt := range req.(*kmsg.OffsetCommitRequest).Topics {
				st := kmsg.NewOffsetCommitResponseTopic()
				st.Topic, st.TopicID = rt.Topic, rt.TopicID
				for _, rp := range rt.Partitions {
					sp := kmsg.NewOffsetCommitResponseTopicPartition()
					sp.Partition, sp.ErrorCode = rp.Partition, kerr.OffsetMetadataTooLarge.Code
					st.Partitions = append(st.Partitions, sp)
				}
				resp.Topics = append(resp.Topics, st)
			}
			return resp, nil, true
		})
		return func() { on.Store(false) }
	}
	t.Run("every commit of the first Run fails", func(t *testing.T) {
		cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
		brokers := cluster.ListenAddrs()
		e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 1), Group: testenv.Group(t), Partitions: 1}
		dlqTopic := testenv.Topic(t, brokers, 1)
		e.Produce(t, "r", 1)
		lift := failCommits(cluster, false)

		cfg := e.Cfg(func(context.Context, *kgo.Record) error { return harness.ErrBoom })
		cfg.DLQTopic, cfg.MaxAttempts = dlqTopic, 1
		if err := harness.Start(t, ctx, cfg).Wait(t, harness.WaitFor); !errors.Is(err, kerr.OffsetMetadataTooLarge) {
			t.Fatalf("first Run returned %v, want the commit error", err)
		}
		if got := e.Committed(t); len(got) != 0 {
			t.Errorf("checkpoint %v though every commit of the first Run failed", got)
		}
		lift() // only after the error: the restart must redeliver

		// The redelivered record fails again and is dead-lettered a second time;
		// with the fault lifted its commit lands.
		again := e.Cfg(func(context.Context, *kgo.Record) error { return harness.ErrBoom })
		again.DLQTopic, again.MaxAttempts = dlqTopic, 1
		r2 := harness.Start(t, ctx, again)
		r2.Until(t, "partition drained", func() bool { return e.Drained(t) })

		recs := testenv.Records(t, brokers, dlqTopic)
		if len(recs) != 2 {
			t.Fatalf("DLQ has %d records, want 2", len(recs))
		}
		for _, h := range []string{"offsetkeeper.source.topic", "offsetkeeper.source.partition", "offsetkeeper.source.offset"} {
			first, ok := harness.Header(recs[0], h)
			if second, _ := harness.Header(recs[1], h); !ok || first != second {
				t.Errorf("header %s = %q then %q, want the same source coordinates", h, first, second)
			}
		}
	})
	t.Run("first refused, final succeeds", func(t *testing.T) {
		cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
		brokers := cluster.ListenAddrs()
		e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 1), Group: testenv.Group(t), Partitions: 1}
		dlqTopic := testenv.Topic(t, brokers, 1)
		e.Produce(t, "r", 1)
		failCommits(cluster, true) // the background attempt is refused; the final commit lands

		cfg := e.Cfg(func(context.Context, *kgo.Record) error { return harness.ErrBoom })
		cfg.DLQTopic, cfg.MaxAttempts = dlqTopic, 1
		if err := harness.Start(t, ctx, cfg).Wait(t, harness.WaitFor); !errors.Is(err, kerr.OffsetMetadataTooLarge) {
			t.Fatalf("first Run returned %v, want the refused background commit", err)
		}
		if got := e.Committed(t); got[0] != 1 {
			t.Errorf("checkpoint %d, want 1: the final commit landed after the fatal background error", got[0])
		}

		var second harness.Calls
		again := e.Cfg(func(_ context.Context, rec *kgo.Record) error { second.Add(rec, ""); return nil })
		r2 := harness.Start(t, ctx, again)
		pause(ctx, time.Second) // negative window: nothing was left to redeliver
		if n := second.Total(); n != 0 {
			t.Errorf("%d records handled by the second Run, want none", n)
		}
		r2.Cancel()
		if err := r2.Wait(t, harness.WaitFor); err != nil {
			t.Fatalf("second Run = %v, want nil", err)
		}
		if got := len(testenv.Records(t, brokers, dlqTopic)); got != 1 {
			t.Errorf("DLQ has %d records, want 1: the settled record was never redelivered", got)
		}
	})
}
