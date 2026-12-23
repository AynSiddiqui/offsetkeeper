package offsetkeeper_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// seenRec is one handler call.
type seenRec struct {
	topic     string
	partition int32
	offset    int64
}

// pollLog records handler calls as topic/partition/offset, in call order.
type pollLog struct {
	mu sync.Mutex
	xs []seenRec
}

func (l *pollLog) add(r *kgo.Record) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.xs = append(l.xs, seenRec{r.Topic, r.Partition, r.Offset})
}

// count returns how many calls hit topic/partition.
func (l *pollLog) count(topic string, partition int32) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, x := range l.xs {
		if x.topic == topic && x.partition == partition {
			n++
		}
	}
	return n
}

// offsets lists the offsets called for topic/partition, in call order.
func (l *pollLog) offsets(topic string, partition int32) []int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []int64
	for _, x := range l.xs {
		if x.topic == topic && x.partition == partition {
			out = append(out, x.offset)
		}
	}
	return out
}

// TestStreamCrossPollProgress proves that an eligible ByPartition Run streams
// across polls (docs/CONTRACT.md G2): while a record of one partition is held,
// records of other partitions, including ones that arrive only in a later poll,
// are handled and their checkpoints reach their ends, and the held partition
// stays strictly serial with no successor of the held record starting. A
// fallback client (forced with a no-op revoke callback) keeps the batch
// behaviour: the later poll waits for the held batch.
func TestStreamCrossPollProgress(t *testing.T) {
	for name, fallback := range map[string]bool{
		"streaming":      false,
		"fallback waits": true,
	} {
		t.Run(name, func(t *testing.T) {
			if !fallback && testenv.ConsumerProtocol() {
				t.Skip("KIP-848 runs the batch path (ServerSideBalancer); streaming is not eligible")
			}
			brokers := testenv.Brokers(t)
			t1, t2 := testenv.Topic(t, brokers, 2), testenv.Topic(t, brokers, 1) // t2/0 shares A's partition number
			group := testenv.Group(t)
			const nA, nBC = 600, 5 // nA is more than one poll of maxPollRecords
			var rs []*kgo.Record
			for i := range nA {
				r := &kgo.Record{Topic: t1, Partition: 0, Value: fmt.Appendf(nil, "a-%d", i)}
				switch i % 3 { // nil, empty and distinct keys all share the one lane
				case 1:
					r.Key = []byte{}
				case 2:
					r.Key = fmt.Appendf(nil, "k-%d", i)
				}
				rs = append(rs, r)
			}
			for i := range nBC {
				rs = append(rs,
					&kgo.Record{Topic: t1, Partition: 1, Value: fmt.Appendf(nil, "b-%d", i)},
					&kgo.Record{Topic: t2, Partition: 0, Value: fmt.Appendf(nil, "c-%d", i)})
			}
			testenv.Produce(t, brokers, rs[:nA]...)

			started, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			free := func() { releaseOnce.Do(func() { close(release) }) }
			var log pollLog
			var startedOnce sync.Once
			cfg := offsetkeeper.Config{
				Brokers: brokers, Group: group, Topics: []string{t1, t2},
				MaxAttempts: 3, Backoff: time.Millisecond,
				Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
				ClientOpts: testenv.GroupOpts(),
				// The streaming subtest streams; the fallback pins with a callback.
				PartitionWindow: 1000,
				Handler: func(_ context.Context, r *kgo.Record) error {
					log.add(r)
					if r.Topic == t1 && r.Partition == 0 && r.Offset == 0 {
						startedOnce.Do(func() { close(started) })
						<-release
					}
					return nil
				},
			}
			if fallback {
				cfg.ClientOpts = append(cfg.ClientOpts, kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {}))
			}
			ctx := harness.Ctx(t)
			r := harness.Start(t, ctx, cfg)
			t.Cleanup(free) // runs before Start's cleanup waits for Run
			select {
			case <-started:
			case <-time.After(30 * time.Second):
				t.Fatal("offset 0 of t1/0 never started")
			}
			// B and C are produced only after A0 started: they arrive in a
			// later poll than A0's.
			testenv.Produce(t, brokers, rs[nA:]...)

			committed := func() map[int32]int64 {
				c1, c2 := testenv.Committed(t, brokers, group, t1), testenv.Committed(t, brokers, group, t2)
				return map[int32]int64{0: c1[0], 1: c1[1], 2: c2[0]} // 2 stands for t2/0
			}
			drained := func() bool {
				c := committed()
				return c[0] == nA && c[1] == nBC && c[2] == nBC
			}
			if !fallback {
				// B and C progress and commit while A0 is held; A does not.
				testenv.Eventually(t, harness.WaitFor, func() bool {
					c := committed()
					return c[1] == nBC && c[2] == nBC && c[0] == 0
				}, "B and C handled and committed while A0 is held, A not past offset 0")
				pause(ctx, time.Second) // negative window: no successor of A0 may start
				if n := log.count(t1, 0); n != 1 {
					t.Errorf("%d records of t1/0 handled while A0 was held, want only offset 0", n)
				}
			} else {
				pause(ctx, 2*time.Second) // negative window: the batch waits for A0
				if n := log.count(t1, 1); n != 0 {
					t.Errorf("%d records of t1/1 handled while the batch is held, want none", n)
				}
				if n := log.count(t2, 0); n != 0 {
					t.Errorf("%d records of t2/0 handled while the batch is held, want none", n)
				}
			}
			free()
			testenv.Eventually(t, harness.WaitFor, drained, "everything drained")
			r.Cancel()
			if err := r.Wait(t, harness.WaitFor); err != nil {
				t.Fatalf("Run = %v, want nil", err)
			}
			want := make([]int64, nA)
			for i := range want {
				want[i] = int64(i)
			}
			if got := log.offsets(t1, 0); !slices.Equal(got, want) {
				t.Errorf("t1/0 offsets handled = %v..., want 0..%d in order", got[:min(len(got), 8)], nA-1)
			}
		})
	}
}

// TestStreamDLQHoldBlocksOnlyItsPartition: a dead letter in flight stalls only
// its own partition: the failed record's successor and checkpoint wait for the
// DLQ ack, while another partition keeps progressing and committing. Releasing
// the dead letter settles the record and the partition goes on.
func TestStreamDLQHoldBlocksOnlyItsPartition(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("holds the Produce response with kfake's SleepControl; a real broker cannot be told to")
	}
	cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
	brokers := cluster.ListenAddrs()
	topic, dlqTopic, group := testenv.Topic(t, brokers, 2), testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers,
		&kgo.Record{Topic: topic, Partition: 0, Value: []byte("a0")},
		&kgo.Record{Topic: topic, Partition: 0, Value: []byte("a1")},
		&kgo.Record{Topic: topic, Partition: 1, Value: []byte("b0")})

	held, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	free := func() { releaseOnce.Do(func() { close(release) }) }
	var once sync.Once
	cluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		once.Do(func() {
			close(held)
			cluster.SleepControl(func() { <-release })
		})
		return nil, nil, false
	})
	var c harness.Calls
	cfg := offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic},
		DLQTopic: dlqTopic, MaxAttempts: 1,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		ClientOpts: testenv.GroupOpts(),
		// ByPartition streams only with a window set.
		PartitionWindow: 1000,
		Handler: func(_ context.Context, r *kgo.Record) error {
			c.Add(r, "")
			if string(r.Value) == "a0" {
				return harness.ErrBoom
			}
			return nil
		},
	}
	r := harness.Start(t, ctx, cfg)
	t.Cleanup(free) // runs before Start's cleanup waits for Run
	select {
	case <-held:
	case <-time.After(30 * time.Second):
		t.Fatal("the dead letter never reached the broker")
	}
	// B finishes while the dead letter is in flight; A stalls behind it.
	testenv.Eventually(t, harness.WaitFor, func() bool {
		return testenv.Committed(t, brokers, group, topic)[1] == 1
	}, "partition 1 committed while the dead letter is in flight")
	pause(ctx, time.Second) // negative window: A does not pass the dead letter
	if n := c.Count(func(s harness.Seen) bool { return s.Partition == 0 && s.Offset == 1 }); n != 0 {
		t.Errorf("%d calls at a1 while a0's dead letter is unsettled, want none", n)
	}
	if got := testenv.Committed(t, brokers, group, topic)[0]; got != 0 {
		t.Errorf("partition 0 committed %d, want nothing past the dead letter", got)
	}
	free()
	testenv.Eventually(t, harness.WaitFor, func() bool {
		c0 := testenv.Committed(t, brokers, group, topic)
		return c0[0] == 2 && c0[1] == 1
	}, "partition 0 drained after the dead letter was acked")
	if got := len(testenv.Records(t, brokers, dlqTopic)); got != 1 {
		t.Errorf("DLQ has %d records, want 1", got)
	}
	r.Cancel()
	if err := r.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}
