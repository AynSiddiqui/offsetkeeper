package offsetkeeper_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

const (
	benchRecords = 400 // per iteration, one poll batch or two
	benchKeys    = 1000
	benchSize    = 256
	benchTimeout = 2 * time.Minute // per sub-benchmark: a stuck Run fails the case, not the whole run
)

// BenchmarkKeyLanes compares ByKey with ByPartition. The Run, its group join and
// its topic live for the whole sub-benchmark; after an untimed warm-up each
// iteration times producing benchRecords records until the group has committed
// them all. The produce is timed too: the consumer handles records while it is
// still running, so leaving it out would flatter the faster case.
// Handler cost is a timer wait (no time.Sleep), 5ms or 0. Use -benchtime=5x so the
// iteration count is the same for every case; record the settings (docs/STYLE.md).
func BenchmarkKeyLanes(b *testing.B) {
	for _, parts := range []int32{4, 16} {
		for _, hd := range []time.Duration{5 * time.Millisecond, 0} {
			for _, keys := range []string{"uniform", "hot80", "keyless"} {
				for _, o := range []struct {
					name string
					ord  offsetkeeper.Ordering
				}{{"ByPartition", offsetkeeper.ByPartition}, {"ByKey", offsetkeeper.ByKey}} {
					b.Run(fmt.Sprintf("p%d/handle%s/%s/%s", parts, hd, keys, o.name), func(b *testing.B) {
						benchLanes(b, parts, hd, keys, o.ord, 0)
					})
				}
			}
		}
	}
	for _, mc := range []int{1, 16, 64, 256} { // MaxConcurrency sweep
		b.Run(fmt.Sprintf("p4/handle5ms/uniform/ByKey/conc%d", mc), func(b *testing.B) {
			benchLanes(b, 4, 5*time.Millisecond, "uniform", offsetkeeper.ByKey, mc)
		})
	}
}

func benchLanes(b *testing.B, parts int32, handle time.Duration, keys string, ord offsetkeeper.Ordering, maxConc int) {
	brokers := testenv.Brokers(b)
	topic, group := testenv.Topic(b, brokers, parts), testenv.Group(b)
	cfg := offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic}, MaxAttempts: 3,
		Ordering: ord, MaxConcurrency: maxConc,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Handler: func(ctx context.Context, _ *kgo.Record) error {
			if handle > 0 {
				select {
				case <-time.After(handle):
				case <-ctx.Done():
				}
			}
			return nil
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), benchTimeout)
	var runErr error
	runDone := make(chan struct{})
	go func() { runErr = offsetkeeper.Run(ctx, cfg); close(runDone) }()
	b.Cleanup(func() {
		cancel()
		<-runDone
		if runErr != nil {
			b.Errorf("Run returned %v", runErr)
		}
	})

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	rng := rand.New(rand.NewPCG(1, 2))
	value := make([]byte, benchSize)
	var want int64
	wait := func() {
		for committed(ctx, b, adm, group, topic) < want {
			select {
			case <-time.After(2 * time.Millisecond):
			case <-runDone:
				b.Fatalf("Run stopped early: %v", runErr)
			case <-ctx.Done():
				b.Fatalf("not all records committed within %s", benchTimeout)
			}
		}
	}
	warm := make([]*kgo.Record, parts)
	for i := range warm {
		warm[i] = &kgo.Record{Topic: topic, Partition: int32(i), Value: value}
	}
	if err := cl.ProduceSync(ctx, warm...).FirstErr(); err != nil {
		b.Fatal(err)
	}
	want = int64(parts)
	wait() // the group join and assignment are not part of the measurement

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		rs := make([]*kgo.Record, benchRecords)
		for i := range rs {
			rs[i] = &kgo.Record{Topic: topic, Partition: int32(i) % parts, Value: value}
			switch {
			case keys == "uniform":
				rs[i].Key = fmt.Appendf(nil, "key-%d", rng.IntN(benchKeys))
			case keys == "hot80" && rng.IntN(10) < 8:
				rs[i].Key = []byte("hot")
			case keys == "hot80":
				rs[i].Key = fmt.Appendf(nil, "key-%d", rng.IntN(benchKeys))
			} // keyless: nil key
		}
		want += benchRecords
		b.StartTimer()
		if err := cl.ProduceSync(ctx, rs...).FirstErr(); err != nil {
			b.Fatal(err)
		}
		wait()
	}
	b.ReportMetric(float64(benchRecords*b.N)/b.Elapsed().Seconds(), "records/s")
}

func committed(ctx context.Context, b *testing.B, adm *kadm.Client, group, topic string) (n int64) {
	b.Helper()
	resp, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		b.Fatal(err)
	}
	for _, o := range resp[topic] {
		if o.At > 0 {
			n += o.At
		}
	}
	return n
}
