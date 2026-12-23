package offsetkeeper_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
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

const (
	// sustainedParts and sustainedPerPart are the backlog of the BenchmarkSustained
	// baseline: 12 partitions with 1000 records each, preloaded behind the gate.
	sustainedParts   = 12
	sustainedPerPart = 1000
	sustainedHandle  = 2 * time.Millisecond
	// The restored pre-streaming case: 40k records over four partitions, ten
	// thousand per partition, many partition windows deep, with the original
	// 5ms handler. It is the fast-handler and multi-window counterexample the
	// single-window 12 x 1000 case cannot be: a regression that only shows once
	// the backlog outlives the window is invisible there.
	wideParts   = 4
	widePerPart = 10000
	wideHandle  = 5 * time.Millisecond
)

// BenchmarkSustained is the backlog capacity gate, matched across orderings:
// sustainedParts x sustainedPerPart 256 B records are produced behind a closed
// gate, then the gate opens and the time until the group has committed all of
// it is measured, with the peak and mean number of partitions that had a
// handler in flight, and the lag to zero. MaxConcurrency is 64 for both, and
// PartitionWindow stays its default, 1000, so that the same file measures the
// baseline. ByPartition runs one record of a partition at a time, so its
// backlog drains at one handler per partition; ByKey spreads each partition
// over its keys. Run both with -benchtime=1x -count=10 and benchstat them; the
// 0 ms and single-partition cases below check the fast-handler and serial
// regressions, and the 4-partition 40k case restores the multi-window backlog
// the streaming change replaced.
func BenchmarkSustained(b *testing.B) {
	for _, o := range []struct {
		name string
		ord  offsetkeeper.Ordering
	}{{"ByPartition", offsetkeeper.ByPartition}, {"ByKey", offsetkeeper.ByKey}} {
		b.Run(o.name, func(t *testing.B) { benchSustained(t, o.ord, sustainedParts, sustainedPerPart, sustainedHandle) })
	}
	for _, tc := range []struct {
		parts  int32
		per    int32
		handle time.Duration
	}{{1, sustainedPerPart, sustainedHandle}, {sustainedParts, sustainedPerPart, 0}, {wideParts, widePerPart, wideHandle}} {
		for _, o := range []struct {
			name string
			ord  offsetkeeper.Ordering
		}{{"ByPartition", offsetkeeper.ByPartition}, {"ByKey", offsetkeeper.ByKey}} {
			b.Run(fmt.Sprintf("%s/p%d/handle%s", o.name, tc.parts, tc.handle), func(t *testing.B) {
				benchSustained(t, o.ord, tc.parts, tc.per, tc.handle)
			})
		}
	}
}

func benchSustained(b *testing.B, ord offsetkeeper.Ordering, parts, perPart int32, handle time.Duration) {
	brokers := testenv.Brokers(b)
	topic, group := testenv.Topic(b, brokers, parts), testenv.Group(b)
	var gate atomic.Pointer[chan struct{}]
	closed := make(chan struct{})
	gate.Store(&closed)
	var mu sync.Mutex // guards active, peak, samples
	active := map[int32]int{}
	peak := 0
	var samples []int
	cfg := offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic}, MaxAttempts: 3,
		Ordering: ord, MaxConcurrency: 64, PartitionWindow: 1000,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Handler: func(ctx context.Context, r *kgo.Record) error {
			if r.Key == nil { // the warm-up records
				return nil
			}
			select {
			case <-*gate.Load():
			case <-ctx.Done():
				return ctx.Err()
			}
			mu.Lock()
			active[r.Partition]++
			peak = max(peak, len(active))
			mu.Unlock()
			defer func() {
				mu.Lock()
				active[r.Partition]--
				if active[r.Partition] == 0 {
					delete(active, r.Partition) // a finished partition is not active
				}
				mu.Unlock()
			}()
			if handle > 0 {
				select {
				case <-time.After(handle):
					return nil
				case <-ctx.Done():
					return ctx.Err()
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
	var want int64
	produce := func(rs []*kgo.Record) {
		if err := cl.ProduceSync(ctx, rs...).FirstErr(); err != nil {
			b.Fatal(err)
		}
		want += int64(len(rs))
	}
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
	rng := rand.New(rand.NewPCG(1, 2))
	value := make([]byte, benchSize)
	records := int(parts) * int(perPart)
	warm := make([]*kgo.Record, parts)
	for i := range warm {
		warm[i] = &kgo.Record{Topic: topic, Partition: int32(i), Value: value}
	}
	produce(warm)
	wait() // the group join and assignment are not part of the measurement

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		held := make(chan struct{})
		gate.Store(&held)
		rs := make([]*kgo.Record, records)
		for i := range rs {
			rs[i] = &kgo.Record{Topic: topic, Partition: int32(i) % parts, Key: fmt.Appendf(nil, "key-%d", rng.IntN(benchKeys)), Value: value}
		}
		produce(rs) // the backlog is preloaded behind the closed gate
		stop, sampled := make(chan struct{}), make(chan struct{})
		go func() { // sample the partitions with a handler in flight, once a ms
			defer close(sampled)
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tick.C:
					mu.Lock()
					samples = append(samples, len(active))
					mu.Unlock()
				}
			}
		}()
		b.StartTimer()
		close(held)
		// The sampler stops even when wait fails: b.Fatal unwinds this
		// goroutine, and the deferred close ends the ticker instead of leaving
		// it accumulating samples for the rest of the run.
		func() {
			defer close(stop)
			wait() // the lag to zero: every record committed
		}()
		b.StopTimer()
		<-sampled
	}
	mu.Lock()
	defer mu.Unlock()
	mean := 0.0
	for _, s := range samples {
		mean += float64(s)
	}
	if len(samples) > 0 {
		mean /= float64(len(samples))
	}
	b.ReportMetric(float64(records*b.N)/b.Elapsed().Seconds(), "records/s")
	b.ReportMetric(float64(peak), "peak-active-parts")
	b.ReportMetric(mean, "mean-active-parts")
}

const (
	// barrierRate keeps every case below saturation, so latency shows blocking and
	// not a backlog that only grows. 1ms handlers on one partition serially take
	// about 20% of the time; with one key in 64 at 100ms about 55%; that key's own
	// lane about 31%. ByKey control has well under one handler in flight on average.
	barrierRate   = 200 // records/s, all partitions together
	barrierWindow = 5 * time.Second
	barrierKeys   = 64
	barrierSlow   = 0 // index of the key that stalls
)

// BenchmarkBarrier measures per-record latency (handler start minus the
// producer's CreateTime, which has millisecond resolution; producer and consumer
// share a clock) under an open-loop producer: records are sent on a fixed
// schedule whether or not earlier ones have been handled. Keys are uniform over
// barrierKeys with a fixed seed, and a key always goes to the same partition. In
// load=stall one key's handler takes 100ms and all others 1ms; fast-* metrics
// cover the other 63 keys in both loads, so control and stall compare like with
// like. ByKey runs at the gate's MaxConcurrency 64 and PartitionWindow 1000, the
// default, left unset so that this file also compiles against v0.4.
// ns/op is the window length and means nothing. Use -benchtime=1x.
func BenchmarkBarrier(b *testing.B) {
	for _, parts := range []int32{1, 4} {
		for _, load := range []struct {
			name string
			slow time.Duration
		}{{"control", time.Millisecond}, {"stall", 100 * time.Millisecond}} {
			for _, o := range []struct {
				name string
				ord  offsetkeeper.Ordering
			}{{"ByPartition", offsetkeeper.ByPartition}, {"ByKey", offsetkeeper.ByKey}} {
				b.Run(fmt.Sprintf("p=%d/load=%s/order=%s", parts, load.name, o.name), func(b *testing.B) {
					benchBarrier(b, parts, load.slow, o.ord)
				})
			}
		}
	}
}

func benchBarrier(b *testing.B, parts int32, slow time.Duration, ord offsetkeeper.Ordering) {
	brokers := testenv.Brokers(b)
	topic, group := testenv.Topic(b, brokers, parts), testenv.Group(b)
	slowKey := strconv.Itoa(barrierSlow)
	var mu sync.Mutex // guards fast, lagging and produceErr
	var fast, lagging []time.Duration
	var produceErr error
	cfg := offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic}, Ordering: ord, PartitionWindow: 1000,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Handler: func(ctx context.Context, r *kgo.Record) error {
			lat := time.Since(r.Timestamp)
			d := time.Millisecond
			if r.Key != nil { // the warm-up records are keyless
				mu.Lock()
				if string(r.Key) == slowKey {
					d = slow
					lagging = append(lagging, lat)
				} else {
					fast = append(fast, lat)
				}
				mu.Unlock()
			}
			select {
			case <-time.After(d):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	if ord == offsetkeeper.ByKey {
		cfg.MaxConcurrency = 64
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

	// No linger: kgo's default would add its wait to every measured latency.
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerLinger(0))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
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
		warm[i] = &kgo.Record{Topic: topic, Partition: int32(i)}
	}
	if err := cl.ProduceSync(ctx, warm...).FirstErr(); err != nil {
		b.Fatal(err)
	}
	want = int64(parts)
	wait() // the group join and assignment are not part of the measurement

	const records = int(barrierRate * barrierWindow / time.Second)
	rng := rand.New(rand.NewPCG(1, 2))
	value := make([]byte, benchSize)
	var elapsed time.Duration // first produce to last commit
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StartTimer()
		start := time.Now()
		for i := range records {
			select { // a time already past fires at once, so a late send does not shift the schedule
			case <-time.After(time.Until(start.Add(time.Duration(i) * time.Second / barrierRate))):
			case <-ctx.Done():
				b.Fatal(ctx.Err())
			}
			k := rng.IntN(barrierKeys)
			cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: int32(k) % parts, Key: []byte(strconv.Itoa(k)), Value: value}, func(_ *kgo.Record, err error) {
				if err != nil {
					mu.Lock()
					produceErr = err
					mu.Unlock()
				}
			})
		}
		b.StopTimer() // the drain is untimed, but its records' latencies count
		if err := cl.Flush(ctx); err != nil {
			b.Fatal(err)
		}
		mu.Lock()
		err := produceErr
		mu.Unlock()
		if err != nil {
			b.Fatal(err)
		}
		want += int64(records)
		wait()
		elapsed += time.Since(start)
	}

	mu.Lock()
	defer mu.Unlock()
	if got := len(fast) + len(lagging); got != records*b.N {
		b.Fatalf("handled %d records, want %d: a redelivery would skew the percentiles", got, records*b.N)
	}
	ms := func(s []time.Duration, p float64) float64 {
		return float64(percentile(s, p)) / float64(time.Millisecond)
	}
	b.ReportMetric(ms(fast, 0.50), "fast-p50-ms")
	b.ReportMetric(ms(fast, 0.99), "fast-p99-ms")
	b.ReportMetric(ms(fast, 1), "fast-max-ms")
	if slow > time.Millisecond {
		b.ReportMetric(ms(lagging, 0.99), "slow-p99-ms")
	}
	b.ReportMetric(float64(records*b.N)/elapsed.Seconds(), "records/s")
}

// percentile returns the nearest-rank p-quantile (0 < p <= 1) of s, which must
// not be empty. It sorts s.
func percentile(s []time.Duration, p float64) time.Duration {
	slices.Sort(s)
	return s[int(math.Ceil(p*float64(len(s))))-1]
}

func TestPercentile(t *testing.T) {
	s := make([]time.Duration, 200)
	for i := range s {
		s[i] = time.Duration(200 - i) // 200 down to 1
	}
	for p, want := range map[float64]time.Duration{0.50: 100, 0.99: 198, 1: 200} {
		if got := percentile(s, p); got != want {
			t.Errorf("percentile(1..200, %v) = %d, want %d", p, got, want)
		}
	}
}
