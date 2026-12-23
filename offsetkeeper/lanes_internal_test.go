package offsetkeeper

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestConfigOrderingValidation(t *testing.T) {
	for name, tc := range map[string]struct {
		mut   func(*Config)
		field string
	}{
		"unknown ordering":         {func(c *Config) { c.Ordering = 9 }, "Config.Ordering"},
		"negative max concurrency": {func(c *Config) { c.MaxConcurrency = -1 }, "Config.MaxConcurrency"},
		"negative window":          {func(c *Config) { c.PartitionWindow = -1 }, "Config.PartitionWindow"},
		"negative drain":           {func(c *Config) { c.DrainTimeout = -time.Second }, "Config.DrainTimeout"},
	} {
		c := validConfig()
		tc.mut(&c)
		if _, err := c.withDefaults(); err == nil || !strings.Contains(err.Error(), tc.field) {
			t.Errorf("%s: withDefaults error = %v, want one naming %s", name, err, tc.field)
		}
	}
	for name, tc := range map[string]struct {
		o        Ordering
		window   int
		in, want int
	}{
		"ByKey default":              {ByKey, 0, 0, 64},
		"ByKey explicit":             {ByKey, 0, 5, 5},
		"ByPartition default":        {ByPartition, 0, 0, 0},    // the batch path has no cap
		"ByPartition streaming none": {ByPartition, 1000, 0, 0}, // 0 means no cap
		"ByPartition streaming cap":  {ByPartition, 1000, 5, 5},
	} {
		c := validConfig()
		c.Ordering, c.PartitionWindow, c.MaxConcurrency = tc.o, tc.window, tc.in
		got, err := c.withDefaults()
		if err != nil || got.MaxConcurrency != tc.want {
			t.Errorf("%s: withDefaults MaxConcurrency = %d, %v, want %d", name, got.MaxConcurrency, err, tc.want)
		}
	}
}

// MaxConcurrency bounds the Handler calls with slots for ByKey, and for a
// ByPartition Run that set one explicitly; the batch path of a ByPartition Run
// runs uncapped and rejects any value.
func TestSemaphoreForBothOrderings(t *testing.T) {
	for _, o := range []Ordering{ByPartition, ByKey} {
		c := validConfig()
		c.Ordering, c.MaxConcurrency = o, 7
		if w := newWorker(c, nil); cap(w.sem) != 7 {
			t.Errorf("%s worker semaphore has %d slots, want 7", orderingName(o), cap(w.sem))
		}
	}
	c := validConfig() // ByPartition, no window, no cap: the batch path
	c.Ordering = ByPartition
	if w := newWorker(c, nil); w.sem != nil {
		t.Errorf("ByPartition batch worker semaphore has %d slots, want none", cap(w.sem))
	}
}

// One Warn per Run, only when a batch spans more partitions than an explicit
// MaxConcurrency.
func TestMaxConcurrencyWarn(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	ft := kgo.FetchTopic{Topic: topic}
	for p := int32(0); p < 2; p++ {
		ft.Partitions = append(ft.Partitions, kgo.FetchPartition{Partition: p, Records: []*kgo.Record{{Topic: topic, Partition: p, Offset: 0}}})
	}
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{ft}}}
	for _, o := range []Ordering{ByKey} { // a ByPartition batch takes no cap from Run
		for _, tc := range []struct {
			max  int
			want int
		}{{1, 1}, {2, 0}} {
			var buf strings.Builder
			cfg := validConfig()
			cfg.Ordering, cfg.MaxConcurrency, cfg.MaxAttempts = o, tc.max, 1
			cfg.Logger = slog.New(slog.NewTextHandler(&buf, nil))
			w := newWorker(cfg, cl)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			for range 2 { // two batches, still one Warn
				if err := w.batch(ctx, fetches); err != nil {
					t.Fatalf("batch returned %v", err)
				}
			}
			cancel()
			if got := strings.Count(buf.String(), "MaxConcurrency"); got != tc.want {
				t.Errorf("%s MaxConcurrency=%d over 2 partitions: %d Warn lines, want %d; log:\n%s", orderingName(o), tc.max, got, tc.want, buf.String())
			}
		}
	}
}

// A record backing off between attempts holds no MaxConcurrency slot: with one
// slot, b settles while a waits out an hour-long backoff.
func TestBackoffDoesNotHoldSlot(t *testing.T) {
	failed := make(chan struct{})
	var once sync.Once
	w := &worker{sem: make(chan struct{}, 1), cfg: Config{
		MaxAttempts: 2, Backoff: time.Hour, Logger: quietLogger(),
		Handler: func(_ context.Context, r *kgo.Record) error {
			if string(r.Value) == "a" {
				once.Do(func() { close(failed) })
				return errors.New("boom")
			}
			return nil
		},
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = w.settle(ctx, &item{rec: &kgo.Record{Value: []byte("a")}})
	}()
	<-failed
	bctx, bcancel := context.WithTimeout(ctx, 3*time.Second)
	defer bcancel()
	if ok, err := w.settle(bctx, &item{rec: &kgo.Record{Value: []byte("b")}}); !ok || err != nil {
		t.Errorf("settle(b) = %v, %v while a backs off, want true, nil", ok, err)
	}
	cancel()
	<-done
}

// Offsets 0,1,5,6 (a compacted log has gaps): the commit is offset 7, the last
// record of the run of received records, not the first gap.
func TestPrefixSkipsOffsetGaps(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	fp := kgo.FetchPartition{Partition: 0}
	for _, o := range []int64{0, 1, 5, 6} {
		fp.Records = append(fp.Records, &kgo.Record{Topic: topic, Partition: 0, Offset: o, Key: []byte{byte('a' + o)}})
	}
	f := kgo.Fetch{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{fp}}}}
	w := &worker{cl: cl, cfg: Config{
		Ordering: ByKey, MaxAttempts: 1, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return nil },
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.batch(ctx, kgo.Fetches{f}); err != nil {
		t.Fatalf("batch returned %v, want nil", err)
	}
	if got := testenv.Committed(t, brokers, group, topic)[0]; got != 7 {
		t.Errorf("committed %d, want 7 (last received offset 6, plus one)", got)
	}
}

// A hook never starts once the worker is closed, and a panic in one is recovered.
func TestSafeHookSkipsAfterClosed(t *testing.T) {
	w := &worker{cfg: Config{Logger: quietLogger()}}
	var n atomic.Int32
	f := func(int) { n.Add(1) }
	safeHook(w, "OnX", f, 1)
	w.closed.Store(true)
	safeHook(w, "OnX", f, 2)
	safeHook[int](w, "OnX", nil, 3) // nil hook is skipped, not a nil call
	if n.Load() != 1 {
		t.Errorf("hook ran %d times, want 1 (the call before close)", n.Load())
	}
	w.closed.Store(false)
	var buf strings.Builder
	w.cfg.Logger = slog.New(slog.NewTextHandler(&buf, nil))
	safeHook(w, "OnX", func(int) { panic("boom") }, 4) // must return
	if log := buf.String(); !strings.Contains(log, "hook panic") || !strings.Contains(log, "OnX") || !strings.Contains(log, "boom") {
		t.Errorf("log lacks the recovered hook panic; log:\n%s", log)
	}
}

// blockingLog is a slog handler whose Handle blocks until unblock is closed, like
// a log sink that has stalled.
type blockingLog struct {
	entered, unblock chan struct{}
	once             sync.Once
}

func (h *blockingLog) Enabled(context.Context, slog.Level) bool { return true }
func (h *blockingLog) Handle(context.Context, slog.Record) error {
	h.once.Do(func() { close(h.entered) })
	<-h.unblock
	return nil
}
func (h *blockingLog) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *blockingLog) WithGroup(string) slog.Handler      { return h }

// With one slot, a's failure log blocks in a stalled sink: a no longer runs a
// handler, so b still settles.
func TestSlotNotHeldWhileLogging(t *testing.T) {
	bl := &blockingLog{entered: make(chan struct{}), unblock: make(chan struct{})}
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(bl.unblock) }) }
	defer unblock()
	w := &worker{sem: make(chan struct{}, 1), cfg: Config{
		MaxAttempts: 1, Logger: slog.New(bl),
		Handler: func(_ context.Context, r *kgo.Record) error {
			if string(r.Value) == "a" {
				return errors.New("boom")
			}
			return nil
		},
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = w.settle(ctx, &item{rec: &kgo.Record{Value: []byte("a")}})
	}()
	<-bl.entered
	bctx, bcancel := context.WithTimeout(ctx, 3*time.Second)
	defer bcancel()
	if ok, err := w.settle(bctx, &item{rec: &kgo.Record{Value: []byte("b")}}); !ok || err != nil {
		t.Errorf("settle(b) = %v, %v while a's failure log is blocked, want true, nil", ok, err)
	}
	unblock()
	<-done
}

// A free slot and a done ctx are both ready, and select picks between them at
// random: acquire must refuse every time, or a cancelled run starts a handler.
func TestNoSlotAfterCancel(t *testing.T) {
	w := &worker{sem: make(chan struct{}, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	cancel()
	for i := range 64 {
		if err := w.acquire(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("acquire #%d on a cancelled ctx = %v, want context.Canceled", i, err)
		}
	}
	if n := len(w.sem); n != 0 {
		t.Errorf("%d slots held after refused acquires, want 0", n)
	}
}

// OnRetry fires only when another attempt is scheduled: not for a cancelled run,
// not for a Permanent error. A cancel logs no handler Warn; a Permanent error does.
func TestNoRetryEventWithoutRetry(t *testing.T) {
	boom := errors.New("boom")
	type tc struct {
		retries int
		warn    bool
		setup   func(cancel context.CancelFunc, sem chan struct{}) Handler
	}
	for name, c := range map[string]tc{
		"handler fails after cancel": {0, false, func(cancel context.CancelFunc, _ chan struct{}) Handler {
			return func(context.Context, *kgo.Record) error { cancel(); return boom }
		}},
		"cancelled while waiting for a slot": {0, false, func(cancel context.CancelFunc, sem chan struct{}) Handler {
			sem <- struct{}{} // the only slot is taken
			cancel()
			return func(context.Context, *kgo.Record) error { t.Error("handler ran without a slot"); return nil }
		}},
		"permanent error": {0, true, func(context.CancelFunc, chan struct{}) Handler {
			return func(context.Context, *kgo.Record) error { return Permanent(boom) }
		}},
		"control: one retry": {1, true, func(_ context.CancelFunc, _ chan struct{}) Handler {
			var n int
			return func(context.Context, *kgo.Record) error {
				if n++; n == 1 {
					return boom
				}
				return nil
			}
		}},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		sem := make(chan struct{}, 1)
		var buf strings.Builder
		retries := 0
		w := &worker{sem: sem, cfg: Config{
			MaxAttempts: 3, Backoff: time.Millisecond, Logger: slog.New(slog.NewTextHandler(&buf, nil)),
			Hooks: Hooks{OnRetry: func(RetryEvent) { retries++ }},
		}}
		w.cfg.Handler = c.setup(cancel, sem)
		_, _ = w.settle(ctx, &item{rec: &kgo.Record{}})
		cancel()
		if retries != c.retries {
			t.Errorf("%s: OnRetry fired %d times, want %d", name, retries, c.retries)
		}
		if warn := strings.Contains(buf.String(), "handler failed"); warn != c.warn {
			t.Errorf("%s: handler Warn logged = %v, want %v; log:\n%s", name, warn, c.warn, buf.String())
		}
	}
}

// commitEvent reports the attempted prefix: Records, the next Offset, InFlight
// (what the commit leaves out) and GapWait (the longest wait behind a lower offset).
func TestCommitEventMetrics(t *testing.T) {
	t0, boom := time.Now(), errors.New("boom")
	var items []*item
	for i, sec := range []int{3, 1, 2, 9} { // offset 0 settled last of the first three
		items = append(items, &item{rec: &kgo.Record{Topic: "t", Partition: 2, Offset: int64(i)}, settledAt: t0.Add(time.Duration(sec) * time.Second)})
	}
	for _, tc := range []struct {
		k    int
		want CommitEvent
	}{
		{3, CommitEvent{Topic: "t", Partition: 2, Offset: 3, Records: 3, GapWait: 2 * time.Second, InFlight: 1, Err: boom}},
		{1, CommitEvent{Topic: "t", Partition: 2, Offset: 1, Records: 1, GapWait: 0, InFlight: 3, Err: boom}},
	} {
		if got := commitEvent(items, tc.k, boom); got != tc.want {
			t.Errorf("commitEvent(k=%d) = %+v, want %+v", tc.k, got, tc.want)
		}
	}
}

// OnSettled carries the queue wait (poll returned to first attempt) and the
// handle time (first attempt to settled).
func TestSettleEventDurations(t *testing.T) {
	now, boom := time.Now(), errors.New("boom")
	var got SettleEvent
	w := &worker{cfg: Config{Hooks: Hooks{OnSettled: func(e SettleEvent) { got = e }}}}
	w.finish(&item{rec: &kgo.Record{}, admitted: now.Add(-3 * time.Second), started: now.Add(-time.Second), lastErr: boom}, 2, true)
	if got.QueueWait != 2*time.Second || got.HandleTime < time.Second || got.Attempts != 2 || !got.DeadLettered || got.LastErr != boom {
		t.Errorf("SettleEvent = %+v, want QueueWait 2s, HandleTime >= 1s, 2 attempts, dead-lettered, the last error", got)
	}
}
