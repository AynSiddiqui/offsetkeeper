package offsetkeeper

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

var errDown = errors.New("down")

func TestUnavailableWraps(t *testing.T) {
	if Unavailable(nil) != nil {
		t.Error("Unavailable(nil) is not nil")
	}
	if !errors.Is(Unavailable(errDown), errDown) {
		t.Error("errors.Is does not see the wrapped error")
	}
	// A dead letter is harder to undo than a hold, so Unavailable wins over
	// Permanent in either order.
	if !isUnavailable(Permanent(Unavailable(errDown))) || !isUnavailable(Unavailable(Permanent(errDown))) {
		t.Error("Unavailable does not win over Permanent")
	}
}

func TestUnavailableHolds(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) {
			var mu sync.Mutex
			var retries []RetryEvent
			var settles []SettleEvent
			var calls []string
			up := make(chan struct{})
			w := engine(t, nil, func(c *Config) {
				if bp {
					c.Ordering = ByPartition
				}
				c.MaxAttempts, c.Backoff, c.DLQTopic = 1, time.Millisecond, "absent-dlq"
				c.Hooks.OnRetry = func(e RetryEvent) { mu.Lock(); retries = append(retries, e); mu.Unlock() }
				c.Hooks.OnSettled = func(e SettleEvent) { mu.Lock(); settles = append(settles, e); mu.Unlock() }
				c.Handler = func(_ context.Context, r *kgo.Record) error {
					mu.Lock()
					calls = append(calls, string(r.Value))
					mu.Unlock()
					if string(r.Value) == "a0" && !isClosed(up) {
						return Permanent(Unavailable(errDown))
					}
					return nil
				}
			})
			assign(w, 0, 1)
			feed(w, 0, 0, "a0", "a1", "b2")
			feed(w, 1, 0, "z0")
			eventually(t, "five held tries", func() bool { mu.Lock(); defer mu.Unlock(); return len(retries) >= 5 })
			eventually(t, "the other partition", func() bool { return prefix(w, 1) == 1 })
			if !bp {
				eventually(t, "the other key", func() bool { mu.Lock(); defer mu.Unlock(); return slices.Contains(calls, "b2") })
			}
			mu.Lock()
			if slices.Contains(calls, "a1") || bp && slices.Contains(calls, "b2") {
				t.Errorf("a record behind the held one ran: %v", calls)
			}
			for _, e := range retries {
				if e.Attempt != 1 || !e.Unavailable {
					t.Errorf("retry %+v, want attempt 1 held", e)
				}
			}
			mu.Unlock()
			if prefix(w, 0) != 0 || w.failure() != nil {
				t.Errorf("prefix %d, failure %v while held", prefix(w, 0), w.failure())
			}
			close(up)
			eventually(t, "all settled", func() bool { return prefix(w, 0) == 3 })
			mu.Lock()
			defer mu.Unlock()
			for _, e := range settles {
				if e.Attempts != 1 || e.DeadLettered {
					t.Errorf("settle %+v, want attempt 1 by the handler", e)
				}
			}
		})
	}
}

func TestFailureAfterHoldIsCounted(t *testing.T) {
	var n atomic.Int64
	brokers := testenv.Brokers(t)
	topic, dlqTopic := testenv.Topic(t, brokers, 1), testenv.Topic(t, brokers, 1)
	cfg := streamConfig(brokers, topic, testenv.Group(t))
	cfg.MaxAttempts, cfg.Backoff, cfg.DLQTopic = 2, time.Millisecond, dlqTopic
	cfg.Handler = func(context.Context, *kgo.Record) error {
		if i := n.Add(1); i <= 4 || i == 6 {
			return Unavailable(errDown)
		}
		return errors.New("bad")
	}
	run(t, cfg)
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("x")})
	eventually(t, "the dead letter", func() bool { return len(testenv.Records(t, brokers, dlqTopic)) == 1 })
	for _, h := range testenv.Records(t, brokers, dlqTopic)[0].Headers {
		if h.Key == "offsetkeeper.attempts" && string(h.Value) != "2" {
			t.Errorf("attempts %s, want 2", h.Value)
		}
	}
	if n.Load() != 7 {
		t.Errorf("%d calls, want 7", n.Load())
	}
}

// A held record must not make every rebalance of an outage last DrainTimeout.
func TestHeldRecordEndsWithItsEra(t *testing.T) {
	for name, end := range map[string]func(*worker, ...int32){"revoke": revoke, "lost": lose} {
		for _, wait := range []string{"backoff", "slot"} {
			t.Run(name+"/"+wait, func(t *testing.T) {
				var d drains
				var buf syncBuf
				var tries atomic.Int64
				block := make(chan struct{})
				defer close(block)
				w := engine(t, nil, all(d.hook, drainFor(15*time.Second), logTo(&buf), func(c *Config) {
					c.Backoff = time.Hour
					if wait == "slot" {
						c.Backoff, c.MaxConcurrency = 50*time.Millisecond, 1
					}
					c.Handler = func(_ context.Context, r *kgo.Record) error {
						if string(r.Value) == "z0" {
							<-block
							return nil
						}
						tries.Add(1)
						return Unavailable(errDown)
					}
				}))
				assign(w, 0, 1)
				feed(w, 0, 0, "a0")
				eventually(t, "a held try", func() bool { return tries.Load() > 0 })
				if wait == "slot" {
					feed(w, 1, 0, "z0")
					eventually(t, "the slot taken", func() bool { n := tries.Load(); <-time.After(150 * time.Millisecond); return tries.Load() == n })
				}
				from := time.Now()
				end(w, 0)
				eventually(t, "the report", func() bool { return len(d.all()) == 1 })
				if took := time.Since(from); took > 2*time.Second {
					t.Errorf("a held record kept the %s waiting %s", name, took)
				}
				if got := d.all()[0]; got != drainOf(map[string]string{"revoke": "revoked", "lost": "lost"}[name], "t", []int32{0}, 0, 1, 0) {
					t.Errorf("drain %q", got)
				}
				if l := buf.lines("abandoned"); len(l) > 0 {
					t.Error(l)
				}
				if l := buf.lines("failure after the partition"); len(l) > 0 {
					t.Error(l)
				}
				if err := w.failure(); err != nil {
					t.Error(err)
				}
			})
		}
	}
}

// No retry is scheduled once the era ended, so none is announced.
func TestNoRetryEventAfterEraEnded(t *testing.T) {
	ended := make(chan struct{})
	close(ended)
	for range 50 {
		events := 0
		_, err := retryNotify(t.Context(), 1, time.Nanosecond, ended, func(context.Context) error { return Unavailable(errDown) },
			func(int, error, time.Duration) { events++ })
		if err != errEraEnded || events != 0 {
			t.Fatalf("err %v with %d retry events, want the ended era and none", err, events)
		}
	}
}

// A running held try that a revoke cancels and whose handler then returns a
// plain error is not dead-lettered: the guard in retryNotify ends the held try
// with errEraEnded before the plain error can count against MaxAttempts 1.
func TestHeldPlainErrorAtRevoke(t *testing.T) {
	_, brokers, topic := faults(t, 1)
	dlq := testenv.Topic(t, brokers, 1)
	var n atomic.Int32
	in := make(chan struct{})
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{mut: func(c *Config) {
		c.DLQTopic, c.Backoff = dlq, time.Millisecond
		c.Handler = func(ctx context.Context, _ *kgo.Record) error {
			if n.Add(1) == 1 {
				return Unavailable(errDown)
			}
			close(in)
			<-ctx.Done()
			return errors.New("query aborted")
		}
	}})
	l.assigned(1)
	l.produce(0, "a0")
	<-in
	l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	<-time.After(300 * time.Millisecond) // a dead letter would land in kfake well within this
	if got := len(testenv.Records(t, brokers, dlq)); got != 0 {
		t.Errorf("the held record was dead-lettered: %d in the DLQ", got)
	}
	if err := l.w.failure(); err != nil {
		t.Error(err)
	}
}

func TestShutdownWhileHeld(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group, dlqTopic := testenv.Topic(t, brokers, 1), testenv.Group(t), testenv.Topic(t, brokers, 1)
	var n atomic.Int64
	cfg := streamConfig(brokers, topic, group)
	cfg.Backoff, cfg.DLQTopic = time.Hour, dlqTopic
	cfg.Handler = func(context.Context, *kgo.Record) error { n.Add(1); return Unavailable(errDown) }
	stop := run(t, cfg)
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("x")})
	eventually(t, "held", func() bool { return n.Load() == 1 })
	from := time.Now()
	if err := stop(); err != nil || time.Since(from) > 5*time.Second {
		t.Errorf("Run = %v after %s", err, time.Since(from))
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d", got)
	}
	if n := len(testenv.Records(t, brokers, dlqTopic)); n != 0 {
		t.Errorf("DLQ has %d", n)
	}
}

func TestBatchUnavailableStopsRunNotDLQ(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group, dlqTopic := testenv.Topic(t, brokers, 1), testenv.Group(t), testenv.Topic(t, brokers, 1)
	var n atomic.Int64
	cfg := streamConfig(brokers, topic, group)
	cfg.Ordering, cfg.PartitionWindow = ByPartition, 0
	cfg.MaxAttempts, cfg.Backoff, cfg.DLQTopic = 2, time.Millisecond, dlqTopic
	cfg.Handler = func(context.Context, *kgo.Record) error { n.Add(1); return Unavailable(errDown) }
	settled := make(chan SettleEvent, 1)
	cfg.Hooks.OnSettled = func(e SettleEvent) {
		select {
		case settled <- e:
		default:
		}
	}
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("x")})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	// The DLQ refusal is what makes the batch Run stop on an outage: without
	// it the record is dead-lettered and settles, and Run hangs to its
	// deadline. Fail the moment it settles, not at the deadline.
	select {
	case err := <-done:
		if !errors.Is(err, errDown) {
			t.Errorf("Run = %v, want the outage", err)
		}
	case e := <-settled:
		t.Fatalf("settled the record (dead let %v) instead of holding it", e.DeadLettered)
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop on the outage")
	}
	if n.Load() != 2 || len(testenv.Records(t, brokers, dlqTopic)) != 0 || committedAt(t, brokers, group, topic, 0) != -1 {
		t.Errorf("%d calls, want 2, no dead letter and no commit", n.Load())
	}
}

// (a) A ByPartition Run with a window and no MaxConcurrency has no semaphore:
// a held try must still not start after its era ended, and a slot-less
// acquireUnless must judge the era and the ctx itself.
func TestHeldTryWithoutSlotEndsWithEra(t *testing.T) {
	bare := &worker{} // no semaphore
	ended := make(chan struct{})
	if err := bare.acquireUnless(context.Background(), ended); err != nil {
		t.Errorf("acquire for a live era = %v, want nil", err)
	}
	close(ended)
	if err := bare.acquireUnless(context.Background(), ended); err != errEraEnded {
		t.Errorf("acquire for an ended era = %v, want the ended era", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := bare.acquireUnless(ctx, make(chan struct{})); !errors.Is(err, context.Canceled) {
		t.Errorf("acquire for a cancelled run = %v, want the cancel", err)
	}

	var d drains
	var tries atomic.Int64
	entered, release := make(chan struct{}), make(chan struct{})
	w := engine(t, nil, all(d.hook, func(c *Config) {
		c.Ordering, c.PartitionWindow, c.MaxConcurrency = ByPartition, 10, 0
		c.Backoff = 100 * time.Millisecond
		c.Handler = func(context.Context, *kgo.Record) error {
			if tries.Add(1) == 1 {
				close(entered)
			}
			<-release // the first try is in hand when the era ends
			return Unavailable(errDown)
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	<-entered
	// The revoke tears the era down, then waits for the try in hand: release it
	// into an ended era, where no further try may start.
	done := background(func() { revoke(w, 0) })
	<-time.After(200 * time.Millisecond) // the teardown closed the era
	close(release)
	ends(t, done, "the revoke")
	eventually(t, "the report", func() bool { return len(d.all()) == 1 })
	if got := d.all()[0]; got != drainOf("revoked", "t", []int32{0}, 0, 1, 0) {
		t.Errorf("drain %q", got)
	}
	<-time.After(300 * time.Millisecond) // negative window: no held try follows
	if n := tries.Load(); n != 1 {
		t.Errorf("%d tries, want 1: a held try started after its era ended", n)
	}
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// A held try that waits out a backoff also ends with the era, without a slot
// in sight: the wait itself carries the end.
func TestHeldWaitWithoutSlotEndsOnRevoke(t *testing.T) {
	var d drains
	var tries atomic.Int64
	w := engine(t, nil, all(d.hook, func(c *Config) {
		c.Ordering, c.PartitionWindow, c.MaxConcurrency = ByPartition, 10, 0
		c.Backoff = time.Hour
		c.Handler = func(context.Context, *kgo.Record) error { tries.Add(1); return Unavailable(errDown) }
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	eventually(t, "the first held try", func() bool { return tries.Load() == 1 })
	from := time.Now()
	ends(t, background(func() { revoke(w, 0) }), "the revoke")
	if took := time.Since(from); took > 2*time.Second {
		t.Errorf("a held backoff kept the revoke waiting %s", took)
	}
	eventually(t, "the report", func() bool { return len(d.all()) == 1 })
	if n := tries.Load(); n != 1 {
		t.Errorf("%d tries, want 1", n)
	}
}

// (b) A resumed held try runs on a context that also ends with its era, so a
// cooperative handler stops with the partition instead of outlasting the
// revoke. First calls and counted retries keep the era's context.
func TestHeldTryContextEndsWithEra(t *testing.T) {
	for name, end := range map[string]func(*worker, ...int32){"revoke": revoke, "lost": lose} {
		t.Run(name, func(t *testing.T) {
			var d drains
			var buf syncBuf
			var mu sync.Mutex
			var handlerCtxErr error
			entered, release := make(chan struct{}), make(chan struct{})
			var tries atomic.Int64
			w := engine(t, nil, all(d.hook, logTo(&buf), func(c *Config) {
				c.MaxAttempts, c.Backoff = 3, time.Millisecond
				c.Handler = func(ctx context.Context, _ *kgo.Record) error {
					if tries.Add(1) == 1 {
						return Unavailable(errDown)
					}
					select {
					case <-entered:
					default:
						close(entered)
					}
					<-release // a slow call: the era ends while it runs
					mu.Lock()
					handlerCtxErr = ctx.Err()
					mu.Unlock()
					return ctx.Err()
				}
			}))
			assign(w, 0)
			feed(w, 0, 0, "a0")
			<-entered
			// The era ends with the held try in hand: the revoke waits for it,
			// so release it once the era has ended.
			from := time.Now()
			done := background(func() { end(w, 0) })
			<-time.After(200 * time.Millisecond)
			close(release)
			ends(t, done, "the end")
			if took := time.Since(from); took > 2*time.Second {
				t.Errorf("a held try kept the %s waiting %s", name, took)
			}
			eventually(t, "the report", func() bool { return len(d.all()) == 1 })
			mu.Lock()
			err := handlerCtxErr
			mu.Unlock()
			if !errors.Is(err, context.Canceled) {
				t.Errorf("the held try's ctx ended with %v, want the era's cancel", err)
			}
			if got := d.all()[0]; got != drainOf(map[string]string{"revoke": "revoked", "lost": "lost"}[name], "t", []int32{0}, 0, 1, 0) {
				t.Errorf("drain %q", got)
			}
			if l := buf.lines("failure after the partition"); len(l) > 0 {
				t.Error(l)
			}
			if err := w.failure(); err != nil {
				t.Error(err)
			}
		})
	}
}

// A resumed held try whose era ended returns whatever the tear-down left it:
// a revoke's cooperative cancel, or on a loss the handler's own error. Neither
// is a verdict on the record: no WARN for the try, no late ERROR for it, and
// lastErr keeps its hold so nothing reports the try late.
func TestHeldTryEraEndLogsNothing(t *testing.T) {
	t.Run("revoke", func(t *testing.T) {
		var d drains
		var buf syncBuf
		entered, release := make(chan struct{}), make(chan struct{})
		var tries atomic.Int64
		w := engine(t, nil, all(d.hook, logTo(&buf), func(c *Config) {
			c.MaxAttempts, c.Backoff = 3, time.Millisecond
			c.Handler = func(context.Context, *kgo.Record) error {
				if tries.Add(1) == 1 {
					return Unavailable(errDown)
				}
				select {
				case <-entered:
				default:
					close(entered)
				}
				<-release               // the era ends while this try runs
				return context.Canceled // the cooperative handler stops with the partition
			}
		}))
		assign(w, 0)
		feed(w, 0, 0, "a0")
		<-entered
		done := background(func() { revoke(w, 0) })
		<-time.After(200 * time.Millisecond) // the teardown closed the era
		close(release)
		ends(t, done, "the revoke")
		eventually(t, "the report", func() bool { return len(d.all()) == 1 })
		if got := d.all()[0]; got != drainOf("revoked", "t", []int32{0}, 0, 1, 0) {
			t.Errorf("drain %q", got)
		}
		if l := buf.lines("handler failed"); len(l) > 0 {
			t.Error(l)
		}
		if l := buf.lines("failure after the partition"); len(l) > 0 {
			t.Error(l)
		}
		if err := w.failure(); err != nil {
			t.Error(err)
		}
	})
	t.Run("lost", func(t *testing.T) {
		var d drains
		var buf syncBuf
		entered, release := make(chan struct{}), make(chan struct{})
		var tries atomic.Int64
		w := engine(t, nil, all(d.hook, logTo(&buf), func(c *Config) {
			c.MaxAttempts, c.Backoff = 3, time.Millisecond
			c.Handler = func(context.Context, *kgo.Record) error {
				if tries.Add(1) == 1 {
					return Unavailable(errDown)
				}
				select {
				case <-entered:
				default:
					close(entered)
				}
				<-release                                           // the era ends while this try runs
				return errors.New("connection reset while closing") // the handler's own error, not a cancel
			}
		}))
		assign(w, 0)
		feed(w, 0, 0, "a0")
		<-entered
		done := background(func() { lose(w, 0) })
		<-time.After(200 * time.Millisecond) // the teardown closed the era
		close(release)
		ends(t, done, "the loss")
		eventually(t, "the report", func() bool { return len(d.all()) == 1 })
		<-time.After(200 * time.Millisecond) // a late ERROR is logged around the report
		if got := d.all()[0]; got != drainOf("lost", "t", []int32{0}, 0, 1, 0) {
			t.Errorf("drain %q", got)
		}
		if l := buf.lines("handler failed"); len(l) > 0 {
			t.Error(l)
		}
		if l := buf.lines("failure after the partition"); len(l) > 0 {
			t.Error(l)
		}
		if err := w.failure(); err != nil {
			t.Error(err)
		}
	})
}

// A held try that succeeds after its era ended still settles while the member
// owns the partition: the revoke commits the settled prefix.
func TestHeldTrySuccessSettlesIfOwned(t *testing.T) {
	var d drains
	entered, release := make(chan struct{}), make(chan struct{})
	var tries atomic.Int64
	w := engine(t, nil, all(d.hook, func(c *Config) {
		c.MaxAttempts, c.Backoff = 3, time.Millisecond
		c.Handler = func(context.Context, *kgo.Record) error {
			if tries.Add(1) == 1 {
				return Unavailable(errDown)
			}
			close(entered)
			<-release // the era ends while this try runs
			return nil
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	<-entered
	// The era ends with the held try in hand; it then succeeds anyway.
	done := background(func() { revoke(w, 0) })
	<-time.After(200 * time.Millisecond)
	close(release)
	ends(t, done, "the revoke")
	eventually(t, "the report", func() bool { return len(d.all()) == 1 })
	if got := d.all()[0]; got != drainOf("revoked", "t", []int32{0}, 1, 0, 0) {
		t.Errorf("drain %q", got)
	}
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// A first call keeps the era's context: it is not cancelled by the era ending,
// only by the drain's own cancel near the deadline.
func TestFirstCallKeepsEraContext(t *testing.T) {
	var d drains
	var mu sync.Mutex
	var ctxErr error
	entered, release := make(chan struct{}), make(chan struct{})
	w := engine(t, nil, all(d.hook, func(c *Config) {
		c.Handler = func(ctx context.Context, _ *kgo.Record) error {
			close(entered)
			<-release
			mu.Lock()
			ctxErr = ctx.Err()
			mu.Unlock()
			return nil
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	<-entered
	// The era ends with the first call in hand; the drain waits for it.
	done := background(func() { revoke(w, 0) })
	<-time.After(200 * time.Millisecond)
	close(release)
	ends(t, done, "the revoke")
	eventually(t, "the report", func() bool { return len(d.all()) == 1 })
	mu.Lock()
	err := ctxErr
	mu.Unlock()
	if err != nil {
		t.Errorf("the first call's ctx ended with %v, want the era's context", err)
	}
	if got := d.all()[0]; got != drainOf("revoked", "t", []int32{0}, 1, 0, 0) {
		t.Errorf("drain %q", got)
	}
}

// (c) On the batch path Unavailable counts as an attempt and wins over
// Permanent in either order: MaxAttempts attempts run, then Run returns the
// error, with no dead letter.
func TestBatchUnavailableWinsOverPermanent(t *testing.T) {
	for name, wrap := range map[string]func(error) error{
		"permanent inside": func(err error) error { return Permanent(Unavailable(err)) },
		"unavailable inside": func(err error) error {
			return Unavailable(Permanent(err))
		},
	} {
		t.Run(name, func(t *testing.T) {
			brokers := testenv.Brokers(t)
			topic, group, dlqTopic := testenv.Topic(t, brokers, 1), testenv.Group(t), testenv.Topic(t, brokers, 1)
			var n atomic.Int64
			cfg := streamConfig(brokers, topic, group)
			cfg.Ordering, cfg.PartitionWindow = ByPartition, 0
			cfg.MaxAttempts, cfg.Backoff, cfg.DLQTopic = 3, time.Millisecond, dlqTopic
			cfg.Handler = func(context.Context, *kgo.Record) error { n.Add(1); return wrap(errDown) }
			testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("x")})
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := Run(ctx, cfg); !errors.Is(err, errDown) {
				t.Errorf("Run = %v, want the outage", err)
			}
			if n.Load() != 3 || len(testenv.Records(t, brokers, dlqTopic)) != 0 || committedAt(t, brokers, group, topic, 0) != -1 {
				t.Errorf("%d calls, want 3, no dead letter and no commit", n.Load())
			}
		})
	}
}
