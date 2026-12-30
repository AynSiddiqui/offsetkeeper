package offsetkeeper

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// syncBuf is a log sink that kgo and Run may write to concurrently.
type syncBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// lines returns the log lines holding every one of subs.
func (s *syncBuf) lines(subs ...string) (out []string) {
next:
	for _, l := range strings.Split(s.String(), "\n") {
		for _, sub := range subs {
			if !strings.Contains(l, sub) {
				continue next
			}
		}
		out = append(out, l)
	}
	return out
}

// kfakeOnly returns a cluster for a test that needs fault injection or SASL.
func kfakeOnly(t *testing.T, opts ...kfake.Opt) *kfake.Cluster {
	t.Helper()
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("controls the broker, which only kfake can do")
	}
	c, err := kfake.NewCluster(append([]kfake.Opt{kfake.NumBrokers(1)}, opts...)...)
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func streamConfig(brokers []string, topic, group string, opts ...kgo.Opt) Config {
	return Config{
		Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ByKey,
		Handler:    func(context.Context, *kgo.Record) error { return nil },
		ClientOpts: opts, Logger: quietLogger(),
		// These tests stream: ByPartition streams only with a window set, and
		// ByKey streams with the default window anyway.
		PartitionWindow: defaultPartitionWindow,
	}
}

// selected creates the client Run would create for cfg, without polling it.
func selected(t *testing.T, cfg Config) *worker {
	t.Helper()
	cfg, err := cfg.withDefaults()
	if err != nil {
		t.Fatalf("withDefaults: %v", err)
	}
	w := newWorker(cfg, nil)
	cl, err := w.newClient()
	if err != nil {
		t.Fatalf("newClient: %v", err)
	}
	t.Cleanup(cl.CloseAllowingRebalance)
	return w
}

// run starts Run and returns a func that cancels it and returns its error.
func run(t *testing.T, cfg Config) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	var once sync.Once
	var err error
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case err = <-done:
			case <-time.After(30 * time.Second):
				t.Error("Run did not return after the cancel")
			}
		})
		return err
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

func records(topic string, n int) []*kgo.Record {
	rs := make([]*kgo.Record, n)
	for i := range rs {
		rs[i] = &kgo.Record{Topic: topic, Key: fmt.Appendf(nil, "k%d", i)}
	}
	return rs
}

func beta() kgo.Opt {
	//nolint:staticcheck // kgo reads this exact string key
	return kgo.WithContext(context.WithValue(context.Background(), "opt_in_kafka_next_gen_balancer_beta", true))
}

func TestStreamingEligibility(t *testing.T) {
	brokers := testenv.Brokers(t)
	cb := func(context.Context, *kgo.Client, map[string][]int32) {}
	for _, o := range []Ordering{ByPartition, ByKey} {
		t.Run(orderingName(o), func(t *testing.T) {
			for name, tc := range map[string]struct {
				opts []kgo.Opt
				why  string // "" means streaming
			}{
				"default":                 {nil, ""},
				"cooperative sticky":      {[]kgo.Opt{kgo.Balancers(kgo.CooperativeStickyBalancer())}, ""},
				"own context":             {[]kgo.Opt{kgo.WithContext(context.Background())}, ""},
				"own hooks":               {[]kgo.Opt{kgo.WithHooks(&countingHook{})}, ""},
				"range":                   {[]kgo.Opt{kgo.Balancers(kgo.RangeBalancer())}, "range"},
				"round robin":             {[]kgo.Opt{kgo.Balancers(kgo.RoundRobinBalancer())}, "roundrobin"},
				"eager sticky":            {[]kgo.Opt{kgo.Balancers(kgo.StickyBalancer())}, "sticky"},
				"cooperative and eager":   {[]kgo.Opt{kgo.Balancers(kgo.CooperativeStickyBalancer(), kgo.RangeBalancer())}, "range"},
				"server side balancer":    {[]kgo.Opt{kgo.ServerSideBalancer()}, "kgo.ServerSideBalancer"},
				"beta context key":        {[]kgo.Opt{beta()}, "opt_in_kafka_next_gen_balancer_beta"},
				"caller assigned":         {[]kgo.Opt{kgo.OnPartitionsAssigned(cb)}, "kgo.OnPartitionsAssigned"},
				"caller revoked":          {[]kgo.Opt{kgo.OnPartitionsRevoked(cb)}, "kgo.OnPartitionsRevoked"},
				"caller lost":             {[]kgo.Opt{kgo.OnPartitionsLost(cb)}, "kgo.OnPartitionsLost"},
				"caller nil revoked":      {[]kgo.Opt{kgo.OnPartitionsRevoked(nil)}, "kgo.OnPartitionsRevoked"},
				"first caller callback":   {[]kgo.Opt{kgo.OnPartitionsLost(cb), kgo.OnPartitionsAssigned(cb)}, "kgo.OnPartitionsAssigned"},
				"server side with range":  {[]kgo.Opt{kgo.ServerSideBalancer(), kgo.Balancers(kgo.RangeBalancer())}, "kgo.ServerSideBalancer"},
				"callback beats balancer": {[]kgo.Opt{kgo.Balancers(kgo.RangeBalancer()), kgo.OnPartitionsRevoked(cb)}, "kgo.OnPartitionsRevoked"},
			} {
				t.Run(name, func(t *testing.T) {
					cfg := streamConfig(brokers, "t", testenv.Group(t), tc.opts...)
					cfg.Ordering = o
					w := selected(t, cfg)
					if w.path.on != (tc.why == "") || !strings.Contains(w.path.why, tc.why) {
						t.Errorf("path = streaming %v, reason %q; want streaming %v, reason containing %q", w.path.on, w.path.why, tc.why == "", tc.why)
					}
				})
			}
		})
	}
	// The selection hook and the three callbacks are on every client of every
	// ordering, and a caller's own hook and callback survive selection.
	t.Run("caller options and callbacks kept", func(t *testing.T) {
		for _, o := range []Ordering{ByPartition, ByKey} {
			var h countingHook
			cfg := streamConfig(brokers, "t", testenv.Group(t), kgo.WithHooks(&h))
			cfg.Ordering = o
			w := selected(t, cfg)
			if !w.path.on || h.created.Load() != 1 {
				t.Errorf("%s: path %+v, caller OnNewClient ran %d times; want streaming and once", orderingName(o), w.path, h.created.Load())
			}
			cb := func(context.Context, *kgo.Client, map[string][]int32) {}
			cfg = streamConfig(brokers, "t", testenv.Group(t), kgo.OnPartitionsRevoked(cb))
			cfg.Ordering = o
			w = selected(t, cfg)
			if w.path.on || !strings.Contains(w.path.why, "kgo.OnPartitionsRevoked") {
				t.Errorf("%s: path %+v, want the batch path for the caller's callback", orderingName(o), w.path)
			}
			if w.isOurs(w.cl, w.cl.OptValue(kgo.OnPartitionsRevoked), w.onRevoked) {
				t.Errorf("%s: the caller's revoke callback was replaced by ours", orderingName(o))
			}
		}
	})
}

// countingHook is a caller's hook: kgo must keep calling it beside ours.
type countingHook struct{ created, polls, closed atomic.Int64 }

func (h *countingHook) OnNewClient(*kgo.Client)    { h.created.Add(1) }
func (h *countingHook) OnClientClosed(*kgo.Client) { h.closed.Add(1) }

// OnPollStart counts polls with a context: Close itself polls with a nil one.
func (h *countingHook) OnPollStart(ctx context.Context) {
	if ctx != nil {
		h.polls.Add(1)
	}
}

func TestCallerHooksKept(t *testing.T) {
	var h countingHook
	w := selected(t, streamConfig(testenv.Brokers(t), "t", testenv.Group(t), kgo.WithHooks(&h)))
	if n := h.created.Load(); n != 1 || !w.path.on {
		t.Errorf("caller OnNewClient ran %d times, path %+v; want once and streaming", n, w.path)
	}
}

// Client.Opts replays our selection hook and callbacks into any client built
// from it. That must neither change the first worker's choice nor let a second
// Run stream on the first one's callbacks.
func TestOptionsReplayKeepsFirstSelection(t *testing.T) {
	brokers := testenv.Brokers(t)
	first := selected(t, streamConfig(brokers, "t", testenv.Group(t)))
	before := first.path
	second := selected(t, streamConfig(brokers, "t", testenv.Group(t),
		append(slices.Clone(first.cl.Opts()), kgo.Balancers(kgo.RangeBalancer()))...))
	if second.path.on {
		t.Errorf("second path = %+v, want the batch path", second.path)
	}
	if first.path != before {
		t.Errorf("first path = %+v after the replay, want still %+v", first.path, before)
	}
}

func TestOptionsReplayRejectsInheritedCallbacks(t *testing.T) {
	brokers := testenv.Brokers(t)
	first := selected(t, streamConfig(brokers, "t", testenv.Group(t)))
	second := selected(t, streamConfig(brokers, "t", testenv.Group(t), slices.Clone(first.cl.Opts())...))
	if second.path.on || !strings.Contains(second.path.why, "replays another Run") {
		t.Errorf("second path = %+v, want the batch path: its callbacks are the first worker's", second.path)
	}
}

type groupErrorFunc func(error)

func (f groupErrorFunc) OnGroupManageError(err error) { f(err) }

// Nor may a group error of such a client end the wait for our own offsets: our next
// join would then count as a session that works, and postpone the stop of guarantee 23.
func TestOptionsReplayKeepsUnfetched(t *testing.T) {
	brokers := testenv.Brokers(t)
	w := selected(t, streamConfig([]string{"127.0.0.1:1"}, "t", "g")) // it never joins
	w.onAssigned(t.Context(), w.cl, tpMap([]int32{0}))
	refused := make(chan error, 1)
	other, err := kgo.NewClient(append(slices.Clone(w.cl.Opts()), kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(testenv.Group(t)),
		kgo.ConsumeTopics(testenv.Topic(t, brokers, 1)), kgo.SessionTimeout(24*time.Hour), // more than a broker allows
		kgo.WithHooks(groupErrorFunc(func(err error) { // after our hook
			select {
			case refused <- err:
			default:
			}
		})))...)
	if err != nil {
		t.Fatal(err)
	}
	defer other.CloseAllowingRebalance()
	select {
	case err := <-refused:
		if !errors.Is(err, kerr.InvalidSessionTimeout) {
			t.Errorf("the other client met %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the other client met no group error")
	}
	w.onAssigned(t.Context(), w.cl, nil) // a join that brings nothing new
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.unfetched) != 1 || w.worked.n != 0 {
		t.Errorf("%d partitions wait for their offsets and %d sessions work, want 1 and 0", len(w.unfetched), w.worked.n)
	}
}

func TestOptionsReplayRace(t *testing.T) {
	first := selected(t, streamConfig(testenv.Brokers(t), "t", testenv.Group(t)))
	opts := append(slices.Clone(first.cl.Opts()), kgo.Balancers(kgo.RangeBalancer()))
	done := make(chan struct{})
	go func() { defer close(done); first.logPath() }() // reads first.path
	second, err := kgo.NewClient(opts...)
	<-done
	if err != nil {
		t.Fatal(err)
	}
	second.CloseAllowingRebalance()
}

// replayingHook builds a client from the options of the first one it sees, from
// inside that client's NewClient.
type replayingHook struct {
	seen   atomic.Bool
	nested *kgo.Client
	err    error
}

func (h *replayingHook) OnNewClient(cl *kgo.Client) {
	if h.seen.CompareAndSwap(false, true) {
		h.nested, h.err = kgo.NewClient(append(slices.Clone(cl.Opts()), kgo.Balancers(kgo.RangeBalancer()))...)
	}
}

func TestOptionsReplayFromCallerHook(t *testing.T) {
	var h replayingHook
	w := selected(t, streamConfig(testenv.Brokers(t), "t", testenv.Group(t), kgo.WithHooks(&h)))
	if h.err != nil {
		t.Fatal(h.err)
	}
	defer h.nested.CloseAllowingRebalance()
	if !w.path.on || w.owner.Load() != w.cl {
		t.Errorf("path %+v, bound to the nested client %v; want streaming on Run's own", w.path, w.owner.Load() == h.nested)
	}
}

type newClientFunc func(*kgo.Client)

func (f newClientFunc) OnNewClient(cl *kgo.Client) { f(cl) }

// Such a nested client can read from a broker, and so run our hook, while kgo is
// still building Run's own. Without -race this checks nothing.
func TestNestedClientReadsEarly(t *testing.T) {
	cfg := streamConfig(testenv.Brokers(t), "t", testenv.Group(t))
	var w *worker
	var wg sync.WaitGroup
	defer wg.Wait()
	cfg.ClientOpts = append(cfg.ClientOpts, kgo.WithHooks(newClientFunc(func(*kgo.Client) {
		wg.Go(func() { selectHook{w}.OnBrokerRead(kgo.BrokerMetadata{}, 0, 0, 0, 0, nil) })
	})))
	cfg, err := cfg.withDefaults()
	if err != nil {
		t.Fatal(err)
	}
	w = newWorker(cfg, nil)
	cl, err := w.newClient()
	if err != nil {
		t.Fatal(err)
	}
	cl.CloseAllowingRebalance()
}

// The OnPartitions* options are public and can be replayed without our hook.
// Another worker's method values share our code pointers, so selection has to
// tell them apart by receiver.
func TestSelectiveCallbackReplay(t *testing.T) {
	brokers := testenv.Brokers(t)
	cfg := func(opts ...kgo.Opt) Config { return streamConfig(brokers, "t", testenv.Group(t), opts...) }
	first := selected(t, cfg())
	for name, tc := range map[string]struct {
		opts []kgo.Opt
		want string
	}{
		"assigned":             {[]kgo.Opt{kgo.OnPartitionsAssigned(first.onAssigned)}, "kgo.OnPartitionsAssigned"},
		"revoked":              {[]kgo.Opt{kgo.OnPartitionsRevoked(first.onRevoked)}, "kgo.OnPartitionsRevoked"},
		"lost":                 {[]kgo.Opt{kgo.OnPartitionsLost(first.onLost)}, "kgo.OnPartitionsLost"},
		"all three, from Opts": {slices.Clone(first.cl.Opts()[2:5]), "kgo.OnPartitionsAssigned"},
	} {
		t.Run(name, func(t *testing.T) {
			w := selected(t, cfg(tc.opts...))
			if w.path.on || !strings.Contains(w.path.why, tc.want) {
				t.Errorf("path = %+v, want batch: ClientOpts sets another worker's %s", w.path, tc.want)
			}
			if first.streams(w.cl) {
				t.Error("the first worker accepts the second client")
			}
		})
	}
}

// A callback acts only for the client its path was selected on, and only while
// streaming without a budget error.
func TestCallbackGuard(t *testing.T) {
	brokers := testenv.Brokers(t)
	cfg := func(opts ...kgo.Opt) Config { return streamConfig(brokers, "t", testenv.Group(t), opts...) }
	w, other := selected(t, cfg()), selected(t, cfg())
	if !w.streams(w.cl) || w.streams(other.cl) {
		t.Errorf("streams(own) = %v, streams(another client) = %v; want true, false", w.streams(w.cl), w.streams(other.cl))
	}
	over := cfg()
	over.DrainTimeout = time.Hour
	if e := selected(t, over); e.streams(e.cl) {
		t.Error("streams with a budget error")
	}
	if e := selected(t, cfg(kgo.Balancers(kgo.RangeBalancer()))); e.streams(e.cl) {
		t.Error("streams on the batch path")
	}
}

func TestStreamingConfigValidation(t *testing.T) {
	for name, tc := range map[string]struct {
		mut  func(*Config)
		want string
	}{
		"negative window":          {func(c *Config) { c.Ordering, c.PartitionWindow = ByKey, -1 }, "Config.PartitionWindow must be >= 0, got -1"},
		"negative drain":           {func(c *Config) { c.Ordering, c.DrainTimeout = ByKey, -time.Second }, "Config.DrainTimeout must be >= 0, got -1s"},
		"negative before ordering": {func(c *Config) { c.PartitionWindow = -2 }, "Config.PartitionWindow must be >= 0, got -2"},
		"negative drain, ByPart":   {func(c *Config) { c.DrainTimeout = -1 }, "Config.DrainTimeout must be >= 0"},
		"negative before nonzero":  {func(c *Config) { c.PartitionWindow, c.DrainTimeout = 5, -1 }, "Config.DrainTimeout must be >= 0"},
	} {
		c := validConfig()
		tc.mut(&c)
		if _, err := c.withDefaults(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: withDefaults error = %v, want one containing %q", name, err, tc.want)
		}
	}

	brokers := testenv.Brokers(t)
	cfg := func(mut func(*Config), opts ...kgo.Opt) Config {
		c := streamConfig(brokers, "t", testenv.Group(t), opts...)
		mut(&c)
		return c
	}

	t.Run("defaults", func(t *testing.T) {
		for _, o := range []Ordering{ByPartition, ByKey} {
			w := selected(t, cfg(func(c *Config) { c.Ordering = o }))
			if w.path.window != 1000 || w.path.drain != 40*time.Second || w.path.grace != 2*time.Second || w.path.err != nil {
				t.Errorf("%s defaults = window %d drain %s grace %s err %v, want 1000 40s 2s nil", orderingName(o), w.path.window, w.path.drain, w.path.grace, w.path.err)
			}
		}
	})
	t.Run("explicit values and equality", func(t *testing.T) {
		for _, o := range []Ordering{ByPartition, ByKey} {
			w := selected(t, cfg(func(c *Config) { c.Ordering, c.PartitionWindow, c.DrainTimeout = o, 7, 40*time.Second }))
			if w.path.window != 7 || w.path.drain != 40*time.Second || w.path.err != nil {
				t.Errorf("%s window %d drain %s err %v, want 7 40s nil", orderingName(o), w.path.window, w.path.drain, w.path.err)
			}
		}
	})
	t.Run("one past the budget", func(t *testing.T) {
		w := selected(t, cfg(func(c *Config) { c.DrainTimeout = 40*time.Second + 1 }))
		if err := w.path.err; err == nil || !strings.Contains(err.Error(), "Config.DrainTimeout 40.000000001s") {
			t.Errorf("err = %v, want one naming Config.DrainTimeout and its value", err)
		}
	})
	t.Run("any explicit value without a budget", func(t *testing.T) {
		for _, r := range []time.Duration{15 * time.Second, 20 * time.Second} {
			w := selected(t, cfg(func(c *Config) { c.DrainTimeout = time.Nanosecond }, kgo.RebalanceTimeout(r)))
			const want = "(20s or less) only 0 (1s) is accepted"
			if err := w.path.err; err == nil || !strings.Contains(err.Error(), "Config.DrainTimeout 1ns") || !strings.Contains(err.Error(), want) {
				t.Errorf("RebalanceTimeout %s: err = %v, want one naming Config.DrainTimeout 1ns and saying %q", r, err, want)
			}
		}
	})
	t.Run("batch path ignores both", func(t *testing.T) {
		for _, o := range []Ordering{ByPartition, ByKey} {
			var buf syncBuf
			w := selected(t, cfg(func(c *Config) {
				c.Ordering, c.PartitionWindow, c.DrainTimeout = o, 7, 10*time.Hour
				c.Logger = slog.New(slog.NewTextHandler(&buf, nil))
			}, kgo.Balancers(kgo.RangeBalancer())))
			if w.path.on || w.path.err != nil {
				t.Fatalf("%s path = %+v, want the batch path and no error", orderingName(o), w.path)
			}
			w.logPath()
			got := buf.lines("level=WARN", "batch path", "range", "Config.PartitionWindow", "Config.DrainTimeout")
			if len(got) != 1 || strings.Count(buf.String(), "\n") != 1 || !strings.Contains(got[0], orderingName(o)) {
				t.Errorf("%s log = %q, want one Warn naming the ordering, the reason and both ignored fields", orderingName(o), buf.String())
			}
		}
	})
	t.Run("batch path with nothing set logs Info", func(t *testing.T) {
		var buf syncBuf
		w := selected(t, cfg(func(c *Config) {
			c.Ordering, c.PartitionWindow = ByPartition, 0 // the plain batch path: nothing set to ignore
			c.Logger = slog.New(slog.NewTextHandler(&buf, nil))
		}))
		if w.path.on {
			t.Fatalf("path = %+v, want the batch path", w.path)
		}
		w.logPath()
		got := buf.lines("level=INFO", "batch path")
		if len(got) != 1 || strings.Count(buf.String(), "\n") != 1 {
			t.Errorf("log = %q, want one Info naming the batch path with nothing ignored", buf.String())
		}
	})
}

// A resumed partition is fetched only after the broker answers the fetch in
// flight, which with idle partitions beside it lasts up to FetchMaxWait: a
// full window then moves about one window per FetchMaxWait, whatever the
// handler speed. Streaming bounds that wait at the Java client's default;
// a ClientOpts value still wins.
func TestFetchMaxWaitDefault(t *testing.T) {
	brokers := testenv.Brokers(t)
	w := selected(t, streamConfig(brokers, "t", testenv.Group(t)))
	if got := w.cl.OptValue(kgo.FetchMaxWait).(time.Duration); got != 500*time.Millisecond {
		t.Errorf("FetchMaxWait = %v, want 500ms", got)
	}
	w = selected(t, streamConfig(brokers, "t", testenv.Group(t), kgo.FetchMaxWait(2*time.Second)))
	if got := w.cl.OptValue(kgo.FetchMaxWait).(time.Duration); got != 2*time.Second {
		t.Errorf("FetchMaxWait = %v, want the ClientOpts value 2s", got)
	}
}

func TestDrainTimeoutDerived(t *testing.T) {
	brokers := testenv.Brokers(t)
	for name, tc := range map[string]struct {
		rebalance, set, drain, grace time.Duration
		warn                         bool
	}{
		"kgo default":            {drain: 40 * time.Second, grace: 2 * time.Second},
		"short grace":            {rebalance: 25 * time.Second, drain: 5 * time.Second, grace: 1250 * time.Millisecond},
		"floor inside budget":    {rebalance: 11*time.Second + 1, drain: time.Second, grace: 250 * time.Millisecond},
		"floor reaches the end":  {rebalance: 11 * time.Second, drain: time.Second, grace: 250 * time.Millisecond, warn: true},
		"floor past the timeout": {rebalance: 5 * time.Second, drain: time.Second, grace: 250 * time.Millisecond, warn: true},
		"explicit":               {rebalance: 30 * time.Second, set: 4 * time.Second, drain: 4 * time.Second, grace: time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			var buf syncBuf
			var opts []kgo.Opt
			if tc.rebalance != 0 {
				opts = append(opts, kgo.RebalanceTimeout(tc.rebalance))
			}
			cfg := streamConfig(brokers, "t", testenv.Group(t), opts...)
			cfg.DrainTimeout, cfg.Logger = tc.set, slog.New(slog.NewTextHandler(&buf, nil))
			w := selected(t, cfg)
			w.logPath()
			if w.path.drain != tc.drain || w.path.grace != tc.grace || w.path.err != nil {
				t.Errorf("drain %s grace %s err %v, want %s %s nil", w.path.drain, w.path.grace, w.path.err, tc.drain, tc.grace)
			}
			if got := len(buf.lines("level=WARN", "DrainTimeout")); (got == 1) != tc.warn || got > 1 {
				t.Errorf("%d DrainTimeout warnings, want warn=%v: %s", got, tc.warn, buf.String())
			}
		})
	}
}

func TestBudgetErrorPollsNothing(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, records(topic, 3)...)
	var handled atomic.Int64
	var h countingHook
	cfg := streamConfig(brokers, topic, group, kgo.WithHooks(&h))
	cfg.DrainTimeout = 41 * time.Second
	cfg.Handler = func(context.Context, *kgo.Record) error { handled.Add(1); return nil }
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err := Run(ctx, cfg)
	if err == nil || !strings.Contains(err.Error(), "Config.DrainTimeout 41s") {
		t.Fatalf("Run = %v, want the budget error for Config.DrainTimeout 41s", err)
	}
	if n := handled.Load(); n != 0 {
		t.Errorf("handler ran %d times, want 0", n)
	}
	if polls, closes := h.polls.Load(), h.closed.Load(); polls != 0 || closes != 1 {
		t.Errorf("%d polls and %d closes, want 0 and 1", polls, closes)
	}
	if got := testenv.Committed(t, brokers, group, topic); len(got) != 0 {
		t.Errorf("committed %v, want nothing", got)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// kgo can run the assign callback before anything polls, even inside
// kgo.NewClient, so the path and the streaming state must exist when it is
// entered.
func TestAssignmentBeforeFirstPoll(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 2)
	var w *worker // set before NewClient, so kgo's goroutines see it
	var entered, unready atomic.Int64
	// kgo logs this line on the goroutine that is about to call the callback.
	watch := writerFunc(func(p []byte) (int, error) {
		if bytes.Contains(p, []byte("entering OnPartitionsAssigned")) {
			if cl := w.owner.Load(); cl == nil || !w.streams(cl) || w.parts == nil || w.draining == nil || w.ctx == nil {
				unready.Add(1)
			}
			entered.Add(1)
		}
		return len(p), nil
	})
	startEngine(t, streamConfig(brokers, topic, testenv.Group(t),
		kgo.WithLogger(kgo.BasicLogger(watch, kgo.LogLevelDebug, nil))), nil, func(x *worker) { w = x })
	testenv.Eventually(t, 30*time.Second, func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		a, b := w.parts[topicPart{topic, 0}], w.parts[topicPart{topic, 1}]
		return a != nil && b != nil && a.ready && b.ready
	}, "a ready part for each assigned partition without any poll")
	if n := unready.Load(); n != 0 || entered.Load() == 0 {
		t.Errorf("%d of %d assign callbacks entered before streaming was ready", n, entered.Load())
	}
}

// callbackLog runs one member through join, a lost session, a rejoin and a leave,
// with the caller callbacks of mask, and returns the calls those received. The
// client is built by build.
func callbackLog(t *testing.T, mask int, build func([]string, []kgo.Opt) *kgo.Client) string {
	t.Helper()
	c := kfakeOnly(t, kfake.SeedTopics(4, "t"))
	var lose atomic.Bool
	var syncs, beats atomic.Int64 // beats counts heartbeats since the last SyncGroup
	c.ControlKey(int16(kmsg.SyncGroup), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		syncs.Add(1)
		beats.Store(0)
		return nil, nil, false
	})
	c.ControlKey(int16(kmsg.Heartbeat), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		beats.Add(1)
		if lose.CompareAndSwap(true, false) {
			resp := r.ResponseKind().(*kmsg.HeartbeatResponse)
			resp.ErrorCode = kerr.UnknownMemberID.Code
			return resp, nil, true
		}
		return nil, nil, false
	})
	var mu sync.Mutex
	var calls []string
	var user []kgo.Opt
	for i, o := range []func(func(context.Context, *kgo.Client, map[string][]int32)) kgo.GroupOpt{
		kgo.OnPartitionsAssigned, kgo.OnPartitionsRevoked, kgo.OnPartitionsLost,
	} {
		if mask&(1<<i) != 0 {
			name := string("ARL"[i])
			user = append(user, o(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
				mu.Lock()
				defer mu.Unlock()
				calls = append(calls, fmt.Sprintf("%s%d", name, len(m["t"])))
			}))
		}
	}
	user = append(user, kgo.HeartbeatInterval(100*time.Millisecond))
	cl := build(c.ListenAddrs(), user)
	// Poll until the member has settled into the nth sync and then some.
	settle := func(n int64) {
		testenv.Eventually(t, 30*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			cl.PollRecords(ctx, 10)
			cl.AllowRebalance()
			return syncs.Load() >= n && beats.Load() >= 5
		}, fmt.Sprintf("sync %d and 5 heartbeats", n))
	}
	settle(1)
	before := syncs.Load()
	lose.Store(true) // UNKNOWN_MEMBER_ID: lost, then rejoin
	settle(before + 1)
	cl.CloseAllowingRebalance() // leave: revoked
	mu.Lock()
	defer mu.Unlock()
	return strings.Join(calls, " ")
}

// Caller callbacks are never replaced: every combination gets the calls it got
// from the v0.4 client, and any of them keeps ByKey on the batch path.
func TestCallerPartitionCallbacksKeepBatch(t *testing.T) {
	for mask := range 8 {
		t.Run(fmt.Sprintf("assigned=%v revoked=%v lost=%v", mask&1 != 0, mask&2 != 0, mask&4 != 0), func(t *testing.T) {
			t.Parallel()
			v04 := callbackLog(t, mask, func(brokers []string, user []kgo.Opt) *kgo.Client {
				cl, err := kgo.NewClient(append(user, kgo.SeedBrokers(brokers...), kgo.ConsumerGroup("g"),
					kgo.ConsumeTopics("t"), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())...)
				if err != nil {
					t.Fatal(err)
				}
				return cl
			})
			var w *worker
			got := callbackLog(t, mask, func(brokers []string, user []kgo.Opt) *kgo.Client {
				w = selected(t, streamConfig(brokers, "t", "g", user...))
				return w.cl
			})
			if got != v04 || (mask != 0 && got == "") {
				t.Errorf("calls = %q, want the v0.4 calls %q", got, v04)
			}
			if w.path.on != (mask == 0) {
				t.Errorf("streaming = %v (%q), want %v", w.path.on, w.path.why, mask == 0)
			}
		})
	}
}

// closingMechanism fails every authentication after Close, as a mechanism that
// owns a token source would.
type closingMechanism struct {
	sasl.Mechanism
	closes, late atomic.Int64
}

func (m *closingMechanism) Close() { m.closes.Add(1) }

func (m *closingMechanism) Authenticate(ctx context.Context, host string) (sasl.Session, []byte, error) {
	if m.closes.Load() > 0 {
		m.late.Add(1)
		return nil, nil, errors.New("mechanism is closed")
	}
	return m.Mechanism.Authenticate(ctx, host)
}

// Selecting the path must not build and close a second client: that would close
// the caller's SASL mechanisms before the real one uses them.
func TestSelectionKeepsSASLOpen(t *testing.T) {
	c := kfakeOnly(t, kfake.SeedTopics(1, "t"), kfake.EnableSASL(), kfake.Superuser("PLAIN", "u", "p"))
	var metadata atomic.Int64
	c.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		metadata.Add(1)
		return nil, nil, false
	})
	m := &closingMechanism{Mechanism: plain.Auth{User: "u", Pass: "p"}.AsMechanism()}
	pl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.SASL(plain.Auth{User: "u", Pass: "p"}.AsMechanism()))
	if err != nil {
		t.Fatal(err)
	}
	defer pl.Close()
	if err := pl.ProduceSync(context.Background(), records("t", 3)...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	var handled atomic.Int64
	cfg := streamConfig(c.ListenAddrs(), "t", "g",
		kgo.SASL(m), kgo.MetadataMaxAge(100*time.Millisecond), kgo.MetadataMinAge(50*time.Millisecond))
	cfg.Handler = func(context.Context, *kgo.Record) error { handled.Add(1); return nil }
	stop := run(t, cfg)
	testenv.Eventually(t, 30*time.Second, func() bool { return handled.Load() == 3 }, "3 records")
	seen := metadata.Load()
	testenv.Eventually(t, 30*time.Second, func() bool { return metadata.Load() >= seen+3 }, "3 more metadata refreshes")
	if n := m.closes.Load(); n != 0 {
		t.Errorf("mechanism closed %d times while Run was consuming", n)
	}
	if err := stop(); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if closes, late := m.closes.Load(), m.late.Load(); closes != 1 || late != 0 {
		t.Errorf("closed %d times and used %d times after Close, want 1 and 0", closes, late)
	}
}

// With a caller OnPartitionsRevoked but no OnPartitionsAssigned, ByKey takes the
// batch path, and our assign callback makes a new assignment wait for the batch
// in hand: the one difference from the v0.4 client.
func TestFallbackAssignWaitsForBatch(t *testing.T) {
	c := kfakeOnly(t, kfake.SeedTopics(1, "t"))
	brokers := c.ListenAddrs()
	var syncs atomic.Int64
	held, answer := make(chan struct{}), make(chan struct{})
	var answerOnce sync.Once
	answerSync := func() { answerOnce.Do(func() { close(answer) }) }
	var rejoin atomic.Bool
	c.ControlKey(int16(kmsg.SyncGroup), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if syncs.Add(1) == 2 {
			close(held)
			c.SleepControl(func() { <-answer })
		}
		return nil, nil, false
	})
	c.ControlKey(int16(kmsg.Heartbeat), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if rejoin.CompareAndSwap(true, false) {
			resp := r.ResponseKind().(*kmsg.HeartbeatResponse)
			resp.ErrorCode = kerr.RebalanceInProgress.Code
			return resp, nil, true
		}
		return nil, nil, false
	})

	var buf syncBuf
	assigns := func() int { return len(buf.lines("entering OnPartitionsAssigned")) }
	entered := make(chan int64, 8)
	gates := []chan struct{}{make(chan struct{}), make(chan struct{})}
	var once [2]sync.Once
	free := func(i int) { once[i].Do(func() { close(gates[i]) }) }
	cfg := streamConfig(brokers, "t", "g",
		kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {}),
		kgo.HeartbeatInterval(100*time.Millisecond),
		kgo.WithLogger(kgo.BasicLogger(&buf, kgo.LogLevelDebug, nil)))
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		entered <- r.Offset
		select {
		case <-gates[r.Offset]:
		case <-ctx.Done():
		}
		return nil
	}
	next := func(want int64) {
		t.Helper()
		select {
		case got := <-entered:
			if got != want {
				t.Fatalf("handling offset %d, want %d", got, want)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("offset %d never handled", want)
		}
	}

	testenv.Produce(t, brokers, records("t", 1)...)
	run(t, cfg)
	// Run before run's cleanup (LIFO), so a failing test still lets Run return.
	t.Cleanup(func() { free(0); free(1); answerSync() })
	next(0)
	rejoin.Store(true) // the rejoin waits for batch 1; hold its SyncGroup
	testenv.Eventually(t, 30*time.Second, func() bool { return !rejoin.Load() }, "the rebalance heartbeat")
	free(0)
	select {
	case <-held:
	case <-time.After(30 * time.Second):
		t.Fatal("no second SyncGroup")
	}
	testenv.Produce(t, brokers, records("t", 1)...)
	next(1) // batch 2 is open while the sync is unanswered
	before := assigns()
	answerSync()
	<-time.After(time.Second) // negative window: without the gate the callback is entered at once
	if got := assigns(); got != before {
		t.Errorf("assign callback entered while a batch was open (%d -> %d)", before, got)
	}
	free(1)
	testenv.Eventually(t, 30*time.Second, func() bool { return assigns() == before+1 }, "the assignment after the batch")
}

// admin returns a kadm client and a context for a few quick requests.
func admin(t *testing.T, brokers []string) (*kadm.Client, context.Context) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return kadm.NewClient(cl), ctx
}

// hasKIP848 reports whether every broker offers the KIP-848 protocol kgo uses.
func hasKIP848(t *testing.T, brokers []string) bool {
	t.Helper()
	adm, ctx := admin(t, brokers)
	all, err := adm.ApiVersions(ctx)
	if err != nil {
		t.Fatalf("ApiVersions: %v", err)
	}
	for _, b := range all {
		if v, ok := b.KeyMaxVersion(int16(kmsg.ConsumerGroupHeartbeat)); !ok || v < 1 {
			return false
		}
	}
	return true
}

// groupType asks the broker which protocol a group with members uses.
func groupType(t *testing.T, brokers []string, group string) string {
	t.Helper()
	adm, ctx := admin(t, brokers)
	if g, err := adm.DescribeConsumerGroups(ctx, group); err == nil && g[group].Err == nil && len(g[group].Members) > 0 {
		return "consumer"
	}
	g, err := adm.DescribeGroups(ctx, group)
	if err == nil && g[group].Err == nil && len(g[group].Members) > 0 {
		return "classic"
	}
	return fmt.Sprintf("none (classic describe: %v %v)", err, g[group].Err)
}

func TestIneligibleKeepsBatch(t *testing.T) {
	for name, tc := range map[string]struct {
		opts     []kgo.Opt
		consumer bool // expect a KIP-848 group where the broker has the protocol
	}{
		"eager":                         {[]kgo.Opt{kgo.Balancers(kgo.RangeBalancer())}, false},
		"KIP-848":                       {[]kgo.Opt{kgo.ServerSideBalancer()}, true},
		"KIP-848 downgraded to classic": {[]kgo.Opt{kgo.ServerSideBalancer(), kgo.MaxVersions(kversion.V3_9_0())}, false},
	} {
		t.Run(name, func(t *testing.T) {
			brokers := testenv.Brokers(t)
			topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
			testenv.Produce(t, brokers, records(topic, 5)...)
			var buf syncBuf
			var handled atomic.Int64
			cfg := streamConfig(brokers, topic, group, tc.opts...)
			cfg.Logger = slog.New(slog.NewTextHandler(&buf, nil))
			cfg.Handler = func(context.Context, *kgo.Record) error { handled.Add(1); return nil }
			cfg.PartitionWindow, cfg.DrainTimeout = 1, 10*time.Hour // both ignored
			cfg.Hooks.OnWindowFull = func(WindowFullEvent) { t.Error("OnWindowFull on the batch path") }
			cfg.Hooks.OnDrain = func(DrainEvent) { t.Error("OnDrain on the batch path") }
			stop := run(t, cfg)
			testenv.Eventually(t, 60*time.Second, func() bool {
				return testenv.Committed(t, brokers, group, topic)[0] == 5
			}, "5 records committed")
			want := "classic"
			if tc.consumer && hasKIP848(t, brokers) {
				want = "consumer"
			}
			got := groupType(t, brokers, group)
			t.Logf("group type %q, broker has KIP-848: %v", got, hasKIP848(t, brokers))
			if got != want {
				t.Errorf("the broker lists a %q group, want %q", got, want)
			}
			if err := stop(); err != nil {
				t.Fatalf("Run = %v", err)
			}
			if n := handled.Load(); n != 5 {
				t.Errorf("handled %d records, want 5", n)
			}
			if got := buf.lines("level=WARN", "batch path"); len(got) != 1 {
				t.Errorf("%d batch path logs, want 1: %s", len(got), buf.String())
			}
		})
	}
}

// kgo still honours the hidden KIP-848 opt-in, so it must stay ineligible. Fails
// when kgo drops the key: then remove the check with it.
func TestBetaContextKeyStillHonoured(t *testing.T) {
	c := kfakeOnly(t, kfake.SeedTopics(1, "t"))
	cfg := streamConfig(c.ListenAddrs(), "t", "g", beta())
	if w := selected(t, streamConfig(c.ListenAddrs(), "t", "other", beta())); w.path.on {
		t.Error("the beta context key selected streaming")
	}
	testenv.Produce(t, c.ListenAddrs(), records("t", 1)...)
	var handled atomic.Int64
	cfg.Handler = func(context.Context, *kgo.Record) error { handled.Add(1); return nil }
	run(t, cfg)
	testenv.Eventually(t, 30*time.Second, func() bool { return handled.Load() == 1 }, "the record")

	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	adm, ctx := kadm.NewClient(cl), context.Background()
	g848, err := adm.DescribeConsumerGroups(ctx, "g")
	if err != nil || g848["g"].Err != nil || len(g848["g"].Members) != 1 {
		t.Fatalf("ConsumerGroupDescribe = %+v, %v; want one KIP-848 member", g848["g"], err)
	}
	classic, _ := adm.DescribeGroups(ctx, "g")
	if got := classic["g"]; !errors.Is(got.Err, kerr.GroupIDNotFound) {
		t.Errorf("DescribeGroups = state %q err %v, want GROUP_ID_NOT_FOUND (not a classic group)", got.State, got.Err)
	}
}
