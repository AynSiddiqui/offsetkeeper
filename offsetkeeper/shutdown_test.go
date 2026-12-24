package offsetkeeper

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// These tests drive streaming through Run.

// running is a Run in progress.
type running struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error // valid once done is closed
}

// launch starts Run. g, if any, handles the records and is released before the
// cleanup waits for Run.
func launch(t *testing.T, cfg Config, g *gated) *running {
	t.Helper()
	if g != nil {
		cfg.Handler = g.handle
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{cancel: cancel, done: make(chan struct{})}
	go func() { defer close(r.done); r.err = Run(ctx, cfg) }()
	t.Cleanup(func() {
		if g != nil {
			g.releaseAll()
		}
		cancel()
		select {
		case <-r.done:
		case <-time.After(30 * time.Second):
			t.Error("Run did not return after the cancel")
		}
	})
	return r
}

// wait returns Run's error and how long after from it returned.
func (r *running) wait(t *testing.T, from time.Time) (time.Duration, error) {
	t.Helper()
	select {
	case <-r.done:
		return time.Since(from), r.err
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return")
		return 0, nil
	}
}

func (r *running) stop(t *testing.T) (time.Duration, error) {
	t.Helper()
	from := time.Now()
	r.cancel()
	return r.wait(t, from)
}

func committedAt(t *testing.T, brokers []string, group, topic string, partition int32) int64 {
	t.Helper()
	at, ok := testenv.Committed(t, brokers, group, topic)[partition]
	if !ok {
		return -1
	}
	return at
}

// ByKey does not wait for a poll batch: a held record blocks only its own key,
// and the settled prefixes are committed while Run is running.
func TestStreamingPrefixProgress(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	g := newGated()
	g.release("a0", "c0", "d0", "e0", "f0")
	r := launch(t, streamConfig(brokers, topic, group), g)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0", "c0")...)
	g.await(t, "a0", "b0", "c0")
	testenv.Produce(t, brokers, keyed(topic, 1, "d0", "e0")...) // a later poll
	g.await(t, "d0", "e0")
	at := func(p int32, want int64) func() bool {
		return func() bool { return committedAt(t, brokers, group, topic, p) == want }
	}
	eventually(t, "the healthy partition committed", at(1, 2))
	eventually(t, "the prefix before the held record", at(0, 1))
	<-time.After(1200 * time.Millisecond) // negative window: longer than the commit retry
	if got := committedAt(t, brokers, group, topic, 0); got != 1 {
		t.Fatalf("committed %d past the held record", got)
	}
	testenv.Produce(t, brokers, keyed(topic, 0, "f0")...)
	g.await(t, "f0")
	g.release("b0")
	eventually(t, "the released prefix committed during Run", at(0, 4))
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v", err)
	}
}

// A cancel stops new records, waits for the running ones and commits the prefix.
func TestShutdownDrainsLanes(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0", "a1")...)
	g := newGated()
	g.release("b0")
	var d drains
	cfg := streamConfig(brokers, topic, group)
	cfg.Hooks.OnDrain = d.add
	r := launch(t, cfg, g)
	g.await(t, "a0", "b0")
	<-time.After(300 * time.Millisecond) // b0 settles behind the held a0
	r.cancel()
	stays(t, r.done, "Run with a handler running")
	g.release("a0")
	if _, err := r.wait(t, time.Now()); err != nil {
		t.Errorf("Run = %v", err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != 2 {
		t.Errorf("committed %d, want 2: a0 and b0", got)
	}
	if g.ran("a1") {
		t.Error("a record started after the cancel")
	}
	d.want(t, drainOf("shutdown", topic, []int32{0}, 1, 1, 0))
}

func TestShutdownBoundedWithStuckHandler(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0")...)
	g := newGated()
	g.release("a0")
	var d drains
	var buf syncBuf
	cfg := streamConfig(brokers, topic, group)
	cfg.DrainTimeout, cfg.Hooks.OnDrain = 500*time.Millisecond, d.add
	logTo(&buf)(&cfg)
	r := launch(t, cfg, g)
	g.await(t, "a0", "b0")
	eventually(t, "a0 committed", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	took, err := r.stop(t)
	if err != nil || took < 500*time.Millisecond || took > 5*time.Second {
		t.Errorf("Run = %v after %s, want nil after about DrainTimeout", err, took)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != 1 {
		t.Errorf("committed %d, want 1: the stuck record is redelivered", got)
	}
	d.want(t, drainOf("shutdown", topic, []int32{0}, 0, 1, 1))
	if len(buf.lines("level=ERROR", "abandoned", "count=1")) != 1 {
		t.Errorf("log lacks the abandonment: %s", buf.String())
	}
}

// One DrainTimeout covers every partition together.
func TestShutdownDrainParallelBound(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 10), testenv.Group(t)
	var running atomic.Int64
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	cfg := streamConfig(brokers, topic, group)
	cfg.DrainTimeout = time.Second
	cfg.Handler = func(context.Context, *kgo.Record) error { running.Add(1); <-release; return nil }
	for p := range int32(10) {
		testenv.Produce(t, brokers, keyed(topic, p, "a0")...)
	}
	r := launch(t, cfg, nil)
	eventually(t, "ten stuck handlers", func() bool { return running.Load() == 10 })
	if took, err := r.stop(t); err != nil || took > 3*time.Second {
		t.Errorf("Run = %v after %s, want nil within one DrainTimeout", err, took)
	}
}

// A dead-letter produce the broker never answers is abandoned like a handler.
func TestShutdownBoundedWithStuckDLQ(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
	held, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(release) })
	var once sync.Once
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		once.Do(func() { close(held) })
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	cfg := streamConfig(brokers, topic, group)
	cfg.DLQTopic, cfg.MaxAttempts, cfg.DrainTimeout = dlq, 1, 500*time.Millisecond
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	r := launch(t, cfg, nil)
	ends(t, held, "the dead letter reaching the broker")
	// DrainTimeout, then the leave (5s) behind it on a held connection at worst, then kgo's close.
	if took, err := r.stop(t); err != nil || took > 10*time.Second {
		t.Errorf("Run = %v after %s", err, took)
	}
}

// Every request after the stop goes unanswered.
func TestStreamingBlackholeShutdownBound(t *testing.T) {
	shortCommits(t, time.Second)
	c, brokers, topic := faults(t, 1)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
	g := newGated()
	cfg := streamConfig(brokers, topic, testenv.Group(t))
	cfg.DrainTimeout = 500 * time.Millisecond
	r := launch(t, cfg, g)
	g.await(t, "a0")
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	c.Control(func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	from := time.Now()
	r.cancel()
	g.release("a0")
	took, err := r.wait(t, from)
	if err == nil || !strings.HasPrefix(err.Error(), "offsetkeeper: commit: ") {
		t.Errorf("Run = %v, want the commit error", err)
	}
	// DrainTimeout + two commit waits + the 5s leave + kgo's close.
	if bound := 500*time.Millisecond + 2*commitTimeout + leaveTimeout + 2*time.Second + time.Second; took > bound {
		t.Errorf("Run returned after %s, want within %s", took, bound)
	}
}

// A final commit failure that is not an ownership change is returned, after the
// processing error if there is one.
func TestShutdownReturnsFinalCommitError(t *testing.T) {
	for name, fails := range map[string]bool{"on a cancel": false, "after a processing error": true} {
		t.Run(name, func(t *testing.T) {
			c, brokers, topic := faults(t, 2)
			testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
			answer(c, 100, kerr.GroupAuthorizationFailed.Code)
			boom := errors.New("boom")
			g := newGated()
			g.then["x0"] = func() error { return boom }
			cfg := streamConfig(brokers, topic, testenv.Group(t))
			cfg.MaxAttempts = 1
			r := launch(t, cfg, g)
			g.await(t, "a0")
			if fails {
				testenv.Produce(t, brokers, keyed(topic, 1, "x0")...)
				g.await(t, "x0")
				g.release("x0")
				<-time.After(300 * time.Millisecond) // the failure, then a0 settles in the drain
			} else {
				r.cancel()
			}
			g.release("a0")
			_, err := r.wait(t, time.Now())
			if !errors.Is(err, kerr.GroupAuthorizationFailed) || !strings.Contains(err.Error(), "offsetkeeper: commit: ") {
				t.Fatalf("Run = %v, want the commit error", err)
			}
			if fails && (!errors.Is(err, boom) || strings.Index(err.Error(), "boom") > strings.Index(err.Error(), "commit: ")) {
				t.Errorf("Run = %v, want the handler error first", err)
			}
		})
	}
}

// A reply that repeats a partition is judged fatal first, then any other
// error, then a membership code: a timeout is the verdict in either order, so
// the shutdown returns it either way and a membership refusal cannot mask it.
func TestDuplicateResultTimeoutOutranksMembership(t *testing.T) {
	for name, codes := range map[string][2]int16{
		"timeout then membership": {kerr.RequestTimedOut.Code, kerr.IllegalGeneration.Code},
		"membership then timeout": {kerr.IllegalGeneration.Code, kerr.RequestTimedOut.Code},
	} {
		t.Run(name, func(t *testing.T) {
			c, brokers, topic := faults(t, 1)
			g := newGated()
			r := launch(t, streamConfig(brokers, topic, testenv.Group(t)), g)
			testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
			g.await(t, "a0")
			c.ControlKey(int16(kmsg.OffsetCommit), func(m kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				req := m.(*kmsg.OffsetCommitRequest)
				q := req.Topics[0]
				resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
				resp.Topics = []kmsg.OffsetCommitResponseTopic{{Topic: q.Topic, TopicID: q.TopicID,
					Partitions: []kmsg.OffsetCommitResponseTopicPartition{
						{Partition: 0, ErrorCode: codes[0]}, {Partition: 0, ErrorCode: codes[1]}}}}
				return resp, nil, true
			})
			r.cancel()
			g.release("a0")
			_, err := r.wait(t, time.Now())
			if !errors.Is(err, kerr.RequestTimedOut) || !strings.Contains(err.Error(), "offsetkeeper: commit: ") {
				t.Fatalf("Run = %v, want the commit timeout in either order", err)
			}
		})
	}
}

// A background commit is still unanswered while a revoke and the shutdown each
// take partitions.
func TestShutdownShortDrainWithActiveCommit(t *testing.T) {
	shortCommits(t, time.Second)
	c, brokers, topic := faults(t, 2)
	group := testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0")...)
	testenv.Produce(t, brokers, keyed(topic, 1, "c0", "d0")...)
	release := hold(t, c)
	g := newGated()
	g.release("a0", "c0")
	// The leave queues behind the held commit: a short session lets the group
	// drop the first member, so that the second one's join ends.
	session := kgo.SessionTimeout(6 * time.Second)
	cfg := streamConfig(brokers, topic, group, session, kgo.HeartbeatInterval(100*time.Millisecond))
	cfg.DrainTimeout = 300 * time.Millisecond
	r := launch(t, cfg, g)
	g.await(t, "a0", "b0", "c0", "d0")
	<-time.After(300 * time.Millisecond) // the committer sends and is held
	second(t, brokers, topic, group, nil, session)
	<-time.After(500 * time.Millisecond) // the revoke begins
	took, err := r.stop(t)
	if bound := cfg.DrainTimeout + 2*commitTimeout + leaveTimeout + 2*time.Second + time.Second; took > bound {
		t.Errorf("Run = %v after %s, want within %s", err, took, bound)
	}
	release()
}

// A cancel while a revoke drains: both end by one DrainTimeout, though no poll
// returns while the callback runs.
func TestShutdownDuringRevokeBounded(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	for p := range int32(2) {
		testenv.Produce(t, brokers, keyed(topic, p, "a0")...)
	}
	var running atomic.Int64
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	cfg := streamConfig(brokers, topic, group, kgo.HeartbeatInterval(100*time.Millisecond))
	cfg.DrainTimeout = 3 * time.Second
	cfg.Handler = func(context.Context, *kgo.Record) error { running.Add(1); <-release; return nil }
	var logs syncBuf
	cfg.ClientOpts = append(cfg.ClientOpts, kgo.WithLogger(kgo.BasicLogger(&logs, kgo.LogLevelDebug, nil)))
	r := launch(t, cfg, nil)
	eventually(t, "both handlers stuck", func() bool { return running.Load() == 2 })
	second(t, brokers, topic, group, nil)
	testenv.Eventually(t, 30*time.Second, func() bool { return len(logs.lines("entering OnPartitionsRevoked")) > 0 }, "the revoke")
	if took, err := r.stop(t); err != nil || took > 4500*time.Millisecond {
		t.Errorf("Run = %v after %s, want nil about one DrainTimeout (3s) after the cancel", err, took)
	}
}

// The leave calls onRevoked again: it finds nothing, commits nothing and
// reports nothing.
func TestLeaveTimeRevokeIsNoop(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
	var d drains
	var logs syncBuf
	var commits atomic.Int64
	g := newGated()
	cfg := streamConfig(brokers, topic, group, kgo.WithLogger(kgo.BasicLogger(&logs, kgo.LogLevelDebug, nil)))
	cfg.Hooks.OnDrain = d.add
	cfg.Hooks.OnCommit = func(CommitEvent) { commits.Add(1) }
	r := launch(t, cfg, g)
	g.await(t, "a0")
	r.cancel()
	stays(t, r.done, "Run with a handler running")
	g.release("a0")
	if _, err := r.wait(t, time.Now()); err != nil {
		t.Errorf("Run = %v", err)
	}
	if len(logs.lines("entering OnPartitionsRevoked")) == 0 {
		t.Fatal("the leave did not call onRevoked: the test shows nothing")
	}
	d.want(t, drainOf("shutdown", topic, []int32{0}, 1, 0, 0))
	if n := commits.Load(); n != 1 {
		t.Errorf("%d commit events, want the one final commit", n)
	}
}

func TestStreamingDLQFailureDrains(t *testing.T) {
	c, brokers, topic := faults(t, 2)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
	g := newGated()
	g.then["x0"] = func() error { return errors.New("boom") }
	cfg := streamConfig(brokers, topic, group)
	cfg.DLQTopic, cfg.MaxAttempts = dlq, 1
	r := launch(t, cfg, g)
	g.await(t, "a0")
	testenv.Produce(t, brokers, keyed(topic, 1, "x0")...)
	g.await(t, "x0")
	c.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		return rejectDLQ(req.(*kmsg.ProduceRequest)), nil, true
	})
	g.release("x0")
	stays(t, r.done, "Run with a handler still running")
	g.release("a0")
	if _, err := r.wait(t, time.Now()); !errors.Is(err, kerr.MessageTooLarge) {
		t.Errorf("Run = %v, want the failed dead letter", err)
	}
	if a, x := committedAt(t, brokers, group, topic, 0), committedAt(t, brokers, group, topic, 1); a != 1 || x != -1 {
		t.Errorf("committed %d and %d, want 1 (drained) and nothing (failed)", a, x)
	}
}

func rejectDLQ(req *kmsg.ProduceRequest) *kmsg.ProduceResponse {
	resp := req.ResponseKind().(*kmsg.ProduceResponse)
	for _, t := range req.Topics {
		rt := kmsg.NewProduceResponseTopic()
		rt.Topic, rt.TopicID = t.Topic, t.TopicID
		for _, p := range t.Partitions {
			rp := kmsg.NewProduceResponseTopicPartition()
			rp.Partition, rp.ErrorCode = p.Partition, kerr.MessageTooLarge.Code
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

func TestStreamingGoexitDrains(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 2), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
	g := newGated()
	g.then["x0"] = func() error { runtime.Goexit(); return nil }
	r := launch(t, streamConfig(brokers, topic, group), g)
	g.await(t, "a0")
	testenv.Produce(t, brokers, keyed(topic, 1, "x0")...)
	g.release("x0")
	stays(t, r.done, "Run with a handler still running")
	g.release("a0")
	if _, err := r.wait(t, time.Now()); err == nil || !strings.Contains(err.Error(), "Goexit") {
		t.Errorf("Run = %v, want the Goexit", err)
	}
	if a, x := committedAt(t, brokers, group, topic, 0), committedAt(t, brokers, group, topic, 1); a != 1 || x != -1 {
		t.Errorf("committed %d and %d, want 1 and nothing", a, x)
	}
}

// Every hook fires for its events, none without one, and none after Run.
func TestStreamingHookLifecycle(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	var mu sync.Mutex
	var log []string
	var settled []int64
	var records, retries, full int
	add := func(s string) { mu.Lock(); defer mu.Unlock(); log = append(log, s) }
	var tries atomic.Int64
	var d drains
	cfg := streamConfig(brokers, topic, group)
	cfg.PartitionWindow, cfg.Backoff = 2, time.Millisecond
	cfg.Handler = func(_ context.Context, r *kgo.Record) error {
		if r.Offset == 0 && tries.Add(1) == 1 {
			return errors.New("once")
		}
		return nil
	}
	cfg.Hooks = Hooks{
		OnSettled: func(e SettleEvent) { mu.Lock(); settled = append(settled, e.Offset); mu.Unlock(); add("settled") },
		OnRetry:   func(RetryEvent) { mu.Lock(); retries++; mu.Unlock(); add("retry") },
		OnCommit: func(e CommitEvent) {
			if e.Records == 0 || e.Err != nil {
				t.Errorf("OnCommit %+v", e)
			}
			mu.Lock()
			records += e.Records
			mu.Unlock()
			add("commit")
		},
		OnWindowFull: func(e WindowFullEvent) { mu.Lock(); full++; mu.Unlock(); add("full") },
		OnDrain:      func(e DrainEvent) { d.add(e); add("drain") },
	}
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0", "c0", "d0", "e0")...)
	r := launch(t, cfg, nil)
	eventually(t, "all committed", func() bool { return committedAt(t, brokers, group, topic, 0) == 5 })
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	atReturn := len(log)
	slices.Sort(settled)
	if !slices.Equal(settled, []int64{0, 1, 2, 3, 4}) || retries != 1 || records != 5 || full == 0 {
		t.Errorf("settled %v, %d retries, %d records committed, %d window-full; want each once and 5", settled, retries, records, full)
	}
	d.want(t, drainOf("shutdown", topic, []int32{0}, 0, 0, 0))
	mu.Unlock()
	<-time.After(200 * time.Millisecond) // negative window
	mu.Lock()
	if len(log) != atReturn {
		t.Errorf("hooks after Run returned: %v", log[atReturn:])
	}
}

// The client closes only after the committer has stopped, so no commit ever
// fails with kgo.ErrClientClosed, which would stop Run as a permanent error. A
// static member, so that closing sends no leave behind the held commit and would
// fail it at once.
func TestShutdownNeverReportsClientClosed(t *testing.T) {
	shortCommits(t, time.Second)
	c, brokers, topic := faults(t, 1)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0")...)
	release := hold(t, c)
	var mu sync.Mutex
	var failed []error
	var logs syncBuf
	cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.InstanceID("closing"))
	cfg.Hooks.OnCommit = func(e CommitEvent) { mu.Lock(); defer mu.Unlock(); failed = append(failed, e.Err) }
	logTo(&logs)(&cfg)
	r := launch(t, cfg, nil)
	<-time.After(500 * time.Millisecond) // a background commit is held
	_, err := r.stop(t)
	release()
	if errors.Is(err, kgo.ErrClientClosed) {
		t.Errorf("Run = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(failed) == 0 || slices.ContainsFunc(failed, func(err error) bool { return errors.Is(err, kgo.ErrClientClosed) }) {
		t.Errorf("OnCommit errors %v, want the unanswered commits and none from a closed client", failed)
	}
	if l := logs.lines("client closed"); len(l) != 0 {
		t.Errorf("log: %v", l)
	}
}
