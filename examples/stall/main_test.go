package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// The tests assert only what the engine's output can prove, plus the broker's
// own state read independently by the test. They poll to a deadline; there is
// no time.Sleep waiting for state. Every fault is injected with kfake's
// ControlKey, the recipe offsetkeeper's reset suite uses.

const (
	awaitTimeout    = 15 * time.Second
	reassignTimeout = 45 * time.Second
	testTick        = 20 * time.Millisecond
	testStall       = 50 * time.Millisecond
)

// collector captures the engine's lines.
type collector struct {
	mu    sync.Mutex
	lines []string
}

func (c *collector) add(line string) {
	c.mu.Lock()
	c.lines = append(c.lines, line)
	c.mu.Unlock()
}

func (c *collector) all() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines...)
}

// has reports whether any line contains substr.
func (c *collector) has(substr string) bool {
	for _, l := range c.all() {
		if strings.Contains(l, substr) {
			return true
		}
	}
	return false
}

// await waits for a line containing substr and returns it.
func (c *collector) await(t *testing.T, substr string, timeout time.Duration) string {
	t.Helper()
	var got string
	await(t, timeout, "a line containing "+substr, func() bool {
		for _, l := range c.all() {
			if strings.Contains(l, substr) {
				got = l
				return true
			}
		}
		return false
	})
	return got
}

// awaitNone gives the run a few more ticks and then fails if any line
// contains substr.
func awaitNone(t *testing.T, eng *Engine, c *collector, substr string) {
	t.Helper()
	before := eng.ticks.Load()
	await(t, awaitTimeout, "ticks to pass", func() bool { return eng.ticks.Load() >= before+3 })
	if c.has(substr) {
		t.Errorf("output contains %q: %v", substr, c.all())
	}
}

// await polls cond to a deadline. Like testenv.Eventually it may Fatalf on an
// assertion timeout; it never sleeps to wait for state.
func await(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	if cond() {
		return
	}
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case <-deadline.C:
			t.Fatalf("not met within %s: %s", timeout, what)
		case <-tick.C:
			if cond() {
				return
			}
		}
	}
}

// checker reads the group's committed offsets with a client of its own.
type checker struct {
	cl *kgo.Client
}

func newChecker(t *testing.T, brokers []string) *checker {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("reader client: %v", err)
	}
	t.Cleanup(cl.Close)
	return &checker{cl: cl}
}

// committed returns the group's committed offset per partition, or ok=false
// when the read itself failed (the group may not exist yet).
func (c *checker) committed(group, topic string) (map[int32]int64, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := kadm.NewClient(c.cl).FetchOffsets(ctx, group)
	if err != nil {
		return nil, false
	}
	out := map[int32]int64{}
	for p, o := range resp[topic] {
		if o.Err == nil && o.At >= 0 {
			out[p] = o.At
		}
	}
	return out, true
}

func (c *checker) awaitCommitted(t *testing.T, group, topic string, want map[int32]int64, timeout time.Duration) {
	t.Helper()
	await(t, timeout, "the group checkpoint to be "+fmtWant(want), func() bool {
		got, ok := c.committed(group, topic)
		return ok && maps.Equal(got, want)
	})
}

func (c *checker) awaitNoCommit(t *testing.T, group, topic string, timeout time.Duration) {
	t.Helper()
	await(t, timeout, "the group to have no committed offset", func() bool {
		got, ok := c.committed(group, topic)
		return ok && len(got) == 0
	})
}

func fmtWant(m map[int32]int64) string {
	if len(m) == 0 {
		return "none"
	}
	parts := make([]string, 0, len(m))
	for p, o := range m {
		parts = append(parts, fmt.Sprintf("%d:%d", p, o))
	}
	slices.Sort(parts)
	return strings.Join(parts, " ")
}

// awaitEngineCheckpoint waits until the engine's own independent read has
// observed the given committed offset for a partition, so a later injected
// read failure ages a known value.
func awaitEngineCheckpoint(t *testing.T, eng *Engine, topic string, partition int32, want int64, timeout time.Duration) {
	t.Helper()
	key := partKey{topic, partition}
	await(t, timeout, "the engine's independent read to observe checkpoint "+fmt.Sprint(want), func() bool {
		eng.mu.Lock()
		defer eng.mu.Unlock()
		rs := eng.reads[key]
		return rs != nil && rs.ckptOK && rs.ckptHas && rs.ckpt == want
	})
}

// newCluster starts a kfake cluster with a ready topic.
func newCluster(t *testing.T, topic string, partitions int32) (*kfake.Cluster, []string) {
	t.Helper()
	c, err := kfakeCluster()
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(c.Close)
	if err := createTopic(c, topic, partitions); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := waitReadable(ctx, c.ListenAddrs(), topic, partitions); err != nil {
		t.Fatalf("topic not ready: %v", err)
	}
	return c, c.ListenAddrs()
}

func names(t *testing.T) (topic, group string) {
	t.Helper()
	topic = strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	return topic, topic + "-group"
}

func testEngine(c *collector, maxOpen int) *Engine {
	return &Engine{tick: testTick, stallAfter: testStall, maxOpen: maxOpen, out: c.add}
}

// startRun starts eng.Run in a goroutine the test owns and waits for; the
// test consumes done. The cleanups run in reverse order: any handler hold is
// released, then the run cancelled.
func startRun(t *testing.T, eng *Engine, ctx context.Context, cancel context.CancelFunc, cfg offsetkeeper.Config, release func()) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- eng.Run(ctx, cfg) }()
	t.Cleanup(cancel)
	if release != nil {
		t.Cleanup(release) // runs before cancel: the handler must be free
	}
	return done
}

func baseCfg(brokers []string, group, topic string, h offsetkeeper.Handler, eng *Engine, opts ...kgo.Opt) offsetkeeper.Config {
	return offsetkeeper.Config{
		Brokers:    brokers,
		Group:      group,
		Topics:     []string{topic},
		Handler:    h,
		Hooks:      eng.Hooks(),
		ClientOpts: opts,
	}
}

// Case 1: the first handler call hangs. The wrapper's open entry is the only
// direct evidence; the line must say so and keep the stage beyond the handler
// unknown. The committed offset must never move.
func TestHungFirstCall(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0"); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	freeRelease := sync.OnceFunc(func() { close(release) })
	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	done := startRun(t, eng, ctx, cancel, baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		<-release
		return nil
	}, eng), freeRelease)

	line := col.await(t, "handler open at offset 0", awaitTimeout)
	if !strings.Contains(line, "unknown") {
		t.Errorf("hung line does not say unknown: %s", line)
	}
	if !strings.Contains(line, "action: inspect what the handler waits on downstream") {
		t.Errorf("hung line lacks the safe action: %s", line)
	}
	if !strings.Contains(line, "committed=none") {
		t.Errorf("hung line does not show committed=none: %s", line)
	}
	awaitNone(t, eng, col, "settled at")
	ch := newChecker(t, brokers)
	ch.awaitNoCommit(t, group, topic, awaitTimeout)

	freeRelease()
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 1}, awaitTimeout)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if !col.has("Run ended cleanly") {
		t.Errorf("no clean end line: %v", col.all())
	}
	if !col.has("confirmed commits: " + topic + "/0=1") {
		t.Errorf("end line lacks the confirmed commit: %v", col.all())
	}
}

// Case 2: a long backoff. OnRetry announces the wait; the line must name the
// announced Backoff and must not call the partition stuck while the wait
// stands. Mutant: ignoring RetryEvent.Backoff fails this test.
func TestLongBackoff(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0"); err != nil {
		t.Fatal(err)
	}
	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	cfg := baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		return errors.New("boom")
	}, eng)
	cfg.MaxAttempts = 3
	cfg.Backoff = 30 * time.Second
	done := startRun(t, eng, ctx, cancel, cfg, nil)

	line := col.await(t, "attempt 1 failed", awaitTimeout)
	if !strings.Contains(line, "30s") {
		t.Errorf("backoff line does not name the announced 30s wait: %s", line)
	}
	if !strings.Contains(line, "waiting out the announced") {
		t.Errorf("backoff line does not say the wait stands: %s", line)
	}
	awaitNone(t, eng, col, "stuck")
	awaitNone(t, eng, col, "dead-lettered")
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil after cancel", err)
	}
}

// Case 3: an unanswered DLQ write, with MaxAttempts=1 so no OnRetry ever
// fires. The line must say the stage is unknown and a DLQ write possible, and
// nothing may commit at or past the dead-lettered offset before the ack.
// Record keys, values and the handler's error text must never appear.
func TestUnansweredDLQWrite(t *testing.T) {
	topic, group := names(t)
	dlq := topic + "-dlq"
	c, brokers := newCluster(t, topic, 1)
	if err := createTopic(c, dlq, 1); err != nil {
		t.Fatal(err)
	}
	hold := make(chan struct{})
	freeHold := sync.OnceFunc(func() { close(hold) })
	// One record with a secret key and value, handled by a failing handler.
	// Seeded before the hold is registered: Produce v10+ carries topic
	// IDs, not names, so filtering the hold by topic name never matches.
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	pctx, pcancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer pcancel()
	err = cl.ProduceSync(pctx, &kgo.Record{Topic: topic, Key: []byte("secret-key-7"), Value: []byte("secret-value-99")}).FirstErr()
	cl.Close()
	if err != nil {
		t.Fatal(err)
	}
	// Hold every produce from here on: the only produce after this
	// point is the library's dead-letter write.
	c.ControlKey(int16(kmsg.Produce), func(_ kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-hold })
		return nil, nil, false
	})

	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	cfg := baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		return errors.New("secret-value-42")
	}, eng)
	cfg.MaxAttempts = 1 // no retries: the DLQ write does not follow a last OnRetry
	cfg.DLQTopic = dlq
	done := startRun(t, eng, ctx, cancel, cfg, freeHold)

	line := col.await(t, "stage unknown", awaitTimeout)
	if !strings.Contains(line, "DLQ write may be in progress") {
		t.Errorf("unknown-stage line does not name the DLQ possibility: %s", line)
	}
	if !strings.Contains(line, "handler returned failed") {
		t.Errorf("unknown-stage line lacks the wrapper evidence: %s", line)
	}
	awaitNone(t, eng, col, "attempt 1 failed") // MaxAttempts=1 fires no OnRetry
	awaitNone(t, eng, col, "waiting out the announced")
	awaitNone(t, eng, col, "dead-lettered") // nothing settled before the ack
	awaitNone(t, eng, col, "settled at")
	awaitNone(t, eng, col, "settled by a DLQ ack")
	awaitNone(t, eng, col, "secret-key-7")
	awaitNone(t, eng, col, "secret-value-99")
	awaitNone(t, eng, col, "secret-value-42")
	ch := newChecker(t, brokers)
	ch.awaitNoCommit(t, group, topic, awaitTimeout) // nothing committed at or past the dead letter

	freeHold() // the ack arrives: the record settles and commits
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 1}, awaitTimeout)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if !col.has("Run ended cleanly") {
		t.Errorf("no clean end line: %v", col.all())
	}
}

// A Permanent error skips retries like MaxAttempts=1: no OnRetry may be
// claimed for it, with and without a DLQ. The handler's error text must never
// reach the output.
func TestPermanentNoRetry(t *testing.T) {
	t.Run("with DLQ", func(t *testing.T) {
		topic, group := names(t)
		dlq := topic + "-dlq"
		c, brokers := newCluster(t, topic, 1)
		if err := createTopic(c, dlq, 1); err != nil {
			t.Fatal(err)
		}
		if err := produce(brokers, topic, 0, "a0"); err != nil {
			t.Fatal(err)
		}
		col := &collector{}
		eng := testEngine(col, 0)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		cfg := baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
			return offsetkeeper.Permanent(errors.New("secret-value-42"))
		}, eng)
		cfg.MaxAttempts = 3
		cfg.DLQTopic = dlq
		done := startRun(t, eng, ctx, cancel, cfg, nil)

		// The dead letter is written and acked: the record settles and commits.
		ch := newChecker(t, brokers)
		ch.awaitCommitted(t, group, topic, map[int32]int64{0: 1}, awaitTimeout)
		awaitNone(t, eng, col, "attempt 1 failed")
		awaitNone(t, eng, col, "waiting out the announced")
		awaitNone(t, eng, col, "secret-value-42")
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
		if !col.has("Run ended cleanly") {
			t.Errorf("no clean end line: %v", col.all())
		}
	})
	t.Run("without DLQ", func(t *testing.T) {
		topic, group := names(t)
		_, brokers := newCluster(t, topic, 1)
		if err := produce(brokers, topic, 0, "a0"); err != nil {
			t.Fatal(err)
		}
		col := &collector{}
		eng := testEngine(col, 0)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		cfg := baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
			return offsetkeeper.Permanent(errors.New("secret-value-42"))
		}, eng)
		cfg.MaxAttempts = 3 // no DLQTopic: the failed record stops Run
		done := make(chan error, 1)
		go func() { done <- eng.Run(ctx, cfg) }()
		t.Cleanup(cancel)

		var runErr error
		await(t, awaitTimeout, "Run to fail on the permanent error", func() bool {
			select {
			case runErr = <-done:
				return true
			default:
				return false
			}
		})
		if runErr == nil {
			t.Fatal("Run = nil, want the handler error")
		}
		if col.has("attempt 1 failed") || col.has("waiting out the announced") {
			t.Errorf("a Permanent error produced retry claims: %v", col.all())
		}
		if col.has("secret-value-42") {
			t.Errorf("the handler's error text reached the output: %v", col.all())
		}
		if !col.has("Run ended with an error") {
			t.Errorf("no error end line: %v", col.all())
		}
		ch := newChecker(t, brokers)
		ch.awaitNoCommit(t, group, topic, awaitTimeout)
	})
}

// Case 4: a failing commit. The outcome is ambiguous on every path: the line
// must say it may or may not have been applied and point at the checkpoint,
// never at a replay. Mutant: treating the error as unapplied fails.
func TestCommitErrorAmbiguous(t *testing.T) {
	topic, group := names(t)
	c, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0"); err != nil {
		t.Fatal(err)
	}
	// The first commit gets a broker error for every partition.
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		req := r.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, rt := range req.Topics {
			newT := kmsg.NewOffsetCommitResponseTopic()
			newT.Topic, newT.TopicID = rt.Topic, rt.TopicID
			for _, p := range rt.Partitions {
				rp := kmsg.NewOffsetCommitResponseTopicPartition()
				rp.Partition, rp.ErrorCode = p.Partition, kerr.OffsetMetadataTooLarge.Code
				newT.Partitions = append(newT.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, newT)
		}
		return resp, nil, true
	})

	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	done := make(chan error, 1)
	go func() {
		done <- eng.Run(ctx, baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
			return nil
		}, eng))
	}()
	t.Cleanup(cancel)

	// The refused commit ends the run quickly, so the ambiguity is
	// carried by the end line; a live ticker would also print it.
	var runErr error
	await(t, awaitTimeout, "Run to fail on the commit error", func() bool {
		select {
		case runErr = <-done:
			return true
		default:
			return false
		}
	})
	if runErr == nil {
		t.Fatal("Run = nil, want the commit error")
	}
	end := ""
	await(t, awaitTimeout, "the end line", func() bool {
		for _, l := range col.all() {
			if strings.Contains(l, "ended with an error") {
				end = l
				return true
			}
		}
		return false
	})
	if !strings.Contains(end, "may or may not have been applied") {
		t.Errorf("the end line does not surface the ambiguous commit: %s", end)
	}
	if !strings.Contains(end, "read the group checkpoint") {
		t.Errorf("the end line does not point at the checkpoint: %s", end)
	}
	if strings.Contains(end, "replay") {
		t.Errorf("the end line suggests a replay: %s", end)
	}
	if !col.has("commit failure seen: true") {
		t.Errorf("end line does not report the commit failure: %v", col.all())
	}
	ch := newChecker(t, brokers)
	ch.awaitNoCommit(t, group, topic, awaitTimeout) // the refused commit was not applied
}

// Case 5: the cross-partition batch barrier. Partition 0's handler hangs while
// partition 1 settles; partition 1's line must say settled-without-commit and
// unknown why, never "handler stalled". Mutant: labelling partition 1 stalled
// fails.
func TestBatchBarrier(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 2)
	for p := range int32(2) {
		if err := produce(brokers, topic, p, "a0", "a1"); err != nil {
			t.Fatal(err)
		}
	}
	release := make(chan struct{})
	freeRelease := sync.OnceFunc(func() { close(release) })
	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	done := startRun(t, eng, ctx, cancel, baseCfg(brokers, group, topic, func(_ context.Context, r *kgo.Record) error {
		if r.Partition == 0 && r.Offset == 1 {
			<-release
		}
		return nil
	}, eng), freeRelease)

	p0 := col.await(t, "handler open at offset 1", awaitTimeout)
	if !strings.Contains(p0, topic+"/0:") {
		t.Errorf("open-handler line is not partition 0's: %s", p0)
	}
	p1 := col.await(t, "settled at offset 1", awaitTimeout)
	if !strings.Contains(p1, topic+"/1:") {
		t.Errorf("settled line is not partition 1's: %s", p1)
	}
	if strings.Contains(p1, "handler open") || strings.Contains(p1, "stalled") {
		t.Errorf("partition 1 is labelled as having a stalled handler: %s", p1)
	}
	if !strings.Contains(p1, "unknown why") {
		t.Errorf("settled line does not say unknown why: %s", p1)
	}

	freeRelease()
	ch := newChecker(t, brokers)
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 2, 1: 2}, awaitTimeout)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if !col.has("confirmed commits: " + topic + "/0=2," + topic + "/1=2") {
		t.Errorf("end line lacks both confirmed commits: %v", col.all())
	}
}

// injectReset answers the first fetch at offset at with OFFSET_OUT_OF_RANGE;
// copied from offsetkeeper/reset_test.go, the recipe the review names.
func injectReset(c *kfake.Cluster, at int64) {
	c.ControlKey(int16(kmsg.Fetch), func(r kmsg.Request) (kmsg.Response, error, bool) {
		req := r.(*kmsg.FetchRequest)
		if len(req.Topics) == 0 || len(req.Topics[0].Partitions) == 0 || req.Topics[0].Partitions[0].FetchOffset != at {
			return nil, nil, false
		}
		resp := req.ResponseKind().(*kmsg.FetchResponse)
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic, rt.TopicID = req.Topics[0].Topic, req.Topics[0].TopicID
		rp := kmsg.NewFetchResponseTopicPartition()
		rp.Partition, rp.ErrorCode = 0, kerr.OffsetOutOfRange.Code
		rt.Partitions = append(rt.Partitions, rp)
		resp.Topics = append(resp.Topics, rt)
		return resp, nil, true
	})
}

// Case 6: a log reset stops Run. The end line must name the reset and the
// safe action (reconcile before restarting), never suggest an automatic
// offset change. Mutant: suggesting an automatic change fails.
func TestResetStopsRun(t *testing.T) {
	topic, group := names(t)
	c, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "a1"); err != nil {
		t.Fatal(err)
	}
	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	cfg := baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		return nil
	}, eng,
		kgo.DisableFetchSessions(), kgo.FetchMaxWait(50*time.Millisecond), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	done := startRun(t, eng, ctx, cancel, cfg, nil)

	ch := newChecker(t, brokers)
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 2}, awaitTimeout)
	injectReset(c, 2) // the next fetch at offset 2 is out of range: the log reset

	var runErr error
	await(t, awaitTimeout, "the reset to fail Run", func() bool {
		select {
		case runErr = <-done:
			return true
		default:
			return false
		}
	})
	if runErr == nil {
		t.Fatal("Run = nil, want the reset error")
	}
	var dl *kgo.ErrDataLoss
	if !errors.As(runErr, &dl) {
		t.Fatalf("Run = %v, want it to wrap kgo.ErrDataLoss", runErr)
	}
	line := col.await(t, "Run ended on a log reset", awaitTimeout)
	if !strings.Contains(line, "reconcile") || !strings.Contains(line, "preserve evidence") {
		t.Errorf("reset line lacks the safe action: %s", line)
	}
	if col.has("automatically") {
		t.Errorf("the reset line suggests an automatic offset change: %v", col.all())
	}
	// The reset seals the era: nothing new commits past what already landed.
	got, ok := ch.committed(group, topic)
	if !ok || got[0] != 2 {
		t.Errorf("checkpoint after the reset = %v, %t; want 2", got, ok)
	}
}

// An empty partition stays quiet: absence of events is not a stall. Mutant:
// printing a stall line for an idle partition fails.
func TestEmptyPartitionQuiet(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	done := startRun(t, eng, ctx, cancel, baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		t.Error("the handler ran for an empty partition")
		return nil
	}, eng), nil)

	await(t, awaitTimeout, "several ticks over the empty partition", func() bool {
		return eng.ticks.Load() >= 10
	})
	for _, l := range col.all() {
		if !strings.Contains(l, "started:") && !strings.Contains(l, "Run ended") {
			t.Errorf("a diagnosis line for an empty partition: %s", l)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// A same-partition gap: with ByKey, offset 2 (key a) hangs while offset 3
// (key b) settles. The line must name the open handler blocking the prefix;
// the checkpoint must never move past the unsettled record.
func TestSamePartitionGap(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "b1", "a2", "b3"); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	freeRelease := sync.OnceFunc(func() { close(release) })
	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	cfg := baseCfg(brokers, group, topic, func(_ context.Context, r *kgo.Record) error {
		if r.Offset == 2 {
			<-release
		}
		return nil
	}, eng)
	cfg.Ordering = offsetkeeper.ByKey
	done := startRun(t, eng, ctx, cancel, cfg, freeRelease)

	line := col.await(t, "offset 2 has an open handler", awaitTimeout)
	if !strings.Contains(line, "settled at offset 3") || !strings.Contains(line, "without a confirmed commit") {
		t.Errorf("gap line does not join settle and blocker: %s", line)
	}
	ch := newChecker(t, brokers)
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 2}, awaitTimeout) // the prefix stopped at the gap
	await(t, awaitTimeout, "more ticks past the gap", func() bool {
		return eng.ticks.Load() >= 20
	})
	if got, ok := ch.committed(group, topic); !ok || got[0] != 2 {
		t.Errorf("checkpoint moved past the unsettled record: %v", got)
	}

	freeRelease()
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 4}, awaitTimeout)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// Reassignment: member A hangs on offset 0; member B joins, the group evicts
// A and B commits. A's output must show the checkpoint ahead of its own last
// confirmed commit as unknown ownership, never claim the records, and report
// its fenced commit as a failure.
func TestReassignmentOwnershipUnknown(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "a1"); err != nil {
		t.Fatal(err)
	}
	releaseA := make(chan struct{})
	freeReleaseA := sync.OnceFunc(func() { close(releaseA) })
	colA := &collector{}
	engA := testEngine(colA, 0)
	ctxA, cancelA := context.WithTimeout(context.Background(), 2*time.Minute)
	cfgA := baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		<-releaseA
		return nil
	}, engA,
		kgo.Balancers(kgo.RangeBalancer()), kgo.RebalanceTimeout(3*time.Second), kgo.HeartbeatInterval(200*time.Millisecond),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	doneA := make(chan error, 1)
	go func() { doneA <- engA.Run(ctxA, cfgA) }()
	t.Cleanup(cancelA)
	t.Cleanup(freeReleaseA) // runs before cancelA

	colA.await(t, "handler open at offset 0", awaitTimeout) // A owns the partition and is stalled

	// B joins the same group: A cannot rejoin while its batch hangs, so the
	// group evicts A and B takes the partition over.
	ctxB, cancelB := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancelB)
	doneB := make(chan error, 1)
	go func() {
		doneB <- offsetkeeper.Run(ctxB, offsetkeeper.Config{
			Brokers: brokers, Group: group, Topics: []string{topic},
			Handler: func(_ context.Context, _ *kgo.Record) error { return nil },
			Logger:  slog.New(slog.DiscardHandler),
			ClientOpts: []kgo.Opt{
				// B joins with the same rebalance timing as A: the group's
				// eviction timeout follows the join that triggers it.
				kgo.Balancers(kgo.RangeBalancer()), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.RebalanceTimeout(3 * time.Second), kgo.HeartbeatInterval(200 * time.Millisecond),
			},
		})
	}()

	ch := newChecker(t, brokers)
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 2}, reassignTimeout) // B committed

	line := colA.await(t, "another member owns this partition: unknown", reassignTimeout)
	if !strings.Contains(line, "checkpoint 2 is ahead of the last confirmed commit none") {
		t.Errorf("ownership line does not compare against A's own commits: %s", line)
	}
	if !strings.Contains(line, "read the group and the checkpoint before acting") {
		t.Errorf("ownership line lacks the safe action: %s", line)
	}
	for _, l := range colA.all() {
		if strings.Contains(l, "committed=1") || strings.Contains(l, "committed=2") {
			t.Errorf("A claims a commit it never confirmed: %s", l)
		}
	}

	freeReleaseA() // A's handler returns; its late commit is fenced
	var errA error
	await(t, reassignTimeout, "A's run to end", func() bool {
		select {
		case errA = <-doneA:
			return true
		default:
			return false
		}
	})
	if errA == nil {
		t.Error("A: Run = nil, want its fenced commit to fail")
	}
	if !colA.has("commit failure seen: true") {
		t.Errorf("A's end line does not report the fenced commit: %v", colA.all())
	}
	cancelB()
	if err := <-doneB; err != nil {
		t.Fatalf("B: Run = %v, want nil", err)
	}
}

// A checkpoint read failure is shown as a failure with the last known value
// marked stale, while the independent end-offset read keeps working. Mutant:
// reporting the checkpoint as 0 or none on a failed read fails.
func TestCheckpointReadFailure(t *testing.T) {
	topic, group := names(t)
	c, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0"); err != nil {
		t.Fatal(err)
	}
	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	done := startRun(t, eng, ctx, cancel, baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		return nil
	}, eng), nil)

	ch := newChecker(t, brokers)
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 1}, awaitTimeout)
	// Wait for the engine's own independent read to observe the commit,
	// so the injected failure ages a known value instead of reporting
	// "on every attempt".
	awaitEngineCheckpoint(t, eng, topic, 0, 1, awaitTimeout)

	// Every independent admin OffsetFetch now fails for the group. The
	// library's consumer also fetches offsets at assignment time, but
	// those carry explicit topics, a member ID and RequireStable; only
	// the example's all-topics admin reads are failed here.
	c.ControlKey(int16(kmsg.OffsetFetch), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.OffsetFetchRequest)
		for _, g := range req.Groups {
			if len(g.Topics) > 0 {
				return nil, nil, false // the consumer's own fetch: let it pass
			}
		}
		resp := req.ResponseKind().(*kmsg.OffsetFetchResponse)
		for _, g := range req.Groups {
			ng := kmsg.NewOffsetFetchResponseGroup()
			ng.Group = g.Group
			ng.ErrorCode = kerr.OffsetMetadataTooLarge.Code
			resp.Groups = append(resp.Groups, ng)
		}
		return resp, nil, true
	})

	line := col.await(t, "checkpoint read failed", awaitTimeout)
	if !strings.Contains(line, "read-failed(stale=") {
		t.Errorf("read-failure line does not age the last known checkpoint: %s", line)
	}
	if !strings.Contains(line, "durable progress: unknown") {
		t.Errorf("read-failure line does not say unknown: %s", line)
	}
	if !strings.Contains(line, "end=1") {
		t.Errorf("the independent end read stopped working too: %s", line)
	}
	if !strings.Contains(line, "action: say unknown: the broker state is unreadable") {
		t.Errorf("read-failure line lacks the safe action: %s", line)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

// The quiet healthy control: a consumer that keeps up prints nothing but its
// lifecycle lines. Mutant: a noisy healthy run fails.
func TestQuietHealthyControl(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "a1", "a2"); err != nil {
		t.Fatal(err)
	}
	col := &collector{}
	eng := testEngine(col, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	done := startRun(t, eng, ctx, cancel, baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		return nil
	}, eng), nil)

	ch := newChecker(t, brokers)
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 3}, awaitTimeout)
	await(t, awaitTimeout, "ticks over the healthy partition", func() bool {
		return eng.ticks.Load() >= 15
	})
	for _, l := range col.all() {
		if !strings.Contains(l, "started:") {
			t.Errorf("a healthy partition printed: %s", l)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if !col.has("Run ended cleanly") || !col.has("confirmed commits: "+topic+"/0=3") {
		t.Errorf("healthy end lines missing: %v", col.all())
	}
}

// The tracker is bounded: with maxOpen=2 and three handlers open, the engine
// marks its observations incomplete instead of growing. Mutant: an unbounded
// tracker loses the marker and fails.
func TestTrackerBounded(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "b1", "c2"); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	freeRelease := sync.OnceFunc(func() { close(release) })
	col := &collector{}
	eng := testEngine(col, 2) // only two open handlers may be tracked
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	cfg := baseCfg(brokers, group, topic, func(_ context.Context, _ *kgo.Record) error {
		<-release
		return nil
	}, eng)
	cfg.Ordering = offsetkeeper.ByKey
	done := startRun(t, eng, ctx, cancel, cfg, freeRelease)

	// The overflow flag persists, so once the open handlers age past the
	// stall cutoff one line carries both the open handlers and the bound.
	line := col.await(t, "handler open at offset", awaitTimeout)
	if !strings.Contains(line, "observations incomplete") {
		t.Errorf("the open-handler line does not carry the tracker bound: %s", line)
	}
	if !strings.Contains(line, "unknown") {
		t.Errorf("the line does not say unknown: %s", line)
	}
	freeRelease()
	ch := newChecker(t, brokers)
	ch.awaitCommitted(t, group, topic, map[int32]int64{0: 3}, awaitTimeout)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}
