package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// parkDLQ holds every Produce at the broker until the returned func releases
// them, and counts the requests that reached it.
func parkDLQ(t *testing.T, c *kfake.Cluster) (release func(), hits *atomic.Int64) {
	t.Helper()
	held := make(chan struct{})
	release = sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	var n atomic.Int64
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		n.Add(1)
		c.SleepControl(func() { <-held })
		return nil, nil, false
	})
	return release, &n
}

// waitDone waits up to bound for Run to return and reports how long it took.
// The bound is what the bug broke: without it Run waits for the dead letter
// without bound.
func waitDone(t *testing.T, r *running, bound time.Duration) time.Duration {
	t.Helper()
	from := time.Now()
	select {
	case <-r.done:
	case <-time.After(bound):
		t.Fatalf("Run still waits for the dead letter after %s", bound)
	}
	return time.Since(from)
}

// waitHits waits for the parked DLQ to have seen n produce requests.
func waitHits(t *testing.T, hits *atomic.Int64, n int64) {
	t.Helper()
	eventually(t, fmt.Sprintf("%d produces to reach the DLQ", n), func() bool { return hits.Load() >= n })
}

// bufferedHook counts the records that reach the produce: kgo runs it before
// the MaxBufferedRecords check, so a lane blocked on a full buffer counts too.
func bufferedHook(n *atomic.Int64) kgo.Hook {
	return hookFunc(func(*kgo.Record) { n.Add(1) })
}

// hookFunc adapts a func to one kgo hook of the buffered kind.
type hookFunc func(*kgo.Record)

func (f hookFunc) OnProduceRecordBuffered(r *kgo.Record) { f(r) }

// mustNameDeadLetter checks Run's error names the source record and the DLQ.
func mustNameDeadLetter(t *testing.T, err error, topic, dlq string, offset int64) {
	t.Helper()
	if err == nil {
		t.Error("Run = nil, want the dead-letter error")
		return
	}
	for _, sub := range []string{"dead-letter", topic, fmt.Sprintf("offset %d", offset), dlq} {
		if !strings.Contains(err.Error(), sub) {
			t.Errorf("Run error %q lacks %q", err.Error(), sub)
		}
	}
}

// A DLQ produce the broker never answers bounds the batch wait: one timer of
// dlqTimeout plus commitTimeout from the start of the wait ends it with an
// error, the source offset not committed. Offsetkeeper produces no fresh
// record while one is unanswered; the wait is short, so franz-go does not get
// to re-send the same one and one request reaches the broker.
func TestDLQBatchUnansweredStopsRun(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	_, hits := parkDLQ(t, c)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	from := time.Now()
	r := launch(t, cfg, nil)
	waitHits(t, hits, 1) // the broker hit anchors the lower bound below
	fromHit := time.Now()
	took := waitDone(t, r, 10*time.Second)
	mustNameDeadLetter(t, r.err, topic, dlq, 0)
	if !errors.Is(r.err, errNoDeadLetterReply) {
		t.Errorf("Run = %v, want it to wrap errNoDeadLetterReply", r.err)
	}
	// The wait of dlqTimeout plus commitTimeout (800ms) starts before the
	// broker hit: 300ms of slack absorbs that gap and the scheduling, and 3s
	// above admits a slow machine but no unbounded wait.
	if since := time.Since(fromHit); since < 500*time.Millisecond || since > 3*time.Second {
		t.Errorf("Run returned %s after the broker hit, want between 0.5s and 3s", since)
	}
	if total := time.Since(from); total < 800*time.Millisecond || total > 3*time.Second {
		t.Errorf("Run returned after %s, want between 0.8s and 3s", total)
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("%d produces reached the DLQ, want 1", n)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the unanswered dead letter", got)
	}
	t.Logf("Run returned %v after %s", r.err, took)
}

// A successful answer within the grace still settles: the deadline cancels the
// produce, but franz-go may yet answer, and an ack inside the commitTimeout
// grace settles the record and commits it while Run goes on. A failed reply
// would not: only a successful one settles, so it would fail the dead letter
// when it arrives, and the record stays unsettled.
func TestDLQBatchAckWithinGraceSettles(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 3*time.Second)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	release, hits := parkDLQ(t, c)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	// The produce must be at the broker before the release: the deadline is
	// dlqTimeout after the produce started, so waiting dlqTimeout from the
	// arrival is past it, and the grace ends commitTimeout (3s) after the
	// deadline: the ack lands inside the grace.
	waitHits(t, hits, 1)
	<-time.After(dlqTimeout)
	release()
	eventually(t, "the source commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if n := len(testenv.Records(t, brokers, dlq)); n != 1 {
		t.Errorf("DLQ has %d records, want 1", n)
	}
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v", err)
	}
}

// The batch fallback of a streaming Run bounds its unanswered dead letter the
// same way: kgo.ServerSideBalancer keeps the ByKey Run on the batch path.
func TestDLQBatchFallbackUnansweredStopsRun(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	_, hits := parkDLQ(t, c)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ByKey,
		ClientOpts:  []kgo.Opt{kgo.ServerSideBalancer()},
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	waitHits(t, hits, 1) // the broker hit anchors the lower bound
	fromHit := time.Now()
	took := waitDone(t, r, 10*time.Second)
	mustNameDeadLetter(t, r.err, topic, dlq, 0)
	if !errors.Is(r.err, errNoDeadLetterReply) {
		t.Errorf("Run = %v, want it to wrap errNoDeadLetterReply", r.err)
	}
	if since := time.Since(fromHit); since < 500*time.Millisecond || since > 3*time.Second {
		t.Errorf("Run returned %s after the broker hit, want between 0.5s and 3s", since)
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("%d produces reached the DLQ, want 1", n)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the unanswered dead letter", got)
	}
	t.Logf("Run returned %v after %s", r.err, took)
}

// A produce blocked on a full kgo buffer is bounded too: with
// kgo.MaxBufferedRecords(1) and two keys, the first key's dead letter is sent
// and parked while the second's Produce blocks on the full buffer — offset 1's
// handler waits, bounded, for the first broker hit, so which lane holds the
// slot is not a race. The deadline ends the block, and Run stops with an error
// naming the blocked lane. Both lanes reach the produce: the buffered hook
// fires before the buffer-full check, so the blocked lane counts too.
func TestDLQBatchBufferFullBounded(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0")...) // two keys: two batch lanes
	_, hits := parkDLQ(t, c)
	var buffered atomic.Int64
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ByKey,
		ClientOpts: []kgo.Opt{kgo.ServerSideBalancer(), kgo.MaxBufferedRecords(1),
			kgo.WithHooks(bufferedHook(&buffered))},
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(_ context.Context, r *kgo.Record) error {
			if r.Offset == 1 {
				// Offset 0's dead letter must hold the one buffer slot before this
				// lane fails, whatever the scheduling: wait, bounded, for the
				// first broker hit, so a missing produce fails instead of hanging.
				until := time.Now().Add(10 * time.Second)
				for hits.Load() == 0 && time.Now().Before(until) {
					<-time.After(5 * time.Millisecond)
				}
			}
			return errors.New("boom")
		}}
	r := launch(t, cfg, nil)
	took := waitDone(t, r, 10*time.Second)
	if r.err == nil || !strings.Contains(r.err.Error(), "dead-letter") {
		t.Errorf("Run = %v, want the dead-letter error", r.err)
	}
	// Both lanes reached the produce: the hook fires before the buffer-full
	// check, so the blocked lane counts too.
	if n := buffered.Load(); n != 2 {
		t.Errorf("%d records reached the produce, want 2: a lane never reached it", n)
	}
	// The second got the full-buffer outcome: its ProduceSync failed on the
	// cancelled produce context while blocked on the full buffer, and that
	// lane's error — naming offset 1, the blocked one — is what Run returns,
	// not the unanswered wait's, which wraps DeadlineExceeded too.
	if !errors.Is(r.err, context.DeadlineExceeded) || errors.Is(r.err, errNoDeadLetterReply) || !strings.Contains(r.err.Error(), "offset 1") {
		t.Errorf("Run = %v, want the blocked lane's full-buffer outcome naming offset 1, not errNoDeadLetterReply", r.err)
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("%d produces reached the DLQ, want 1: the buffer held one record and the other was never sent", n)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the failed dead letters", got)
	}
	t.Logf("Run returned %v after %s", r.err, took)
}

// With kgo.ManualFlushing nothing flushes the DLQ produce, so it is never sent
// and never answered: the batch wait is still bounded, and the dead letter
// never lands.
func TestDLQBatchManualFlushingStopsRun(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	_, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		ClientOpts:  []kgo.Opt{kgo.ManualFlushing()},
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	took := waitDone(t, r, 10*time.Second)
	mustNameDeadLetter(t, r.err, topic, dlq, 0)
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the never-sent dead letter", got)
	}
	if n := len(testenv.Records(t, brokers, dlq)); n != 0 {
		t.Errorf("DLQ has %d records, want 0: nothing was flushed", n)
	}
	t.Logf("Run returned %v after %s", r.err, took)
}

// Two bad records on one partition, one lane per key, fail 650ms apart with a
// parked DLQ: the second fails before the first lane's wait ends, so its dead
// letter is in flight when the first lane's bounded error cancels the batch,
// and its wait must end with its own timer, not with the cancel. Each wait
// ending with its own timer is what the two Warns naming their source records
// prove: a wait ended by the cancel would log none. Both records are in the log
// before Run starts, so one fetch carries both lanes, and both dead letters
// reach the produce before Run ends. (Only one request reaches the parked
// broker: the second queues behind the first.)
func TestDLQBatchStaggeredFailuresBounded(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0")...) // two keys: two batch lanes
	parkDLQ(t, c)
	var a, b, buffered atomic.Int64
	var buf syncBuf
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ByKey,
		ClientOpts:  []kgo.Opt{kgo.ServerSideBalancer(), kgo.WithHooks(bufferedHook(&buffered))},
		MaxAttempts: 1, DLQTopic: dlq,
		Logger: slog.New(slog.NewTextHandler(&buf, nil)),
		Handler: func(_ context.Context, r *kgo.Record) error {
			if r.Offset == 1 {
				b.Add(1)
				<-time.After(650 * time.Millisecond) // fails before the first lane's wait ends
				return errors.New("boom")
			}
			a.Add(1)
			return errors.New("boom")
		}}
	r := launch(t, cfg, nil)
	waitDone(t, r, 10*time.Second)
	if a.Load() != 1 || b.Load() != 1 {
		t.Errorf("handled a=%d b=%d, want both lanes in one batch", a.Load(), b.Load())
	}
	if n := buffered.Load(); n != 2 {
		t.Errorf("%d dead letters reached the produce, want 2: a lane's was never submitted", n)
	}
	if !errors.Is(r.err, errNoDeadLetterReply) {
		t.Errorf("Run = %v, want it to wrap errNoDeadLetterReply", r.err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the unanswered dead letter", got)
	}
	lines := buf.lines("dead letter unanswered")
	if len(lines) != 2 {
		t.Errorf("log has %d lines naming the unanswered dead letters, want 2, one per lane:\n%s", len(lines), buf.String())
	}
	var o0, o1 bool
	for _, l := range lines {
		o0 = o0 || strings.Contains(l, "offset=0")
		o1 = o1 || strings.Contains(l, "offset=1")
		for _, sub := range []string{topic, "partition=0", dlq} {
			if !strings.Contains(l, sub) {
				t.Errorf("the Warn %q lacks %q", l, sub)
			}
		}
	}
	if !o0 || !o1 {
		t.Errorf("the Warns name offset 0: %v, offset 1: %v, want both:\n%s", o0, o1, buf.String())
	}
}

// One partition's keys fail Unavailable and boom with a parked DLQ: the
// sibling's failure cancels the batch while the other key's dead letter is
// parked and before its deadline, so its wait must end with its own timer.
// Its wait ending with its own timer, not the cancel, is what the one Warn
// naming the parked dead letter proves: a wait ended by the cancel would log
// none. Both records are in the log before Run starts, so one fetch carries
// both lanes. Run returns in bounded time with the sibling's error: the dead
// letter's wait ends with its own timer, but the batch is already done, so
// its error is dropped.
func TestDLQBatchSiblingUnavailableBounded(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0")...) // two keys: two batch lanes
	_, hits := parkDLQ(t, c)
	var a, b atomic.Int64
	var buf syncBuf
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ByKey,
		ClientOpts:  []kgo.Opt{kgo.ServerSideBalancer()},
		MaxAttempts: 1, DLQTopic: dlq,
		Logger: slog.New(slog.NewTextHandler(&buf, nil)),
		Handler: func(_ context.Context, r *kgo.Record) error {
			if r.Offset == 1 {
				// The parked dead letter must be sent before this lane's failure
				// cancels the batch: the hang needs a produce the cancel cannot
				// fail. Bounded, so a missing produce fails instead of hanging.
				until := time.Now().Add(10 * time.Second)
				for hits.Load() == 0 && time.Now().Before(until) {
					<-time.After(5 * time.Millisecond)
				}
				b.Add(1)
				return Unavailable(errors.New("down"))
			}
			a.Add(1)
			return errors.New("boom")
		}}
	r := launch(t, cfg, nil)
	waitDone(t, r, 10*time.Second)
	if a.Load() != 1 || b.Load() != 1 {
		t.Errorf("handled a=%d b=%d, want both lanes in one batch", a.Load(), b.Load())
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("%d produces reached the DLQ, want 1: the parked dead letter was never sent", n)
	}
	if r.err == nil || !strings.Contains(r.err.Error(), "offset 1") || !strings.Contains(r.err.Error(), "down") {
		t.Errorf("Run = %v, want the sibling's Unavailable error naming offset 1", r.err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the unanswered dead letter", got)
	}
	lines := buf.lines("dead letter unanswered")
	if len(lines) != 1 {
		t.Errorf("log has %d lines naming the unanswered dead letter, want 1:\n%s", len(lines), buf.String())
	}
	for _, l := range lines {
		for _, sub := range []string{topic, "partition=0", "offset=0", dlq} {
			if !strings.Contains(l, sub) {
				t.Errorf("the Warn %q lacks %q", l, sub)
			}
		}
	}
}

// A user cancel with a parked DLQ: the wait ends with its own timer, bounded,
// and nothing commits past the record.
func TestDLQBatchCancelBounded(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	_, hits := parkDLQ(t, c)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	waitHits(t, hits, 1) // the produce is sent: the cancel cannot fail it
	r.cancel()
	waitDone(t, r, 10*time.Second)
	if r.err != nil {
		t.Errorf("Run = %v, want nil after the cancel with the record unsettled", r.err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the unanswered dead letter", got)
	}
}

// A good record before the bad one: the settled prefix commits even though the
// dead letter never comes.
func TestDLQBatchSettledPrefixCommits(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "good", "bad")...)
	_, hits := parkDLQ(t, c)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(_ context.Context, r *kgo.Record) error {
			if string(r.Value) == "bad" {
				return errors.New("boom")
			}
			return nil
		}}
	r := launch(t, cfg, nil)
	waitDone(t, r, 10*time.Second)
	mustNameDeadLetter(t, r.err, topic, dlq, 1)
	if got := committedAt(t, brokers, group, topic, 0); got != 1 {
		t.Errorf("committed %d, want 1: the settled prefix before the unanswered dead letter", got)
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("%d produces reached the DLQ, want 1", n)
	}
}

// A user cancel with the produce in flight, answered 200ms later inside the
// bound: the cancel must not end the wait at once. The successful ack still
// settles the record and commits it, and Run returns nil with the cancel.
func TestDLQBatchCancelThenAckSettles(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	release, hits := parkDLQ(t, c)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	waitHits(t, hits, 1) // the produce is sent: the cancel cannot fail it
	r.cancel()
	<-time.After(200 * time.Millisecond) // the ack lands after the cancel, inside the bound
	release()
	waitDone(t, r, 10*time.Second)
	if r.err != nil {
		t.Errorf("Run = %v, want nil after the cancel with the record settled", r.err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != 1 {
		t.Errorf("committed %d, want 1: the ack inside the bound must settle the record", got)
	}
	if n := len(testenv.Records(t, brokers, dlq)); n != 1 {
		t.Errorf("DLQ has %d records, want 1", n)
	}
}

// A produce hook that ends the goroutine buffering the dead letter with
// runtime.Goexit: the batch wait's stand-in stands in for the answer the
// Goexit never sends, so Run stops with an error and nothing is committed or
// written to the DLQ. Without the stand-in the record would settle on a nil
// answer: a lost record.
func TestDLQBatchGoexitHookSettlesNothing(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	_, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		ClientOpts:  []kgo.Opt{kgo.WithHooks(produceGoexitHook{func() { runtime.Goexit() }})},
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	waitDone(t, r, 10*time.Second)
	if r.err == nil || !strings.Contains(r.err.Error(), "did not return (runtime.Goexit)") {
		t.Errorf("Run = %v, want the hook's Goexit as an error", r.err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d: the Goexit settled the record without a dead letter", got)
	}
	if n := len(testenv.Records(t, brokers, dlq)); n != 0 {
		t.Errorf("DLQ has %d records, want 0: nothing was sent", n)
	}
}

// The wait that ends unanswered logs one Warn naming the source record and the
// DLQ, on the lane and before Run returns: a failing sibling lane or a
// shutdown leaves Run's own error silent about the dead letter, and this line
// covers both.
func TestDLQBatchUnansweredLogsWarn(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	parkDLQ(t, c)
	var buf syncBuf
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		MaxAttempts: 1, DLQTopic: dlq,
		Logger:  slog.New(slog.NewTextHandler(&buf, nil)),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	waitDone(t, r, 10*time.Second)
	lines := buf.lines("dead letter unanswered")
	if len(lines) != 1 {
		t.Errorf("log has %d lines naming the unanswered dead letter, want 1:\n%s", len(lines), buf.String())
	}
	for _, l := range lines {
		for _, sub := range []string{topic, "partition=0", "offset=0", dlq} {
			if !strings.Contains(l, sub) {
				t.Errorf("the Warn %q lacks %q", l, sub)
			}
		}
	}
}

// Healthy batch dead letters do not pay the producer linger: the dead letter's
// produce is a ProduceSync, which sends at once, as the streaming path does.
// As in TestDLQHoldLingerHealthy, the first dead letter pays one linger on
// either path — the DLQ topic is not in the client's metadata yet — so the two
// paths are compared, not their absolute time.
func TestDLQBatchLingerHealthy(t *testing.T) {
	settle := func(batch bool) time.Duration {
		t.Helper()
		_, brokers, topic := faults(t, 1)
		dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
		const n = 3
		var vs []string
		for i := range n {
			vs = append(vs, fmt.Sprintf("x%d", i))
		}
		testenv.Produce(t, brokers, keyed(topic, 0, vs...)...) // one key: one lane, one after another
		var first, settled atomic.Int64
		done := make(chan struct{})
		cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
			ClientOpts: []kgo.Opt{kgo.ProducerLinger(2 * time.Second)},
			DLQTopic:   dlq, MaxAttempts: 1, Logger: quietLogger()}
		if !batch {
			cfg.Ordering, cfg.PartitionWindow = ByKey, defaultPartitionWindow
		}
		cfg.Handler = func(context.Context, *kgo.Record) error {
			first.CompareAndSwap(0, time.Now().UnixNano())
			return errors.New("boom")
		}
		cfg.Hooks.OnSettled = func(SettleEvent) {
			if settled.Add(1) == n {
				close(done)
			}
		}
		r := launch(t, cfg, nil)
		select {
		case <-done:
		case <-time.After(25 * time.Second):
			t.Fatalf("only %d of %d settled in 25s", settled.Load(), n)
		}
		took := time.Since(time.Unix(0, first.Load()))
		if _, err := r.stop(t); err != nil {
			t.Errorf("Run = %v", err)
		}
		return took
	}
	plain, batched := settle(false), settle(true)
	t.Logf("3 dead letters, linger 2s: streaming %v, batch %v", plain, batched)
	if batched > plain+2*time.Second {
		t.Errorf("the batch path took %v against %v for streaming: dead letters wait out the producer linger each", batched, plain)
	}
}

// A transient answer kgo returns without retrying it itself (CORRUPT_MESSAGE)
// is retried on the batch path with a fresh record: once the DLQ heals, one
// dead letter lands and the source commits.
func TestDLQBatchReturnedTransientThenHeals(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	seen, lift := parkProduce(c, kerr.CorruptMessage.Code)
	defer lift()
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group,
		MaxAttempts: 1, DLQTopic: dlq, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	eventually(t, "a second produce", func() bool { return seen.Load() >= 2 })
	lift()
	eventually(t, "the source commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if n := len(testenv.Records(t, brokers, dlq)); n != 1 {
		t.Errorf("DLQ has %d records, want 1", n)
	}
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v", err)
	}
}

// The batch bound is the batch paths' alone: a streaming Run without HoldDLQ
// still waits for an unanswered dead letter past dlqTimeout plus commitTimeout,
// and abandons it at the drain deadline.
func TestDLQStreamingUnansweredStillWaits(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	_, hits := parkDLQ(t, c)
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ByKey,
		MaxAttempts: 1, DLQTopic: dlq, DrainTimeout: 200 * time.Millisecond, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return errors.New("boom") }}
	r := launch(t, cfg, nil)
	waitHits(t, hits, 1)
	select {
	case <-r.done:
		t.Fatalf("Run = %v before the drain, want it to wait for the dead letter", r.err)
	case <-time.After(1500 * time.Millisecond): // well past the batch bound of 800ms
	}
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v, want nil with the dead letter abandoned at the drain", err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the unanswered dead letter", got)
	}
}

// A streaming dead letter the DLQ never answers logs one Warn naming the
// source record and the DLQ, and only at the deadline: the timer starts with
// the produce, right after the handler signalled, so no line appears before
// the handler's signal plus dlqTimeout. Run keeps waiting as before: the Warn
// is log only, and Run stops only at the drain.
func TestDLQStreamingUnansweredLogsWarn(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	shortCommits(t, 500*time.Millisecond)
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	_, hits := parkDLQ(t, c)
	var buf syncBuf
	var signalled atomic.Int64 // the handler's signal, Unix nanoseconds
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ByKey,
		MaxAttempts: 1, DLQTopic: dlq, DrainTimeout: 200 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(&buf, nil)),
		Handler: func(context.Context, *kgo.Record) error {
			signalled.Store(time.Now().UnixNano())
			return errors.New("boom")
		}}
	r := launch(t, cfg, nil)
	waitHits(t, hits, 1)
	eventually(t, "the Warn naming the unanswered dead letter", func() bool {
		return len(buf.lines("dead letter unanswered")) >= 1
	})
	// The timer starts when the produce starts, just after the handler's
	// signal; 100ms of the 300ms dlqTimeout is their slack.
	bound := time.Unix(0, signalled.Load()).Add(dlqTimeout - 100*time.Millisecond)
	for _, l := range buf.lines("dead letter unanswered") {
		for _, sub := range []string{"level=WARN", topic, "partition=0", "offset=0", dlq} {
			if !strings.Contains(l, sub) {
				t.Errorf("the Warn %q lacks %q", l, sub)
			}
		}
		_, rest, _ := strings.Cut(l, "time=")
		val, _, _ := strings.Cut(rest, " ")
		at, err := time.Parse(time.RFC3339Nano, val)
		if err != nil {
			t.Errorf("the Warn %q has no parseable time: %v", l, err)
			continue
		}
		if at.Before(bound) {
			t.Errorf("the Warn at %s precedes the deadline bound %s measured from the handler's signal", at.Format(time.RFC3339Nano), bound.Format(time.RFC3339Nano))
		}
	}
	// Log only: Run keeps waiting, well past the batch bound of 800ms, and
	// stops only at the drain.
	select {
	case <-r.done:
		t.Fatalf("Run = %v before the drain, want it to wait for the dead letter", r.err)
	case <-time.After(1500 * time.Millisecond):
	}
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v, want nil with the dead letter abandoned at the drain", err)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past the unanswered dead letter", got)
	}
	if n := buf.lines("dead letter unanswered"); len(n) != 1 {
		t.Errorf("log has %d lines naming the unanswered dead letter, want 1:\n%s", len(n), buf.String())
	}
}

// A late answer ends the streaming wait too: released after the Warn, the
// parked reply settles the dead letter and the source offset commits.
func TestDLQStreamingLateAckAfterWarnSettles(t *testing.T) {
	t.Cleanup(SetDLQTimeout(300 * time.Millisecond))
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	release, hits := parkDLQ(t, c)
	var buf syncBuf
	cfg := streamConfig(brokers, topic, group)
	logTo(&buf)(&cfg)
	cfg.DLQTopic, cfg.MaxAttempts = dlq, 1
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	r := launch(t, cfg, nil)
	waitHits(t, hits, 1)
	eventually(t, "the Warn naming the unanswered dead letter", func() bool {
		return len(buf.lines("dead letter unanswered")) >= 1
	})
	release()
	eventually(t, "the source commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v", err)
	}
	if n := len(testenv.Records(t, brokers, dlq)); n != 1 {
		t.Errorf("DLQ has %d records, want 1", n)
	}
}

// A dead letter acked before its deadline logs no unanswered Warn. dlqTimeout
// stays 30s, so nothing here depends on timing.
func TestDLQStreamingAckedLogsNoUnansweredWarn(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	release, hits := parkDLQ(t, c)
	var buf syncBuf
	cfg := streamConfig(brokers, topic, group)
	logTo(&buf)(&cfg)
	cfg.DLQTopic, cfg.MaxAttempts = dlq, 1
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	r := launch(t, cfg, nil)
	waitHits(t, hits, 1)
	release()
	eventually(t, "the source commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v", err)
	}
	if l := buf.lines("dead letter unanswered"); len(l) != 0 {
		t.Errorf("an acked dead letter logged %v", l)
	}
}
