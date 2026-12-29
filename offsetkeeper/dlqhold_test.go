package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"os"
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

// dlqDown rejects req with a retriable code, as a DLQ topic without enough
// replicas answers.
func dlqDown(req *kmsg.ProduceRequest) *kmsg.ProduceResponse {
	resp := rejectDLQ(req)
	for i := range resp.Topics {
		for j := range resp.Topics[i].Partitions {
			resp.Topics[i].Partitions[j].ErrorCode = kerr.NotEnoughReplicas.Code
		}
	}
	return resp
}

// dlqFatal answers req with a code no retry mends.
func dlqFatal(req *kmsg.ProduceRequest) *kmsg.ProduceResponse {
	resp := req.ResponseKind().(*kmsg.ProduceResponse)
	for _, rt := range req.Topics {
		st := kmsg.NewProduceResponseTopic()
		st.Topic, st.TopicID = rt.Topic, rt.TopicID
		for _, rp := range rt.Partitions {
			sp := kmsg.NewProduceResponseTopicPartition()
			sp.Partition = rp.Partition
			sp.ErrorCode = kerr.TopicAuthorizationFailed.Code
			st.Partitions = append(st.Partitions, sp)
		}
		resp.Topics = append(resp.Topics, st)
	}
	return resp
}

// holdThenHeal runs a streaming Run whose dead letter the DLQ withholds past
// the deadline: silent parks every produce at the broker, refused answers each
// with NOT_ENOUGH_REPLICAS. The other partition commits, the source does not,
// and when the DLQ heals the record settles exactly once.
func holdThenHeal(t *testing.T, silent bool) {
	t.Helper()
	t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
	c, brokers, topic := faults(t, 2)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	testenv.Produce(t, brokers, keyed(topic, 1, "a0")...)
	var down atomic.Bool
	down.Store(true)
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	var hits atomic.Int64
	c.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !down.Load() {
			return nil, nil, false
		}
		hits.Add(1)
		if silent {
			c.SleepControl(func() { <-release })
			return nil, nil, false
		}
		return dlqDown(req.(*kmsg.ProduceRequest)), nil, true
	})
	var verdicts, settled atomic.Int64
	var log syncBuf
	prog := &Progress{}
	cfg := streamConfig(brokers, topic, group)
	logTo(&log)(&cfg)
	cfg.DLQTopic, cfg.MaxAttempts, cfg.Progress, cfg.HoldDLQ = dlq, 1, prog, true
	cfg.Handler = func(_ context.Context, r *kgo.Record) error {
		if r.Partition == 0 {
			verdicts.Add(1)
			return errors.New("boom")
		}
		return nil
	}
	cfg.Hooks.OnSettled = func(e SettleEvent) {
		if e.Partition == 0 {
			settled.Add(1)
		}
	}
	r := launch(t, cfg, nil)
	eventually(t, "the other partition's commit", func() bool { return committedAt(t, brokers, group, topic, 1) == 1 })
	eventually(t, "the dead letter held", func() bool { return len(log.lines("dead letter held")) > 0 })
	stays(t, r.done, "Run with the dead letter held")
	if hits.Load() == 0 {
		t.Fatal("no produce reached the DLQ: the test proves nothing")
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past a held dead letter", got)
	}
	for _, s := range prog.Snapshot() {
		if s.Partition == 0 && s.State != ProgressDeadLetter {
			t.Errorf("Progress state = %q, want dead-letter", s.State)
		}
	}
	if n := len(log.lines("dead letter held")); n != 1 {
		t.Errorf("%d held Warns, want 1: at most one per partition every 10s", n)
	}
	down.Store(false)
	if silent {
		free()
	}
	eventually(t, "the source commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if recs := testenv.Records(t, brokers, dlq); len(recs) != 1 {
		t.Errorf("%d dead letters, want 1", len(recs))
	} else if g, _ := header(recs[0], "offsetkeeper.group"); g != group {
		t.Errorf("dead letter's group = %q, want %q", g, group)
	}
	if v, s := verdicts.Load(), settled.Load(); v != 1 || s != 1 {
		t.Errorf("handler verdicts %d, settlements %d, want 1 and 1", v, s)
	}
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v", err)
	}
}

// A dead letter refused with a retriable code past the deadline is held: Run
// stays up and the record settles once the DLQ heals.
func TestDLQHoldRefusedThenHeals(t *testing.T) {
	holdThenHeal(t, false)
}

// A dead letter the broker never answers past the deadline is held the same
// way, and settles once it answers.
func TestDLQHoldUnansweredThenHeals(t *testing.T) {
	holdThenHeal(t, true)
}

// Stopping Run while a dead letter is held returns nil within the shutdown
// bound, and the source offset is not committed.
func TestDLQHoldStopWhileHeld(t *testing.T) {
	t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	var log syncBuf
	cfg := streamConfig(brokers, topic, group)
	logTo(&log)(&cfg)
	cfg.DLQTopic, cfg.MaxAttempts, cfg.DrainTimeout, cfg.HoldDLQ = dlq, 1, 500*time.Millisecond, true
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	r := launch(t, cfg, nil)
	eventually(t, "the dead letter held", func() bool { return len(log.lines("dead letter held")) > 0 })
	took, err := r.stop(t)
	if err != nil {
		t.Errorf("Run = %v after %s, want nil", err, took)
	}
	if took > 10*time.Second {
		t.Errorf("Run returned after %s, want within the shutdown bound", took)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != -1 {
		t.Errorf("committed %d past a held dead letter", got)
	}
}

// A revoke while a dead letter is held ends the try with the era: the new owner
// gets the record, and the late ack of the old owner's produce commits nothing
// for it. Two partitions, so the cooperative-sticky balancer moves one to the
// second member; whichever it moves, the test judges that one.
func TestDLQHoldRevokeWhileHeld(t *testing.T) {
	t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
	c, brokers, topic := faults(t, 2)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	testenv.Produce(t, brokers, keyed(topic, 1, "y0")...)
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	var log syncBuf
	cfg := streamConfig(brokers, topic, group)
	logTo(&log)(&cfg)
	cfg.DLQTopic, cfg.MaxAttempts, cfg.DrainTimeout, cfg.HoldDLQ = dlq, 1, time.Second, true
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	r := launch(t, cfg, nil)
	eventually(t, "the dead letter held", func() bool { return len(log.lines("dead letter held")) > 0 })
	// A second member joins: the revoke ends the moved partition's held try.
	g := newGated()
	second(t, brokers, topic, group, g.handle)
	eventually(t, "the new owner", func() bool { return len(g.log()) > 0 })
	// The held try ended with the era, not with DrainTimeout's abandonment:
	// the revoke ran its whole drain before the new owner could start.
	if l := log.lines("level=ERROR", "abandoned"); len(l) != 0 {
		t.Errorf("log: %v", l)
	}
	moved := int32(1)
	if g.log()[0] == "x0" {
		moved = 0
	}
	free() // the late ack lands for the old owner's produce
	<-time.After(500 * time.Millisecond)
	if got := committedAt(t, brokers, group, topic, moved); got != -1 {
		t.Errorf("committed %d on the moved partition: a late ack settled the old owner's record", got)
	}
	if _, err := r.stop(t); err != nil {
		t.Errorf("old Run = %v", err)
	}
	g.releaseAll()
}

// A fatal code the DLQ answers with while a dead letter is held stops Run, as
// it does before the deadline.
func TestDLQHoldFatalStopsRun(t *testing.T) {
	t.Run("fatal code while held", func(t *testing.T) {
		t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
		c, brokers, topic := faults(t, 1)
		dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
		testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
		var down atomic.Bool
		down.Store(true)
		c.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			if down.Load() {
				return dlqDown(req.(*kmsg.ProduceRequest)), nil, true
			}
			return dlqFatal(req.(*kmsg.ProduceRequest)), nil, true
		})
		var log syncBuf
		cfg := streamConfig(brokers, topic, group)
		logTo(&log)(&cfg)
		cfg.DLQTopic, cfg.MaxAttempts, cfg.HoldDLQ = dlq, 1, true
		cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
		r := launch(t, cfg, nil)
		eventually(t, "the dead letter held", func() bool { return len(log.lines("dead letter held")) > 0 })
		down.Store(false) // the next produce meets a fatal code
		_, err := r.wait(t, time.Now())
		if err == nil || !strings.Contains(err.Error(), "dead-letter") || !errors.Is(err, kerr.TopicAuthorizationFailed) {
			t.Errorf("Run = %v, want the fatal dead-letter error", err)
		}
		if got := committedAt(t, brokers, group, topic, 0); got != -1 {
			t.Errorf("committed %d past the failed dead letter", got)
		}
	})
}

// HoldDLQ is rejected without a DLQTopic, and when the Run takes a batch path,
// before polling.
func TestHoldDLQRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Without a DLQTopic: rejected before the client exists.
	cfg := Config{Brokers: []string{"localhost:1"}, Group: testenv.Group(t), Topics: []string{"t"},
		Handler: func(context.Context, *kgo.Record) error { return nil }, HoldDLQ: true}
	if err := Run(ctx, cfg); err == nil || !strings.Contains(err.Error(), "HoldDLQ") {
		t.Errorf("Run = %v, want the missing DLQTopic rejection", err)
	}
	_, brokers, topic := faults(t, 1)
	dlq := testenv.Topic(t, brokers, 1)
	for name, f := range map[string]func(*Config){
		"ByPartition batch": func(c *Config) { c.Ordering, c.PartitionWindow = ByPartition, 0 },
		"batch fallback":    func(c *Config) { c.ClientOpts = append(c.ClientOpts, kgo.ServerSideBalancer()) },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := streamConfig(brokers, topic, testenv.Group(t))
			f(&cfg)
			cfg.DLQTopic, cfg.HoldDLQ = dlq, true
			if err := Run(ctx, cfg); err == nil || !strings.Contains(err.Error(), "HoldDLQ") {
				t.Errorf("Run = %v, want the batch-path rejection", err)
			}
		})
	}
}

// The held Warn is at most one per partition every 10s.
func TestHoldLogRate(t *testing.T) {
	p := &part{}
	now := time.Now()
	if !p.holdLogAt(now) {
		t.Error("holdLogAt(first) = false, want true")
	}
	if p.holdLogAt(now.Add(9 * time.Second)) {
		t.Error("holdLogAt(+9s) = true, want false within 10s")
	}
	if !p.holdLogAt(now.Add(10 * time.Second)) {
		t.Error("holdLogAt(+10s) = false, want true")
	}
}

// A held dead letter must not die with a neighbour's lost partition: losing
// one partition cancels its produce, and kgo fails the records buffered behind
// it on the same DLQ partition with context.Canceled. The kept partition, still
// owned, must dead-letter and commit once the DLQ heals. Being held is not the
// era ending: the hold retries a transient answer while its era lives.
func TestDLQHoldNeighbourCancelWhileHeld(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) {
			t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
			c, brokers, topic := faults(t, 2)
			dlqTopic := testenv.Topic(t, brokers, 1)
			g := newGated()
			for _, v := range []string{"a0", "b0"} {
				g.then[v] = func() error { return errors.New("poison") }
			}
			l := consume(t, brokers, topic, testenv.Group(t), liveOpts{bp: bp, g: g,
				opts: []kgo.Opt{kgo.MetadataMinAge(10 * time.Millisecond)},
				mut:  func(c *Config) { c.DLQTopic, c.HoldDLQ = dlqTopic, true }})
			l.assigned(2)
			l.produce(0, "a0")
			l.produce(1, "b0")
			g.await(t, "a0", "b0")
			seen, lift := parkProduce(c, kerr.NotEnoughReplicas.Code)
			defer lift()
			g.release("a0")
			eventually(t, "partition 0's dead letter at the broker", func() bool { return seen.Load() > 0 })
			g.release("b0")
			eventually(t, "both held", func() bool {
				return len(l.buf.lines("dead letter held", "partition=0")) > 0 && len(l.buf.lines("dead letter held", "partition=1")) > 0
			})
			l.w.onLost(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
			// The loss cancels partition 0's produce and fails the records
			// buffered behind it, partition 1's included. Partition 1's hold
			// must survive the cancellation: one hold goroutine left, its era
			// live.
			eventually(t, "the kept partition's hold to survive the loss", func() bool {
				return goroutinesIn("(*worker).deadLetterHold(") == 1
			})
			lift() // the DLQ is healthy from here on
			eventually(t, "the kept partition's record to settle", func() bool {
				s, _ := l.state(1)
				return s == 1
			})
			// A loss shuts the commit gate until the next assignment; stand in
			// for it, as the tests of the commit gate do.
			l.w.mu.Lock()
			l.w.ackMember, l.w.ackGen = l.w.cl.GroupMetadata()
			l.w.mu.Unlock()
			l.w.commitBackground() // the engine has no commitLoop: the test is the poll
			eventually(t, "the kept partition's commit", func() bool { return l.committed(1) == 1 })
			if err := l.w.failure(); err != nil {
				t.Errorf("failure = %v, want none", err)
			}
			if n := len(testenv.Records(t, brokers, dlqTopic)); n != 1 {
				t.Errorf("%d dead letters in the DLQ, want 1", n)
			}
		})
	}
}

// A transient answer kgo returns without retrying it itself (CORRUPT_MESSAGE)
// after the hold started: the hold backs off and produces a fresh record, it
// does not end with the era. The produce count proves the backoff is not zero
// and the fresh retry not gone.
func TestDLQHoldReturnedTransientThenHeals(t *testing.T) {
	t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	seen, lift := parkProduce(c, kerr.CorruptMessage.Code)
	defer lift()
	var log syncBuf
	cfg := streamConfig(brokers, topic, group)
	logTo(&log)(&cfg)
	cfg.DLQTopic, cfg.MaxAttempts, cfg.HoldDLQ = dlq, 1, true
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	r := launch(t, cfg, nil)
	eventually(t, "the dead letter held", func() bool { return len(log.lines("dead letter held")) > 0 })
	<-time.After(time.Second) // parked: the hold backs off between fresh records
	parked := seen.Load()
	if parked < 2 {
		t.Errorf("%d produces while parked in 1s, want at least 2: the fresh retry never ran", parked)
	}
	if parked > 20 {
		t.Errorf("%d produces while parked in 1s, want a bounded backoff: the delay is zero", parked)
	}
	lift() // the DLQ is healthy from here on
	eventually(t, "the dead letter to land after the heal", func() bool { return len(testenv.Records(t, brokers, dlq)) == 1 })
	eventually(t, "the source commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	stays(t, r.done, "Run")
}

// A stop with the ack arriving shortly after the cancel: Run waits for the
// healthy in-flight dead letter, as it does with HoldDLQ false, and the record
// settles and commits. Repeated, to beat the race between the cancel and the
// teardown closing the era: a hold that started must not exit on the cancel
// alone, and one that has not must not exit on the era ending alone.
func TestDLQHoldStopWaitsForLateAck(t *testing.T) {
	const stops = 30
	lost := 0
	for range stops {
		c, brokers, topic := faults(t, 1)
		dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
		testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
		inflight, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
			once.Do(func() { close(inflight); c.SleepControl(func() { <-release }) })
			return nil, nil, false
		})
		cfg := streamConfig(brokers, topic, group)
		cfg.DLQTopic, cfg.MaxAttempts, cfg.HoldDLQ = dlq, 1, true
		cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- Run(ctx, cfg) }()
		<-inflight
		cancel()
		<-time.After(20 * time.Millisecond)
		close(release) // the ack lands after the cancel
		if err := <-done; err != nil {
			t.Errorf("Run = %v", err)
		}
		if committedAt(t, brokers, group, topic, 0) != 1 {
			lost++
		}
	}
	if lost != 0 {
		t.Errorf("%d of %d stops left the acked dead letter unsettled", lost, stops)
	}
}

// A produce into a full kgo buffer must not block the hold loop: it waits in
// its own goroutine, the held Warn appears, and a revoke returns with the era
// at once instead of waiting out the drain. Two held records against a
// one-record buffer.
func TestDLQHoldBufferFullDoesNotBlock(t *testing.T) {
	t.Cleanup(SetDLQTimeout(100 * time.Millisecond))
	c := kfakeOnly(t, kfake.SeedTopics(1, "dlq"))
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	var buf syncBuf
	cfg := streamConfig(c.ListenAddrs(), "t", testenv.Group(t), kgo.MaxBufferedRecords(1))
	cfg.MaxAttempts, cfg.DLQTopic, cfg.HoldDLQ, cfg.DrainTimeout = 1, "dlq", true, 4*time.Second
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	logTo(&buf)(&cfg)
	w := startEngine(t, cfg, nil)
	assign(w, 0)
	feed(w, 0, 10, "a0") // its dead letter fills the one-record buffer
	eventually(t, "the first dead letter held", func() bool { return len(buf.lines("dead letter held", "partition=0")) > 0 })
	assign(w, 1)
	feed(w, 1, 0, "z0") // its dead letter meets the full buffer
	eventually(t, "the second hold's Warn", func() bool { return len(buf.lines("dead letter held", "partition=1")) > 0 })
	from := time.Now()
	revoke(w, 1)
	if took := time.Since(from); took > 2*time.Second {
		t.Errorf("the revoke took %s with a 4s DrainTimeout: the hold ignored its era's end", took)
	}
	// Partition 0's letter is still held and its produce is parked at the broker;
	// only the DLQ's answer ends that hold. The engine cleanup waits for the lanes
	// before closing the client, so let the DLQ answer here or the record outlives
	// the wait and trips the "lanes did not stop" timeout.
	free()
}

// A healthy DLQ with a long producer linger: HoldDLQ must not slow a dead
// letter past the path without it. TryProduce never unlingers, so every dead
// letter waited out the linger; ProduceSync sends at once. The first dead
// letter pays one linger on either path — the DLQ topic is not in the
// client's metadata yet, so franz-go buffers it without unlinger — so the two
// paths are compared, not their absolute time.
func TestDLQHoldLingerHealthy(t *testing.T) {
	settle := func(hold bool) time.Duration {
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
		cfg := streamConfig(brokers, topic, group, kgo.ProducerLinger(2*time.Second))
		cfg.DLQTopic, cfg.MaxAttempts, cfg.HoldDLQ = dlq, 1, hold
		cfg.Handler = func(context.Context, *kgo.Record) error {
			first.CompareAndSwap(0, time.Now().UnixNano())
			return errors.New("boom")
		}
		cfg.Hooks.OnSettled = func(SettleEvent) {
			if settled.Add(1) == n {
				close(done)
			}
		}
		launch(t, cfg, nil)
		select {
		case <-done:
		case <-time.After(25 * time.Second):
			t.Fatalf("only %d of %d settled in 25s", settled.Load(), n)
		}
		return time.Since(time.Unix(0, first.Load()))
	}
	plain, held := settle(false), settle(true)
	t.Logf("3 dead letters, linger 2s: HoldDLQ false %v, true %v", plain, held)
	if held > plain+2*time.Second {
		t.Errorf("HoldDLQ took %v against %v without it: the hold waits out the producer linger per dead letter", held, plain)
	}
}

// A revoke of the partition whose dead letter is in flight and unanswered
// returns with the era at once: the hold's ended case ends it, not the drain.
// With that case deleted the revoke waits out the DrainTimeout.
func TestDLQHoldRevokeInFlight(t *testing.T) {
	t.Cleanup(SetDLQTimeout(100 * time.Millisecond))
	c := kfakeOnly(t, kfake.SeedTopics(1, "dlq"))
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	var buf syncBuf
	cfg := streamConfig(c.ListenAddrs(), "t", testenv.Group(t))
	cfg.MaxAttempts, cfg.DLQTopic, cfg.HoldDLQ, cfg.DrainTimeout = 1, "dlq", true, 4*time.Second
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	logTo(&buf)(&cfg)
	w := startEngine(t, cfg, nil)
	assign(w, 0)
	feed(w, 0, 10, "a0")
	eventually(t, "held", func() bool { return len(buf.lines("dead letter held")) > 0 })
	from := time.Now()
	revoke(w, 0)
	if took := time.Since(from); took > 2*time.Second {
		t.Errorf("the revoke took %s with a 4s DrainTimeout: the hold ignored its era's end", took)
	}
}

// An unknown DLQ topic with HoldDLQ stops Run at once, as without it: the hold
// does not retry what no retry mends. Without the unknown-topic exclusion Run
// stays up on the missing topic.
func TestDLQHoldUnknownTopicStops(t *testing.T) {
	t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
	_, brokers, topic := faults(t, 1)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
	cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.UnknownTopicRetries(1), kgo.MetadataMinAge(10*time.Millisecond))
	cfg.DLQTopic, cfg.MaxAttempts, cfg.HoldDLQ = testenv.Topic(t, brokers, 1), 1, true
	started, deleted := make(chan struct{}), make(chan struct{})
	cfg.Handler = func(ctx context.Context, _ *kgo.Record) error {
		close(started) // one record, one attempt
		select {
		case <-deleted:
		case <-ctx.Done():
		}
		return errors.New("boom")
	}
	r := launch(t, cfg, nil)
	eventually(t, "the handler", func() bool { return isClosed(started) })
	testenv.DeleteTopic(t, brokers, cfg.DLQTopic) // after the start check
	close(deleted)
	select {
	case <-r.done:
		if err := r.err; err == nil || !strings.Contains(err.Error(), "dead-letter") || !errors.Is(err, kerr.UnknownTopicOrPartition) {
			t.Errorf("Run = %v, want the unknown-topic dead-letter error", err)
		}
	case <-time.After(15 * time.Second):
		t.Error("Run still up after 15s: the unknown topic is retried")
	}
}

// kgo's own record deadline limit stops a held dead letter too, as fast as
// before the hold: ErrRecordTimeout is not retried, held or not. Without the
// exclusion the hold would retry it until the era ends and Run never returns.
func TestDLQHoldRecordTimeoutStopsRun(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("injects a retriable metadata error with kfake's ControlKey; a real broker cannot be told to fail")
	}
	cluster, ctx := testenv.Kfake(t), testCtx(t)
	brokers := cluster.ListenAddrs()
	e := env{brokers, testenv.Topic(t, brokers, 1), testenv.Group(t), 1}
	dlqTopic := testenv.Topic(t, brokers, 1)

	e.produce(t, "r", 1)

	// Answer the DLQ topic's metadata with a retriable code that is not an
	// unknown-topic code: kgo keeps the produce in its unknown-topic wait and
	// fails it, at its record deadline, with ErrRecordTimeout wrapping the
	// retriable cause.
	var faultOn atomic.Bool
	faultOn.Store(true)
	cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if !faultOn.Load() {
			return nil, nil, false
		}
		wanted := false
		for _, rt := range req.(*kmsg.MetadataRequest).Topics {
			if rt.Topic != nil && *rt.Topic == dlqTopic {
				wanted = true
			}
		}
		if !wanted {
			return nil, nil, false
		}
		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		st := kmsg.NewMetadataResponseTopic()
		st.Topic, st.ErrorCode = &dlqTopic, kerr.NotEnoughReplicas.Code
		resp.Topics = append(resp.Topics, st)
		return resp, nil, true
	})

	// 2s outlasts one 1s record attempt and no more: with the exclusion Run
	// fails on the first attempt; without it, the hold retries into the era.
	t.Cleanup(SetDLQTimeout(2 * time.Second))

	cfg := e.cfg(func(_ context.Context, _ *kgo.Record) error { return errBoom })
	cfg.MaxAttempts = 1
	cfg.DLQTopic, cfg.HoldDLQ = dlqTopic, true
	cfg.ClientOpts = []kgo.Opt{kgo.RecordDeliveryTimeout(time.Second)}

	err := start(t, ctx, cfg).wait(t, 15*time.Second)
	faultOn.Store(false)
	if err == nil {
		t.Fatal("Run returned nil though the DLQ produce never succeeded")
	}
	if !errors.Is(err, kgo.ErrRecordTimeout) || !errors.Is(err, kerr.NotEnoughReplicas) {
		t.Errorf("Run error = %v, want it to wrap kgo.ErrRecordTimeout with the retriable cause inside", err)
	}
}

// endOfHeldEra ends a held dead letter whose era ended: an ack already there
// still settles the record; a failed answer or no ack ends it unsettled.
func TestEndOfHeldEra(t *testing.T) {
	w := engine(t, nil, nil)
	acked := make(chan error, 1)
	acked <- nil
	if err := w.endOfHeldEra(acked); err != nil {
		t.Errorf("endOfHeldEra(queued ack) = %v, want nil", err)
	}
	acked <- errors.New("boom")
	if err := w.endOfHeldEra(acked); !errors.Is(err, errEraEnded) {
		t.Errorf("endOfHeldEra(queued error) = %v, want errEraEnded", err)
	}
	if err := w.endOfHeldEra(acked); !errors.Is(err, errEraEnded) {
		t.Errorf("endOfHeldEra(no ack) = %v, want errEraEnded", err)
	}
}

// A loss and a log reset end a held dead letter's era, as a revoke and a
// shutdown do: the hold ends with the era, the record unsettled.
func TestDLQHoldLossAndResetEndHold(t *testing.T) {
	t.Run("loss", func(t *testing.T) {
		t.Cleanup(SetDLQTimeout(100 * time.Millisecond))
		c := kfakeOnly(t, kfake.SeedTopics(1, "dlq"))
		release := make(chan struct{})
		free := sync.OnceFunc(func() { close(release) })
		t.Cleanup(free)
		c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			c.SleepControl(func() { <-release })
			return nil, nil, false
		})
		var buf syncBuf
		cfg := streamConfig(c.ListenAddrs(), "t", testenv.Group(t))
		cfg.MaxAttempts, cfg.DLQTopic, cfg.HoldDLQ, cfg.DrainTimeout = 1, "dlq", true, 2*time.Second
		cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
		logTo(&buf)(&cfg)
		w := startEngine(t, cfg, nil)
		assign(w, 0)
		feed(w, 0, 10, "a0")
		eventually(t, "held", func() bool { return len(buf.lines("dead letter held")) == 1 })
		p := current(w, 0)
		lose(w, 0)
		eventually(t, "the era to end", func() bool { return isClosed(p.ended) })
		eventually(t, "the hold goroutine to end", func() bool { return goroutinesIn("(*worker).deadLetterHold(") == 0 })
	})
	t.Run("log reset", func(t *testing.T) {
		t.Cleanup(SetDLQTimeout(100 * time.Millisecond))
		c := kfakeOnly(t, kfake.SeedTopics(1, "dlq"))
		release := make(chan struct{})
		free := sync.OnceFunc(func() { close(release) })
		t.Cleanup(free)
		c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			c.SleepControl(func() { <-release })
			return nil, nil, false
		})
		var buf syncBuf
		cfg := streamConfig(c.ListenAddrs(), "t", testenv.Group(t))
		cfg.MaxAttempts, cfg.DLQTopic, cfg.HoldDLQ, cfg.DrainTimeout = 1, "dlq", true, 2*time.Second
		cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
		logTo(&buf)(&cfg)
		w := startEngine(t, cfg, nil)
		assign(w, 0)
		feed(w, 0, 10, "a0")
		eventually(t, "held", func() bool { return len(buf.lines("dead letter held")) == 1 })
		feed(w, 0, 3, "b0") // below the last received: a reset stops Run
		err := w.shutdown()
		if err == nil {
			t.Error("the reset was not returned")
		}
		eventually(t, "the hold goroutine to end", func() bool { return goroutinesIn("(*worker).deadLetterHold(") == 0 })
	})
}

// produceGoexitHook is a kgo produce hook that ends the calling goroutine with
// runtime.Goexit, as t.FailNow does.
type produceGoexitHook struct{ goexit func() }

func (h produceGoexitHook) OnProduceRecordBuffered(*kgo.Record) { h.goexit() }

// A kgo produce hook that Goexits must stop Run with an error, on either path:
// the hold's produce goroutine stands in for the answer a Goexit never sends,
// or Run waits for its era's end and its Warn blames a healthy DLQ.
func TestDLQHoldHookGoexit(t *testing.T) {
	for _, hold := range []bool{false, true} {
		t.Run(fmt.Sprint("hold=", hold), func(t *testing.T) {
			t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
			_, brokers, topic := faults(t, 1)
			dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
			testenv.Produce(t, brokers, keyed(topic, 0, "x0")...)
			var n atomic.Int64
			cfg := streamConfig(brokers, topic, group, kgo.WithHooks(produceGoexitHook{func() { n.Add(1); runtime.Goexit() }}))
			cfg.DLQTopic, cfg.MaxAttempts, cfg.HoldDLQ = dlq, 1, hold
			cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
			r := launch(t, cfg, nil)
			select {
			case <-r.done:
				if r.err == nil || !strings.Contains(r.err.Error(), "did not return (runtime.Goexit)") {
					t.Errorf("Run returned %v, want the hook's Goexit as an error", r.err)
				}
			case <-time.After(5 * time.Second):
				t.Error("Run still up 5s after the produce hook's Goexit")
			}
			if n.Load() == 0 {
				t.Error("the produce hook never ran")
			}
		})
	}
}

// The held Warn omits err when the hold has none: an unanswered produce gives
// kgo's refusal to itself, and the line reads err=<nil> today. The cause is
// then only in kgo's own log (kgo.WithLogger).
func TestDLQHoldWarnOmitsNilErr(t *testing.T) {
	t.Cleanup(SetDLQTimeout(100 * time.Millisecond))
	c := kfakeOnly(t, kfake.SeedTopics(1, "dlq"))
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	var buf syncBuf
	cfg := streamConfig(c.ListenAddrs(), "t", testenv.Group(t))
	cfg.MaxAttempts, cfg.DLQTopic, cfg.HoldDLQ = 1, "dlq", true
	cfg.Handler = func(context.Context, *kgo.Record) error { return errors.New("boom") }
	logTo(&buf)(&cfg)
	w := startEngine(t, cfg, nil)
	assign(w, 0)
	feed(w, 0, 10, "a0")
	eventually(t, "held", func() bool { return len(buf.lines("dead letter held")) == 1 })
	for _, l := range buf.lines("dead letter held") {
		if strings.Contains(l, "err=") {
			t.Errorf("the held Warn names an err the hold does not have: %s", l)
		}
		// A late delivery can still land, so the line says no acknowledgement
		// has arrived, not that the DLQ has not accepted the dead letter.
		if !strings.Contains(l, "no acknowledgement has arrived") {
			t.Errorf("the held Warn does not say no acknowledgement has arrived: %s", l)
		}
	}
	// The letter's produce is parked at the broker; only the DLQ's answer ends the
	// hold. The engine cleanup waits for the lanes before closing the client, so
	// let the DLQ answer here or the record outlives the wait and trips the
	// "lanes did not stop" timeout.
	free()
}
