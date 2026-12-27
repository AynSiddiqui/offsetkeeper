package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"slices"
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

// pinCfg is a streaming config that starts at the log end: the first record a
// Run receives, it pins (commits) before any of its handlers runs.
func pinCfg(brokers []string, topic, group string, ordering Ordering, opts ...kgo.Opt) Config {
	cfg := streamConfig(brokers, topic, group, append([]kgo.Opt{kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd())}, opts...)...)
	cfg.Ordering = ordering
	return cfg
}

// parkCommit parks the first OffsetCommit at the broker until release, and
// signals seen once the request has arrived. The broker then handles it.
func parkCommit(t *testing.T, c *kfake.Cluster) (release func(), seen <-chan struct{}) {
	t.Helper()
	ch := make(chan struct{})
	seenCh := make(chan struct{})
	seen = seenCh
	release = sync.OnceFunc(func() { close(ch) })
	t.Cleanup(release)
	var once sync.Once
	c.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		once.Do(func() {
			close(seenCh)
			c.SleepControl(func() { <-ch })
		})
		return nil, nil, false
	})
	return release, seen
}

// tpLog records the offsets its handler ran for, per partition, so a test can
// watch one partition run while another is gated.
type tpLog struct {
	mu sync.Mutex
	m  map[int32][]int64
}

func (l *tpLog) handle(_ context.Context, r *kgo.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.m == nil {
		l.m = map[int32][]int64{}
	}
	l.m[r.Partition] = append(l.m[r.Partition], r.Offset)
	return nil
}

func (l *tpLog) n(p int32) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.m[p])
}

func (l *tpLog) offsets(p int32) []int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.m[p])
}

// parts lists the partition numbers an OffsetCommit request names.
func parts(req *kmsg.OffsetCommitRequest) (ps []int32) {
	for _, t := range req.Topics {
		for _, p := range t.Partitions {
			ps = append(ps, p.Partition)
		}
	}
	return ps
}

// No handler starts while the first OffsetCommit — the pin of a partition the
// group has no checkpoint for — is delayed, at first offset 0 and at a nonzero
// one. The pin confirms, the gate opens and both key lanes run.
func TestPinGatesDispatch(t *testing.T) {
	for _, first := range []int64{0, 1} {
		name := "offset0"
		if first != 0 {
			name = "nonzero"
		}
		t.Run(name, func(t *testing.T) {
			c, brokers, topic := faults(t, 1)
			group := testenv.Group(t)
			if first != 0 {
				testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Key: []byte("seed"), Value: []byte("old")}) // 0, below the end
			}
			var fetch fetchTracker
			fetch.install(c)
			release, seen := parkCommit(t, c)
			h := newSkipHandler(-1)
			cfg := pinCfg(brokers, topic, group, ByKey)
			cfg.Handler = h.handle
			stop := run(t, cfg)
			eventually(t, "the first fetch", fetch.atLeast(first))
			testenv.Produce(t, brokers,
				&kgo.Record{Topic: topic, Key: []byte("k1"), Value: []byte("v")}, // first
				&kgo.Record{Topic: topic, Key: []byte("k2"), Value: []byte("v")}) // first+1, another lane
			<-seen // the pin reached the broker and is parked there
			<-time.After(300 * time.Millisecond)
			if got := h.offsets(); len(got) != 0 {
				t.Errorf("handled %v while the first OffsetCommit was delayed, want none", got)
			}
			release()
			eventually(t, "both lanes to run once the pin is confirmed", func() bool {
				got := h.offsets()
				return len(got) == 2 && h.saw(first) && h.saw(first+1)
			})
			eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == first+2 })
			if err := stop(); err != nil {
				t.Errorf("Run = %v, want nil", err)
			}
		})
	}
}

// A refused (retriable) pin keeps the gate shut and is retried by the commit
// loop; once confirmed, the records run once, in order.
func TestPinRefusedIsRetried(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	seen := answer(c, 1, kerr.RequestTimedOut.Code) // the first commit, the pin, is refused
	h := newSkipHandler(-1)
	cfg := pinCfg(brokers, topic, group, ByPartition)
	cfg.Handler = h.handle
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers,
		&kgo.Record{Topic: topic, Key: []byte("k1"), Value: []byte("v")}, // 0
		&kgo.Record{Topic: topic, Key: []byte("k1"), Value: []byte("v")}, // 1
		&kgo.Record{Topic: topic, Key: []byte("k1"), Value: []byte("v")}) // 2
	eventually(t, "the refused pin", func() bool { return seen.Load() == 1 })
	<-time.After(300 * time.Millisecond)
	if got := h.offsets(); len(got) != 0 {
		t.Errorf("handled %v while the pin was refused, want none", got)
	}
	want := []int64{0, 1, 2}
	eventually(t, "the records once each, in order", func() bool { return slices.Equal(h.offsets(), want) })
	eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 3 })
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
}

// One refused pin gates only its own partition. Two fresh partitions share one
// commit request: partition 1's pin confirms and runs while partition 0's is
// refused, and only when the refusal is lifted does partition 0 run. Partition 0
// is still live while partition 1 runs, which a test where the healthy partition
// finishes before the refused one receives anything could not show.
func TestPinIsolation(t *testing.T) {
	c, brokers, topic := faults(t, 2)
	group := testenv.Group(t)
	var open atomic.Bool
	first := make(chan []int32, 1)
	var once sync.Once
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.OffsetCommitRequest)
		once.Do(func() { first <- parts(req) })
		if open.Load() {
			return nil, nil, false
		}
		return respond(req, map[int32]int16{0: kerr.RequestTimedOut.Code, 1: 0}), nil, true
	})
	var fetch fetchTracker
	fetch.install(c)
	var l tpLog
	cfg := pinCfg(brokers, topic, group, ByPartition)
	cfg.Handler = l.handle
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers,
		&kgo.Record{Topic: topic, Partition: 0, Value: []byte("v")}, // 0, pinned, refused
		&kgo.Record{Topic: topic, Partition: 1, Value: []byte("v")}) // 0, pinned, confirmed
	// The first OffsetCommit must carry both partitions' pins in one request.
	select {
	case got := <-first:
		if !slices.Contains(got, 0) || !slices.Contains(got, 1) {
			t.Fatalf("first OffsetCommit named partitions %v, want both 0 and 1", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no OffsetCommit request was seen")
	}
	eventually(t, "partition 1 handled while partition 0 is refused", func() bool { return l.n(1) == 1 })
	<-time.After(300 * time.Millisecond) // negative window: partition 0's pin is still refused
	if got := l.offsets(0); len(got) != 0 {
		t.Errorf("partition 0 handled %v while its pin was refused, want none", got)
	}
	open.Store(true) // lift the refusal: partition 0's pin retries through
	eventually(t, "partition 0 handled once its pin is confirmed", func() bool { return l.n(0) == 1 })
	eventually(t, "partition 0 committed", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
}

// Two topics, partition 0 each, one commit request: topic a's pin is refused and
// topic b's is confirmed, and only topic b runs until the refusal is lifted.
func TestPinTwoTopics(t *testing.T) {
	c, brokers, a := faults(t, 1)
	b := testenv.Topic(t, brokers, 1)
	idA := c.TopicInfo(a).TopicID
	if idA == noID {
		t.Fatal("no topic id")
	}
	group := testenv.Group(t)
	var open atomic.Bool
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if open.Load() {
			return nil, nil, false
		}
		req := r.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, rt := range req.Topics {
			o := kmsg.NewOffsetCommitResponseTopic()
			o.Topic, o.TopicID = rt.Topic, rt.TopicID
			for _, p := range rt.Partitions {
				rp := kmsg.NewOffsetCommitResponseTopicPartition()
				rp.Partition = p.Partition
				if rt.Topic == a || rt.TopicID == idA {
					rp.ErrorCode = kerr.RequestTimedOut.Code
				}
				o.Partitions = append(o.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, o)
		}
		return resp, nil, true
	})
	var fetch fetchTracker
	fetch.install(c)
	var mu sync.Mutex
	got := map[string]int{}
	cfg := pinCfg(brokers, a, group, ByPartition)
	cfg.Topics = []string{a, b}
	cfg.Handler = func(_ context.Context, r *kgo.Record) error { mu.Lock(); got[r.Topic]++; mu.Unlock(); return nil }
	n := func(s string) int { mu.Lock(); defer mu.Unlock(); return got[s] }
	run(t, cfg)
	eventually(t, "fetch", fetch.atLeast(0))
	<-time.After(700 * time.Millisecond) // both topics positioned at the end
	testenv.Produce(t, brokers, &kgo.Record{Topic: a, Value: []byte("v")}, &kgo.Record{Topic: b, Value: []byte("v")})
	eventually(t, "topic b handled", func() bool { return n(b) == 1 })
	<-time.After(300 * time.Millisecond)
	if n(a) != 0 {
		t.Error("topic a started with its pin refused")
	}
	open.Store(true)
	eventually(t, "topic a handled", func() bool { return n(a) == 1 })
}

// Batch: a checkpoint exists for topic a only, so the pin must name topic b
// alone; both topics' pins are committed and both are handled.
func TestPinTwoTopicsBatch(t *testing.T) {
	c, brokers, a := faults(t, 1)
	b := testenv.Topic(t, brokers, 1)
	idA := c.TopicInfo(a).TopicID
	if idA == noID {
		t.Fatal("no topic id")
	}
	group := testenv.Group(t)
	var mu sync.Mutex
	var reqs []string
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		mu.Lock()
		for _, rt := range r.(*kmsg.OffsetCommitRequest).Topics {
			for _, p := range rt.Partitions {
				name := "b"
				if rt.Topic == a || rt.TopicID == idA {
					name = "a"
				}
				reqs = append(reqs, fmt.Sprintf("%s@%d", name, p.Offset))
			}
		}
		mu.Unlock()
		return nil, nil, false
	})
	var fetch fetchTracker
	fetch.install(c)
	got := map[string]int{}
	cfg := Config{Brokers: brokers, Topics: []string{a, b}, Group: group, Logger: quietLogger(),
		ClientOpts: []kgo.Opt{kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd())},
		Handler:    func(_ context.Context, r *kgo.Record) error { mu.Lock(); got[r.Topic]++; mu.Unlock(); return nil }}
	run(t, cfg)
	eventually(t, "fetch", fetch.atLeast(0))
	<-time.After(700 * time.Millisecond)
	testenv.Produce(t, brokers, &kgo.Record{Topic: a, Value: []byte("v")})
	eventually(t, "a committed", func() bool { return committedAt(t, brokers, group, a, 0) == 1 })
	testenv.Produce(t, brokers, &kgo.Record{Topic: a, Value: []byte("v")}, &kgo.Record{Topic: b, Value: []byte("v")})
	eventually(t, "both committed", func() bool {
		return committedAt(t, brokers, group, a, 0) == 2 && committedAt(t, brokers, group, b, 0) == 1
	})
	mu.Lock()
	defer mu.Unlock()
	t.Logf("commits in order %v, handled %d and %d", reqs, got[a], got[b])
}

// The revoke's final commit carries a pending pin to the next owner: an AtEnd
// successor resumes at the pinned offset and handles the record, where a
// dropped pin would let it skip. TestPinPendingRevoke could not show this: its
// successor used the default policy, which handles the record anyway.
func TestPinRevokeCarriesPin(t *testing.T) {
	c, brokers, topic := faults(t, 2)
	group := testenv.Group(t)
	// Refuse every commit naming both partitions (the two pins); once both have
	// been seen refused, let single-partition commits — the revoke's final
	// commit — through, so the pin can be carried.
	var both atomic.Bool
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.OffsetCommitRequest)
		if len(parts(req)) == 2 {
			both.Store(true)
		} else if both.Load() {
			return nil, nil, false
		}
		return respond(req, map[int32]int16{0: kerr.RequestTimedOut.Code, 1: kerr.RequestTimedOut.Code}), nil, true
	})
	var fetch fetchTracker
	fetch.install(c)
	var a, b tpLog
	cfg := pinCfg(brokers, topic, group, ByPartition, kgo.HeartbeatInterval(100*time.Millisecond))
	cfg.Handler = a.handle
	run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers,
		&kgo.Record{Topic: topic, Partition: 0, Value: []byte("v")}, // 0, pinned
		&kgo.Record{Topic: topic, Partition: 1, Value: []byte("v")}) // 0, pinned
	eventually(t, "both pins refused", both.Load)
	second(t, brokers, topic, group, b.handle, kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd()))
	eventually(t, "the AtEnd successor handles the pinned record", func() bool { return b.n(0)+b.n(1) == 1 })
}

// A pin fires no OnCommit, refused or confirmed: only the ordinary commit of
// the settled record does, once, with its one record.
func TestPinOnCommit(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	answer(c, 1, kerr.RequestTimedOut.Code) // the pin is refused once, then confirmed on the retry
	var mu sync.Mutex
	var evs []CommitEvent
	h := newSkipHandler(-1)
	cfg := pinCfg(brokers, topic, group, ByPartition)
	cfg.Handler = h.handle
	cfg.Hooks.OnCommit = func(e CommitEvent) {
		mu.Lock()
		evs = append(evs, e)
		mu.Unlock()
	}
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0, pinned
	eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(evs) != 1 || evs[0].Records != 1 {
		t.Errorf("OnCommit = %+v, want one event with one record", evs)
	}
}

// A shutdown with the pin pending: no handler starts, the drain counts the
// record as cancelled and not drained, Run returns, and the final commit
// confirms the pin.
func TestPinPendingShutdown(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	seen := answer(c, 1, kerr.RequestTimedOut.Code) // the pin is refused once; the commit loop's retry (1s) has not come by the stop
	var fetch fetchTracker
	fetch.install(c)
	var mu sync.Mutex
	var drained []DrainEvent
	h := newSkipHandler(-1)
	cfg := pinCfg(brokers, topic, group, ByPartition)
	cfg.Handler = h.handle
	cfg.Hooks.OnDrain = func(e DrainEvent) {
		mu.Lock()
		drained = append(drained, e)
		mu.Unlock()
	}
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0, pinned
	eventually(t, "the refused pin", func() bool { return seen.Load() == 1 })
	<-time.After(300 * time.Millisecond)
	if got := h.offsets(); len(got) != 0 {
		t.Errorf("handled %v while the pin was pending, want none", got)
	}
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
	mu.Lock()
	events := slices.Clone(drained)
	mu.Unlock()
	if len(events) != 1 || events[0].Reason != DrainReasonShutdown || events[0].Drained != 0 || events[0].Cancelled != 1 || events[0].Stuck != 0 {
		t.Errorf("OnDrain = %+v, want one shutdown event with the pending record cancelled", events)
	}
	if got := committedAt(t, brokers, group, topic, 0); got != 0 {
		t.Errorf("committed %d, want 0: the shutdown's final commit confirms the pin", got)
	}
}

// A revoke with the pin pending: no handler starts on either partition, the
// revoke's drain counts the record as cancelled and not drained, the new owner
// handles its partition, and Run returns.
func TestPinPendingRevoke(t *testing.T) {
	c, brokers, topic := faults(t, 2)
	group := testenv.Group(t)
	// Refuse every commit: both pins stay pending for the whole test.
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		return respond(r.(*kmsg.OffsetCommitRequest), map[int32]int16{0: kerr.RequestTimedOut.Code, 1: kerr.RequestTimedOut.Code}), nil, true
	})
	var fetch fetchTracker
	fetch.install(c)
	var mu sync.Mutex
	var drained []DrainEvent
	var moved [][2]int64
	h := newSkipHandler(-1)
	cfg := pinCfg(brokers, topic, group, ByPartition)
	cfg.Handler = h.handle
	cfg.Hooks.OnDrain = func(e DrainEvent) {
		mu.Lock()
		drained = append(drained, e)
		mu.Unlock()
	}
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers,
		&kgo.Record{Topic: topic, Partition: 0, Value: []byte("v")}, // 0, pinned
		&kgo.Record{Topic: topic, Partition: 1, Value: []byte("v")}) // 0, pinned
	<-time.After(1200 * time.Millisecond) // negative window: both pins are refused
	if got := h.offsets(); len(got) != 0 {
		t.Errorf("handled %v while both pins were refused, want none", got)
	}
	second(t, brokers, topic, group, func(_ context.Context, r *kgo.Record) error {
		mu.Lock()
		moved = append(moved, [2]int64{int64(r.Partition), r.Offset})
		mu.Unlock()
		return nil
	})
	eventually(t, "the revoke", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(drained) > 0
	})
	eventually(t, "the new owner to handle its partition", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(moved) > 0
	})
	err := stop() // the refused final commit of the kept partition makes Run return it
	if err == nil {
		t.Error("Run = nil, want the refused final commit")
	}
	if got := h.offsets(); len(got) != 0 {
		t.Errorf("handled %v across the revoke and the shutdown, want none", got)
	}
	mu.Lock()
	events := slices.Clone(drained)
	mu.Unlock()
	if len(events) != 2 {
		t.Fatalf("OnDrain = %+v, want a revoke and a shutdown event", events)
	}
	for _, e := range events {
		if e.Drained != 0 || e.Cancelled != 1 || e.Stuck != 0 {
			t.Errorf("OnDrain = %+v: a pending pin's record is cancelled, never drained", e)
		}
	}
	var revoked, shutdown bool
	for _, e := range events {
		revoked = revoked || e.Reason == DrainReasonRevoked
		shutdown = shutdown || e.Reason == DrainReasonShutdown
	}
	if !revoked || !shutdown {
		t.Errorf("OnDrain reasons: got %v %v, want a revoke and a shutdown", events[0].Reason, events[1].Reason)
	}
}

// countCommits counts the OffsetCommit requests the broker sees. A handler of
// the record under test records the count when it starts: a pin — a commit
// sent before any handler runs — shows up as a nonzero count.
func countCommits(c *kfake.Cluster) *atomic.Int64 {
	var sent atomic.Int64
	c.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		sent.Add(1)
		return nil, nil, false
	})
	return &sent
}

// No pin is sent when the group already has a checkpoint (a nonzero one and 0
// alike), when AdjustFetchOffsetsFn decides the start, or on the default
// policy: no commit precedes the handler of the first received record.
func TestPinNotSent(t *testing.T) {
	t.Run("checkpoint", func(t *testing.T) {
		c, brokers, topic := faults(t, 1)
		group := testenv.Group(t)
		// Run one: the default policy settles record 0 and commits 1.
		h1 := newSkipHandler(-1)
		cfg1 := pinCfg(brokers, topic, group, ByPartition)
		cfg1.ClientOpts = nil // the default policy
		cfg1.Handler = h1.handle
		stop1 := run(t, cfg1)
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0
		eventually(t, "the checkpoint", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
		if err := stop1(); err != nil {
			t.Fatalf("Run one: %v", err)
		}
		// Run two: AtEnd start with checkpoint 1: no pin.
		sent := countCommits(c)
		var fetch fetchTracker
		fetch.install(c)
		var atHandler atomic.Int64
		h2 := newSkipHandler(-1)
		cfg2 := pinCfg(brokers, topic, group, ByPartition)
		cfg2.Handler = func(ctx context.Context, r *kgo.Record) error {
			if r.Offset == 1 {
				atHandler.Store(sent.Load())
			}
			return h2.handle(ctx, r)
		}
		stop2 := run(t, cfg2)
		eventually(t, "the successor's first fetch", fetch.atLeast(1))
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 1
		eventually(t, "the handler to run", func() bool { return h2.saw(1) })
		if got := atHandler.Load(); got != 0 {
			t.Errorf("%d commits preceded the handler with checkpoint 1, want 0: no pin", got)
		}
		eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 2 })
		if err := stop2(); err != nil {
			t.Errorf("Run two = %v, want nil", err)
		}
	})
	t.Run("checkpoint0", func(t *testing.T) {
		c, brokers, topic := faults(t, 1)
		group := testenv.Group(t)
		// Run one: AtEnd start with no checkpoint pins offset 0 while the
		// handler holds the record, so the group ends with checkpoint 0.
		var fetch fetchTracker
		fetch.install(c)
		h1 := newSkipHandler(-1)
		cfg1 := pinCfg(brokers, topic, group, ByPartition)
		cfg1.Backoff = time.Hour
		held := make(chan struct{}, 1)
		var once sync.Once
		cfg1.Handler = func(ctx context.Context, r *kgo.Record) error {
			if r.Offset == 0 {
				once.Do(func() { held <- struct{}{} })
				return Unavailable(errDown)
			}
			return h1.handle(ctx, r)
		}
		stop1 := run(t, cfg1)
		eventually(t, "the first fetch", fetch.atLeast(0))
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0, held
		eventually(t, "the hold to start", func() bool { return len(held) == 1 })
		eventually(t, "the pin's checkpoint", func() bool { return committedAt(t, brokers, group, topic, 0) == 0 })
		if err := stop1(); err != nil {
			t.Fatalf("Run one: %v", err)
		}
		// Run two: AtEnd start with checkpoint 0: no pin.
		sent := countCommits(c)
		fetch.reset()
		var atHandler atomic.Int64
		h2 := newSkipHandler(-1)
		cfg2 := pinCfg(brokers, topic, group, ByPartition)
		cfg2.Handler = func(ctx context.Context, r *kgo.Record) error {
			if r.Offset == 0 {
				atHandler.Store(sent.Load())
			}
			return h2.handle(ctx, r)
		}
		stop2 := run(t, cfg2)
		eventually(t, "the handler to run at checkpoint 0", func() bool { return h2.saw(0) })
		if got := atHandler.Load(); got != 0 {
			t.Errorf("%d commits preceded the handler at checkpoint 0, want 0: no pin", got)
		}
		eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
		if err := stop2(); err != nil {
			t.Errorf("Run two = %v, want nil", err)
		}
	})
	t.Run("adjust", func(t *testing.T) {
		c, brokers, topic := faults(t, 1)
		group := testenv.Group(t)
		sent := countCommits(c)
		var fetch fetchTracker
		fetch.install(c)
		var atHandler atomic.Int64
		h := newSkipHandler(-1)
		cfg := pinCfg(brokers, topic, group, ByPartition, kgo.AdjustFetchOffsetsFn(
			func(_ context.Context, m map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
				return m, nil
			}))
		cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
			atHandler.Store(sent.Load())
			return h.handle(ctx, r)
		}
		stop := run(t, cfg)
		eventually(t, "the first fetch", fetch.atLeast(0))
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0
		eventually(t, "the handler to run", func() bool { return h.saw(0) })
		if got := atHandler.Load(); got != 0 {
			t.Errorf("%d commits preceded the handler with AdjustFetchOffsetsFn, want 0: no pin", got)
		}
		eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
		if err := stop(); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	})
	t.Run("default", func(t *testing.T) {
		c, brokers, topic := faults(t, 1)
		group := testenv.Group(t)
		sent := countCommits(c)
		var fetch fetchTracker
		fetch.install(c)
		var atHandler atomic.Int64
		h := newSkipHandler(-1)
		cfg := pinCfg(brokers, topic, group, ByPartition)
		cfg.ClientOpts = nil // the default policy
		cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
			if r.Offset == 0 {
				atHandler.Store(sent.Load())
			}
			return h.handle(ctx, r)
		}
		stop := run(t, cfg)
		eventually(t, "the first fetch", fetch.atLeast(0))
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0
		eventually(t, "the record handled", func() bool { return h.saw(0) })
		if got := atHandler.Load(); got != 0 {
			t.Errorf("%d commits preceded the handler on the default policy, want 0: it sends no pin", got)
		}
		eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
		if err := stop(); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	})
}

// A batch Run under AtEnd that stops on its first record must not skip it: the
// pin is the first record's offset, the handler runs on exactly that record and
// no other, and the handler's own error is what Run returns.
func TestPinBatch(t *testing.T) {
	errBoom := errors.New("boom")
	for _, o := range []Ordering{ByPartition, ByKey} {
		c, brokers, topic := faults(t, 1)
		group := testenv.Group(t)
		var fetch fetchTracker
		fetch.install(c)
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("old")}) // 0, below the start
		opts := []kgo.Opt{kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd())}
		if o == ByKey {
			opts = append(opts, kgo.Balancers(kgo.RangeBalancer()))
		}
		var commits int
		var mu sync.Mutex
		var handled []int64
		cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: o, MaxAttempts: 1, ClientOpts: opts,
			Hooks: Hooks{OnCommit: func(e CommitEvent) { commits++ }},
			Handler: func(_ context.Context, r *kgo.Record) error {
				mu.Lock()
				handled = append(handled, r.Offset)
				mu.Unlock()
				return errBoom
			}}
		done := make(chan error, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() { done <- Run(ctx, cfg) }()
		eventually(t, "the first fetch", fetch.atLeast(1))
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 1, the pinned record
		if err := <-done; !errors.Is(err, errBoom) {
			t.Errorf("order %v: Run = %v, want the handler error", o, err)
		}
		mu.Lock()
		got := slices.Clone(handled)
		mu.Unlock()
		if !slices.Equal(got, []int64{1}) {
			t.Errorf("order %v: handled %v, want exactly the pinned offset 1", o, got)
		}
		if commits != 0 {
			t.Errorf("order %v: OnCommit fired %d times for a pin", o, commits)
		}
		if committed := committedAt(t, brokers, group, topic, 0); committed != 1 {
			t.Errorf("order %v: committed %d, want 1", o, committed)
		}
	}
}

// A batch pin the broker refuses stops Run before any handler of that poll: the
// commit error is returned and no record is handled. Retrying and gating are
// streaming-only; on the batch paths a failed pin ends the Run.
func TestPinBatchRefused(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	seen := answer(c, 1, kerr.RequestTimedOut.Code)                              // the pin is refused
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("old")}) // 0, below the start
	var handled atomic.Int64
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ByPartition, MaxAttempts: 1,
		ClientOpts: []kgo.Opt{kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd())},
		Handler:    func(context.Context, *kgo.Record) error { handled.Add(1); return nil }}
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { done <- Run(ctx, cfg) }()
	eventually(t, "the first fetch", fetch.atLeast(1))
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 1, the pinned record
	var err error
	select {
	case err = <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return on the refused pin")
	}
	if !errors.Is(err, kerr.RequestTimedOut) {
		t.Errorf("Run = %v, want the refused pin's commit error", err)
	}
	if got := handled.Load(); got != 0 {
		t.Errorf("handler called %d times, want 0: a refused pin stops the batch before its handlers", got)
	}
	if seen.Load() == 0 {
		t.Error("no commit was sent for the pin")
	}
}

// The start policy decides whether Run pins. AtStart, and its NoResetOffset
// form, read the whole log and never skip, so they send no pin. AtStart moved
// past the log start by a positive Relative can skip, so it pins.
func TestPinStartPolicy(t *testing.T) {
	t.Run("at-start", func(t *testing.T) { testPinStartPolicy(t, kgo.NewOffset().AtStart()) })
	t.Run("no-reset-at-start", func(t *testing.T) { testPinStartPolicy(t, kgo.NoResetOffset().AtStart()) })
	t.Run("relative-pins", func(t *testing.T) { testPinRelativeStartPins(t) })
}

// testPinStartPolicy runs a Run from the given start and asserts no commit
// precedes the handler of the first received record (offset 0): the start reads
// the whole log, so Run sends no pin.
func testPinStartPolicy(t *testing.T, start kgo.Offset) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	sent := countCommits(c)
	var fetch fetchTracker
	fetch.install(c)
	var atHandler atomic.Int64
	h := newSkipHandler(-1)
	cfg := streamConfig(brokers, topic, group, kgo.ConsumeStartOffset(start))
	cfg.Ordering = ByPartition
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		if r.Offset == 0 {
			atHandler.Store(sent.Load())
		}
		return h.handle(ctx, r)
	}
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0
	eventually(t, "the handler to run", func() bool { return h.saw(0) })
	if got := atHandler.Load(); got != 0 {
		t.Errorf("%d commits preceded the handler at this start, want 0: it reads the whole log, no pin", got)
	}
	eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 1 })
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
}

// testPinRelativeStartPins runs a Run from AtStart().Relative(1): the first
// record it receives (offset 1) is pinned, so a commit precedes its handler.
func testPinRelativeStartPins(t *testing.T) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("seed")}) // 0, below the start
	sent := countCommits(c)
	var fetch fetchTracker
	fetch.install(c)
	var atHandler atomic.Int64
	h := newSkipHandler(-1)
	cfg := streamConfig(brokers, topic, group, kgo.ConsumeStartOffset(kgo.NewOffset().AtStart().Relative(1)))
	cfg.Ordering = ByPartition
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		if r.Offset == 1 {
			atHandler.Store(sent.Load())
		}
		return h.handle(ctx, r)
	}
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(1))
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 1, the first received
	eventually(t, "the handler to run", func() bool { return h.saw(1) })
	if got := atHandler.Load(); got < 1 {
		t.Errorf("%d commits preceded the handler at AtStart().Relative(1), want >=1: it pins", got)
	}
	eventually(t, "the commit", func() bool { return committedAt(t, brokers, group, topic, 0) == 2 })
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
}

// A pin confirmed at offset 0 reports Confirmed true and ConfirmedNextOffset 0,
// while the pinned record is still held: the confirmation is this Run's even
// though no settled prefix reached it.
func TestPinProgressConfirmedZero(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	progress := &Progress{}
	held := make(chan struct{}, 1)
	var once sync.Once
	h := newSkipHandler(-1)
	cfg := pinCfg(brokers, topic, group, ByPartition)
	cfg.Progress = progress
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		if r.Offset == 0 {
			once.Do(func() { held <- struct{}{} })
			return Unavailable(errDown) // hold the record unsettled
		}
		return h.handle(ctx, r)
	}
	stop := run(t, cfg)
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0, pinned
	<-held                                                                     // the pin confirmed (the gate opened) and the handler holds record 0
	var snap PartitionProgress
	eventually(t, "the confirmed pin at offset 0", func() bool {
		for _, s := range progress.Snapshot() {
			if s.Partition == 0 {
				snap = s
				return s.Confirmed
			}
		}
		return false
	})
	if !snap.Confirmed || snap.ConfirmedNextOffset != 0 {
		t.Errorf("Confirmed=%v ConfirmedNextOffset=%d, want true and 0", snap.Confirmed, snap.ConfirmedNextOffset)
	}
	if snap.FirstUnsettledOffset != 0 {
		t.Errorf("FirstUnsettledOffset=%d, want 0: the record is still held", snap.FirstUnsettledOffset)
	}
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
}

// A successful reply that lands after the era is gone opens no gate: apply's
// current check drops it, so the detached era's pin stays shut and nothing
// starts for it.
func TestPinOldEraLateReplyOpensNoGate(t *testing.T) {
	tp := topicPart{"t", 0}
	old := &part{tp: tp, pin: true, window: []*item{{rec: record(0, 0, "a0")}}}
	cur := &part{tp: tp} // the era that took over; it holds no pin
	w := &worker{parts: map[topicPart]*part{tp: cur}, path: path{window: 1}}
	cs := claimsOf([]*part{old})
	if len(cs) != 1 || cs[0].ev.Records != 0 {
		t.Fatalf("claims %+v, want one pin claim", cs)
	}
	until := time.Now().Add(time.Minute)
	out := make(chan reply, 1)
	out <- reply{route: 1, resp: committedOK("t", noID), at: time.Now()}
	w.apply(cs, out, until)
	if cs[0].ev.Err != nil {
		t.Fatalf("reply verdict = %v, want success", cs[0].ev.Err)
	}
	if !old.pin {
		t.Error("a late successful reply for an old era opened its gate")
	}
	if cur.pin || cur.confirmed {
		t.Error("the current era's state changed")
	}
}
