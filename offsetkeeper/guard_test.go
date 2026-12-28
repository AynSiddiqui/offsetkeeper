package offsetkeeper

import (
	"context"
	"errors"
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

type preCommit = func(*kmsg.OffsetCommitRequest) error

// runHooked runs a batch Run with hook on its context over two records: the
// pin path under AtEnd, else the default start. It returns what the handler saw,
// what the group committed, the metadata of each partition of each commit that
// reached the broker, and Run's error.
func runHooked(t *testing.T, path string, hook preCommit) (handled []int64, committed map[int32]int64, sent []string, err error) {
	t.Helper()
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	var mu sync.Mutex
	var metadata []string
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		mu.Lock()
		defer mu.Unlock()
		for _, rt := range r.(*kmsg.OffsetCommitRequest).Topics {
			for _, p := range rt.Partitions {
				if p.Metadata == nil {
					metadata = append(metadata, "<nil>")
				} else {
					metadata = append(metadata, *p.Metadata)
				}
			}
		}
		return nil, nil, false
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ctx, stop := context.WithCancel(kgo.PreCommitFnContext(ctx, hook))
	defer stop()
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, MaxAttempts: 1, Logger: quietLogger()}
	cfg.Handler = func(_ context.Context, r *kgo.Record) error {
		handled = append(handled, r.Offset) // one partition: one lane at a time
		switch {
		case path == "shutdown commit":
			if r.Offset == 1 {
				stop()
			}
		case path == "error-exit commit" && r.Offset == 1, path == "pin":
			return errors.New("failed")
		}
		return nil
	}
	produce := func() {
		testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("a")}, &kgo.Record{Topic: topic, Value: []byte("b")})
	}
	if path == "pin" {
		cfg.ClientOpts = []kgo.Opt{kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd())}
	} else {
		produce()
	}
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	if path == "pin" {
		eventually(t, "the first fetch", fetch.atLeast(0))
		produce()
	}
	if path == "live commit" {
		eventually(t, "a commit or an exit", func() bool {
			return len(done) > 0 || testenv.Committed(t, brokers, group, topic)[0] == 2
		})
		stop()
	}
	err = <-done
	mu.Lock()
	defer mu.Unlock()
	return handled, testenv.Committed(t, brokers, group, topic), metadata, err
}

// A pre-commit function that changes what is committed, or under whose
// membership, fails the commit unsent on every path: no handler runs behind a
// pin and no offset is committed.
func TestPreCommitAlteredRejected(t *testing.T) {
	first := func(f func(*kmsg.OffsetCommitRequestTopicPartition)) preCommit {
		return func(r *kmsg.OffsetCommitRequest) error { f(&r.Topics[0].Partitions[0]); return nil }
	}
	req := func(f func(*kmsg.OffsetCommitRequest)) preCommit {
		return func(r *kmsg.OffsetCommitRequest) error { f(r); return nil }
	}
	offsetUp := first(func(p *kmsg.OffsetCommitRequestTopicPartition) { p.Offset++ })
	emptied := req(func(r *kmsg.OffsetCommitRequest) { r.Topics = nil })
	for name, tc := range map[string]struct {
		path string
		hook preCommit
	}{
		"pin emptied":            {"pin", emptied},
		"pin no partitions":      {"pin", req(func(r *kmsg.OffsetCommitRequest) { r.Topics[0].Partitions = nil })},
		"pin offset":             {"pin", offsetUp},
		"pin partition":          {"pin", first(func(p *kmsg.OffsetCommitRequestTopicPartition) { p.Partition++ })},
		"pin leader epoch":       {"pin", first(func(p *kmsg.OffsetCommitRequestTopicPartition) { p.LeaderEpoch = 7 })},
		"pin topic":              {"pin", req(func(r *kmsg.OffsetCommitRequest) { r.Topics[0].Topic = "other" })},
		"pin topic id":           {"pin", req(func(r *kmsg.OffsetCommitRequest) { r.Topics[0].TopicID[0]++ })},
		"pin group":              {"pin", req(func(r *kmsg.OffsetCommitRequest) { r.Group = "other" })},
		"pin member":             {"pin", req(func(r *kmsg.OffsetCommitRequest) { r.MemberID = "other" })},
		"pin generation":         {"pin", req(func(r *kmsg.OffsetCommitRequest) { r.Generation++ })},
		"pin instance":           {"pin", req(func(r *kmsg.OffsetCommitRequest) { r.InstanceID = kmsg.StringPtr("other") })},
		"pin retention time":     {"pin", req(func(r *kmsg.OffsetCommitRequest) { r.RetentionTimeMillis = 1000 })},
		"live commit offset":     {"live commit", offsetUp},
		"live commit emptied":    {"live commit", emptied},
		"error-exit commit":      {"error-exit commit", offsetUp},
		"shutdown commit offset": {"shutdown commit", offsetUp},
		"shutdown commit empty":  {"shutdown commit", emptied},
	} {
		t.Run(name, func(t *testing.T) {
			handled, committed, _, err := runHooked(t, tc.path, tc.hook)
			if !errors.Is(err, errCommitAltered) {
				t.Errorf("Run = %v, want errCommitAltered", err)
			}
			if tc.path == "pin" && len(handled) != 0 {
				t.Errorf("handled %v behind an unconfirmed pin, want none", handled)
			}
			if len(committed) != 0 {
				t.Errorf("committed %v, want nothing", committed)
			}
		})
	}
}

// Metadata is the caller's to edit, even by writing through the pointer kgo
// aims at the request's member id.
func TestPreCommitMetadataKept(t *testing.T) {
	for name, hook := range map[string]preCommit{
		"replaced": func(r *kmsg.OffsetCommitRequest) error {
			r.Topics[0].Partitions[0].Metadata = kmsg.StringPtr("mine")
			return nil
		},
		"written through": func(r *kmsg.OffsetCommitRequest) error {
			*r.Topics[0].Partitions[0].Metadata = "mine"
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			handled, committed, sent, err := runHooked(t, "shutdown commit", hook)
			if len(sent) == 0 || slices.ContainsFunc(sent, func(m string) bool { return m != "mine" }) {
				t.Errorf("the broker got metadata %q, want only \"mine\"", sent)
			}
			if err != nil || !slices.Equal(handled, []int64{0, 1}) || committed[0] != 2 {
				t.Errorf("handled %v, committed %v, Run = %v, want [0 1], 2, nil", handled, committed, err)
			}
		})
	}
}

// One poll may return a partition in two chunks: the era still sees one poll,
// so its first one pins and a later one is judged for a gap against what the
// polls before it received.
func TestSplitPollOncePerPoll(t *testing.T) {
	log := &syncBuf{}
	g := newGated()
	w := engine(t, g, func(c *Config) {
		logTo(log)(c)
		c.ClientOpts = append(c.ClientOpts, kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd()))
	})
	assign(w, 0)
	split := func(logStart, from int64, a, b string) kgo.Fetches {
		return append(fetchAt(0, logStart, record(0, from, a)), fetchAt(0, logStart, record(0, from+1, b))...)
	}
	w.admit(split(0, 0, "a0", "a1"))
	w.mu.Lock()
	p := w.parts[topicPart{"t", 0}]
	pin, started := p.pin, len(g.log())
	w.mu.Unlock()
	if !pin || started != 0 {
		t.Errorf("after a split first poll pin = %v, %d handlers, want true, 0", pin, started)
	}
	// Offsets 2..4 are gone: the log now starts at 5.
	gap := split(5, 5, "b5", "b6")
	w.warnSkips(gap, nil)
	assertNoSkipWarn(t, log) // not admitted yet: nothing moved the cursor
	w.sealResets(gap)
	w.warnSkips(gap, nil)
	assertSkipWarned(t, log, "t", 0, 2, 5)

	// A fresh era is judged against the committed offset, once for both chunks.
	assign(w, 1)
	setCommitted(w, 1, 3)
	w.warnSkips(append(fetchAt(1, 5, record(1, 5, "c5")), fetchAt(1, 5, record(1, 6, "c6"))...), nil)
	if n := strings.Count(log.String(), skipWarn); n != 2 {
		t.Errorf("%d skip warnings, want 2: %q", n, log.String())
	}
}

// The hook's request is a copy down to the instance id: a write through the
// pointer fails the commit and leaves the client's own id alone.
func TestPreCommitInstanceIDCopied(t *testing.T) {
	req := kmsg.NewPtrOffsetCommitRequest()
	req.InstanceID = kmsg.StringPtr("mine")
	err := guardPreCommit(func(r *kmsg.OffsetCommitRequest) error { *r.InstanceID = "other"; return nil })(req)
	if !errors.Is(err, errCommitAltered) || *req.InstanceID != "mine" {
		t.Errorf("guard = %v, instance id %q, want errCommitAltered, \"mine\"", err, *req.InstanceID)
	}
}

// A hook that keeps its request cannot change what kgo re-sends after a
// coordinator error: kgo's retry backoff raises the kept offset between the two
// sends, and the pin still commits offset 0.
func TestPreCommitRetainedRequest(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	group := testenv.Group(t)
	var fetch fetchTracker
	fetch.install(c)
	var sends atomic.Int32
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if sends.Add(1) == 1 {
			return respond(r.(*kmsg.OffsetCommitRequest), map[int32]int16{0: kerr.NotCoordinator.Code}), nil, true
		}
		return nil, nil, false
	})
	var kept atomic.Pointer[kmsg.OffsetCommitRequest]
	var raised atomic.Bool
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ctx = kgo.PreCommitFnContext(ctx, func(r *kmsg.OffsetCommitRequest) error { kept.Store(r); return nil })
	failed := errors.New("failed")
	cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, MaxAttempts: 1, Logger: quietLogger(),
		Handler: func(context.Context, *kgo.Record) error { return failed },
		ClientOpts: []kgo.Opt{kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd()), kgo.RetryBackoffFn(func(int) time.Duration {
			if r := kept.Swap(nil); r != nil {
				r.Topics[0].Partitions[0].Offset++
				raised.Store(true)
			}
			return 20 * time.Millisecond
		})}}
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	eventually(t, "the first fetch", fetch.atLeast(0))
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("a")})
	err := <-done
	if !raised.Load() || sends.Load() < 2 {
		t.Fatalf("raised = %v after %d sends, want a kept request raised before a re-send", raised.Load(), sends.Load())
	}
	got := testenv.Committed(t, brokers, group, topic)
	if at, ok := got[0]; !ok || at != 0 || !errors.Is(err, failed) {
		t.Errorf("committed %v, Run = %v, want offset 0 and the handler's error", got, err)
	}
}

// A first record at the checkpoint, below the start a later chunk tells:
// nothing was skipped.
func TestSplitPollAtCheckpointSilent(t *testing.T) {
	log := &syncBuf{}
	w := engine(t, newGated(), logTo(log))
	assign(w, 0)
	setCommitted(w, 0, 5)
	w.admit(append(fetchAt(0, 2, record(0, 5, "v")), fetchAt(0, 6, record(0, 6, "v"))...))
	assertNoSkipWarn(t, log)
}

// The batch path keeps no era: two gaps between the chunks of one poll are
// still warned once, naming the first.
func TestSplitPollBatchGapWarned(t *testing.T) {
	log := &syncBuf{}
	w := engine(t, newGated(), logTo(log)) // nothing assigned: no era, as on the batch path
	polled := append(fetchAt(0, 0, record(0, 0, "v")), fetchAt(0, 5, record(0, 5, "v"))...)
	w.warnSkips(append(polled, fetchAt(0, 9, record(0, 9, "v"))...), nil)
	if n := strings.Count(log.String(), skipWarn); n != 1 {
		t.Fatalf("%d skip warnings, want 1: %q", n, log.String())
	}
	assertSkipWarned(t, log, "t", 0, 1, 9)
}

// Gaps between or before the chunks of one poll are warned once, against the
// earliest offset the partition was expected to resume at.
func TestSplitPollGapWarned(t *testing.T) {
	chunk := func(partition int32, logStart, offset int64) kgo.Fetches {
		return fetchAt(partition, logStart, record(partition, offset, "v"))
	}
	for name, tc := range map[string]struct {
		committed       int64 // of partition 0's fresh era; 0 is none
		polls           []kgo.Fetches
		expected, start int64
	}{
		"between chunks of a first poll": {
			polls:    []kgo.Fetches{append(append(chunk(0, 0, 0), chunk(0, 0, 1)...), chunk(0, 5, 5)...), chunk(0, 5, 6)},
			expected: 2, start: 5,
		},
		"between chunks of a later poll": {
			polls:    []kgo.Fetches{chunk(0, 1, 1), append(chunk(0, 1, 2), chunk(0, 9, 9)...), chunk(0, 9, 10)},
			expected: 3, start: 9,
		},
		// Offsets 3 and 4 are gone, which only the second chunk's start tells.
		"chunks with unequal log starts": {
			committed: 3,
			polls:     []kgo.Fetches{append(chunk(0, 2, 5), chunk(0, 6, 6)...)},
			expected:  3, start: 6,
		},
		"two gaps in a fresh era": {
			committed: 1,
			polls:     []kgo.Fetches{append(chunk(0, 3, 3), chunk(0, 7, 7)...)},
			expected:  1, start: 7,
		},
		"two gaps after an earlier poll": {
			polls:    []kgo.Fetches{chunk(0, 0, 0), append(chunk(0, 3, 3), chunk(0, 7, 7)...)},
			expected: 1, start: 7,
		},
		"no gap before the first chunk of a fresh era": {
			committed: 3,
			polls:     []kgo.Fetches{append(chunk(0, 3, 3), chunk(0, 7, 7)...)},
			expected:  4, start: 7,
		},
	} {
		t.Run(name, func(t *testing.T) {
			log := &syncBuf{}
			w := engine(t, newGated(), logTo(log))
			assign(w, 0)
			setCommitted(w, 0, tc.committed)
			for _, f := range tc.polls {
				w.admit(f)
			}
			if n := strings.Count(log.String(), skipWarn); n != 1 {
				t.Fatalf("%d skip warnings, want 1: %q", n, log.String())
			}
			assertSkipWarned(t, log, "t", 0, tc.expected, tc.start)
		})
	}
}
