package offsetkeeper

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// A record deleted before it was handled is warned about: the member expected
// the next record at the offset it last received, or at the group's committed
// offset, but the log starts above that, so the records between are gone. A
// compaction gap, a first start and a normal resume are not losses and must
// not warn.

const skipWarn = "records deleted before handled"

// deleteTo advances the log's start offset to offset, as retention would.
func deleteTo(t *testing.T, brokers []string, topic string, offset int64) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("kgo client: %v", err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rs, err := kadm.NewClient(cl).DeleteRecords(ctx, kadm.Offsets{topic: {0: {At: offset}}})
	if err != nil {
		t.Fatalf("delete records to %d: %v", offset, err)
	}
	if e := rs[topic][0].Err; e != nil {
		t.Fatalf("delete records to %d: %v", offset, e)
	}
}

// skipHandler records the offsets it handled and can hold one offset until
// unblocked, standing for a slow handler.
type skipHandler struct {
	mu      sync.Mutex
	seen    []int64
	block   int64         // the offset to hold; -1 never holds
	blocked chan struct{} // cap 1: signaled once when the held offset starts
	release chan struct{}
}

func newSkipHandler(block int64) *skipHandler {
	return &skipHandler{block: block, blocked: make(chan struct{}, 1), release: make(chan struct{})}
}

func (h *skipHandler) handle(_ context.Context, r *kgo.Record) error {
	if r.Offset == h.block {
		select {
		case h.blocked <- struct{}{}:
		default:
		}
		<-h.release
	}
	h.mu.Lock()
	h.seen = append(h.seen, r.Offset)
	h.mu.Unlock()
	return nil
}

func (h *skipHandler) saw(offsets ...int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, o := range offsets {
		if !slices.Contains(h.seen, o) {
			return false
		}
	}
	return true
}

func (h *skipHandler) unblock() { close(h.release) }

func skipCfg(brokers []string, topic, group string, ordering Ordering, h Handler, log *syncBuf, mut func(*Config), opts ...kgo.Opt) Config {
	c := Config{
		Brokers: brokers, Topics: []string{topic}, Group: group, Ordering: ordering,
		Handler: h, Logger: slog.New(slog.NewTextHandler(log, nil)),
		ClientOpts: append(append([]kgo.Opt{}, testenv.GroupOpts()...), opts...),
	}
	if mut != nil {
		mut(&c)
	}
	return c
}

func assertSkipWarned(t *testing.T, log *syncBuf, topic string, partition int32, expected, start int64) {
	t.Helper()
	s := log.String()
	if !strings.Contains(s, skipWarn) {
		t.Fatalf("no skip warning in the log: %q", s)
	}
	for _, want := range []string{
		"level=WARN", "topic=" + topic, "partition=" + strconv.Itoa(int(partition)),
		"expected_offset=" + strconv.FormatInt(expected, 10), "start_offset=" + strconv.FormatInt(start, 10),
	} {
		if !strings.Contains(s, want) {
			t.Errorf("the skip warning does not contain %q: %q", want, s)
		}
	}
}

func assertNoSkipWarn(t *testing.T, log *syncBuf) {
	t.Helper()
	if s := log.String(); strings.Contains(s, skipWarn) {
		t.Errorf("a skip warning was logged, want none: %q", s)
	}
}

// A partition assigned with its committed offset below the log start: the
// records between were deleted while the member was down. Run resumes at the
// log start and warns once.
func TestSkipWhileDownWarns(t *testing.T) {
	for name, ordering := range map[string]Ordering{
		"by-partition":     ByPartition,
		"by-key-streaming": ByKey,
	} {
		t.Run(name, func(t *testing.T) {
			brokers := testenv.Brokers(t)
			topic := testenv.Topic(t, brokers, 1)
			group := testenv.Group(t)
			var log1, log2 syncBuf
			// Run one handles offsets 0..2 and commits them.
			testenv.Produce(t, brokers, records(topic, 3)...)
			h1 := newSkipHandler(-1)
			stop1 := run(t, skipCfg(brokers, topic, group, ordering, h1.handle, &log1, nil))
			testenv.Eventually(t, 30*time.Second, func() bool {
				return testenv.Committed(t, brokers, group, topic)[0] == 3
			}, "the first commit")
			if err := stop1(); err != nil {
				t.Fatalf("Run one: %v", err)
			}
			// While it is down: seven more records, then retention removes 3..5.
			testenv.Produce(t, brokers, records(topic, 7)...)
			deleteTo(t, brokers, topic, 6)
			// Run two resumes at the log start, past its committed offset 3.
			h2 := newSkipHandler(-1)
			stop2 := run(t, skipCfg(brokers, topic, group, ordering, h2.handle, &log2, nil))
			testenv.Eventually(t, 30*time.Second, func() bool { return h2.saw(6, 7, 8, 9) }, "Run two to handle the records above the log start")
			if err := stop2(); err != nil {
				t.Fatalf("Run two: %v", err)
			}
			assertNoSkipWarn(t, &log1)
			assertSkipWarned(t, &log2, topic, 0, 3, 6)
		})
	}
}

// A running member whose fetch position retention overtook: kgo resets to the
// log start without an ErrDataLoss, and Run warns once. MaxConcurrentFetches
// issues a fetch only from a poll, so the position stays where the test
// leaves it: a held handler stops the batch path's polls, and a full window's
// pause keeps the streaming path's partition fetchless while it produces.
func TestSkipWhileRunningWarns(t *testing.T) {
	for name, streaming := range map[string]bool{"by-partition": false, "by-key-streaming": true} {
		t.Run(name, func(t *testing.T) {
			brokers := testenv.Brokers(t)
			topic := testenv.Topic(t, brokers, 1)
			group := testenv.Group(t)
			var log syncBuf
			testenv.Produce(t, brokers, records(topic, 10)...)
			h := newSkipHandler(0) // holds offset 0; the poll loop waits on it
			ordering, mut := ByPartition, func(*Config) {}
			// A fetch is only issued from a poll: a held handler (batch path)
			// or a full window's pause (streaming path) then keeps the fetch
			// position where the test leaves it.
			opts := []kgo.Opt{kgo.MaxConcurrentFetches(0)}
			if streaming {
				ordering = ByKey
				// A full window pauses the fetch, so no fetch is in flight
				// while the test produces below.
				mut = func(c *Config) { c.PartitionWindow = 1 }
			}
			stop := run(t, skipCfg(brokers, topic, group, ordering, h.handle, &log, mut, opts...))
			<-h.blocked // offset 0 fetched and held; kgo's position is 10, the end
			// Produced while no fetch is in flight: the position stays at 10.
			testenv.Produce(t, brokers, records(topic, 10)...)
			deleteTo(t, brokers, topic, 15) // retention overtook the position
			h.unblock()
			testenv.Eventually(t, 30*time.Second, func() bool { return h.saw(15, 16, 17, 18, 19) }, "Run to handle the records above the new log start")
			if err := stop(); err != nil {
				t.Fatalf("Run: %v", err)
			}
			assertSkipWarned(t, &log, topic, 0, 10, 15)
		})
	}
}

// A normal resume: the committed offset is within the log and the next record
// is the committed one. No warning.
func TestNoWarnNormalResume(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	group := testenv.Group(t)
	var log1, log2 syncBuf
	testenv.Produce(t, brokers, records(topic, 10)...)
	h1 := newSkipHandler(-1)
	stop1 := run(t, skipCfg(brokers, topic, group, ByPartition, h1.handle, &log1, nil))
	testenv.Eventually(t, 30*time.Second, func() bool { return h1.saw(0, 1, 2, 3, 4, 5, 6, 7, 8, 9) }, "Run one to handle every record")
	testenv.Eventually(t, 30*time.Second, func() bool {
		return testenv.Committed(t, brokers, group, topic)[0] == 10
	}, "the commit")
	if err := stop1(); err != nil {
		t.Fatalf("Run one: %v", err)
	}
	testenv.Produce(t, brokers, records(topic, 2)...) // offsets 10 and 11
	h2 := newSkipHandler(-1)
	stop2 := run(t, skipCfg(brokers, topic, group, ByPartition, h2.handle, &log2, nil))
	testenv.Eventually(t, 30*time.Second, func() bool { return h2.saw(10, 11) }, "Run two to handle the new records")
	if err := stop2(); err != nil {
		t.Fatalf("Run two: %v", err)
	}
	assertNoSkipWarn(t, &log1)
	assertNoSkipWarn(t, &log2)
}

// A first start on a topic whose start retention already moved: the group has
// no committed offset, so where it begins is the reset policy, not a loss.
func TestNoWarnFirstStart(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	testenv.Produce(t, brokers, records(topic, 10)...)
	deleteTo(t, brokers, topic, 5) // the log now starts at 5
	var log syncBuf
	h := newSkipHandler(-1)
	stop := run(t, skipCfg(brokers, topic, testenv.Group(t), ByPartition, h.handle, &log, nil))
	testenv.Eventually(t, 30*time.Second, func() bool { return h.saw(5, 6, 7, 8, 9) }, "Run to handle the records from the log start")
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	assertNoSkipWarn(t, &log)
}

// A compaction gap: superseded records are gone but the log start does not
// move, so the gap is within the log and is not a loss. No warning. Needs a
// faster cleaner than the default hour, so kfake only.
func TestNoWarnCompactedGap(t *testing.T) {
	cluster := kfakeOnly(t, kfake.BrokerConfigs(map[string]string{"log.cleaner.backoff.ms": "1"}))
	brokers := cluster.ListenAddrs()
	topic := compactedTopic(t, brokers)
	group := testenv.Group(t)
	var log1, log2 syncBuf
	// Offset 0, in a batch of its own, is committed by Run one.
	produceOne(t, brokers, topic, "same", "v0")
	h1 := newSkipHandler(-1)
	stop1 := run(t, skipCfg(brokers, topic, group, ByPartition, h1.handle, &log1, nil))
	testenv.Eventually(t, 30*time.Second, func() bool {
		return testenv.Committed(t, brokers, group, topic)[0] == 1
	}, "the first commit")
	if err := stop1(); err != nil {
		t.Fatalf("Run one: %v", err)
	}
	// Offsets 1..9 supersede it. The cleaner removes the superseded records
	// below the last cleanable one, so offsets 0..7 go and the log start does
	// not move: 8 and 9 survive, with a gap below them.
	produceAll(t, brokers, topic, 9)
	waitCompacted(t, brokers, topic)
	h2 := newSkipHandler(-1)
	stop2 := run(t, skipCfg(brokers, topic, group, ByPartition, h2.handle, &log2, nil))
	testenv.Eventually(t, 30*time.Second, func() bool { return h2.saw(8) }, "Run two to handle the record above the compaction gap")
	if err := stop2(); err != nil {
		t.Fatalf("Run two: %v", err)
	}
	assertNoSkipWarn(t, &log1)
	assertNoSkipWarn(t, &log2)
}

// The check itself, on the streaming admit path: a gap below the log start is
// a loss, a gap within it is compaction, and a partition's first records have
// no expectation until the group committed one.
func TestWarnSkipsGap(t *testing.T) {
	for name, tc := range map[string]struct {
		logStart int64
		feed     func(w *worker)
		want     bool
	}{
		"gap below the log start": {logStart: 3, want: true, feed: func(w *worker) {
			feed(w, 0, 0, "a0")
			w.admit(fetchAt(0, 3, record(0, 5, "b5")))
		}},
		"gap within the log": {logStart: 0, want: false, feed: func(w *worker) {
			feed(w, 0, 0, "a0")
			w.admit(fetchAt(0, 0, record(0, 5, "b5")))
		}},
		"first records, no commit": {logStart: 3, want: false, feed: func(w *worker) {
			w.admit(fetchAt(0, 3, record(0, 5, "b5")))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			var log syncBuf
			w := engine(t, newGated(), func(c *Config) { c.Logger = slog.New(slog.NewTextHandler(&log, nil)) })
			assign(w, 0)
			tc.feed(w)
			if got := strings.Contains(log.String(), skipWarn); got != tc.want {
				t.Errorf("skip warning logged = %v, want %v: %q", got, tc.want, log.String())
			}
		})
	}
}

// fetchAt is fetchOf with the partition's log start offset set, as a broker
// reports it in a Fetch v4 or above response.
func fetchAt(partition int32, logStart int64, rs ...*kgo.Record) kgo.Fetches {
	f := fetchOf(partition, rs)
	f[0].Topics[0].Partitions[0].LogStartOffset = logStart
	return f
}

// produceOne produces one record, so it lands in a batch of its own.
func produceOne(t *testing.T, brokers []string, topic, key, value string) {
	t.Helper()
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte(value)})
}

// produceAll produces n records of one key from one producer, each in a batch
// of its own, so compaction supersedes all but the last cleanable one.
func produceAll(t *testing.T, brokers []string, topic string, n int) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatalf("kgo client: %v", err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range n {
		r := &kgo.Record{Topic: topic, Key: []byte("same"), Value: []byte("v" + strconv.Itoa(i+1))}
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}
}

// compactedTopic creates a topic whose cleanup policy is compact.
func compactedTopic(t *testing.T, brokers []string) string {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("kgo client: %v", err)
	}
	t.Cleanup(cl.Close)
	topic := fmt.Sprintf("ok-compacted-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := kadm.NewClient(cl).CreateTopic(ctx, 1, -1, map[string]*string{"cleanup.policy": kadm.StringPtr("compact")}, topic)
	if err != nil {
		t.Fatalf("create compacted topic: %v", err)
	}
	if resp.Err != nil {
		t.Fatalf("create compacted topic: %v", resp.Err)
	}
	testenv.AwaitPartitions(t, brokers, topic, 1)
	return topic
}

// waitCompacted polls a fresh consumer from the start until the superseded
// records below the last cleanable one are gone: the lowest surviving offset
// is 8. The log start does not move, so the gap is within the log.
func waitCompacted(t *testing.T, brokers []string, topic string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		cl, err := kgo.NewClient(
			kgo.SeedBrokers(brokers...),
			kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.FetchMaxWait(50*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("kgo client: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		fs := cl.PollFetches(ctx)
		cancel()
		cl.Close()
		low, any := int64(-1), false
		fs.EachRecord(func(r *kgo.Record) {
			any = true
			if low < 0 || r.Offset < low {
				low = r.Offset
			}
		})
		if any && low == 8 {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatal("compaction did not remove the superseded records")
		}
	}
}
