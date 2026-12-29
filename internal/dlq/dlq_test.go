package dlq

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

func TestHeaders(t *testing.T) {
	src := &kgo.Record{Topic: "orders", Partition: 3, Offset: 42, Timestamp: time.Unix(1700000000, 123_000_000), Headers: []kgo.RecordHeader{{Key: "h1", Value: []byte("v1")}}}
	got := Headers(src, "orders-group", 4, errors.New("kaboom"))

	// The exact list and order, frozen (docs/CONTRACT.md, guarantee 7): the
	// source's headers, then the seven, newest two last.
	wantKeys := []string{"h1", HeaderSourceTopic, HeaderSourcePartition, HeaderSourceOffset, HeaderError, HeaderAttempts, HeaderSourceTimestamp, HeaderGroup}
	if len(got) != len(wantKeys) {
		t.Fatalf("got %d headers, want %d: %v", len(got), len(wantKeys), got)
	}
	for i, h := range got {
		if h.Key != wantKeys[i] {
			t.Errorf("header %d = %s, want %s", i, h.Key, wantKeys[i])
		}
	}
	want := map[string]string{
		"h1": "v1", HeaderSourceTopic: "orders", HeaderSourcePartition: "3",
		HeaderSourceOffset: "42", HeaderError: "kaboom", HeaderAttempts: "4",
		HeaderSourceTimestamp: "1700000000123", HeaderGroup: "orders-group",
	}
	for _, h := range got {
		if want[h.Key] != string(h.Value) {
			t.Errorf("header %s = %q, want %q", h.Key, h.Value, want[h.Key])
		}
	}
	if len(src.Headers) != 1 {
		t.Errorf("src headers were modified: %v", src.Headers)
	}
	// The error is the fourth header from the end: attempts, timestamp and group follow it.
	if hs := Headers(src, "g", 1, nil); string(hs[len(hs)-4].Value) != "" {
		t.Errorf("nil error must give an empty %s, got %q", HeaderError, hs[len(hs)-4].Value)
	}
	// "é" is 2 bytes, so an odd cut point would split a rune.
	for _, unit := range []string{"x", "é"} {
		msg := strings.Repeat(unit, 1<<20)
		hs := Headers(&kgo.Record{Topic: "t"}, "g", 1, errors.New(msg))
		got := string(hs[len(hs)-4].Value)
		if len(got) > maxErrorBytes || !strings.HasSuffix(got, truncMarker) || !strings.HasPrefix(got, unit) || !utf8.ValidString(got) {
			t.Errorf("1 MiB of %q: header is %d bytes, suffix ok %v, valid UTF-8 %v; want <= %d bytes, marker, valid UTF-8",
				unit, len(got), strings.HasSuffix(got, truncMarker), utf8.ValidString(got), maxErrorBytes)
		}
	}
	if hs := Headers(&kgo.Record{}, "g", 1, errors.New("short")); string(hs[len(hs)-4].Value) != "short" {
		t.Errorf("short error was altered: %q", hs[len(hs)-4].Value)
	} else if got := string(hs[len(hs)-2].Value); got != "-1" {
		t.Errorf("%s of a source without a timestamp = %q, want -1", HeaderSourceTimestamp, got)
	}
}

func TestDecodeRoundTrip(t *testing.T) {
	src := &kgo.Record{Topic: "orders", Partition: 3, Offset: 42}
	e := decode(&kgo.Record{Headers: Headers(src, "g", 2, errors.New("kaboom"))})
	if e.SourceTopic != "orders" || e.SourcePartition != 3 || e.SourceOffset != 42 || e.Attempts != 2 || e.Err != "kaboom" {
		t.Errorf("decode = %+v", e)
	}
	// A source header using our name must not shadow the real one (ours come last).
	src.Headers = []kgo.RecordHeader{{Key: HeaderSourceTopic, Value: []byte("liar")}}
	if e := decode(&kgo.Record{Headers: Headers(src, "g", 1, nil)}); e.SourceTopic != "orders" {
		t.Errorf("source topic = %q, want orders", e.SourceTopic)
	}
	// Out-of-range or non-numeric values decode to zero, not to a saturated maximum.
	bad := &kgo.Record{Headers: []kgo.RecordHeader{
		{Key: HeaderSourcePartition, Value: []byte("99999999999")},
		{Key: HeaderSourceOffset, Value: []byte("99999999999999999999")},
		{Key: HeaderAttempts, Value: []byte("99999999999999999999")},
	}}
	if e := decode(bad); e.SourcePartition != 0 || e.SourceOffset != 0 || e.Attempts != 0 {
		t.Errorf("decode of out-of-range headers = partition %d, offset %d, attempts %d, want all 0", e.SourcePartition, e.SourceOffset, e.Attempts)
	}
}

func newClient(t *testing.T, brokers []string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func TestList(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 2)
	cl := newClient(t, brokers)

	ctx, cancel := testCtx(t)
	defer cancel()
	collect := func(topic string) ([]Entry, error) {
		var es []Entry
		err := List(ctx, cl, topic, func(e Entry) error { es = append(es, e); return nil })
		return es, err
	}
	if got, err := collect(topic); err != nil || len(got) != 0 {
		t.Fatalf("empty topic: %v, %v", got, err)
	}

	var rs []*kgo.Record
	for p := int32(0); p < 2; p++ {
		for i := range 3 {
			src := &kgo.Record{Topic: "src", Partition: p + 5, Offset: int64(i)}
			rs = append(rs, &kgo.Record{
				Topic: topic, Partition: p, Key: []byte("k"), Value: fmt.Appendf(nil, "v-%d-%d", p, i),
				Headers: Headers(src, "g", i+1, fmt.Errorf("err %d", i)),
			})
		}
	}
	testenv.Produce(t, brokers, rs...)

	got, err := collect(topic)
	if err != nil {
		t.Fatal(err)
	}
	// Partitions interleave as they arrive; offsets within one are in order.
	last := map[int32]int64{0: -1, 1: -1}
	for _, e := range got {
		if e.Record.Offset != last[e.Record.Partition]+1 {
			t.Errorf("partition %d: offset %d after %d, want in order", e.Record.Partition, e.Record.Offset, last[e.Record.Partition])
		}
		last[e.Record.Partition] = e.Record.Offset
	}
	slices.SortFunc(got, func(a, b Entry) int {
		return cmp.Or(cmp.Compare(a.Record.Partition, b.Record.Partition), cmp.Compare(a.Record.Offset, b.Record.Offset))
	})
	if len(got) != 6 {
		t.Fatalf("List returned %d entries, want 6", len(got))
	}
	for i, e := range got {
		p, n := int32(i/3), i%3
		if e.Record.Partition != p || e.Record.Offset != int64(n) {
			t.Errorf("entry %d is %d/%d, want sorted by partition then offset", i, e.Record.Partition, e.Record.Offset)
		}
		if e.SourceTopic != "src" || e.SourcePartition != p+5 || e.SourceOffset != int64(n) || e.Attempts != n+1 || e.Err != fmt.Sprintf("err %d", n) {
			t.Errorf("entry %d decoded as %+v", i, e)
		}
	}

	// read removes its partitions again, so the client can be reused.
	again, err := collect(topic)
	if err != nil || len(again) != len(got) {
		t.Errorf("second List = %d entries, %v", len(again), err)
	}

	// fn runs as records arrive: its error stops List after the first entry.
	stop, calls := errors.New("stop"), 0
	if err := List(ctx, cl, topic, func(Entry) error { calls++; return stop }); !errors.Is(err, stop) || calls != 1 {
		t.Errorf("List with a failing fn = %v after %d calls, want the fn error after 1", err, calls)
	}

	if _, err := collect(topic + ".missing"); err == nil {
		t.Error("List of a missing topic returned nil")
	}
}

func TestReplayOneRejectsBadOffsets(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	cl := newClient(t, brokers)
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("no offsetkeeper headers")})

	ctx, cancel := testCtx(t)
	defer cancel()
	for name, c := range map[string]struct {
		p int32
		o int64
	}{"past end": {0, 1}, "negative": {0, -1}, "no partition": {7, 0}, "no source header": {0, 0}} {
		if err := ReplayOne(ctx, cl, topic, c.p, c.o); err == nil {
			t.Errorf("%s: ReplayOne returned nil", name)
		}
	}
}

func testCtx(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(t.Context(), 30*time.Second)
}

// Err0 sees only partition 0 of the first topic; an error on a wanted partition
// further in must still stop read, while errors that are not ours must not.
func TestFetchErr(t *testing.T) {
	boom := errors.New("boom")
	fs := func(es ...kgo.FetchError) kgo.Fetches {
		var f kgo.Fetch
		byTopic := map[string][]kgo.FetchPartition{}
		for _, e := range es {
			byTopic[e.Topic] = append(byTopic[e.Topic], kgo.FetchPartition{Partition: e.Partition, Err: e.Err})
		}
		for topic, ps := range byTopic {
			f.Topics = append(f.Topics, kgo.FetchTopic{Topic: topic, Partitions: ps})
		}
		return kgo.Fetches{f}
	}
	want := map[int32]kgo.Offset{0: {}, 1: {}}

	if err := fetchErr(fs(kgo.FetchError{Topic: "t", Partition: 0}, kgo.FetchError{Topic: "t", Partition: 1, Err: boom}), "t", want); !errors.Is(err, boom) {
		t.Errorf("error on partition 1 (Err0 is nil here): got %v", err)
	}
	if err := fetchErr(kgo.NewErrFetch(boom), "t", want); !errors.Is(err, boom) {
		t.Errorf("fetch-wide error: got %v", err)
	}
	if err := fetchErr(fs(kgo.FetchError{Topic: "t", Partition: 5, Err: boom}, kgo.FetchError{Topic: "other", Partition: 0, Err: boom}), "t", want); err != nil {
		t.Errorf("errors on unwanted partitions/topics must be ignored: got %v", err)
	}
}

// ReplayAll must not move its group's offset past a record whose produce failed.
func TestReplayAllFailedProduceDoesNotCommit(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	src := &kgo.Record{Topic: topic + ".gone", Partition: 0, Offset: 0} // never created
	testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("x"), Headers: Headers(src, "g", 3, errors.New("kaboom"))})
	// Fail fast on the missing topic instead of retrying until ctx ends.
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.UnknownTopicRetries(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)

	ctx, cancel := testCtx(t)
	defer cancel()
	n, err := ReplayAll(ctx, cl, topic)
	if err == nil || n != 0 {
		t.Fatalf("ReplayAll = %d, %v; want 0 and an error", n, err)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+topic, topic); len(got) != 0 {
		t.Errorf("replay group committed %v though the produce failed", got)
	}
}

// TestReplayAllConflictingCheckpointReply proves a checkpoint commit reply
// that conflicts for one partition — an error and a success in either order —
// stops the replay with an error: kadm's reply map keeps only the last result
// per partition, so an error before a success would otherwise pass as the
// checkpoint. Two records prove the stop: the replay must end at the record
// whose commit conflicted, not replay the second. The conflict is judged on
// the reply the commit finally returns; a coordinator migration the client
// retries internally never reaches replay as one. The record was published
// before the replay stopped on the conflicting reply, so the count says 1;
// whether the next run repeats it depends on the offset the broker saved.
// Needs fault injection, so kfake only.
func TestReplayAllConflictingCheckpointReply(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("injects a conflicting OffsetCommit reply with kfake's ControlKey; a real broker cannot be told to fail")
	}
	for _, tc := range []struct {
		name  string
		codes []int16
	}{
		// GROUP_AUTHORIZATION_FAILED: not a coordinator code the client
		// retries internally, so the reply reaches the verdict as injected.
		{"error then success", []int16{kerr.GroupAuthorizationFailed.Code, 0}},
		{"success then error", []int16{0, kerr.GroupAuthorizationFailed.Code}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testenv.Kfake(t)
			brokers := cluster.ListenAddrs()
			dlqTopic := testenv.Topic(t, brokers, 1)
			srcTopic := testenv.Topic(t, brokers, 1)
			// Two records: a conflict that passed unnoticed would replay
			// both; the run must stop at the first conflicting commit.
			for i := range 2 {
				testenv.Produce(t, brokers, &kgo.Record{
					Topic: dlqTopic, Partition: 0,
					Headers: Headers(&kgo.Record{Topic: srcTopic, Partition: 0, Offset: int64(i)}, "g", 1, errors.New("kaboom")),
				})
			}
			cluster.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
				for _, rt := range req.(*kmsg.OffsetCommitRequest).Topics {
					out := kmsg.NewOffsetCommitResponseTopic()
					out.Topic, out.TopicID = rt.Topic, rt.TopicID // v10 names a topic by id only
					for _, code := range tc.codes {
						op := kmsg.NewOffsetCommitResponseTopicPartition()
						op.Partition = rt.Partitions[0].Partition
						op.ErrorCode = code
						out.Partitions = append(out.Partitions, op)
					}
					resp.Topics = append(resp.Topics, out)
				}
				return resp, nil, true
			})
			// The default partitioner: replay() re-produces without a partition.
			cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.DisableClientMetrics())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(cl.Close)

			ctx, cancel := testCtx(t)
			defer cancel()
			n, err := ReplayAll(ctx, cl, dlqTopic)
			if err == nil {
				t.Fatalf("ReplayAll = %d, nil; want an error for a conflicting reply %v", n, tc.codes)
			}
			if !errors.Is(err, kerr.GroupAuthorizationFailed) {
				t.Errorf("ReplayAll err = %v, want it to wrap the injected %v", err, kerr.GroupAuthorizationFailed)
			}
			if n != 1 {
				t.Errorf("ReplayAll = %d record(s), want 1: the replay must stop at the record whose commit conflicted, not replay the second", n)
			}
		})
	}
}

// TestCheckReplayRanges covers the refusal a bulk replay makes before it
// publishes anything: the preview's own classification decides. Past-end and
// inconsistent ranges are refused, naming the topic and the partition; unset,
// resume, equal-end and retention-past ranges pass.
func TestCheckReplayRanges(t *testing.T) {
	cases := []struct {
		name string
		rr   replayRanges
		want string // substring the error must contain; empty passes
	}{
		{
			name: "no checkpoint",
			rr:   replayRanges{start: map[int32]int64{0: 0}, end: map[int32]int64{0: 3}, from: map[int32]int64{0: 0}},
		},
		{
			name: "checkpoint within the range",
			rr:   replayRanges{start: map[int32]int64{0: 0}, end: map[int32]int64{0: 6}, saved: map[int32]int64{0: 3}, from: map[int32]int64{0: 3}},
		},
		{
			// A checkpoint at End is caught up, not an anomaly.
			name: "checkpoint at the end",
			rr:   replayRanges{start: map[int32]int64{0: 0}, end: map[int32]int64{0: 3}, saved: map[int32]int64{0: 3}, from: map[int32]int64{0: 3}},
		},
		{
			// Retention moved the start past the checkpoint: the run proceeds
			// with the retention warning and starts at Start.
			name: "retention past the checkpoint",
			rr:   replayRanges{start: map[int32]int64{0: 4}, end: map[int32]int64{0: 6}, saved: map[int32]int64{0: 2}, from: map[int32]int64{0: 4}},
		},
		{
			name: "checkpoint past the end",
			rr:   replayRanges{start: map[int32]int64{0: 0}, end: map[int32]int64{0: 3}, saved: map[int32]int64{0: 9}, from: map[int32]int64{0: 9}},
			want: "partition 0: replay checkpoint 9 is past the log end 3",
		},
		{
			name: "checkpoint for a partition the bounds do not know",
			rr: replayRanges{
				start: map[int32]int64{0: 0}, end: map[int32]int64{0: 2},
				saved: map[int32]int64{0: 1, 1: 5}, from: map[int32]int64{0: 1},
			},
			want: "partition 1: the replay range is inconsistent",
		},
		{
			name: "end below start",
			rr:   replayRanges{start: map[int32]int64{0: 5}, end: map[int32]int64{0: 3}, from: map[int32]int64{0: 5}},
			want: "partition 0: the replay range is inconsistent",
		},
		{
			// The first anomaly in partition order is the one named.
			name: "first anomaly in partition order",
			rr: replayRanges{
				start: map[int32]int64{0: 0, 2: 0}, end: map[int32]int64{0: 1, 2: 1},
				saved: map[int32]int64{0: 4, 2: 5}, from: map[int32]int64{0: 4, 2: 5},
			},
			want: "partition 0: replay checkpoint 4 is past the log end 1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkReplayRanges(tc.rr, "dlq")
			switch {
			case tc.want == "" && err != nil:
				t.Errorf("checkReplayRanges(%+v) = %v, want nil", tc.rr, err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Errorf("checkReplayRanges(%+v) = %v, want an error containing %q", tc.rr, err, tc.want)
			}
		})
	}
}
