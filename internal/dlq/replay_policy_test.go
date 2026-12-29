package dlq

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// deadRecord builds the DLQ record dead-lettering value on src: the record the
// DLQ topic holds, routed back to src.
func deadRecord(dlqTopic, src string, value string) *kgo.Record {
	r := &kgo.Record{Topic: src, Value: []byte(value)}
	return &kgo.Record{Topic: dlqTopic, Value: r.Value, Headers: Headers(r, "g", 1, errors.New("boom"))}
}

// TestReplayAllSkipMissingRoute proves a bulk replay stops at a record with no
// offsetkeeper.source.topic header as before, and that with SkipMissingRoute
// set it skips and reports that record instead, moves the checkpoint past it
// and replays the rest.
func TestReplayAllSkipMissingRoute(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	srcTopic := testenv.Topic(t, brokers, 1)
	cl := newClient(t, brokers)

	foreign := &kgo.Record{Topic: dlqTopic, Value: []byte("foreign"), Headers: []kgo.RecordHeader{{Key: "x-tok", Value: []byte("1")}}}
	testenv.Produce(t, brokers, deadRecord(dlqTopic, srcTopic, "a"), foreign, deadRecord(dlqTopic, srcTopic, "b"))

	// Without the option the behaviour is unchanged: the run stops at the
	// foreign record and the checkpoint stays before it.
	ctx, cancel := testCtx(t)
	n, err := ReplayAllOpts(ctx, cl, dlqTopic, ReplayOpts{})
	cancel()
	if err == nil {
		t.Fatalf("ReplayAllOpts() = %d, nil; want an error at the foreign record", n)
	}
	if n != 1 {
		t.Errorf("ReplayAllOpts() replayed %d, want 1 (the record before the foreign one)", n)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic); got[0] != 1 {
		t.Errorf("committed = %v, want {0: 1}: the checkpoint must not move past the foreign record", got)
	}

	// With the option the foreign record is skipped and reported, the
	// checkpoint moves past it, and the run finishes.
	ctx, cancel = testCtx(t)
	var skipped []Entry
	n, err = ReplayAllOpts(ctx, cl, dlqTopic, ReplayOpts{SkipMissingRoute: func(e Entry) { skipped = append(skipped, e) }})
	cancel()
	if err != nil {
		t.Fatalf("ReplayAllOpts(SkipMissingRoute) = %d, %v; want nil", n, err)
	}
	if n != 1 {
		t.Errorf("ReplayAllOpts(SkipMissingRoute) replayed %d, want 1: only b, the run resumed at the foreign record", n)
	}
	if len(skipped) != 1 {
		t.Fatalf("skipped %d record(s), want 1: %v", len(skipped), skipped)
	}
	if got := skipped[0].Record.Offset; got != 1 {
		t.Errorf("skipped record offset = %d, want 1 (the foreign record)", got)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic); got[0] != 3 {
		t.Errorf("committed = %v, want {0: 3}: the checkpoint must move past the skipped record", got)
	}
	var vals []string
	for _, r := range testenv.Records(t, brokers, srcTopic) {
		vals = append(vals, string(r.Value))
	}
	if want := []string{"a", "b"}; !slices.Equal(vals, want) {
		t.Errorf("source records = %v, want %v: the skipped record must not be published", vals, want)
	}

	// A skipped record at the end of the queue still moves the checkpoint:
	// nothing follows to commit past it.
	testenv.Produce(t, brokers, &kgo.Record{Topic: dlqTopic, Value: []byte("foreign2")})
	ctx, cancel = testCtx(t)
	skipped = nil
	n, err = ReplayAllOpts(ctx, cl, dlqTopic, ReplayOpts{SkipMissingRoute: func(e Entry) { skipped = append(skipped, e) }})
	cancel()
	if err != nil || n != 0 || len(skipped) != 1 {
		t.Fatalf("ReplayAllOpts(SkipMissingRoute) trailing = %d, %v, %d skipped; want 0, nil, 1", n, err, len(skipped))
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic); got[0] != 4 {
		t.Errorf("committed = %v, want {0: 4}: the checkpoint must move past a trailing skipped record", got)
	}
}

// TestReplayAllSkipIsNotPaced proves Rate spaces publishes only: records the
// run skips publish nothing, so they wait for nothing.
func TestReplayAllSkipIsNotPaced(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	srcTopic := testenv.Topic(t, brokers, 1)
	const foreign = 20
	recs := []*kgo.Record{deadRecord(dlqTopic, srcTopic, "a")}
	for range foreign {
		recs = append(recs, &kgo.Record{Topic: dlqTopic, Value: []byte("foreign")})
	}
	testenv.Produce(t, brokers, recs...)

	// Pacing the skips at 1 per second would take 20s.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	skipped := 0
	n, err := ReplayAllOpts(ctx, newClient(t, brokers), dlqTopic, ReplayOpts{Rate: 1, SkipMissingRoute: func(Entry) { skipped++ }})
	if err != nil || n != 1 || skipped != foreign {
		t.Fatalf("ReplayAllOpts(Rate: 1, SkipMissingRoute) = %d, %v with %d skipped; want 1, nil, %d: a skip must not wait for the rate", n, err, skipped, foreign)
	}
}

// TestReplayAllAllowTopics proves a replay with AllowTopics stops before
// publishing a record whose route names a topic outside the list, with and
// without SkipMissingRoute, and that the single replay honours it too. Without
// the option the behaviour is unchanged.
func TestReplayAllAllowTopics(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	victim := testenv.Topic(t, brokers, 1)
	cl := newClient(t, brokers)

	forged := &kgo.Record{
		Topic: dlqTopic, Value: []byte("forged"),
		Headers: []kgo.RecordHeader{{Key: HeaderSourceTopic, Value: []byte(victim)}},
	}
	foreign := &kgo.Record{Topic: dlqTopic, Value: []byte("foreign")}
	testenv.Produce(t, brokers, deadRecord(dlqTopic, dest, "a"), foreign, forged, deadRecord(dlqTopic, dest, "b"))

	// Without the option the behaviour is unchanged: the forged record is
	// replayed into the topic it names.
	ctx, cancel := testCtx(t)
	if err := ReplayOne(ctx, cl, dlqTopic, 0, 2); err != nil {
		t.Fatalf("ReplayOne() = %v; want nil", err)
	}
	cancel()
	if got := testenv.End(t, brokers, victim); got[0] != 1 {
		t.Fatalf("victim end = %v, want {0: 1}: without the option the forged record replays", got)
	}

	// With the option the forged record stops the replay before it is
	// published, even with the skip option set: the foreign record before it
	// is skipped, the forged record ends the run, and the record after it is
	// not reached.
	ctx, cancel = testCtx(t)
	var skipped []Entry
	n, err := ReplayAllOpts(ctx, cl, dlqTopic, ReplayOpts{
		AllowTopics:      []string{dest},
		SkipMissingRoute: func(e Entry) { skipped = append(skipped, e) },
	})
	cancel()
	if err == nil {
		t.Fatalf("ReplayAllOpts(AllowTopics) = %d, nil; want an error at the forged record", n)
	}
	if len(skipped) != 1 {
		t.Errorf("skipped %d record(s), want 1 (the foreign one)", len(skipped))
	}
	if got := testenv.End(t, brokers, victim); got[0] != 1 {
		t.Errorf("victim end = %v, want {0: 1}: the forged record must not be published again", got)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic); n != 1 || got[0] != 2 {
		t.Errorf("replayed %d, committed = %v; want 1, {0: 2}: past the skipped record, not past the refused one", n, got)
	}
	var vals []string
	for _, r := range testenv.Records(t, brokers, dest) {
		vals = append(vals, string(r.Value))
	}
	if want := []string{"a"}; !slices.Equal(vals, want) {
		t.Errorf("dest records = %v, want %v: the run must stop before the forged record and the one after it", vals, want)
	}

	// The single replay honours the option too.
	ctx, cancel = testCtx(t)
	err = ReplayOne(ctx, cl, dlqTopic, 0, 2, dest)
	cancel()
	if err == nil {
		t.Error("ReplayOne(allow=dest) = nil; want an error at the forged record")
	}
	if got := testenv.End(t, brokers, victim); got[0] != 1 {
		t.Errorf("victim end = %v, want {0: 1}: the single replay must not publish a disallowed destination", got)
	}
}

// TestStripReservedLastSet proves stripReserved removes only the last set of
// the offsetkeeper.* headers and every other offsetkeeper.* header, and keeps
// an earlier complete set (five, plus the reserved extras right behind them):
// a dead letter of a dead letter carries the route the next replay needs.
func TestStripReservedLastSet(t *testing.T) {
	h := func(k, v string) kgo.RecordHeader { return kgo.RecordHeader{Key: k, Value: []byte(v)} }
	set := func(topic string, off int64, err string) []kgo.RecordHeader {
		return []kgo.RecordHeader{
			h(HeaderSourceTopic, topic), h(HeaderSourcePartition, "0"),
			h(HeaderSourceOffset, strconv.FormatInt(off, 10)), h(HeaderError, err), h(HeaderAttempts, "1"),
		}
	}
	// The set as the current writer appends it: the five, then the two extras.
	newSet := func(topic string, off int64, err, ts, group string) []kgo.RecordHeader {
		return append(set(topic, off, err), h(HeaderSourceTimestamp, ts), h(HeaderGroup, group))
	}
	old5 := set("src", 7, "one")
	new7 := newSet("src", 7, "one", "1700000000123", "g")
	oldOuter := set("dlq1", 3, "two")
	newOuter := newSet("dlq1", 3, "two", "1700000000456", "g")
	cases := []struct {
		name string
		in   []kgo.RecordHeader
		want []string // "key=value" of the survivors, in order
	}{
		{
			name: "one set is stripped entirely, as before",
			in:   append([]kgo.RecordHeader{h("user", "1"), h("offsetkeeper.custom", "x")}, set("src", 7, "boom")...),
			want: []string{"user=1"},
		},
		{
			name: "a dead letter of a dead letter keeps the earlier set",
			in: append(
				append([]kgo.RecordHeader{h("user", "1"), h("offsetkeeper.custom", "x")}, set("src", 7, "one")...),
				append(set("dlq1", 3, "two"), h("offsetkeeper.custom", "y"))...),
			want: []string{"user=1", "offsetkeeper.source.topic=src", "offsetkeeper.source.partition=0", "offsetkeeper.source.offset=7", "offsetkeeper.error=one", "offsetkeeper.attempts=1"},
		},
		{
			name: "a producer's own reserved header is not an earlier set",
			in:   append([]kgo.RecordHeader{h(HeaderSourceTopic, "spoofed"), h("user", "1"), h(HeaderError, "mine")}, set("src", 7, "boom")...),
			want: []string{"user=1"},
		},
		{
			name: "a lone route after a set is the last set, so the set before it survives",
			in:   append(set("src", 7, "one"), h(HeaderSourceTopic, "dlq1")),
			want: []string{"offsetkeeper.source.topic=src", "offsetkeeper.source.partition=0", "offsetkeeper.source.offset=7", "offsetkeeper.error=one", "offsetkeeper.attempts=1"},
		},
		{
			name: "no offsetkeeper headers keep everything",
			in:   []kgo.RecordHeader{h("user", "1")},
			want: []string{"user=1"},
		},
		{
			name: "an old record of the five alone strips entirely",
			in:   append([]kgo.RecordHeader{h("user", "1")}, old5...),
			want: []string{"user=1"},
		},
		{
			name: "a new set strips entirely, extras included",
			in:   append([]kgo.RecordHeader{h("user", "1")}, new7...),
			want: []string{"user=1"},
		},
		{
			name: "chained old,old keeps the earlier five",
			in:   append(append([]kgo.RecordHeader{h("user", "1")}, old5...), oldOuter...),
			want: []string{"user=1", "offsetkeeper.source.topic=src", "offsetkeeper.source.partition=0", "offsetkeeper.source.offset=7", "offsetkeeper.error=one", "offsetkeeper.attempts=1"},
		},
		{
			name: "chained old,new keeps the earlier five",
			in:   append(append([]kgo.RecordHeader{h("user", "1")}, old5...), newOuter...),
			want: []string{"user=1", "offsetkeeper.source.topic=src", "offsetkeeper.source.partition=0", "offsetkeeper.source.offset=7", "offsetkeeper.error=one", "offsetkeeper.attempts=1"},
		},
		{
			name: "chained new,old keeps the earlier seven",
			in:   append(append([]kgo.RecordHeader{h("user", "1")}, new7...), oldOuter...),
			want: []string{"user=1", "offsetkeeper.source.topic=src", "offsetkeeper.source.partition=0", "offsetkeeper.source.offset=7", "offsetkeeper.error=one", "offsetkeeper.attempts=1", "offsetkeeper.source.timestamp=1700000000123", "offsetkeeper.group=g"},
		},
		{
			name: "chained new,new keeps the earlier seven",
			in:   append(append([]kgo.RecordHeader{h("user", "1")}, new7...), newOuter...),
			want: []string{"user=1", "offsetkeeper.source.topic=src", "offsetkeeper.source.partition=0", "offsetkeeper.source.offset=7", "offsetkeeper.error=one", "offsetkeeper.attempts=1", "offsetkeeper.source.timestamp=1700000000123", "offsetkeeper.group=g"},
		},
		{
			name: "chained, the earlier set keeps a header a later release appended",
			in:   append(append(new7[:7:7], h("offsetkeeper.later", "z")), newOuter...),
			want: []string{"offsetkeeper.source.topic=src", "offsetkeeper.source.partition=0", "offsetkeeper.source.offset=7", "offsetkeeper.error=one", "offsetkeeper.attempts=1", "offsetkeeper.source.timestamp=1700000000123", "offsetkeeper.group=g", "offsetkeeper.later=z"},
		},
		{
			name: "a reserved header behind the last set is stripped with it",
			in:   append(append([]kgo.RecordHeader{h("user", "1")}, new7...), h("offsetkeeper.custom", "y")),
			want: []string{"user=1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := stripReserved(tc.in)
			var gotStrs []string
			for _, hdr := range got {
				gotStrs = append(gotStrs, hdr.Key+"="+string(hdr.Value))
			}
			if !slices.Equal(gotStrs, tc.want) {
				t.Errorf("stripReserved(%v) = %v, want %v", tc.in, gotStrs, tc.want)
			}
		})
	}
	if got := stripReserved(nil); len(got) != 0 {
		t.Errorf("stripReserved(nil) = %v, want empty", got)
	}
}

// TestReplayChainedDLQStripsOnlyLastSet proves the chained-DLQ scenario end to
// end: replaying DLQ2 into DLQ1 keeps the header set DLQ1's own replay needs,
// and replaying DLQ1 into the source then strips it, leaving the original
// record's headers.
func TestReplayChainedDLQStripsOnlyLastSet(t *testing.T) {
	brokers := testenv.Brokers(t)
	src, d1, d2 := testenv.Topic(t, brokers, 1), testenv.Topic(t, brokers, 1), testenv.Topic(t, brokers, 1)
	cl := newClient(t, brokers)

	orig := &kgo.Record{Topic: src, Key: []byte("k"), Value: []byte("v"), Headers: []kgo.RecordHeader{{Key: "user", Value: []byte("1")}}}
	// What DLQ1 holds: orig dead-lettered once. What DLQ2 holds: that record
	// dead-lettered again, so it carries both sets.
	inner := &kgo.Record{Topic: d1, Key: orig.Key, Value: orig.Value, Headers: Headers(orig, "g", 1, errors.New("one"))}
	outer := &kgo.Record{Topic: d2, Key: inner.Key, Value: inner.Value, Headers: Headers(inner, "g", 2, errors.New("two"))}
	testenv.Produce(t, brokers, outer)

	ctx, cancel := testCtx(t)
	defer cancel()
	if _, err := ReplayAllOpts(ctx, cl, d2, ReplayOpts{}); err != nil {
		t.Fatalf("replay d2: %v", err)
	}
	d1Recs := testenv.Records(t, brokers, d1)
	if len(d1Recs) != 1 {
		t.Fatalf("d1 has %d record(s), want 1", len(d1Recs))
	}
	// DLQ1's record must carry the first set and not the second: decode
	// resolves the route to src, so the next hop can replay it.
	e := decode(d1Recs[0])
	if e.SourceTopic != src || e.SourceOffset != orig.Offset || e.Attempts != 1 || e.Err != "one" {
		t.Errorf("d1 record decoded = %+v, want the first header set (route %s, attempts 1, error one)", e, src)
	}
	if string(d1Recs[0].Value) != "v" || string(d1Recs[0].Key) != "k" {
		t.Errorf("d1 record key/value = %q/%q, want k/v", d1Recs[0].Key, d1Recs[0].Value)
	}

	if _, err := ReplayAllOpts(ctx, cl, d1, ReplayOpts{}); err != nil {
		t.Fatalf("replay d1: %v", err)
	}
	srcRecs := testenv.Records(t, brokers, src)
	if len(srcRecs) != 1 {
		t.Fatalf("src has %d record(s), want 1", len(srcRecs))
	}
	for _, hdr := range srcRecs[0].Headers {
		if len(hdr.Key) >= len(headerPrefix) && hdr.Key[:len(headerPrefix)] == headerPrefix {
			t.Errorf("src record kept %s header %q: the last set must be stripped", headerPrefix, hdr.Key)
		}
	}
	if len(srcRecs[0].Headers) != 1 || srcRecs[0].Headers[0].Key != "user" {
		t.Errorf("src record headers = %v, want only the original user header", srcRecs[0].Headers)
	}
}

// TestReplayOldFiveHeaderRecord proves a record written before the two extras
// (the five headers alone) replays: the five are stripped and the user header
// is the only survivor. Literal names: such records are on brokers already.
func TestReplayOldFiveHeaderRecord(t *testing.T) {
	brokers := testenv.Brokers(t)
	src, dlqTopic := testenv.Topic(t, brokers, 1), testenv.Topic(t, brokers, 1)
	cl := newClient(t, brokers)
	h := func(k, v string) kgo.RecordHeader { return kgo.RecordHeader{Key: k, Value: []byte(v)} }
	old := &kgo.Record{
		Topic: dlqTopic, Key: []byte("k"), Value: []byte("v"),
		Headers: []kgo.RecordHeader{
			h("user", "1"),
			h("offsetkeeper.source.topic", src), h("offsetkeeper.source.partition", "0"), h("offsetkeeper.source.offset", "7"),
			h("offsetkeeper.error", "boom"), h("offsetkeeper.attempts", "1"),
		},
	}
	testenv.Produce(t, brokers, old)

	ctx, cancel := testCtx(t)
	defer cancel()
	if n, err := ReplayAllOpts(ctx, cl, dlqTopic, ReplayOpts{}); err != nil || n != 1 {
		t.Fatalf("ReplayAllOpts = %d, %v; want 1, nil", n, err)
	}
	srcRecs := testenv.Records(t, brokers, src)
	if len(srcRecs) != 1 {
		t.Fatalf("src has %d record(s), want 1", len(srcRecs))
	}
	if len(srcRecs[0].Headers) != 1 || srcRecs[0].Headers[0].Key != "user" || string(srcRecs[0].Headers[0].Value) != "1" {
		t.Errorf("src record headers = %v, want only the original user header", srcRecs[0].Headers)
	}
	if string(srcRecs[0].Value) != "v" || string(srcRecs[0].Key) != "k" {
		t.Errorf("src record key/value = %q/%q, want k/v", srcRecs[0].Key, srcRecs[0].Value)
	}
}
