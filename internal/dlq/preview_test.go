package dlq

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// previewCapture runs Preview and returns what its callbacks saw.
func previewCapture(t *testing.T, ctx context.Context, cl *kgo.Client, topic string) (ranges []PreviewRange, rows []PreviewRow, err error) {
	t.Helper()
	err = Preview(ctx, cl, topic,
		func(rs []PreviewRange) error { ranges = rs; return nil },
		func(r PreviewRow) error { rows = append(rows, r); return nil })
	return ranges, rows, err
}

// commitTo commits at for one partition of topic under the replay group.
func commitTo(t *testing.T, cl *kgo.Client, group, topic string, p int32, at int64) {
	t.Helper()
	ctx, cancel := testCtx(t)
	defer cancel()
	cm := kadm.Offsets{}
	cm.AddOffset(topic, p, at, -1)
	resp, err := kadm.NewClient(cl).CommitOffsets(ctx, group, cm)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		t.Fatalf("commit %s/%d at %d: %v", topic, p, at, err)
	}
}

// produceSeq produces rs one at a time to partition p of topic, so their
// offsets are the sequential positions they occupy and the test knows them.
func produceSeq(t *testing.T, brokers []string, topic string, p int32, rs ...*kgo.Record) {
	t.Helper()
	for _, r := range rs {
		r.Topic, r.Partition = topic, p
		testenv.Produce(t, brokers, r)
	}
}

func header(key, val string) kgo.RecordHeader {
	return kgo.RecordHeader{Key: key, Value: []byte(val)}
}

// TestPreviewRanges covers the shared range selection: the pure classification
// of saved/start/end (absent, -1, below-start, equal-end, past-end,
// saved-only, inconsistent bounds) and the same against live fixtures, plus
// the error wrapping that must not change.
func TestPreviewRanges(t *testing.T) {
	t.Run("classification", func(t *testing.T) {
		cases := []struct {
			name string
			rr   replayRanges
			want []PreviewRange
		}{
			{
				name: "absent checkpoint",
				rr:   replayRanges{start: map[int32]int64{0: 0}, end: map[int32]int64{0: 3}, from: map[int32]int64{0: 0}},
				want: []PreviewRange{{Partition: 0, Start: 0, End: 3, From: 0, Status: PreviewUnset}},
			},
			{
				name: "unset saved offset (-1)",
				rr:   replayRanges{start: map[int32]int64{0: 2}, end: map[int32]int64{0: 5}, saved: map[int32]int64{0: -1}, from: map[int32]int64{0: 2}},
				want: []PreviewRange{{Partition: 0, Start: 2, End: 5, Saved: -1, From: 2, Status: PreviewUnset}},
			},
			{
				name: "checkpoint in range",
				rr:   replayRanges{start: map[int32]int64{0: 0}, end: map[int32]int64{0: 6}, saved: map[int32]int64{0: 3}, from: map[int32]int64{0: 3}},
				want: []PreviewRange{{Partition: 0, Start: 0, End: 6, Saved: 3, HasSaved: true, From: 3, Status: PreviewResume}},
			},
			{
				name: "retention past checkpoint",
				rr:   replayRanges{start: map[int32]int64{0: 4}, end: map[int32]int64{0: 6}, saved: map[int32]int64{0: 2}, from: map[int32]int64{0: 4}},
				want: []PreviewRange{{Partition: 0, Start: 4, End: 6, Saved: 2, HasSaved: true, From: 4, Status: PreviewRetentionPast}},
			},
			{
				// A checkpoint at End is caught up, not an anomaly: only a saved
				// offset past End is.
				name: "checkpoint at end",
				rr:   replayRanges{start: map[int32]int64{0: 0}, end: map[int32]int64{0: 3}, saved: map[int32]int64{0: 3}, from: map[int32]int64{0: 3}},
				want: []PreviewRange{{Partition: 0, Start: 0, End: 3, Saved: 3, HasSaved: true, From: 3, Status: PreviewResume}},
			},
			{
				name: "checkpoint past end",
				rr:   replayRanges{start: map[int32]int64{0: 0}, end: map[int32]int64{0: 3}, saved: map[int32]int64{0: 9}, from: map[int32]int64{0: 9}},
				want: []PreviewRange{{Partition: 0, Start: 0, End: 3, Saved: 9, HasSaved: true, From: 9, Status: PreviewPastEnd}},
			},
			{
				name: "saved partition absent from start",
				rr: replayRanges{
					start: map[int32]int64{0: 0}, end: map[int32]int64{0: 2},
					saved: map[int32]int64{0: 0, 1: 5}, from: map[int32]int64{0: 0},
				},
				want: []PreviewRange{
					{Partition: 0, Start: 0, End: 2, Saved: 0, HasSaved: true, From: 0, Status: PreviewResume},
					{Partition: 1, Saved: 5, HasSaved: true, From: 0, Status: PreviewInconsistent},
				},
			},
			{
				name: "start and end partition sets differ",
				rr: replayRanges{
					start: map[int32]int64{0: 0}, end: map[int32]int64{0: 2, 1: 0},
					from: map[int32]int64{0: 0},
				},
				want: []PreviewRange{
					{Partition: 0, Start: 0, End: 2, From: 0, Status: PreviewUnset},
					{Partition: 1, End: 0, From: 0, Status: PreviewInconsistent},
				},
			},
			{
				name: "end below start",
				rr:   replayRanges{start: map[int32]int64{0: 5}, end: map[int32]int64{0: 3}, from: map[int32]int64{0: 5}},
				want: []PreviewRange{{Partition: 0, Start: 5, End: 3, From: 5, Status: PreviewInconsistent}},
			},
			{
				name: "partitions are sorted",
				rr: replayRanges{
					start: map[int32]int64{2: 0, 0: 0}, end: map[int32]int64{2: 1, 0: 1},
					from: map[int32]int64{2: 0, 0: 0},
				},
				want: []PreviewRange{
					{Partition: 0, Start: 0, End: 1, From: 0, Status: PreviewUnset},
					{Partition: 2, Start: 0, End: 1, From: 0, Status: PreviewUnset},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := previewRanges(tc.rr)
				if len(got) != len(tc.want) {
					t.Fatalf("previewRanges(%+v) = %+v, want %+v", tc.rr, got, tc.want)
				}
				for i := range got {
					if got[i] != tc.want[i] {
						t.Errorf("range %d = %+v, want %+v", i, got[i], tc.want[i])
					}
				}
			})
		}
	})

	brokers := testenv.Brokers(t)

	t.Run("live absent and saved", func(t *testing.T) {
		topic := testenv.Topic(t, brokers, 1)
		cl := newClient(t, brokers)
		produceSeq(t, brokers, topic, 0,
			&kgo.Record{Value: []byte("a")}, &kgo.Record{Value: []byte("b")}, &kgo.Record{Value: []byte("c")})

		ctx, cancel := testCtx(t)
		defer cancel()
		group := "offsetkeeper-replay." + topic

		ranges, rows, err := previewCapture(t, ctx, cl, topic)
		if err != nil {
			t.Fatal(err)
		}
		want := PreviewRange{Partition: 0, Start: 0, End: 3, From: 0, Status: PreviewUnset}
		if len(ranges) != 1 || ranges[0] != want {
			t.Fatalf("ranges = %+v, want %+v", ranges, want)
		}
		if len(rows) != 3 {
			t.Errorf("rows = %d, want 3", len(rows))
		}

		commitTo(t, cl, group, topic, 0, 1)
		ranges, rows, err = previewCapture(t, ctx, cl, topic)
		if err != nil {
			t.Fatal(err)
		}
		want = PreviewRange{Partition: 0, Start: 0, End: 3, Saved: 1, HasSaved: true, From: 1, Status: PreviewResume}
		if len(ranges) != 1 || ranges[0] != want {
			t.Fatalf("ranges with checkpoint = %+v, want %+v", ranges, want)
		}
		if len(rows) != 2 || rows[0].Offset != 1 || rows[1].Offset != 2 {
			t.Errorf("rows = %+v, want offsets 1 and 2", rows)
		}
	})

	t.Run("live retention past checkpoint", func(t *testing.T) {
		topic := testenv.Topic(t, brokers, 1)
		cl := newClient(t, brokers)
		ctx, cancel := testCtx(t)
		defer cancel()
		var rs []*kgo.Record
		for range 6 {
			rs = append(rs, &kgo.Record{Value: []byte("v")})
		}
		produceSeq(t, brokers, topic, 0, rs...)
		commitTo(t, cl, "offsetkeeper-replay."+topic, topic, 0, 2)

		// Retention moves the low watermark past the checkpoint.
		dresp, err := kadm.NewClient(cl).DeleteRecords(ctx, kadm.Offsets{topic: {0: kadm.Offset{At: 4}}})
		if err == nil {
			err = dresp.Error()
		}
		if err != nil {
			t.Fatalf("DeleteRecords: %v", err)
		}

		ranges, rows, err := previewCapture(t, ctx, cl, topic)
		if err != nil {
			t.Fatal(err)
		}
		// The shared helper's effective range is [4,6): start wins over the
		// saved 2, so a start-only or saved-only mutant fails here.
		want := PreviewRange{Partition: 0, Start: 4, End: 6, Saved: 2, HasSaved: true, From: 4, Status: PreviewRetentionPast}
		if len(ranges) != 1 || ranges[0] != want {
			t.Fatalf("ranges = %+v, want %+v", ranges, want)
		}
		if len(rows) != 2 || rows[0].Offset != 4 || rows[1].Offset != 5 {
			t.Errorf("rows = %+v, want offsets 4 and 5", rows)
		}
	})

	t.Run("live past end", func(t *testing.T) {
		topic := testenv.Topic(t, brokers, 1)
		cl := newClient(t, brokers)
		ctx, cancel := testCtx(t)
		defer cancel()
		produceSeq(t, brokers, topic, 0, &kgo.Record{Value: []byte("a")}, &kgo.Record{Value: []byte("b")})
		// A checkpoint past the end selects nothing, and is an anomaly.
		commitTo(t, cl, "offsetkeeper-replay."+topic, topic, 0, 5)

		ranges, rows, err := previewCapture(t, ctx, cl, topic)
		if err != nil {
			t.Fatal(err)
		}
		want := PreviewRange{Partition: 0, Start: 0, End: 2, Saved: 5, HasSaved: true, From: 5, Status: PreviewPastEnd}
		if len(ranges) != 1 || ranges[0] != want {
			t.Fatalf("ranges = %+v, want %+v", ranges, want)
		}
		if len(rows) != 0 {
			t.Errorf("rows = %+v, want none past end", rows)
		}
	})

	t.Run("error wrapping unchanged", func(t *testing.T) {
		topic := testenv.Topic(t, brokers, 1)
		cl := newClient(t, brokers)
		ctx, cancel := testCtx(t)
		defer cancel()
		_, _, err := previewCapture(t, ctx, cl, topic+".missing")
		if err == nil || !strings.Contains(err.Error(), "dlq: start offsets of "+topic+".missing") {
			t.Errorf("Preview of a missing topic = %v, want the bounds error wrapping", err)
		}
	})

	// A gap inside [start, end) cannot be seeded on kfake (no transaction
	// markers or compaction); the upper-bound property is asserted here: the
	// printed span is [start, end) and rows never exceed it. See the task
	// report for this deviation.
	t.Run("span bounds the rows", func(t *testing.T) {
		topic := testenv.Topic(t, brokers, 1)
		cl := newClient(t, brokers)
		ctx, cancel := testCtx(t)
		defer cancel()
		produceSeq(t, brokers, topic, 0, &kgo.Record{Value: []byte("a")}, &kgo.Record{Value: []byte("b")})
		ranges, rows, err := previewCapture(t, ctx, cl, topic)
		if err != nil {
			t.Fatal(err)
		}
		if len(ranges) != 1 || ranges[0].Start != 0 || ranges[0].End != 2 {
			t.Fatalf("ranges = %+v, want [0,2)", ranges)
		}
		if len(rows) > int(ranges[0].End-ranges[0].From) {
			t.Errorf("rows = %d, want at most the span %d", len(rows), ranges[0].End-ranges[0].From)
		}
	})
}

// TestPreviewDecodeAgreement table-tests the preview's coordinate decode
// against decode: the same values for valid input, last occurrence wins, and
// missing, malformed, overflow, negative and valid zero kept distinct.
func TestPreviewDecodeAgreement(t *testing.T) {
	cases := []struct {
		name    string
		headers []kgo.RecordHeader
		want    PreviewRow // Status and coordinates; Destination checked below
		decode  Entry      // the values decode must agree on
	}{
		{
			name:    "valid",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "2"), header(HeaderSourceOffset, "17")},
			want:    PreviewRow{Destination: "orders", SourcePartition: 2, SourceOffset: 17, Status: PreviewValid},
			decode:  Entry{SourceTopic: "orders", SourcePartition: 2, SourceOffset: 17},
		},
		{
			name:    "valid zero",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "0"), header(HeaderSourceOffset, "0")},
			want:    PreviewRow{Destination: "orders", Status: PreviewValid},
			decode:  Entry{SourceTopic: "orders"},
		},
		{
			name: "last occurrence wins",
			headers: []kgo.RecordHeader{
				header(HeaderSourceTopic, "first"), header(HeaderSourceTopic, "orders"),
				header(HeaderSourcePartition, "99"), header(HeaderSourcePartition, "2"),
				header(HeaderSourceOffset, "1"), header(HeaderSourceOffset, "17"),
			},
			want:   PreviewRow{Destination: "orders", SourcePartition: 2, SourceOffset: 17, Status: PreviewValid},
			decode: Entry{SourceTopic: "orders", SourcePartition: 2, SourceOffset: 17},
		},
		{
			name:    "missing route",
			headers: []kgo.RecordHeader{header(HeaderSourcePartition, "2"), header(HeaderSourceOffset, "17")},
			want:    PreviewRow{SourcePartition: 2, SourceOffset: 17, Status: PreviewMissingRoute},
			decode:  Entry{SourcePartition: 2, SourceOffset: 17},
		},
		{
			name:    "empty route",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, ""), header(HeaderSourcePartition, "2"), header(HeaderSourceOffset, "17")},
			want:    PreviewRow{SourcePartition: 2, SourceOffset: 17, Status: PreviewMissingRoute},
			decode:  Entry{SourcePartition: 2, SourceOffset: 17},
		},
		{
			name:    "missing partition",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourceOffset, "17")},
			want:    PreviewRow{Destination: "orders", SourceOffset: 17, Status: "missing-partition"},
			decode:  Entry{SourceTopic: "orders", SourceOffset: 17},
		},
		{
			name:    "malformed partition",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "abc"), header(HeaderSourceOffset, "17")},
			want:    PreviewRow{Destination: "orders", SourceOffset: 17, Status: "malformed-partition"},
			decode:  Entry{SourceTopic: "orders", SourceOffset: 17},
		},
		{
			name:    "overflow partition",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "2147483648"), header(HeaderSourceOffset, "17")},
			want:    PreviewRow{Destination: "orders", SourceOffset: 17, Status: "overflow-partition"},
			decode:  Entry{SourceTopic: "orders", SourceOffset: 17},
		},
		{
			name:    "negative partition",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "-1"), header(HeaderSourceOffset, "17")},
			want:    PreviewRow{Destination: "orders", SourcePartition: -1, SourceOffset: 17, Status: "negative-partition"},
			decode:  Entry{SourceTopic: "orders", SourcePartition: -1, SourceOffset: 17},
		},
		{
			name:    "malformed offset",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "2"), header(HeaderSourceOffset, "xyz")},
			want:    PreviewRow{Destination: "orders", SourcePartition: 2, Status: "malformed-offset"},
			decode:  Entry{SourceTopic: "orders", SourcePartition: 2},
		},
		{
			name:    "overflow offset",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "2"), header(HeaderSourceOffset, "99999999999999999999")},
			want:    PreviewRow{Destination: "orders", SourcePartition: 2, Status: "overflow-offset"},
			decode:  Entry{SourceTopic: "orders", SourcePartition: 2},
		},
		{
			name:    "negative offset",
			headers: []kgo.RecordHeader{header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "2"), header(HeaderSourceOffset, "-5")},
			want:    PreviewRow{Destination: "orders", SourcePartition: 2, SourceOffset: -5, Status: "negative-offset"},
			decode:  Entry{SourceTopic: "orders", SourcePartition: 2, SourceOffset: -5},
		},
		{
			name: "route first, then partition, then offset",
			headers: []kgo.RecordHeader{
				header(HeaderSourceTopic, "orders"), header(HeaderSourcePartition, "abc"), header(HeaderSourceOffset, "-5"),
			},
			want:   PreviewRow{Destination: "orders", SourceOffset: -5, Status: "malformed-partition"},
			decode: Entry{SourceTopic: "orders", SourceOffset: -5},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &kgo.Record{Topic: "dlq", Partition: 3, Offset: 8, Headers: tc.headers}
			got := previewRow(r)
			got.Partition, got.Offset = r.Partition, r.Offset
			if got.Status != tc.want.Status {
				t.Errorf("previewRow status = %q, want %q", got.Status, tc.want.Status)
			}
			if got.Destination != tc.want.Destination {
				t.Errorf("previewRow destination = %q, want %q", got.Destination, tc.want.Destination)
			}
			// Values must agree with decode, which zeroes what does not parse.
			e := decode(r)
			if got.SourcePartition != e.SourcePartition || got.SourceOffset != e.SourceOffset || got.Destination != e.SourceTopic {
				t.Errorf("previewRow = %+v disagrees with decode %+v", got, e)
			}
			if tc.want.SourcePartition != 0 && got.SourcePartition != tc.want.SourcePartition {
				t.Errorf("previewRow partition = %d, want %d", got.SourcePartition, tc.want.SourcePartition)
			}
			if tc.want.SourceOffset != 0 && got.SourceOffset != tc.want.SourceOffset {
				t.Errorf("previewRow offset = %d, want %d", got.SourceOffset, tc.want.SourceOffset)
			}
		})
	}
}

// TestPreviewUncertainty covers what a preview cannot promise: duplicates stay
// separate rows, a record replayed by ReplayOne is still a candidate, a
// missing route stops the scan, and a recreated topic shows the new log.
func TestPreviewUncertainty(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	src := testenv.Topic(t, brokers, 1)
	cl := newClient(t, brokers)
	ctx, cancel := testCtx(t)
	defer cancel()

	// Two records with the same envelope: duplicates are separate rows.
	dup := &kgo.Record{Headers: Headers(&kgo.Record{Topic: src, Partition: 1, Offset: 7}, "g", 1, nil)}
	dup2 := &kgo.Record{Headers: Headers(&kgo.Record{Topic: src, Partition: 1, Offset: 7}, "g", 1, nil)}
	produceSeq(t, brokers, topic, 0, dup, dup2)

	ranges, rows, err := previewCapture(t, ctx, cl, topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Offset != 0 || rows[1].Offset != 1 {
		t.Fatalf("duplicate rows = %+v, want two rows at offsets 0 and 1", rows)
	}
	for _, row := range rows {
		if row.Destination != src || row.SourcePartition != 1 || row.SourceOffset != 7 || row.Status != PreviewValid {
			t.Errorf("row = %+v, want the envelope of both duplicates", row)
		}
	}
	_ = ranges

	// A record replayed by ReplayOne is not checkpointed: it stays a candidate.
	if err := ReplayOne(ctx, cl, topic, 0, 0); err != nil {
		t.Fatalf("ReplayOne: %v", err)
	}
	_, rows, err = previewCapture(t, ctx, cl, topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Errorf("rows after ReplayOne = %d, want still 2 (ReplayOne does not move the checkpoint)", len(rows))
	}

	// A missing or empty route is the only route check replay performs.
	emptyTopic := testenv.Topic(t, brokers, 1)
	produceSeq(t, brokers, emptyTopic, 0, &kgo.Record{Headers: []kgo.RecordHeader{header(HeaderSourceTopic, ""), header(HeaderSourcePartition, "0"), header(HeaderSourceOffset, "0")}})
	_, rows, err = previewCapture(t, ctx, cl, emptyTopic)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Status != PreviewMissingRoute {
		t.Errorf("rows for an empty route = %+v, want one missing-route row", rows)
	}

	// A recreated topic shows the new log: old records and old checkpoints
	// are gone, so the preview reports first use, not the past.
	recreated := testenv.Topic(t, brokers, 1)
	produceSeq(t, brokers, recreated, 0, &kgo.Record{Value: []byte("old")}, &kgo.Record{Value: []byte("old2")})
	commitTo(t, cl, "offsetkeeper-replay."+recreated, recreated, 0, 2)
	adm := kadm.NewClient(cl)
	if resp, err := adm.DeleteTopic(ctx, recreated); err != nil || resp.Err != nil {
		t.Fatalf("delete: %v %v", err, resp.Err)
	}
	if resp, err := adm.CreateTopic(ctx, 1, -1, nil, recreated); err != nil || resp.Err != nil {
		t.Fatalf("create: %v %v", err, resp.Err)
	}
	testenv.AwaitPartitions(t, brokers, recreated, 1)
	// DeleteTopic and CreateTopic return once the controller accepts them;
	// the leader applies them afterwards, and until it does the name still
	// resolves to the old log and its checkpoint. The kafka-3-9 CI job once
	// failed here with [0,3) saved=2 resume: the "new" record appended to the
	// old log while its checkpoint was still up. Wait for the real condition
	// the assertions need: the broker serves the recreated topic as an empty
	// log, and the replay group holds no checkpoint for it.
	testenv.Eventually(t, 30*time.Second, func() bool {
		wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer wcancel()
		wadm := kadm.NewClient(cl)
		ends, err := wadm.ListEndOffsets(wctx, recreated)
		if err != nil || ends.Error() != nil || len(ends[recreated]) != 1 {
			return false
		}
		offs, err := wadm.FetchOffsets(wctx, "offsetkeeper-replay."+recreated)
		if err != nil {
			return false
		}
		return ends[recreated][0].Offset == 0 && len(offs[recreated]) == 0
	}, "the recreation of "+recreated+" to be served as a new empty log")
	produceSeq(t, brokers, recreated, 0, &kgo.Record{Value: []byte("new")})
	ranges, rows, err = previewCapture(t, ctx, cl, recreated)
	if err != nil {
		t.Fatal(err)
	}
	if len(ranges) != 1 || ranges[0].Status != PreviewUnset || ranges[0].Start != 0 || ranges[0].End != 1 {
		t.Errorf("ranges after recreation = %+v, want first use over the new log [0,1)", ranges)
	}
	if len(rows) != 1 {
		t.Errorf("rows after recreation = %d, want 1", len(rows))
	}

	// Partitions progress independently: one checkpointed, one not.
	mixed := testenv.Topic(t, brokers, 2)
	produceSeq(t, brokers, mixed, 0, &kgo.Record{Value: []byte("a")}, &kgo.Record{Value: []byte("b")})
	produceSeq(t, brokers, mixed, 1, &kgo.Record{Value: []byte("c")})
	commitTo(t, cl, "offsetkeeper-replay."+mixed, mixed, 0, 1)
	ranges, rows, err = previewCapture(t, ctx, cl, mixed)
	if err != nil {
		t.Fatal(err)
	}
	if len(ranges) != 2 || ranges[0].Status != PreviewResume || ranges[0].From != 1 || ranges[1].Status != PreviewUnset || ranges[1].From != 0 {
		t.Errorf("ranges = %+v, want partition 0 resuming at 1 and partition 1 at first use", ranges)
	}
	if len(rows) != 2 {
		t.Errorf("rows = %d, want 2 (one per partition past its effective start)", len(rows))
	}
}
