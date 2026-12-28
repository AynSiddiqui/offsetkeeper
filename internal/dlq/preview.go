package dlq

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Range statuses of a [PreviewRange]: where the replay group's checkpoint sits
// relative to the partition's retained range.
const (
	// PreviewResume is a checkpoint within [Start, End], or at End where the
	// replay is caught up with nothing left: it resumes there.
	PreviewResume = "resume"
	// PreviewUnset is no checkpoint: first use, expiry, or an offset the broker
	// refused to report. It is not proof of either.
	PreviewUnset = "first-or-expired-or-unavailable"
	// PreviewRetentionPast is a checkpoint below Start: retention deleted the
	// records the checkpoint points at, and the replay starts at Start.
	PreviewRetentionPast = "retention-past-checkpoint"
	// PreviewPastEnd is a checkpoint past End: the replay selects nothing,
	// which is an anomaly worth an operator's attention. A checkpoint at End
	// is caught up (PreviewResume), not past-end.
	PreviewPastEnd = "past-end"
	// PreviewInconsistent is a partition whose start, end or checkpoint disagree
	// about its existence or bounds: the observation is incomplete.
	PreviewInconsistent = "inconsistent"
)

// Row statuses of a [PreviewRow]: "valid", or the first problem with the
// record's route, in the order replay checks it. A coordinate problem names
// the coordinate: missing-partition, malformed-partition, overflow-partition,
// negative-partition, and the same four for offset.
const (
	// PreviewValid is a record whose route and coordinates all decode.
	PreviewValid = "valid"
	// PreviewMissingRoute is a missing or empty source topic: the only route
	// check replay performs, and replay stops at such a record.
	PreviewMissingRoute = "missing-route"
)

// PreviewRange is one DLQ partition in a bulk replay preview. From is the
// effective start, max(Start, Saved): the range a bulk replay reads. Start and
// End are the retained offsets; the span is an upper bound on the visible
// record count, not a count, because of gaps and control records.
type PreviewRange struct {
	Partition int32
	Start     int64
	End       int64
	// Saved is the replay group's committed next offset, meaningful only when
	// HasSaved is set: an unset offset is -1, and OffsetFetch may omit a
	// partition entirely.
	Saved    int64
	HasSaved bool
	From     int64
	Status   string
}

// PreviewRow is one DLQ record a bulk replay preview would publish.
// SourcePartition and SourceOffset decode like [Entry]'s: a header that does
// not parse is zero, so a zero here is not always a real zero; Status names
// the first problem, if any.
type PreviewRow struct {
	Partition int32
	Offset    int64
	// Destination is the source topic the record would be replayed to, as the
	// last occurrence of the header; empty when the route is missing.
	Destination     string
	SourcePartition int32
	SourceOffset    int64
	Status          string
}

// previewRanges classifies rr per partition, sorted by partition. The union of
// the start, end and saved partitions is reported: a checkpoint for a partition
// that start and end do not know, and start and end disagreeing, are
// inconsistent observations, not silent omissions.
func previewRanges(rr replayRanges) []PreviewRange {
	parts := make([]int32, 0, len(rr.start)+len(rr.end)+len(rr.saved))
	for _, m := range []map[int32]int64{rr.start, rr.end, rr.saved} {
		for p := range m {
			parts = append(parts, p)
		}
	}
	slices.Sort(parts)
	parts = slices.Compact(parts)

	ranges := make([]PreviewRange, 0, len(parts))
	for _, p := range parts {
		pr := PreviewRange{Partition: p}
		if sv, ok := rr.saved[p]; ok {
			// An unset offset is -1: first use, expiry or an unavailable read.
			pr.Saved, pr.HasSaved = sv, sv >= 0
		}
		s, sok := rr.start[p]
		e, eok := rr.end[p]
		// From is the shared helper's effective start, max(start, saved); 0
		// where the partition is not in start at all. One source, so a mutant
		// of the range selection cannot leave the printed range behind.
		pr.From = rr.from[p]
		pr.Start, pr.End = s, e
		switch {
		case !sok || !eok || e < s:
			pr.Status = PreviewInconsistent
		case !pr.HasSaved:
			pr.Status = PreviewUnset
		case pr.Saved < s:
			pr.Status = PreviewRetentionPast
		case pr.Saved > e:
			// Equal-end is caught up, not past-end: only a saved offset beyond
			// End is.
			pr.Status = PreviewPastEnd
		default:
			pr.Status = PreviewResume
		}
		ranges = append(ranges, pr)
	}
	return ranges
}

// previewHeader returns the last occurrence of key's value, like decode: a
// source header that happens to use an offsetkeeper.* name cannot shadow the
// real value.
func previewHeader(r *kgo.Record, key string) (string, bool) {
	v, found := "", false
	for _, h := range r.Headers {
		if h.Key == key {
			v, found = string(h.Value), true
		}
	}
	return v, found
}

// previewCoord parses the last occurrence of key with the same signed widths
// as decode, but keeps the failure kind: missing, malformed, overflow (out of
// range for bits) and negative are distinct, and a valid zero stays valid.
func previewCoord(r *kgo.Record, key string, bits int) (int64, string) {
	v, found := previewHeader(r, key)
	if !found {
		return 0, "missing"
	}
	n, err := strconv.ParseInt(v, 10, bits)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return 0, "overflow"
		}
		return 0, "malformed"
	}
	if n < 0 {
		return n, "negative"
	}
	return n, "valid"
}

// previewRow decodes one record's route for the preview. The status is the
// first problem in the order replay meets it: the route, then the partition,
// then the offset.
func previewRow(r *kgo.Record) PreviewRow {
	row := PreviewRow{Partition: r.Partition, Offset: r.Offset}
	dest, _ := previewHeader(r, HeaderSourceTopic)
	row.Destination = dest
	p, ps := previewCoord(r, HeaderSourcePartition, 32)
	o, os := previewCoord(r, HeaderSourceOffset, 64)
	row.SourcePartition, row.SourceOffset = int32(p), o
	switch {
	case dest == "":
		row.Status = PreviewMissingRoute
	case ps != "valid":
		row.Status = ps + "-partition"
	case os != "valid":
		row.Status = os + "-offset"
	default:
		row.Status = PreviewValid
	}
	return row
}

// Preview streams what a bulk replay of topic would publish, without producing,
// committing or joining anything: fn gets the partition-sorted ranges, then fn
// gets every visible record in [From, End) per partition, in offset order
// within a partition. fn errors stop the scan and are returned as they are.
//
// The scan is advisory: retention, checkpoints, interleaving and topic identity
// can all drift before a real replay, and records previously replayed by
// [ReplayOne] remain candidates. It uses cl as a direct (group-less) consumer.
func Preview(ctx context.Context, cl *kgo.Client, topic string, fnRanges func([]PreviewRange) error, fnRow func(PreviewRow) error) error {
	rr, err := fetchReplayRanges(ctx, cl, topic)
	if err != nil {
		return err
	}
	if err := fnRanges(previewRanges(rr)); err != nil {
		return err
	}
	return read(ctx, cl, topic, rr.from, rr.end, nil, func(r *kgo.Record) error {
		return fnRow(previewRow(r))
	})
}
