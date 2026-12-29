// Package dlq builds, lists and replays dead-letter records.
package dlq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Header names added to every dead-lettered record. Values are decimal strings
// except the source topic, the error text and the group. Names, order and
// encoding are frozen (docs/CONTRACT.md, guarantee 7).
const (
	HeaderSourceTopic     = "offsetkeeper.source.topic"
	HeaderSourcePartition = "offsetkeeper.source.partition"
	HeaderSourceOffset    = "offsetkeeper.source.offset"
	HeaderError           = "offsetkeeper.error"
	HeaderAttempts        = "offsetkeeper.attempts"
	// HeaderSourceTimestamp is the source record's timestamp in Unix ms, -1 when
	// it has none.
	HeaderSourceTimestamp = "offsetkeeper.source.timestamp"
	// HeaderGroup is the consumer group that dead-lettered the record.
	HeaderGroup = "offsetkeeper.group"

	// maxErrorBytes caps the HeaderError value, marker included. An unbounded
	// handler error (say, one wrapping an HTTP body) could make the DLQ record
	// too large for the broker, and Run would then stop on every restart.
	maxErrorBytes = 4 << 10
	truncMarker   = "…(truncated)"

	// headerPrefix marks every header offsetkeeper owns; replay strips them.
	headerPrefix = "offsetkeeper."
)

// Entry is one DLQ record with its decoded offsetkeeper.* headers. Headers that
// are missing or malformed decode to their zero value.
type Entry struct {
	Record          *kgo.Record
	SourceTopic     string
	SourcePartition int32
	SourceOffset    int64
	Attempts        int
	Err             string
}

// Headers returns src's headers plus the offsetkeeper.* headers, in their
// frozen order: a new header only goes after them. The error text is cut to
// 4 KiB with a "…(truncated)" marker. src is not modified.
func Headers(src *kgo.Record, group string, attempts int, err error) []kgo.RecordHeader {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	if len(msg) > maxErrorBytes {
		cut := maxErrorBytes - len(truncMarker)
		for cut > 0 && !utf8.RuneStart(msg[cut]) { // never split a multi-byte rune
			cut--
		}
		msg = msg[:cut] + truncMarker
	}
	ts := int64(-1) // Kafka's "no timestamp"; franz-go gives a v0 message the zero time
	if !src.Timestamp.IsZero() {
		ts = src.Timestamp.UnixMilli()
	}
	// Fresh slice: appending to src.Headers could write into its backing array.
	hs := make([]kgo.RecordHeader, 0, len(src.Headers)+7)
	hs = append(hs, src.Headers...)
	return append(hs,
		kgo.RecordHeader{Key: HeaderSourceTopic, Value: []byte(src.Topic)},
		kgo.RecordHeader{Key: HeaderSourcePartition, Value: []byte(strconv.FormatInt(int64(src.Partition), 10))},
		kgo.RecordHeader{Key: HeaderSourceOffset, Value: []byte(strconv.FormatInt(src.Offset, 10))},
		kgo.RecordHeader{Key: HeaderError, Value: []byte(msg)},
		kgo.RecordHeader{Key: HeaderAttempts, Value: []byte(strconv.Itoa(attempts))},
		kgo.RecordHeader{Key: HeaderSourceTimestamp, Value: []byte(strconv.FormatInt(ts, 10))},
		kgo.RecordHeader{Key: HeaderGroup, Value: []byte(group)},
	)
}

// decode reads the offsetkeeper.* headers. The last occurrence of a key wins:
// Headers appends ours after the source's, so a source header that happens to
// use an offsetkeeper.* name cannot shadow the real value. That holds only for
// these five, which every set has: a header older releases did not write must be
// read from the last offsetkeeper.source.topic on (docs/CONTRACT.md, guarantee 7).
func decode(r *kgo.Record) Entry {
	e := Entry{Record: r}
	for _, h := range r.Headers {
		v := string(h.Value)
		switch h.Key {
		case HeaderSourceTopic:
			e.SourceTopic = v
		case HeaderSourcePartition:
			// ParseInt and Atoi return the upper or lower bound on overflow or
			// underflow; a header that does not parse must decode to zero, as Entry documents.
			n, err := strconv.ParseInt(v, 10, 32)
			if err != nil {
				n = 0
			}
			e.SourcePartition = int32(n)
		case HeaderSourceOffset:
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				n = 0
			}
			e.SourceOffset = n
		case HeaderError:
			e.Err = v
		case HeaderAttempts:
			n, err := strconv.Atoi(v)
			if err != nil {
				n = 0
			}
			e.Attempts = n
		}
	}
	return e
}

// bounds returns the start and end offsets of every partition of topic.
func bounds(ctx context.Context, cl *kgo.Client, topic string) (start, end map[int32]int64, err error) {
	adm := kadm.NewClient(cl)
	ss, err := adm.ListStartOffsets(ctx, topic)
	if err == nil {
		err = ss.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("dlq: start offsets of %s: %w", topic, err)
	}
	es, err := adm.ListEndOffsets(ctx, topic)
	if err == nil {
		err = es.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("dlq: end offsets of %s: %w", topic, err)
	}
	start, end = map[int32]int64{}, map[int32]int64{}
	for p, o := range ss[topic] {
		start[p] = o.Offset
	}
	for p, o := range es[topic] {
		end[p] = o.Offset
	}
	if len(end) == 0 {
		return nil, nil, fmt.Errorf("dlq: topic %s has no partitions (does it exist?)", topic)
	}
	return start, end, nil
}

// fetchErr returns the first error that stops read from finishing: a fetch-wide
// error (empty Topic: ctx done, client closed) or an error on a partition read
// wants. Err0 would see only the first partition of the first topic, so a failing
// partition 1 would leave read polling until ctx expires. Errors on other
// topics or partitions are not ours and are ignored.
func fetchErr(fs kgo.Fetches, topic string, want map[int32]kgo.Offset) error {
	for _, fe := range fs.Errors() {
		if fe.Topic == "" {
			return fmt.Errorf("dlq: read %s: %w", topic, fe.Err)
		}
		if _, ok := want[fe.Partition]; ok && fe.Topic == topic {
			return fmt.Errorf("dlq: read %s/%d: %w", topic, fe.Partition, fe.Err)
		}
	}
	return nil
}

// read calls fn with every record of topic in [from[p], to[p]) per partition,
// in offset order within a partition, then returns. It uses cl as a direct
// (group-less) consumer and removes the partitions again before returning, so
// cl can be reused.
//
// shortcut: a partition counts as finished when a record at or past to[p]-1
// arrives. If the tail of the range is a transaction marker or compacted away
// and nothing follows, read waits until ctx ends. DLQ topics are plain
// append-only topics, so upgrade only if that stops being true.
// lost, when set, is called before the first record past a gap the log start
// has passed: the [next, logStart) offsets are gone. A compaction or
// transaction-marker gap sits at or above the log start and is not one. A read
// with lost set (a bulk replay) also ends a partition whose log start reaches
// to[p] while nothing arrives: everything left above the read is deleted, so
// waiting for a record that never comes would outlast the run. Such a read
// also removes a finished partition from the consumer, so records still
// arriving on it cannot keep the run from noticing a deleted tail; a read
// without lost (list, single replay, preview) keeps the finished partition
// and keeps waiting. A log-start lookup that fails or times out for a partition
// ends nothing for it: the next idle poll asks again.
func read(ctx context.Context, cl *kgo.Client, topic string, from, to map[int32]int64, lost func(partition int32, next, logStart int64), fn func(*kgo.Record) error) error {
	offsets := map[int32]kgo.Offset{}
	var added []int32
	for p, f := range from {
		if f < to[p] {
			offsets[p] = kgo.NewOffset().At(f)
			added = append(added, p)
		}
	}
	if len(offsets) == 0 {
		return nil
	}
	cl.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets})
	defer cl.RemoveConsumePartitions(map[string][]int32{topic: added})

	next := maps.Clone(from)
	done := map[int32]bool{}
	// finish marks a partition done. Both paths that end a partition go
	// through it: the record path below and the idle check's lookup. Only a
	// read with lost removes the finished partition from the consumer: its
	// idle wait is the one records still arriving on it can keep from
	// noticing a deleted tail, and for the other readers the removal would
	// only discard buffered fetches and restart the session.
	finish := func(p int32) {
		done[p] = true
		if lost != nil {
			cl.RemoveConsumePartitions(map[string][]int32{topic: {p}})
		}
	}
	for len(done) < len(offsets) {
		var fs kgo.Fetches
		if lost != nil {
			// A bounded poll lets the idle check below notice a deleted tail.
			pctx, cancel := context.WithTimeout(ctx, idleCheck)
			fs = cl.PollFetches(pctx)
			cancel()
		} else {
			fs = cl.PollFetches(ctx)
		}
		if fs.IsClientClosed() {
			return kgo.ErrClientClosed
		}
		if lost != nil && ctx.Err() == nil && errors.Is(fs.Err0(), context.DeadlineExceeded) {
			// Nothing arrived within idleCheck: a partition whose log start has
			// reached the end of its range has nothing left to read, so every
			// remaining offset is gone. Report the gap and finish the partition
			// instead of waiting for a record that never comes.
			lctx, cancel := context.WithTimeout(ctx, startLookupTimeout)
			// The error is not judged as a whole: one unreachable leader sets it
			// while the other partitions' offsets are still returned.
			ss, _ := kadm.NewClient(cl).ListStartOffsets(lctx, topic)
			cancel()
			for p := range offsets {
				// A partition missing from the reply or in error is skipped and
				// asked again at the next idle poll.
				l, ok := ss[topic][p]
				if done[p] || !ok || l.Err != nil {
					continue
				}
				if l.Offset >= to[p] {
					lost(p, next[p], l.Offset)
					finish(p)
				}
			}
			continue
		}
		if err := fetchErr(fs, topic, offsets); err != nil {
			return err
		}
		var err error
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			for _, r := range fp.Records {
				if _, want := offsets[r.Partition]; !want || done[r.Partition] || err != nil {
					return
				}
				if n := next[r.Partition]; lost != nil && r.Offset > n && fp.LogStartOffset > n {
					lost(r.Partition, n, fp.LogStartOffset)
				}
				next[r.Partition] = r.Offset + 1
				if r.Offset < to[r.Partition] {
					err = fn(r)
				}
				if r.Offset+1 >= to[r.Partition] {
					finish(r.Partition)
				}
			}
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// idleCheck is how long a bulk replay's read waits for records before it looks
// for a log start past the end of what it has left.
const idleCheck = 2 * time.Second

// startLookupTimeout bounds the log-start lookup an idle check triggers: a
// broker that never answers it must not stall the read, so the lookup fails
// into the next idle poll's retry.
const startLookupTimeout = 5 * time.Second

// List calls fn with every DLQ record from the start to the end offsets at call
// time, as each arrives, so a large DLQ is never held in memory. Order is by
// offset within a partition; partitions interleave. List stops at the first
// error from fn and returns it.
func List(ctx context.Context, cl *kgo.Client, topic string, fn func(Entry) error) error {
	start, end, err := bounds(ctx, cl, topic)
	if err != nil {
		return err
	}
	return read(ctx, cl, topic, start, end, nil, func(r *kgo.Record) error { return fn(decode(r)) })
}

// replay re-produces e's record to its source topic with the original key,
// value and headers, and returns only once the broker acked it. allow, when
// non-empty, restricts the destination: a record whose route names a topic
// outside it stops the replay before it is published.
func replay(ctx context.Context, cl *kgo.Client, e Entry, allow []string) error {
	r := e.Record
	if e.SourceTopic == "" {
		return fmt.Errorf("dlq: %s/%d offset %d has no %s header, cannot tell where to replay it", r.Topic, r.Partition, r.Offset, HeaderSourceTopic)
	}
	if len(allow) > 0 && !slices.Contains(allow, e.SourceTopic) {
		return fmt.Errorf("dlq: %s/%d offset %d names destination %q, which the allow-list does not permit", r.Topic, r.Partition, r.Offset, e.SourceTopic)
	}
	out := &kgo.Record{Topic: e.SourceTopic, Key: r.Key, Value: r.Value, Headers: stripReserved(r.Headers)}
	if err := cl.ProduceSync(ctx, out).FirstErr(); err != nil {
		return fmt.Errorf("dlq: replay %s/%d offset %d to %s: %w", r.Topic, r.Partition, r.Offset, e.SourceTopic, err)
	}
	return nil
}

// setKeys are the headers every dead-letter set starts with, in their order,
// whichever release wrote it.
var setKeys = []string{HeaderSourceTopic, HeaderSourcePartition, HeaderSourceOffset, HeaderError, HeaderAttempts}

// stripReserved returns hs without its last dead-letter set and without any
// other offsetkeeper.* header. A set is setKeys in a row plus the reserved
// headers right behind them, up to the next offsetkeeper.source.topic. A
// complete earlier set marks a dead letter of a dead letter and survives, so
// the record's next replay still finds its route. A lone reserved header a
// producer put on the source record is not one, and is stripped.
func stripReserved(hs []kgo.RecordHeader) []kgo.RecordHeader {
	var out []kgo.RecordHeader
	from, to := -1, -1 // where the last set starts and ends in out; from -1 when it is incomplete
	for len(hs) > 0 {
		n := len(setKeys)
		if len(hs) >= n && slices.EqualFunc(hs[:n], setKeys, func(h kgo.RecordHeader, k string) bool { return h.Key == k }) {
			for n < len(hs) && strings.HasPrefix(hs[n].Key, headerPrefix) && hs[n].Key != HeaderSourceTopic {
				n++
			}
			from, to = len(out), len(out)+n
			out = append(out, hs[:n]...)
			hs = hs[n:]
			continue
		}
		if hs[0].Key == HeaderSourceTopic {
			from = -1 // decode routes by this one: the sets before it are earlier
		}
		if !strings.HasPrefix(hs[0].Key, headerPrefix) {
			out = append(out, hs[0])
		}
		hs = hs[1:]
	}
	if from >= 0 {
		out = slices.Delete(out, from, to)
	}
	return out
}

// ReplayOne re-produces one DLQ record to its source topic. allow, when
// non-empty, restricts the destination: a record whose route names a topic
// outside it is refused before it is published. It is independent of
// ReplayAll's tracking: it neither reads nor moves the replay group's offset, so
// a later ReplayAll replays that record again.
func ReplayOne(ctx context.Context, cl *kgo.Client, topic string, partition int32, offset int64, allow ...string) error {
	start, end, err := bounds(ctx, cl, topic)
	if err != nil {
		return err
	}
	if s, ok := start[partition]; !ok || offset < s || offset >= end[partition] {
		return fmt.Errorf("dlq: %s/%d has no record at offset %d (available: [%d, %d))", topic, partition, offset, start[partition], end[partition])
	}
	found := false
	err = read(ctx, cl, topic, map[int32]int64{partition: offset}, map[int32]int64{partition: offset + 1}, nil, func(r *kgo.Record) error {
		found = true
		return replay(ctx, cl, decode(r), allow)
	})
	if err == nil && !found {
		err = fmt.Errorf("dlq: %s/%d offset %d no longer exists", topic, partition, offset)
	}
	return err
}

// replayRanges holds the range selection ReplayAll and the preview share: the
// retained start and end per partition, the replay group's saved next offset
// per partition (-1 where unset), and the effective start per partition,
// max(start, saved).
type replayRanges struct {
	start, end map[int32]int64
	saved      map[int32]int64
	from       map[int32]int64
}

// fetchReplayRanges is ReplayAll's range selection, shared with the preview:
// bounds plus the replay group's committed offsets. The group is read, never
// joined, and the commits are never moved.
func fetchReplayRanges(ctx context.Context, cl *kgo.Client, topic string) (replayRanges, error) {
	start, end, err := bounds(ctx, cl, topic)
	if err != nil {
		return replayRanges{}, err
	}
	group := "offsetkeeper-replay." + topic
	adm := kadm.NewClient(cl)
	committed, err := adm.FetchOffsets(ctx, group)
	if err == nil {
		err = committed.Error()
	}
	if err != nil {
		return replayRanges{}, fmt.Errorf("dlq: fetch offsets of %s: %w", group, err)
	}
	rr := replayRanges{start: start, end: end, saved: map[int32]int64{}, from: map[int32]int64{}}
	for p, o := range committed[topic] {
		rr.saved[p] = o.At
	}
	for p, s := range start {
		rr.from[p] = s
		// An unset offset has At == -1; retention may also have moved start past
		// the commit, in which case the deleted records are gone and start wins.
		if o, ok := rr.saved[p]; ok {
			rr.from[p] = max(s, o)
		}
	}
	return rr, nil
}

// ReplayOpts bounds a bulk replay; the zero value keeps ReplayAll's
// unbounded, unpaced behaviour.
type ReplayOpts struct {
	// Limit stops the replay after this many acked and checkpointed
	// records; 0 replays every record not yet replayed. The checkpoint
	// moves per record, so the next call resumes at the following record.
	Limit int
	// Rate spaces the record publishes to at most this many per second. The
	// wait before each publish but the first runs from just before the
	// previous publish and ends with ctx: the first record publishes at
	// once, pacing adds no final delay, and broker round trips do not
	// stretch the interval, though a publish or commit slower than the
	// interval still delays the next record.
	// 0 publishes as fast as the broker allows.
	Rate int
	// WarnCheckpoint, when set, is called before the run, once per affected
	// partition in partition order, whose saved checkpoint is below the
	// partition's retained log start: the [checkpoint, start) offsets the
	// replay would have resumed at are gone. checkpoint is the replay group's
	// committed next offset and start the retained log start, so the caller
	// reports start-checkpoint as how many offsets are below the log start.
	// A first replay (no checkpoint) is never reported here.
	WarnCheckpoint func(partition int32, checkpoint, start int64)
	// WarnLost, when set, is called while reading, before the first record
	// past a gap the log start has passed: the [next, start) offsets are
	// gone. next is the read's next expected offset and start the log start
	// at the fetch that proved the gap, so the caller reports start-next as
	// how many offsets are below the log start. A compaction or
	// transaction-marker gap sits at or above the log start and is not one.
	// A read with WarnLost set also calls it, once per partition, and finishes
	// that partition when nothing arrives for idleCheck and its log start has
	// reached the end of the range: everything left above the read was
	// deleted mid-run.
	WarnLost func(partition int32, next, start int64)
	// AllowTopics, when non-empty, restricts the replay destinations: a
	// record whose route names a topic outside the list stops the replay
	// with an error before that record is published, on every path. Nil
	// allows every topic a route names.
	AllowTopics []string
	// SkipMissingRoute, when set, is called for every record whose route
	// cannot be resolved — it has no offsetkeeper.source.topic header —
	// instead of stopping the replay: the record is not published, its
	// checkpoint moves past it, and the run goes on. Skipped records do not
	// count towards Limit and Rate does not pace them. A record the
	// allow-list refuses is not skipped.
	SkipMissingRoute func(entry Entry)
}

// warnRetentionLost calls fn once per partition, in partition order, whose
// checkpoint is below the retained log start: the [checkpoint, start) offsets
// the replay would have resumed at are gone. An unset checkpoint (-1) is a
// first replay and warns nothing, and a checkpoint at or above start lost
// nothing; a partition the start offsets do not know reads as start 0 and
// warns nothing either.
func warnRetentionLost(rr replayRanges, fn func(partition int32, checkpoint, start int64)) {
	parts := make([]int32, 0, len(rr.saved))
	for p, saved := range rr.saved {
		if saved >= 0 && saved < rr.start[p] {
			parts = append(parts, p)
		}
	}
	slices.Sort(parts)
	for _, p := range parts {
		fn(p, rr.saved[p], rr.start[p])
	}
}

// checkReplayRanges refuses a bulk replay when any partition's range is an
// anomaly the preview reports: a checkpoint past the log end, or bounds that
// disagree about the partition. The classification is the preview's own
// ([previewRanges]), so a live replay and -dry-run never disagree about which
// checkpoints are impossible. It returns the first anomaly in partition order,
// before any publish or commit; a checkpoint at the end is caught up, not an
// anomaly.
func checkReplayRanges(rr replayRanges, topic string) error {
	for _, pr := range previewRanges(rr) {
		switch pr.Status {
		case PreviewPastEnd:
			return fmt.Errorf("dlq: %s partition %d: replay checkpoint %d is past the log end %d; reconcile the replay group before replaying", topic, pr.Partition, pr.Saved, pr.End)
		case PreviewInconsistent:
			saved := "unset"
			if pr.HasSaved {
				saved = strconv.FormatInt(pr.Saved, 10)
			}
			return fmt.Errorf("dlq: %s partition %d: the replay range is inconsistent (start %d, end %d, checkpoint %s); reconcile the replay group before replaying", topic, pr.Partition, pr.Start, pr.End, saved)
		}
	}
	return nil
}

// errReplayLimit stops the read at the limit; ReplayAllOpts turns it into a
// clean end with the count replayed so far.
var errReplayLimit = errors.New("dlq: replay limit reached")

// ReplayAll re-produces every record not yet replayed (tracked by consumer
// group "offsetkeeper-replay."+topic) and returns how many it replayed. The
// group's offset moves only after the produce is acked, so a failure leaves the
// failed record, and everything after it, for the next call. Like
// [ReplayAllOpts], it refuses the run before publishing or committing anything
// on any partition when a checkpoint is past the log end or a partition's
// range is inconsistent — the anomalies -dry-run reports; a checkpoint at the
// end is caught up and stays a clean success.
func ReplayAll(ctx context.Context, cl *kgo.Client, topic string) (int, error) {
	return ReplayAllOpts(ctx, cl, topic, ReplayOpts{})
}

// ReplayAllOpts is ReplayAll bounded by opts: it stops after Limit records
// when Limit is above 0, and spaces the record publishes to at most Rate
// per second when Rate is above 0. AllowTopics restricts the destinations and
// SkipMissingRoute decides what a record with no offsetkeeper.source.topic
// header does. Stopping at the limit is not an error: the checkpoint of
// every replayed record has moved, so the next call resumes at the following
// record. It refuses the run before publishing or committing anything on any
// partition when [checkReplayRanges] finds a past-end or inconsistent range —
// the same classification -dry-run uses — so a healthy partition is never
// written while an impossible one stands.
func ReplayAllOpts(ctx context.Context, cl *kgo.Client, topic string, opts ReplayOpts) (int, error) {
	rr, err := fetchReplayRanges(ctx, cl, topic)
	if err != nil {
		return 0, err
	}
	// An impossible checkpoint is refused before the retention warning or any
	// publish: the run does not happen, so it has nothing to warn about.
	if err := checkReplayRanges(rr, topic); err != nil {
		return 0, err
	}
	if opts.WarnCheckpoint != nil {
		warnRetentionLost(rr, opts.WarnCheckpoint)
	}
	group := "offsetkeeper-replay." + topic
	adm := kadm.NewClient(cl)
	var interval time.Duration
	if opts.Rate > 0 {
		interval = time.Second / time.Duration(opts.Rate)
	}
	var last time.Time // when the previous publish started; the zero value paces nothing
	n := 0
	err = read(ctx, cl, topic, rr.from, rr.end, opts.WarnLost, func(r *kgo.Record) error {
		e := decode(r)
		if e.SourceTopic == "" && opts.SkipMissingRoute != nil {
			// Nothing to publish, so nothing to pace; the checkpoint below
			// still moves past the record.
			opts.SkipMissingRoute(e)
		} else {
			// Pace from just before the previous publish, so the produce and
			// commit round trips do not stretch the interval. The first record
			// publishes at once and nothing waits after the last.
			if interval > 0 && n > 0 {
				if wait := time.Until(last.Add(interval)); wait > 0 {
					timer := time.NewTimer(wait)
					select {
					case <-ctx.Done():
						timer.Stop()
						return ctx.Err()
					case <-timer.C:
					}
				}
			}
			last = time.Now()
			if err := replay(ctx, cl, e, opts.AllowTopics); err != nil {
				return err
			}
			n++
		}
		// Per record, not per batch: a crash replays at most the one record
		// that was acked but not yet committed.
		if err := commitCheckpoint(ctx, cl, adm, group, topic, r.Partition, r.Offset+1); err != nil {
			return fmt.Errorf("dlq: commit %s for %s/%d offset %d: %w", group, topic, r.Partition, r.Offset, err)
		}
		if opts.Limit > 0 && n >= opts.Limit {
			return errReplayLimit
		}
		return nil
	})
	if errors.Is(err, errReplayLimit) {
		return n, nil
	}
	return n, err
}

// commitCheckpoint commits the replay group's checkpoint for one partition of
// topic and returns nil only when every result for that partition is a code 0.
// A reply may repeat a partition, so an error among its results is the verdict
// even when a success follows it, in either order; kadm's reply map keeps only
// the last result per partition and would miss an error before a success. A
// reply without the partition is an error too. The reply judged is the one the
// commit finally returns: the client retries a coordinator migration
// internally, and only the reply that ends those retries reaches here.
func commitCheckpoint(ctx context.Context, cl *kgo.Client, adm *kadm.Client, group, topic string, partition int32, at int64) error {
	md, err := adm.Metadata(ctx, topic)
	if err != nil {
		return fmt.Errorf("metadata for %s: %w", topic, err)
	}
	d, ok := md.Topics[topic]
	if !ok {
		return fmt.Errorf("%s: no metadata", topic)
	}
	if d.Err != nil {
		return d.Err
	}
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = group
	t := kmsg.NewOffsetCommitRequestTopic()
	t.Topic, t.TopicID = topic, [16]byte(d.ID)
	p := kmsg.NewOffsetCommitRequestTopicPartition()
	p.Partition, p.Offset, p.LeaderEpoch = partition, at, -1
	t.Partitions = append(t.Partitions, p)
	req.Topics = append(req.Topics, t)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return err
	}
	var found bool
	var verdict error
	for _, rt := range resp.Topics {
		if rt.Topic != "" && rt.Topic != topic || rt.Topic == "" && rt.TopicID != [16]byte(d.ID) {
			continue
		}
		for _, rp := range rt.Partitions {
			if rp.Partition != partition {
				continue
			}
			found = true
			if e := kerr.ErrorForCode(rp.ErrorCode); e != nil && verdict == nil {
				verdict = e
			}
		}
	}
	if !found {
		return errors.New("partition missing in commit response")
	}
	return verdict
}
