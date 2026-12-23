package main

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// maxPartitions caps the distinct partitions counts and reads retain; a
// partition past the cap is refused and counted by Dropped.
const maxPartitions = 1024

// Tracker wraps an offsetkeeper.Handler and counts hook events so a caller
// can see what a stalled consumer is doing. It owns no goroutine: the caller
// runs offsetkeeper.Run and calls Snapshot from its own loop. Safe for
// concurrent use; the mutex is never held across a handler call, a hook
// body, a broker read or any output.
type Tracker struct {
	// MaxOpen bounds the open attempts tracked at once; 0 means 1024.
	// Attempts past the bound still run and are counted by Dropped.
	MaxOpen int

	topics  []string
	group   string
	brokers []string
	opts    []kgo.Opt // the caller's ClientOpts, applied to every read

	mu          sync.Mutex
	open        map[uint64]attempt
	nextAttempt uint64 // the next attempt id, incremented under mu
	dropped     int    // facts the bounds refused to record
	counts      map[partKey]counts
	reads       map[partKey]readPair
}

// attempt is one handler attempt. The map key is its id: an incrementing
// counter under the mutex, so two attempts of one record never collide,
// even when their clocks read the same time.
type attempt struct {
	topic     string
	partition int32
	offset    int64
	start     time.Time
}

type partKey struct {
	topic     string
	partition int32
}

// counts are facts the events prove; a failed commit is counted, never
// judged: its outcome is ambiguous. dropped counts handler attempts the
// bound refused for this partition.
type counts struct {
	settled, retried, committed, commitFailed, dropped int
}

// NewTracker returns a tracker for the config's topics and group; the reads
// use the config's brokers with its ClientOpts, so TLS and SASL apply.
func NewTracker(cfg offsetkeeper.Config) *Tracker {
	return &Tracker{
		topics:  slices.Clone(cfg.Topics),
		group:   cfg.Group,
		brokers: slices.Clone(cfg.Brokers),
		opts:    slices.Clone(cfg.ClientOpts),
		open:    map[uint64]attempt{},
		counts:  map[partKey]counts{},
		reads:   map[partKey]readPair{},
	}
}

// Wrap puts the tracker around h: each entry opens an attempt closed by
// defer, so a panic or Goexit removes its own entry and keeps its meaning.
// The wrapper never changes what the handler sees or returns, never stores
// its error.
func (t *Tracker) Wrap(h offsetkeeper.Handler) offsetkeeper.Handler {
	return func(ctx context.Context, r *kgo.Record) error {
		id, ok := t.begin(r)
		if !ok {
			return h(ctx, r)
		}
		defer t.end(id)
		return h(ctx, r)
	}
}

// begin registers one attempt and returns its id. The bound refuses the
// attempt without tracking it; the id increments under the mutex, so it is
// unique per attempt whatever the clock reads.
func (t *Tracker) begin(r *kgo.Record) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	max := t.MaxOpen
	if max <= 0 {
		max = 1024
	}
	if len(t.open) >= max {
		t.countDropped(partKey{r.Topic, r.Partition})
		return 0, false
	}
	t.nextAttempt++
	t.open[t.nextAttempt] = attempt{r.Topic, r.Partition, r.Offset, time.Now()}
	return t.nextAttempt, true
}

func (t *Tracker) end(id uint64) {
	t.mu.Lock()
	delete(t.open, id)
	t.mu.Unlock()
}

// countDropped records one fact a bound refused: the total always, and the
// partition's own count when that partition fits in counts. The mutex is
// held.
func (t *Tracker) countDropped(k partKey) {
	t.dropped++
	c, ok := t.counts[k]
	c.dropped++
	if ok || len(t.counts) < maxPartitions {
		t.counts[k] = c
	}
}

// Dropped reports how many facts the bounds refused to record: handler
// attempts past MaxOpen and partitions past maxPartitions. Attempt drops
// also count per partition in the facts' dropped.
func (t *Tracker) Dropped() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.dropped
}

// Hooks counts the events, composed with base: the counter runs first, then
// base's hook if it has one, so the caller's hooks keep running. The copy of
// base carries OnWindowFull and OnDrain through. Event errors are never
// stored: they can carry record data.
func (t *Tracker) Hooks(base offsetkeeper.Hooks) offsetkeeper.Hooks {
	h := base
	h.OnSettled = func(ev offsetkeeper.SettleEvent) {
		t.bump(ev.Topic, ev.Partition, func(c *counts) { c.settled++ })
		if base.OnSettled != nil {
			base.OnSettled(ev)
		}
	}
	h.OnRetry = func(ev offsetkeeper.RetryEvent) {
		t.bump(ev.Topic, ev.Partition, func(c *counts) { c.retried++ })
		if base.OnRetry != nil {
			base.OnRetry(ev)
		}
	}
	h.OnCommit = func(ev offsetkeeper.CommitEvent) {
		t.bump(ev.Topic, ev.Partition, func(c *counts) {
			if ev.Err == nil {
				c.committed++
			} else {
				c.commitFailed++
			}
		})
		if base.OnCommit != nil {
			base.OnCommit(ev)
		}
	}
	return h
}

func (t *Tracker) bump(topic string, partition int32, f func(*counts)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := partKey{topic, partition}
	if _, ok := t.counts[k]; !ok && len(t.counts) >= maxPartitions {
		t.countDropped(k)
		return
	}
	c := t.counts[k]
	f(&c)
	t.counts[k] = c
}

// facts are what one Snapshot proves about one partition. Lag is set only
// when both reads are fresh and the group has a checkpoint. Facts never
// state a cause and never promise anything about redelivery.
type facts struct {
	open       []openFact
	counts     counts
	end        readFact
	checkpoint readFact
	lag        int64
	hasLag     bool
}

type openFact struct {
	offset int64
	age    time.Duration
}

// readFact: fresh reports this snapshot's read succeeded for the partition;
// last is the time of the last good read, zero if there was none. A stale
// value is never shown as current.
type readFact struct {
	value int64
	fresh bool
	last  time.Time
}

type readPair struct{ end, checkpoint readFact }

const snapshotTimeout = 5 * time.Second

// Snapshot reads the end offsets and the group's checkpoints with its own
// 5s timeout and a client built from the config's brokers and ClientOpts,
// and returns one facts per partition with a known fact: hook counts, read
// history or an open attempt. Hook-only partitions are included even when
// no read ever succeeded for them. The mutex is held only to copy state and
// record last-good times; no output happens under it.
func (t *Tracker) Snapshot(ctx context.Context) map[partKey]facts {
	ctx, cancel := context.WithTimeout(ctx, snapshotTimeout)
	defer cancel()
	// A client we cannot build reads as no read at all; the error is not
	// stored or returned: it can name the caller's TLS and SASL settings.
	var ends, cks map[partKey]int64
	if cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(t.brokers...)}, t.opts...)...); err == nil {
		defer cl.Close()
		ends, cks = readBroker(ctx, cl, t.group, t.topics)
	}

	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	// Store only last-good values; a partition's presence in ends/cks is
	// this round's freshness, so a failed or missing read keeps the last.
	// A partition past the cap is refused and counted.
	for pk, v := range ends {
		rp, ok := t.reads[pk]
		if !ok && len(t.reads) >= maxPartitions {
			t.countDropped(pk)
			continue
		}
		rp.end = readFact{value: v, last: now}
		t.reads[pk] = rp
	}
	for pk, v := range cks {
		rp, ok := t.reads[pk]
		if !ok && len(t.reads) >= maxPartitions {
			t.countDropped(pk)
			continue
		}
		rp.checkpoint = readFact{value: v, last: now}
		t.reads[pk] = rp
	}
	out := make(map[partKey]facts)
	for pk, c := range t.counts {
		out[pk] = facts{counts: c}
	}
	for pk, rp := range t.reads {
		f := out[pk]
		f.end, f.checkpoint = rp.end, rp.checkpoint
		_, f.end.fresh = ends[pk]
		_, f.checkpoint.fresh = cks[pk]
		f.hasLag = f.end.fresh && f.checkpoint.fresh && f.checkpoint.value >= 0
		if f.hasLag {
			f.lag = f.end.value - f.checkpoint.value
		}
		out[pk] = f
	}
	for _, a := range t.open {
		pk := partKey{a.topic, a.partition}
		f := out[pk]
		f.open = append(f.open, openFact{a.offset, now.Sub(a.start)})
		out[pk] = f
	}
	return out
}

// readBroker reads the end offsets and the group's checkpoints with one
// client independent of the consumer: a snapshot must keep working while the
// consumer is stuck. A partition is present only when its read succeeded; a
// failed call, a missing partition or an error all leave it out, so it reads
// as not fresh and ages its last good value.
func readBroker(ctx context.Context, cl *kgo.Client, group string, topics []string) (ends, cks map[partKey]int64) {
	adm := kadm.NewClient(cl)
	if resp, err := adm.ListEndOffsets(ctx, topics...); err == nil {
		ends = make(map[partKey]int64, len(resp))
		for t, ps := range resp {
			for p, o := range ps {
				if o.Err == nil {
					ends[partKey{t, p}] = o.Offset
				}
			}
		}
	}
	if resp, err := adm.FetchOffsets(ctx, group); err == nil {
		cks = make(map[partKey]int64)
		for _, t := range topics {
			for p, o := range resp[t] {
				if o.Err == nil {
					cks[partKey{t, p}] = o.At
				}
			}
		}
	}
	return
}

// formatFacts renders one partition's facts as one line: no cause, no
// promise, no key, value or error text. committed is a count of commit
// events, never an offset. An unknown read ages with the time of its last
// good read. The caller prints the line outside any lock.
func formatFacts(now time.Time, pk partKey, f facts) string {
	open := "none"
	if len(f.open) > 0 {
		parts := make([]string, len(f.open))
		for i, o := range f.open {
			parts[i] = fmt.Sprintf("offset %d age %s", o.offset, o.age.Round(time.Millisecond))
		}
		open = strings.Join(parts, ",")
	}
	lag := "unknown"
	if f.hasLag {
		lag = strconv.FormatInt(f.lag, 10)
	}
	read := func(r readFact, checkpoint bool) string {
		switch {
		case r.fresh && checkpoint && r.value < 0:
			return "none"
		case r.fresh:
			return strconv.FormatInt(r.value, 10)
		case !r.last.IsZero():
			return fmt.Sprintf("unknown(last-good %s)", r.last.Format(time.RFC3339))
		default:
			return "unknown(no good read)"
		}
	}
	return fmt.Sprintf("%s %s/%d: open=%s checkpoint=%s end=%s lag=%s settled=%d retried=%d commit-events=%d commit-failed=%d dropped=%d",
		now.Format(time.RFC3339), pk.topic, pk.partition, open,
		read(f.checkpoint, true), read(f.end, false), lag,
		f.counts.settled, f.counts.retried, f.counts.committed, f.counts.commitFailed, f.counts.dropped)
}
