package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// Run wraps cfg.Handler in the engine's tracker, records the engine's Hooks,
// starts the diagnosis ticker and the independent broker reader client, and
// runs offsetkeeper.Run. It prints a start line, one diagnosis line per tick
// for every partition that shows a stall signal, and a final line when Run
// returns. It returns offsetkeeper.Run's error unchanged. The caller's cfg is
// not modified; the handler and logger are replaced on Run's own copy.
func (e *Engine) Run(ctx context.Context, cfg offsetkeeper.Config) error {
	cfg.Handler = e.wrap(cfg.Handler)
	if cfg.Logger == nil {
		// The library logs handler errors, which can carry record data; the
		// example withholds them and diagnoses from hooks, wrapper and reads.
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	e.mu.Lock()
	e.topics = slices.Clone(cfg.Topics)
	e.group = cfg.Group
	if e.parts == nil {
		e.parts = map[partKey]*partState{}
	}
	if e.reads == nil {
		e.reads = map[partKey]*readState{}
	}
	e.mu.Unlock()

	reader, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	if err != nil {
		return err
	}
	e.reader = reader // set before the ticker starts; read-only afterwards
	defer reader.Close()

	e.emitf("started: group=%s topics=%s tick=%s stall-after=%s max-open=%d",
		cfg.Group, strings.Join(cfg.Topics, ","), e.tickOr(), e.stallAfterOr(), e.maxOpenOr())

	e.done = make(chan struct{})
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		e.loop(ctx)
	}()
	err = offsetkeeper.Run(ctx, cfg)
	e.finish(err)
	return err
}

// loop is the ticker goroutine. It stops when Run's ctx is done or Run has
// returned (done); Run's finish waits for it, so every goroutine has an owner.
func (e *Engine) loop(ctx context.Context) {
	t := time.NewTicker(e.tickOr())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.done:
			return
		case <-t.C:
			e.observe(ctx)
		}
	}
}

// observe reads the broker independently of the consumer, merges the result
// into the last known values, and prints one diagnosis line per partition
// with a signal. The reads happen without the lock; merging and printing hold
// it. A partition with no signal prints nothing: absence of events is not a
// stall, and a quiet healthy partition stays quiet.
func (e *Engine) observe(ctx context.Context) {
	e.mu.Lock()
	topics := slices.Clone(e.topics)
	ended := e.ended
	e.mu.Unlock()
	if ended || len(topics) == 0 || e.reader == nil {
		return
	}
	now := time.Now()
	e.ticks.Add(1)
	ends, endsTop := listEnds(ctx, e.reader, topics)
	ckpts, ckptsTop := listCheckpoints(ctx, e.reader, e.group, topics)

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ended {
		return
	}
	e.mergeReads(now, ends, endsTop, ckpts, ckptsTop)
	keys := make([]partKey, 0, len(e.parts))
	for pk := range e.parts {
		keys = append(keys, pk)
	}
	slices.SortFunc(keys, func(a, b partKey) int {
		if c := strings.Compare(a.topic, b.topic); c != 0 {
			return c
		}
		return int(a.partition - b.partition)
	})
	for _, pk := range keys {
		if line, ok := e.diagnose(pk, now); ok {
			e.emit(line)
		}
	}
}

// mergeReads folds one round of independent reads into the last known values.
// A failed read keeps the last known value and starts or continues the
// failure streak; a success refreshes the value and ends the streak. It is
// called under mu.
func (e *Engine) mergeReads(now time.Time, ends map[partKey]offsetRead, endsTop bool, ckpts map[partKey]offsetRead, ckptsTop bool) {
	keys := make([]partKey, 0, len(ends)+len(ckpts))
	seen := map[partKey]bool{}
	for pk := range ends {
		if !seen[pk] {
			seen[pk] = true
			keys = append(keys, pk)
		}
	}
	for pk := range ckpts {
		if !seen[pk] {
			seen[pk] = true
			keys = append(keys, pk)
		}
	}
	for _, pk := range keys {
		rs := e.reads[pk]
		if rs == nil {
			rs = &readState{}
			e.reads[pk] = rs
		}
		if v, ok := ends[pk]; endsTop && ok && !v.err {
			rs.end, rs.endEver, rs.endAt, rs.endOK, rs.endFail = v.val, true, now, true, time.Time{}
		} else {
			// The call failed, or the partition is missing from a successful
			// call: ListOffsets needs a leader, so that is a failure for it.
			if rs.endFail.IsZero() {
				rs.endFail = now
			}
			rs.endOK = false
		}
		v, ok := ckpts[pk]
		switch {
		case !ckptsTop:
			// The whole call failed.
			if rs.ckptFail.IsZero() {
				rs.ckptFail = now
			}
			rs.ckptOK = false
		case !ok:
			// A successful call without this partition: no commit yet.
			rs.ckpt, rs.ckptEver, rs.ckptAt, rs.ckptHas, rs.ckptOK, rs.ckptFail = 0, true, now, false, true, time.Time{}
		case v.err:
			if rs.ckptFail.IsZero() {
				rs.ckptFail = now
			}
			rs.ckptOK = false
		default:
			if v.val >= 0 {
				if !rs.ckptHas || rs.ckpt != v.val {
					rs.ckptSince = now
				}
				rs.ckpt, rs.ckptEver, rs.ckptAt, rs.ckptHas, rs.ckptOK, rs.ckptFail = v.val, true, now, true, true, time.Time{}
			} else {
				// A successful read with no commit: the checkpoint is none.
				rs.ckpt, rs.ckptEver, rs.ckptAt, rs.ckptHas, rs.ckptOK, rs.ckptFail = 0, true, now, false, true, time.Time{}
			}
		}
	}
}

// diagnose returns the diagnosis line for pk and whether it has a signal.
// The rules are conservative by design:
//
//   - an open handler is reported only while the wrapper sees it open, and
//     what happens after it returns stays unknown;
//   - a commit is confirmed only by a successful OnCommit;
//   - a settle without a confirmed commit says unknown why: a lower unsettled
//     offset, a still-running batch commit, or lost ownership;
//   - a failed commit attempt is ambiguous: it may or may not have been
//     applied, on every path;
//   - a retry is reported as the wait it announced, never as the current
//     stage: the wait may have elapsed into a handler, a DLQ write or a
//     cancellation;
//   - a failed handler return with no event since says unknown: a DLQ write
//     may be in progress, or Run may be stopping. MaxAttempts=1 and Permanent
//     skip the last OnRetry, so no retry event does not mean no failure;
//   - a checkpoint ahead of the last confirmed commit may be an in-flight
//     commit or another member: ownership is unknown;
//   - read failures are shown with the last known value marked stale.
//
// It is called under mu.
func (e *Engine) diagnose(pk partKey, now time.Time) (string, bool) {
	ps := e.parts[pk]
	rs := e.reads[pk]
	if ps == nil || rs == nil {
		return "", false
	}
	stall := e.stallAfterOr()
	cutoff := now.Add(-stall)
	var diags, actions []string

	// Open handlers: the wrapper's direct evidence of a running handler.
	for k, oi := range ps.open {
		if oi.start.After(cutoff) {
			continue // too young to call a stall
		}
		diags = append(diags, fmt.Sprintf("handler open at offset %d for %s (attempt %d): what it waits on and whether the stall is here: unknown",
			k.offset, now.Sub(oi.start).Round(time.Millisecond), oi.attempts))
		actions = append(actions, "inspect what the handler waits on downstream")
	}

	// A failed commit attempt: ambiguous on every path, never resolved here.
	if cf := ps.commitFail; cf != nil {
		diags = append(diags, fmt.Sprintf("commit of %d failed at %s: outcome ambiguous, it may or may not have been applied",
			cf.offset, cf.at.Format(time.RFC3339)))
		actions = append(actions, "read the group checkpoint before intervening; do not replay on this evidence")
	}

	// A settle without a confirmed commit behind it. The bounded settle
	// history is scanned, not just the last settle: lanes settle in
	// parallel, so a lower offset can settle after a higher one and the
	// last settle alone can miss the gap signal.
	if s, ok := ps.unsettledSettle(cutoff); ok {
		settledBy := "settled"
		if s.dead {
			settledBy = "settled by a DLQ ack"
		}
		if k, oi, ok := ps.openBelow(s.offset); ok {
			diags = append(diags, fmt.Sprintf("%s at offset %d at %s without a confirmed commit: offset %d has an open handler (for %s) blocking the prefix",
				settledBy, s.offset, s.at.Format(time.RFC3339), k.offset, now.Sub(oi.start).Round(time.Millisecond)))
		} else {
			diags = append(diags, fmt.Sprintf("%s at offset %d at %s without a confirmed commit: unknown why - a lower offset unsettled, the batch commit still running, or ownership lost",
				settledBy, s.offset, s.at.Format(time.RFC3339)))
		}
		actions = append(actions, "read the group checkpoint before intervening")
	}

	// The latest event chain: a retry, or a failed return with nothing since.
	// While the announced wait still stands and no handler is open, the record
	// is waiting it out; once the wait has elapsed, wall time proves nothing:
	// the record may be in a handler (the wrapper would show it), a DLQ write,
	// or a cancellation, and the line says unknown.
	if r := ps.lastRetry; r != nil && r.at.Before(cutoff) && len(ps.open) == 0 &&
		(ps.lastSettle == nil || ps.lastSettle.at.Before(r.at)) &&
		!(ps.committedOK && ps.commitAt.After(r.at)) {
		elapsed := now.Sub(r.at)
		if elapsed < r.backoff {
			diags = append(diags, fmt.Sprintf("attempt %d failed at %s: waiting out the announced %s backoff (%s elapsed); no handler is open",
				r.attempt, r.at.Format(time.RFC3339), r.backoff, elapsed.Round(time.Millisecond)))
			actions = append(actions, "let the announced wait stand; if no event follows it, say unknown and inspect the stage")
		} else {
			diags = append(diags, fmt.Sprintf("attempt %d failed at %s; the announced %s wait has elapsed: stage now (handler, DLQ write, or cancelled): unknown",
				r.attempt, r.at.Format(time.RFC3339), r.backoff))
			actions = append(actions, "say unknown; inspect the execution mode and downstream latency")
		}
	}
	if o, ok := ps.lastOutcome(); ok && !o.ok && o.returned.Before(cutoff) && len(ps.open) == 0 &&
		(ps.lastRetry == nil || ps.lastRetry.at.Before(o.returned)) &&
		(ps.lastSettle == nil || ps.lastSettle.at.Before(o.returned)) &&
		!(ps.committedOK && ps.commitAt.After(o.returned)) {
		diags = append(diags, fmt.Sprintf("handler returned failed at %s; no retry, settle or commit since: stage unknown - a DLQ write may be in progress, or Run may be stopping",
			o.returned.Format(time.RFC3339)))
		actions = append(actions, "say unknown; read the group checkpoint before intervening")
	}

	// A checkpoint ahead of the last confirmed commit: an in-flight commit or
	// another member. Only once the value has stood for stallAfter, so a
	// commit whose OnCommit has not fired yet is not called another member's.
	if rs.ckptEver && rs.ckptHas && now.Sub(rs.ckptSince) > stall {
		mine := int64(-1)
		if ps.committedOK {
			mine = ps.committed
		}
		if rs.ckpt > mine {
			diags = append(diags, fmt.Sprintf("checkpoint %d is ahead of the last confirmed commit %s: a commit in flight or another member owns this partition: unknown",
				rs.ckpt, commitStr(ps)))
			actions = append(actions, "read the group and the checkpoint before acting")
		}
	}

	// Read failures, with the last known value marked stale.
	if !rs.endOK && !rs.endFail.IsZero() && now.Sub(rs.endFail) > stall {
		if rs.endEver {
			diags = append(diags, fmt.Sprintf("end offset read failed: last known %d at %s is stale; what is waiting: unknown",
				rs.end, rs.endAt.Format(time.RFC3339)))
		} else {
			diags = append(diags, "end offset read failed on every attempt: what is waiting: unknown")
		}
		actions = append(actions, "say unknown: the broker state is unreadable")
	}
	if !rs.ckptOK && !rs.ckptFail.IsZero() && now.Sub(rs.ckptFail) > stall {
		switch {
		case rs.ckptHas:
			diags = append(diags, fmt.Sprintf("checkpoint read failed: last known %d at %s is stale; durable progress: unknown",
				rs.ckpt, rs.ckptAt.Format(time.RFC3339)))
		case rs.ckptEver:
			diags = append(diags, "checkpoint read failed: the group has no committed offset and the read no longer works; durable progress: unknown")
		default:
			diags = append(diags, "checkpoint read failed on every attempt: durable progress: unknown")
		}
		actions = append(actions, "say unknown: the broker state is unreadable")
	}

	if e.overflow {
		diags = append(diags, "observations incomplete (a tracker bound was hit): unknown")
	}
	if len(diags) == 0 {
		return "", false
	}
	return e.format(pk, ps, rs, now, diags, actions), true
}

func commitStr(ps *partState) string {
	if ps.committedOK {
		return fmt.Sprint(ps.committed)
	}
	return "none"
}

// format builds one diagnosis line. It is called under mu.
func (e *Engine) format(pk partKey, ps *partState, rs *readState, now time.Time, diags, actions []string) string {
	committed := commitStr(ps)
	ckpt := "unreadable"
	switch {
	case !rs.ckptOK && !rs.ckptFail.IsZero():
		if rs.ckptHas {
			ckpt = fmt.Sprintf("read-failed(stale=%d,last-ok=%s)", rs.ckpt, ago(rs.ckptAt, now))
		} else {
			ckpt = "read-failed"
		}
	case rs.ckptOK && rs.ckptHas:
		ckpt = fmt.Sprint(rs.ckpt)
	case rs.ckptOK:
		ckpt = "none"
	}
	end := "unreadable"
	switch {
	case !rs.endOK && !rs.endFail.IsZero():
		if rs.endEver {
			end = fmt.Sprintf("read-failed(stale=%d,last-ok=%s)", rs.end, ago(rs.endAt, now))
		} else {
			end = "read-failed"
		}
	case rs.endOK:
		end = fmt.Sprint(rs.end)
	}
	lag := "?"
	if rs.endOK && rs.ckptHas {
		lag = fmt.Sprint(rs.end - rs.ckpt)
	}
	idle := "never"
	if !ps.lastEvent.IsZero() {
		idle = ago(ps.lastEvent, now)
	}
	var opens []string
	for k, oi := range ps.open {
		opens = append(opens, fmt.Sprintf("offset %d age %s attempts %d", k.offset, ago(oi.start, now), oi.attempts))
	}
	slices.Sort(opens)
	open := "none"
	if len(opens) > 0 {
		open = strings.Join(opens, ",")
	}
	return fmt.Sprintf("%s %s/%d: committed=%s checkpoint=%s end=%s lag=%s idle=%s open=%s | %s | action: %s",
		now.Format(time.RFC3339), pk.topic, pk.partition, committed, ckpt, end, lag, idle, open,
		strings.Join(diags, "; "), strings.Join(dedup(actions), "; "))
}

// ago ages t against now, whole milliseconds.
func ago(t, now time.Time) string {
	return now.Sub(t).Round(time.Millisecond).String()
}

// dedup removes repeated actions, keeping order.
func dedup(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := in[:0]
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// finish marks the Run ended, stops the ticker and waits for it, then prints
// the final line with what Run returned. The error is classified, never
// printed: Run's errors can wrap handler errors, which can carry record data.
func (e *Engine) finish(err error) {
	e.mu.Lock()
	e.ended = true
	openAtEnd, overflow, commitSeen := e.openCnt, e.overflow, e.commitSeen
	e.mu.Unlock()

	close(e.done)
	e.wg.Wait()

	e.mu.Lock()
	defer e.mu.Unlock()
	var dl *kgo.ErrDataLoss
	reset := errors.As(err, &dl)
	var confirmed []string
	for pk, ps := range e.parts {
		if ps.committedOK {
			confirmed = append(confirmed, fmt.Sprintf("%s/%d=%d", pk.topic, pk.partition, ps.committed))
		}
	}
	slices.Sort(confirmed)
	confirmedStr := "none"
	if len(confirmed) > 0 {
		confirmedStr = strings.Join(confirmed, ",")
	}
	openStr := fmt.Sprintf("%d (still running or abandoned: unknown)", openAtEnd)
	if overflow {
		openStr += " [observations incomplete]"
	}
	var line string
	switch {
	case err == nil:
		line = fmt.Sprintf("Run ended cleanly; confirmed commits: %s; open handlers at end: %s", confirmedStr, openStr)
	case reset:
		line = fmt.Sprintf("Run ended on a log reset; preserve evidence, reconcile the group's committed offsets, then restart; open handlers at end: %s; confirmed commits: %s", openStr, confirmedStr)
	default:
		commitNote := ""
		if commitSeen {
			commitNote = "; a commit attempt failed: its outcome is ambiguous, it may or may not have been applied"
		}
		line = fmt.Sprintf("Run ended with an error (details withheld: they may contain record data)%s; unsettled records are redelivered; read the group checkpoint before restarting; open handlers at end: %s; commit failure seen: %t; confirmed commits: %s", commitNote, openStr, commitSeen, confirmedStr)
	}
	e.emit(line)
}

func (e *Engine) emit(line string) {
	if e.out == nil {
		fmt.Println(line)
		return
	}
	e.out(line)
}

func (e *Engine) emitf(format string, args ...any) {
	e.emit(fmt.Sprintf(format, args...))
}

func (e *Engine) tickOr() time.Duration {
	if e.tick > 0 {
		return e.tick
	}
	return 5 * time.Second
}

func (e *Engine) stallAfterOr() time.Duration {
	if e.stallAfter > 0 {
		return e.stallAfter
	}
	return 5 * time.Second
}
