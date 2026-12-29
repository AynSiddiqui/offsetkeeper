package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/dlq"
)

// dlqTimeout cancels the context of one dead letter's produce; kgo fails the
// record, and on a streaming dead letter Run sees the error only once that is
// safe, which can be later; on the batch paths one timer ends the wait
// regardless (see deadLetterBatch). Without it kgo retries a retriable produce error (for example NOT_ENOUGH_REPLICAS) forever, which would hold the poll gate past the
// rebalance timeout with nothing returned. With Config.HoldDLQ on a streaming
// path it is the deadline after which the dead letter is held instead of
// failing: the produce stays outstanding and the era ends the wait. A var only
// so tests can shorten it.
var dlqTimeout = 30 * time.Second

// errNoDeadLetterReply is the outcome of a batch dead-letter produce the DLQ
// never answered: the wait, bounded at dlqTimeout plus commitTimeout from its
// start, ended without one. The produce may still be answered, and the dead
// letter may still be written; the source offset is not committed
// (docs/CONTRACT.md, guarantee 3).
var errNoDeadLetterReply = fmt.Errorf("no reply in time, so the dead letter may still be written: %w", context.DeadlineExceeded)

// deadLetter produces src to Config.DLQTopic on the consumer's own client and
// returns only after the broker acked it. The ack is what settles src: Run
// commits past src only after this returns nil. Only a successful reply
// settles: a failed reply never settles; after the deadline it is not retried
// either.
//
// A produce an outage transiently fails is tried again within the timeout, with
// a fresh record each time, so a dead letter can be written twice; the last
// error is returned if the timeout ends first. A fatal code, an unknown topic
// and kgo's own retry or timeout limit fail as fast as before.
//
// The batch paths bound one dead letter's wait: a produce already sent cannot
// be failed safely, so one timer ends the wait — an answer that never comes, a
// failing sibling lane or a shutdown included — while what Run itself returns
// can still be a sibling lane's error, or nil at a shutdown whose cleanup
// succeeds: see deadLetterBatch. With Config.HoldDLQ and a streaming record, a
// dead letter the DLQ has not acked by the timeout is held instead: see
// deadLetterHold.
func (w *worker) deadLetter(ctx context.Context, it *item, attempts int, herr error) error {
	switch {
	case w.cfg.HoldDLQ && it.ended != nil:
		return w.deadLetterHold(ctx, it, attempts, herr)
	case it.ended == nil:
		// The batch paths; Run rejects HoldDLQ there, so the cases do not overlap.
		return w.deadLetterBatch(ctx, it.rec, attempts, herr)
	default:
		return w.deadLetterDeadline(ctx, it.rec, attempts, herr)
	}
}

// deadLetterDeadline is the streaming dead letter: deadLetterLoop with no
// bound of its own, producing directly on the caller's goroutine as before. A
// timer logs one Warn if it is still unanswered at the deadline: log only.
func (w *worker) deadLetterDeadline(ctx context.Context, src *kgo.Record, attempts int, herr error) error {
	logged := make(chan struct{})
	warn := time.AfterFunc(dlqTimeout, func() {
		defer close(logged)
		w.cfg.Logger.Warn("offsetkeeper: dead letter unanswered at its deadline, no acknowledgement has arrived and the dead letter may still be written",
			"topic", src.Topic, "partition", src.Partition, "offset", src.Offset, "dlq_topic", w.dlqTopic())
	})
	defer func() {
		if !warn.Stop() {
			<-logged // the line is written before the record's outcome is
		}
	}()
	return w.deadLetterLoop(ctx, src, attempts, herr, nil)
}

// deadLetterLoop is the produce loop deadLetterDeadline and deadLetterBatch
// share: each dead letter's record, its retry, its error classification and
// its final error stay on the calling goroutine, so only ProduceSync — and
// with it the caller's kgo hooks, which run inside it — can run elsewhere.
// timer, when not nil, is the batch wait's one timer: the loop sends each
// ProduceSync to a goroutine of its own and waits for its answer at most until
// the timer ends. nil produces directly and waits until franz-go fails the
// record, which can be long after the context ends.
func (w *worker) deadLetterLoop(ctx context.Context, src *kgo.Record, attempts int, herr error, timer *time.Timer) error {
	// On timeout kgo fails the record as soon as that is safe, and settle sees the
	// parent ctx still live, so the failure reaches Run as an error. If the request
	// was already sent and the broker never answers, kgo cannot fail it safely:
	// without a timer this waits; with one, the wait ends at the timer
	// (docs/CONTRACT.md "Not promised").
	pctx, cancel := context.WithTimeout(ctx, dlqTimeout)
	defer cancel()
	// One produce is out at a time, so the child's send never blocks, and an
	// answer arriving after the wait ends lands here and nowhere else: it
	// touches nothing of the worker's.
	acked := make(chan error, 1)
	var err error
loop:
	for try := 0; ; try++ {
		rec := &kgo.Record{
			Topic: w.dlqTopic(),
			Key:   src.Key,
			Value: src.Value,
			// Headers reads the handler error's Error(): caller code, kept on
			// this goroutine.
			Headers: dlq.Headers(src, w.cfg.Group, attempts, herr),
		}
		if timer == nil {
			err = w.cl.ProduceSync(pctx, rec).FirstErr()
		} else {
			// Only the ProduceSync call runs on the goroutine of its own, so
			// the caller's kgo produce hooks are all that can outlive Run: no
			// one waits for it — it ends at the DLQ's answer, when franz-go
			// fails the record on its cancelled context, or at the client's
			// close (docs/STYLE.md).
			// The stand-in for the answer a kgo hook of the caller's that ends
			// in runtime.Goexit never sends is built on the lane, so the
			// goroutine calls only ProduceSync.
			child := goexitError(src)
			go func() {
				defer func() { acked <- child }()
				child = w.cl.ProduceSync(pctx, rec).FirstErr()
			}()
			select {
			case err = <-acked:
			case <-timer.C:
				// One last non-blocking look: an answer at the timer's end
				// still settles, and the wait ends with it either way, so no
				// retry starts after it.
				select {
				case err = <-acked:
				default:
					err = errNoDeadLetterReply
				}
				if err == nil {
					return nil
				}
				break loop
			}
		}
		if err == nil {
			return nil
		}
		// Retry only what retrying can mend: kgo's own retry or timeout limit,
		// a fatal code and an unknown topic fail the same way each time.
		if !transient(err, w.proven.Load()) ||
			errors.Is(err, kgo.ErrRecordRetries) || errors.Is(err, kgo.ErrRecordTimeout) ||
			errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID) {
			break
		}
		d := backoffDelay(50*time.Millisecond, try+1)
		backoff := time.NewTimer(d)
		select {
		case <-pctx.Done():
			backoff.Stop()
		case <-backoff.C:
		}
		// select picks at random when both are ready; an ended timeout must not
		// start another produce.
		if pctx.Err() != nil {
			break
		}
	}
	return fmt.Errorf("offsetkeeper: dead-letter %s/%d offset %d to %q: %w", src.Topic, src.Partition, src.Offset, w.dlqTopic(), err)
}

// deadLetterBatch is the batch path's deadLetter: deadLetterLoop with the wait
// bounded. One timer of dlqTimeout plus commitTimeout, made here, ends the
// wait for a ProduceSync's answer whatever ends the produce first — the
// deadline, a sibling lane's failure or a shutdown — and a record already sent
// cannot be failed safely: past the timer, after one last look, the wait ends
// with errNoDeadLetterReply and the source offset is not committed. What Run
// itself returns can still be a sibling lane's error, or nil at a shutdown
// whose cleanup succeeds, so an ended wait logs one Warn naming the dead
// letter. An answer already in when the timer ends still settles if it is a
// successful one; a failed reply is terminal only if it is not retried
// successfully. While one is unanswered offsetkeeper produces no fresh record;
// franz-go may re-send the same one.
//
// The bound is on this dead letter's wait, not on Run: the prefix commit, the
// other lanes, the leave and the close come after it. No one waits for the
// produce goroutine, as for the hold's (docs/STYLE.md); it calls only
// ProduceSync, so a caller's kgo produce hook may run shortly after Run
// returns. The streaming paths keep deadLetterDeadline's unbounded wait: their
// drain and era machinery ends it (guarantees 16 and 18).
func (w *worker) deadLetterBatch(ctx context.Context, src *kgo.Record, attempts int, herr error) error {
	timer := time.NewTimer(dlqTimeout + commitTimeout)
	defer timer.Stop()
	err := w.deadLetterLoop(ctx, src, attempts, herr, timer)
	if errors.Is(err, errNoDeadLetterReply) {
		// Run's own error can be a sibling lane's, or nil at a shutdown: this
		// line, on the lane and before Run returns, names the dead letter.
		w.cfg.Logger.Warn("offsetkeeper: dead letter unanswered, no acknowledgement arrived and the dead letter may still be written", "topic", src.Topic, "partition", src.Partition, "offset", src.Offset, "dlq_topic", w.dlqTopic())
	}
	return err
}

// deadLetterHold produces src to Config.DLQTopic without a per-record deadline
// and holds it past dlqTimeout: one produce is outstanding at a time, a fresh
// record only after a returned transient error, and the backoff between them
// is capped and cancellable. Run goes on while the record is unsettled; the
// partition's commit waits for the ack.
//
// It returns nil on the ack, the failure of a produce kgo will not retry (a
// fatal code, an unknown topic, kgo's own record limits), or errEraEnded when
// the era ended while the dead letter was held: an ack already there still
// settles it, one arriving later settles nothing, and the drain and shutdown
// bounds end the wait with the era.
func (w *worker) deadLetterHold(ctx context.Context, it *item, attempts int, herr error) error {
	src := it.rec
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	t := time.NewTicker(dlqTimeout)
	defer t.Stop()
	acked := make(chan error, 1) // one produce is out at a time, so its goroutine's send never blocks
	// ProduceSync in a goroutine of its own: a full kgo buffer blocks that
	// goroutine, not this loop, which is what watches the era, and producing
	// resumes when space opens. Records buffered behind a sent one stay too.
	// It needs no owner that waits: the deferred cancel ends every produce
	// franz-go can end on its context; one sent and unanswered ends only at
	// the DLQ's answer or at the client's close, which fails it — so waiting
	// for it in w.wg would hang the shutdown, which waits before closing the
	// client. Like an abandoned settle child, it outlives the hold only until
	// the client closes, and its send cannot block: the channel is buffered
	// and one produce is out at a time. A caller's kgo produce hook may
	// therefore run shortly after Run returns.
	produce := func() {
		rec := &kgo.Record{Topic: w.dlqTopic(), Key: src.Key, Value: src.Value, Headers: dlq.Headers(src, w.cfg.Group, attempts, herr)}
		go func() {
			// Stands in for the answer a kgo hook of the caller's that ends in
			// runtime.Goexit never sends.
			err := goexitError(src)
			defer func() { acked <- err }()
			err = w.cl.ProduceSync(pctx, rec).FirstErr()
		}()
	}
	fail := func(err error) error {
		return fmt.Errorf("offsetkeeper: dead-letter %s/%d offset %d to %q: %w", src.Topic, src.Partition, src.Offset, w.dlqTopic(), err)
	}
	var (
		again <-chan time.Time // the backoff wait before a fresh record
		ended <-chan struct{}  // it.ended once held: a prompt produce outlives its era's end
		last  error
		done  = pctx.Done()
	)
	produce()
	for try := 1; ; {
		select {
		case err := <-acked:
			if err == nil {
				return nil
			}
			// Retry only what retrying can mend, as the deadline path does: a
			// fatal code, an unknown topic and kgo's own retry or timeout limit
			// fail the same way each time.
			if pctx.Err() != nil ||
				!transient(err, w.proven.Load()) ||
				errors.Is(err, kgo.ErrRecordRetries) || errors.Is(err, kgo.ErrRecordTimeout) ||
				errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID) {
				return fail(err)
			}
			last, again = err, time.After(backoffDelay(50*time.Millisecond, try))
			try++
		case <-again:
			again = nil
			if isClosed(ended) {
				return errEraEnded // the era ended while the backoff waited
			}
			produce()
		case <-done:
			if again != nil {
				return fail(last) // no produce is out
			}
			if isClosed(ended) {
				return w.endOfHeldEra(acked)
			}
			done = nil // a produce is out: only its answer or the era ends the wait
		case <-t.C:
			if ended == nil {
				ended = it.ended
			}
			w.mu.Lock()
			due := it.part.holdLogAt(time.Now())
			w.mu.Unlock()
			if due {
				// The DLQ's refusal to answer is kgo's to keep: err names only
				// what the hold itself saw, and is left out when it saw none.
				attrs := []any{"topic", src.Topic, "partition", src.Partition, "offset", src.Offset, "dlq_topic", w.dlqTopic()}
				if last != nil {
					attrs = append(attrs, "err", last)
				}
				w.cfg.Logger.Warn("offsetkeeper: dead letter held, no acknowledgement has arrived and the dead letter may still be written", attrs...)
			}
		case <-ended:
			return w.endOfHeldEra(acked)
		}
	}
}

// endOfHeldEra ends a held dead letter whose era ended: an ack already there
// still settles the record, otherwise the era ends it unsettled.
func (w *worker) endOfHeldEra(acked <-chan error) error {
	select {
	case err := <-acked:
		if err == nil {
			return nil
		}
	default:
	}
	return errEraEnded
}
