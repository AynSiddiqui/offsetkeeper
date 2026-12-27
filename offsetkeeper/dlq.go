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
// record, and Run sees the error, only once that is safe, which can be later.
// Without it kgo retries a retriable produce error (for example NOT_ENOUGH_REPLICAS) forever, which would hold the poll gate past the
// rebalance timeout with nothing returned. With Config.HoldDLQ on a streaming
// path it is the deadline after which the dead letter is held instead of
// failing: the produce stays outstanding and the era ends the wait. A var only
// so tests can shorten it.
var dlqTimeout = 30 * time.Second

// deadLetter produces src to Config.DLQTopic on the consumer's own client and
// returns only after the broker acked it. The ack is what settles src: Run
// commits past src only after this returns nil.
//
// A produce an outage transiently fails is tried again within the timeout, with
// a fresh record each time, so a dead letter can be written twice; the last
// error is returned if the timeout ends first. A fatal code, an unknown topic
// and kgo's own retry or timeout limit fail as fast as before.
//
// With Config.HoldDLQ and a streaming record, a dead letter the DLQ has not
// acked by the timeout is held instead: see deadLetterHold.
func (w *worker) deadLetter(ctx context.Context, it *item, attempts int, herr error) error {
	if w.cfg.HoldDLQ && it.ended != nil {
		return w.deadLetterHold(ctx, it, attempts, herr)
	}
	return w.deadLetterDeadline(ctx, it.rec, attempts, herr)
}

// deadLetterDeadline is the bounded produce of deadLetter before HoldDLQ: one
// record, retried within the timeout, and the last error when the timeout ends
// first.
func (w *worker) deadLetterDeadline(ctx context.Context, src *kgo.Record, attempts int, herr error) error {
	// On timeout kgo fails the record as soon as that is safe, and settle sees the
	// parent ctx still live, so the failure reaches Run as an error. If the request
	// was already sent and the broker never answers, kgo cannot fail it safely and
	// this waits (docs/CONTRACT.md "Not promised").
	pctx, cancel := context.WithTimeout(ctx, dlqTimeout)
	defer cancel()
	var err error
	for try := 0; ; try++ {
		rec := &kgo.Record{
			Topic:   w.cfg.DLQTopic,
			Key:     src.Key,
			Value:   src.Value,
			Headers: dlq.Headers(src, attempts, herr),
		}
		if err = w.cl.ProduceSync(pctx, rec).FirstErr(); err == nil {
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
		timer := time.NewTimer(d)
		select {
		case <-pctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		// select picks at random when both are ready; an ended timeout must not
		// start another produce.
		if pctx.Err() != nil {
			break
		}
	}
	return fmt.Errorf("offsetkeeper: dead-letter %s/%d offset %d to %q: %w", src.Topic, src.Partition, src.Offset, w.cfg.DLQTopic, err)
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
		rec := &kgo.Record{Topic: w.cfg.DLQTopic, Key: src.Key, Value: src.Value, Headers: dlq.Headers(src, attempts, herr)}
		go func() {
			// Stands in for the answer a kgo hook of the caller's that ends in
			// runtime.Goexit never sends.
			err := goexitError(src)
			defer func() { acked <- err }()
			err = w.cl.ProduceSync(pctx, rec).FirstErr()
		}()
	}
	fail := func(err error) error {
		return fmt.Errorf("offsetkeeper: dead-letter %s/%d offset %d to %q: %w", src.Topic, src.Partition, src.Offset, w.cfg.DLQTopic, err)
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
				attrs := []any{"topic", src.Topic, "partition", src.Partition, "offset", src.Offset, "dlq_topic", w.cfg.DLQTopic}
				if last != nil {
					attrs = append(attrs, "err", last)
				}
				w.cfg.Logger.Warn("offsetkeeper: dead letter held, the DLQ has not accepted it", attrs...)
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
