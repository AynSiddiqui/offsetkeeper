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
// rebalance timeout with nothing returned. A var only so tests can shorten it.
var dlqTimeout = 30 * time.Second

// deadLetter produces src to Config.DLQTopic on the consumer's own client and
// returns only after the broker acked it. The ack is what settles src: Run
// commits past src only after this returns nil.
//
// A produce an outage transiently fails is tried again within the timeout, with
// a fresh record each time, so a dead letter can be written twice; the last
// error is returned if the timeout ends first. A fatal code, an unknown topic
// and kgo's own retry or timeout limit fail as fast as before.
func (w *worker) deadLetter(ctx context.Context, src *kgo.Record, attempts int, herr error) error {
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
