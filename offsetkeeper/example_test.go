package offsetkeeper_test

import (
	"context"
	"errors"
	"log"
	"sync/atomic"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
	"github.com/twmb/franz-go/pkg/kgo"
)

func ExampleRun() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := offsetkeeper.Run(ctx, offsetkeeper.Config{
		Brokers:     []string{"localhost:9092"},
		Group:       "billing",
		Topics:      []string{"invoices"},
		MaxAttempts: 3,
		DLQTopic:    "invoices.dlq",
		Handler: func(_ context.Context, r *kgo.Record) error {
			log.Printf("handled %s", r.Value)
			return nil // nil settles the record; an error retries, then dead-letters
		},
	})
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleConfig_byKey() {
	var settled, deadLettered, retries, commitErrors atomic.Int64
	_ = offsetkeeper.Config{
		Brokers:  []string{"localhost:9092"},
		Group:    "billing",
		Topics:   []string{"invoices"},
		DLQTopic: "invoices.dlq",
		// Different keys of a partition run in parallel; one key runs in offset order.
		Ordering:       offsetkeeper.ByKey,
		MaxConcurrency: 32,
		Hooks: offsetkeeper.Hooks{
			// Hooks must not block and must be safe for concurrent use: count here, export elsewhere.
			OnSettled: func(e offsetkeeper.SettleEvent) {
				settled.Add(1)
				if e.DeadLettered {
					deadLettered.Add(1)
				}
			},
			OnRetry: func(offsetkeeper.RetryEvent) { retries.Add(1) },
			OnCommit: func(e offsetkeeper.CommitEvent) {
				if e.Err != nil {
					commitErrors.Add(1)
				}
			},
		},
		Handler: func(context.Context, *kgo.Record) error { return nil },
	}
}

func ExamplePermanent() {
	handler := func(_ context.Context, r *kgo.Record) error {
		if len(r.Value) == 0 {
			// Retrying cannot fix an empty payload: skip the retries, go to the DLQ.
			return offsetkeeper.Permanent(errors.New("empty payload"))
		}
		return nil
	}
	_ = offsetkeeper.Config{Handler: handler}
}

func ExampleUnavailable() {
	down := errors.New("billing service down")
	billingUp := false
	handler := func(_ context.Context, r *kgo.Record) error {
		if !billingUp {
			// An outage of something the handler needs, not a fault of the record:
			// hold it instead of dead-lettering it. Where the consumer streams, the
			// record is repeated until it works or its era ends, uncounted in
			// MaxAttempts; on the batch paths it counts as an ordinary attempt and
			// Run stops when they run out.
			return offsetkeeper.Unavailable(down)
		}
		return nil
	}
	_ = offsetkeeper.Config{
		Handler: handler,
		// PartitionWindow makes this ByPartition Run stream, where an Unavailable
		// error holds: without it (or on the batch fallback your ClientOpts can
		// cause) the error counts as an ordinary attempt and Run stops.
		PartitionWindow: 1000,
	}
}

// ExampleProgress samples a streaming Run's checkpoint progress while it goes.
// It needs a broker, so it compiles but has no output comment. Progress is safe
// for concurrent use, and Snapshot never holds the Run's locks across your code,
// so it is also safe from hooks and from an error's Unwrap.
//
// The Config sets PartitionWindow because a ByPartition Run without a window
// keeps the batch path, which never fills the Progress: the snapshot would stay
// empty however long the Run goes.
func ExampleProgress() {
	var progress offsetkeeper.Progress
	stop, sampled := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sampled)
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				for _, pp := range progress.Snapshot() {
					log.Printf("%s/%d: %s, first unsettled %d, age %s, confirmed %v at %d",
						pp.Topic, pp.Partition, pp.State, pp.FirstUnsettledOffset, pp.FirstUnsettledAge, pp.Confirmed, pp.ConfirmedNextOffset)
				}
			}
		}
	}()
	err := offsetkeeper.Run(context.Background(), offsetkeeper.Config{
		Brokers: []string{"localhost:9092"},
		Group:   "billing",
		Topics:  []string{"invoices"},
		// ByPartition streams only with a window set: without
		// PartitionWindow the Run keeps the batch path, and the
		// Progress stays empty however long it runs.
		PartitionWindow: 1000,
		Progress:        &progress,
		Handler: func(_ context.Context, r *kgo.Record) error {
			log.Printf("handled %s", r.Value)
			return nil
		},
	})
	close(stop)
	<-sampled // the sampler has stopped before the example returns
	if err != nil {
		log.Fatal(err)
	}
}

func ExamplePublisher_Publish() {
	p, err := offsetkeeper.NewPublisher(kgo.SeedBrokers("localhost:9092"))
	if err != nil {
		log.Fatal(err)
	}
	defer p.Close()
	// Publish returns only after the broker has acked every record.
	if err := p.Publish(context.Background(), &kgo.Record{Topic: "invoices", Value: []byte("hello")}); err != nil {
		log.Fatal(err)
	}
}
