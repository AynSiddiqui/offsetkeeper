// Command poison-pill is the consumer of the poison-pill walkthrough (run.sh):
// undecodable JSON is Permanent, so it goes straight to the DLQ.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

type order struct {
	ID     int `json:"id"`
	Amount int `json:"amount"`
}

// handle processes one order. fixed is the "deployed fix": it tolerates the
// trailing comma one upstream producer emits.
func handle(value []byte, fixed bool) error {
	if fixed {
		value = bytes.ReplaceAll(value, []byte(",}"), []byte("}"))
	}
	var o order
	if err := json.Unmarshal(value, &o); err != nil {
		return offsetkeeper.Permanent(fmt.Errorf("decode order: %w", err)) // retrying cannot help
	}
	fmt.Printf("billed order %d: %d\n", o.ID, o.Amount)
	return nil
}

func main() {
	brokers := flag.String("brokers", "localhost:9092", "broker address")
	group := flag.String("group", "billing", "consumer group")
	topic := flag.String("topic", "orders", "source topic")
	dlq := flag.String("dlq", "orders.dlq", "dead-letter topic")
	expect := flag.Int("expect", 1, "exit after settling this many records")
	fixed := flag.Bool("fixed", false, "run the fixed handler")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	settled := 0 // one source partition: OnSettled is never concurrent
	err := offsetkeeper.Run(ctx, offsetkeeper.Config{
		Brokers: []string{*brokers}, Group: *group, Topics: []string{*topic}, DLQTopic: *dlq,
		Logger:  slog.New(slog.DiscardHandler),
		Handler: func(_ context.Context, r *kgo.Record) error { return handle(r.Value, *fixed) },
		Hooks: offsetkeeper.Hooks{OnSettled: func(e offsetkeeper.SettleEvent) {
			if e.DeadLettered {
				fmt.Printf("dead-lettered offset %d after %d attempt: %v\n", e.Offset, e.Attempts, e.LastErr)
			}
			if settled++; settled == *expect {
				cancel() // Run commits the batch, then returns nil
			}
		}},
	})
	if err != nil {
		log.Fatal(err)
	}
	if settled < *expect {
		log.Fatalf("settled %d of %d records before the timeout", settled, *expect)
	}
}
