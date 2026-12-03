// Command silent-commit runs the same failing record through a hand-rolled
// franz-go loop and through offsetkeeper.Run, on an in-process kfake broker,
// and prints what each committed and which records are lost.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

const (
	topic   = "orders"
	records = 6
	bad     = 3 // the offset whose handling always fails
)

var errBad = errors.New("downstream rejected the order")

// naive is a hand-rolled loop with a common mistake: a failed record is logged
// and skipped, then a later record is marked, and a mark is a high-water offset.
func naive(ctx context.Context, brokers []string, group string, handle func(*kgo.Record) error) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic), kgo.AutoCommitMarks())
	if err != nil {
		return err
	}
	defer cl.Close()
	for seen := 0; seen < records; {
		fetches := cl.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return err
		}
		fetches.EachRecord(func(r *kgo.Record) {
			seen++
			if err := handle(r); err != nil {
				return // THE MISTAKE: "skip it, keep consuming"
			}
			cl.MarkCommitRecords(r) // marking offset 4 also commits past offset 3
		})
	}
	return cl.CommitMarkedOffsets(ctx)
}

// kept runs offsetkeeper with no DLQ: Run returns the error and does not commit
// past the failed record.
func kept(ctx context.Context, brokers []string, group string, handle func(*kgo.Record) error) error {
	err := offsetkeeper.Run(ctx, offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic},
		MaxAttempts: 3, Backoff: 10 * time.Millisecond,
		Logger:  slog.New(slog.DiscardHandler),
		Handler: func(_ context.Context, r *kgo.Record) error { return handle(r) },
	})
	if errors.Is(err, errBad) {
		return nil // expected: the record could not be settled
	}
	return fmt.Errorf("offsetkeeper.Run = %v, want %w", err, errBad)
}

type result struct {
	committed int64   // next offset the group will read
	lost      []int64 // below committed, yet never handled successfully
}

func demo(ctx context.Context, out io.Writer) (hand, keeper result, err error) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		return hand, keeper, err
	}
	defer c.Close()
	brokers := c.ListenAddrs()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return hand, keeper, err
	}
	defer cl.Close()
	for i := range records {
		r := &kgo.Record{Topic: topic, Value: fmt.Appendf(nil, "order-%d", i)}
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			return hand, keeper, err
		}
	}
	for _, v := range []struct {
		name string
		run  func(context.Context, []string, string, func(*kgo.Record) error) error
		res  *result
	}{{"hand-rolled", naive, &hand}, {"offsetkeeper", kept, &keeper}} {
		var done []int64 // one partition, one handler call at a time
		err := v.run(ctx, brokers, v.name, func(r *kgo.Record) error {
			if r.Offset == bad {
				return errBad
			}
			done = append(done, r.Offset)
			return nil
		})
		if err != nil {
			return hand, keeper, fmt.Errorf("%s: %w", v.name, err)
		}
		offs, err := kadm.NewClient(cl).FetchOffsets(ctx, v.name)
		if err == nil {
			err = offs.Error()
		}
		if err != nil {
			return hand, keeper, err
		}
		o, ok := offs.Lookup(topic, 0)
		if !ok {
			return hand, keeper, fmt.Errorf("%s: no committed offset", v.name)
		}
		v.res.committed = o.At
		for off := range o.At {
			if !slices.Contains(done, off) {
				v.res.lost = append(v.res.lost, off)
			}
		}
		fmt.Fprintf(out, "%-12s handled ok %v, committed %d, lost %v\n", v.name, done, o.At, v.res.lost)
	}
	fmt.Fprintf(out, "hand-rolled mistake: it skipped failed offset %d and marked a later record, so a restart never sees %d again.\n", bad, bad)
	fmt.Fprintf(out, "offsetkeeper (no DLQTopic): Run returned the error; a restart redelivers from offset %d.\n", keeper.committed)
	return hand, keeper, nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fmt.Printf("%d records, handling offset %d always fails (in-process kfake broker)\n", records, bad)
	if _, _, err := demo(ctx, os.Stdout); err != nil {
		log.Fatal(err)
	}
}
