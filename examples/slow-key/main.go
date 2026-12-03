// Command slow-key puts 64 keys on one partition, makes every record of key
// hot-0 take 200 ms, and compares Ordering ByPartition with ByKey on an
// in-process kfake broker.
package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

const (
	topic  = "events"
	keys   = 64
	hotKey = "hot-0"
	hot    = 200 * time.Millisecond // each hot-0 record
	other  = 2 * time.Millisecond   // every other record
)

type result struct {
	elapsed    time.Duration // first handler call to last settle
	early      int           // non-hot records settled within one hot stall of the start
	hotOffsets []int64       // hot-0 offsets in the order the handler started them
	overlap    bool          // two hot-0 handlers ran at once
}

func (r result) hotInOrder() bool { return !r.overlap && slices.IsSorted(r.hotOffsets) }

func run(ctx context.Context, brokers []string, group string, ordering offsetkeeper.Ordering, records int) (result, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		mu      sync.Mutex // guards everything below
		res     result
		start   time.Time
		settled int
		inHot   int
	)
	err := offsetkeeper.Run(ctx, offsetkeeper.Config{
		Brokers: brokers, Group: group, Topics: []string{topic},
		Ordering: ordering,
		Logger:   slog.New(slog.DiscardHandler),
		Handler: func(ctx context.Context, r *kgo.Record) error {
			isHot := string(r.Key) == hotKey
			d := other
			mu.Lock()
			if start.IsZero() {
				start = time.Now()
			}
			if isHot {
				d = hot
				res.hotOffsets = append(res.hotOffsets, r.Offset)
				inHot++
				res.overlap = res.overlap || inHot > 1
			}
			mu.Unlock()
			select { // stands in for a database or HTTP call
			case <-time.After(d):
			case <-ctx.Done():
				return ctx.Err()
			}
			mu.Lock()
			defer mu.Unlock()
			if isHot {
				inHot--
			} else if time.Since(start) < hot {
				res.early++
			}
			if settled++; settled == records {
				res.elapsed = time.Since(start)
				cancel() // Run still commits the batch, then returns nil
			}
			return nil
		},
	})
	if err == nil && settled != records {
		err = fmt.Errorf("handled only %d of %d records", settled, records)
	}
	return res, err
}

// seed starts kfake with records spread round-robin over the keys of one partition.
func seed(ctx context.Context, records int) (*kfake.Cluster, error) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		c.Close()
		return nil, err
	}
	defer cl.Close()
	rs := make([]*kgo.Record, records)
	for i := range rs {
		key := hotKey
		if k := i % keys; k != 0 {
			key = fmt.Sprintf("key-%d", k)
		}
		rs[i] = &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte("x")}
	}
	if err := cl.ProduceSync(ctx, rs...).FirstErr(); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func main() {
	const records = 640 // 10 per key; more than one poll batch of 500
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, err := seed(ctx, records)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	fmt.Printf("%d records, %d keys, 1 partition; %s takes %s per record, others %s (kfake)\n", records, keys, hotKey, hot, other)
	for _, m := range []struct {
		name     string
		ordering offsetkeeper.Ordering
	}{{"ByPartition", offsetkeeper.ByPartition}, {"ByKey", offsetkeeper.ByKey}} {
		r, err := run(ctx, c.ListenAddrs(), m.name, m.ordering, records)
		if err != nil {
			log.Fatalf("%s: %v", m.name, err)
		}
		fmt.Printf("%-11s %5.2fs  %4.0f msg/s  other-key records done in first %s: %d  %s offsets %v in order: %t\n",
			m.name, r.elapsed.Seconds(), records/r.elapsed.Seconds(), hot, r.early, hotKey, r.hotOffsets, r.hotInOrder())
	}
	fmt.Println("ByKey still waits for the whole poll batch: the second batch starts only after hot-0 finishes the first.")
}
