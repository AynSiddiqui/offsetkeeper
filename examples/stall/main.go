// Command stall explains a stalled offsetkeeper commit before the gap closes.
// It wraps the handler in a bounded, concurrency-safe tracker, records the
// existing Hooks, reads the broker end offset and the group checkpoint with a
// client independent of the consumer, and prints one diagnosis line per tick
// per partition that shows a stall signal. A partition with no signal stays
// quiet: absence of events is not a stall.
//
// The example claims only what its observations prove. Where the evidence
// cannot separate causes it says unknown: no Retry or Settled event does not
// prove a first attempt is open (it may be queued work, no fetched record, or
// a DLQ write after MaxAttempts=1 or Permanent); a settle without a commit
// does not prove a batch barrier (a lower gap or lost ownership fit too); a
// failed commit is ambiguous on every path and is never called unapplied; a
// checkpoint ahead of this consumer's last confirmed commit may belong to
// another member. Record keys, values and error text never reach a line.
//
// Run it with no arguments for an in-process kfake demo: one partition whose
// handler never returns (diagnosed as an open handler) and a second whose
// settled records wait on the same batch's commit, so the barrier holds the
// healthy partition's commit with it and it prints a line too. A genuinely
// quiet healthy run - one that keeps up and prints nothing but its lifecycle
// lines - is covered by TestQuietHealthyControl. Point the engine at a real
// broker by changing the seed in demo; the engine itself takes any
// offsetkeeper.Config.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// kfakeCluster, createTopic, produce and waitReadable are the demo's and the
// tests' shared kfake setup: an in-process broker, a topic, seeded records,
// and a wait until every partition has a leader and lists an end offset.
func kfakeCluster() (*kfake.Cluster, error) {
	return kfake.NewCluster(kfake.NumBrokers(1))
}

func createTopic(c *kfake.Cluster, name string, partitions int32) error {
	return c.CreateTopic(name, partitions, nil)
}

func produce(brokers []string, topic string, partition int32, values ...string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rs := make([]*kgo.Record, len(values))
	for i, v := range values {
		rs[i] = &kgo.Record{Topic: topic, Partition: partition, Key: []byte(v[:1]), Value: []byte(v)}
	}
	return cl.ProduceSync(ctx, rs...).FirstErr()
}

// waitReadable polls until every partition of topic lists an end offset: a
// fresh topic may still be getting its leader, and ListOffsets needs one.
func waitReadable(ctx context.Context, brokers []string, topic string, partitions int32) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		resp, err := adm.ListEndOffsets(ctx, topic)
		if err == nil && len(resp[topic]) == int(partitions) {
			ok := true
			for _, o := range resp[topic] {
				ok = ok && o.Err == nil
			}
			if ok {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func main() {
	if err := demo(); err != nil {
		fmt.Fprintln(os.Stderr, "stall demo:", err)
		os.Exit(1)
	}
}

// demo runs the example against an in-process kfake broker: partition 0 is
// healthy and stays quiet; partition 1's handler never returns until the demo
// releases it, so its diagnosis lines show an open handler and the unknowns
// around it.
func demo() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cluster, err := kfakeCluster()
	if err != nil {
		return err
	}
	defer cluster.Close()
	brokers := cluster.ListenAddrs()
	const topic, dlq = "stall-demo", "stall-demo-dlq"
	if err := createTopic(cluster, topic, 2); err != nil {
		return err
	}
	if err := createTopic(cluster, dlq, 1); err != nil {
		return err
	}
	if err := waitReadable(ctx, brokers, topic, 2); err != nil {
		return err
	}
	// Two records per partition: offset 0 of partition 1 hangs the batch.
	if err := produce(brokers, topic, 0, "healthy-0", "healthy-1"); err != nil {
		return err
	}
	if err := produce(brokers, topic, 1, "stalled-0", "stalled-1"); err != nil {
		return err
	}

	release := make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }

	eng := &Engine{
		tick:       500 * time.Millisecond,
		stallAfter: time.Second,
		out:        func(line string) { fmt.Println(line) },
	}
	runCtx, cancelRun := context.WithTimeout(ctx, 8*time.Second)
	defer cancelRun()
	errCh := make(chan error, 1)
	go func() {
		errCh <- eng.Run(runCtx, offsetkeeper.Config{
			Brokers:  brokers,
			Group:    "stall-demo-group",
			Topics:   []string{topic},
			DLQTopic: dlq,
			Handler: func(_ context.Context, r *kgo.Record) error {
				if r.Partition == 1 && r.Offset == 0 {
					<-release // the stall: the handler never returns
				}
				return nil
			},
			Hooks: eng.Hooks(),
		})
	}()

	// Let the diagnosis print for a few ticks, then release the handler and
	// end the run so the demo closes cleanly.
	select {
	case <-time.After(4 * time.Second):
	case <-runCtx.Done():
	}
	free()
	cancelRun()
	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("run: %w", err)
	}
	fmt.Println("demo done: partition 1's open handler was diagnosed; partition 0's settled records waited on the same batch, so the barrier held its commit and it printed a line too")
	return nil
}
