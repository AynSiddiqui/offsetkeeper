// Command stall shows what a stalled offsetkeeper commit looks like from
// outside the library: a tracker around the handler, counters composed with
// the caller's hooks, and a Snapshot that reads the broker end offsets and
// the group checkpoints with its own read client. It prints facts,
// never causes and never promises about redelivery; the stall table in
// README.md maps each symptom to its facts. Record keys, values, error text
// and panic values never reach a line: the library gets a logger that drops
// the err and panic attributes at every handler entry point, and main
// reports failure without err text.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

const (
	tick         = 500 * time.Millisecond
	releaseAfter = 2 * time.Second
	demoTicks    = 6
)

func main() {
	if err := demo(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, failureLine(err))
		os.Exit(1)
	}
}

// failureLine is what main prints when the demo fails. It never includes
// err: Run's errors can wrap handler errors and recovered panic values, and
// both can carry record data.
func failureLine(_ error) string {
	return "stall demo failed; details withheld: they can carry record data"
}

// redactHandler drops the err and panic attributes before they reach the
// underlying handler: the library logs handler errors and recovered panic
// values there, and both can carry record data. Everything else passes, at
// every entry point and every depth: records, attributes bound with With,
// and groups nested in either.
type redactHandler struct{ slog.Handler }

// keepAttrs drops the err and panic attributes, recursing into group values;
// both can carry record data.
func keepAttrs(attrs []slog.Attr) []slog.Attr {
	var keep []slog.Attr
	for _, a := range attrs {
		if a.Key == "err" || a.Key == "panic" {
			continue
		}
		// Resolve before the group check: a LogValuer can yield a group (or
		// an error), and its real kind only shows once resolved.
		a.Value = a.Value.Resolve()
		if a.Value.Kind() == slog.KindGroup {
			a.Value = slog.GroupValue(keepAttrs(a.Value.Group())...)
		}
		keep = append(keep, a)
	}
	return keep
}

func (h redactHandler) Handle(ctx context.Context, r slog.Record) error {
	var all []slog.Attr
	r.Attrs(func(a slog.Attr) bool {
		all = append(all, a)
		return true
	})
	out := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	out.AddAttrs(keepAttrs(all)...)
	return h.Handler.Handle(ctx, out)
}

func (h redactHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return redactHandler{h.Handler.WithAttrs(keepAttrs(attrs))}
}

func (h redactHandler) WithGroup(name string) slog.Handler {
	return redactHandler{h.Handler.WithGroup(name)}
}

func redactingLogger(w io.Writer) *slog.Logger {
	return slog.New(redactHandler{slog.NewTextHandler(w, nil)})
}

// demo runs one consumer against an in-process kfake broker: partition 0's
// handler blocks for releaseAfter, so the snapshots show the open attempt
// aging while the checkpoint stays put. The demo owns the Run goroutine and
// waits for it before returning, so nothing outlives the demo.
func demo(ctx context.Context, out io.Writer) error {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		return err
	}
	defer cluster.Close()
	brokers := cluster.ListenAddrs()
	topic := "stall-demo"
	if err := cluster.CreateTopic(topic, 1, nil); err != nil {
		return err
	}
	if err := produce(brokers, topic, 0, "stalled-0", "stalled-1"); err != nil {
		return err
	}

	cfg := offsetkeeper.Config{
		Brokers: brokers,
		Group:   "stall-demo-group",
		Topics:  []string{topic},
		Logger:  redactingLogger(io.Discard),
	}
	tr := NewTracker(cfg)
	cfg.Handler = tr.Wrap(func(ctx context.Context, r *kgo.Record) error {
		if r.Offset == 0 {
			<-time.After(releaseAfter) // the stall: the handler blocks, then returns
		}
		return nil
	})
	cfg.Hooks = tr.Hooks(offsetkeeper.Hooks{})

	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- offsetkeeper.Run(runCtx, cfg) }()

	t := time.NewTicker(tick)
	defer t.Stop()
	for i := 0; i < demoTicks; i++ {
		<-t.C
		printSnapshots(out, tr.Snapshot(runCtx), time.Now())
	}
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	fmt.Fprintf(out, "run ended; dropped facts: %d\n", tr.Dropped())
	return nil
}

// printSnapshots writes one line per partition with a relevant fact, in
// topic then partition order: an open attempt, a failed commit, facts the
// bounds refused, a read that aged past its last good read, a checkpoint of
// none with the end ahead, or a checkpoint behind the end. A partition
// without one prints nothing: absence of events is not a stall.
func printSnapshots(out io.Writer, snap map[partKey]facts, now time.Time) {
	keys := make([]partKey, 0, len(snap))
	for pk := range snap {
		keys = append(keys, pk)
	}
	slices.SortFunc(keys, func(a, b partKey) int {
		if c := strings.Compare(a.topic, b.topic); c != 0 {
			return c
		}
		return cmp.Compare(a.partition, b.partition)
	})
	for _, pk := range keys {
		if f := snap[pk]; relevant(f) {
			fmt.Fprintln(out, formatFacts(now, pk, f))
		}
	}
}

// relevant reports whether a partition's facts name something to look at.
func relevant(f facts) bool {
	return len(f.open) > 0 || f.counts.commitFailed > 0 || f.counts.dropped > 0 ||
		agedRead(f.end) || agedRead(f.checkpoint) || (f.hasLag && f.lag > 0) ||
		// A fresh checkpoint of none with the end ahead: records exist that
		// the group has never committed to.
		(f.checkpoint.fresh && f.checkpoint.value < 0 && f.end.fresh && f.end.value > 0)
}

// agedRead reports a read that was good before and is not fresh now.
func agedRead(r readFact) bool {
	return !r.fresh && !r.last.IsZero()
}

// produce writes one record per value to the partition, for the demo and
// the tests.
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
		rs[i] = &kgo.Record{Topic: topic, Partition: partition, Value: []byte(v)}
	}
	return cl.ProduceSync(ctx, rs...).FirstErr()
}
