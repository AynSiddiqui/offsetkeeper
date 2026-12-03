// Command otel runs offsetkeeper on an in-process kfake broker with
// OpenTelemetry hooks and prints the spans and metrics they produced.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders", "orders.dlq"))
	if err != nil {
		return err
	}
	defer c.Close()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		return err
	}
	defer cl.Close()
	for _, v := range []string{"ok", "flaky", "poison"} {
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "orders", Value: []byte(v)}).FirstErr(); err != nil {
			return err
		}
	}

	// In-memory sinks keep the output short; use OTLP exporters in a service.
	spans := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans))
	reader := sdkmetric.NewManualReader()
	hooks, err := otelHooks(tp, sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), "billing")
	if err != nil {
		return err
	}

	consume, stop := context.WithCancel(ctx)
	defer stop()
	settled, flaked := 0, false // one partition: never concurrent
	onSettled := hooks.OnSettled
	hooks.OnSettled = func(e offsetkeeper.SettleEvent) {
		onSettled(e)
		if settled++; settled == 3 {
			stop()
		}
	}
	err = offsetkeeper.Run(consume, offsetkeeper.Config{
		Brokers: c.ListenAddrs(), Group: "billing", Topics: []string{"orders"}, DLQTopic: "orders.dlq",
		Backoff: 10 * time.Millisecond, Logger: slog.New(slog.DiscardHandler), Hooks: hooks,
		Handler: func(_ context.Context, r *kgo.Record) error {
			switch string(r.Value) {
			case "flaky":
				if !flaked {
					flaked = true
					return errors.New("try again")
				}
			case "poison":
				return offsetkeeper.Permanent(errors.New("bad payload"))
			}
			return nil
		},
	})
	if err != nil {
		return err
	}
	if settled != 3 {
		return fmt.Errorf("settled %d of 3 records", settled)
	}

	for _, s := range spans.GetSpans() {
		set := attribute.NewSet(s.Attributes...)
		fmt.Printf("span %-14s kind=%-8s", s.Name, s.SpanKind)
		for _, k := range []attribute.Key{"kafka.offset", "messaging.batch.message_count", "error.type"} {
			if v, ok := set.Value(k); ok {
				fmt.Printf(" %s=%s", k, v.String())
			}
		}
		fmt.Println()
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		return err
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			var total uint64
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					total += uint64(p.Value)
				}
			case metricdata.Histogram[float64]:
				for _, p := range d.DataPoints {
					total += p.Count
				}
			}
			fmt.Printf("metric %s count=%d unit=%s\n", m.Name, total, m.Unit)
		}
	}
	return tp.Shutdown(ctx)
}
