package main

import (
	"context"
	"errors"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// Attribute and metric names follow the OpenTelemetry messaging semantic
// conventions v1.45.0, whose status is Development: expect renames. They are
// spelled out here so an upgrade of the semconv Go package cannot change them.

const scope = "github.com/AynSiddiqui/offsetkeeper/examples/otel"

// otelHooks turns offsetkeeper events into spans and metrics for one consumer
// group. Events carry no context or headers, so spans are rebuilt after the
// fact: they are roots, with no link to the producer's trace.
// Err and LastErr are never exported: they can contain user data.
func otelHooks(tp trace.TracerProvider, mp metric.MeterProvider, group string) (offsetkeeper.Hooks, error) {
	tracer := tp.Tracer(scope)
	meter := mp.Meter(scope)
	consumed, err1 := meter.Int64Counter("messaging.client.consumed.messages", metric.WithUnit("{message}"))
	duration, err2 := meter.Float64Histogram("messaging.process.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10))
	retries, err3 := meter.Int64Counter("offsetkeeper.retries", metric.WithUnit("{retry}")) // not part of semconv

	attrs := func(operation, topic string, partition int32) []attribute.KeyValue {
		return []attribute.KeyValue{
			attribute.String("messaging.system.name", "kafka"),
			attribute.String("messaging.operation.name", operation),
			attribute.String("messaging.destination.name", topic),
			attribute.String("messaging.destination.partition.id", strconv.Itoa(int(partition))),
			attribute.String("messaging.consumer.group.name", group),
		}
	}
	failed := attribute.String("error.type", "_OTHER")

	return offsetkeeper.Hooks{
		OnSettled: func(e offsetkeeper.SettleEvent) {
			ctx, end := context.Background(), time.Now()
			a := attrs("process", e.Topic, e.Partition)
			if e.DeadLettered {
				a = append(a, failed)
			}
			// One span per record: retries, backoffs and any DLQ write included.
			_, span := tracer.Start(ctx, "process "+e.Topic,
				trace.WithSpanKind(trace.SpanKindConsumer), trace.WithTimestamp(end.Add(-e.HandleTime)),
				trace.WithAttributes(a...), trace.WithAttributes(
					attribute.String("messaging.operation.type", "process"),
					attribute.Int64("kafka.offset", e.Offset)))
			if e.DeadLettered {
				span.SetStatus(codes.Error, "dead-lettered")
			}
			span.End(trace.WithTimestamp(end))
			set := metric.WithAttributes(a...)
			// Counted at settlement: a delivery that never settles is not counted.
			consumed.Add(ctx, 1, set)
			duration.Record(ctx, e.HandleTime.Seconds(), set)
		},
		OnRetry: func(e offsetkeeper.RetryEvent) {
			retries.Add(context.Background(), 1, metric.WithAttributes(attrs("process", e.Topic, e.Partition)...))
		},
		OnCommit: func(e offsetkeeper.CommitEvent) {
			// The event has no commit duration, so this span is only a marker.
			_, span := tracer.Start(context.Background(), "commit "+e.Topic,
				trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs("commit", e.Topic, e.Partition)...),
				trace.WithAttributes(
					attribute.String("messaging.operation.type", "settle"),
					attribute.Int("messaging.batch.message_count", e.Records)))
			if e.Err != nil {
				span.SetAttributes(failed)
				span.SetStatus(codes.Error, "commit failed")
			}
			span.End()
		},
	}, errors.Join(err1, err2, err3)
}
