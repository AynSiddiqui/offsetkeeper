package main

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

func TestHooksSpans(t *testing.T) {
	spans := tracetest.NewInMemoryExporter()
	h, err := otelHooks(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)), sdkmetric.NewMeterProvider(), "g")
	if err != nil {
		t.Fatalf("otelHooks: %v", err)
	}
	secret := errors.New("user@example.com rejected")
	h.OnSettled(offsetkeeper.SettleEvent{Topic: "t", Offset: 7, DeadLettered: true, LastErr: secret, HandleTime: time.Second})
	h.OnCommit(offsetkeeper.CommitEvent{Topic: "t", Records: 2, Err: secret})

	got := spans.GetSpans()
	if len(got) != 2 || got[0].Name != "process t" || got[1].Name != "commit t" {
		t.Fatalf("spans = %v, want process t, commit t", got)
	}
	if d := got[0].EndTime.Sub(got[0].StartTime); d != time.Second {
		t.Errorf("process span lasts %s, want HandleTime 1s", d)
	}
	for _, s := range got {
		set := attribute.NewSet(s.Attributes...)
		if v, _ := set.Value("error.type"); v.AsString() != "_OTHER" {
			t.Errorf("%s error.type = %q, want _OTHER", s.Name, v.AsString())
		}
		all := s.Status.Description
		for _, a := range s.Attributes {
			all += a.Value.String()
		}
		if strings.Contains(all, "example.com rejected") || len(s.Events) != 0 {
			t.Errorf("%s exports the error text", s.Name)
		}
	}
}

func TestHooksMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	h, err := otelHooks(sdktrace.NewTracerProvider(), sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), "g")
	if err != nil {
		t.Fatalf("otelHooks: %v", err)
	}
	h.OnRetry(offsetkeeper.RetryEvent{Topic: "t", Err: errors.New("again")})
	h.OnSettled(offsetkeeper.SettleEvent{Topic: "t", HandleTime: 2 * time.Second})
	h.OnSettled(offsetkeeper.SettleEvent{Topic: "t", DeadLettered: true, HandleTime: time.Second})

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	// "name error.type" -> counter value, or the histogram's sum in seconds.
	got := map[string]float64{}
	add := func(name string, set attribute.Set, v float64) {
		if group, _ := set.Value("messaging.consumer.group.name"); group.AsString() != "g" {
			t.Errorf("%s group = %q, want g", name, group.AsString())
		}
		errType, _ := set.Value("error.type")
		got[name+" "+errType.AsString()] += v
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					add(m.Name, p.Attributes, float64(p.Value))
				}
			case metricdata.Histogram[float64]:
				for _, p := range d.DataPoints {
					add(m.Name, p.Attributes, p.Sum)
				}
			}
		}
	}
	want := map[string]float64{
		"offsetkeeper.retries ":                     1,
		"messaging.client.consumed.messages ":       1,
		"messaging.client.consumed.messages _OTHER": 1,
		"messaging.process.duration ":               2,
		"messaging.process.duration _OTHER":         1,
	}
	if !maps.Equal(got, want) {
		t.Errorf("metrics = %v, want %v", got, want)
	}
}
