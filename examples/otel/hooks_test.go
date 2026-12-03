package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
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
