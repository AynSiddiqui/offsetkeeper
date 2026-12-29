package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/dlq"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// TestSkipMissingRouteFlag proves -skip-missing-route lets a bulk replay pass
// a record with no offsetkeeper.source.topic header: the record is reported on
// stderr, the checkpoint moves past it, the run replays the rest and exits 1.
// Without the flag the run stops at the record and exits 1 without moving the
// checkpoint past it, as before.
func TestSkipMissingRouteFlag(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	b := strings.Join(brokers, ",")

	foreign := &kgo.Record{Topic: dlqTopic, Value: []byte("foreign"), Headers: []kgo.RecordHeader{{Key: "x-tok", Value: []byte("1")}}}
	testenv.Produce(t, brokers, replayRecord(dlqTopic, dest, 0, 0), foreign, replayRecord(dlqTopic, dest, 0, 1))

	// Without the flag: unchanged. The run stops at the foreign record.
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic}
	if code := run(ctx, args, &stdout, &stderr); code != 1 {
		t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
	}
	if got := stderr.String(); !strings.Contains(got, dlq.HeaderSourceTopic) {
		t.Errorf("stderr = %q, want it to name %s", got, dlq.HeaderSourceTopic)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic); got[0] != 1 {
		t.Errorf("committed = %v, want {0: 1}", got)
	}

	// With the flag: the foreign record is reported, the checkpoint moves
	// past it and the run exits 1.
	stdout.Reset()
	stderr.Reset()
	args = []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic, "-skip-missing-route"}
	if code := run(ctx, args, &stdout, &stderr); code != 1 {
		t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
	}
	if got := stderr.String(); !strings.Contains(got, "skipped") || !strings.Contains(got, "0/1") {
		t.Errorf("stderr = %q, want a skip report naming the record 0/1", got)
	}
	if got := stdout.String(); !strings.Contains(got, "replayed 1 record(s)") || !strings.Contains(got, "skipped 1 record(s)") {
		t.Errorf("stdout = %q, want the replay count (b only; a was replayed by the first run) and the skip count", got)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic); got[0] != 3 {
		t.Errorf("committed = %v, want {0: 3}: the checkpoint must move past the skipped record", got)
	}
	got := tokens(t, brokers, dest)
	if len(got) != 2 || got["0/0"] != 1 || got["0/1"] != 1 {
		t.Errorf("dest tokens = %v, want {0/0: 1, 0/1: 1}", got)
	}

	// A skipped record at the end of the queue: the run skips it, reports it
	// and exits 1, and the checkpoint still moves past it.
	testenv.Produce(t, brokers, &kgo.Record{Topic: dlqTopic, Value: []byte("foreign2")})
	stdout.Reset()
	stderr.Reset()
	args = []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic, "-skip-missing-route"}
	if code := run(ctx, args, &stdout, &stderr); code != 1 {
		t.Fatalf("trailing run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
	}
	if got := stdout.String(); !strings.Contains(got, "skipped 1 record(s)") {
		t.Errorf("trailing run stdout = %q, want the skip count", got)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic); got[0] != 4 {
		t.Errorf("committed = %v, want {0: 4}: the checkpoint must move past a trailing skipped record", got)
	}
}

// TestSkipMissingRouteFlagRejections proves -skip-missing-route is a bulk-only
// boolean that accepts only the bare form or =true, once, and is refused
// before any connection when paired with -partition, -offset or -dry-run, or
// when the flag package takes it as another flag's value.
func TestSkipMissingRouteFlagRejections(t *testing.T) {
	cluster, brokers := kfakeCluster(t)
	var log wireLog
	cluster.Control(log.observe)

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"with partition", []string{"-topic", "dlq", "-skip-missing-route", "-partition", "0", "-offset", "0"}, "bulk replay only"},
		{"with dry-run", []string{"-topic", "dlq", "-skip-missing-route", "-dry-run"}, "bulk replay only"},
		{"equals false", []string{"-topic", "dlq", "-skip-missing-route=false"}, "invalid value for -skip-missing-route"},
		{"repeated", []string{"-topic", "dlq", "-skip-missing-route", "-skip-missing-route"}, "invalid value for -skip-missing-route"},
		{"swallowed by -topic", []string{"-topic", "-skip-missing-route", "-topic", "dlq"}, "-skip-missing-route was taken as another flag's value"},
		{"swallowed double dash", []string{"-topic", "--skip-missing-route", "-topic", "dlq"}, "-skip-missing-route was taken as another flag's value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var stdout, stderr bytes.Buffer
			args := append([]string{"dlq", "replay", "-brokers", brokers}, tc.args...)
			if code := run(ctx, args, &stdout, &stderr); code != 2 {
				t.Fatalf("run(%v) = %d, want 2; stderr: %s", tc.args, code, stderr.String())
			}
			if got := stderr.String(); !strings.Contains(got, tc.want) {
				t.Errorf("stderr = %q, want it to contain %q", got, tc.want)
			}
			if n := len(log.snapshot()); n != 0 {
				t.Errorf("run(%v) sent %d requests, want 0: refused before connecting", tc.args, n)
			}
		})
	}
}

// TestAllowTopicFlag proves -allow-topic restricts the replay destinations: a
// record naming another topic stops the run before it is published, with and
// without -skip-missing-route, on the bulk and the single path, and the flag
// is repeatable and comma-separated. -allow-topic with -dry-run, an empty
// name, or a swallowed spelling is a usage error before any connection.
func TestAllowTopicFlag(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	other := testenv.Topic(t, brokers, 1)
	victim := testenv.Topic(t, brokers, 1)
	b := strings.Join(brokers, ",")

	forged := &kgo.Record{
		Topic: dlqTopic, Value: []byte("forged"),
		Headers: []kgo.RecordHeader{{Key: dlq.HeaderSourceTopic, Value: []byte(victim)}},
	}
	foreign := &kgo.Record{Topic: dlqTopic, Value: []byte("foreign")}
	testenv.Produce(t, brokers, replayRecord(dlqTopic, dest, 0, 0), foreign, forged, replayRecord(dlqTopic, other, 0, 1))

	// Bulk, comma-separated list: the foreign record is skipped, the forged
	// record stops the run before it is published, and the record after it is
	// not reached. Exit 1.
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic, "-allow-topic", dest + "," + other, "-skip-missing-route"}
	if code := run(ctx, args, &stdout, &stderr); code != 1 {
		t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
	}
	if got := stderr.String(); !strings.Contains(got, victim) {
		t.Errorf("stderr = %q, want it to name the disallowed destination %q", got, victim)
	}
	if got := testenv.End(t, brokers, victim); got[0] != 0 {
		t.Errorf("victim end = %v, want {0: 0}: the forged record must not be published", got)
	}
	if got := tokens(t, brokers, dest); len(got) != 1 || got["0/0"] != 1 {
		t.Errorf("dest tokens = %v, want {0/0: 1}", got)
	}
	if got := tokens(t, brokers, other); len(got) != 0 {
		t.Errorf("other tokens = %v, want none: the run stops at the forged record", got)
	}

	// Repeatable form, and a second run with no disallowed record left: the
	// forged record still stops it, so pre-seed the checkpoint past it and
	// replay the last record.
	commitDLQ(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic, 0, 3)
	stdout.Reset()
	stderr.Reset()
	args = []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic, "-allow-topic", dest, "-allow-topic", other}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("repeat run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
	}
	if got := stdout.String(); !strings.Contains(got, "replayed 1 record(s)") {
		t.Errorf("repeat run stdout = %q, want one replayed record", got)
	}
	if got := tokens(t, brokers, other); len(got) != 1 || got["0/1"] != 1 {
		t.Errorf("other tokens = %v, want {0/1: 1}", got)
	}

	// Single replay: the allow-list applies, and a disallowed destination is
	// refused before publishing.
	stdout.Reset()
	stderr.Reset()
	args = []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic, "-partition", "0", "-offset", "2", "-allow-topic", dest}
	if code := run(ctx, args, &stdout, &stderr); code != 1 {
		t.Fatalf("single run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
	}
	if got := testenv.End(t, brokers, victim); got[0] != 0 {
		t.Errorf("victim end = %v, want {0: 0}: the single replay must not publish a disallowed destination", got)
	}
}

// TestAllowTopicFlagRejections proves -allow-topic is refused before any
// connection with -dry-run, with an empty name, or when the flag package takes
// it as another flag's value.
func TestAllowTopicFlagRejections(t *testing.T) {
	cluster, brokers := kfakeCluster(t)
	var log wireLog
	cluster.Control(log.observe)

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"with dry-run", []string{"-topic", "dlq", "-allow-topic", "src", "-dry-run"}, "-allow-topic"},
		{"empty name", []string{"-topic", "dlq", "-allow-topic", ""}, "-allow-topic"},
		{"empty comma element", []string{"-topic", "dlq", "-allow-topic", "src,"}, "-allow-topic"},
		{"swallowed by -topic", []string{"-topic", "-allow-topic", "-topic", "dlq"}, "-allow-topic was taken as another flag's value"},
		{"swallowed by -sasl-user", []string{"-topic", "dlq", "-sasl-user", "-allow-topic"}, "-allow-topic was taken as another flag's value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var stdout, stderr bytes.Buffer
			args := append([]string{"dlq", "replay", "-brokers", brokers}, tc.args...)
			if code := run(ctx, args, &stdout, &stderr); code != 2 {
				t.Fatalf("run(%v) = %d, want 2; stderr: %s", tc.args, code, stderr.String())
			}
			if got := stderr.String(); !strings.Contains(got, tc.want) {
				t.Errorf("stderr = %q, want it to contain %q", got, tc.want)
			}
			if n := len(log.snapshot()); n != 0 {
				t.Errorf("run(%v) sent %d requests, want 0: refused before connecting", tc.args, n)
			}
		})
	}
}
