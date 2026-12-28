package main

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// bulkReplay runs one bulk replay and returns its exit code and both streams.
func bulkReplay(t *testing.T, brokers []string, topic string, extra ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", topic}
	code := run(ctx, append(args, extra...), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

// checkpointWarning is the exact line for a checkpoint below the log start.
func checkpointWarning(topic string, p int32, checkpoint, start int64) string {
	return fmt.Sprintf("warning: %s partition %d: replay checkpoint %d is below log start %d; %d offset(s) below log start; replay starts no earlier than offset %d\n",
		topic, p, checkpoint, start, start-checkpoint, start)
}

// TestReplayRetentionWarning proves a bulk replay whose checkpoints are below
// the retained log start warns once per affected partition, in partition
// order, and replays the retained records with the exit code unchanged. The
// offsets before a checkpoint were already replayed and are not counted.
func TestReplayRetentionWarning(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 2)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 6)
	seedReplayRecords(t, brokers, dlqTopic, dest, 1, 4)
	group := "offsetkeeper-replay." + dlqTopic
	// Partition 0 loses offsets 2 and 3, partition 1 loses offset 1.
	commitDLQ(t, brokers, group, dlqTopic, 0, 2)
	commitDLQ(t, brokers, group, dlqTopic, 1, 1)
	deleteTo(t, brokers, dlqTopic, 0, 4)
	deleteTo(t, brokers, dlqTopic, 1, 2)

	code, stdout, stderr := bulkReplay(t, brokers, dlqTopic)
	if code != 0 {
		t.Fatalf("run = %d, want 0 (the warning does not change the exit code); stderr: %s", code, stderr)
	}
	if want := checkpointWarning(dlqTopic, 0, 2, 4) + checkpointWarning(dlqTopic, 1, 1, 2); stderr != want {
		t.Errorf("stderr = %q, want %q", stderr, want)
	}
	if got, want := stdout, "replayed 4 record(s)\n"; got != want {
		t.Errorf("replay stdout = %q, want %q", got, want)
	}
	got := tokens(t, brokers, dest)
	want := map[string]int{"0/4": 1, "0/5": 1, "1/2": 1, "1/3": 1}
	if !maps.Equal(got, want) {
		t.Errorf("dest tokens = %v, want exactly %v", got, want)
	}
}

// TestReplayMidRunWarning proves a log start that moves past the read while a
// paced first replay runs is warned about, naming the next offset.
func TestReplayMidRunWarning(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	const n = 80 // more than one fetch holds
	for i := range n {
		// Big records, so the client cannot buffer the whole queue.
		r := replayRecord(dlqTopic, dest, 0, i)
		r.Value = bytes.Repeat([]byte("x"), 900<<10)
		testenv.Produce(t, brokers, r)
	}
	var code int
	var stdout, stderr string
	done := make(chan struct{})
	go func() {
		defer close(done)
		code, stdout, stderr = bulkReplay(t, brokers, dlqTopic, "-rate", "20")
	}()
	group := "offsetkeeper-replay." + dlqTopic
	testenv.Eventually(t, 15*time.Second, func() bool { return testenv.Committed(t, brokers, group, dlqTopic)[0] >= 1 }, "first checkpoint")
	deleteTo(t, brokers, dlqTopic, 0, n-1)
	<-done

	if code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr)
	}
	var replayed int
	if _, err := fmt.Sscanf(stdout, "replayed %d record(s)", &replayed); err != nil || replayed >= n {
		t.Fatalf("stdout = %q, want fewer than %d records replayed", stdout, n)
	}
	next := replayed - 1 // records [0, next) then the last one
	want := fmt.Sprintf("warning: %s partition 0: replay next offset %d is below log start %d; %d offset(s) below log start; replay starts no earlier than offset %d\n",
		dlqTopic, next, n-1, n-1-next, n-1)
	if stderr != want {
		t.Errorf("stderr = %q, want %q", stderr, want)
	}
}

// TestReplayMarkerGapNoWarn proves a transaction-marker gap above the log
// start is not reported.
func TestReplayMarkerGapNoWarn(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.TransactionalID(dlqTopic), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, replayRecord(dlqTopic, dest, 0, 0)).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 1) // offset 2, past the marker at 1

	code, stdout, stderr := bulkReplay(t, brokers, dlqTopic)
	if code != 0 || stderr != "" || stdout != "replayed 2 record(s)\n" {
		t.Errorf("run = %d, stdout %q, stderr %q; want 0, 2 replayed, no warning", code, stdout, stderr)
	}
}

// TestReplayEmptiedPartitionWarns proves a partition emptied past a checkpoint
// of 0 is warned about, again on the next run since nothing moves it.
func TestReplayEmptiedPartitionWarns(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 3)
	commitDLQ(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic, 0, 0)
	deleteTo(t, brokers, dlqTopic, 0, 3)

	for range 2 {
		code, stdout, stderr := bulkReplay(t, brokers, dlqTopic)
		if want := checkpointWarning(dlqTopic, 0, 0, 3); code != 0 || stderr != want || stdout != "replayed 0 record(s)\n" {
			t.Errorf("run = %d, stdout %q, stderr %q; want 0, 0 replayed, %q", code, stdout, stderr, want)
		}
	}
}

// TestReplayLimitWarning proves -limit warns for every affected partition,
// including one it stops before, and that one is warned about again.
func TestReplayLimitWarning(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 2)
	dest := testenv.Topic(t, brokers, 1)
	for p := range int32(2) {
		seedReplayRecords(t, brokers, dlqTopic, dest, p, 4)
		commitDLQ(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic, p, 1)
		deleteTo(t, brokers, dlqTopic, p, 2)
	}
	const limited = "replayed 1 record(s); stopped at -limit 1, more records may remain\n"

	code, stdout, stderr := bulkReplay(t, brokers, dlqTopic, "-limit", "1")
	if want := checkpointWarning(dlqTopic, 0, 1, 2) + checkpointWarning(dlqTopic, 1, 1, 2); code != 0 || stderr != want || stdout != limited {
		t.Fatalf("run = %d, stdout %q, stderr %q; want 0, %q, %q", code, stdout, stderr, limited, want)
	}
	other := int32(0) // the partition the first run did not reach
	if tokens(t, brokers, dest)["0/2"] == 1 {
		other = 1
	}
	code, stdout, stderr = bulkReplay(t, brokers, dlqTopic, "-limit", "1")
	if want := checkpointWarning(dlqTopic, other, 1, 2); code != 0 || stderr != want || stdout != limited {
		t.Errorf("run = %d, stdout %q, stderr %q; want 0, %q, %q", code, stdout, stderr, limited, want)
	}
}

// TestReplayTrimmedNoCheckpointNoWarn proves a first replay of a trimmed
// queue warns nothing: retention deleted records before any checkpoint
// existed, so there is no checkpoint below the log start to warn about.
func TestReplayTrimmedNoCheckpointNoWarn(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 4)
	deleteTo(t, brokers, dlqTopic, 0, 2) // log start 2, no checkpoint ever

	code, stdout, stderr := bulkReplay(t, brokers, dlqTopic)
	if code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr)
	}
	if strings.Contains(stderr, "warning:") {
		t.Errorf("stderr = %q, want no warning for a first replay of a trimmed queue", stderr)
	}
	if got, want := stdout, "replayed 2 record(s)\n"; got != want {
		t.Errorf("replay stdout = %q, want %q", got, want)
	}
	got := tokens(t, brokers, dest)
	if len(got) != 2 || got["0/2"] != 1 || got["0/3"] != 1 {
		t.Errorf("dest tokens = %v, want exactly 0/2 and 0/3 once each", got)
	}
}

// TestReplayCheckpointAtLogStartNoWarn proves a checkpoint equal to the
// retained log start warns nothing: nothing was deleted past the checkpoint,
// so the replay resumes exactly where it left off.
func TestReplayCheckpointAtLogStartNoWarn(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 4)
	commitDLQ(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic, 0, 2)
	deleteTo(t, brokers, dlqTopic, 0, 2) // log start 2 == checkpoint

	code, stdout, stderr := bulkReplay(t, brokers, dlqTopic)
	if code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr)
	}
	if strings.Contains(stderr, "warning:") {
		t.Errorf("stderr = %q, want no warning when the checkpoint equals the log start", stderr)
	}
	if got, want := stdout, "replayed 2 record(s)\n"; got != want {
		t.Errorf("replay stdout = %q, want %q", got, want)
	}
	got := tokens(t, brokers, dest)
	if len(got) != 2 || got["0/2"] != 1 || got["0/3"] != 1 {
		t.Errorf("dest tokens = %v, want exactly 0/2 and 0/3 once each", got)
	}
}

// TestReplayAllDeletedMidRunEnds proves a bulk replay ends with the warning
// and the lost count when everything left above the read is deleted mid-run:
// the log start reaches the run's end, so no record follows the gap and the
// run must not wait for a record that never comes. The other readers keep
// their behaviour: List, -dry-run and single replay pass no lost callback and
// still wait for a visible record or cancellation.
func TestReplayAllDeletedMidRunEnds(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	// 80 records of 900 KiB (72 MiB) exceed the client's fetch buffer, so the
	// reader cannot hold the whole queue: the delete below empties records it
	// has not fetched yet, which is the mid-run case this test proves.
	const n = 80
	for i := range n {
		// Big records, so the client cannot buffer the whole queue.
		r := replayRecord(dlqTopic, dest, 0, i)
		r.Value = bytes.Repeat([]byte("x"), 900<<10)
		testenv.Produce(t, brokers, r)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	var code int
	done := make(chan struct{})
	go func() {
		defer close(done)
		code = run(ctx, []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-rate", "20"}, &stdout, &stderr)
	}()
	group := "offsetkeeper-replay." + dlqTopic
	testenv.Eventually(t, 15*time.Second, func() bool { return testenv.Committed(t, brokers, group, dlqTopic)[0] >= 1 }, "first checkpoint")
	deleteTo(t, brokers, dlqTopic, 0, n) // everything left is gone: log start == end == n
	<-done

	if code != 0 {
		t.Fatalf("run = %d, want 0 (ending at the deleted tail is not an error); stderr: %s", code, stderr.String())
	}
	var replayed int
	if _, err := fmt.Sscanf(stdout.String(), "replayed %d record(s)", &replayed); err != nil || replayed == 0 || replayed >= n {
		t.Fatalf("stdout = %q, want a partial replay of fewer than %d records", stdout.String(), n)
	}
	want := fmt.Sprintf("warning: %s partition 0: replay next offset %d is below log start %d; %d offset(s) below log start; replay starts no earlier than offset %d\n",
		dlqTopic, replayed, n, n-replayed, n)
	if stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}
