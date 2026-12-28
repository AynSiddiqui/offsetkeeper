package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// TestReplayEndsWhileOtherPartitionWritten proves a bulk replay ends while
// another partition keeps receiving DLQ records: the run finishes partition 1
// and it leaves the consumer, and the records still arriving on it cannot keep
// the read from noticing that everything left above the read on partition 0
// was deleted. The run ends with the warning and exit 0 instead of waiting
// until it is cancelled.
func TestReplayEndsWhileOtherPartitionWritten(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 2)
	dest := testenv.Topic(t, brokers, 1)
	// 80 records of 900 KiB (72 MiB) exceed the client's fetch buffer, so the
	// delete below empties records the run has not fetched yet: the run must
	// end on the deleted tail, not on records it still holds.
	const n = 80
	const p1Seeded = 2 // replayed by the run before it finishes partition 1
	for i := range n {
		r := replayRecord(dlqTopic, dest, 0, i)
		r.Value = bytes.Repeat([]byte("x"), 900<<10)
		testenv.Produce(t, brokers, r)
	}
	seedReplayRecords(t, brokers, dlqTopic, dest, 1, p1Seeded)
	group := "offsetkeeper-replay." + dlqTopic
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	done := make(chan struct{})
	var stdout, stderr bytes.Buffer
	var code int
	go func() {
		defer close(done)
		code = run(ctx, []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-rate", "20"}, &stdout, &stderr)
	}()
	// Wait for the run to commit both seeded partition 1 records: the range
	// selection ran before the first commit, and the writer below must not add
	// a partition 1 record before it, or the snapshot holds more than the
	// p1Seeded records the count at the end assumes.
	testenv.Eventually(t, 15*time.Second, func() bool { return testenv.Committed(t, brokers, group, dlqTopic)[1] >= p1Seeded }, "the seeded partition 1 records committed")
	// A live writer keeps adding records to partition 1, the partition the run
	// has finished and left the consumer: records still arriving on it must
	// not keep the run from noticing partition 0's deleted tail.
	stop, written := make(chan struct{}), make(chan struct{})
	var produced atomic.Int64
	var werr error // the writer's first produce error; read after <-written
	go func() {
		defer close(written)
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.DisableClientMetrics())
		if err != nil {
			t.Errorf("writer client: %v", err)
			return
		}
		defer cl.Close()
		tk := time.NewTicker(500 * time.Millisecond)
		defer tk.Stop()
		for i := p1Seeded; ; i++ {
			select {
			case <-stop:
				return
			case <-tk.C:
				if err := cl.ProduceSync(context.Background(), replayRecord(dlqTopic, dest, 1, i)).FirstErr(); err != nil {
					werr = err
					return
				}
				produced.Add(1)
			}
		}
	}()
	testenv.Eventually(t, 15*time.Second, func() bool { return testenv.Committed(t, brokers, group, dlqTopic)[0] >= 1 }, "first checkpoint")
	before := produced.Load()
	deleteTo(t, brokers, dlqTopic, 0, n) // everything left above the read is gone
	<-done
	close(stop)
	<-written
	if werr != nil {
		t.Errorf("writer: produce: %v", werr)
	}
	if produced.Load() == before {
		t.Error("no write landed on partition 1 while the run waited for partition 0's deleted tail")
	}

	if code != 0 {
		t.Fatalf("run = %d, want 0: the run must end while partition 1 is still written, not wait for cancellation; stderr: %s", code, stderr.String())
	}
	var replayed int
	if _, err := fmt.Sscanf(stdout.String(), "replayed %d record(s)", &replayed); err != nil || replayed == 0 || replayed >= n {
		t.Fatalf("stdout = %q, want a partial replay of fewer than %d records", stdout.String(), n)
	}
	// The count covers both partitions; the warning names partition 0's read
	// position, which is the count less the p1 records replayed before it
	// finished.
	read0 := replayed - p1Seeded
	want := fmt.Sprintf("warning: %s partition 0: replay next offset %d is below log start %d; %d offset(s) below log start; replay starts no earlier than offset %d\n",
		dlqTopic, read0, n, n-read0, n)
	if stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestReplayStaggeredDeletionWhileFinishedPartitionWritten proves a
// partition the idle check finished leaves the consumer even though records
// keep arriving on it: partition 0's record is deleted behind a stalled
// fetch and the idle check finishes partition 0; partition 1 is deleted only
// after that, while a writer keeps adding records to partition 0. If the
// finished partition stayed in the consumer, those records would keep the
// read from going idle and partition 1 would never finish: the run would
// wait until its context ends instead of ending with both warnings and exit 0.
func TestReplayStaggeredDeletionWhileFinishedPartitionWritten(t *testing.T) {
	cluster := testenv.Kfake(t)
	brokers := cluster.ListenAddrs()
	dlqTopic := testenv.Topic(t, brokers, 2)
	dest := testenv.Topic(t, brokers, 1)
	for p := range 2 {
		seedReplayRecords(t, brokers, dlqTopic, dest, int32(p), 1)
	}
	// Every fetch is held until the test releases it, so the run's only way
	// past the fetches is the idle check's log-start lookup. Held, not failed:
	// failed fetches put the client into a backoff that can outlast the idle
	// wait, and the test would pass with partition 0 still in the consumer.
	release := make(chan struct{})
	released := sync.OnceFunc(func() { close(release) })
	t.Cleanup(released) // runs before the cluster closes
	started := make(chan struct{}, 1)
	cluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		select {
		case started <- struct{}{}:
		default:
		}
		cluster.SleepControl(func() { <-release })
		return nil, nil, false
	})
	// Count the run's ListOffsets requests: the range selection issues two at
	// startup (log start and end), so the third is the idle check's first
	// log-start lookup.
	lookups := make(chan struct{}, 16)
	cluster.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		lookups <- struct{}{}
		return nil, nil, false
	})
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	done := make(chan int, 1)
	var stdout, stderr bytes.Buffer
	go func() {
		done <- run(ctx, []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic}, &stdout, &stderr)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatalf("the run's first fetch: %v", ctx.Err())
	}
	deleteTo(t, brokers, dlqTopic, 0, 1) // partition 0's record is gone behind the stall
	// A live writer starts adding records to partition 0 while the fetches are
	// still held, so when the test releases them partition 0 already holds
	// records: the reader's first fetch returns them and keeps the read alive.
	// That is exactly what a finished-but-not-removed partition does, and what
	// the removal prevents. The writer runs until the run ends.
	stop, written := make(chan struct{}), make(chan struct{})
	var produced atomic.Int64
	var werr error // the writer's first produce error; read after <-written
	go func() {
		defer close(written)
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.DisableClientMetrics())
		if err != nil {
			t.Errorf("writer client: %v", err)
			return
		}
		defer cl.Close()
		tk := time.NewTicker(200 * time.Millisecond)
		defer tk.Stop()
		for i := 1; ; i++ {
			select {
			case <-stop:
				return
			case <-tk.C:
				if err := cl.ProduceSync(context.Background(), replayRecord(dlqTopic, dest, 0, i)).FirstErr(); err != nil {
					werr = err
					return
				}
				produced.Add(1)
			}
		}
	}()
	testenv.Eventually(t, 15*time.Second, func() bool { return produced.Load() > 0 }, "the writer's first record")
	// The two range lookups, then the idle check's lookups: the third sees
	// partition 0's log start past its range end and finishes it, and the
	// fourth asks again with partition 1 still alive, proving the run is still
	// reading. Only now is partition 1's deletion staggered after partition 0's.
	for range 4 {
		select {
		case <-lookups:
		case <-ctx.Done():
			t.Fatalf("the run stopped asking for log starts: %v", ctx.Err())
		}
	}
	deleteTo(t, brokers, dlqTopic, 1, 1) // staggered: partition 1 dies after partition 0
	released()
	code := <-done
	close(stop)
	<-written
	if werr != nil {
		t.Errorf("writer: produce: %v", werr)
	}
	if produced.Load() == 0 {
		t.Error("no write landed on partition 0 while the run waited for partition 1")
	}
	if code != 0 {
		t.Fatalf("run = %d, want 0: records still arriving on the finished partition 0 must not keep partition 1 from finishing; stderr: %s", code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 0 record(s)\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	const lost = "warning: %s partition %d: replay next offset 0 is below log start 1; 1 offset(s) below log start; replay starts no earlier than offset 1\n"
	want := fmt.Sprintf(lost+lost, dlqTopic, 0, dlqTopic, 1)
	if stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestReplaySurvivesListOffsetsFault proves a broker fault during a quiet read
// does not end the run: fetches are down and every ListOffsets the idle
// check's log-start lookup sends answers LEADER_NOT_AVAILABLE. The lookup
// failure ends nothing: the next idle poll asks again, and when the fetches
// recover every record still replays. The test counts the faulted lookups and
// requires at least one, so it cannot pass without the idle check asking.
func TestReplaySurvivesListOffsetsFault(t *testing.T) {
	cluster := testenv.Kfake(t)
	brokers := cluster.ListenAddrs()
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 5)
	// The fault starts at the run's first DLQ fetch and lasts past one idle
	// wait, so the idle check's lookup fails while the fault is on.
	var bad, once atomic.Bool
	var faulted atomic.Int64
	cluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if once.CompareAndSwap(false, true) {
			bad.Store(true)
			time.AfterFunc(4*time.Second, func() { bad.Store(false) })
		}
		if bad.Load() {
			return nil, errors.New("fetch conn dies"), true
		}
		return nil, nil, false
	})
	cluster.ControlKey(int16(kmsg.ListOffsets), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if !bad.Load() {
			return nil, nil, false
		}
		faulted.Add(1)
		resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
		for _, rt := range req.(*kmsg.ListOffsetsRequest).Topics {
			ot := kmsg.NewListOffsetsResponseTopic()
			ot.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				op := kmsg.NewListOffsetsResponseTopicPartition()
				op.Partition = rp.Partition
				op.ErrorCode = kerr.LeaderNotAvailable.Code
				ot.Partitions = append(ot.Partitions, op)
			}
			resp.Topics = append(resp.Topics, ot)
		}
		return resp, nil, true
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run = %d, want 0: a ListOffsets fault during a quiet read must not end the run; stderr: %s", code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 5 record(s)\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if faulted.Load() == 0 {
		t.Error("no log-start lookup was faulted inside the 4 s window: the run never reached the idle check")
	}
}

// TestReplayEndsWhileOtherLookupFails proves the log-start lookup is judged
// per partition: partition 1 lives on a second broker that drops every
// ListOffsets, so the lookup as a whole returns an error, and partition 0's
// deleted tail must still be finished.
func TestReplayEndsWhileOtherLookupFails(t *testing.T) {
	testenv.Kfake(t) // skips the fault injection on real brokers
	cluster, err := kfake.NewCluster(kfake.NumBrokers(2))
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(cluster.Close)
	brokers := cluster.ListenAddrs()
	dlqTopic := testenv.Topic(t, brokers, 2)
	dest := testenv.Topic(t, brokers, 1)
	for p := range 2 {
		if err := cluster.MoveTopicPartition(dlqTopic, int32(p), int32(p)); err != nil {
			t.Fatal(err)
		}
		seedReplayRecords(t, brokers, dlqTopic, dest, int32(p), 1)
	}
	var bad, release atomic.Bool
	fetched := make(chan struct{}, 1)
	cluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		bad.Store(true) // the range lookups are done once the read fetches
		select {
		case fetched <- struct{}{}:
		default:
		}
		if !release.Load() {
			return nil, errors.New("stalled"), true
		}
		return nil, nil, false
	})
	cluster.ControlKey(int16(kmsg.ListOffsets), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if bad.Load() && cluster.CurrentNode() == 1 {
			return nil, errors.New("leader down"), true
		}
		return nil, nil, false
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan int, 1)
	var stdout, stderr bytes.Buffer
	go func() {
		done <- run(ctx, []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic}, &stdout, &stderr)
	}()
	select {
	case <-fetched:
	case <-ctx.Done():
		t.Fatalf("the run's first fetch: %v", ctx.Err())
	}
	deleteTo(t, brokers, dlqTopic, 0, 1)
	release.Store(true)
	if code := <-done; code != 0 {
		t.Fatalf("run = %d, want 0: partition 1's failed lookup must not keep partition 0 from finishing; stderr: %s", code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 1 record(s)\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	want := fmt.Sprintf("warning: %s partition 0: replay next offset 0 is below log start 1; 1 offset(s) below log start; replay starts no earlier than offset 1\n", dlqTopic)
	if stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestReplayPartialDeletionReplaysRest proves a partial deletion made while
// the read is stalled still replays every remaining record: the idle check
// finishes a partition only when the log start has reached the end of its
// range, not when it has passed the read. Offsets 0 to 4 of 10 are deleted
// mid-stall; offsets 5 to 9 still replay.
func TestReplayPartialDeletionReplaysRest(t *testing.T) {
	cluster := testenv.Kfake(t)
	brokers := cluster.ListenAddrs()
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 10)
	// Fetches stall for 4 s from the run's first DLQ fetch; the deletion below
	// lands inside the stall, before the idle check's first lookup.
	var bad, once atomic.Bool
	stalled := make(chan struct{}, 1)
	cluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if once.CompareAndSwap(false, true) {
			bad.Store(true)
			time.AfterFunc(4*time.Second, func() { bad.Store(false) })
			stalled <- struct{}{}
		}
		if bad.Load() {
			return nil, errors.New("stalled"), true
		}
		return nil, nil, false
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan struct{})
	var stdout, stderr bytes.Buffer
	var code int
	go func() {
		defer close(done)
		code = run(ctx, []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic}, &stdout, &stderr)
	}()
	select {
	case <-stalled:
	case <-ctx.Done():
		t.Fatalf("the run's first fetch never stalled the read: %v", ctx.Err())
	}
	deleteTo(t, brokers, dlqTopic, 0, 5) // offsets 0 to 4 are gone mid-stall
	<-done
	if code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 5 record(s)\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic); got[0] != 10 {
		t.Errorf("replay checkpoint = %v, want partition 0 at 10", got)
	}
	// The read passed the gap: the run warned about the offsets below the new
	// log start before replaying the rest.
	if got, want := stderr.String(), fmt.Sprintf("warning: %s partition 0: replay next offset 0 is below log start 5; 5 offset(s) below log start; replay starts no earlier than offset 5\n", dlqTopic); got != want {
		t.Errorf("stderr = %q, want %q", got, want)
	}
}

// TestListDryRunSingleReplayKeepWaiting proves the idle end is the bulk
// replay's alone: with the record deleted before the reader's first fetch can
// deliver it, dlq list, -dry-run and a single replay keep waiting past the
// idle wait that ends a bulk replay, and end only when the run's context ends.
func TestListDryRunSingleReplayKeepWaiting(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  []string
	}{
		{"dlq list", []string{"dlq", "list"}},
		{"-dry-run", []string{"dlq", "replay", "-dry-run"}},
		{"single replay", []string{"dlq", "replay", "-partition", "0", "-offset", "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cluster := testenv.Kfake(t)
			brokers := cluster.ListenAddrs()
			dlqTopic := testenv.Topic(t, brokers, 1)
			dest := testenv.Topic(t, brokers, 1)
			seedReplayRecords(t, brokers, dlqTopic, dest, 0, 1)
			// The reader's fetches fail until the test lets them through, so
			// the deletion below lands before any fetch delivers the record.
			var bad, sawFetch atomic.Bool
			bad.Store(true)
			cluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				sawFetch.Store(true)
				if bad.Load() {
					return nil, errors.New("stalled"), true
				}
				return nil, nil, false
			})
			args := append(append([]string{}, tc.cmd...), "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			done := make(chan int, 1)
			go func() {
				var stdout, stderr bytes.Buffer
				done <- run(ctx, args, &stdout, &stderr)
			}()
			testenv.Eventually(t, 15*time.Second, sawFetch.Load, "the reader's first fetch")
			deleteTo(t, brokers, dlqTopic, 0, 1) // the record is gone before any fetch delivers it
			bad.Store(false)
			// The reader must still be waiting well past the idle wait that
			// ends a bulk replay: ending here means it ended on idle.
			select {
			case code := <-done:
				t.Fatalf("the run ended on idle with code %d; dlq list, -dry-run and a single replay keep waiting until cancelled", code)
			case <-time.After(4 * time.Second):
			}
			cancel() // the context ends the wait, as Ctrl-C ends it
			if code := <-done; code == 0 {
				t.Error("a run cancelled while waiting must exit non-zero")
			}
		})
	}
}
