package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

const (
	awaitTimeout = 20 * time.Second
	pollTick     = 10 * time.Millisecond
)

// await polls cond until it holds or the deadline passes; no time.Sleep.
func await(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(awaitTimeout)
	tk := time.NewTicker(pollTick)
	defer tk.Stop()
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		<-tk.C
	}
}

func newCluster(t *testing.T, topic string, partitions int32) (*kfake.Cluster, []string) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if err := c.CreateTopic(topic, partitions, nil); err != nil {
		t.Fatal(err)
	}
	return c, c.ListenAddrs()
}

func names(t *testing.T) (topic, group string) {
	t.Helper()
	topic = strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	return topic, topic + "-group"
}

func openCount(tr *Tracker) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return len(tr.open)
}

func countsOf(tr *Tracker, k partKey) counts {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.counts[k]
}

// failBrokerReads answers every ListOffsets and OffsetFetch with an error,
// so the tracker's independent reads fail and read as not fresh, while the
// cluster keeps serving the consumer.
func failBrokerReads(c *kfake.Cluster) {
	for _, key := range []int16{int16(kmsg.ListOffsets), int16(kmsg.OffsetFetch)} {
		c.ControlKey(key, func(kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			return nil, errors.New("injected read failure"), true
		})
	}
}

// awaitRunNil waits for offsetkeeper.Run to return in a test goroutine and
// fails the test unless it returned nil; the cleanup cancels the context, so
// a clean shutdown returns nil.
func awaitRunNil(t *testing.T, done <-chan error) {
	t.Helper()
	if err := <-done; err != nil {
		t.Errorf("offsetkeeper.Run = %v, want nil", err)
	}
}

// A hung handler: the open attempt shows with its age while the handler
// runs and is gone when it returns. Mutant: not tracking it fails.
func TestHungHandler(t *testing.T) {
	topic, _ := names(t)
	_, brokers := newCluster(t, topic, 1)
	tr := NewTracker(offsetkeeper.Config{Brokers: brokers, Topics: []string{topic}})
	release := make(chan struct{})
	var once sync.Once
	unhang := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unhang)
	h := tr.Wrap(func(_ context.Context, _ *kgo.Record) error {
		<-release
		return nil
	})
	done := make(chan error, 1)
	go func() { done <- h(context.Background(), &kgo.Record{Topic: topic, Partition: 0, Offset: 7}) }()

	await(t, "the open attempt", func() bool { return openCount(tr) == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := tr.Snapshot(ctx)[partKey{topic, 0}]
	if len(f.open) != 1 || f.open[0].offset != 7 || f.open[0].age <= 0 {
		t.Errorf("Snapshot open = %+v, want one attempt at offset 7 with an age", f.open)
	}
	var out bytes.Buffer
	printSnapshots(&out, tr.Snapshot(ctx), time.Now())
	if line := out.String(); strings.Count(line, "\n") != 1 || !strings.Contains(line, "open=offset 7") {
		t.Errorf("printed %q, want one line with the open attempt at offset 7", line)
	}
	unhang()
	if err := <-done; err != nil {
		t.Errorf("handler = %v, want nil", err)
	}
	await(t, "the entry to close", func() bool { return openCount(tr) == 0 })
}

// A panicking handler and a Goexit'ing one: defer removes the entry on both
// and keeps its meaning. Mutant: closing after the call fails.
func TestPanicAndGoexitCleanup(t *testing.T) {
	tr := NewTracker(offsetkeeper.Config{Topics: []string{"t"}})
	rec := &kgo.Record{Topic: "t", Partition: 0, Offset: 1}
	// run calls h in a goroutine the test owns and waits for; the channel
	// carries what recover saw, nil when nothing panicked.
	run := func(h offsetkeeper.Handler) chan any {
		recovered := make(chan any, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() { recovered <- recover() }()
			_ = h(context.Background(), rec)
		}()
		await(t, "the goroutine to finish", func() bool {
			select {
			case <-done:
				return true
			default:
				return false
			}
		})
		return recovered
	}

	if got := <-run(tr.Wrap(func(context.Context, *kgo.Record) error { panic("boom") })); got != "boom" {
		t.Errorf("recovered = %v, want boom: the panic must keep its meaning", got)
	}
	if n := openCount(tr); n != 0 {
		t.Errorf("open attempts after panic = %d, want 0", n)
	}
	run(tr.Wrap(func(context.Context, *kgo.Record) error {
		runtime.Goexit()
		return nil // never reached: Goexit ends the goroutine
	}))
	if n := openCount(tr); n != 0 {
		t.Errorf("open attempts after Goexit = %d, want 0", n)
	}
}

// Two live attempts of one record - an old owner's handler and a redelivery
// - overlapping: each has its own id, both are tracked, and ending one never
// removes the other's entry. Mutant: ending one removes the other's entry.
func TestOverlappingAttempts(t *testing.T) {
	tr := NewTracker(offsetkeeper.Config{Topics: []string{"t"}})
	rec := &kgo.Record{Topic: "t", Partition: 0, Offset: 5}
	first, second := make(chan struct{}), make(chan struct{})
	var n atomic.Int32
	h := tr.Wrap(func(_ context.Context, _ *kgo.Record) error {
		if n.Add(1) == 1 {
			<-first
		} else {
			<-second
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	go func() { _ = h(ctx, rec) }()
	await(t, "the first attempt", func() bool { return openCount(tr) == 1 })
	go func() { _ = h(ctx, rec) }()
	await(t, "the second attempt", func() bool { return openCount(tr) == 2 })
	close(first)
	await(t, "the first to end", func() bool { return openCount(tr) == 1 })
	close(second)
	await(t, "the second to end", func() bool { return openCount(tr) == 0 })
}

// Attempt identity is the counter, not the clock: two attempts of one record
// get distinct, incrementing ids even when their clocks read the same time,
// and ending one never removes the other's entry. Mutant: keying by start
// time or reusing one id fails.
func TestAttemptIdentityCounter(t *testing.T) {
	tr := NewTracker(offsetkeeper.Config{Topics: []string{"t"}})
	rec := &kgo.Record{Topic: "t", Partition: 0, Offset: 5}
	id1, ok1 := tr.begin(rec)
	id2, ok2 := tr.begin(rec)
	if !ok1 || !ok2 {
		t.Fatalf("begin twice = (%v, %v), want both tracked", ok1, ok2)
	}
	if id1 == id2 || id2 <= id1 {
		t.Errorf("ids = %d then %d, want distinct incrementing ids", id1, id2)
	}
	if n := openCount(tr); n != 2 {
		t.Errorf("open attempts = %d, want 2", n)
	}
	tr.end(id1)
	if n := openCount(tr); n != 1 {
		t.Errorf("open after ending one = %d, want 1", n)
	}
	tr.end(id2)
	if n := openCount(tr); n != 0 {
		t.Errorf("open after ending both = %d, want 0", n)
	}
}

// The attempt age is sampled under the mutex: with the lock held, a Snapshot
// and a begin queue behind it, and the tracked attempt's age never comes out
// negative. Mutant: sampling the clock before the lock fails.
func TestAttemptAgeNeverNegative(t *testing.T) {
	rec := &kgo.Record{Topic: "t", Partition: 0, Offset: 1}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for i := 0; i < 50; i++ {
		tr := NewTracker(offsetkeeper.Config{Topics: []string{"t"}})
		tr.mu.Lock()
		beginDone := make(chan struct{})
		es := make(chan time.Duration, 1)
		go func() {
			defer close(beginDone)
			_, _ = tr.begin(rec)
		}()
		// Let begin reach the mutex before Snapshot is launched, so begin
		// queues first and Snapshot's clock sample follows it.
		for j := 0; j < 4; j++ {
			runtime.Gosched()
		}
		go func() {
			snap := tr.Snapshot(ctx)
			age := time.Duration(0) // an unobserved attempt is not a negative age
			for _, f := range snap {
				for _, o := range f.open {
					age = o.age
				}
			}
			es <- age
		}()
		for j := 0; j < 8; j++ {
			runtime.Gosched()
		}
		tr.mu.Unlock()
		<-beginDone
		if age := <-es; age < 0 {
			t.Fatalf("attempt age = %s, want >= 0", age)
		}
	}
}

// The bound: three overlapping attempts with MaxOpen 2 - two are tracked,
// the third is counted as dropped, and every handler still runs. The printed
// line carries the partition's dropped count. Mutant: an unbounded tracker,
// a refused handler call or a line without dropped fails.
func TestBoundReached(t *testing.T) {
	tr := NewTracker(offsetkeeper.Config{Topics: []string{"t"}})
	tr.MaxOpen = 2
	rec := &kgo.Record{Topic: "t", Partition: 0, Offset: 0}
	hold := make(chan struct{})
	var ran atomic.Int32
	h := tr.Wrap(func(_ context.Context, _ *kgo.Record) error {
		ran.Add(1)
		<-hold
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		go func() { _ = h(ctx, rec) }()
	}
	await(t, "the bound", func() bool { return openCount(tr) == 2 })
	await(t, "the drop", func() bool { return tr.Dropped() == 1 })
	await(t, "all three handlers to run", func() bool { return ran.Load() == 3 })
	f := tr.Snapshot(ctx)[partKey{"t", 0}]
	if f.counts.dropped != 1 {
		t.Errorf("per-partition dropped = %d, want 1", f.counts.dropped)
	}
	var out bytes.Buffer
	printSnapshots(&out, tr.Snapshot(ctx), time.Now())
	if line := out.String(); strings.Count(line, "\n") != 1 || !strings.Contains(line, "dropped=1") {
		t.Errorf("printed %q, want one line with dropped=1", line)
	}
	close(hold)
	await(t, "the entries to close", func() bool { return openCount(tr) == 0 })
}

// Reads that fail - injected broker errors, or ReadOpts overriding the seed
// to a dead address - read as unknown with no last-good time; the open
// attempt still shows and no lag is invented. Mutants: reporting a fresh
// zero, a lag on failure, or ignoring ReadOpts fails.
func TestReadsFailUnknown(t *testing.T) {
	check := func(t *testing.T, cfg offsetkeeper.Config, readOpts []kgo.Opt) {
		t.Helper()
		tr := NewTracker(cfg)
		tr.ReadOpts = readOpts
		hold := make(chan struct{})
		h := tr.Wrap(func(_ context.Context, _ *kgo.Record) error {
			<-hold
			return nil
		})
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		go func() { _ = h(ctx, &kgo.Record{Topic: cfg.Topics[0], Partition: 0, Offset: 3}) }()
		await(t, "the open attempt", func() bool { return openCount(tr) == 1 })

		f := tr.Snapshot(ctx)[partKey{cfg.Topics[0], 0}]
		if len(f.open) != 1 || f.open[0].offset != 3 {
			t.Errorf("open = %+v, want the attempt at offset 3", f.open)
		}
		if f.end.fresh || f.checkpoint.fresh {
			t.Errorf("reads reported fresh with both calls failing: %+v %+v", f.end, f.checkpoint)
		}
		if !f.end.last.IsZero() || !f.checkpoint.last.IsZero() {
			t.Errorf("last-good read invented: end=%v checkpoint=%v", f.end.last, f.checkpoint.last)
		}
		if f.hasLag {
			t.Errorf("lag reported with failing reads: %d", f.lag)
		}
		close(hold)
	}

	t.Run("injected", func(t *testing.T) {
		topic, _ := names(t)
		c, brokers := newCluster(t, topic, 1)
		failBrokerReads(c)
		check(t, offsetkeeper.Config{Brokers: brokers, Topics: []string{topic}}, nil)
	})
	t.Run("read-opts", func(t *testing.T) {
		topic, _ := names(t)
		_, brokers := newCluster(t, topic, 1)
		check(t, offsetkeeper.Config{Brokers: brokers, Topics: []string{topic}},
			[]kgo.Opt{kgo.SeedBrokers("localhost:1")})
	})
}

// A group with no saved checkpoint - never committed, expired or deleted: the
// checkpoint reads as a fresh none while the end is ahead, and the line says
// so. Mutant: FetchOffsets instead of FetchOffsetsForTopics reads as
// unknown(no good read) and prints nothing.
func TestCheckpointNonePrints(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "a1"); err != nil {
		t.Fatal(err)
	}
	tr := NewTracker(offsetkeeper.Config{Brokers: brokers, Group: group, Topics: []string{topic}})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := tr.Snapshot(ctx)[partKey{topic, 0}]
	if !f.checkpoint.fresh || f.checkpoint.value != -1 {
		t.Errorf("checkpoint = %+v, want a fresh none at -1", f.checkpoint)
	}
	if !f.end.fresh || f.end.value != 2 {
		t.Errorf("end = %+v, want a fresh end at 2", f.end)
	}
	if f.hasLag {
		t.Errorf("lag reported with no checkpoint: %d", f.lag)
	}
	var out bytes.Buffer
	printSnapshots(&out, tr.Snapshot(ctx), time.Now())
	line := out.String()
	if strings.Count(line, "\n") != 1 || !strings.Contains(line, "checkpoint=none") || !strings.Contains(line, "end=2") {
		t.Errorf("printed %q, want one line with checkpoint=none and end=2", line)
	}
}

// The checkpoint read goes first, so lag cannot go negative. A commit that
// lands between the two reads - held in flight here while the checkpoint read
// waits - moves the checkpoint past an end offset read first; reading the
// checkpoint first means the end offset read that follows already includes
// what the commit consumed. Mutant: reading the end offset first lets the
// checkpoint end up past the end, a negative lag.
func TestCheckpointReadBeforeEndOffset(t *testing.T) {
	t.Parallel()
	topic, group := names(t)
	c, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "a1"); err != nil {
		t.Fatal(err)
	}

	// Hold the checkpoint read until a commit has moved the checkpoint past
	// the end offset, so the commit lands between the two reads. The commit
	// client is separate from the read client, so its requests are served
	// while the read waits.
	workDone := make(chan error, 1)
	c.ControlKey(int16(kmsg.OffsetFetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() {
			workDone <- commitPastEnd(brokers, topic, group)
		})
		return nil, nil, false
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ends, cks := readBroker(ctx, cl, group, []string{topic})
	if err := <-workDone; err != nil {
		t.Fatalf("the commit between the reads failed: %v", err)
	}
	pk := partKey{topic, 0}
	if _, ok := ends[pk]; !ok {
		t.Fatalf("end offset missing: %v", ends)
	}
	if _, ok := cks[pk]; !ok {
		t.Fatalf("checkpoint missing: %v", cks)
	}
	if cks[pk] > ends[pk] {
		t.Errorf("checkpoint %d past end %d: the lag would be negative", cks[pk], ends[pk])
	}
}

// commitPastEnd produces two records past the initial two and commits the
// next offset, moving the group's checkpoint past the end offset read before
// the commit. It runs while the checkpoint read is held.
func commitPastEnd(brokers []string, topic, group string) error {
	if err := produce(brokers, topic, 0, "b2", "b3"); err != nil {
		return err
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var os kadm.Offsets
	os.AddOffset(topic, 0, 4, -1)
	_, err = kadm.NewClient(cl).CommitOffsets(ctx, group, os)
	return err
}

// The reads do not depend on the caller's ClientOpts: a group callback there
// is a valid consumer option and must not disable the snapshot reads, which
// are built from the brokers and ReadOpts only. Mutant: building the read
// client from ClientOpts fails.
func TestReadsIgnoreClientOpts(t *testing.T) {
	topic, _ := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0"); err != nil {
		t.Fatal(err)
	}
	tr := NewTracker(offsetkeeper.Config{
		Brokers:    brokers,
		Group:      topic + "-group",
		Topics:     []string{topic},
		ClientOpts: []kgo.Opt{kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {})},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := tr.Snapshot(ctx)[partKey{topic, 0}]
	if !f.end.fresh || f.end.value != 1 {
		t.Errorf("end = %+v, want a fresh read at 1 despite group callbacks in ClientOpts", f.end)
	}
}

// The reads go stale: with fresh reads the facts carry the lag; after both
// calls fail the lag is unknown and each read ages the time of its last good
// read instead of inventing one. Mutant: keeping the stale lag fails.
func TestStaleLagUnknown(t *testing.T) {
	topic, group := names(t)
	c, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "a1", "a2"); err != nil {
		t.Fatal(err)
	}
	tr := NewTracker(offsetkeeper.Config{Brokers: brokers, Group: group, Topics: []string{topic}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- offsetkeeper.Run(ctx, offsetkeeper.Config{
			Brokers: brokers, Group: group, Topics: []string{topic},
			Handler: func(context.Context, *kgo.Record) error { return nil },
			Hooks:   tr.Hooks(offsetkeeper.Hooks{}),
			Logger:  redactingLogger(io.Discard),
		})
	}()
	t.Cleanup(func() { cancel(); awaitRunNil(t, done) })

	pk := partKey{topic, 0}
	await(t, "the commit to reach the end", func() bool {
		f := tr.Snapshot(ctx)[pk]
		return f.hasLag && f.lag == 0 && f.end.fresh && f.end.value == 3 && f.checkpoint.value == 3
	})
	before := time.Now()
	failBrokerReads(c)
	f := tr.Snapshot(ctx)[pk]
	if f.hasLag {
		t.Errorf("lag kept with failing reads: %d", f.lag)
	}
	if f.end.fresh || f.checkpoint.fresh {
		t.Error("reads reported fresh after both calls failed")
	}
	if f.end.last.IsZero() || f.end.last.After(before) || f.checkpoint.last.IsZero() || f.checkpoint.last.After(before) {
		t.Errorf("last-good read times wrong: end=%v checkpoint=%v", f.end.last, f.checkpoint.last)
	}
	if len(f.open) != 0 {
		t.Errorf("open = %+v, want none", f.open)
	}
	var out bytes.Buffer
	printSnapshots(&out, tr.Snapshot(ctx), time.Now())
	line := out.String()
	if strings.Count(line, "\n") != 1 || !strings.Contains(line, "checkpoint=unknown(last-good") || !strings.Contains(line, "end=unknown(last-good") {
		t.Errorf("printed %q, want one line with both reads unknown at their last good times", line)
	}
}

// The checkpoint behind the end with no open attempt: the consumer commits
// what it has, stops, and the end moves ahead. The printed line carries the
// lag, the counters and open=none. Mutant: dropping the lag trigger prints
// nothing.
func TestPrintedCheckpointBehindEnd(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0"); err != nil {
		t.Fatal(err)
	}
	tr := NewTracker(offsetkeeper.Config{Brokers: brokers, Group: group, Topics: []string{topic}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- offsetkeeper.Run(ctx, offsetkeeper.Config{
			Brokers: brokers, Group: group, Topics: []string{topic},
			Handler: func(context.Context, *kgo.Record) error { return nil },
			Hooks:   tr.Hooks(offsetkeeper.Hooks{}),
			Logger:  redactingLogger(io.Discard),
		})
	}()
	pk := partKey{topic, 0}
	await(t, "the commit to catch up", func() bool {
		f := tr.Snapshot(ctx)[pk]
		return f.hasLag && f.lag == 0
	})
	cancel()
	awaitRunNil(t, done)
	// The end moves ahead while no consumer runs: the checkpoint stays.
	if err := produce(brokers, topic, 0, "a1"); err != nil {
		t.Fatal(err)
	}
	// A fresh context: the Run context is cancelled now.
	sctx, scancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer scancel()
	f := tr.Snapshot(sctx)[pk]
	if !f.hasLag || f.lag != 1 || len(f.open) != 0 {
		t.Errorf("facts = lag %d hasLag %v open %d, want lag 1 and no open attempt", f.lag, f.hasLag, len(f.open))
	}
	var out bytes.Buffer
	printSnapshots(&out, tr.Snapshot(sctx), time.Now())
	line := out.String()
	if strings.Count(line, "\n") != 1 || !strings.Contains(line, "lag=1") || !strings.Contains(line, "open=none") {
		t.Errorf("printed %q, want one line with lag=1 and open=none", line)
	}
}

// A failed commit is a printed fact: the group's first OffsetCommit fails
// with a retriable error and the count shows on the partition's line. The
// outcome stays ambiguous - the broker may have stored it - so the test only
// claims the count. Mutant: printing a zero commit-failed count fails.
func TestPrintedCommitFailed(t *testing.T) {
	topic, group := names(t)
	c, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "a1"); err != nil {
		t.Fatal(err)
	}
	c.Fault(kfake.Fault{
		Keys:  []kmsg.Key{kmsg.OffsetCommit},
		Group: group,
		Err:   &kerr.Error{Message: "REQUEST_TIMED_OUT", Code: kerr.RequestTimedOut.Code, Retriable: true, Description: "injected"},
		Count: 1,
	})
	tr := NewTracker(offsetkeeper.Config{Brokers: brokers, Group: group, Topics: []string{topic}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- offsetkeeper.Run(ctx, offsetkeeper.Config{
			Brokers: brokers, Group: group, Topics: []string{topic},
			Handler: func(context.Context, *kgo.Record) error { return nil },
			Hooks:   tr.Hooks(offsetkeeper.Hooks{}),
			Logger:  redactingLogger(io.Discard),
		})
	}()
	pk := partKey{topic, 0}
	await(t, "the first commit to fail", func() bool {
		return countsOf(tr, pk).commitFailed >= 1
	})
	cancel()
	// The failed commit is ambiguous: the broker may have stored it, and
	// Run's shutdown verdict can carry that error. The test claims the
	// printed fact, not a clean shutdown.
	if err := <-done; err != nil {
		t.Logf("Run = %v", err)
	}
	// A fresh context: the Run context is cancelled now.
	sctx, scancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer scancel()
	snap := tr.Snapshot(sctx)
	f := snap[pk]
	if f.counts.commitFailed < 1 {
		t.Errorf("commit-failed = %d, want at least 1", f.counts.commitFailed)
	}
	var out bytes.Buffer
	printSnapshots(&out, snap, time.Now())
	line := out.String()
	if strings.Count(line, "\n") != 1 || !strings.Contains(line, fmt.Sprintf("commit-failed=%d", f.counts.commitFailed)) {
		t.Errorf("printed %q, want one line carrying commit-failed=%d", line, f.counts.commitFailed)
	}
}

// Hook-only partitions survive the snapshot: with both broker reads failing
// before any good read and no handler open, a commit failure is still known,
// and both reads read as unknown with no last-good time. Mutant: building
// the result from reads and open only drops the partition.
func TestHookOnlyPartitionInSnapshot(t *testing.T) {
	topic, _ := names(t)
	c, brokers := newCluster(t, topic, 1)
	failBrokerReads(c)
	tr := NewTracker(offsetkeeper.Config{Brokers: brokers, Group: topic + "-group", Topics: []string{topic}})
	tr.Hooks(offsetkeeper.Hooks{}).OnCommit(offsetkeeper.CommitEvent{
		Topic: topic, Partition: 0, Offset: 1, Err: errors.New("injected"),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, ok := tr.Snapshot(ctx)[partKey{topic, 0}]
	if !ok {
		t.Fatal("Snapshot dropped the hook-only partition")
	}
	if f.counts.commitFailed != 1 {
		t.Errorf("commit-failed = %d, want 1", f.counts.commitFailed)
	}
	if f.end.fresh || f.checkpoint.fresh || !f.end.last.IsZero() || !f.checkpoint.last.IsZero() || f.hasLag {
		t.Errorf("reads reported known without any good read: %+v %+v lag %v", f.end, f.checkpoint, f.hasLag)
	}
}

// The partition bound holds under churn: partitions past maxPartitions are
// refused and counted by Dropped, and the counts map stops at the cap.
// Mutant: an uncapped map grows past the cap and Dropped stays 0.
func TestPartitionCapChurn(t *testing.T) {
	tr := NewTracker(offsetkeeper.Config{Topics: []string{"t"}})
	h := tr.Hooks(offsetkeeper.Hooks{})
	for p := int32(0); p < maxPartitions+10; p++ {
		h.OnSettled(offsetkeeper.SettleEvent{Topic: "t", Partition: p})
	}
	tr.mu.Lock()
	n := len(tr.counts)
	tr.mu.Unlock()
	if n != maxPartitions {
		t.Errorf("counts partitions = %d, want %d", n, maxPartitions)
	}
	if got := tr.Dropped(); got != 10 {
		t.Errorf("Dropped = %d, want 10", got)
	}
}

// The distinct-partition cap is shared by counts, reads and open: once the
// counts are full, a new partition's attempts are refused whole, so no line
// ever shows the refused partition with dropped=0. Mutant: separate per-map
// caps track the first attempt and show dropped=0.
func TestRefusedPartitionNotShownDroppedZero(t *testing.T) {
	tr := NewTracker(offsetkeeper.Config{Topics: []string{"t"}})
	tr.MaxOpen = 4
	h := tr.Hooks(offsetkeeper.Hooks{})
	for p := int32(0); p < maxPartitions; p++ {
		h.OnSettled(offsetkeeper.SettleEvent{Topic: "t", Partition: p})
	}
	rec := &kgo.Record{Topic: "t", Partition: maxPartitions, Offset: 0}
	if _, ok := tr.begin(rec); ok {
		t.Error("begin on the refused partition = tracked, want refused")
	}
	if _, ok := tr.begin(rec); ok {
		t.Error("begin on the refused partition = tracked, want refused")
	}
	if got := tr.Dropped(); got != 2 {
		t.Errorf("Dropped = %d, want 2", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if f, ok := tr.Snapshot(ctx)[partKey{"t", maxPartitions}]; ok && f.counts.dropped == 0 {
		t.Errorf("refused partition shown with %+v, want it absent or dropped above 0", f)
	}
}

// Redaction covers every handler entry point: attributes bound with With and
// handlers under a group drop err and panic like record attributes do.
// Mutant: forwarding bound attributes or an unwrapped group leaks the marker.
func TestRedactionBoundAndGrouped(t *testing.T) {
	const marker = "secret-marker-42"
	var buf bytes.Buffer
	log := redactingLogger(&buf).With("err", marker, "safe-bound", "bound")
	log = log.WithGroup("grp")
	log.Error("msg", "panic", marker, "safe-record", "record")
	out := buf.String()
	if strings.Contains(out, marker) {
		t.Errorf("the log leaked a bound or grouped attribute: %s", out)
	}
	if !strings.Contains(out, "safe-bound") || !strings.Contains(out, "safe-record") {
		t.Errorf("the log dropped a safe attribute: %s", out)
	}
}

// Groups are redacted at every depth: err and panic members inside a bound
// group and inside a recorded group drop like top-level ones do. Mutant:
// redacting only the top level leaks the marker.
func TestRedactionNestedGroups(t *testing.T) {
	const marker = "secret-marker-42"
	var buf bytes.Buffer
	log := redactingLogger(&buf).With(slog.Group("bound", "err", marker, "safe-bound", "bound"))
	log = log.With(slog.Group("outer", slog.Group("inner", "panic", marker, "safe-inner", "record")))
	log.Error("msg", slog.Group("record", "err", marker, "safe-record", "record"))
	out := buf.String()
	if strings.Contains(out, marker) {
		t.Errorf("the log leaked a nested group attribute: %s", out)
	}
	for _, safe := range []string{"safe-bound", "safe-inner", "safe-record"} {
		if !strings.Contains(out, safe) {
			t.Errorf("the log dropped a safe nested attribute %q: %s", safe, out)
		}
	}
}

// A LogValuer can hide a group: keepAttrs resolves the value before the
// group check, so an err member inside a LogValuer-yielded group drops like
// any other. Bound with With and recorded both. Mutant: checking the group
// kind before resolving leaks the marker.
func TestRedactionLogValuer(t *testing.T) {
	const marker = "secret-marker-42"
	var buf bytes.Buffer
	log := redactingLogger(&buf)
	bound := log.With("data", logValuer{marker})
	bound.Error("bound-msg", "safe-bound", "b")
	log.Error("recorded-msg", "data", logValuer{marker}, "safe-record", "r")
	out := buf.String()
	if strings.Contains(out, marker) {
		t.Errorf("the log leaked a marker inside a LogValuer group: %s", out)
	}
	for _, safe := range []string{"safe-bound", "safe-record", "safe-in-group"} {
		if !strings.Contains(out, safe) {
			t.Errorf("the log dropped a safe attribute %q: %s", safe, out)
		}
	}
}

// logValuer yields a group carrying an err member and a safe member.
type logValuer struct{ marker string }

func (v logValuer) LogValue() slog.Value {
	return slog.GroupValue(slog.String("err", v.marker), slog.String("safe-in-group", "g"))
}

// No leak through the real logger: a failing handler and a panicking one,
// with markers in the error and the panic value. The redacting logger keeps
// them out of the log, and the line main prints on failure carries no error
// text. Mutants: an unredacted logger or printing err fails.
func TestNoLeakRealLogger(t *testing.T) {
	topic, group := names(t)
	c, brokers := newCluster(t, topic, 1)
	const marker = "secret-marker-42"
	dlq := topic + "-dlq"
	if err := produce(brokers, topic, 0, "a0", "a1"); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateTopic(dlq, 1, nil); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	tr := NewTracker(offsetkeeper.Config{Brokers: brokers, Group: group, Topics: []string{topic}})
	h := tr.Wrap(func(_ context.Context, r *kgo.Record) error {
		if r.Offset == 0 {
			return errors.New(marker)
		}
		panic(marker)
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// Run keeps consuming until the context ends: run it in a goroutine,
	// wait for both records to settle, then stop it. Reading buf after Run
	// returned keeps the buffer race-free.
	done := make(chan error, 1)
	go func() {
		done <- offsetkeeper.Run(ctx, offsetkeeper.Config{
			Brokers: brokers, Group: group, Topics: []string{topic}, DLQTopic: dlq,
			MaxAttempts: 1, Handler: h, Hooks: tr.Hooks(offsetkeeper.Hooks{}),
			Logger: redactingLogger(&buf),
		})
	}()
	await(t, "both records to settle", func() bool {
		return countsOf(tr, partKey{topic, 0}).settled == 2
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	log := buf.String()
	if buf.Len() == 0 {
		t.Fatal("the logger wrote nothing: the redaction path was not exercised")
	}
	if strings.Contains(log, marker) {
		t.Error("the log leaked the handler error or panic value")
	}
	if !strings.Contains(log, "handler failed") || !strings.Contains(log, "handler panic") {
		t.Errorf("the library did not log the failure and the panic: %s", log)
	}
	// Main prints the fixed line even when the error carries the marker.
	if line := failureLine(errors.New(marker)); strings.Contains(line, marker) || line == "" {
		t.Errorf("failure line = %q, want fixed text without the error", line)
	}
}

// The quiet control and hook composition: a healthy consumer keeps up, the
// caller's hook still fires, the tracker counts the events, and no snapshot
// shows a stall signal, so the demo prints nothing. Mutants: a dropped base
// hook, a missing counter or a noisy signal filter fails.
func TestQuietControlAndHookComposition(t *testing.T) {
	topic, group := names(t)
	_, brokers := newCluster(t, topic, 1)
	if err := produce(brokers, topic, 0, "a0", "a1"); err != nil {
		t.Fatal(err)
	}
	var seen atomic.Int32
	base := offsetkeeper.Hooks{OnSettled: func(offsetkeeper.SettleEvent) { seen.Add(1) }}
	tr := NewTracker(offsetkeeper.Config{Brokers: brokers, Group: group, Topics: []string{topic}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- offsetkeeper.Run(ctx, offsetkeeper.Config{
			Brokers: brokers, Group: group, Topics: []string{topic},
			Handler: func(context.Context, *kgo.Record) error { return nil },
			Hooks:   tr.Hooks(base),
			Logger:  redactingLogger(io.Discard),
		})
	}()
	t.Cleanup(func() { cancel(); awaitRunNil(t, done) })

	pk := partKey{topic, 0}
	// The broker checkpoint can become visible before the OnCommit hook
	// fires, so wait for the hook's own count before asserting it.
	await(t, "the consumer to keep up", func() bool {
		f := tr.Snapshot(ctx)[pk]
		return f.hasLag && f.lag == 0 && len(f.open) == 0 && countsOf(tr, pk).committed >= 1
	})
	if n := seen.Load(); n != 2 {
		t.Errorf("caller hook fired %d times, want 2", n)
	}
	if c := countsOf(tr, pk); c.settled != 2 || c.retried != 0 || c.committed < 1 || c.commitFailed != 0 {
		t.Errorf("counts = %+v, want settled=2 retried=0 committed>=1 commitFailed=0", c)
	}
	var out bytes.Buffer
	printSnapshots(&out, tr.Snapshot(ctx), time.Now())
	if out.Len() != 0 {
		t.Errorf("a healthy run printed %q, want nothing", out.String())
	}
}
