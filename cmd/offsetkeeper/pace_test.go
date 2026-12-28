package main

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// produceTimes returns when the cluster handled each Produce request, in order.
func produceTimes(t *testing.T, log *wireLog) []time.Time {
	t.Helper()
	var ts []time.Time
	for _, r := range log.snapshot() {
		if r.key == int16(kmsg.Produce) {
			ts = append(ts, r.at)
		}
	}
	return ts
}

// tokens returns the x-tok header of every record of topic, keyed by its value:
// seedReplayRecords stamps each DLQ record with its partition/offset, so the
// map shows which records reached the destination and how often.
func tokens(t *testing.T, brokers []string, topic string) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, r := range testenv.Records(t, brokers, topic) {
		for _, h := range r.Headers {
			if h.Key == "x-tok" {
				out[string(h.Value)]++
			}
		}
	}
	return out
}

// TestPaceFlagRejections proves -limit and -rate are refused before any broker
// dial: zero, negative, non-integer, repeated, swallowed (taken as another
// flag's value, like -dry-run and -max-rows) or paired with -partition,
// -offset or -dry-run. A -topic=-limit, which names a topic literally, still
// replays.
func TestPaceFlagRejections(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "dlq", "src", "-limit"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	var log wireLog
	cluster.Control(log.observe)
	brokers := strings.Join(cluster.ListenAddrs(), ",")

	cases := []struct {
		name string
		args []string
		want string // substring the fixed refusal must contain
	}{
		{"limit zero", []string{"-topic", "dlq", "-limit", "0"}, "-limit must be positive"},
		{"limit negative", []string{"-topic", "dlq", "-limit", "-1"}, "-limit must be positive"},
		{"limit non-integer", []string{"-topic", "dlq", "-limit", "abc"}, "invalid value for -limit"},
		{"limit overflow", []string{"-topic", "dlq", "-limit", "99999999999999999999"}, "invalid value for -limit"},
		{"limit repeated", []string{"-topic", "dlq", "-limit", "2", "-limit", "3"}, "-limit may be given at most once"},
		{"limit repeated equals form", []string{"-topic", "dlq", "-limit=2", "--limit", "3"}, "-limit may be given at most once"},
		{"rate zero", []string{"-topic", "dlq", "-rate", "0"}, "-rate must be positive"},
		{"rate negative", []string{"-topic", "dlq", "-rate", "-2"}, "-rate must be positive"},
		{"rate non-integer", []string{"-topic", "dlq", "-rate", "x"}, "invalid value for -rate"},
		{"rate repeated", []string{"-topic", "dlq", "-rate", "2", "-rate", "3"}, "-rate may be given at most once"},
		{"limit with partition", []string{"-topic", "dlq", "-limit", "2", "-partition", "0", "-offset", "0"}, "bulk replay only"},
		{"limit with dry-run", []string{"-topic", "dlq", "-limit", "2", "-dry-run"}, "bulk replay only"},
		{"rate with partition", []string{"-topic", "dlq", "-rate", "2", "-partition", "0", "-offset", "0"}, "bulk replay only"},
		{"rate with dry-run", []string{"-topic", "dlq", "-rate", "2", "--dry-run"}, "bulk replay only"},
		{"limit swallowed by -topic", []string{"-topic", "-limit=5", "-topic", "dlq"}, "-limit was taken as another flag's value"},
		{"limit swallowed double dash", []string{"-topic", "--limit=5", "-topic", "dlq"}, "-limit was taken as another flag's value"},
		{"limit swallowed bare", []string{"-topic", "-limit", "-topic", "dlq"}, "-limit was taken as another flag's value"},
		{"limit swallowed by -sasl-user", []string{"-topic", "dlq", "-sasl-user", "-limit"}, "-limit was taken as another flag's value"},
		{"rate swallowed by -topic", []string{"-topic", "-rate=2", "-topic", "dlq"}, "-rate was taken as another flag's value"},
		{"rate swallowed bare", []string{"-topic", "-rate", "-topic", "dlq"}, "-rate was taken as another flag's value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			log.reset()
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
				t.Errorf("rejected -limit/-rate observed %d requests, want 0 before any connection", n)
			}
		})
	}

	t.Run("-topic=-limit still replays", func(t *testing.T) {
		log.reset()
		seedReplayRecords(t, cluster.ListenAddrs(), "-limit", "src", 0, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", brokers, "-topic=-limit"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
		}
		if got := stdout.String(); !strings.HasPrefix(got, "replayed ") {
			t.Errorf("stdout = %q, want a replay result", got)
		}
	})
}

// TestPaceLimitResume proves -limit stops a bulk replay after N records and
// the next run resumes at the following one: across two partitions and two
// runs every record is replayed exactly once, no duplicate and no skip, and
// the checkpoint of each partition ends at its log end. A run without the
// flags on an exhausted queue keeps its unchanged output.
func TestPaceLimitResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 2)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 3)
	seedReplayRecords(t, brokers, dlqTopic, dest, 1, 3)
	b := strings.Join(brokers, ",")

	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic, "-limit", "4"}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("run(%v) = %d; stderr: %s", args, code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 4 record(s); stopped at -limit 4, more records may remain\n"; got != want {
		t.Errorf("limited run stdout = %q, want %q", got, want)
	}

	stdout.Reset()
	stderr.Reset()
	args = []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("resume run(%v) = %d; stderr: %s", args, code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 2 record(s)\n"; got != want {
		t.Errorf("resume stdout = %q, want %q (the run must resume at the record after the limit)", got, want)
	}

	// Unchanged without the flags: an exhausted queue replays 0, with the
	// same output as before the flags existed.
	stdout.Reset()
	stderr.Reset()
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("empty run(%v) = %d; stderr: %s", args, code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 0 record(s)\n"; got != want {
		t.Errorf("empty run stdout = %q, want %q", got, want)
	}

	committed := testenv.Committed(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic)
	if committed[0] != 3 || committed[1] != 3 {
		t.Errorf("committed = %v, want both partitions at 3 (the log end)", committed)
	}

	got := tokens(t, brokers, dest)
	want := map[string]int{"0/0": 1, "0/1": 1, "0/2": 1, "1/0": 1, "1/1": 1, "1/2": 1}
	if len(got) != len(want) {
		t.Fatalf("dest tokens = %v, want exactly %v: no duplicate, no skip", got, want)
	}
	for tok, n := range want {
		if got[tok] != n {
			t.Errorf("dest token %s replayed %d time(s), want %d", tok, got[tok], n)
		}
	}
}

// TestPaceRateSpacing proves -rate 2 spaces the record publishes at least
// 500ms apart: publish i arrives at least i*500ms after the run's first
// Fetch, and nothing waits after the last record. Both bounds are checked
// against the wire log, not the wall clock, and the Fetch anchor excludes the
// connection, the range scan and the group read: arrival-side latency can only
// add to the gaps, so correct code cannot fail them under load, while a short
// timer still does.
func TestPaceRateSpacing(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "dlq", "src"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	var log wireLog
	cluster.Control(log.observe)
	brokers := cluster.ListenAddrs()
	seedReplayRecords(t, brokers, "dlq", "src", 0, 4)
	log.reset()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq", "-rate", "2"}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("run(%v) = %d; stderr: %s", args, code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 4 record(s)\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}

	snap := log.snapshot()
	ts := produceTimes(t, &log)
	if len(ts) != 4 {
		t.Fatalf("published %d records, want 4", len(ts))
	}
	// Anchor to the run's first Fetch, which follows the connection, the
	// range scan and the group read: none of that latency counts here (no
	// wait before the first publish is checked by
	// TestPaceRateCancelDuringWait). Gaps measured between publishes
	// instead can read short of the interval on a busy runner: the first
	// publish's one-time cold cost (metadata lookup, producer setup) lands
	// on the arrival side with no upper bound, and latency between a timer
	// firing and the broker recording the record only adds to a gap, so
	// publish i at least i*500ms after the first Fetch is a bound correct
	// code cannot fail while a short timer still fails it.
	var firstFetch time.Time
	for _, r := range snap {
		if r.key == int16(kmsg.Fetch) {
			firstFetch = r.at
			break
		}
	}
	if firstFetch.IsZero() {
		t.Fatal("no Fetch request reached the cluster")
	}
	for i, at := range ts {
		if d := at.Sub(firstFetch); d < time.Duration(i)*500*time.Millisecond {
			t.Errorf("publish %d came %v after the first fetch, want at least %v of the 500ms interval of -rate 2", i, d, time.Duration(i)*500*time.Millisecond)
		}
	}
	// Nothing waits after the last record: the run's last wire request,
	// the last checkpoint commit or the teardown metadata, follows the
	// last publish by less than the interval.
	last := snap[len(snap)-1]
	if gap := last.at.Sub(ts[len(ts)-1]); gap >= 500*time.Millisecond {
		t.Errorf("the run's last request came %v after the last publish; nothing may wait after the last record", gap)
	}
}

// TestPaceRateCancelDuringWait proves a cancel during the rate wait that
// follows the first publish keeps its checkpoint. The run is told to cancel
// only once the group's committed offset reads 1: the run is then past
// record 0, so the cancel lands in the wait before record 1, a second away.
// The checkpoint is still 1 afterwards, the run returns promptly, and the
// resumed run replays the four remaining records exactly once: none is
// skipped and none is duplicated.
func TestPaceRateCancelDuringWait(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "dlq", "src"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	var log wireLog
	cluster.Control(log.observe)
	brokers := cluster.ListenAddrs()
	seedReplayRecords(t, brokers, "dlq", "src", 0, 5)
	log.reset()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq", "-rate", "1"}
	go func() { done <- run(ctx, args, &stdout, &stderr) }()

	// Wait for record 0's checkpoint, then out half the interval before
	// cancelling: correct code is still in the wait, a run that commits
	// after its wait has published and acked record 1 by now and would
	// lose that checkpoint to this cancel.
	testenv.Eventually(t, 15*time.Second, func() bool {
		return testenv.Committed(t, brokers, "offsetkeeper-replay.dlq", "dlq")[0] == 1
	}, "record 0's checkpoint")
	select {
	case <-time.After(500 * time.Millisecond):
	case <-done:
		t.Fatal("the run ended before the cancel; the rate wait must hold a second")
	}
	at := time.Now()
	cancel()
	var code int
	select {
	case code = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return within 5s of the cancel; the rate wait must end with ctx")
	}
	// The cancel lands about half a second into the second-long wait, so a
	// wait that ignores ctx still owes most of that second and outlives a
	// 250ms bound; one that ends with ctx returns at once.
	if d := time.Since(at); d > 250*time.Millisecond {
		t.Errorf("run returned %v after the cancel, want within 250ms (a wait that ignores ctx outlives this bound)", d)
	}
	if code != 1 {
		t.Errorf("run(%v) = %d, want 1 (cancelled); stderr: %s", args, code, stderr.String())
	}
	// The cancel lost no checkpoint: record 0 stays committed, and only it.
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay.dlq", "dlq")[0]; got != 1 {
		t.Errorf("checkpoint after the cancel = %d, want 1", got)
	}

	// The first record publishes at once: a wait before it would take the
	// whole one-second interval.
	for _, r := range log.snapshot() {
		if r.key == int16(kmsg.Fetch) {
			if d := produceTimes(t, &log)[0].Sub(r.at); d >= 750*time.Millisecond {
				t.Errorf("first publish came %v after the first fetch, want no rate wait before it", d)
			}
			break
		}
	}

	// The resumed run replays the four records the cancel did not commit,
	// each exactly once.
	stdout.Reset()
	stderr.Reset()
	rctx, rcancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer rcancel()
	if code := run(rctx, args[:len(args)-2], &stdout, &stderr); code != 0 {
		t.Fatalf("resume run(%v) = %d; stderr: %s", args[:len(args)-2], code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 4 record(s)\n"; got != want {
		t.Errorf("resume stdout = %q, want %q", got, want)
	}
	got := tokens(t, brokers, "src")
	if len(got) != 5 {
		t.Fatalf("dest tokens = %v, want 5 records each exactly once", got)
	}
	for i := range 5 {
		tok := "0/" + strconv.Itoa(i)
		if got[tok] != 1 {
			t.Errorf("dest token %s arrived %d time(s), want exactly 1", tok, got[tok])
		}
	}
}

// TestPaceSlowCommit proves the interval runs from just before the previous
// publish, not from after its commit: with every OffsetCommit delayed 300ms
// in kfake and 4 records at -rate 2, the three publish gaps still total under
// 1.95s (about 1.5s). A pacing that waited the full interval after each
// commit would add the 300ms commit to every gap and total over 2.4s.
func TestPaceSlowCommit(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "dlq", "src"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	var log wireLog
	cluster.Control(log.observe)
	cluster.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		// Delay the commit in the cluster, not the test: the pacing must
		// absorb it.
		cluster.SleepControl(func() { <-time.After(300 * time.Millisecond) })
		return nil, nil, false
	})
	brokers := cluster.ListenAddrs()
	seedReplayRecords(t, brokers, "dlq", "src", 0, 4)
	log.reset()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq", "-rate", "2"}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("run(%v) = %d; stderr: %s", args, code, stderr.String())
	}
	ts := produceTimes(t, &log)
	if len(ts) != 4 {
		t.Fatalf("published %d records, want 4", len(ts))
	}
	if d := ts[3].Sub(ts[0]); d >= 1950*time.Millisecond {
		t.Errorf("3 publish gaps took %v, want under 1.95s: a slow commit must not stretch the interval", d)
	}
}

// TestPaceFailCounts proves a failed or cancelled bulk replay with -limit or
// -rate set says on its stderr line how many records it had replayed: a
// cancel in the wait after the first checkpoint leaves one behind, a cancel
// in the wait after the second leaves two, and a run that fails before the
// first publish leaves none. Without the flags the error line is unchanged.
func TestPaceFailCounts(t *testing.T) {
	cancelRun := func(t *testing.T, extra []string, committedWant int, wantCount int) {
		t.Helper()
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "dlq", "src"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := cluster.ListenAddrs()
		seedReplayRecords(t, brokers, "dlq", "src", 0, 5)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var stdout, stderr bytes.Buffer
		done := make(chan int, 1)
		args := append([]string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq"}, extra...)
		go func() { done <- run(ctx, args, &stdout, &stderr) }()
		testenv.Eventually(t, 15*time.Second, func() bool {
			return testenv.Committed(t, brokers, "offsetkeeper-replay.dlq", "dlq")[0] == int64(committedWant)
		}, "checkpoint "+strconv.Itoa(committedWant))
		cancel()
		var code int
		select {
		case code = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("run did not return within 5s of the cancel")
		}
		if code != 1 {
			t.Errorf("run(%v) = %d, want 1 (cancelled); stderr: %s", args, code, stderr.String())
		}
		if got, want := stderr.String(), "replayed "+strconv.Itoa(wantCount)+" record(s)"; !strings.Contains(got, want) {
			t.Errorf("stderr = %q, want it to say %q", got, want)
		}
	}
	t.Run("cancelled with -rate", func(t *testing.T) {
		cancelRun(t, []string{"-rate", "1"}, 1, 1)
	})
	t.Run("cancelled with -limit and -rate", func(t *testing.T) {
		cancelRun(t, []string{"-limit", "3", "-rate", "1"}, 2, 2)
	})

	// A run that fails before the first publish: the DLQ topic does not
	// exist, so the range scan fails with nothing replayed. With -rate the
	// line says so; without the flags it is unchanged.
	missing := func(t *testing.T, extra []string) string {
		t.Helper()
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := append([]string{"dlq", "replay", "-brokers", strings.Join(cluster.ListenAddrs(), ","), "-topic", "missing"}, extra...)
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
		}
		return stderr.String()
	}
	t.Run("failed with -rate says the count", func(t *testing.T) {
		if got := missing(t, []string{"-rate", "1"}); !strings.Contains(got, "replayed 0 record(s)") {
			t.Errorf("stderr = %q, want it to say %q", got, "replayed 0 record(s)")
		}
	})
	t.Run("failed without the flags is unchanged", func(t *testing.T) {
		if got := missing(t, nil); strings.Contains(got, "replayed") {
			t.Errorf("stderr = %q, want no replay count without the flags", got)
		}
	})

	// A SASL broker refusal keeps the count: ownText cuts everything the
	// broker wrote after its error text, so the count leads the line. The
	// fourth commit is refused; the count still says 4, the fourth record's
	// publish was acked even though its checkpoint was not.
	t.Run("SASL refusal keeps the count", func(t *testing.T) {
		const pass = "sasl-count-pass"
		c, brokers := kfakeCluster(t, kfake.EnableSASL(), kfake.Superuser("PLAIN", "alice", pass))
		seed, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...),
			kgo.SASL(plain.Auth{User: "alice", Pass: pass}.AsMechanism()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(seed.Close)
		seedWith(t, seed, "dlq", "src", 0, 5)
		var commits atomic.Int32
		c.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			if commits.Add(1) <= 3 {
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
			for _, rt := range req.(*kmsg.OffsetCommitRequest).Topics {
				out := kmsg.NewOffsetCommitResponseTopic()
				out.Topic = rt.Topic
				out.TopicID = rt.TopicID
				for _, rp := range rt.Partitions {
					op := kmsg.NewOffsetCommitResponseTopicPartition()
					op.Partition = rp.Partition
					op.ErrorCode = 30 // GROUP_AUTHORIZATION_FAILED
					out.Partitions = append(out.Partitions, op)
				}
				resp.Topics = append(resp.Topics, out)
			}
			return resp, nil, true
		})
		t.Setenv(passwordEnv, pass)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", brokers, "-topic", "dlq", "-limit", "10",
			"-sasl-mechanism", "plain", "-sasl-user", "alice", "-sasl-allow-plaintext"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
		}
		if got := stderr.String(); !strings.Contains(got, "replayed 4 record(s)") || !strings.Contains(got, "GROUP_AUTHORIZATION_FAILED") {
			t.Errorf("stderr = %q, want it to say %q and %q", got, "replayed 4 record(s)", "GROUP_AUTHORIZATION_FAILED")
		}
	})
}

// TestPaceLimitAboveQueue proves -limit above the queue size replays every
// record with the summary it would print without the flag: the run ends at
// the queue, not at the limit, so no "stopped at -limit" note appears.
func TestPaceLimitAboveQueue(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "dlq", "src"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	brokers := cluster.ListenAddrs()
	seedReplayRecords(t, brokers, "dlq", "src", 0, 3)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq", "-limit", "10"}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("run(%v) = %d; stderr: %s", args, code, stderr.String())
	}
	if got, want := stdout.String(), "replayed 3 record(s)\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if got := testenv.Committed(t, brokers, "offsetkeeper-replay.dlq", "dlq")[0]; got != 3 {
		t.Errorf("committed = %d, want 3 (the log end)", got)
	}
	got := tokens(t, brokers, "src")
	if len(got) != 3 {
		t.Fatalf("dest tokens = %v, want 3 records each exactly once", got)
	}
	for i := range 3 {
		tok := "0/" + strconv.Itoa(i)
		if got[tok] != 1 {
			t.Errorf("dest token %s arrived %d time(s), want exactly 1", tok, got[tok])
		}
	}
}

// TestPaceSummaryWriteFailureCounts proves the replayed count survives a
// summary that cannot be written: with -limit or -rate set, a failed stdout
// write puts the count on the stderr line, like a failed or cancelled run
// does. Without the flags the line carries only the write error, as before.
func TestPaceSummaryWriteFailureCounts(t *testing.T) {
	// A fresh cluster per case: a run's checkpoint persists in its group, so a
	// shared cluster would let a later case resume instead of replaying from 0.
	runCase := func(t *testing.T, extra []string, wantCount string) {
		t.Helper()
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "dlq", "src"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := strings.Join(cluster.ListenAddrs(), ",")
		seedReplayRecords(t, cluster.ListenAddrs(), "dlq", "src", 0, 5)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var stderr bytes.Buffer
		args := append([]string{"dlq", "replay", "-brokers", brokers, "-topic", "dlq"}, extra...)
		// The summary is the run's first and only stdout write: it fails at once.
		if code := run(ctx, args, &failWriter{}, &stderr); code != 1 {
			t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
		}
		got := stderr.String()
		if !strings.Contains(got, "disk full") {
			t.Errorf("stderr = %q, want it to carry the write error", got)
		}
		if wantCount != "" {
			if want := "replayed " + wantCount + " record(s)"; !strings.Contains(got, want) {
				t.Errorf("stderr = %q, want it to say %q", got, want)
			}
		} else if strings.Contains(got, "replayed") {
			t.Errorf("stderr = %q, want no replay count without the flags", got)
		}
	}
	t.Run("with -limit", func(t *testing.T) { runCase(t, []string{"-limit", "2"}, "2") })
	t.Run("with -rate", func(t *testing.T) { runCase(t, []string{"-rate", "100"}, "5") })
	t.Run("without the flags is unchanged", func(t *testing.T) { runCase(t, nil, "") })
}
