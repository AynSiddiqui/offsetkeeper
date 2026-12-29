package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/AynSiddiqui/offsetkeeper/internal/dlq"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// wireLog observes the requests kfake handles so a test can assert what the
// CLI put on the wire. It records and never intercepts: returning not-handled
// lets the cluster answer normally.
type wireLog struct {
	mu   sync.Mutex
	reqs []wireReq
}

type wireReq struct {
	key        int16
	version    int16
	at         time.Time // when the cluster handled the request
	autoCreate bool      // Metadata: the allow-auto-topic-creation field
	maxBytes   int32     // Fetch: the max_bytes field
}

func (w *wireLog) observe(req kmsg.Request) (kmsg.Response, error, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	r := wireReq{key: req.Key(), version: req.GetVersion(), at: time.Now()}
	switch v := req.(type) {
	case *kmsg.MetadataRequest:
		r.autoCreate = v.AllowAutoTopicCreation
	case *kmsg.FetchRequest:
		r.maxBytes = v.MaxBytes
	}
	w.reqs = append(w.reqs, r)
	return nil, nil, false
}

func (w *wireLog) reset() {
	w.mu.Lock()
	w.reqs = nil
	w.mu.Unlock()
}

func (w *wireLog) snapshot() []wireReq {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]wireReq(nil), w.reqs...)
}

// replayRecord builds the i-th DLQ record for partition p of dlqTopic: it
// routes to dest and carries an x-tok user header with its DLQ coordinates;
// replay keeps x-tok (it strips only offsetkeeper.* headers). Producing the
// records one at a time makes their offsets 0..n-1, so the test knows them.
func replayRecord(dlqTopic, dest string, p int32, i int) *kgo.Record {
	src := &kgo.Record{Topic: dest, Partition: 0, Offset: int64(i)}
	return &kgo.Record{
		Topic: dlqTopic, Partition: p,
		Headers: append(dlq.Headers(src, "g", 1, errors.New("seed")), kgo.RecordHeader{Key: "x-tok", Value: []byte(fmt.Sprintf("%d/%d", p, i))}),
	}
}

func seedReplayRecords(t *testing.T, brokers []string, dlqTopic, dest string, p int32, n int) {
	t.Helper()
	for i := range n {
		testenv.Produce(t, brokers, replayRecord(dlqTopic, dest, p, i))
	}
}

// seedWith produces n records through cl, for clusters whose bootstrap clients
// (testenv) cannot authenticate.
func seedWith(t *testing.T, cl *kgo.Client, dlqTopic, dest string, p int32, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range n {
		if err := cl.ProduceSync(ctx, replayRecord(dlqTopic, dest, p, i)).FirstErr(); err != nil {
			t.Fatalf("produce record %d: %v", i, err)
		}
	}
}

func commitDLQ(t *testing.T, brokers []string, group, topic string, p int32, at int64) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cm := kadm.Offsets{}
	cm.AddOffset(topic, p, at, -1)
	resp, err := kadm.NewClient(cl).CommitOffsets(ctx, group, cm)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		t.Fatalf("commit %s/%d at %d: %v", topic, p, at, err)
	}
}

func deleteTo(t *testing.T, brokers []string, topic string, p int32, at int64) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := kadm.NewClient(cl).DeleteRecords(ctx, kadm.Offsets{topic: {p: kadm.Offset{At: at}}})
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		t.Fatalf("delete %s/%d to %d: %v", topic, p, at, err)
	}
}

// recordRowOffsets returns the DLQ offsets of the "record" rows, in order.
func recordRowOffsets(t *testing.T, out string) []int64 {
	t.Helper()
	var offs []int64
	for _, line := range strings.Split(out, "\n") {
		rest, ok := strings.CutPrefix(line, "record dlq=")
		if !ok {
			continue
		}
		_, o, _ := strings.Cut(rest, "/")
		n, err := strconv.ParseInt(strings.Fields(o)[0], 10, 64)
		if err != nil {
			t.Fatalf("record row %q: %v", line, err)
		}
		offs = append(offs, n)
	}
	return offs
}

// tableRow returns the tab-separated table row of partition, header included
// in the count check.
func tableRow(t *testing.T, out string, partition int32) []string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		f := strings.Split(line, "\t")
		if len(f) == 6 && f[0] == strconv.Itoa(int(partition)) {
			return f
		}
	}
	t.Fatalf("no table row for partition %d in:\n%s", partition, out)
	return nil
}

func previewCtx(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), 30*time.Second)
}

// blackhole listens and holds connections open without ever answering: a
// client waiting on it can only end by deadline or cancellation.
func blackhole(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close() // closing is the cleanup; its error changes nothing
		mu.Lock()
		for _, c := range conns {
			_ = c.Close() // closing is the cleanup; its error changes nothing
		}
		mu.Unlock()
		<-done
	})
	return ln.Addr().String()
}

// cancelWriter cancels ctx on its first write: a cancellation landing while
// the ranges print must not become a "result complete".
type cancelWriter struct {
	w      io.Writer
	cancel context.CancelFunc
	once   sync.Once
}

func (c *cancelWriter) Write(b []byte) (int, error) {
	c.once.Do(c.cancel)
	return c.w.Write(b)
}

// cancelRowWriter cancels ctx when it prints the first record row: the rest
// of the already-fetched batch must not print after the context ends.
type cancelRowWriter struct {
	w      io.Writer
	cancel context.CancelFunc
	seen   bool
}

func (c *cancelRowWriter) Write(b []byte) (int, error) {
	if !c.seen && bytes.Contains(b, []byte("record dlq=")) {
		c.seen = true
		c.cancel()
	}
	return c.w.Write(b)
}

// cancelAdvisoryWriter cancels ctx when it writes the first unset-checkpoint
// advisory line: the next advisory line must then not print over the dead
// context.
type cancelAdvisoryWriter struct {
	w      io.Writer
	cancel context.CancelFunc
	seen   bool
}

func (c *cancelAdvisoryWriter) Write(b []byte) (int, error) {
	if !c.seen && bytes.Contains(b, []byte("no checkpoint was reported")) {
		c.seen = true
		c.cancel()
	}
	return c.w.Write(b)
}

// slowWriter holds its first write open past the preview's derived deadline:
// the deadline expires while the ranges print, and the success marker must
// then stay unprinted. The timer injects the delay; nothing waits on it.
type slowWriter struct {
	w     io.Writer
	delay time.Duration
	once  sync.Once
}

func (s *slowWriter) Write(b []byte) (int, error) {
	s.once.Do(func() { <-time.After(s.delay) })
	return s.w.Write(b)
}

// TestPreviewSwallowedDryRun proves a swallowed -dry-run exits 2 before any
// connection: Go's flag package accepts -dry-run as the value of any string
// flag, so -topic -dry-run -topic dlq would otherwise run a live replay, even
// when a later -dry-run sets the flag. Every argument spelling the flag must
// be accounted for: more spellings than the flag itself took means one was
// swallowed. dlq list has no -dry-run flag, so any spelling there is refused
// too. -topic=-dry-run, which names a topic literally, must still work.
func TestPreviewSwallowedDryRun(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "dlq", "src", "-dry-run"))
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
	}{
		{"swallowed by -topic", []string{"-brokers", brokers, "-topic", "-dry-run", "-topic", "dlq"}},
		{"swallowed by --topic", []string{"-brokers", brokers, "--topic", "-dry-run", "--topic", "dlq"}},
		{"swallowed with =true", []string{"-brokers", brokers, "-topic", "-dry-run=true", "-topic", "dlq"}},
		{"swallowed double dash", []string{"-brokers", brokers, "-topic", "--dry-run", "-topic", "dlq"}},
		{"swallowed double dash value", []string{"-brokers", brokers, "-topic", "--dry-run=true", "-topic", "dlq"}},
		{"swallowed by -sasl-user", []string{"-brokers", brokers, "-topic", "dlq", "-sasl-user", "-dry-run"}},
		{"single record", []string{"-brokers", brokers, "-topic", "-dry-run", "-partition", "0", "-offset", "5", "-topic", "dlq"}},
		{"after -- terminator", []string{"-brokers", brokers, "-topic", "dlq", "--", "-dry-run"}},
		{"swallowed then genuine", []string{"-brokers", brokers, "-topic", "-dry-run", "-topic", "dlq", "-dry-run"}},
		{"swallowed =false then genuine", []string{"-brokers", brokers, "-topic", "--dry-run=false", "-topic", "dlq", "-dry-run"}},
		{"genuine then swallowed", []string{"-brokers", brokers, "-dry-run", "-topic", "-dry-run", "-topic", "dlq"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			log.reset()
			ctx, cancel := previewCtx(t)
			defer cancel()
			var stdout, stderr bytes.Buffer
			if code := run(ctx, append([]string{"dlq", "replay"}, tc.args...), &stdout, &stderr); code != 2 {
				t.Fatalf("run(%v) = %d, want 2; stderr: %s", tc.args, code, stderr.String())
			}
			if n := len(log.snapshot()); n != 0 {
				t.Errorf("swallowed -dry-run observed %d requests, want 0 before any connection", n)
			}
		})
	}

	t.Run("-topic=-dry-run still replays", func(t *testing.T) {
		log.reset()
		seedReplayRecords(t, cluster.ListenAddrs(), "-dry-run", "src", 0, 1)
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", brokers, "-topic=-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
		}
		if got := stdout.String(); !strings.HasPrefix(got, "replayed ") {
			t.Errorf("stdout = %q, want a replay result", got)
		}
	})

	t.Run("list refuses a swallowed spelling", func(t *testing.T) {
		log.reset()
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "list", "-brokers", brokers, "-topic", "-dry-run", "-topic", "dlq"}
		if code := run(ctx, args, &stdout, &stderr); code != 2 {
			t.Fatalf("run(%v) = %d, want 2; stderr: %s", args, code, stderr.String())
		}
		// list has no -dry-run flag: the refusal must be list's own message,
		// not replay's advice to pass -dry-run on its own.
		got := stderr.String()
		if !strings.Contains(got, "dlq list") {
			t.Errorf("list refusal lacks its own message: %q", got)
		}
		if strings.Contains(got, "-dry-run=true") {
			t.Errorf("list refusal tells the user to pass -dry-run, which list does not have: %q", got)
		}
		if n := len(log.snapshot()); n != 0 {
			t.Errorf("swallowed -dry-run in list observed %d requests, want 0 before any connection", n)
		}
	})

	t.Run("list keeps -topic=-dry-run literal", func(t *testing.T) {
		log.reset()
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "list", "-brokers", brokers, "-topic=-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
		}
	})
}

// TestPreviewSwallowedMaxRows proves a swallowed -max-rows exits 2 before any
// connection, like a swallowed -dry-run: Go's flag package accepts -max-rows=1
// as the value of any string flag, so -topic -max-rows=1 -topic dlq would
// otherwise run a live replay of the second topic. Every argument spelling the
// flag must be accounted for: more spellings than the flag itself parsed means
// one was swallowed. -topic=-max-rows, which names a topic literally, must
// still replay, and a repeated genuine -max-rows must still parse.
func TestPreviewSwallowedMaxRows(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "dlq", "src", "-max-rows"))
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
	}{
		{"swallowed by -topic", []string{"-brokers", brokers, "-topic", "-max-rows=1", "-topic", "dlq"}},
		{"swallowed by --topic", []string{"-brokers", brokers, "--topic", "--max-rows=1", "--topic", "dlq"}},
		{"swallowed bare", []string{"-brokers", brokers, "-topic", "-max-rows", "-topic", "dlq"}},
		{"swallowed double dash", []string{"-brokers", brokers, "-topic", "--max-rows", "-topic", "dlq"}},
		{"swallowed by -sasl-user", []string{"-brokers", brokers, "-topic", "dlq", "-sasl-user", "-max-rows"}},
		{"swallowed then genuine -dry-run", []string{"-brokers", brokers, "-topic", "-max-rows=1", "-topic", "dlq", "-dry-run"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			log.reset()
			ctx, cancel := previewCtx(t)
			defer cancel()
			var stdout, stderr bytes.Buffer
			if code := run(ctx, append([]string{"dlq", "replay"}, tc.args...), &stdout, &stderr); code != 2 {
				t.Fatalf("run(%v) = %d, want 2; stderr: %s", tc.args, code, stderr.String())
			}
			if !strings.Contains(stderr.String(), "-max-rows was taken as another flag's value") {
				t.Errorf("stderr lacks the fixed refusal: %s", stderr.String())
			}
			if n := len(log.snapshot()); n != 0 {
				t.Errorf("swallowed -max-rows observed %d requests, want 0 before any connection", n)
			}
		})
	}

	t.Run("-topic=-max-rows still replays", func(t *testing.T) {
		log.reset()
		seedReplayRecords(t, cluster.ListenAddrs(), "-max-rows", "src", 0, 1)
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", brokers, "-topic=-max-rows"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
		}
		if got := stdout.String(); !strings.HasPrefix(got, "replayed ") {
			t.Errorf("stdout = %q, want a replay result", got)
		}
	})
}

// TestPreviewUnsetCheckpointWarns proves a preview says in words that a
// partition for which no checkpoint was reported is replayed from its retained
// start: the status column alone is too easy to miss. With any checkpoint the
// line must not print.
func TestPreviewUnsetCheckpointWarns(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "dlq", "src"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	brokers := strings.Join(cluster.ListenAddrs(), ",")
	seedReplayRecords(t, cluster.ListenAddrs(), "dlq", "src", 0, 2)

	const want = "ADVISORY: partition 0: no checkpoint was reported; a bulk replay starts at the retained start and may republish all retained visible records"
	args := []string{"dlq", "replay", "-brokers", brokers, "-topic", "dlq", "-dry-run"}
	ctx, cancel := previewCtx(t)
	defer cancel()
	var stdout, stderr bytes.Buffer
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
	}
	if !strings.Contains(stdout.String(), want) {
		t.Errorf("stdout lacks the unset-checkpoint line %q:\n%s", want, stdout.String())
	}
	// Partition 1 retains nothing: the line must stay quiet for it.
	if strings.Contains(stdout.String(), "partition 1: no checkpoint was reported") {
		t.Errorf("stdout prints the unset-checkpoint line for an empty partition:\n%s", stdout.String())
	}

	// An interior checkpoint: the replay resumes inside the range and
	// republishes nothing from the retained start: no line.
	commitDLQ(t, cluster.ListenAddrs(), "offsetkeeper-replay.dlq", "dlq", 0, 1)
	stdout.Reset()
	stderr.Reset()
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
	}
	if strings.Contains(stdout.String(), "no checkpoint was reported") {
		t.Errorf("stdout prints the unset-checkpoint line with an interior checkpoint:\n%s", stdout.String())
	}

	// With a saved checkpoint the replay resumes there: no unset line.
	commitDLQ(t, cluster.ListenAddrs(), "offsetkeeper-replay.dlq", "dlq", 0, 2)
	stdout.Reset()
	stderr.Reset()
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
	}
	if strings.Contains(stdout.String(), "no checkpoint was reported") {
		t.Errorf("stdout prints the unset-checkpoint line with a checkpoint:\n%s", stdout.String())
	}
}

// TestPreviewFlagsAndWire drives run(...) against kfake: the flag forms that
// must fail before any connection, the read-only wire a preview may use, the
// state it must leave alone, and a live positive control.
func TestPreviewFlagsAndWire(t *testing.T) {
	t.Run("usage errors", func(t *testing.T) {
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		var log wireLog
		cluster.Control(log.observe)
		brokers := strings.Join(cluster.ListenAddrs(), ",")

		cases := []struct {
			name   string
			args   []string
			noEcho string // a value that must not appear on stderr
		}{
			{"false value", []string{"-dry-run=false"}, `"false"`},
			{"zero value", []string{"-dry-run=0"}, `"0"`},
			{"f value", []string{"-dry-run=f"}, `"f"`},
			{"bare repeat", []string{"-dry-run", "-dry-run"}, ""},
			{"true then false", []string{"-dry-run=true", "-dry-run=false"}, `"false"`},
			{"true twice", []string{"-dry-run=true", "-dry-run=true"}, ""},
			{"false positional", []string{"-dry-run", "false"}, "false"},
			{"positional", []string{"-dry-run", "extra"}, "extra"},
			{"with partition and offset", []string{"-dry-run", "-partition", "0", "-offset", "1"}, ""},
			{"with partition only", []string{"-dry-run", "-partition", "0"}, ""},
			{"with offset only", []string{"-dry-run", "-offset", "1"}, ""},
			{"explicit minus one", []string{"-dry-run", "-partition", "-1", "-offset", "-1"}, ""},
			{"bad sasl mechanism", []string{"-dry-run", "-sasl-mechanism", "bogus"}, "bogus"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				log.reset()
				args := append([]string{"dlq", "replay", "-brokers", brokers, "-topic", "dlq"}, tc.args...)
				ctx, cancel := previewCtx(t)
				defer cancel()
				var stdout, stderr bytes.Buffer
				if code := run(ctx, args, &stdout, &stderr); code != 2 {
					t.Fatalf("run(%v) = %d, want 2; stderr: %s", tc.args, code, stderr.String())
				}
				if n := len(log.snapshot()); n != 0 {
					t.Errorf("usage error observed %d requests, want 0 before any connection", n)
				}
				if tc.noEcho != "" && strings.Contains(stderr.String(), tc.noEcho) {
					t.Errorf("stderr echoes %s: %s", tc.noEcho, stderr.String())
				}
			})
		}
	})

	t.Run("preview wire is read-only", func(t *testing.T) {
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq", "src"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := cluster.ListenAddrs()
		// The setup client is closed before observation starts: an open client
		// with default options pushes telemetry, which would pollute the
		// observed window with setup traffic.
		seedCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			t.Fatal(err)
		}
		seedWith(t, seedCl, "dlq", "src", 0, 3)
		seedCl.Close()

		var log wireLog
		cluster.Control(log.observe)
		log.reset() // setup traffic is not observed traffic
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq", "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
		}
		reqs := log.snapshot()
		meta, fetch := 0, 0
		for _, r := range reqs {
			switch r.key {
			// Read-only requests: metadata, offsets, fetch, SASL handshake.
			// FindCoordinator is a lookup for OffsetFetch, not a membership
			// operation. None mutates a topic, offset or group. The telemetry
			// keys are absent by design: kfake advertises the telemetry APIs
			// like a broker with a metrics subscription, and a preview is
			// read-only, so any telemetry request here fails this switch.
			case int16(kmsg.ApiVersions), int16(kmsg.Metadata), int16(kmsg.ListOffsets), int16(kmsg.OffsetFetch), int16(kmsg.Fetch), int16(kmsg.SASLHandshake),
				int16(kmsg.FindCoordinator):
			default:
				t.Errorf("preview sent request key %d (%s), want only read requests", r.key, kmsg.NameForKey(r.key))
			}
			if r.key == int16(kmsg.Metadata) {
				meta++
				if r.version < 4 {
					t.Errorf("Metadata v%d, want v4 or above (the floor)", r.version)
				}
				if r.autoCreate {
					t.Error("Metadata allow-auto-topic-creation is set, want false")
				}
			}
			if r.key == int16(kmsg.Fetch) {
				fetch++
				if r.maxBytes <= 0 || r.maxBytes > 1<<20 {
					t.Errorf("Fetch max_bytes = %d, want within (0, 1 MiB]", r.maxBytes)
				}
			}
		}
		if meta == 0 || fetch == 0 {
			t.Errorf("observed %d Metadata and %d Fetch requests, want both", meta, fetch)
		}
		if got := testenv.Records(t, brokers, "src"); len(got) != 0 {
			t.Errorf("destination holds %d records after preview, want 0", len(got))
		}
		if got := testenv.Committed(t, brokers, "offsetkeeper-replay.dlq", "dlq"); len(got) != 0 {
			t.Errorf("replay group committed %v after preview, want nothing", got)
		}
		if got := recordRowOffsets(t, stdout.String()); len(got) != 3 {
			t.Errorf("preview printed %d record rows, want 3:\n%s", len(got), stdout.String())
		}
	})

	t.Run("missing topic is not created", func(t *testing.T) {
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq"), kfake.AllowAutoTopicCreation())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := strings.Join(cluster.ListenAddrs(), ",")
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", brokers, "-topic", "ghost", "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
		}
		cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cl.Close)
		topics, err := kadm.NewClient(cl).ListTopics(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := topics["ghost"]; ok {
			t.Error("preview created the missing topic ghost")
		}
	})

	t.Run("live replay positive control", func(t *testing.T) {
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq", "src"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := cluster.ListenAddrs()
		seedReplayRecords(t, brokers, "dlq", "src", 0, 2)

		var log wireLog
		cluster.Control(log.observe)
		log.reset()
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("run(%v) = %d, want 0; stderr: %s", args, code, stderr.String())
		}
		produced := 0
		for _, r := range log.snapshot() {
			if r.key == int16(kmsg.Produce) {
				produced++
			}
		}
		if produced == 0 {
			t.Error("live replay produced nothing, want at least one Produce")
		}
		if got := testenv.Committed(t, brokers, "offsetkeeper-replay.dlq", "dlq"); got[0] != 2 {
			t.Errorf("replay checkpoint = %v, want partition 0 at 2", got)
		}
		var toks []string
		for _, r := range testenv.Records(t, brokers, "src") {
			for _, h := range r.Headers {
				if h.Key == "x-tok" {
					toks = append(toks, string(h.Value))
				}
			}
		}
		if len(toks) != 2 || toks[0] != "0/0" || toks[1] != "0/1" {
			t.Errorf("replayed tokens = %v, want [0/0 0/1]", toks)
		}
	})

	t.Run("authenticated read-only principal", func(t *testing.T) {
		// A principal that may read topics and fetch group offsets, and may
		// not write: the preview must still complete. Seeding uses a separate
		// superuser, because the read-only principal may not produce. ACL
		// filtering beyond this principal remains broker-specific and unverified.
		acls := []kfake.ACL{
			{Resource: kmsg.ACLResourceTypeTopic, Pattern: kmsg.ACLResourcePatternTypePrefixed, Operation: kmsg.ACLOperationRead, Allow: true},
			{Resource: kmsg.ACLResourceTypeTopic, Pattern: kmsg.ACLResourcePatternTypePrefixed, Operation: kmsg.ACLOperationDescribe, Allow: true},
			{Resource: kmsg.ACLResourceTypeGroup, Pattern: kmsg.ACLResourcePatternTypePrefixed, Operation: kmsg.ACLOperationRead, Allow: true},
			{Resource: kmsg.ACLResourceTypeGroup, Pattern: kmsg.ACLResourcePatternTypePrefixed, Operation: kmsg.ACLOperationDescribe, Allow: true},
		}
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.EnableSASL(), kfake.EnableACLs(),
			kfake.Superuser("PLAIN", "admin", "admin-pass"),
			kfake.User("PLAIN", "ro", "ro-pass", acls...), kfake.SeedTopics(1, "dlq", "src"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := cluster.ListenAddrs()
		admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...),
			kgo.SASL(plain.Auth{User: "admin", Pass: "admin-pass"}.AsMechanism()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(admin.Close)
		seedWith(t, admin, "dlq", "src", 0, 1)
		t.Setenv(passwordEnv, "ro-pass")

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq",
			"-sasl-mechanism", "plain", "-sasl-user", "ro", "-sasl-allow-plaintext", "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("read-only principal preview = %d, want 0; stderr: %s", code, stderr.String())
		}
	})

	t.Run("denied principal and wrong password", func(t *testing.T) {
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.EnableSASL(), kfake.EnableACLs(),
			kfake.User("PLAIN", "ro", "ro-pass"), kfake.SeedTopics(1, "dlq"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := strings.Join(cluster.ListenAddrs(), ",")

		ctx, cancel := previewCtx(t)
		defer cancel()
		for name, tc := range map[string]struct {
			user, pass string
		}{
			// No ACLs: every read the preview needs is denied.
			"denied": {"ro", "ro-pass"},
		} {
			t.Run(name, func(t *testing.T) {
				t.Setenv(passwordEnv, tc.pass)
				var stdout, stderr bytes.Buffer
				args := []string{"dlq", "replay", "-brokers", brokers, "-topic", "dlq",
					"-sasl-mechanism", "plain", "-sasl-user", tc.user, "-sasl-allow-plaintext", "-dry-run"}
				if code := run(ctx, args, &stdout, &stderr); code != 1 {
					t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
				}
				if strings.Contains(stderr.String(), tc.pass) {
					t.Errorf("stderr echoes the password: %s", stderr.String())
				}
			})
		}

		// Wrong password for a known superuser: rejected, nothing echoed.
		t.Run("wrong password", func(t *testing.T) {
			t.Setenv(passwordEnv, "wrong-pass")
			var stdout, stderr bytes.Buffer
			args := []string{"dlq", "replay", "-brokers", brokers, "-topic", "dlq",
				"-sasl-mechanism", "plain", "-sasl-user", "ro", "-sasl-allow-plaintext", "-dry-run"}
			if code := run(ctx, args, &stdout, &stderr); code != 1 {
				t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
			}
			if strings.Contains(stderr.String(), "wrong-pass") || strings.Contains(stderr.String(), "ro-pass") {
				t.Errorf("stderr echoes a password: %s", stderr.String())
			}
		})
	})
}

// TestPreviewMetadataFloor runs the CLI against a kfake that advertises
// Metadata max v3 with auto-creation enabled: the Metadata floor must refuse
// the connection instead of downgrading, and the missing topic must stay
// absent. Dropping the floor fails this through v3 traffic and topic creation.
func TestPreviewMetadataFloor(t *testing.T) {
	v := &kversion.Versions{}
	kversion.Stable().EachMaxKeyVersion(func(k, ver int16) { v.SetMaxKeyVersion(k, ver) })
	v.SetMaxKeyVersion(3, 3) // Metadata capped at v3
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq"),
		kfake.AllowAutoTopicCreation(), kfake.MaxVersions(v))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	brokers := strings.Join(cluster.ListenAddrs(), ",")

	var log wireLog
	cluster.Control(log.observe)
	ctx, cancel := previewCtx(t)
	defer cancel()
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", brokers, "-topic", "ghost", "-dry-run"}
	code := run(ctx, args, &stdout, &stderr)
	reqs := log.snapshot() // before verification traffic mixes in
	// State first: without the floor the broker negotiates Metadata v3 and
	// auto-creates the missing topic, and the scan "completes" over it.
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	topics, err := kadm.NewClient(cl).ListTopics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := topics["ghost"]; ok {
		t.Error("preview created the missing topic ghost on a v3 broker")
	}
	for _, r := range reqs {
		if r.key == int16(kmsg.Metadata) && (r.version < 4 || r.autoCreate) {
			t.Errorf("Metadata v%d auto-create=%v, want v4+ with auto-create false", r.version, r.autoCreate)
		}
	}
	if code != 1 {
		t.Fatalf("run(%v) = %d, want 1 (the floor refuses v3); stderr: %s", args, code, stderr.String())
	}
}

// TestPreviewFrozenParity compares the preview against an independent fixture
// oracle and then against the actual bulk replay, per DLQ partition and in
// order. Fixture A: start 0, saved 3, end 6. Fixture B: start 4, saved 2,
// end 6 (retention past the checkpoint), with the CLI columns asserted.
func TestPreviewFrozenParity(t *testing.T) {
	t.Run("fixture A", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		dest := testenv.Topic(t, brokers, 1)
		group := "offsetkeeper-replay." + dlqTopic
		seedReplayRecords(t, brokers, dlqTopic, dest, 0, 6)
		commitDLQ(t, brokers, group, dlqTopic, 0, 3)

		// Independent oracle: records with offset >= max(start, saved) = 3.
		wantTokens := []string{"0/3", "0/4", "0/5"}

		ctx, cancel := previewCtx(t)
		defer cancel()
		b := strings.Join(brokers, ",")
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("preview = %d, want 0; stderr: %s", code, stderr.String())
		}
		// Preview coordinates map to fixture tokens by DLQ offset; the preview
		// never prints tokens.
		got := recordRowOffsets(t, stdout.String())
		if len(got) != len(wantTokens) {
			t.Fatalf("preview rows = %v, want %d rows", got, len(wantTokens))
		}
		for i, off := range got {
			if tok := fmt.Sprintf("0/%d", off); tok != wantTokens[i] {
				t.Errorf("preview row %d is offset %d (token %s), want token %s", i, off, tok, wantTokens[i])
			}
		}

		// The preview did not move the checkpoint: the real bulk replay still
		// publishes every token from 3 on, in order, on the one partition.
		stdout.Reset()
		args = []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("replay = %d, want 0; stderr: %s", code, stderr.String())
		}
		var toks []string
		for _, r := range testenv.Records(t, brokers, dest) {
			for _, h := range r.Headers {
				if h.Key == "x-tok" {
					toks = append(toks, string(h.Value))
				}
			}
		}
		if len(toks) != len(wantTokens) {
			t.Fatalf("replayed tokens = %v, want %v", toks, wantTokens)
		}
		for i := range wantTokens {
			if toks[i] != wantTokens[i] {
				t.Errorf("replayed token %d = %s, want %s", i, toks[i], wantTokens[i])
			}
		}
		if got := testenv.Committed(t, brokers, group, dlqTopic); got[0] != 6 {
			t.Errorf("checkpoint after replay = %v, want partition 0 at 6", got)
		}
	})

	t.Run("fixture B", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 2)
		dest := testenv.Topic(t, brokers, 1)
		group := "offsetkeeper-replay." + dlqTopic
		seedReplayRecords(t, brokers, dlqTopic, dest, 1, 6)
		commitDLQ(t, brokers, group, dlqTopic, 1, 2)
		deleteTo(t, brokers, dlqTopic, 1, 4) // retention past the checkpoint

		ctx, cancel := previewCtx(t)
		defer cancel()
		b := strings.Join(brokers, ",")
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("preview = %d, want 0; stderr: %s", code, stderr.String())
		}
		// The CLI columns, independent of the shared helper: a saved-only
		// mutant prints effective [2,6) here even though the rows match.
		row := tableRow(t, stdout.String(), 1)
		want := []string{"1", "4", "2", "6", "[4,6)", "retention-past-checkpoint"}
		for i := range want {
			if row[i] != want[i] {
				t.Errorf("table row field %d = %q, want %q (row: %v)", i, row[i], want[i], row)
			}
		}
		// Independent oracle: records with offset >= max(start, saved) = 4.
		wantTokens := []string{"1/4", "1/5"}
		got := recordRowOffsets(t, stdout.String())
		if len(got) != len(wantTokens) {
			t.Fatalf("preview rows = %v, want %d rows", got, len(wantTokens))
		}
		for i, off := range got {
			if tok := fmt.Sprintf("1/%d", off); tok != wantTokens[i] {
				t.Errorf("preview row %d is offset %d (token %s), want token %s", i, off, tok, wantTokens[i])
			}
		}

		stdout.Reset()
		args = []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("replay = %d, want 0; stderr: %s", code, stderr.String())
		}
		var toks []string
		for _, r := range testenv.Records(t, brokers, dest) {
			for _, h := range r.Headers {
				if h.Key == "x-tok" {
					toks = append(toks, string(h.Value))
				}
			}
		}
		if len(toks) != len(wantTokens) {
			t.Fatalf("replayed tokens = %v, want %v", toks, wantTokens)
		}
		for i := range wantTokens {
			if toks[i] != wantTokens[i] {
				t.Errorf("replayed token %d = %s, want %s", i, toks[i], wantTokens[i])
			}
		}
	})
}

// TestDryRunAfterBulkReplay is the healthy caught-up path end to end: a
// bulk replay advances the checkpoint to End, and the next -dry-run of that
// fully replayed DLQ must exit 0, not report a past-end anomaly.
func TestDryRunAfterBulkReplay(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 2)

	ctx, cancel := previewCtx(t)
	defer cancel()
	b := strings.Join(brokers, ",")
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", b, "-topic", dlqTopic}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("bulk replay = %d, want 0; stderr: %s", code, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	args = append(args, "-dry-run")
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("dry-run after a full replay = %d, want 0; stderr: %s; stdout:\n%s", code, stderr.String(), stdout.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "result complete") {
		t.Errorf("stdout does not report a complete scan:\n%s", out)
	}
	if strings.Contains(out, "past-end") {
		t.Errorf("a caught-up checkpoint is not past-end:\n%s", out)
	}
}

// TestPreviewEscape checks the bounded display escape: the escaped text stays
// within 256 bytes and valid UTF-8, and the cut never splits a rune or a
// backslash escape. Removing the truncation or cutting at a fixed byte offset
// fails here.
func TestPreviewEscape(t *testing.T) {
	const marker = "…(truncated)"
	if got := previewEscape("orders"); got != "orders" {
		t.Errorf("previewEscape(short) = %q, want it unchanged", got)
	}

	// Multi-byte text: a byte cut would split a rune.
	long := "a" + strings.Repeat("é", 200) // 401 bytes of input
	got := previewEscape(long)
	if len(got) > 256 || !utf8.ValidString(got) || !strings.HasSuffix(got, marker) {
		t.Errorf("previewEscape(%d-byte input) = %d bytes, valid UTF-8 %v, marker suffix %v", len(long), len(got), utf8.ValidString(got), strings.HasSuffix(got, marker))
	}

	// An escape is a backslash plus up to five more bytes: a cut may land
	// inside one. With only 'a' and U+200B input, the body must be exactly
	// whole 'a's and whole \u200b escapes.
	esc := strings.Repeat("a", 100) + strings.Repeat("\u200b", 40)
	got = previewEscape(esc)
	body := strings.TrimSuffix(got, marker)
	want := strings.Count(body, "a") + 6*strings.Count(body, `\u200b`)
	if len(got) > 256 || !utf8.ValidString(got) || !strings.HasSuffix(got, marker) || len(body) != want {
		t.Errorf("previewEscape(escape input) = %d bytes, valid UTF-8 %v, body %q holds %d escape bytes, want %d", len(got), utf8.ValidString(got), body, len(body), want)
	}
}

// TestPreviewAnomalyExitsNonZero covers the acceptance behaviour the review
// found untested: a non-valid row, an inconsistent range and a past-end
// checkpoint each exit 1, and the destination is quoted so header text cannot
// fake a field.
func TestPreviewAnomalyExitsNonZero(t *testing.T) {
	t.Run("non-valid row", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		dest := testenv.Topic(t, brokers, 1)
		// A record whose partition coordinate is malformed: the row is not
		// valid, the scan goes on past it, and the run must not exit 0.
		testenv.Produce(t, brokers, &kgo.Record{Topic: dlqTopic, Partition: 0,
			Headers: []kgo.RecordHeader{
				{Key: dlq.HeaderSourceTopic, Value: []byte(dest)},
				{Key: dlq.HeaderSourcePartition, Value: []byte("abc")},
				{Key: dlq.HeaderSourceOffset, Value: []byte("3")},
			}})

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1 (a non-valid row is an anomaly); stderr: %s", code, stderr.String())
		}
		// The full row: invalid coordinates print as ?, not as the zero values
		// a decoder would hand back.
		want := fmt.Sprintf("record dlq=0/0 destination=%q source=?/? status=malformed-partition", dest)
		if out := stdout.String(); !strings.Contains(out, want) {
			t.Errorf("stdout does not hold the full malformed row %q:\n%s", want, out)
		}
	})

	t.Run("inconsistent range", func(t *testing.T) {
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq", "src"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := cluster.ListenAddrs()
		seedReplayRecords(t, brokers, "dlq", "src", 0, 1)
		// The group's checkpoint answers a partition that start and end do not
		// know (what a real broker shows after the topic is recreated with
		// fewer partitions): an inconsistent observation. Injected on the wire
		// because kfake refuses a commit for a partition the topic does not
		// have. OffsetFetch v10 identifies topics by ID, so the response
		// carries the topic's real ID.
		admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(admin.Close)
		ctx0, cancel0 := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel0()
		topics, err := kadm.NewClient(admin).ListTopics(ctx0)
		if err != nil {
			t.Fatal(err)
		}
		tid := topics["dlq"].ID
		cluster.ControlKey(int16(kmsg.OffsetFetch), func(req kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			resp := req.ResponseKind().(*kmsg.OffsetFetchResponse)
			g := kmsg.NewOffsetFetchResponseGroup()
			g.Group = "offsetkeeper-replay.dlq"
			tp := kmsg.NewOffsetFetchResponseGroupTopic()
			tp.Topic = "dlq"
			tp.TopicID = tid
			p := kmsg.NewOffsetFetchResponseGroupTopicPartition()
			p.Partition = 7
			p.Offset = 3
			tp.Partitions = append(tp.Partitions, p)
			g.Topics = append(g.Topics, tp)
			resp.Groups = append(resp.Groups, g)
			return resp, nil, true
		})

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq", "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1 (an inconsistent range is an anomaly); stderr: %s; stdout:\n%s", code, stderr.String(), stdout.String())
		}
		if out := stdout.String(); !strings.Contains(out, "inconsistent") {
			t.Errorf("stdout does not report the inconsistent range:\n%s", out)
		}
	})

	t.Run("past-end prints an empty range", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		dest := testenv.Topic(t, brokers, 1)
		seedReplayRecords(t, brokers, dlqTopic, dest, 0, 2)
		// A checkpoint past the end selects nothing and is an anomaly; its
		// effective range prints empty at From, never reversed.
		commitDLQ(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic, 0, 5)

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1 (past-end is an anomaly); stderr: %s", code, stderr.String())
		}
		row := tableRow(t, stdout.String(), 0)
		want := []string{"0", "0", "5", "2", "[5,5)", "past-end"}
		for i := range want {
			if row[i] != want[i] {
				t.Errorf("table row field %d = %q, want %q (row: %v)", i, row[i], want[i], row)
			}
		}
	})

	t.Run("destination is quoted", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		// A destination with spaces and an equals sign must stay one quoted
		// field, not fake the status column.
		testenv.Produce(t, brokers, &kgo.Record{Topic: dlqTopic, Partition: 0,
			Headers: []kgo.RecordHeader{
				{Key: dlq.HeaderSourceTopic, Value: []byte("orders status=valid")},
				{Key: dlq.HeaderSourcePartition, Value: []byte("0")},
				{Key: dlq.HeaderSourceOffset, Value: []byte("3")},
			}})

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("preview = %d, want 0; stderr: %s", code, stderr.String())
		}
		out := stdout.String()
		// The full row: source= carries the coordinates only, not the
		// destination text a second time.
		if !strings.Contains(out, "record dlq=0/0 destination=\"orders status=valid\" source=0/3 status=valid") {
			t.Errorf("the record row is not the expected full line:\n%s", out)
		}
	})

	t.Run("destination is escaped once and stays bounded", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		// Escaped text quoted a second time doubles every backslash: a tab
		// would print as \\t and a quote as \\\". The rendered field must
		// hold the bounded escaped text exactly once.
		testenv.Produce(t, brokers, &kgo.Record{Topic: dlqTopic, Partition: 0,
			Headers: []kgo.RecordHeader{
				{Key: dlq.HeaderSourceTopic, Value: []byte("a\"\tb\x00c")},
				{Key: dlq.HeaderSourcePartition, Value: []byte("0")},
				{Key: dlq.HeaderSourceOffset, Value: []byte("1")},
			}})
		// 500 backslashes escape to 1000 bytes: over the 256-byte bound, the
		// body must truncate instead of rendering 498 bytes of doubled
		// backslashes.
		testenv.Produce(t, brokers, &kgo.Record{Topic: dlqTopic, Partition: 0,
			Headers: []kgo.RecordHeader{
				{Key: dlq.HeaderSourceTopic, Value: []byte(strings.Repeat(`\`, 500))},
				{Key: dlq.HeaderSourcePartition, Value: []byte("0")},
				{Key: dlq.HeaderSourceOffset, Value: []byte("2")},
			}})

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 0 {
			t.Fatalf("preview = %d, want 0; stderr: %s", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, `destination="a\"\tb\x00c"`) {
			t.Errorf("the destination is not escaped exactly once:\n%s", out)
		}
		const marker = "…(truncated)"
		found := false
		for _, line := range strings.Split(out, "\n") {
			if !strings.Contains(line, marker) {
				continue
			}
			found = true
			rest, _ := strings.CutPrefix(line, "record dlq=0/1 destination=")
			field, _, _ := strings.Cut(rest, " ")
			if len(field) > 258 || !strings.HasSuffix(field, marker+"\"") {
				t.Errorf("the truncated destination field is %d bytes, want <= 258 with the marker:\n%s", len(field), out)
			}
		}
		if !found {
			t.Errorf("stdout holds no truncated destination row:\n%s", out)
		}
	})
}

// TestPreviewRanges asserts the CLI's printed columns for a below-start
// checkpoint, where the saved offset is invisible in the rows: the effective
// range and status must still name the retention, not the stale checkpoint.
func TestPreviewRanges(t *testing.T) {
	brokers := testenv.Brokers(t)
	dlqTopic := testenv.Topic(t, brokers, 1)
	dest := testenv.Topic(t, brokers, 1)
	seedReplayRecords(t, brokers, dlqTopic, dest, 0, 6)
	commitDLQ(t, brokers, "offsetkeeper-replay."+dlqTopic, dlqTopic, 0, 2)
	deleteTo(t, brokers, dlqTopic, 0, 4)

	ctx, cancel := previewCtx(t)
	defer cancel()
	var stdout, stderr bytes.Buffer
	args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("preview = %d, want 0; stderr: %s", code, stderr.String())
	}
	row := tableRow(t, stdout.String(), 0)
	want := []string{"0", "4", "2", "6", "[4,6)", "retention-past-checkpoint"}
	for i := range want {
		if row[i] != want[i] {
			t.Errorf("table row field %d = %q, want %q (row: %v)", i, row[i], want[i], row)
		}
	}
	if got := recordRowOffsets(t, stdout.String()); len(got) != 2 || got[0] != 4 || got[1] != 5 {
		t.Errorf("preview rows = %v, want offsets 4 and 5", got)
	}
}

// TestPreviewMaxRows proves -max-rows bounds the rows one preview prints:
// it applies only with -dry-run, must be positive, and a bad use exits 2
// before any connection. With -dry-run it replaces the 10,000-row default.
// Every case gets its own DLQ topic: a mutant that runs a live replay must
// not advance the checkpoint another case previews.
func TestPreviewMaxRows(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "src"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	var log wireLog
	cluster.Control(log.observe)
	addrs := cluster.ListenAddrs()
	brokers := strings.Join(addrs, ",")

	// dlq returns a fresh topic with n valid DLQ records, for one case.
	dlq := func(t *testing.T, n int) string {
		t.Helper()
		topic := testenv.Topic(t, addrs, 1)
		seedReplayRecords(t, addrs, topic, "src", 0, n)
		return topic
	}
	runPreview := func(t *testing.T, topic string, want int, args ...string) (string, string) {
		t.Helper()
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		full := append([]string{"dlq", "replay", "-brokers", brokers, "-topic", topic}, args...)
		if code := run(ctx, full, &stdout, &stderr); code != want {
			t.Fatalf("run(%v) = %d, want %d; stderr: %s", full, code, want, stderr.String())
		}
		return stdout.String(), stderr.String()
	}

	t.Run("without -dry-run exits 2 before connecting", func(t *testing.T) {
		topic := dlq(t, 5)
		log.reset()
		_, stderr := runPreview(t, topic, 2, "-max-rows", "5")
		if !strings.Contains(stderr, "-max-rows applies to -dry-run only") {
			t.Errorf("stderr lacks the fixed refusal: %s", stderr)
		}
		if n := len(log.snapshot()); n != 0 {
			t.Errorf("-max-rows without -dry-run observed %d requests, want 0 before any connection", n)
		}
	})

	for _, tc := range []struct {
		name  string
		value string
	}{
		{"zero", "0"},
		{"negative", "-1"},
	} {
		t.Run(tc.name+" exits 2", func(t *testing.T) {
			topic := dlq(t, 5)
			log.reset()
			_, stderr := runPreview(t, topic, 2, "-dry-run", "-max-rows", tc.value)
			if !strings.Contains(stderr, "-max-rows must be positive") {
				t.Errorf("stderr lacks the fixed refusal: %s", stderr)
			}
			if n := len(log.snapshot()); n != 0 {
				t.Errorf("-max-rows %s observed %d requests, want 0 before any connection", tc.value, n)
			}
		})
	}

	// A -max-rows value that fails to parse never reaches the swallowed-flag
	// guard: the reworded flag error (a fixed message that echoes nothing)
	// answers first, still exit 2 and no connection. Including a -dry-run
	// spelling consumed as the value: -topic=-dry-run stays literal, but
	// -max-rows -dry-run is a parse error, not a live replay.
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"non-numeric value", []string{"-dry-run", "-max-rows", "abc"}},
		{"out-of-range value", []string{"-dry-run", "-max-rows", "9223372036854775808"}},
		{"missing value", []string{"-dry-run", "-max-rows"}},
		{"-dry-run as the value", []string{"-max-rows", "-dry-run"}},
		{"--dry-run as the value", []string{"-max-rows", "--dry-run"}},
		{"--dry-run=true as the value", []string{"-max-rows", "--dry-run=true"}},
		{"-dry-run=false as the value", []string{"-max-rows", "-dry-run=false"}},
	} {
		t.Run(tc.name+" exits 2 before connecting", func(t *testing.T) {
			topic := dlq(t, 0)
			log.reset()
			_, stderr := runPreview(t, topic, 2, tc.args...)
			if !strings.Contains(stderr, "invalid value for -max-rows") && !strings.Contains(stderr, "flag needs an argument: -max-rows") {
				t.Errorf("stderr lacks the reworded flag error: %s", stderr)
			}
			if n := len(log.snapshot()); n != 0 {
				t.Errorf("%v observed %d requests, want 0 before any connection", tc.args, n)
			}
		})
	}

	t.Run("repeated flags take the last", func(t *testing.T) {
		topic := dlq(t, 5)
		out, _ := runPreview(t, topic, 1, "-dry-run", "-max-rows", "2", "-max-rows", "3")
		if !strings.Contains(out, "row cap of 3") {
			t.Errorf("stdout does not report the last cap of 3:\n%s", out)
		}
		if got := recordRowOffsets(t, out); len(got) != 3 {
			t.Errorf("preview printed %d rows, want the last cap of 3:\n%s", len(got), out)
		}
	})

	t.Run("caps the rows", func(t *testing.T) {
		topic := dlq(t, 5)
		out, _ := runPreview(t, topic, 1, "-dry-run", "-max-rows", "2")
		if !strings.Contains(out, "row cap of 2") {
			t.Errorf("stdout does not report the cap of 2:\n%s", out)
		}
		if got := recordRowOffsets(t, out); len(got) != 2 {
			t.Errorf("preview printed %d rows, want the cap of 2:\n%s", len(got), out)
		}
	})

	for _, tc := range []struct {
		name string
		cap  string
	}{
		{"above the record count previews clean", "6"},
		{"maximum int previews clean", strconv.Itoa(math.MaxInt)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topic := dlq(t, 5)
			out, _ := runPreview(t, topic, 0, "-dry-run", "-max-rows", tc.cap)
			if got := recordRowOffsets(t, out); len(got) != 5 {
				t.Errorf("preview printed %d rows, want all 5:\n%s", len(got), out)
			}
		})
	}
}

// TestPreviewIncomplete covers the bounded and broken paths: the row cap, the
// derived deadline, cancellation, broker errors and output errors, each exiting
// non-zero with a fixed diagnostic and no raw error or payload text.
func TestPreviewIncomplete(t *testing.T) {
	t.Run("row cap", func(t *testing.T) {
		orig := previewRowCap
		previewRowCap = 2
		t.Cleanup(func() { previewRowCap = orig })

		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		dest := testenv.Topic(t, brokers, 1)
		seedReplayRecords(t, brokers, dlqTopic, dest, 0, 5)

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1; stderr: %s", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "row cap") {
			t.Errorf("stdout does not report the cap:\n%s", out)
		}
		if got := recordRowOffsets(t, out); len(got) != 2 {
			t.Errorf("preview printed %d rows, want the cap of 2:\n%s", len(got), out)
		}
	})

	t.Run("deadline", func(t *testing.T) {
		orig := previewTimeout
		previewTimeout = 250 * time.Millisecond
		t.Cleanup(func() { previewTimeout = orig })

		addr := blackhole(t)
		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		start := time.Now()
		args := []string{"dlq", "replay", "-brokers", addr, "-topic", "dlq", "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1; stderr: %s", code, stderr.String())
		}
		if elapsed := time.Since(start); elapsed > 10*time.Second {
			t.Errorf("preview took %v, want bounded by the derived deadline", elapsed)
		}
		out := stdout.String()
		if !strings.Contains(out, "deadline") || !strings.Contains(out, "unseen tail") {
			t.Errorf("stdout does not report the deadline and possible unseen tail:\n%s", out)
		}
	})

	t.Run("cancelled", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1; stderr: %s", code, stderr.String())
		}
		combined := stdout.String() + stderr.String()
		if !strings.Contains(combined, "cancelled") {
			t.Errorf("output does not report cancellation:\n%s", combined)
		}
		if strings.Contains(combined, "unseen tail") {
			t.Errorf("cancellation must not read as a deadline:\n%s", combined)
		}
	})

	t.Run("cancel before the success marker", func(t *testing.T) {
		// An empty DLQ: the ranges print, the cancellation lands mid-print and
		// read returns nil, so nothing else would ever notice the context.
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(cluster.ListenAddrs(), ","), "-topic", "dlq", "-dry-run"}
		if code := run(ctx, args, &cancelWriter{w: &stdout, cancel: cancel}, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1 (a cancellation is not a complete scan); stderr: %s", code, stderr.String())
		}
		out := stdout.String()
		if strings.Contains(out, "result complete") {
			t.Errorf("a cancelled preview printed the success marker:\n%s", out)
		}
		if !strings.Contains(out, "cancelled") {
			t.Errorf("stdout does not report cancellation:\n%s", out)
		}
	})

	t.Run("deadline before the success marker", func(t *testing.T) {
		// The same empty DLQ, but the derived deadline expires while the
		// ranges print: the success marker must stay unprinted.
		orig := previewTimeout
		previewTimeout = 500 * time.Millisecond
		t.Cleanup(func() { previewTimeout = orig })

		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(cluster.ListenAddrs(), ","), "-topic", "dlq", "-dry-run"}
		if code := run(ctx, args, &slowWriter{w: &stdout, delay: 1500 * time.Millisecond}, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1 (an expired deadline is not a complete scan); stderr: %s", code, stderr.String())
		}
		out := stdout.String()
		if strings.Contains(out, "result complete") {
			t.Errorf("an expired preview printed the success marker:\n%s", out)
		}
		if !strings.Contains(out, "deadline") || !strings.Contains(out, "unseen tail") {
			t.Errorf("stdout does not report the deadline and possible unseen tail:\n%s", out)
		}
	})

	t.Run("cancel inside a fetched batch", func(t *testing.T) {
		// Five records in one fetched batch: cancelling while the first row
		// prints must suppress the rows already fetched, not print them over
		// the dead context.
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq", "src"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := cluster.ListenAddrs()
		seedReplayRecords(t, brokers, "dlq", "src", 0, 5)

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq", "-dry-run"}
		if code := run(ctx, args, &cancelRowWriter{w: &stdout, cancel: cancel}, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1 (a cancellation is not a complete scan); stderr: %s", code, stderr.String())
		}
		out := stdout.String()
		if got := recordRowOffsets(t, out); len(got) != 1 {
			t.Errorf("cancellation on the first row printed %d record rows, want the scan to stop at the next one:\n%s", len(got), out)
		}
		if !strings.Contains(out, "result incomplete: cancelled") {
			t.Errorf("stdout does not report cancellation:\n%s", out)
		}
	})

	t.Run("cancel at the unset-checkpoint advisory", func(t *testing.T) {
		// Two unset partitions each print one advisory line: cancelling while
		// the first prints must suppress the second, not print it over a dead
		// context.
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "dlq", "src"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		brokers := cluster.ListenAddrs()
		seedReplayRecords(t, brokers, "dlq", "src", 0, 1)
		seedReplayRecords(t, brokers, "dlq", "src", 1, 1)

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", "dlq", "-dry-run"}
		if code := run(ctx, args, &cancelAdvisoryWriter{w: &stdout, cancel: cancel}, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1 (a cancellation is not a complete scan); stderr: %s", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "partition 0: no checkpoint was reported") {
			t.Errorf("stdout lacks the first advisory line:\n%s", out)
		}
		if strings.Contains(out, "partition 1: no checkpoint was reported") {
			t.Errorf("cancellation on the first advisory printed the second:\n%s", out)
		}
		if !strings.Contains(out, "result incomplete: cancelled") {
			t.Errorf("stdout does not report cancellation:\n%s", out)
		}
	})

	t.Run("broker error", func(t *testing.T) {
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "dlq"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		cluster.ControlKey(int16(kmsg.ListOffsets), func(req kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			return nil, errors.New("boom-injected"), true
		})

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(cluster.ListenAddrs(), ","), "-topic", "dlq", "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1; stderr: %s", code, stderr.String())
		}
		combined := stdout.String() + stderr.String()
		if !strings.Contains(combined, "preview failed") {
			t.Errorf("stderr does not carry the fixed diagnostic:\n%s", combined)
		}
		if strings.Contains(combined, "boom-injected") || strings.Contains(combined, "start offsets") {
			t.Errorf("preview leaked the raw broker error:\n%s", combined)
		}
	})

	t.Run("output error", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		dest := testenv.Topic(t, brokers, 1)
		seedReplayRecords(t, brokers, dlqTopic, dest, 0, 1)

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &failWriter{ok: 0}, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1; stderr: %s", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "could not write") {
			t.Errorf("stderr does not report the write failure: %s", stderr.String())
		}
		if strings.Contains(stderr.String(), "disk full") {
			t.Errorf("preview leaked the raw write error: %s", stderr.String())
		}
	})

	t.Run("missing route stops the scan", func(t *testing.T) {
		brokers := testenv.Brokers(t)
		dlqTopic := testenv.Topic(t, brokers, 1)
		dest := testenv.Topic(t, brokers, 1)
		seedReplayRecords(t, brokers, dlqTopic, dest, 0, 1)
		// A record with an empty route, then one valid record after it.
		testenv.Produce(t, brokers,
			&kgo.Record{Topic: dlqTopic, Partition: 0, Value: []byte("payload-no-route"),
				Headers: []kgo.RecordHeader{{Key: dlq.HeaderSourceTopic, Value: []byte("")}}},
			&kgo.Record{Topic: dlqTopic, Partition: 0, Value: []byte("payload-after")})

		ctx, cancel := previewCtx(t)
		defer cancel()
		var stdout, stderr bytes.Buffer
		args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
		if code := run(ctx, args, &stdout, &stderr); code != 1 {
			t.Fatalf("preview = %d, want 1; stderr: %s", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, "no source route") {
			t.Errorf("stdout does not report the missing route:\n%s", out)
		}
		if got := recordRowOffsets(t, out); len(got) != 2 {
			t.Errorf("preview printed %d rows, want it to stop at the routeless record (offset 1):\n%s", len(got), out)
		}
		if strings.Contains(out, "payload") {
			t.Errorf("preview printed a payload:\n%s", out)
		}
	})
}

// TestPreviewMultiBrokerFetchStall covers the multi-broker stall: with one
// fetch in flight across all brokers, a broker with nothing left holds the
// only slot for its FetchMaxWait while another broker's large partition
// waits, and a healthy DLQ hits the deadline. The leaders are pinned so the
// spread over brokers is not left to chance: the large partition leads on
// its own broker, the small ones on the other two.
func TestPreviewMultiBrokerFetchStall(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(3))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	brokers := cluster.ListenAddrs()

	dlqTopic := testenv.Topic(t, brokers, 6)
	dest := testenv.Topic(t, brokers, 1)
	moves := map[int32]int32{0: 2, 1: 0, 2: 0, 3: 1, 4: 1, 5: 1}
	for p, node := range moves {
		if err := cluster.MoveTopicPartition(dlqTopic, p, node); err != nil {
			t.Fatalf("move partition %d: %v", p, err)
		}
		if got := cluster.LeaderFor(dlqTopic, p); got != node {
			t.Fatalf("partition %d leads on node %d, want %d", p, got, node)
		}
	}

	// 4.5 MiB of random data on the partition that leads on node 2, and two
	// small records on each of the other five partitions.
	blob := make([]byte, 100<<10)
	if _, err := rand.Read(blob); err != nil {
		t.Fatal(err)
	}
	for i := range 45 {
		src := &kgo.Record{Topic: dest, Partition: 0, Offset: int64(i)}
		testenv.Produce(t, brokers, &kgo.Record{Topic: dlqTopic, Partition: 0, Value: blob,
			Headers: dlq.Headers(src, "g", 1, errors.New("seed"))})
	}
	for p := int32(1); p < 6; p++ {
		testenv.Produce(t, brokers, replayRecord(dlqTopic, dest, p, 0), replayRecord(dlqTopic, dest, p, 1))
	}

	ctx, cancel := previewCtx(t)
	defer cancel()
	var stdout, stderr bytes.Buffer
	start := time.Now()
	args := []string{"dlq", "replay", "-brokers", strings.Join(brokers, ","), "-topic", dlqTopic, "-dry-run"}
	if code := run(ctx, args, &stdout, &stderr); code != 0 {
		t.Fatalf("preview = %d, want 0; stderr: %s; stdout:\n%s", code, stderr.String(), stdout.String())
	}
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Errorf("preview took %v, want well under 5s", elapsed)
	}
	if got := recordRowOffsets(t, stdout.String()); len(got) != 55 {
		t.Errorf("preview printed %d rows, want 55 (45 large plus 10 small):\n%s", len(got), stdout.String())
	}
}
