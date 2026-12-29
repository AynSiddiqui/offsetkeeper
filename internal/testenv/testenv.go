// Package testenv gives tests a Kafka-compatible broker plus small helpers that
// work the same on kfake, Apache Kafka and Redpanda.
package testenv

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	seq     atomic.Int64
	unsafe  = regexp.MustCompile(`[^A-Za-z0-9._-]`)
	brokerT = 60 * time.Second
)

// Brokers returns the seed brokers: OFFSETKEEPER_BROKERS (comma separated) once
// it answers metadata and has a group coordinator, else a fresh in-process kfake cluster closed on cleanup.
func Brokers(t testing.TB) []string {
	t.Helper()
	if env := os.Getenv("OFFSETKEEPER_BROKERS"); env != "" {
		brokers := strings.Split(env, ",")
		cl := client(t, brokers)
		adm := kadm.NewClient(cl)
		var last error
		Eventually(t, brokerT, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, last = adm.ListBrokers(ctx)
			return last == nil
		}, "broker "+env+" to answer metadata")
		Eventually(t, brokerT, func() bool { // a cold broker creates __consumer_offsets lazily
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, last = adm.FetchOffsets(ctx, Group(t))
			return last == nil
		}, "a group coordinator on "+env)
		return brokers
	}
	return Kfake(t).ListenAddrs()
}

// ConsumerProtocol reports whether OFFSETKEEPER_GROUP_PROTOCOL=consumer asks
// the suite to run its consumers on the KIP-848 group protocol. Unset means the
// classic protocol; any other value panics, so a typo cannot pass as a probe run.
func ConsumerProtocol() bool {
	switch v := os.Getenv("OFFSETKEEPER_GROUP_PROTOCOL"); v {
	case "":
		return false
	case "consumer":
		return true
	default:
		panic(fmt.Sprintf("OFFSETKEEPER_GROUP_PROTOCOL must be empty or %q, got %q", "consumer", v))
	}
}

// GroupOpts returns the client options ConsumerProtocol asks for. kgo falls
// back to classic without an error when the broker lacks KIP-848, so a test
// that claims the protocol must ask the broker which one the group uses.
func GroupOpts() []kgo.Opt {
	if ConsumerProtocol() {
		return []kgo.Opt{kgo.ServerSideBalancer()}
	}
	return nil
}

// Kfake starts an in-process single-broker cluster, closed on cleanup. Tests
// that inject broker faults (Cluster.ControlKey) use it directly; they must
// skip when OFFSETKEEPER_BROKERS is set, because a real broker cannot be told
// to fail.
func Kfake(t testing.TB) *kfake.Cluster {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func name(t testing.TB, kind string) string {
	n := unsafe.ReplaceAllString(t.Name(), "_")
	if len(n) > 60 {
		n = n[:60]
	}
	return fmt.Sprintf("ok-%s-%s-%d-%d", kind, n, time.Now().UnixNano(), seq.Add(1))
}

// Group returns a consumer group name unique to this call.
func Group(t testing.TB) string { return name(t, "group") }

// Topic creates a uniquely named topic with the given partition count and waits
// until the broker serves every partition: CreateTopic returns once the
// controller accepts the request, but right after broker startup other requests
// can still answer UNKNOWN_TOPIC_OR_PARTITION.
func Topic(t testing.TB, brokers []string, partitions int32) string {
	t.Helper()
	topic := name(t, "topic")
	adm := kadm.NewClient(client(t, brokers))
	Eventually(t, 30*time.Second, func() bool { // a fresh real broker may still be electing a controller
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := adm.CreateTopic(ctx, partitions, -1, nil, topic)
		if err == nil {
			err = resp.Err
		}
		if err != nil {
			t.Logf("create topic %s: %v", topic, err)
		}
		return err == nil
	}, "topic "+topic+" to be created")
	// Delete the topic when the test ends: a reused real broker (Redpanda has a
	// topic limit) must not accumulate topics from earlier runs. Only this test's
	// topic: nothing else here deletes one.
	t.Cleanup(func() {
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			t.Errorf("cleanup client for %s: %v", topic, err)
			return
		}
		defer cl.Close()
		// WithoutCancel: the test's context is usually already done in cleanup.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), 30*time.Second)
		defer cancel()
		adm := kadm.NewClient(cl)
		// A topic the test deleted itself is already gone: nothing to clean. The
		// test body has ended, so nothing touches the topic between listing and
		// deleting.
		have, err := adm.ListTopics(ctx)
		if err != nil {
			// Cannot tell whether the topic exists; a blackhole broker times out
			// here on purpose. Log, do not fail: there is nothing to act on.
			t.Logf("list topics before deleting %s: %v", topic, err)
			return
		}
		if _, ok := have[topic]; !ok {
			return
		}
		resp, err := adm.DeleteTopic(ctx, topic)
		if err == nil {
			err = resp.Err
		}
		if err != nil {
			// The topic was listed, so this is a leak the suite would otherwise
			// pass over silently.
			t.Errorf("delete topic %s: %v", topic, err)
		}
	})
	AwaitPartitions(t, brokers, topic, partitions)
	return topic
}

// DeleteTopic deletes topic and waits until the broker no longer knows it.
func DeleteTopic(t testing.TB, brokers []string, topic string) {
	t.Helper()
	adm := kadm.NewClient(client(t, brokers))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := adm.DeleteTopic(ctx, topic)
	if err == nil {
		err = resp.Err
	}
	if err != nil {
		t.Fatalf("delete topic %s: %v", topic, err)
	}
	Eventually(t, 30*time.Second, func() bool {
		have, err := adm.ListTopics(ctx, topic)
		return err == nil && !have.Has(topic)
	}, "topic "+topic+" to be gone")
}

// AwaitPartitions waits until the broker lists a leader for each of topic's
// partitions partitions. Call it after kadm.CreatePartitions: that returns once
// the controller accepts, so a producer may still see the old partition count.
func AwaitPartitions(t testing.TB, brokers []string, topic string, partitions int32) {
	t.Helper()
	adm := kadm.NewClient(client(t, brokers))
	Eventually(t, 30*time.Second, func() bool { // ListOffsets needs a leader for every partition
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		offs, err := adm.ListStartOffsets(ctx, topic)
		if err == nil {
			err = offs.Error()
		}
		if err == nil && len(offs[topic]) != int(partitions) {
			err = fmt.Errorf("%d of %d partitions listed", len(offs[topic]), partitions)
		}
		if err != nil {
			t.Logf("topic %s not ready: %v", topic, err)
		}
		return err == nil
	}, "topic "+topic+" to have a leader for every partition")
}

// Produce synchronously produces rs. Each record goes to its own Partition
// field (zero value = partition 0); Topic must be set.
func Produce(t testing.TB, brokers []string, rs ...*kgo.Record) {
	t.Helper()
	cl := client(t, brokers, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, rs...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

// Committed returns the group's committed offset (next offset to read) per
// partition of topic. Partitions with no commit are absent.
func Committed(t testing.TB, brokers []string, group, topic string) map[int32]int64 {
	t.Helper()
	adm := kadm.NewClient(client(t, brokers))
	var resp kadm.OffsetResponses
	Eventually(t, 30*time.Second, func() bool { // a fresh real broker may still be creating __consumer_offsets
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var err error
		if resp, err = adm.FetchOffsets(ctx, group); err != nil {
			t.Logf("fetch offsets of %s: %v", group, err)
		}
		return err == nil
	}, "offsets of "+group+" to be fetchable")
	out := map[int32]int64{}
	for p, o := range resp[topic] {
		if o.Err != nil {
			t.Fatalf("fetch offset %s/%d: %v", topic, p, o.Err)
		}
		if o.At >= 0 {
			out[p] = o.At
		}
	}
	return out
}

// End returns the end offset (next offset to be written) per partition of topic.
func End(t testing.TB, brokers []string, topic string) map[int32]int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ends, err := kadm.NewClient(client(t, brokers)).ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatalf("list end offsets of %s: %v", topic, err)
	}
	out := map[int32]int64{}
	for p, o := range ends[topic] {
		out[p] = o.Offset
	}
	return out
}

// Records reads every record of topic from the start up to the end offsets at
// call time, in per-partition order.
func Records(t testing.TB, brokers []string, topic string) []*kgo.Record {
	t.Helper()
	want := 0
	for _, n := range End(t, brokers, topic) {
		want += int(n)
	}
	cl := client(t, brokers, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out []*kgo.Record
	for len(out) < want {
		fs := cl.PollFetches(ctx)
		if err := fs.Err0(); err != nil {
			t.Fatalf("read %s: have %d of %d records: %v", topic, len(out), want, err)
		}
		fs.EachRecord(func(r *kgo.Record) { out = append(out, r) })
	}
	return out
}

// Eventually polls cond every 10ms until it is true; it fails t after timeout.
// what names the awaited condition in the failure message.
func Eventually(t testing.TB, timeout time.Duration, cond func() bool, what ...string) {
	t.Helper()
	if cond() {
		return
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case <-deadline.C:
			t.Fatalf("not met within %s: %s", timeout, strings.Join(what, " "))
		case <-tick.C:
			if cond() {
				return
			}
		}
	}
}

func client(t testing.TB, brokers []string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	// No client metrics: a default client pushes telemetry to a broker
	// advertising the subscription, and tests that count the cluster's wire
	// requests (a preview promises none) would see it.
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers...), kgo.DisableClientMetrics()}, opts...)...)
	if err != nil {
		t.Fatalf("kgo client: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}
