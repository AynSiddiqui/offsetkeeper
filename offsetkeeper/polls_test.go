package offsetkeeper

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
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
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// Guarantee 23: a permanent error that polls keep reporting stops Run.

// pollModes are staleModes and the two ways ByKey leaves the streaming path.
var pollModes = append(staleModes[:len(staleModes):len(staleModes)], []struct {
	name string
	set  func(*Config)
}{
	{"by-key-848-batch", func(c *Config) { c.ClientOpts = append(c.ClientOpts, kgo.ServerSideBalancer()) }},
	{"by-key-eager-batch", func(c *Config) { c.ClientOpts = append(c.ClientOpts, kgo.Balancers(kgo.RangeBalancer())) }},
}...)

// Every test runs under a short grace. It is set before any of them starts, so that
// those that wait for it can wait side by side.
var defaultGrace = pollGrace

func init() { pollGrace = 3 * time.Second }

// eager makes kgo retry, and so report, about every 250ms.
func eager(more ...kgo.Opt) []kgo.Opt {
	return append([]kgo.Opt{
		kgo.MetadataMinAge(250 * time.Millisecond), kgo.HeartbeatInterval(300 * time.Millisecond),
		kgo.RetryBackoffFn(func(int) time.Duration { return 250 * time.Millisecond }),
	}, more...)
}

// endsAlone runs cfg for at most limit and reports whether Run ended by itself.
func endsAlone(t *testing.T, cfg Config, limit time.Duration) (alone bool, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	err = Run(ctx, cfg)
	return ctx.Err() == nil, err
}

func plainAuth(user, pass string) kgo.Opt {
	return kgo.SASL(plain.Auth{User: user, Pass: pass}.AsMechanism())
}

// closer closes each connection unanswered, like a load balancer with no backend.
// It reads the request first: a close with bytes unread is a reset, which kgo
// retries without a report.
func closer(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_, _ = c.Read(make([]byte, 4096))
			_ = c.Close()
		}
	}()
	return l.Addr().String()
}

// secured is a cluster where user u may read group g and topic x as told.
func secured(t *testing.T, group, topic bool) *kfake.Cluster {
	t.Helper()
	acls := []kfake.ACL{{Resource: kmsg.ACLResourceTypeTopic, Name: "x", Operation: kmsg.ACLOperationDescribe, Allow: true}}
	if group {
		acls = append(acls, kfake.ACL{Resource: kmsg.ACLResourceTypeGroup, Name: "g", Operation: kmsg.ACLOperationRead, Allow: true})
	}
	if topic {
		acls = append(acls, kfake.ACL{Resource: kmsg.ACLResourceTypeTopic, Name: "x", Operation: kmsg.ACLOperationRead, Allow: true})
	}
	return kfakeOnly(t, kfake.EnableSASL(), kfake.EnableACLs(), kfake.Superuser("PLAIN", "admin", "admin"),
		kfake.User("PLAIN", "u", "right", acls...), kfake.SeedTopics(1, "x"))
}

func TestPermanentPollErrorStopsRun(t *testing.T) {
	t.Parallel()
	is := func(want error) func(error) bool { return func(err error) bool { return errors.Is(err, want) } }
	for name, tc := range map[string]struct {
		start func(t *testing.T) Config
		want  func(error) bool // nil: Run goes on
		names string
	}{
		"wrong password": {func(t *testing.T) Config {
			return streamConfig(secured(t, true, true).ListenAddrs(), "x", "g", eager(plainAuth("u", "wrong"))...)
		}, is(kerr.SaslAuthenticationFailed), "client or group g"},
		"group acl": {func(t *testing.T) Config {
			return streamConfig(secured(t, false, true).ListenAddrs(), "x", "g", eager(plainAuth("u", "right"))...)
		}, is(kerr.GroupAuthorizationFailed), "client or group g"},
		"topic acl": {func(t *testing.T) Config {
			return streamConfig(secured(t, true, false).ListenAddrs(), "x", "g", eager(plainAuth("u", "right"))...)
		}, is(kerr.TopicAuthorizationFailed), "x/0"},
		"healthy and idle": {func(t *testing.T) Config {
			return streamConfig(secured(t, true, true).ListenAddrs(), "x", "g", eager(plainAuth("u", "right"))...)
		}, nil, ""},
		"untrusted certificate": {func(t *testing.T) Config {
			srv := httptest.NewTLSServer(nil)
			srv.Close()
			b := kfakeOnly(t, kfake.TLS(&tls.Config{Certificates: srv.TLS.Certificates})).ListenAddrs()
			return streamConfig(b, "x", "g", eager(kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))...)
		}, func(err error) bool { _, ok := errors.AsType[*tls.CertificateVerificationError](err); return ok }, "client or group g"},
		"connections closed at once": {func(t *testing.T) Config {
			return streamConfig([]string{closer(t)}, "x", "g", eager()...)
		}, func(err error) bool { _, ok := errors.AsType[*kgo.ErrFirstReadEOF](err); return ok }, "client or group g"},
		"out of range, no reset": {func(t *testing.T) Config {
			_, b, topic := faults(t, 1)
			testenv.Produce(t, b, records(topic, 4)...)
			group := testenv.Group(t)
			checkpoint(t, b, group, topic, 0, 1, -1)
			deleteTo(t, b, topic, 3)
			return streamConfig(b, topic, group, eager(kgo.ConsumeResetOffset(kgo.NoResetOffset()))...)
		}, is(kerr.OffsetOutOfRange), "/0"},
	} {
		for _, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				cfg := tc.start(t)
				m.set(&cfg)
				from := time.Now()
				limit := 15 * time.Second
				if tc.want == nil {
					limit = 2 * pollGrace
				}
				alone, err := endsAlone(t, cfg, limit)
				switch {
				case tc.want == nil:
					if alone || err != nil {
						t.Errorf("Run ended by itself = %v with %v, want it to go on", alone, err)
					}
				case !alone || err == nil || !tc.want(err) || !strings.Contains(err.Error(), tc.names):
					t.Errorf("Run ended by itself = %v with %v, want the permanent error, naming %q", alone, err, tc.names)
				case time.Since(from) < pollGrace:
					t.Errorf("Run ended after %s, within the grace", time.Since(from))
				}
			})
		}
	}
}

// checkpoint commits offset for the group from outside, as an operator or an old
// client would.
func checkpoint(t *testing.T, brokers []string, group, topic string, partition int32, offset int64, epoch int32) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	offs := kadm.Offsets{}
	offs.AddOffset(topic, partition, offset, epoch)
	resp, err := kadm.NewClient(cl).CommitOffsets(ctx, group, offs)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		t.Fatalf("commit %s/%d at %d: %v", topic, partition, offset, err)
	}
}

// big is a record MaxDecompressBatchBytes(64<<10) refuses.
func big(topic string, partition int32) *kgo.Record {
	return &kgo.Record{Topic: topic, Partition: partition, Value: bytes.Repeat([]byte("a"), 200<<10)}
}

// A batch over the limit is reported once and its partition is never fetched
// again, so one report stops Run, a busy neighbour or not: where the consumer
// streams after the grace, on the batch paths with the poll's own records settled.
func TestOversizedBatchStopsRun(t *testing.T) {
	t.Parallel()
	for _, m := range pollModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			b := testenv.Brokers(t)
			topic, group := testenv.Topic(t, b, 2), testenv.Group(t)
			ok := func(p int32) *kgo.Record { return &kgo.Record{Topic: topic, Partition: p, Value: []byte("ok")} }
			testenv.Produce(t, b, ok(0))
			testenv.Produce(t, b, ok(1))
			h := newSkipHandler(-1)
			cfg := streamConfig(b, topic, group, eager(kgo.MaxDecompressBatchBytes(64<<10))...)
			m.set(&cfg)
			var ones atomic.Int64
			cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
				if r.Partition == 1 {
					ones.Add(1)
					return nil
				}
				return h.handle(ctx, r)
			}
			var met atomic.Int64 // when the hook was told, in Unix nanoseconds
			cfg.Hooks.OnPollError = func(PollErrorEvent) { met.CompareAndSwap(0, time.Now().UnixNano()) }
			wait, _ := ending(t, cfg)
			eventually(t, "the first records committed", func() bool {
				at := testenv.Committed(t, b, group, topic)
				return at[0] == 1 && at[1] == 1
			})
			testenv.Produce(t, b, big(topic, 0))
			testenv.Produce(t, b, ok(0), ok(1))
			err := wait()
			streams := strings.HasSuffix(m.name, "streaming")
			if took := time.Since(time.Unix(0, met.Load())); streams && took < pollGrace {
				t.Errorf("Run ended %s after the report, within the grace", took)
			}
			tooBig, is := errors.AsType[*kgo.ErrDecompressTooLarge](err)
			if !is || tooBig.Offset != 1 || strings.Count(err.Error(), topic+"/0 offset 1:") != 1 {
				t.Errorf("Run = %v, want the oversized batch at offset 1, once", err)
			}
			if got := h.offsets(); !slices.Equal(got, []int64{0}) {
				t.Errorf("handled %v of partition 0, want only 0: the rest is behind the batch", got)
			}
			if at := testenv.Committed(t, b, group, topic)[0]; at != 1 {
				t.Errorf("checkpoint %d, want 1: the batch is unread", at)
			}
		})
	}
}

// Restarted again and again on one oversized batch, a group still gets through
// everything else, slow handlers included: before it stops, each Run leaves them
// time to settle.
func TestOversizedBatchLeavesTimeForTheRest(t *testing.T) {
	t.Parallel()
	for _, m := range pollModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			b := testenv.Brokers(t)
			topic, group := testenv.Topic(t, b, 2), testenv.Group(t)
			testenv.Produce(t, b, records(topic, 2)...)
			testenv.Produce(t, b, big(topic, 0))
			for range 10 {
				testenv.Produce(t, b, &kgo.Record{Topic: topic, Partition: 1})
			}
			cfg := streamConfig(b, topic, group, eager(kgo.MaxDecompressBatchBytes(64<<10))...)
			m.set(&cfg)
			cfg.Handler = func(ctx context.Context, _ *kgo.Record) error {
				select {
				case <-time.After(300 * time.Millisecond):
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			var at map[int32]int64
			for ctx.Err() == nil && (at[0] != 2 || at[1] != 10) {
				if err := Run(ctx, cfg); ctx.Err() == nil {
					if _, ok := errors.AsType[*kgo.ErrDecompressTooLarge](err); !ok {
						t.Fatalf("Run = %v, want the oversized batch", err)
					}
				}
				at = testenv.Committed(t, b, group, topic)
			}
			if at[0] != 2 || at[1] != 10 {
				t.Errorf("checkpoints %v after 25s of restarts, want 2 and 10: every record but the batch", at)
			}
		})
	}
}

// The batch is its partition's owner's: once that is another member, it stops
// there, and not here.
func TestOversizedBatchOfAnotherOwner(t *testing.T) {
	t.Parallel()
	poll := errOn("t", 0, &kgo.ErrDecompressTooLarge{Topic: "t", Offset: 7})
	for name, tc := range map[string]struct {
		leave func(*worker)
		stops bool
	}{
		"kept":                 {func(*worker) {}, true},
		"revoked":              {func(w *worker) { revoke(w, 0) }, false},
		"lost":                 {func(w *worker) { lose(w, 0) }, false},
		"revoked, a neighbour": {func(w *worker) { revoke(w, 1) }, true},
		"back again":           {func(w *worker) { revoke(w, 0); assign(w, 0) }, false}, // kgo would report it again
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := engine(t, newGated(), nil)
			assign(w, 0, 1)
			w.admit(poll)
			if err := w.failure(); err != nil {
				t.Fatalf("failure %v at the report, want the grace first", err)
			}
			tc.leave(w)
			ctx, cancel := context.WithTimeout(w.ctx, pollGrace+time.Second)
			defer cancel()
			<-ctx.Done()
			_, got := errors.AsType[*kgo.ErrDecompressTooLarge](w.failure())
			if got != tc.stops {
				t.Errorf("failure %v, want the batch in it = %v", w.failure(), tc.stops)
			}
		})
	}
	t.Run("not owned", func(t *testing.T) { // reported after the revoke
		t.Parallel()
		w := engine(t, newGated(), nil)
		assign(w, 1)
		w.admit(poll)
		ctx, cancel := context.WithTimeout(w.ctx, pollGrace+time.Second)
		defer cancel()
		if <-ctx.Done(); w.failure() != nil {
			t.Errorf("failure %v, want none", w.failure())
		}
	})
}

// A hook or a log sink that ends Run on what it is told, or a deploy within the
// grace, does not hide the batch from Run's caller, and starts no record of the poll.
func TestCancelKeepsTheOversizedBatch(t *testing.T) {
	for _, by := range []string{"the hook", "the log sink"} {
		for _, m := range pollModes {
			t.Run(by+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				b := testenv.Brokers(t)
				topic, group := testenv.Topic(t, b, 2), testenv.Group(t)
				testenv.Produce(t, b, big(topic, 0))
				testenv.Produce(t, b, big(topic, 1))
				cfg := streamConfig(b, topic, group, eager(kgo.MaxDecompressBatchBytes(64<<10))...)
				m.set(&cfg)
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				var told atomic.Int32
				var from time.Time
				cfg.Hooks.OnPollError = func(e PollErrorEvent) {
					if _, ok := errors.AsType[*kgo.ErrDecompressTooLarge](e.Err); ok {
						if told.Add(1) == 1 {
							from = time.Now()
						}
						cancel()
					}
				}
				if by == "the log sink" { // which hears of it before the hook
					cfg.Logger = slog.New(logHook(func(msg string) {
						if msg == "offsetkeeper: fetch error" {
							cancel()
						}
					}))
				}
				err := Run(ctx, cfg)
				if told.Load() == 0 {
					t.Fatalf("the hook was not told; Run = %v", err)
				}
				if took := time.Since(from); took >= pollGrace {
					t.Errorf("Run ended %s after the cancel: it waited for the grace", took)
				}
				if n := strings.Count(fmt.Sprint(err), "nothing past this batch can be read"); n != int(told.Load()) {
					t.Errorf("Run = %v names %d batches, the hook was told of %d", err, n, told.Load())
				}
			})
		}
	}
}

// Another failure of the same poll ends Run at once, and the batch is in the error.
func TestOversizedBatchBesideAnotherFailure(t *testing.T) {
	acl := error(kerr.TopicAuthorizationFailed)
	for name, tc := range map[string]struct {
		other kgo.Fetches
		want  error
	}{
		"a permanent error past the grace": {errOn("t", -1, acl), acl},
		"a log reset":                      {errOn("t", 1, &kgo.ErrDataLoss{Topic: "t", Partition: 1, ConsumedTo: 5, ResetTo: 3}), ErrLogReset},
	} {
		t.Run(name, func(t *testing.T) {
			w := engine(t, newGated(), nil)
			assign(w, 0, 1)
			now := time.Now()
			w.polledAt = now
			w.faults = map[topicPart]pollFault{{"t", -1}: {cause: kerr.TopicAuthorizationFailed.Message, first: now.Add(-2 * pollGrace), last: now}}
			w.admit(append(errOn("t", 0, &kgo.ErrDecompressTooLarge{Topic: "t", Offset: 7}), tc.other...))
			err := w.shutdown()
			if _, ok := errors.AsType[*kgo.ErrDecompressTooLarge](err); !ok || !errors.Is(err, tc.want) {
				t.Errorf("Run's error %v, want the batch and %v", err, tc.want)
			}
		})
	}
}

// bigSeen is a kgo logger and fetch hook: it holds the poll that returns offset 0
// until kgo has met the oversized batch behind it.
type bigSeen struct {
	ctx  context.Context
	once sync.Once
	met  chan struct{}
}

func (b *bigSeen) Level() kgo.LogLevel { return kgo.LogLevelError }
func (b *bigSeen) Log(_ kgo.LogLevel, msg string, _ ...any) {
	if strings.Contains(msg, "batch decompresses larger") {
		b.once.Do(func() { close(b.met) })
	}
}

func (b *bigSeen) OnFetchRecordUnbuffered(r *kgo.Record, polled bool) {
	if polled && r.Offset == 0 {
		select {
		case <-b.met:
		case <-b.ctx.Done():
		}
	}
}

// Not promised (CONTRACT.md, guarantee 23): kgo drops the only report of an
// oversized batch when the partition is paused as it arrives, so Run cannot know.
// If this fails because Run now stops, franz-go reports it: promise it.
func TestOversizedBatchDroppedWhilePaused(t *testing.T) {
	for _, m := range staleModes[:2] { // only streaming pauses
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			_, b, topic := faults(t, 1)
			group := testenv.Group(t)
			testenv.Produce(t, b, records(topic, 1)...)
			testenv.Produce(t, b, big(topic, 0))
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			seen := &bigSeen{ctx: ctx, met: make(chan struct{})}
			var log syncBuf
			cfg := streamConfig(b, topic, group, kgo.WithHooks(seen), kgo.WithLogger(seen), kgo.MaxDecompressBatchBytes(64<<10))
			m.set(&cfg)
			logTo(&log)(&cfg)
			cfg.PartitionWindow = 1
			release := make(chan struct{})
			cfg.Hooks.OnWindowFull = func(WindowFullEvent) { time.AfterFunc(500*time.Millisecond, func() { close(release) }) }
			cfg.Handler = func(ctx context.Context, _ *kgo.Record) error {
				select {
				case <-release: // held while the next poll finds the partition paused
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			err := Run(ctx, cfg)
			if !isClosed(seen.met) {
				t.Fatal("kgo never met the batch: the test shows nothing")
			}
			if at := testenv.Committed(t, b, group, topic)[0]; at != 1 {
				t.Fatalf("checkpoint %d, want 1: the partition never resumed", at)
			}
			if n := len(log.lines("fetch error")); err != nil || n != 0 {
				t.Errorf("Run = %v with %d fetch errors: franz-go reports the batch now", err, n)
			}
		})
	}
}

// classicJoins records whether a client joined with the classic protocol. A
// heartbeat proves no KIP-848 join: Kafka 3.9 refuses it, and franz-go falls back.
type classicJoins struct{ atomic.Bool }

func (c *classicJoins) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if err == nil && key == int16(kmsg.JoinGroup) {
		c.Store(true)
	}
}

// serves848 reports whether the broker serves KIP-848 groups. Kafka 3.9 lists the
// heartbeat among its versions and refuses it, so a leave of a group nobody has
// asks: every other answer comes from a coordinator that serves them.
func serves848(t *testing.T, brokers []string) bool {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	versions := kmsg.NewPtrApiVersionsRequest()
	versions.ClientSoftwareName, versions.ClientSoftwareVersion = "offsetkeeper-test", "0"
	offered, err := versions.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(offered.ApiKeys, func(k kmsg.ApiVersionsResponseApiKey) bool {
		return k.ApiKey == int16(kmsg.ConsumerGroupHeartbeat)
	}) {
		return false
	}
	leave := kmsg.NewPtrConsumerGroupHeartbeatRequest()
	leave.Group, leave.MemberID, leave.MemberEpoch = testenv.Group(t), "none", -1
	resp, err := leave.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	return resp.ErrorCode != kerr.UnsupportedVersion.Code
}

// Two Runs under one kgo.InstanceID: exactly one stops, the other handles on.
// The classic protocol fences the older member; KIP-848 refuses the newer one.
func TestDuplicateInstanceStopsOne(t *testing.T) {
	t.Parallel()
	real := func(t *testing.T) []string { return testenv.Brokers(t) }
	no848 := func(t *testing.T) []string {
		v := kversion.Stable()
		v.SetMaxKeyVersion(int16(kmsg.ConsumerGroupHeartbeat), -1)
		return kfakeOnly(t, kfake.MaxVersions(v)).ListenAddrs()
	}
	type mode struct {
		name    string
		set     func(*Config)
		brokers func(*testing.T) []string
		asks848 bool
	}
	var modes []mode
	for _, m := range pollModes {
		asks := strings.Contains(m.name, "848")
		modes = append(modes, mode{m.name, m.set, real, asks})
		if asks {
			modes = append(modes, mode{m.name + "-downgraded", m.set, no848, asks})
		}
	}
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			b := m.brokers(t)
			next := m.asks848 && serves848(t, b) // else franz-go falls back to classic, as on Redpanda and Kafka 3.9
			topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
			var ends [2]chan error
			var h [2]*skipHandler
			var classic [2]classicJoins
			for i := range 2 {
				h[i], ends[i] = newSkipHandler(-1), make(chan error, 1)
				cfg := streamConfig(b, topic, group, eager(kgo.InstanceID("pod"), kgo.WithHooks(&classic[i]))...)
				m.set(&cfg)
				cfg.Handler = h[i].handle
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				t.Cleanup(cancel)
				go func() { ends[i] <- Run(ctx, cfg) }()
				if i == 0 {
					testenv.Produce(t, b, records(topic, 1)...)
					eventually(t, "the first Run to own the partition", func() bool { return h[0].saw(0) })
				}
			}
			stops, want := 0, error(kerr.FencedInstanceID)
			if next {
				stops, want = 1, kerr.UnreleasedInstanceID
			}
			select {
			case err := <-ends[stops]:
				if !errors.Is(err, want) {
					t.Errorf("Run %d = %v, want %v", stops, err, want)
				}
			case err := <-ends[1-stops]:
				t.Fatalf("Run %d ended with %v, want Run %d to stop", 1-stops, err, stops)
			}
			testenv.Produce(t, b, records(topic, 1)...)
			testenv.Eventually(t, 30*time.Second, func() bool { return h[1-stops].saw(1) }, "the other Run to handle on")
			for i := range classic {
				if classic[i].Load() == next {
					t.Errorf("Run %d joined with the classic protocol = %v, want %v", i, next, !next)
				}
			}
		})
	}
}

// A KIP-848 member that crashed keeps its instance id until its session ends:
// shorter than the grace, its successor waits it out.
func TestCrashedInstanceIsWaitedFor(t *testing.T) {
	t.Parallel()
	b := kfakeOnly(t, kfake.BrokerConfigs(map[string]string{"group.consumer.session.timeout.ms": "2500"})).ListenAddrs()
	topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
	testenv.Produce(t, b, records(topic, 1)...)
	var net switchable
	crash, err := kgo.NewClient(kgo.SeedBrokers(b...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.InstanceID("pod"),
		kgo.ServerSideBalancer(), kgo.DisableAutoCommit(), kgo.Dialer(net.dial("refused", "")), kgo.HeartbeatInterval(300*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // its broker is out of reach: do not wait for the leave
		gone, cancel := context.WithCancel(context.Background())
		cancel()
		_ = crash.LeaveGroupContext(gone)
		crash.Close()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if fs := crash.PollFetches(ctx); fs.NumRecords() != 1 {
		t.Fatalf("the first member polled %d records: %v", fs.NumRecords(), fs.Err())
	}
	net.cut() // no leave reaches the broker
	var log syncBuf
	h := newSkipHandler(-1)
	cfg := streamConfig(b, topic, group, eager(kgo.InstanceID("pod"), kgo.ServerSideBalancer())...)
	logTo(&log)(&cfg)
	cfg.Handler = h.handle
	stop := run(t, cfg)
	eventually(t, "the successor to take over", func() bool { return h.saw(0) })
	if err := stop(); err != nil {
		t.Errorf("Run = %v", err)
	}
	if len(log.lines("fetch error", "UNRELEASED_INSTANCE_ID")) == 0 {
		t.Error("the broker never refused the successor: the test shows nothing")
	}
}

// A full group refuses a member the same way under both protocols when it joins.
// Not promised: a KIP-848 heartbeat refused so after the join. franz-go rejoins
// without telling a poll.
func TestGroupFull(t *testing.T) {
	t.Parallel()
	for _, m := range pollModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			b := kfakeOnly(t, kfake.BrokerConfigs(map[string]string{"group.max.size": "1", "group.consumer.max.size": "1"})).ListenAddrs()
			topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
			testenv.Produce(t, b, records(topic, 1)...)
			h := newSkipHandler(-1)
			cfg := streamConfig(b, topic, group, eager()...)
			m.set(&cfg)
			cfg.Handler = h.handle
			stop := run(t, cfg)
			eventually(t, "the first member", func() bool { return h.saw(0) })
			if alone, err := endsAlone(t, cfg, 15*time.Second); !alone || !errors.Is(err, kerr.GroupMaxSizeReached) {
				t.Errorf("the surplus Run ended by itself = %v with %v, want GROUP_MAX_SIZE_REACHED", alone, err)
			}
			if err := stop(); err != nil {
				t.Errorf("the first Run = %v", err)
			}
		})
	}
	for _, code := range []*kerr.Error{kerr.GroupMaxSizeReached, kerr.UnsupportedAssignor} {
		t.Run("848 heartbeat/"+code.Message, func(t *testing.T) {
			t.Parallel()
			c, b, topic := faults(t, 1)
			var refused atomic.Int64
			c.ControlKey(int16(kmsg.ConsumerGroupHeartbeat), func(r kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				req := r.(*kmsg.ConsumerGroupHeartbeatRequest)
				if req.MemberEpoch <= 0 {
					return nil, nil, false
				}
				refused.Add(1)
				resp := req.ResponseKind().(*kmsg.ConsumerGroupHeartbeatResponse)
				resp.ErrorCode = code.Code
				return resp, nil, true
			})
			var log syncBuf
			cfg := streamConfig(b, topic, testenv.Group(t), eager(kgo.ServerSideBalancer())...)
			logTo(&log)(&cfg)
			alone, err := endsAlone(t, cfg, 2*pollGrace)
			if refused.Load() < 2 {
				t.Fatalf("%d heartbeats refused: the test shows nothing", refused.Load())
			}
			if n := len(log.lines("fetch error")); alone || err != nil || n != 0 {
				t.Errorf("Run = %v with %d fetch errors: franz-go reports it now", err, n)
			}
		})
	}
}

// Every join works and every offset fetch is refused, as with a Deny on the group's
// Describe added while Run is up. franz-go then joins again and again, each time
// into a new generation, and none of it is a session that works. Nor is one where a
// rebalance interrupts the fetch: a cooperative member's next join has nothing new.
func TestJoinThenRefused(t *testing.T) {
	t.Parallel()
	for name, interrupted := range map[string]bool{"every time": false, "every other time": true} {
		for _, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				c, b, topic := faults(t, 1)
				testenv.Produce(t, b, records(topic, 1)...)
				var fetches atomic.Int32
				c.ControlKey(int16(kmsg.OffsetFetch), func(r kmsg.Request) (kmsg.Response, error, bool) {
					c.KeepControl()
					req := r.(*kmsg.OffsetFetchRequest)
					resp := req.ResponseKind().(*kmsg.OffsetFetchResponse)
					resp.ErrorCode = kerr.GroupAuthorizationFailed.Code
					if n := fetches.Add(1); interrupted && n%2 == 1 {
						resp.ErrorCode = kerr.RebalanceInProgress.Code
					}
					for _, g := range req.Groups {
						rg := kmsg.NewOffsetFetchResponseGroup()
						rg.Group, rg.ErrorCode = g.Group, resp.ErrorCode
						resp.Groups = append(resp.Groups, rg)
					}
					return resp, nil, true
				})
				cfg := streamConfig(b, topic, testenv.Group(t), eager()...)
				m.set(&cfg)
				if alone, err := endsAlone(t, cfg, 5*pollGrace); !alone || !errors.Is(err, kerr.GroupAuthorizationFailed) {
					t.Errorf("Run ended by itself = %v with %v after %d fetches, want GROUP_AUTHORIZATION_FAILED", alone, err, fetches.Load())
				}
			})
		}
	}
}

// A standby member has no offsets to fetch, so each join is a session that works,
// though its first heartbeat is refused. That holds too if it had a partition first
// whose offset never came, whoever holds the callbacks that tell of its end. Only a
// kgo.OnPartitionsAssigned of the caller's hides those joins, and the same reports
// then stop Run (guarantee 23).
func TestStandbyRefused(t *testing.T) {
	t.Parallel()
	own := func(context.Context, *kgo.Client, map[string][]int32) {}
	fetched := kgo.OnOffsetsFetched(func(context.Context, *kgo.Client, *kmsg.OffsetFetchResponse) error { return nil })
	refused, interrupted := kerr.GroupAuthorizationFailed, kerr.RebalanceInProgress
	for name, tc := range map[string]struct {
		opts  []kgo.Opt
		first *kerr.Error // what the first join's offset fetch gets; nil: that join assigns nothing either
		stops bool
	}{
		"ours":                          {nil, nil, false},
		"ours, refused first":           {nil, refused, false},
		"ours, interrupted first":       {nil, interrupted, false},
		"own assigned":                  {[]kgo.Opt{kgo.OnPartitionsAssigned(own)}, nil, true},
		"own lost, refused first":       {[]kgo.Opt{kgo.OnPartitionsLost(own)}, refused, false},
		"own lost, interrupted first":   {[]kgo.Opt{kgo.OnPartitionsLost(own)}, interrupted, false},
		"own revoked, refused first":    {[]kgo.Opt{kgo.OnPartitionsRevoked(own)}, refused, false},
		"own revoked, interrupted":      {[]kgo.Opt{kgo.OnPartitionsRevoked(own)}, interrupted, false},
		"own but assigned, refused":     {[]kgo.Opt{kgo.OnPartitionsLost(own), kgo.OnPartitionsRevoked(own), fetched}, refused, false},
		"own but assigned, interrupted": {[]kgo.Opt{kgo.OnPartitionsLost(own), kgo.OnPartitionsRevoked(own), fetched}, interrupted, false},
	} {
		for _, balancer := range []kgo.GroupBalancer{kgo.RangeBalancer(), kgo.CooperativeStickyBalancer()} {
			t.Run(name+"/"+balancer.ProtocolName(), func(t *testing.T) {
				t.Parallel()
				c, b, topic := faults(t, 1)
				var gen atomic.Int32
				for key, answer := range map[kmsg.Key]func(kmsg.Response){
					kmsg.JoinGroup: func(r kmsg.Response) {
						resp := r.(*kmsg.JoinGroupResponse)
						resp.Generation, resp.MemberID, resp.LeaderID = gen.Add(1), "standby", "another"
						resp.ProtocolType, resp.Protocol = kmsg.StringPtr("consumer"), kmsg.StringPtr(balancer.ProtocolName())
					},
					kmsg.SyncGroup: func(r kmsg.Response) {
						resp, plan := r.(*kmsg.SyncGroupResponse), kmsg.NewConsumerMemberAssignment()
						if tc.first != nil && gen.Load() == 1 {
							plan.Topics = []kmsg.ConsumerMemberAssignmentTopic{{Topic: topic, Partitions: []int32{0}}}
						}
						resp.ProtocolType, resp.Protocol = kmsg.StringPtr("consumer"), kmsg.StringPtr(balancer.ProtocolName())
						resp.MemberAssignment = plan.AppendTo(nil)
					},
					kmsg.OffsetFetch: func(r kmsg.Response) {
						resp, g := r.(*kmsg.OffsetFetchResponse), kmsg.NewOffsetFetchResponseGroup()
						resp.ErrorCode, g.ErrorCode = tc.first.Code, tc.first.Code
						resp.Groups = append(resp.Groups, g)
					},
					kmsg.Heartbeat: func(r kmsg.Response) {
						r.(*kmsg.HeartbeatResponse).ErrorCode = refused.Code
					},
				} {
					c.ControlKey(int16(key), func(r kmsg.Request) (kmsg.Response, error, bool) {
						c.KeepControl()
						resp := r.ResponseKind()
						answer(resp)
						return resp, nil, true
					})
				}
				cfg := streamConfig(b, topic, testenv.Group(t), eager(append(tc.opts, kgo.Balancers(balancer))...)...)
				alone, err := endsAlone(t, cfg, 3*pollGrace)
				if alone != tc.stops || errors.Is(err, refused) != tc.stops || gen.Load() < 4 {
					t.Errorf("Run ended by itself = %v with %v after %d joins, want it to stop = %v", alone, err, gen.Load(), tc.stops)
				}
			})
		}
	}
}

// switchable is a dialer whose network can be taken down and up.
type switchable struct {
	down  atomic.Bool
	mu    sync.Mutex
	conns []net.Conn
}

func (s *switchable) dial(kind, closes string) func(context.Context, string, string) (net.Conn, error) {
	var d net.Dialer
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if !s.down.Load() {
			c, err := d.DialContext(ctx, network, addr)
			if err == nil {
				s.mu.Lock()
				s.conns = append(s.conns, c)
				s.mu.Unlock()
			}
			return c, err
		}
		switch kind {
		case "refused":
			return d.DialContext(ctx, network, "127.0.0.1:1")
		case "unresolved":
			return nil, &net.OpError{Op: "dial", Net: network, Err: &net.DNSError{Err: "no such host", Name: addr, IsNotFound: true}}
		case "closed at once":
			return d.DialContext(ctx, network, closes)
		case "untrusted":
			return nil, &tls.CertificateVerificationError{Err: x509.CertificateInvalidError{Reason: x509.Expired}}
		case "blackhole":
			near, far := net.Pipe()
			go func() { _, _ = io.Copy(io.Discard, far) }() // ends when kgo closes near
			return near, nil
		default: // what a custom Dialer may return
			return nil, errors.New("tunnel: host unreachable")
		}
	}
}

func (s *switchable) cut() {
	s.down.Store(true)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = nil
}

// An outage is no permanent error, however long: it ends, and Run handles on.
func TestOutageDoesNotStopRun(t *testing.T) {
	t.Parallel()
	for _, m := range pollModes {
		for _, kind := range []string{"refused", "unresolved", "closed at once", "blackhole", "opaque"} {
			t.Run(m.name+"/"+kind, func(t *testing.T) {
				t.Parallel()
				_, b, topic := faults(t, 1)
				var net switchable
				h := newSkipHandler(-1)
				cfg := streamConfig(b, topic, testenv.Group(t), eager(kgo.Dialer(net.dial(kind, closer(t))),
					kgo.RequestTimeoutOverhead(time.Second), kgo.RetryTimeout(2*time.Second))...)
				m.set(&cfg)
				cfg.Handler = h.handle
				committed := make(chan struct{}, 2) // with none pending, a commit cannot be what stops Run
				cfg.Hooks.OnCommit = func(CommitEvent) { committed <- struct{}{} }
				wait, stop := ending(t, cfg)
				testenv.Produce(t, b, records(topic, 1)...)
				select {
				case <-committed:
				case <-time.After(10 * time.Second):
					t.Fatal("the first record was not committed")
				}
				net.cut()
				ended := make(chan error, 1)
				go func() { ended <- wait() }()
				select {
				case err := <-ended:
					t.Fatalf("Run ended in the outage: %v", err)
				case <-time.After(2 * pollGrace):
				}
				net.down.Store(false)
				testenv.Produce(t, b, records(topic, 1)...)
				eventually(t, "the record after the outage", func() bool { return h.saw(1) })
				if err := stop(); err != nil {
					t.Errorf("Run = %v", err)
				}
			})
		}
	}
}

// cutOnRefusal takes the network down once the client has read the heartbeat
// answer that armed it.
type cutOnRefusal struct {
	armed atomic.Bool
	net   *switchable
}

func (c *cutOnRefusal) OnBrokerRead(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	if (key == int16(kmsg.Heartbeat) || key == int16(kmsg.ConsumerGroupHeartbeat)) && c.armed.CompareAndSwap(true, false) {
		c.net.cut()
	}
}

// A member of an idle topic joins without a poll telling. When the group forgets
// it just before an outage, its rejoin fails like a wrong TLS setup would, and it
// must still count as joined, whoever holds the callbacks. A connection closed at
// once is judged the same, but franz-go reports it only a minute later.
func TestIdleMemberOutageDoesNotStopRun(t *testing.T) {
	t.Parallel()
	own := []kgo.Opt{
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {}),
		kgo.OnPartitionsLost(func(context.Context, *kgo.Client, map[string][]int32) {}),
		kgo.OnOffsetsFetched(func(context.Context, *kgo.Client, *kmsg.OffsetFetchResponse) error { return nil }),
	}
	for _, m := range pollModes {
		for name, callbacks := range map[string][]kgo.Opt{"our callbacks": nil, "the caller's": own} {
			t.Run(m.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				// The broker did not really forget the member: let its session end.
				c := kfakeOnly(t, kfake.BrokerConfigs(map[string]string{"group.consumer.session.timeout.ms": "2500"}))
				b := c.ListenAddrs()
				topic := testenv.Topic(t, b, 1)
				var net switchable
				cut := &cutOnRefusal{net: &net}
				var once atomic.Bool
				for _, key := range []kmsg.Key{kmsg.Heartbeat, kmsg.ConsumerGroupHeartbeat} {
					c.ControlKey(int16(key), func(r kmsg.Request) (kmsg.Response, error, bool) {
						c.KeepControl()
						member, _ := r.(*kmsg.ConsumerGroupHeartbeatRequest)
						if member != nil && member.MemberEpoch <= 0 || !once.CompareAndSwap(false, true) {
							return nil, nil, false
						}
						cut.armed.Store(true)
						resp := r.ResponseKind()
						switch resp := resp.(type) {
						case *kmsg.HeartbeatResponse:
							resp.ErrorCode = kerr.UnknownMemberID.Code
						case *kmsg.ConsumerGroupHeartbeatResponse:
							resp.ErrorCode = kerr.UnknownMemberID.Code
						}
						return resp, nil, true
					})
				}
				h := newSkipHandler(-1)
				cfg := streamConfig(b, topic, testenv.Group(t), eager(append(callbacks, kgo.Dialer(net.dial("untrusted", "")), kgo.WithHooks(cut),
					kgo.RequestTimeoutOverhead(time.Second), kgo.RequestRetries(2))...)...)
				m.set(&cfg)
				cfg.Handler = h.handle
				var refused atomic.Int32
				cfg.Hooks.OnPollError = func(PollErrorEvent) { refused.Add(1) }
				wait, stop := ending(t, cfg)
				ended := make(chan error, 1)
				go func() { ended <- wait() }()
				eventually(t, "the first error of the outage", func() bool { return refused.Load() > 0 })
				select {
				case err := <-ended:
					t.Fatalf("Run ended in the outage: %v", err)
				case <-time.After(2 * pollGrace):
				}
				if !net.down.Load() || refused.Load() < 2 {
					t.Fatalf("down = %v with %d poll errors: the test shows nothing", net.down.Load(), refused.Load())
				}
				net.down.Store(false)
				testenv.Produce(t, b, records(topic, 1)...)
				eventually(t, "the record after the outage", func() bool { return h.saw(0) })
				if err := stop(); err != nil {
					t.Errorf("Run = %v", err)
				}
			})
		}
	}
}

// An ACL granted within the grace: the topic then stays idle, which proves
// nothing to Run, and no old report may stop it.
func TestHealedPollErrorDoesNotStopRun(t *testing.T) {
	t.Parallel()
	for _, m := range pollModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			b := secured(t, true, false).ListenAddrs()
			admin, err := kgo.NewClient(kgo.SeedBrokers(b...), plainAuth("admin", "admin"))
			if err != nil {
				t.Fatal(err)
			}
			defer admin.Close()
			denied := make(chan struct{}, 1)
			cfg := streamConfig(b, "x", "g", eager(plainAuth("u", "right"))...)
			m.set(&cfg)
			cfg.Hooks.OnPollError = func(e PollErrorEvent) {
				if errors.Is(e.Err, kerr.TopicAuthorizationFailed) {
					select {
					case denied <- struct{}{}:
					default:
					}
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*pollGrace)
			defer cancel()
			ended := make(chan error, 1)
			go func() { ended <- Run(ctx, cfg) }()
			select {
			case <-denied:
			case <-ctx.Done():
				t.Fatalf("no authorization error reached the hook; Run = %v", <-ended)
			}
			if _, err = kadm.NewClient(admin).CreateACLs(ctx, kadm.NewACLs().Allow("User:u").AllowHosts("*").Topics("x").
				Operations(kadm.OpRead, kadm.OpDescribe).ResourcePatternType(kadm.ACLPatternLiteral)); err != nil {
				t.Fatal(err)
			}
			if err := <-ended; err != nil || ctx.Err() == nil {
				t.Errorf("Run = %v after the ACL was granted", err)
			}
		})
	}
}

// errOn is a poll that reports err for one scope.
func errOn(topic string, partition int32, err error) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{{Partition: partition, Err: err}}}}}}
}

func TestPollStopPolicy(t *testing.T) {
	if defaultGrace != time.Minute {
		t.Errorf("the grace is %s, want the minute that guarantee 23 promises", defaultGrace)
	}
	acl, sasl := error(kerr.TopicAuthorizationFailed), error(kerr.SaslAuthenticationFailed)
	group := func(err error) kgo.Fetches { return errOn("", 0, &kgo.ErrGroupSession{Err: err}) }
	got := func(p int32) kgo.Fetches { return fetchOf(p, []*kgo.Record{record(p, 0, "a0")}) }
	type poll struct {
		at  time.Duration
		gen int32
		f   kgo.Fetches
	}
	// every repeats f at each step up to and including end.
	every := func(step, end time.Duration, f kgo.Fetches) (ps []poll) {
		for at := time.Duration(0); at <= end; at += step {
			ps = append(ps, poll{at, 1, f})
		}
		return ps
	}
	s, long := pollGrace/12, 5*pollGrace
	for name, tc := range map[string]struct {
		polls []poll
		stop  time.Duration // of the poll that stops Run; 0 for none
		names []string
	}{
		// The report at pollGrace proves the error only up to the poll before it.
		"one cause":             {every(s, long, errOn("t", 0, acl)), pollGrace + s, []string{"t/0", acl.Error()}},
		"a topic-wide cause":    {every(s, long, errOn("t", -1, acl)), pollGrace + s, []string{"topic t:"}},
		"a group cause":         {every(s, long, group(kerr.GroupAuthorizationFailed)), pollGrace + s, []string{"client or group"}},
		"two scopes":            {every(s, long, append(errOn("t", 0, acl), errOn("t", 1, acl)...)), pollGrace + s, []string{"t/0", "t/1"}},
		"twice in a poll":       {every(s, long, append(errOn("t", 0, acl), errOn("t", 0, acl)...)), pollGrace + s, []string{"t/0"}},
		"just at the grace":     {[]poll{{0, 1, errOn("t", 0, acl)}, {pollGrace, 1, errOn("t", 0, acl)}, {pollGrace + 1, 1, errOn("t", 0, acl)}}, pollGrace + 1, nil},
		"just under the grace":  {[]poll{{0, 1, errOn("t", 0, acl)}, {pollGrace - 1, 1, errOn("t", 0, acl)}, {pollGrace + 1, 1, errOn("t", 0, acl)}}, 0, nil},
		"one stale report":      {[]poll{{0, 1, errOn("t", 0, acl)}, {pollGrace, 1, errOn("t", 0, acl)}}, 0, nil},
		"reports too far apart": {every(pollGrace+1, long, errOn("t", 0, acl)), 0, nil},
		"a transient code":      {every(s, long, errOn("t", 0, kerr.NotLeaderForPartition)), 0, nil},
		"an unknown topic":      {every(s, long, errOn("t", -1, kerr.UnknownTopicOrPartition)), 0, nil},
		"a fenced epoch":        {every(s, long, group(kerr.FencedMemberEpoch)), 0, nil},
		"an untyped error":      {every(s, long, errOn("", -1, errors.New("tunnel: host unreachable"))), 0, nil},
		"closed after the join": {every(s, long, errOn("", -1, &kgo.ErrFirstReadEOF{})), 0, nil},
	} {
		t.Run(name, func(t *testing.T) {
			stopsAt(t, tc.stop, tc.names, len(tc.polls), func(w *worker, i int, start time.Time) (time.Duration, error) {
				p := tc.polls[i]
				return p.at, w.pollStop(start.Add(p.at), p.gen, p.f)
			})
		})
	}
	// One poll in the middle of a steady cause: what clears it, and what does not.
	half := pollGrace / 2
	for name, tc := range map[string]struct {
		cause, mid kgo.Fetches
		gen        int32 // from the middle on
		worked     int32 // generation of a session that got its offsets in the middle, 0 for none
		clears     bool
	}{
		"another cause":                 {errOn("t", 0, acl), errOn("t", 0, kerr.OffsetOutOfRange), 1, 0, true},
		"a transient error":             {errOn("t", 0, acl), errOn("t", 0, kerr.UnknownServerError), 1, 0, true},
		"a record of the partition":     {errOn("t", 0, acl), got(0), 1, 0, true},
		"a record beside the error":     {errOn("t", 0, acl), append(got(0), errOn("t", 0, acl)...), 1, 0, true},
		"a record of another partition": {errOn("t", 0, acl), got(1), 1, 0, false},
		"a record of the topic":         {errOn("t", -1, acl), got(1), 1, 0, true},
		"a record of any topic":         {group(sasl), got(1), 1, 0, true},
		"another partition's error":     {errOn("t", 0, acl), errOn("t", 1, kerr.UnknownServerError), 1, 0, false},
		"an empty poll":                 {errOn("t", 0, acl), nil, 1, 0, false},
		"a rebalance, partition":        {errOn("t", 0, acl), errOn("t", 0, acl), 2, 2, true},
		"a rebalance, topic":            {errOn("t", -1, acl), errOn("t", -1, acl), 2, 2, false},
		"a rebalance, client or group":  {group(kerr.GroupMaxSizeReached), group(kerr.GroupMaxSizeReached), 2, 2, true},
		"a join refused its offsets":    {group(kerr.GroupAuthorizationFailed), group(kerr.GroupAuthorizationFailed), 2, 0, false},
		"a turn in one generation":      {group(kerr.FencedInstanceID), group(kerr.FencedInstanceID), 1, 1, false},
		// No join is both into a new generation and working: one is old, one was refused.
		"offsets only before the rebalance": {group(kerr.GroupAuthorizationFailed), group(kerr.GroupAuthorizationFailed), 2, 1, false},
	} {
		t.Run("mid/"+name, func(t *testing.T) {
			stop := pollGrace + s
			if tc.clears {
				stop += half
				if tc.gen == 1 && !hasErr(tc.mid, tc.cause) {
					stop += s // the count restarts with the report after the middle one
				}
			}
			stopsAt(t, stop, nil, int(long/s), func(w *worker, i int, start time.Time) (time.Duration, error) {
				at, f, gen := time.Duration(i)*s, tc.cause, int32(1)
				if at == half {
					f = tc.mid
					if tc.worked > 0 {
						w.worked = groupSession{1, tc.worked}
					}
				}
				if at >= half {
					gen = tc.gen
				}
				return at, w.pollStop(start.Add(at), gen, f)
			})
		})
	}
	t.Run("before the join", func(t *testing.T) { // the same EOF then counts
		stopsAt(t, pollGrace+s, []string{"client or group"}, int(long/s), func(w *worker, i int, start time.Time) (time.Duration, error) {
			at := time.Duration(i) * s
			return at, w.pollStop(start.Add(at), -1, errOn("", -1, &kgo.ErrFirstReadEOF{}))
		})
	})
	t.Run("a join that assigns nothing", func(t *testing.T) { // works, with no offsets to get
		cl, err := kgo.NewClient()
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		w := newWorker(Config{Logger: quietLogger()}, nil)
		w.owner.Store(cl)
		type callback = func(context.Context, *kgo.Client, map[string][]int32)
		fetched := func(ctx context.Context, cl *kgo.Client, _ map[string][]int32) {
			_ = w.onOffsetsFetched(ctx, cl, kmsg.NewPtrOffsetFetchResponse())
		}
		over, end := context.WithCancel(context.Background())
		end()
		for _, step := range []struct {
			what       string
			call       callback
			ctx        context.Context
			partitions []int32
			want       int32 // sessions counted so far
		}{
			{"nothing assigned", w.onAssigned, t.Context(), nil, 1},
			{"two assigned, their offsets come later", w.onAssigned, t.Context(), []int32{0, 1}, 1},
			{"nothing new, both open", w.onAssigned, t.Context(), nil, 1},
			{"one revoked", w.onRevoked, t.Context(), []int32{0}, 1},
			{"nothing new, one open", w.onAssigned, t.Context(), nil, 1},
			{"its offset came, and the session ended", fetched, over, nil, 2},
			{"nothing new, kgo fetches it again", w.onAssigned, t.Context(), nil, 2},
			{"its offset came", fetched, t.Context(), nil, 3},
			{"nothing new, none open", w.onAssigned, t.Context(), nil, 4},
			{"another assigned", w.onAssigned, t.Context(), []int32{2}, 4},
			{"it was revoked", w.onRevoked, t.Context(), []int32{2}, 4},
			{"nothing new, none open again", w.onAssigned, t.Context(), nil, 5},
			{"a third assigned", w.onAssigned, t.Context(), []int32{3}, 5},
			{"it was lost", w.onLost, t.Context(), []int32{3}, 5},
			{"nothing assigned any more", w.onAssigned, t.Context(), nil, 6},
		} {
			step.call(step.ctx, cl, tpMap(step.partitions))
			if n := w.worked.n; n != step.want {
				t.Errorf("%s: %d sessions counted, want %d", step.what, n, step.want)
			}
		}
	})
	t.Run("a session that works keeps its generation", func(t *testing.T) {
		b := testenv.Brokers(t)
		w := selected(t, streamConfig(b, testenv.Topic(t, b, 1), testenv.Group(t)))
		eventually(t, "its offsets, in the member's generation", func() bool {
			w.mu.Lock()
			defer w.mu.Unlock()
			_, gen := w.cl.GroupMetadata()
			return w.worked.n > 0 && gen > 0 && w.worked.gen == gen
		})
		if w.epochs {
			t.Error("a classic member is judged by the KIP-848 rule")
		}
	})
	// A KIP-848 epoch also moves while a session goes on. kgo then assigns nothing, so
	// no session is counted, but the group accepts the member as after a join.
	t.Run("an epoch moves inside a session", func(t *testing.T) {
		if os.Getenv("OFFSETKEEPER_BROKERS") != "" && !testenv.ConsumerProtocol() {
			t.Skip("KIP-848 only")
		}
		for name, opt := range map[string]kgo.Opt{"kgo.ServerSideBalancer": kgo.ServerSideBalancer(), "the context key": beta()} {
			t.Run(name, func(t *testing.T) {
				b := testenv.Brokers(t)
				topic, groupID := testenv.Topic(t, b, 1), testenv.Group(t)
				w := selected(t, streamConfig(b, topic, groupID, opt))
				testenv.Produce(t, b, records(topic, 1)...)
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				if fs := w.cl.PollFetches(ctx); fs.NumRecords() != 1 { // so its offsets came
					t.Fatalf("polled %d records: %v", fs.NumRecords(), fs.Err())
				}
				w.cl.AllowRebalance()
				session := func() groupSession {
					w.mu.Lock()
					defer w.mu.Unlock()
					return w.worked
				}
				was := session()
				other, err := kgo.NewClient(kgo.SeedBrokers(b...), kgo.ConsumerGroup(groupID), kgo.ConsumeTopics(testenv.Topic(t, b, 1)), kgo.ServerSideBalancer())
				if err != nil {
					t.Fatal(err)
				}
				defer other.Close()
				var gen int32
				eventually(t, "a later epoch", func() bool {
					w.cl.ForceRebalance() // a heartbeat now
					_, gen = w.cl.GroupMetadata()
					return gen > was.gen
				})
				if now := session(); now != was {
					t.Fatalf("session %+v follows %+v: the test shows nothing", now, was)
				}
				// The group had refused the member before that session, in the same epoch.
				start := time.Now()
				w.faults = map[topicPart]pollFault{{"", -1}: {cause: kerr.GroupAuthorizationFailed.Message, gen: was.gen, first: start, last: start}}
				for _, at := range []time.Duration{half, pollGrace, pollGrace + s} {
					if err := w.pollStop(start.Add(at), gen, group(kerr.GroupAuthorizationFailed)); err != nil {
						t.Errorf("stopped %s after the refusal before a session that worked: %v", at, err)
					}
				}
			})
		}
	})
	// What a caller's callback hides is not kept for ever, and ends with a group error.
	t.Run("partitions taken unseen", func(t *testing.T) {
		own := func(context.Context, *kgo.Client, map[string][]int32) {}
		for name, opt := range map[string]kgo.Opt{"revoked": kgo.OnPartitionsRevoked(own), "lost": kgo.OnPartitionsLost(own)} {
			w := selected(t, streamConfig([]string{"127.0.0.1:1"}, "t", "g", opt)) // it never joins
			for p := range int32(100) {
				w.onAssigned(t.Context(), w.cl, tpMap([]int32{p}))
			}
			if n := len(w.unfetched); n != 1 {
				t.Errorf("%s: %d entries kept, want 1", name, n)
			}
			w.onAssigned(t.Context(), w.cl, nil)
			open := w.worked.n
			selectHook{w}.OnGroupManageError(kerr.GroupAuthorizationFailed)
			w.onAssigned(t.Context(), w.cl, nil)
			if after := w.worked.n; open != 0 || after != 1 {
				t.Errorf("%s: %d sessions counted before the group error and %d after it, want 0 and 1", name, open, after)
			}
		}
	})
	t.Run("old entries go", func(t *testing.T) { // a regex that keeps matching new topics
		w, start := newWorker(Config{Logger: quietLogger()}, nil), time.Now()
		for i := range 1000 {
			if err := w.pollStop(start.Add(time.Duration(i)*time.Second), 1, errOn("t", int32(i), acl)); err != nil {
				t.Fatal(err)
			}
		}
		if n, most := len(w.faults), int(pollGrace/time.Second)+1; n > most {
			t.Errorf("%d entries kept, want at most %d", n, most)
		}
	})
}

// hasErr reports whether f carries the error of cause.
func hasErr(f, cause kgo.Fetches) bool {
	for _, fe := range f.Errors() {
		if errors.Is(fe.Err, cause.Errors()[0].Err) {
			return true
		}
	}
	return false
}

// stopsAt feeds up to n polls to a worker and checks which one stops it.
func stopsAt(t *testing.T, want time.Duration, names []string, n int, poll func(w *worker, i int, start time.Time) (time.Duration, error)) {
	t.Helper()
	w, start := newWorker(Config{Logger: quietLogger(), Group: "g"}, nil), time.Now()
	for i := range n {
		at, err := poll(w, i, start)
		if err == nil {
			continue
		}
		if at != want {
			t.Errorf("the poll at %s stopped Run with %v, want the one at %s", at, err, want)
		}
		for _, name := range names {
			if strings.Count(err.Error(), name) != 1 {
				t.Errorf("the error %q does not name %q once", err, name)
			}
		}
		return
	}
	if want != 0 {
		t.Errorf("no poll stopped Run, want the one at %s", want)
	}
}

// The hook gets what the Warn logs, before Run returns, and cannot break Run.
func TestOnPollError(t *testing.T) {
	t.Parallel()
	for _, m := range pollModes {
		for _, how := range []string{"returns", "panics", "goexits"} {
			t.Run(m.name+"/"+how, func(t *testing.T) {
				t.Parallel()
				var log syncBuf
				var mu sync.Mutex
				var got []PollErrorEvent
				cfg := streamConfig(secured(t, true, false).ListenAddrs(), "x", "g", eager(plainAuth("u", "right"))...)
				m.set(&cfg)
				logTo(&log)(&cfg)
				cfg.Progress = &Progress{}
				if cfg.Ordering == ByPartition && cfg.PartitionWindow == 0 {
					cfg.Progress = nil // refused there
				}
				cfg.Hooks.OnPollError = func(e PollErrorEvent) {
					mu.Lock()
					got = append(got, e)
					mu.Unlock()
					if cfg.Progress != nil {
						cfg.Progress.Snapshot() // must not deadlock
					}
					switch how {
					case "panics":
						panic("boom")
					case "goexits":
						runtime.Goexit()
					}
				}
				alone, err := endsAlone(t, cfg, 15*time.Second)
				mu.Lock()
				defer mu.Unlock()
				if lines := len(log.lines("fetch error")); len(got) == 0 || len(got) != lines {
					t.Errorf("%d events for %d fetch error lines", len(got), lines)
				}
				if !alone {
					t.Fatalf("Run went on until the cancel: %v", err)
				}
				if how == "goexits" {
					if err == nil || !strings.Contains(err.Error(), "hook OnPollError did not return (runtime.Goexit)") || len(got) != 1 {
						t.Errorf("Run = %v after %d events, want the hook's Goexit after 1", err, len(got))
					}
					return
				}
				for _, e := range got {
					if e.Topic != "x" || e.Partition != 0 && e.Partition != -1 || !errors.Is(e.Err, kerr.TopicAuthorizationFailed) {
						t.Errorf("event %+v, want topic x's authorization error", e)
					}
				}
				if !errors.Is(err, kerr.TopicAuthorizationFailed) {
					t.Errorf("Run = %v, want the authorization error", err)
				}
				if n := len(log.lines("hook panic", "OnPollError")); how == "panics" && n != len(got) {
					t.Errorf("%d panics logged for %d events", n, len(got))
				}
			})
		}
	}
}

// An error of the client or the group has no partition.
func TestOnPollErrorOfTheClient(t *testing.T) {
	var got []PollErrorEvent
	w := engine(t, nil, func(c *Config) { c.Hooks.OnPollError = func(e PollErrorEvent) { got = append(got, e) } })
	w.admit(errOn("", 0, &kgo.ErrGroupSession{Err: kerr.GroupAuthorizationFailed}))
	w.firePollErrors()
	w.firePollErrors() // each fires once
	if len(got) != 1 || got[0].Topic != "" || got[0].Partition != -1 || !errors.Is(got[0].Err, kerr.GroupAuthorizationFailed) {
		t.Errorf("events %+v, want one with no topic and partition -1", got)
	}
}

// On the batch paths a poll can bring one partition's records and another's error
// that stops Run: the records are handled first, and neither a cancel nor their own
// failure hides the error.
func TestPollStopJoinsTheBatch(t *testing.T) {
	for _, m := range pollModes[2:] {
		for _, how := range []string{"settles", "cancelled", "handler fails", "commit fails"} {
			t.Run(m.name+"/"+how, func(t *testing.T) {
				t.Parallel()
				c, b, topic := faults(t, 2)
				group := testenv.Group(t)
				testenv.Produce(t, b, big(topic, 1))
				testenv.Produce(t, b, records(topic, 1)...)
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				cfg := streamConfig(b, topic, group, eager(kgo.MaxDecompressBatchBytes(64<<10), kgo.DisableFetchSessions())...)
				m.set(&cfg)
				cfg.MaxAttempts = 1
				// One fetch returns both: kgo can send one before it has both partitions.
				c.ControlKey(int16(kmsg.Fetch), func(r kmsg.Request) (kmsg.Response, error, bool) {
					c.KeepControl()
					if ts := r.(*kmsg.FetchRequest).Topics; len(ts) == 1 && len(ts[0].Partitions) == 2 {
						return nil, nil, false
					}
					return r.ResponseKind(), nil, true
				})
				if how == "commit fails" {
					c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
						return respond(r.(*kmsg.OffsetCommitRequest), map[int32]int16{0: kerr.InvalidCommitOffsetSize.Code, 1: 0}), nil, true
					})
				}
				cfg.Handler = func(context.Context, *kgo.Record) error {
					switch how {
					case "cancelled":
						cancel()
					case "handler fails":
						return errDown
					}
					return nil
				}
				err := Run(ctx, cfg)
				if _, ok := errors.AsType[*kgo.ErrDecompressTooLarge](err); !ok {
					t.Errorf("Run = %v, want the oversized batch in it", err)
				}
				if how == "handler fails" && !errors.Is(err, errDown) || how == "commit fails" && !errors.Is(err, kerr.InvalidCommitOffsetSize) {
					t.Errorf("Run = %v, want the batch's own error too", err)
				}
				want := int64(1)
				if strings.HasSuffix(how, "fails") {
					want = -1
				}
				if at := committedAt(t, b, group, topic, 0); at != want {
					t.Errorf("checkpoint %d, want %d", at, want)
				}
			})
		}
	}
}
