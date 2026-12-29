package offsetkeeper

import (
	"context"
	"errors"
	"math"
	"net"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// rejected runs cfg, whose source topic holds a record, and returns Run's error.
// A Run that starts all the same is cancelled at its first handler call, or
// after 10s.
func rejected(t *testing.T, cfg Config) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var handled atomic.Bool
	cfg.MaxAttempts = 1
	cfg.Handler = func(context.Context, *kgo.Record) error {
		handled.Store(true)
		cancel()
		return errDown
	}
	err := Run(ctx, cfg)
	if handled.Load() {
		t.Error("a handler ran; want the rejection before any poll")
	}
	return err
}

func exactly(topic string) string { return "^" + regexp.QuoteMeta(topic) + "$" }

// A Run that would consume its own dead letters never polls: a record that
// always fails would be dead-lettered, consumed and dead-lettered without end.
func TestDLQSubscriptionRejected(t *testing.T) {
	brokers := testenv.Brokers(t)
	src, dlq := testenv.Topic(t, brokers, 1), testenv.Topic(t, brokers, 1)
	testenv.Produce(t, brokers, records(src, 1)...)
	s, d := exactly(src), exactly(dlq)
	const loops = "would consume the dead-letter topic"
	for name, tc := range map[string]struct {
		topics []string
		opts   []kgo.Opt
		want   string
	}{
		"one pattern":       {[]string{s + "|" + d}, []kgo.Opt{kgo.ConsumeRegex()}, loops},
		"second pattern":    {[]string{s, d}, []kgo.Opt{kgo.ConsumeRegex()}, loops},
		"part of the name":  {[]string{s, regexp.QuoteMeta(dlq[3 : len(dlq)-1])}, []kgo.Opt{kgo.ConsumeRegex()}, loops},
		"another exclude":   {[]string{s, d}, []kgo.Opt{kgo.ConsumeRegex(), kgo.ConsumeExcludeTopics("^other$")}, loops},
		"broker-side regex": {[]string{s, d}, []kgo.Opt{kgo.ConsumeRegex(), kgo.ServerSideBalancer()}, loops},
		// Every produce goes to the source topic, the dead letters included.
		"redirected produce": {[]string{src}, []kgo.Opt{kgo.DefaultProduceTopic(src), kgo.DefaultProduceTopicAlways()}, loops},
		// kgo refuses these beside a group; should it stop, Run must check them.
		"direct partitions": {[]string{src}, []kgo.Opt{kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{dlq: {0: kgo.NewOffset()}})}, "create client"},
		"share group":       {[]string{src}, []kgo.Opt{kgo.ShareGroup("s")}, "create client"},
	} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				cfg := streamConfig(brokers, "", testenv.Group(t), tc.opts...)
				m.set(&cfg)
				cfg.Topics, cfg.DLQTopic = tc.topics, dlq
				if err := rejected(t, cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Run = %v, want an error with %q", err, tc.want)
				}
			})
		}
	}
}

// A subscription that leaves the DLQ topic out starts: the dead letter is
// written once and never handled.
func TestDLQSubscriptionAccepted(t *testing.T) {
	brokers := testenv.Brokers(t)
	for name, tc := range map[string]struct {
		regex bool // of source and DLQ topic, else the source topic alone
		opt   func(dlq string) kgo.Opt
	}{
		"excluded":                {true, func(dlq string) kgo.Opt { return kgo.ConsumeExcludeTopics(exactly(dlq)) }},
		"ClientOpts topics":       {false, func(dlq string) kgo.Opt { return kgo.ConsumeTopics(dlq) }}, // Config.Topics replaces them
		"default topic, not used": {false, func(string) kgo.Opt { return kgo.DefaultProduceTopic("unused") }},
	} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				src, dlq := testenv.Topic(t, brokers, 1), testenv.Topic(t, brokers, 1)
				testenv.Produce(t, brokers, records(src, 1)...)
				cfg := streamConfig(brokers, src, testenv.Group(t), tc.opt(dlq))
				m.set(&cfg)
				if tc.regex {
					cfg.Topics = []string{exactly(src), exactly(dlq)}
					cfg.ClientOpts = append(cfg.ClientOpts, kgo.ConsumeRegex())
				}
				cfg.DLQTopic, cfg.MaxAttempts = dlq, 1
				var again atomic.Bool
				cfg.Handler = func(_ context.Context, r *kgo.Record) error {
					if r.Topic == dlq {
						again.Store(true)
					}
					return errDown
				}
				r := launch(t, cfg, nil)
				eventually(t, "the source commit", func() bool { return committedAt(t, brokers, cfg.Group, src, 0) == 1 })
				if _, err := r.stop(t); err != nil {
					t.Errorf("Run = %v", err)
				}
				if n := testenv.End(t, brokers, dlq)[0]; n != 1 || again.Load() {
					t.Errorf("%d dead letters, handled %v; want 1, never handled", n, again.Load())
				}
			})
		}
	}
}

func TestClientOptsRejected(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	testenv.Produce(t, brokers, records(topic, 1)...)
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	for name, tc := range map[string]struct {
		opt  kgo.Opt
		want string // "" starts
	}{
		"transactional id":  {kgo.TransactionalID("tx"), "kgo.TransactionalID"},
		"cancellable ctx":   {kgo.WithContext(parent), "kgo.WithContext"},
		"uncancellable ctx": {kgo.WithContext(context.WithoutCancel(parent)), ""},
	} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				cfg := streamConfig(brokers, topic, testenv.Group(t), tc.opt)
				m.set(&cfg)
				if tc.want != "" {
					if err := rejected(t, cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
						t.Errorf("Run = %v, want an error naming %s", err, tc.want)
					}
					return
				}
				r := launch(t, cfg, nil)
				eventually(t, "the commit", func() bool { return committedAt(t, brokers, cfg.Group, topic, 0) == 1 })
				if _, err := r.stop(t); err != nil {
					t.Errorf("Run = %v", err)
				}
			})
		}
	}
}

// A DLQ topic the broker does not have fails Run at its start, not at the first
// record that needs it.
func TestMissingDLQStopsStart(t *testing.T) {
	brokers := testenv.Brokers(t)
	topic := testenv.Topic(t, brokers, 1)
	testenv.Produce(t, brokers, records(topic, 1)...)
	for name, tc := range map[string]struct {
		dlq  string
		want error
	}{
		"unknown topic": {topic + ".missing", kerr.UnknownTopicOrPartition},
		"invalid name":  {"no such topic!", kerr.InvalidTopicException},
	} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				cfg := streamConfig(brokers, topic, testenv.Group(t))
				m.set(&cfg)
				cfg.DLQTopic = tc.dlq
				if err := rejected(t, cfg); !errors.Is(err, tc.want) || !strings.Contains(err.Error(), "Config.DLQTopic") {
					t.Errorf("Run = %v, want %v naming Config.DLQTopic", err, tc.want)
				}
				if at := committedAt(t, brokers, cfg.Group, topic, 0); at != -1 {
					t.Errorf("committed %d, want nothing", at)
				}
			})
		}
	}
}

// dlqAnswer answers the ask-th metadata request for the DLQ topic; a nil
// response and error leave it to the broker.
type dlqAnswer func(ask int64, req *kmsg.MetadataRequest) (kmsg.Response, error)

// answerDLQ hands answer each metadata request that names topic alone, which
// before any dead letter only the start check sends, and counts them.
func answerDLQ(t *testing.T, c *kfake.Cluster, topic string, answer dlqAnswer) *atomic.Int64 {
	asks := &atomic.Int64{}
	c.ControlKey(int16(kmsg.Metadata), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.MetadataRequest)
		if len(req.Topics) != 1 || req.Topics[0].Topic == nil || *req.Topics[0].Topic != topic {
			return nil, nil, false
		}
		if req.AllowAutoTopicCreation {
			t.Error("the check may create the topic")
		}
		resp, err := answer(asks.Add(1), req)
		return resp, err, resp != nil || err != nil
	})
	return asks
}

func answerCode(e *kerr.Error) dlqAnswer {
	return func(_ int64, req *kmsg.MetadataRequest) (kmsg.Response, error) {
		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		rt := kmsg.NewMetadataResponseTopic()
		rt.Topic, rt.ErrorCode = req.Topics[0].Topic, e.Code
		resp.Topics = append(resp.Topics, rt)
		return resp, nil
	}
}

// answerNever holds every answer until the test ends.
func answerNever(t *testing.T, c *kfake.Cluster) dlqAnswer {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) }) // runs before the cluster's own cleanup
	return func(int64, *kmsg.MetadataRequest) (kmsg.Response, error) {
		c.SleepControl(func() { <-release })
		return nil, nil
	}
}

// Only a definite "no such topic" stops the start. With any other answer, or
// none, Run handles and commits as without the check.
func TestDLQCheckInconclusiveStarts(t *testing.T) {
	unknown := answerCode(kerr.UnknownTopicOrPartition)
	for name, tc := range map[string]struct {
		answer dlqAnswer // nil: never
		opt    kgo.Opt
		asks   int64 // -1: at least one
	}{
		"exists": {func(int64, *kmsg.MetadataRequest) (kmsg.Response, error) { return nil, nil }, nil, 1},
		"known at the last ask": {func(ask int64, req *kmsg.MetadataRequest) (kmsg.Response, error) {
			if ask <= 4 { // kgo.UnknownTopicRetries' default
				return unknown(ask, req)
			}
			return nil, nil
		}, nil, 5},
		"not authorized":     {answerCode(kerr.TopicAuthorizationFailed), nil, 1},
		"connection dropped": {func(int64, *kmsg.MetadataRequest) (kmsg.Response, error) { return nil, errDown }, nil, -1},
		"no answer":          {nil, nil, -1},
		"auto creation":      {unknown, kgo.AllowAutoTopicCreation(), 0},
		"unlimited retries":  {unknown, kgo.UnknownTopicRetries(-1), 0},
		"countless retries":  {unknown, kgo.UnknownTopicRetries(math.MaxInt), -1},
	} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				c, brokers, topic := faults(t, 1)
				dlq := testenv.Topic(t, brokers, 1)
				testenv.Produce(t, brokers, records(topic, 1)...)
				answer := tc.answer
				if answer == nil {
					answer = answerNever(t, c)
				}
				asks := answerDLQ(t, c, dlq, answer)
				cfg := streamConfig(brokers, topic, testenv.Group(t))
				if tc.opt != nil {
					cfg.ClientOpts = append(cfg.ClientOpts, tc.opt)
				}
				m.set(&cfg)
				cfg.DLQTopic = dlq
				r := launch(t, cfg, nil)
				testenv.Eventually(t, 30*time.Second, func() bool {
					return committedAt(t, brokers, cfg.Group, topic, 0) == 1
				}, "the record to be handled and committed")
				if _, err := r.stop(t); err != nil {
					t.Errorf("Run = %v", err)
				}
				if n := asks.Load(); n != tc.asks && (tc.asks >= 0 || n == 0) {
					t.Errorf("%d asks for the DLQ topic, want %d", n, tc.asks)
				}
			})
		}
	}
}

// With auto creation a missing DLQ topic is made by its first dead letter.
func TestMissingDLQAutoCreated(t *testing.T) {
	brokers := kfakeOnly(t, kfake.AllowAutoTopicCreation()).ListenAddrs()
	for _, m := range staleModes {
		t.Run(m.name, func(t *testing.T) {
			topic := testenv.Topic(t, brokers, 1)
			testenv.Produce(t, brokers, records(topic, 1)...)
			cfg := streamConfig(brokers, topic, testenv.Group(t), kgo.AllowAutoTopicCreation())
			m.set(&cfg)
			cfg.DLQTopic, cfg.MaxAttempts = topic+".dlq", 1
			cfg.Handler = func(context.Context, *kgo.Record) error { return errDown }
			r := launch(t, cfg, nil)
			eventually(t, "the source commit", func() bool { return committedAt(t, brokers, cfg.Group, topic, 0) == 1 })
			if _, err := r.stop(t); err != nil {
				t.Errorf("Run = %v", err)
			}
		})
	}
}

// A cancel while the check waits is an ordinary shutdown.
func TestCancelDuringDLQCheck(t *testing.T) {
	for _, name := range []string{"no answer", "between asks", "unreachable broker"} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				c, brokers, topic := faults(t, 1)
				answer := answerCode(kerr.UnknownTopicOrPartition)
				if name == "no answer" {
					answer = answerNever(t, c)
				}
				asks := answerDLQ(t, c, "dlq", answer)
				cfg := streamConfig(brokers, topic, testenv.Group(t))
				m.set(&cfg)
				cfg.DLQTopic = "dlq"
				if name == "unreachable broker" {
					cfg.ClientOpts = append(cfg.ClientOpts, kgo.Dialer(func(ctx context.Context, _, _ string) (net.Conn, error) {
						asks.Add(1)
						<-ctx.Done()
						return nil, ctx.Err()
					}))
				}
				r := launch(t, cfg, nil)
				eventually(t, "the check to be under way", func() bool { return asks.Load() > 0 })
				if took, err := r.stop(t); err != nil || took >= dlqCheckTimeout {
					t.Errorf("Run = %v %s after the cancel, want nil without waiting out the check", err, took)
				}
			})
		}
	}
}

// Under GODEBUG=panicnil=1 a panic(nil) recovers as nil, as if nothing had
// panicked. It is a failed attempt all the same. runtime.Goexit recovers as nil
// too and still stops Run as itself.
func TestHandlerPanicNilCompat(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	func() {
		defer func() {
			if p := recover(); p != nil {
				t.Fatalf("panicnil=1 has no effect: recovered %v", p)
			}
		}()
		panic(nil)
	}()
	brokers := testenv.Brokers(t)
	for name, tc := range map[string]struct {
		exit  func()
		dlq   bool
		calls int32
		want  string // in Run's error; "" is no error and a commit
	}{
		"no dlq": {func() { panic(nil) }, false, 2, "handler panic: <nil>"},
		"dlq":    {func() { panic(nil) }, true, 2, ""},
		"goexit": {runtime.Goexit, true, 1, "runtime.Goexit"},
	} {
		for _, m := range staleModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				topic := testenv.Topic(t, brokers, 1)
				testenv.Produce(t, brokers, records(topic, 1)...)
				cfg := streamConfig(brokers, topic, testenv.Group(t))
				m.set(&cfg)
				cfg.MaxAttempts, cfg.Backoff = 2, time.Millisecond
				if tc.dlq {
					cfg.DLQTopic = testenv.Topic(t, brokers, 1)
				}
				var calls atomic.Int32
				cfg.Handler = func(context.Context, *kgo.Record) error {
					calls.Add(1)
					tc.exit()
					return nil
				}
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cfg.Hooks.OnCommit = func(CommitEvent) { cancel() }
				err := Run(ctx, cfg)
				if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
					t.Errorf("Run = %v, want %q", err, tc.want)
				}
				if n := calls.Load(); n != tc.calls {
					t.Errorf("%d attempts, want %d", n, tc.calls)
				}
				if at := committedAt(t, brokers, cfg.Group, topic, 0); (at == 1) != (tc.want == "") {
					t.Errorf("committed %d with Run error %v", at, err)
				}
				if tc.want == "" && testenv.End(t, brokers, cfg.DLQTopic)[0] != 1 {
					t.Error("no dead letter")
				}
			})
		}
	}
}
