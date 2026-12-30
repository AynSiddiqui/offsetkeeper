package offsetkeeper

import (
	"context"
	"errors"
	"net"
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

// An outage on a revoke's final commit must not stop a streaming Run: a
// transient failure is left to the next owner, the kept partition still
// commits, and OnCommit reports the error (docs/CONTRACT.md guarantee 16).
func TestRevokeCommitOutageKeepsRun(t *testing.T) {
	for _, bp := range []bool{false, true} {
		for _, mode := range []string{"retriable code", "no reply", "dead broker"} {
			t.Run(streamOrder(bp)+"/"+mode, func(t *testing.T) {
				shortCommits(t, 500*time.Millisecond)
				c, brokers, topic := faults(t, 2)
				group := testenv.Group(t)
				var release func()
				switch mode {
				case "retriable code":
					answer(c, 1, kerr.RequestTimedOut.Code)
				case "no reply":
					release = hold(t, c) // the final commit is parked at the broker
				case "dead broker":
					// The connection drops mid-request; the control is popped, so
					// later commits are handled normally.
					c.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
						return nil, errors.New("broker died"), true
					})
				}
				l := consume(t, brokers, topic, group, liveOpts{bp: bp, opts: []kgo.Opt{kgo.RequestRetries(0)}})
				l.assigned(2)
				l.produce(0, "a0")
				l.produce(1, "b0")
				l.settled(0, 1, 1)
				l.settled(1, 1, 1)

				l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
				if err := l.w.failure(); err != nil {
					t.Fatalf("Run failure = %v, want none: an outage must not stop the Run", err)
				}
				if evs := l.commits(); len(evs) != 1 || evs[0].Err == nil {
					t.Fatalf("OnCommit = %+v, want the failed final commit", evs)
				}
				if got := committedAt(t, brokers, group, topic, 0); got != -1 {
					t.Errorf("committed %d past the failed final commit", got)
				}

				if release != nil {
					release() // the parked commit is answered late: it pops nothing
				}
				eventually(t, "the final commit reply to land", func() bool { return l.w.inflight.Load() == 0 })
				eventually(t, "the kept partition to commit", func() bool {
					l.w.commitBackground() // again and again, as Run does: kgo can still pick the dead connection
					return committedAt(t, brokers, group, topic, 1) == 1
				})
			})
		}
	}
}

// A fatal code among a revoke's final commit failures stops Run even when
// another partition's failure is transient: the decision is per cause, not on
// the joined error's first one. It needs the Warn log for the transient cause,
// so it does not pass on the code before the fix; it still guards the per-cause
// decision, because stopped catches any fix that judges the joined error's
// first cause instead of each cause on its own.
func TestRevokeCommitMixedStopsRun(t *testing.T) {
	c, brokers, topic := faults(t, 2)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.RequestRetries(0)}})
	l.assigned(2)
	l.produce(0, "a0")
	l.produce(1, "b0")
	l.settled(0, 1, 1)
	l.settled(1, 1, 1)
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		return respond(r.(*kmsg.OffsetCommitRequest), map[int32]int16{
			0: kerr.RequestTimedOut.Code,          // transient, and first
			1: kerr.TopicAuthorizationFailed.Code, // fatal
		}), nil, true
	})
	l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{topic: {0, 1}})
	stopped(t, l.w, "TOPIC_AUTHORIZATION_FAILED")
	if len(l.buf.lines("level=WARN", "final commit")) == 0 {
		t.Errorf("log %s; want a Warn for the transient cause", l.buf.String())
	}
}

// A final commit that fails transiently while Run is closing lands in
// finalErrs: shutdown still returns it. Passes today; guards the fix.
func TestRevokeCommitOutageWhileClosing(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.RequestRetries(0)}})
	l.assigned(1)
	l.produce(0, "a0")
	l.settled(0, 1, 1)
	answer(c, 1, kerr.RequestTimedOut.Code)
	l.w.beginClose()
	l.w.onRevoked(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
	l.w.mu.Lock()
	errs := append([]error(nil), l.w.finalErrs...)
	l.w.mu.Unlock()
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "REQUEST_TIMED_OUT") {
		t.Errorf("finalErrs = %v, want the failed final commit", errs)
	}
	if err := l.w.failure(); err != nil {
		t.Errorf("failure = %v, want none: a closing Run returns its final errors, it does not fail", err)
	}
}

// parkProduce answers every produce with code while armed.
func parkProduce(c *kfake.Cluster, code int16) (seen *atomic.Int64, lift func()) {
	seen = new(atomic.Int64)
	var on atomic.Bool
	on.Store(true)
	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !on.Load() {
			return nil, nil, false
		}
		seen.Add(1)
		req := r.(*kmsg.ProduceRequest)
		resp := rejectDLQ(req)
		for i := range resp.Topics {
			for j := range resp.Topics[i].Partitions {
				resp.Topics[i].Partitions[j].ErrorCode = code
			}
		}
		return resp, nil, true
	})
	return seen, func() { on.Store(false) }
}

// kgo fails every record buffered for a partition when the first one's ctx ends,
// so losing one partition must not fail the dead letter of another.
func TestLostPartitionDeadLetterKeepsOthers(t *testing.T) {
	for _, bp := range []bool{false, true} {
		t.Run(streamOrder(bp), func(t *testing.T) {
			c, brokers, topic := faults(t, 2)
			dlqTopic := testenv.Topic(t, brokers, 1)
			g := newGated()
			for _, v := range []string{"a0", "b0"} {
				g.then[v] = func() error { return errors.New("poison") }
			}
			// The armed fault's metadata-triggered retry waits out kgo's 5s
			// metadataMinAge default; shorten it, not the failure.
			l := consume(t, brokers, topic, testenv.Group(t), liveOpts{bp: bp, g: g,
				opts: []kgo.Opt{kgo.MetadataMinAge(10 * time.Millisecond)},
				mut:  func(c *Config) { c.DLQTopic = dlqTopic }})
			l.assigned(2)
			l.produce(0, "a0")
			l.produce(1, "b0")
			g.await(t, "a0", "b0")
			seen, lift := parkProduce(c, kerr.NotEnoughReplicas.Code)
			defer lift()
			g.release("a0") // first, so its record heads the DLQ partition's buffer
			eventually(t, "partition 0's dead letter at the broker", func() bool { return seen.Load() > 0 })
			g.release("b0")
			eventually(t, "both buffered", func() bool { return l.w.cl.BufferedProduceRecords() == 2 })
			l.w.onLost(context.Background(), l.w.cl, map[string][]int32{topic: {0}})
			eventually(t, "partition 0's dead letter dropped", func() bool { return l.w.cl.BufferedProduceRecords() < 2 })
			<-time.After(300 * time.Millisecond) // negative window
			if err := l.w.failure(); err != nil {
				t.Fatalf("Run stopped: %v", err)
			}
			lift()
			l.settled(1, 1, 1)
			if n := len(testenv.Records(t, brokers, dlqTopic)); n != 1 {
				t.Errorf("DLQ has %d records, want partition 1's alone", n)
			}
		})
	}
}

// Path C: a dead letter that needs a new connection and gets a first-read EOF
// is produced again: franz-go v1.22.5 retries the EOF itself once the broker
// has answered at least once, confirmed commit or not, so the dead letter
// lands on a retry once the broker recovers and Run does not stop either way.
// A broker that never answered still fails it, as a TLS or SASL
// misconfiguration usually means (TestFirstReadEOFClassification). The p0 dead
// letter lands first so the producer id is loaded and the DLQ connection is
// up; the idle connection is then reaped (kgo.ConnIdleTimeout) and every
// produce-path request kills its connection, so a0's dead letter dials a new
// one and dies on its first read. Without the reap the record would count as
// sent, franz-go would not fail it, and the test would hang in cleanup.
func TestDeadLetterFirstReadEOF(t *testing.T) {
	for _, proven := range []bool{false, true} {
		name := "unproven retries too"
		if proven {
			name = "proven retries"
		}
		t.Run(name, func(t *testing.T) {
			shortCommits(t, 500*time.Millisecond)
			c, brokers, topic := faults(t, 2)
			dlq := testenv.Topic(t, brokers, 1)
			g := newGated()
			poison := func() error { return errors.New("poison") }
			g.then["p0"], g.then["a0"] = poison, poison
			l := consume(t, brokers, topic, testenv.Group(t), liveOpts{g: g,
				opts: []kgo.Opt{kgo.HeartbeatInterval(20 * time.Second), kgo.ConnIdleTimeout(time.Second)},
				mut:  func(cfg *Config) { cfg.DLQTopic = dlq }})
			l.assigned(2)
			l.produce(0, "p0")
			g.await(t, "p0")
			g.release("p0")
			l.settled(0, 1, 1)
			if proven {
				l.w.commitBackground()
				eventually(t, "a proven commit", func() bool { return l.w.proven.Load() })
			}
			l.produce(0, "a0")
			g.await(t, "a0")
			// The idle DLQ connection is reaped: a0's dead letter needs a new one.
			<-time.After(2500 * time.Millisecond)
			var killOn atomic.Bool
			killOn.Store(true)
			for _, k := range []kmsg.Key{kmsg.Produce, kmsg.ApiVersions, kmsg.Metadata, kmsg.InitProducerID, kmsg.Fetch} {
				c.ControlKey(int16(k), func(kmsg.Request) (kmsg.Response, error, bool) {
					c.KeepControl()
					if !killOn.Load() {
						return nil, nil, false
					}
					return nil, errors.New("killed"), true
				})
			}
			<-time.After(700 * time.Millisecond) // the live fetch connection dies first
			g.release("a0")
			// While the broker is unreachable the dead letter is produced again:
			// each attempt dies on the first-read EOF about 2s in and franz-go
			// retries it. It lands once the broker recovers, and Run does not
			// stop. The check before the fault lifts proves it fired: a0's record
			// settles only once its dead letter is acked, so an unsettled a0 five
			// seconds in means only p0's record is in the DLQ. Were the fault not
			// armed, a0's dead letter would land inside this window and settle the
			// record.
			<-time.After(5 * time.Second)
			wantS, wantN := 0, 1 // proven: p0 popped by the proven commit
			if !proven {
				wantS, wantN = 1, 2 // p0 settled but uncommitted: nothing has proven yet
			}
			if s, n := l.state(0); s != wantS || n != wantN {
				killOn.Store(false)
				t.Fatalf("partition 0 holds %d settled of %d records during the outage, want %d of %d: a0 settled, so its dead letter landed and the fault did not fire", s, n, wantS, wantN)
			}
			killOn.Store(false)
			eventually(t, "the dead letter to land after the retry", func() bool {
				return len(testenv.Records(t, brokers, dlq)) == 2
			})
			if err := l.w.failure(); err != nil {
				t.Errorf("Run failure = %v, want none", err)
			}
			if got := l.committed(0); proven {
				if got != 1 {
					t.Errorf("committed %d, want 1: nothing past the dead-lettered record", got)
				}
			} else if got != -1 {
				t.Errorf("committed %d, want none: no commit has succeeded yet", got)
			}
		})
	}
}

// cutDialer answers every dial with "no such host" once cut, and dials for
// real otherwise: a broker name that stops resolving, as a broker restart in
// a container does when the resolver answers NXDOMAIN. cutNow also closes the
// connections it handed out, so the next request must dial: that is when the
// name matters.
type cutDialer struct {
	cut   atomic.Bool
	mu    sync.Mutex
	conns []net.Conn
}

func (d *cutDialer) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if d.cut.Load() {
		return nil, &net.OpError{Op: "dial", Net: network, Err: &net.DNSError{Err: "no such host", Name: addr, IsNotFound: true}}
	}
	c, err := new(net.Dialer).DialContext(ctx, network, addr)
	if err == nil {
		d.mu.Lock()
		d.conns = append(d.conns, c)
		d.mu.Unlock()
	}
	return c, err
}

func (d *cutDialer) cutNow() {
	d.cut.Store(true)
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.conns {
		_ = c.Close() // the connection is cut either way: its Close error is noise
	}
	d.conns = nil
}

// A broker name that stops resolving must not stop a streaming Run that has
// already confirmed a commit (guarantee 17): the commit fails transiently and
// is retried, and the Run resumes when the name resolves again. Before the
// first confirmed commit it stays fatal, as a configuration problem no amount
// of retrying mends.
func TestDNSLossAfterCommitKeepsRun(t *testing.T) {
	for _, proven := range []bool{false, true} {
		name := "no commit yet, stops Run"
		if proven {
			name = "after a commit, Run survives and resumes"
		}
		t.Run(name, func(t *testing.T) {
			shortCommits(t, 500*time.Millisecond)
			_, brokers, topic := faults(t, 1)
			var d cutDialer
			l := consume(t, brokers, topic, testenv.Group(t), liveOpts{opts: []kgo.Opt{kgo.Dialer(d.dial)}})
			l.assigned(1)
			l.produce(0, "a0")
			l.settled(0, 1, 1)
			if proven {
				l.w.commitBackground()
				eventually(t, "a proven commit", func() bool { return l.w.proven.Load() })
			}
			l.produce(0, "b1")
			if proven {
				l.settled(0, 1, 1) // a0 popped by the commit above
			} else {
				l.settled(0, 2, 2)
			}
			// The name goes away only once b1 is fetched and settled: with the
			// connections cut the consumer cannot fetch again until it returns.
			d.cutNow()
			l.w.commitBackground()
			if !proven {
				stopped(t, l.w, "no such host")
				return
			}
			if err := l.w.failure(); err != nil {
				t.Fatalf("Run failure = %v, want none: a broker name that stops resolving must not stop a proven Run", err)
			}
			if warns := l.buf.lines("level=WARN", "commit failed"); len(warns) == 0 {
				t.Errorf("log %s; want the failed commit retried", l.buf.String())
			}
			d.cut.Store(false)
			// The committer, not one call: kgo backs a broker off after failed
			// dials, so the first attempt after the name returns may still fail.
			l.w.wg.Go(l.w.commitLoop)
			eventually(t, "the commit to land once the name resolves again", func() bool { return l.committed(0) == 2 })
			if err := l.w.failure(); err != nil {
				t.Errorf("Run failure = %v, want none", err)
			}
		})
	}
}

// The dead-letter retry is not streaming-only: a batch-path Run (ByPartition,
// no PartitionWindow) whose dead letter is refused once with a transient broker
// code produces it again, it lands, and Run keeps polling and committing.
func TestDeadLetterBatchRetryKeepsRun(t *testing.T) {
	c, brokers, topic := faults(t, 1)
	dlq := testenv.Topic(t, brokers, 1)
	testenv.Produce(t, brokers, keyed(topic, 0, "a0", "b0")...)
	var once atomic.Bool
	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if once.Swap(true) {
			return nil, nil, false // only the first produce is refused
		}
		resp := rejectDLQ(r.(*kmsg.ProduceRequest))
		for i := range resp.Topics {
			for j := range resp.Topics[i].Partitions {
				resp.Topics[i].Partitions[j].ErrorCode = kerr.NotEnoughReplicas.Code
			}
		}
		return resp, nil, true
	})
	cfg := streamConfig(brokers, topic, testenv.Group(t))
	cfg.Ordering, cfg.PartitionWindow, cfg.MaxAttempts = ByPartition, 0, 1
	cfg.DLQTopic = dlq
	cfg.Handler = func(_ context.Context, rec *kgo.Record) error {
		if string(rec.Value) == "a0" {
			return errors.New("poison")
		}
		return nil
	}
	committed := func() int64 { return testenv.Committed(t, brokers, cfg.Group, topic)[0] }
	stop := run(t, cfg)
	eventually(t, "the dead letter to land after the retry", func() bool {
		return len(testenv.Records(t, brokers, dlq)) == 1
	})
	eventually(t, "the batch past the dead-lettered record to commit", func() bool { return committed() == 2 })
	testenv.Produce(t, brokers, keyed(topic, 0, "c0")...)
	eventually(t, "Run to keep polling", func() bool { return committed() == 3 })
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
}

// A reply that repeats a partition: a fatal code wins over a retriable or
// membership code, in either order.
func TestVerdictFatalCodeWinsRepeatedPartition(t *testing.T) {
	for name, codes := range map[string][2]int16{
		"retriable then fatal":  {kerr.RequestTimedOut.Code, kerr.TopicAuthorizationFailed.Code},
		"fatal then retriable":  {kerr.TopicAuthorizationFailed.Code, kerr.RequestTimedOut.Code},
		"membership then fatal": {kerr.IllegalGeneration.Code, kerr.TopicAuthorizationFailed.Code},
	} {
		t.Run(name, func(t *testing.T) {
			c := claim{topicID: noID, ev: CommitEvent{Topic: "t", Partition: 0}}
			r := reply{route: 1, resp: &kmsg.OffsetCommitResponse{Version: 1, Topics: []kmsg.OffsetCommitResponseTopic{{
				Topic: "t", TopicID: noID,
				Partitions: []kmsg.OffsetCommitResponseTopicPartition{
					{Partition: 0, ErrorCode: codes[0]},
					{Partition: 0, ErrorCode: codes[1]},
				},
			}}}}
			if got := verdict(c, r); !errors.Is(got, kerr.TopicAuthorizationFailed) {
				t.Errorf("verdict = %v, want TOPIC_AUTHORIZATION_FAILED", got)
			}
		})
	}
}
