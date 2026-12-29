// TestRandomDLQ fuzzes the confirmed DLQ under the default reset policy:
// poison records, DLQ refusals, late and lost DLQ acks, commit faults with
// lost replies, member networks cut past the session timeout, clean stops. A
// dead letter counts as confirmed only once the client of the member that wrote it
// got the broker's ack: while the answer is held back, or once it is lost, the
// record must stay unsettled. Checks:
//   PASSED   a member's commit passes a record it polled that it neither
//            handled nor had confirmed in the DLQ, unless the broker already
//            holds a checkpoint past it: a refused commit moves none
//   EARLY    OnSettled reports a dead letter that is not confirmed
//   LOST     at the end a good record is unhandled, or a poison record has no
//            copy with the right headers and value in the DLQ log
//   WRONG    a good record in the DLQ
//   STUCK    the healthy final phase does not finish the backlog
//
// OFFSETKEEPER_RANDOM_848=1 runs it on the KIP-848 batch path instead.
//
// It is skipped unless OFFSETKEEPER_RANDOM_N is set, so ordinary test runs
// never see it. A failure prints its seed, its first violation and the whole
// trace; a replay can pass, see TestRandomReset. To run one schedule:
//
//	OFFSETKEEPER_RANDOM_N=1 OFFSETKEEPER_RANDOM_FROM=<seed> go test -race -run 'TestRandomDLQ$' ./offsetkeeper/
//
// The nightly workflow derives its seeds from the run id.

package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

var sdTotal struct {
	runs, starts, records, poison, tries, refused, lostAcks, commits, commitFaults, cuts, copies, runErr atomic.Int64
	passed, early, lost, wrong, stuck                                                                    atomic.Int64
}

func TestRandomDLQ(t *testing.T) {
	from, _ := strconv.ParseInt(os.Getenv("OFFSETKEEPER_RANDOM_FROM"), 10, 64)
	n, _ := strconv.ParseInt(os.Getenv("OFFSETKEEPER_RANDOM_N"), 10, 64)
	if n == 0 {
		t.Skip("OFFSETKEEPER_RANDOM_N not set")
	}
	oldC, oldD := commitTimeout, dlqTimeout
	t.Cleanup(func() { commitTimeout, dlqTimeout = oldC, oldD })
	commitTimeout, dlqTimeout = time.Second, 700*time.Millisecond
	t.Run("all", func(t *testing.T) {
		for seed := from; seed < from+n; seed++ {
			m := staleModes[seed%3]
			t.Run(fmt.Sprintf("%s/%d", m.name, seed), func(t *testing.T) {
				t.Parallel()
				scanDLQ(t, seed, m.name == "by-partition-batch", m.set)
			})
		}
	})
	s := &sdTotal
	t.Logf("RESULT seeds %d, member starts %d, records %d (%d poison), DLQ produces %d (%d refused, %d acks lost), DLQ copies %d, commits %d (%d faulted), cuts %d, Run errors %d: PASSED %d EARLY %d LOST %d WRONG %d STUCK %d",
		s.runs.Load(), s.starts.Load(), s.records.Load(), s.poison.Load(), s.tries.Load(), s.refused.Load(), s.lostAcks.Load(), s.copies.Load(), s.commits.Load(), s.commitFaults.Load(), s.cuts.Load(), s.runErr.Load(),
		s.passed.Load(), s.early.Load(), s.lost.Load(), s.wrong.Load(), s.stuck.Load())
}

// sdAcked sees each dead letter the member's client was told is written, before
// Run is.
type sdAcked func(sfKey)

func (f sdAcked) OnProduceRecordUnbuffered(r *kgo.Record, err error) {
	if k, ok := sdSource(r.Headers); ok && err == nil {
		f(k)
	}
}

// sdRand makes one handler call's choices from the seed, the member, the record
// and the try alone.
func sdRand(seed int64, member int, k sfKey, try int) *rand.Rand {
	h := fnv.New64a()
	fmt.Fprint(h, seed, member, k, try)
	return rand.New(rand.NewSource(int64(h.Sum64())))
}

func sdSource(hs []kgo.RecordHeader) (k sfKey, ok bool) {
	var p, o int64
	e1, e2 := errors.New("none"), errors.New("none")
	for _, h := range hs {
		switch h.Key {
		case "offsetkeeper.source.partition":
			p, e1 = strconv.ParseInt(string(h.Value), 10, 32)
		case "offsetkeeper.source.offset":
			o, e2 = strconv.ParseInt(string(h.Value), 10, 64)
		}
	}
	return sfKey{int32(p), o}, e1 == nil && e2 == nil
}

func sdDecode(req *kmsg.ProduceRequest) (ks []sfKey, err error) {
	for _, rt := range req.Topics {
		for _, rp := range rt.Partitions {
			var b kmsg.RecordBatch
			if err := b.ReadFrom(rp.Records); err != nil {
				return nil, err
			}
			in := b.Records
			for range b.NumRecords {
				l, n := kbin.Varint(in)
				var r kmsg.Record
				if err := r.ReadFrom(in[:n+int(l)]); err != nil {
					return nil, err
				}
				in = in[n+int(l):]
				var hs []kgo.RecordHeader
				for _, h := range r.Headers {
					hs = append(hs, kgo.RecordHeader{Key: h.Key, Value: h.Value})
				}
				k, ok := sdSource(hs)
				if !ok {
					return nil, fmt.Errorf("no source headers in %v", r.Headers)
				}
				ks = append(ks, k)
			}
		}
	}
	return ks, nil
}

// sd848: OFFSETKEEPER_RANDOM_848=1 runs the KIP-848 batch path; members are
// told apart by rack.
var sd848 = os.Getenv("OFFSETKEEPER_RANDOM_848") == "1"

func scanDLQ(t *testing.T, seed int64, batch bool, set func(*Config)) {
	batch = batch || sd848
	sdTotal.runs.Add(1)
	rng := rand.New(rand.NewSource(seed))
	const parts = 3
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.BrokerConfigs(map[string]string{"group.min.session.timeout.ms": "500", "group.consumer.session.timeout.ms": "700", "group.consumer.heartbeat.interval.ms": "100"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	brokers := c.ListenAddrs()
	topic, dlq, group := testenv.Topic(t, brokers, parts), testenv.Topic(t, brokers, 2), testenv.Group(t)
	type member struct {
		id   int
		stop func() error
		link *sfLink
		over *atomic.Bool
	}
	log := newTrace(t, seed)
	mu, note, noteL := &log.mu, log.note, log.noteL
	var (
		values  = map[sfKey]string{}
		poison  = map[sfKey]bool{}
		openBy  = map[int]map[sfKey]bool{} // polled and neither handled nor confirmed by the member, nor below the checkpoint
		ackedBy = map[int]map[sfKey]bool{} // dead letters the member's client was told are written
		closed  = map[sfKey]bool{}         // handled or confirmed by any member
		links   []*sfLink
		racks   = map[string]int{} // KIP-848 member id to member
		chaos   atomic.Bool
		dlqOff  atomic.Bool
		frng    = rand.New(rand.NewSource(seed + 1)) // control functions only: one draws at a time
	)
	chaos.Store(true)
	// passed drops the records below the broker's own checkpoint: whoever owns the
	// partition next starts above them. Not called with mu held, see TestRandomReset.
	passed := func() {
		info := c.GroupInfo(group)
		if info == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, open := range openBy {
			maps.DeleteFunc(open, func(k sfKey, _ bool) bool {
				at, ok := info.Commits[topic][k.p]
				return ok && k.o < at.Offset
			})
		}
	}
	flap := func() { // every member's connections die: a reply still to be written is lost
		mu.Lock()
		ls := slices.Clone(links)
		mu.Unlock()
		for _, l := range ls {
			l.mu.Lock()
			for _, c := range l.conns {
				_ = c.Close()
			}
			l.conns = nil
			l.mu.Unlock()
		}
	}
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.OffsetCommitRequest)
		who := -1
		if sd848 {
			mu.Lock()
			if v, ok := racks[req.MemberID]; ok {
				who = v
			}
			mu.Unlock()
		} else if id, _, ok := strings.Cut(strings.TrimPrefix(req.MemberID, "m"), "-"); ok {
			if v, err := strconv.Atoi(id); err == nil {
				who = v
			}
		}
		passed()
		mu.Lock()
		sdTotal.commits.Add(1)
		for _, rt := range req.Topics {
			for _, p := range rt.Partitions {
				noteL("run%d commit p%d -> %d (gen %d)", who, p.Partition, p.Offset, req.Generation)
				for k := range openBy[who] {
					if k.p == p.Partition && k.o < p.Offset {
						log.badL(&sdTotal.passed, "PASSED p%d: run%d commits %d over its open %d (poison %v)", p.Partition, who, p.Offset, k.o, poison[k])
					}
				}
			}
		}
		if who < 0 {
			log.badL(&sdTotal.passed, "PASSED? commit from an unknown member %q", req.MemberID)
		}
		mu.Unlock()
		if !chaos.Load() {
			return nil, nil, false
		}
		codes := map[int32]int16{}
		all := func(code int16) {
			for _, tp := range req.Topics {
				for _, p := range tp.Partitions {
					codes[p.Partition] = code
				}
			}
		}
		n := frng.Intn(100)
		if n < 36 {
			sdTotal.commitFaults.Add(1)
		}
		switch {
		case n < 7:
			all(kerr.RequestTimedOut.Code)
			return respond(req, codes), nil, true
		case n < 12:
			all(kerr.CoordinatorLoadInProgress.Code)
			return respond(req, codes), nil, true
		case n < 24:
			d := time.Duration(frng.Intn(500)) * time.Millisecond
			c.SleepControl(func() { time.Sleep(d) })
			passed() // this commit can move the checkpoint back below one applied meanwhile
		case n < 27:
			return nil, errors.New("cut"), true
		case n < 36: // applied, the reply is lost
			flap()
		}
		return nil, nil, false
	})
	c.ControlKey(int16(kmsg.ConsumerGroupHeartbeat), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if req := r.(*kmsg.ConsumerGroupHeartbeatRequest); req.RackID != nil && req.MemberID != "" {
			if v, err := strconv.Atoi(strings.TrimPrefix(*req.RackID, "m")); err == nil {
				mu.Lock()
				racks[req.MemberID] = v
				mu.Unlock()
			}
		}
		return nil, nil, false
	})
	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.ProduceRequest)
		if req.Acks == 1 { // the source producer
			return nil, nil, false
		}
		sdTotal.tries.Add(1)
		ks, err := sdDecode(req)
		if err != nil {
			t.Errorf("decode a DLQ produce: %v", err)
			return nil, nil, false
		}
		lose := false
		if chaos.Load() {
			n := frng.Intn(100)
			switch {
			case dlqOff.Load() || n < 12:
				sdTotal.refused.Add(1)
				note("DLQ refuses %v", ks)
				return dlqDown(req), nil, true
			case n < 24:
				d := time.Duration(frng.Intn(1000)) * time.Millisecond
				c.SleepControl(func() { time.Sleep(d) })
			case n < 28:
				sdTotal.refused.Add(1)
				note("DLQ connection dies before %v", ks)
				return nil, errors.New("cut"), true
			case n < 48:
				lose = true
			}
		}
		note("DLQ stores %v (ack lost %v)", ks, lose)
		if lose {
			sdTotal.lostAcks.Add(1)
			flap()
		}
		return nil, nil, false
	})
	base := streamConfig(brokers, topic, group, kgo.HeartbeatInterval(100*time.Millisecond), kgo.SessionTimeout(700*time.Millisecond),
		kgo.RetryBackoffFn(func(int) time.Duration { return 30 * time.Millisecond }), kgo.FetchMaxWait(50*time.Millisecond))
	set(&base)
	base.DLQTopic, base.MaxAttempts, base.Backoff = dlq, 1+rng.Intn(2), 5*time.Millisecond
	if !batch {
		base.DrainTimeout = 400 * time.Millisecond
		base.HoldDLQ = rng.Intn(2) == 0
		if rng.Intn(3) > 0 {
			base.PartitionWindow = 1 + rng.Intn(12)
		}
	}
	if sd848 {
		base.PartitionWindow = 0
		base.ClientOpts = append(base.ClientOpts, kgo.ServerSideBalancer())
	}
	id := 0
	var runs []member
	launch := func() {
		id++
		me := id
		sdTotal.starts.Add(1)
		cfg := base
		ctx, cancel := context.WithCancel(context.Background())
		link, over := new(sfLink), new(atomic.Bool)
		mu.Lock()
		links = append(links, link)
		openBy[me], ackedBy[me] = map[sfKey]bool{}, map[sfKey]bool{}
		mu.Unlock()
		done, tries := map[sfKey]bool{}, map[sfKey]int{} // this member's handled records and calls
		cfg.Hooks.OnSettled = func(e SettleEvent) {
			mu.Lock()
			defer mu.Unlock()
			if k := (sfKey{e.Partition, e.Offset}); e.DeadLettered && !ackedBy[me][k] {
				log.badL(&sdTotal.early, "EARLY: run%d reports p%d/%d dead-lettered with no ack", me, k.p, k.o)
			}
		}
		// The compression option is this member's own: kgo.NewClient writes to the
		// slice in it, so clients created at once must not share one.
		cfg.ClientOpts = append(slices.Clone(base.ClientOpts), kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.WithHooks(sdAcked(func(k sfKey) {
			mu.Lock()
			defer mu.Unlock()
			ackedBy[me][k], closed[k] = true, true
			delete(openBy[me], k)
		})), kgo.ClientID(fmt.Sprintf("m%d", me)), kgo.Rack(fmt.Sprintf("m%d", me)), kgo.Dialer(link.dial), kgo.WithHooks(sfPolled(func(r *kgo.Record) {
			mu.Lock()
			defer mu.Unlock()
			if k := (sfKey{r.Partition, r.Offset}); ctx.Err() == nil && !done[k] && !ackedBy[me][k] {
				openBy[me][k] = true
			}
		})))
		cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
			k := sfKey{r.Partition, r.Offset}
			mu.Lock()
			tries[k]++
			h := sdRand(seed, me, k, tries[k])
			mu.Unlock()
			if chaos.Load() {
				d := time.Duration(0)
				switch v := h.Intn(20); {
				case v < 12:
				case v < 18:
					d = time.Duration(h.Intn(30)) * time.Millisecond
				default:
					d = time.Duration(100+h.Intn(500)) * time.Millisecond
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(d):
				}
				if !batch && h.Intn(8) == 0 {
					return Unavailable(errDown)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if poison[k] {
				if k.o%2 == 0 {
					return Permanent(errors.New("poison"))
				}
				return errors.New("poison")
			}
			done[k], closed[k] = true, true
			delete(openBy[me], k)
			return nil
		}
		ended := make(chan error, 1)
		go func() {
			err := Run(ctx, cfg)
			note("run%d ended: %v", me, err)
			over.Store(true)
			if err != nil {
				sdTotal.runErr.Add(1)
			}
			ended <- err
		}()
		t.Cleanup(cancel)
		runs = append(runs, member{me, sync.OnceValue(func() error { cancel(); return <-ended }), link, over})
		note("run%d starts (hold %v, window %d, attempts %d)", me, cfg.HoldDLQ, cfg.PartitionWindow, cfg.MaxAttempts)
	}
	halt := func(i int) {
		r := runs[i]
		r.link.set(false)
		runs = slices.Delete(runs, i, i+1)
		note("run%d stopping", r.id)
		_ = r.stop()
	}
	reap := func() { runs = slices.DeleteFunc(runs, func(m member) bool { return m.over.Load() }) }
	src, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	bg, stopBg := context.WithTimeout(context.Background(), 70*time.Second)
	defer stopBg()
	next := map[int32]int64{}
	produce := func(p int32, n int) {
		rs := make([]*kgo.Record, n)
		mu.Lock() // set before the produce, one producer: the offsets are known
		for i := range rs {
			k := sfKey{p, next[p]}
			next[p]++
			values[k] = fmt.Sprintf("v%d/%d", p, k.o)
			poison[k] = rng.Intn(3) == 0
			sdTotal.records.Add(1)
			if poison[k] {
				sdTotal.poison.Add(1)
			}
			rs[i] = &kgo.Record{Topic: topic, Partition: p, Key: fmt.Appendf(nil, "k%d", rng.Intn(4)), Value: []byte(values[k])}
		}
		mu.Unlock()
		if err := src.ProduceSync(bg, rs...).FirstErr(); err != nil {
			t.Errorf("produce: %v", err)
		}
	}
	for p := range int32(parts) {
		produce(p, 3)
	}
	launch()
	for range 45 {
		time.Sleep(time.Duration(5+rng.Intn(150)) * time.Millisecond)
		reap()
		if len(runs) > 0 && rng.Intn(5) == 0 {
			r := runs[rng.Intn(len(runs))]
			r.link.mu.Lock()
			down := !r.link.down
			r.link.mu.Unlock()
			r.link.set(down)
			note("run%d network down=%v", r.id, down)
			sdTotal.cuts.Add(1)
			continue
		}
		switch k := rng.Intn(100); {
		case k < 22:
			if len(runs) < 2 {
				launch()
			}
		case k < 30:
			if len(runs) > 0 {
				halt(rng.Intn(len(runs)))
			}
		case k < 42:
			dlqOff.Store(!dlqOff.Load())
			note("DLQ down=%v", dlqOff.Load())
		default:
			produce(int32(rng.Intn(parts)), 1+rng.Intn(6))
		}
	}
	reap()
	for len(runs) > 0 {
		halt(0)
	}
	chaos.Store(false)
	dlqOff.Store(false)
	launch()
	for end := time.Now().Add(25 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		mu.Lock()
		open := 0
		for k := range values {
			if !closed[k] {
				open++
			}
		}
		mu.Unlock()
		if open == 0 {
			break
		}
		if time.Now().After(end) || runs[0].over.Load() {
			mu.Lock()
			log.badL(&sdTotal.stuck, "STUCK: %d records open, final Run over %v", open, runs[0].over.Load())
			mu.Unlock()
			break
		}
	}
	halt(0)
	// The DLQ log itself, not the wire view.
	dc, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlq), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer dc.Close()
	inLog := map[sfKey]int{}
	for quiet := 0; quiet < 3; {
		ctx, cancel := context.WithTimeout(bg, 200*time.Millisecond)
		fs := dc.PollFetches(ctx)
		cancel()
		if fs.NumRecords() == 0 {
			quiet++
			continue
		}
		quiet = 0
		fs.EachRecord(func(r *kgo.Record) {
			sdTotal.copies.Add(1)
			srcTopic := ""
			for _, h := range r.Headers {
				if h.Key == "offsetkeeper.source.topic" {
					srcTopic = string(h.Value)
				}
			}
			k, ok := sdSource(r.Headers)
			mu.Lock()
			defer mu.Unlock()
			if !ok || srcTopic != topic || values[k] != string(r.Value) {
				log.badL(&sdTotal.wrong, "WRONG copy: %v %q value %q", k, srcTopic, r.Value)
				return
			}
			if !poison[k] {
				log.badL(&sdTotal.wrong, "WRONG: the good record %v is in the DLQ", k)
			}
			inLog[k]++
		})
	}
	mu.Lock()
	defer mu.Unlock()
	for k := range values {
		if poison[k] && inLog[k] == 0 || !closed[k] {
			log.badL(&sdTotal.lost, "LOST: %v poison %v", k, poison[k])
		}
	}
}
