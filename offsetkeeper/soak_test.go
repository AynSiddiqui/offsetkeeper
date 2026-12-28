// This file holds TestSoak, a randomized soak of the whole engine: several
// Run members join, leave and restart while a producer fills the topic and a
// kfake broker faults commits and DLQ produces. An oracle checks, on the wire
// and at every handler start, that no commit passes an unsettled record and no
// record starts below the checkpoint with a predecessor unsettled. An
// unreadable checkpoint at a handler start is itself a failure.
//
// It is skipped unless SOAK_SEED is set, so ordinary test runs never see it.
// To run one scenario, and to replay a failure (the test prints its seed):
//
//	SOAK_SEED=42 SOAK_MODE=stream-key SOAK_FOR=8s go test -race -run TestSoak ./offsetkeeper/
//
// SOAK_MODE is stream-key, stream-part, batch-part or batch-848; the nightly
// workflow derives its seeds from the run id.

package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"strconv"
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

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// ---- oracle ----

type soakPart struct {
	base    int64            // committed when the first handler started; -1 unknown
	keys    map[int64]string // set before the record is produced
	settled map[int64]string // how
	tries   map[int64]int
	comm    int64 // last committed seen on the broker
	sent    int64 // highest commit seen on the wire, pins included; -1 none
}

type soak struct {
	t       *testing.T
	mu      sync.Mutex
	ps      map[int32]*soakPart
	atStart bool
	byKey   bool
	bad     []string
	starts  int
	acked   int
	commits int
	runErrs map[string]int
	adm     *kadm.Client
	group   string
	topic   string
}

func (s *soak) fail(f string, a ...any) { // mu held
	if len(s.bad) < 20 {
		s.bad = append(s.bad, fmt.Sprintf(f, a...))
	}
}

func (s *soak) part(p int32) *soakPart {
	x := s.ps[p]
	if x == nil {
		x = &soakPart{base: -1, keys: map[int64]string{}, settled: map[int64]string{}, tries: map[int64]int{}, comm: -1, sent: -1}
		if s.atStart {
			x.base = 0
		}
		s.ps[p] = x
	}
	return x
}

func (s *soak) committed(p int32) (int64, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := s.adm.FetchOffsets(ctx, s.group)
	if err != nil {
		return 0, false
	}
	o, ok := r.Lookup(s.topic, p)
	if !ok {
		return -1, true
	}
	if o.Err != nil {
		return 0, false
	}
	return o.At, true
}

// start checks one handler start against the broker's checkpoint.
func (s *soak) start(r *kgo.Record, who string) int {
	s.mu.Lock()
	before := s.part(r.Partition).comm // known before the read began: a later read cannot be older
	s.mu.Unlock()
	at, ok := s.committed(r.Partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.starts++
	x := s.part(r.Partition)
	x.tries[r.Offset]++
	if k, ok := x.keys[r.Offset]; !ok || k != string(r.Key) {
		s.fail("%s: %d/%d has key %q, produced with %q", who, r.Partition, r.Offset, r.Key, k)
	}
	// Independent of the read below: a pin or commit sent before any baseline was
	// known must not pass a record delivered afterwards.
	if x.sent > r.Offset && x.settled[r.Offset] == "" {
		s.fail("%s: %d/%d delivered unsettled below a commit sent at %d", who, r.Partition, r.Offset, x.sent)
	}
	if !ok {
		s.fail("%s: cannot read the checkpoint at the start of %d/%d", who, r.Partition, r.Offset)
	} else {
		if !s.atStart && at < 0 {
			s.fail("%s: handler of %d/%d started with no checkpoint on the broker", who, r.Partition, r.Offset)
		}
		if x.base < 0 && at >= 0 {
			x.base = at
		}
		if at < before {
			s.fail("%s: checkpoint of %d went back %d -> %d", who, r.Partition, before, at)
		}
		x.comm = max(x.comm, at)
		if at > r.Offset && x.settled[r.Offset] == "" {
			s.fail("%s: %d/%d started unsettled below the checkpoint %d", who, r.Partition, r.Offset, at)
		}
	}
	for o := max(x.base, 0); x.base >= 0 && o < r.Offset; o++ {
		if x.settled[o] != "" {
			continue
		}
		if !s.byKey {
			s.fail("%s: ByPartition %d/%d started before %d settled", who, r.Partition, r.Offset, o)
			break
		}
		if x.keys[o] == string(r.Key) {
			s.fail("%s: ByKey %d/%d (key %s) started before %d settled", who, r.Partition, r.Offset, r.Key, o)
			break
		}
	}
	return x.tries[r.Offset]
}

func (s *soak) settle(p int32, o int64, how string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	x := s.part(p)
	if x.settled[o] == "" {
		x.settled[o] = how
	}
}

// commitSent checks a commit request as it reaches the broker.
func (s *soak) commitSent(p int32, at int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commits++
	x := s.part(p)
	x.sent = max(x.sent, at)
	if x.base < 0 {
		return // a pin: start checks it against what is delivered
	}
	for o := x.base; o < at; o++ {
		if x.settled[o] == "" {
			s.fail("commit of %d at %d passes unsettled %d (base %d)", p, at, o, x.base)
			return
		}
	}
}

type ackHook struct{ s *soak }

func (h ackHook) OnProduceRecordUnbuffered(r *kgo.Record, err error) {
	if err != nil {
		return
	}
	var p, o int64 = -1, -1
	var perr, oerr error
	for _, hd := range r.Headers {
		switch hd.Key {
		case "offsetkeeper.source.partition":
			p, perr = strconv.ParseInt(string(hd.Value), 10, 32)
		case "offsetkeeper.source.offset":
			o, oerr = strconv.ParseInt(string(hd.Value), 10, 64)
		}
	}
	h.s.mu.Lock()
	if perr != nil || oerr != nil || p < 0 || o < 0 { // a failed parse reads as 0, a real offset
		h.s.fail("dead letter with bad source headers %v", r.Headers)
		h.s.mu.Unlock()
		return
	}
	h.s.acked++
	h.s.mu.Unlock()
	h.s.settle(int32(p), o, "dlq")
}

func hash(seed uint64, p int32, o int64) uint64 {
	x := seed*0x9E3779B97F4A7C15 ^ uint64(p+1)*0xBF58476D1CE4E5B9 ^ uint64(o+1)*0x94D049BB133111EB
	x ^= x >> 31
	x *= 0xD6E8FEB86659FD93
	x ^= x >> 29
	return x
}

func TestSoak(t *testing.T) {
	seedStr := os.Getenv("SOAK_SEED")
	if seedStr == "" {
		t.Skip("SOAK_SEED")
	}
	seed, err := strconv.ParseUint(seedStr, 10, 64)
	if err != nil {
		t.Fatalf("SOAK_SEED: %v", err)
	}
	rng := rand.New(rand.NewPCG(seed, 7))
	secs := 12 * time.Second
	if v := os.Getenv("SOAK_FOR"); v != "" {
		if secs, err = time.ParseDuration(v); err != nil || secs <= 0 {
			t.Fatalf("SOAK_FOR = %q, want a positive duration: %v", v, err)
		}
	}

	oldCommit, oldDLQ := commitTimeout, dlqTimeout
	// Registered first, so it runs last: after every member has returned.
	t.Cleanup(func() { commitTimeout, dlqTimeout = oldCommit, oldDLQ })
	commitTimeout = time.Duration(500+rng.IntN(1000)) * time.Millisecond
	dlqTimeout = time.Duration(100+rng.IntN(600)) * time.Millisecond

	modes := []string{"stream-key", "stream-key", "stream-part", "stream-part", "batch-part", "batch-848"}
	mode := modes[rng.IntN(len(modes))]
	if v := os.Getenv("SOAK_MODE"); v != "" {
		if !slices.Contains(modes, v) {
			t.Fatalf("SOAK_MODE = %q, want one of %v", v, modes)
		}
		mode = v
	}
	stream := strings.HasPrefix(mode, "stream")
	starts := []string{"at-start", "start-at-end", "reset-at-end", "relative"}
	startMode := starts[rng.IntN(len(starts))]
	holdOn := stream && rng.IntN(3) > 0
	maxc := []int{0, 1, 2, 4, 8, 16}[rng.IntN(6)]
	window := 3 + rng.IntN(40)
	wbytes := []int{0, 0, 40, 400}[rng.IntN(4)]
	drain := time.Duration(100+rng.IntN(700)) * time.Millisecond
	nParts := int32(1 + rng.IntN(5))
	byKey := mode == "stream-key" || mode == "batch-848" && rng.IntN(2) == 0
	t.Logf("seed %d mode %s start %s hold %v maxc %d window %d bytes %d drain %s parts %d commitTimeout %s dlqTimeout %s bykey %v", seed, mode, startMode, holdOn, maxc, window, wbytes, drain, nParts, commitTimeout, dlqTimeout, byKey)

	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.BrokerConfigs(map[string]string{"group.consumer.heartbeat.interval.ms": "100", "group.min.session.timeout.ms": "1000"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	brokers := c.ListenAddrs()
	topic, dlq, group := testenv.Topic(t, brokers, nParts), testenv.Topic(t, brokers, 1), testenv.Group(t)
	acl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.DisableClientMetrics())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(acl.Close)
	s := &soak{t: t, ps: map[int32]*soakPart{}, atStart: startMode == "at-start", byKey: byKey, runErrs: map[string]int{}, adm: kadm.NewClient(acl), group: group, topic: topic}

	// ---- faults ----
	var chaos, dlqDownNow atomic.Bool
	chaos.Store(true)
	var frng = rand.New(rand.NewPCG(seed, 11)) // used in the broker loop only
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.OffsetCommitRequest)
		for _, tp := range req.Topics {
			for _, p := range tp.Partitions {
				s.commitSent(p.Partition, p.Offset)
			}
		}
		if !chaos.Load() {
			return nil, nil, false
		}
		n := frng.IntN(100)
		codes := map[int32]int16{}
		set := func(code int16) {
			for _, tp := range req.Topics {
				for _, p := range tp.Partitions {
					if frng.IntN(2) == 0 {
						codes[p.Partition] = code
					} else {
						codes[p.Partition] = kerr.RequestTimedOut.Code
					}
				}
			}
		}
		switch {
		case n < 8:
			set(kerr.RequestTimedOut.Code) // not applied, retriable
			return respond(req, codes), nil, true
		case n < 14:
			set(kerr.CoordinatorLoadInProgress.Code)
			return respond(req, codes), nil, true
		case n < 26:
			d := time.Duration(frng.IntN(400)) * time.Millisecond
			c.SleepControl(func() { time.Sleep(d) })
		case n < 28:
			return nil, errors.New("cut"), true // the connection dies, nothing applied
		}
		return nil, nil, false
	})
	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.ProduceRequest)
		// only offsetkeeper's own client produces to the DLQ; the source producer is marked by acks=1
		if req.Acks == 1 || !chaos.Load() {
			return nil, nil, false
		}
		if dlqDownNow.Load() {
			return dlqDown(req), nil, true
		}
		switch n := frng.IntN(100); {
		case n < 10:
			return dlqDown(req), nil, true
		case n < 20:
			d := time.Duration(frng.IntN(900)) * time.Millisecond
			c.SleepControl(func() { time.Sleep(d) })
		}
		return nil, nil, false
	})

	// ---- handler ----
	handle := func(who string) Handler {
		return func(ctx context.Context, r *kgo.Record) error {
			try := s.start(r, who)
			h := hash(seed, r.Partition, r.Offset)
			n := h % 100
			ok := func() error { s.settle(r.Partition, r.Offset, "ok"); return nil }
			switch {
			case n < 55:
				time.Sleep(time.Duration(h>>8%3) * time.Millisecond)
				return ok()
			case n < 62:
				if try == 1 {
					return errors.New("once")
				}
				return ok()
			case n < 72:
				if n%2 == 0 {
					return Permanent(errors.New("poison"))
				}
				return errors.New("poison")
			case n < 86:
				if try <= int(h>>8%5) {
					return Unavailable(errDown)
				}
				return ok()
			case n < 91:
				if try <= int(1+h>>8%3) {
					return Unavailable(errDown)
				}
				return errors.New("poison after an outage")
			case n < 94:
				time.Sleep(time.Duration(50+h>>8%400) * time.Millisecond) // ignores ctx
				return ok()
			case n < 96:
				if try == 1 {
					panic("soak")
				}
				return ok()
			default:
				select {
				case <-ctx.Done():
					return Unavailable(ctx.Err())
				case <-time.After(time.Duration(h>>8%150) * time.Millisecond):
					return ok()
				}
			}
		}
	}

	// ---- members ----
	var log syncBuf
	cfgFor := func(who string, pr *Progress) Config {
		opts := []kgo.Opt{kgo.HeartbeatInterval(100 * time.Millisecond), kgo.SessionTimeout(6 * time.Second), kgo.RebalanceTimeout(15 * time.Second), kgo.FetchMaxWait(30 * time.Millisecond), kgo.WithHooks(ackHook{s}), kgo.RetryBackoffFn(func(int) time.Duration { return 20 * time.Millisecond }), kgo.DisableClientMetrics()}
		switch startMode {
		case "start-at-end":
			opts = append(opts, kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd()))
		case "reset-at-end":
			opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
		case "relative":
			opts = append(opts, kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd().Relative(-3)))
		}
		if mode == "batch-848" {
			opts = append(opts, kgo.ServerSideBalancer())
		}
		cfg := Config{Brokers: brokers, Topics: []string{topic}, Group: group, Handler: handle(who), DLQTopic: dlq, MaxAttempts: 2, Backoff: time.Millisecond,
			HoldDLQ: holdOn, ClientOpts: opts}
		if stream || byKey { // the ByPartition batch path rejects both
			cfg.MaxConcurrency, cfg.DrainTimeout = maxc, drain
		}
		logTo(&log)(&cfg)
		if byKey {
			cfg.Ordering = ByKey
		} else {
			cfg.Ordering = ByPartition
		}
		if stream {
			cfg.PartitionWindow, cfg.PartitionWindowBytes, cfg.Progress = window, wbytes, pr
		}
		return cfg
	}
	type member struct {
		cancel context.CancelFunc
		done   chan struct{}
	}
	var mm sync.Mutex
	members := map[int]*member{}
	seq := 0
	startOne := func(slot int) {
		mm.Lock()
		defer mm.Unlock()
		if m := members[slot]; m != nil {
			select {
			case <-m.done:
			default:
				return
			}
		}
		seq++
		who := fmt.Sprintf("m%d#%d", slot, seq)
		ctx, cancel := context.WithCancel(context.Background())
		m := &member{cancel: cancel, done: make(chan struct{})}
		members[slot] = m
		pr := &Progress{}
		go func() {
			defer close(m.done)
			stop, snapped := make(chan struct{}), make(chan struct{})
			defer func() { close(stop); <-snapped }()
			go func() {
				defer close(snapped)
				for {
					select {
					case <-stop:
						return
					case <-time.After(3 * time.Millisecond):
						_ = pr.Snapshot()
					}
				}
			}()
			if err := Run(ctx, cfgFor(who, pr)); err != nil {
				kind := classify(err.Error())
				s.mu.Lock()
				s.runErrs[kind]++
				// a streaming Run holds an outage, and HoldDLQ a dead letter: neither may stop it
				if strings.Contains(kind, "UNEXPECTED") || stream && kind == "handler outage" || holdOn && kind == "dead-letter" {
					s.fail("%s: Run = %v", who, err)
				}
				s.mu.Unlock()
			}
		}()
	}
	stopOne := func(slot int) {
		mm.Lock()
		m := members[slot]
		mm.Unlock()
		if m == nil {
			return
		}
		m.cancel()
		select {
		case <-m.done:
		case <-time.After(40 * time.Second):
			buf := make([]byte, 1<<20)
			t.Fatalf("Run did not return after its cancel\n%s", buf[:runtime.Stack(buf, true)])
		}
	}

	// ---- producer ----
	pcl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite(), kgo.DisableClientMetrics())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pcl.Close)
	prodDone := make(chan struct{})
	total := atomic.Int64{}
	next := map[int32]int64{} // one producer at a time, so it knows the offsets
	prodCtx, stopProd := context.WithCancel(context.Background())
	// produce records each key with the oracle before sending, and is bounded.
	produce := func(rs ...*kgo.Record) error {
		s.mu.Lock()
		for _, r := range rs {
			s.part(r.Partition).keys[next[r.Partition]] = string(r.Key)
			next[r.Partition]++
		}
		s.mu.Unlock()
		ctx, cancel := context.WithTimeout(prodCtx, 30*time.Second)
		defer cancel()
		if err := pcl.ProduceSync(ctx, rs...).FirstErr(); err != nil {
			return err
		}
		total.Add(int64(len(rs)))
		return nil
	}
	// On a fatal exit too: stop the producer and every member before the clients
	// close and the timeouts are restored.
	t.Cleanup(func() {
		stopProd()
		<-prodDone
		mm.Lock()
		defer mm.Unlock()
		for _, m := range members {
			m.cancel()
		}
		wait := time.After(40 * time.Second)
		for slot, m := range members {
			select {
			case <-m.done:
			case <-wait:
				t.Errorf("member %d still running at cleanup", slot)
				return
			}
		}
	})
	go func() {
		defer close(prodDone)
		prng := rand.New(rand.NewPCG(seed, 13))
		for end := time.Now().Add(secs); time.Now().Before(end); {
			n := 1 + prng.IntN(6)
			var rs []*kgo.Record
			for range n {
				rs = append(rs, &kgo.Record{Topic: topic, Partition: prng.Int32N(nParts), Key: fmt.Appendf(nil, "k%d", prng.IntN(5)), Value: make([]byte, prng.IntN(60))})
			}
			if err := produce(rs...); err != nil {
				t.Errorf("produce: %v", err)
				return
			}
			time.Sleep(time.Duration(prng.IntN(40)) * time.Millisecond)
		}
	}()

	startOne(0)
	crng := rand.New(rand.NewPCG(seed, 17))
	for more := true; more; {
		select {
		case <-prodDone:
			more = false
		case <-time.After(time.Duration(100+crng.IntN(700)) * time.Millisecond):
			slot := crng.IntN(3)
			switch crng.IntN(5) {
			case 0, 1:
				startOne(slot)
			case 2, 3:
				stopOne(slot)
				if crng.IntN(2) == 0 {
					startOne(slot)
				}
			case 4:
				dlqDownNow.Store(!dlqDownNow.Load())
			}
			// at least one member most of the time: Run may have stopped by itself
			startOne(crng.IntN(3))
		}
	}
	// ---- quiesce ----
	chaos.Store(false)
	dlqDownNow.Store(false)
	endOffsets := testenv.End(t, brokers, topic)
	// Chaos can leave minutes of backlog, so the bound is on time without
	// progress. Commits end at endOffsets, so a stuck partition still fails.
	const stall = 40 * time.Second
	best, deadline := int64(-1), time.Now().Add(stall)
	var tailed time.Time
	for {
		startOne(0) // restarted when it stopped
		// A member that joins at the log end after the last record has nothing to
		// handle, ever. So once it runs, give every partition not yet handled one
		// more known record, and again until a handler starts: only that proves
		// the partition was assigned and fetching when the record arrived.
		if time.Since(tailed) > time.Second {
			var rs []*kgo.Record
			s.mu.Lock()
			for p := range nParts {
				if tailed.IsZero() || len(s.part(p).tries) == 0 {
					rs = append(rs, &kgo.Record{Topic: topic, Partition: p, Key: []byte("tail")})
				}
			}
			s.mu.Unlock()
			if len(rs) > 0 {
				if err := produce(rs...); err != nil {
					t.Fatalf("produce tail: %v", err)
				}
				for _, r := range rs {
					endOffsets[r.Partition] = next[r.Partition]
				}
			}
			tailed = time.Now()
		}
		missing, sum := "", int64(0)
		for p, e := range endOffsets {
			at, _ := s.committed(p) // a failed read is no progress
			sum += max(at, 0)
			if e > 0 && at != e {
				missing += fmt.Sprintf(" %d:%d/%d", p, at, e)
			}
		}
		if sum > best {
			best, deadline = sum, time.Now().Add(stall)
		}
		s.mu.Lock()
		nbad := len(s.bad)
		s.mu.Unlock()
		if missing == "" || nbad > 0 {
			break
		}
		if time.Now().After(deadline) {
			s.mu.Lock()
			s.fail("not drained, no commit for %s:%s", stall, missing)
			s.mu.Unlock()
			buf := make([]byte, 1<<20)
			t.Logf("stacks\n%s", buf[:runtime.Stack(buf, true)])
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range 3 {
		stopOne(i)
	}
	final := map[int32]int64{} // after every shutdown commit
	for p := range endOffsets {
		final[p], _ = s.committed(p) // a failed read leaves 0, which fails below
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	nset, ndlq := 0, 0
	bases := ""
	for p := range nParts {
		bases += fmt.Sprintf(" %d:%d/%d", p, s.part(p).base, endOffsets[p])
	}
	t.Logf("BASES%s", bases)
	for p, e := range endOffsets {
		if e == 0 {
			continue
		}
		x := s.part(p)
		if final[p] != e {
			s.fail("%d committed at %d after shutdown, want %d", p, final[p], e)
		}
		if x.base < 0 {
			s.fail("%d never handled (end %d)", p, e)
			continue
		}
		for o := x.base; o < e; o++ {
			if x.settled[o] == "" {
				s.fail("%d/%d never settled (base %d end %d)", p, o, x.base, e)
			} else {
				nset++
				if x.settled[o] == "dlq" {
					ndlq++
				}
			}
		}
	}
	t.Logf("SUMMARY seed=%d mode=%s start=%s hold=%v maxc=%d produced=%d starts=%d settled=%d dlq=%d acks=%d commits=%d members=%d runErrs=%v holdWarn=%d outage=%d noReply=%d skipWarn=%d", seed, mode, startMode, holdOn, maxc, total.Load(), s.starts, nset, ndlq, s.acked, s.commits, seq, s.runErrs,
		len(log.lines("dead letter held")), len(log.lines("navailable")), len(log.lines("not answered")), len(log.lines(skipWarn)))
	for _, b := range s.bad {
		t.Errorf("VIOLATION %s", b)
	}
}

// classify names the errors chaos makes Run return. It matches the library's own
// prefixes: a stop on a diverged log also says "committed offsets".
func classify(e string) string {
	switch {
	case strings.Contains(e, "offsetkeeper: dead-letter "):
		return "dead-letter"
	case strings.Contains(e, "offsetkeeper: commit: "):
		return "commit"
	case strings.Contains(e, "attempt(s): down"), strings.Contains(e, "attempt(s): context canceled"):
		return "handler outage"
	}
	return "UNEXPECTED " + e
}
