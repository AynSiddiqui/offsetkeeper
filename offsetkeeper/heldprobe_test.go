package offsetkeeper

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// The held-try probes of a ByKey Run share a cap of their own, max(1,
// MaxConcurrency/4) tokens, taken before the handler slot: many held keys with
// slow probes must not take every slot and starve the healthy ones.

// A resumed held try waits for a probe token before its slot, and the wait
// ends with the era: a revoke leaves it without ever starting a handler.
func TestHeldProbeWaitEndsOnRevoke(t *testing.T) {
	var d drains
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	probing, a1In := make(chan struct{}), make(chan struct{})
	var onceProbing, onceA1In sync.Once
	var a0Calls, a1Calls atomic.Int64
	w := engine(t, nil, all(d.hook, short, func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 20*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			if string(r.Key) == "a" {
				if a0Calls.Add(1) == 1 {
					return Unavailable(errDown)
				}
				onceProbing.Do(func() { close(probing) }) // the one probe token is in hand
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
				return Unavailable(errDown)
			}
			if a1Calls.Add(1) == 1 {
				return Unavailable(errDown)
			}
			onceA1In.Do(func() { close(a1In) })
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
			return Unavailable(errDown)
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	eventually(t, "the first held try", func() bool { return a0Calls.Load() >= 1 })
	<-probing // key a's resumed try holds the one probe token
	feed(w, 0, 1, "b1")
	eventually(t, "the second key's first try", func() bool { return a1Calls.Load() == 1 })
	// Key b's resumed try waits for the token key a holds. Without the cap it
	// would take one of the three free slots instead and enter its handler.
	<-time.After(150 * time.Millisecond)
	select {
	case <-a1In:
		t.Error("the second held key entered its handler while the first held the only probe token")
	default:
	}
	from := time.Now()
	ends(t, background(func() { revoke(w, 0) }), "the revoke")
	if took := time.Since(from); took > 2*time.Second {
		t.Errorf("a held probe wait kept the revoke waiting %s", took)
	}
	eventually(t, "the report", func() bool { return len(d.all()) == 1 })
	if n := a1Calls.Load(); n != 1 {
		t.Errorf("%d calls on the waiting key, want 1: a held try started after its era ended", n)
	}
	select {
	case <-a1In:
		t.Error("the token waiter started its handler after the revoke")
	default:
	}
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// A shutdown frees a try waiting for a probe token the same way a revoke does.
func TestHeldProbeWaitEndsOnShutdown(t *testing.T) {
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	probing, bIn := make(chan struct{}), make(chan struct{})
	var onceProbing, onceBIn sync.Once
	var aCalls, bCalls atomic.Int64
	w := engine(t, nil, all(short, func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 20*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			if string(r.Key) == "a" {
				if aCalls.Add(1) == 1 {
					return Unavailable(errDown)
				}
				onceProbing.Do(func() { close(probing) })
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
				return Unavailable(errDown)
			}
			if bCalls.Add(1) == 1 {
				return Unavailable(errDown)
			}
			onceBIn.Do(func() { close(bIn) })
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
			return Unavailable(errDown)
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0")
	eventually(t, "the first held try", func() bool { return aCalls.Load() >= 1 })
	<-probing // key a's resumed try holds the one probe token
	feed(w, 0, 1, "b1")
	eventually(t, "the second key's first try", func() bool { return bCalls.Load() >= 1 })
	<-time.After(150 * time.Millisecond) // key b's resumed try parks on the token
	if err := w.shutdown(); err != nil {
		t.Error(err)
	}
	if n := bCalls.Load(); n != 1 {
		t.Errorf("%d calls on the waiting key, want 1", n)
	}
	select {
	case <-bIn:
		t.Error("the token waiter started its handler at the shutdown")
	default:
	}
}

// Held keys with slow probes must not take every MaxConcurrency slot: a
// healthy key's first try runs while they hold the tokens.
func TestHeldProbesDoNotStarveHealthyKeys(t *testing.T) {
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	probing := make(chan struct{})
	var onceProbing sync.Once
	var healthy atomic.Int64
	var mu sync.Mutex
	seen := map[string]bool{}
	w := engine(t, nil, all(func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 10*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			key := string(r.Key)
			mu.Lock()
			first := !seen[key]
			seen[key] = true
			mu.Unlock()
			if key == "h" {
				healthy.Add(1)
				return nil
			}
			if first {
				return Unavailable(errDown)
			}
			onceProbing.Do(func() { close(probing) })
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
			return Unavailable(errDown)
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0", "b0", "c0", "d0", "e0", "f0") // six keys of their own
	eventually(t, "the held tries announced", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 6
	})
	<-probing
	// Every resumed try is scheduled by now: without the probe cap all four
	// slots would be held by the blocked handlers below.
	<-time.After(150 * time.Millisecond)
	feed(w, 0, 100, "h0")
	eventually(t, "the healthy key", func() bool { return healthy.Load() > 0 })
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// The concurrent held probes never exceed the cap, max(1, 8/4) = 2 tokens,
// and two of them do run together: a cap of always one would park the second
// key on its token forever.
func TestHeldProbeCap(t *testing.T) {
	const cap = 2
	gate := make(chan struct{})
	bothIn := make(chan struct{})
	var onceBoth sync.Once
	var inside, maxInside atomic.Int32
	var mu sync.Mutex
	seen := map[string]bool{}
	w := engine(t, nil, all(func(c *Config) {
		c.MaxConcurrency, c.Backoff = 8, 50*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			key := string(r.Key)
			mu.Lock()
			first := !seen[key]
			seen[key] = true
			mu.Unlock()
			if first {
				return Unavailable(errDown)
			}
			if n := inside.Add(1); n > maxInside.Load() {
				maxInside.Store(n)
			}
			if inside.Load() >= cap {
				onceBoth.Do(func() { close(bothIn) })
			}
			defer inside.Add(-1)
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
			return Unavailable(errDown)
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0", "b0", "c0", "d0", "e0", "f0", "g0", "h0", "i0", "j0") // ten keys
	eventually(t, "the held retries", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 10
	})
	select {
	case <-bothIn:
	case <-time.After(3 * time.Second):
		t.Error("two held probes never ran together: at most one ran at a time")
	}
	<-time.After(200 * time.Millisecond) // a negative window: a third would join them
	close(gate)
	<-time.After(300 * time.Millisecond) // a negative window: more held tries come and go
	if m := maxInside.Load(); m > cap {
		t.Errorf("%d concurrent probes, want at most %d (MaxConcurrency 8)", m, cap)
	}
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// The held-try outage line goes at most once per 10s per partition ownership:
// three held keys keep retrying, but the log holds their three first-try lines
// and exactly one held-try line, not one line per try. When the window elapses
// the next held-try line names how many tries it suppressed.
func TestHeldOutageLogRate(t *testing.T) {
	var buf syncBuf
	var retries atomic.Int64
	w := engine(t, nil, all(logTo(&buf), func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 2*time.Millisecond
		c.Hooks.OnRetry = func(RetryEvent) { retries.Add(1) }
		c.Handler = func(context.Context, *kgo.Record) error { return Unavailable(errDown) }
	}))
	assign(w, 0)
	feed(w, 0, 0, "a0", "b1", "c2") // three keys
	eventually(t, "the held retries", func() bool { return retries.Load() >= 30 })
	<-time.After(100 * time.Millisecond) // let held tries pile up as suppressed
	lines := buf.lines("handler reports an outage")
	// Exactly four: the three first-try lines (one per key, offsets 0, 1, 2)
	// plus one held-try line. Without the cap every one of the retries logged;
	// a mutant that never logs the held line leaves three.
	if len(lines) != 4 {
		t.Fatalf("%d outage lines after %d retries, want exactly 4: %v", len(lines), retries.Load(), lines)
	}
	// The three first-try lines carry the three keys' offsets; the held line
	// repeats one of them, so the offsets are {0,1,2} with one seen twice.
	count := map[int]int{}
	for _, l := range lines {
		count[offsetOf(t, l)]++
	}
	if len(count) != 3 || count[0]+count[1]+count[2] != 4 || count[0] > 2 || count[1] > 2 || count[2] > 2 {
		t.Errorf("outage line offsets %v, want {0,1,2} with one repeated", count)
	}
	// Wind the partition's held-line clock back past the 10s window so the next
	// held try is due, and check that its line names the tries it suppressed.
	p := current(w, 0)
	w.mu.Lock()
	if p != nil {
		p.probeLast = time.Now().Add(-11 * time.Second)
	}
	w.mu.Unlock()
	eventually(t, "the next due held line", func() bool { return len(buf.lines("handler reports an outage")) >= 5 })
	lines = buf.lines("handler reports an outage")
	if len(lines) != 5 {
		t.Fatalf("%d outage lines after the window elapsed, want exactly 5: %v", len(lines), lines)
	}
	if last := lines[4]; !strings.Contains(last, "suppressed=") {
		t.Errorf("the held-try line after the window lacks suppressed=: %s", last)
	}
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// offsetOf reads the offset= attribute of one log line.
func offsetOf(t *testing.T, line string) int {
	t.Helper()
	_, rest, ok := strings.Cut(line, "offset=")
	if !ok {
		t.Fatalf("log line has no offset=: %s", line)
	}
	digits := strings.Builder{}
	for _, r := range rest {
		if r < '0' || r > '9' {
			break
		}
		digits.WriteRune(r)
	}
	n, err := strconv.Atoi(digits.String())
	if err != nil {
		t.Fatalf("log line offset %q is not a number: %s", digits.String(), line)
	}
	return n
}

// MaxConcurrency 1 gains nothing from the cap, but a held key must still
// settle and free the only slot for the healthy key behind it.
func TestHeldProbeMaxConcurrencyOne(t *testing.T) {
	gate, closeGate := make(chan struct{}), sync.Once{}
	t.Cleanup(func() { closeGate.Do(func() { close(gate) }) })
	probing, healthy := make(chan struct{}), make(chan struct{})
	var onceProbing, onceHealthy sync.Once
	var mu sync.Mutex
	seen := map[string]bool{}
	w := engine(t, nil, all(func(c *Config) {
		c.MaxConcurrency, c.Backoff = 1, 10*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			key := string(r.Key)
			mu.Lock()
			first := !seen[key]
			seen[key] = true
			mu.Unlock()
			if key == "h" {
				onceHealthy.Do(func() { close(healthy) })
				return nil
			}
			if first {
				return Unavailable(errDown)
			}
			onceProbing.Do(func() { close(probing) })
			select {
			case <-gate:
				return nil // the outage healed: the held try settles
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}))
	assign(w, 0)
	feed(w, 0, 0, "k0")
	eventually(t, "the held try", func() bool { // bounded: a bare <-probing would hang to the package timeout
		select {
		case <-probing:
			return true
		default:
			return false
		}
	}) // the held try holds the only slot and the only token
	feed(w, 0, 1, "h0")
	closeGate.Do(func() { close(gate) })
	eventually(t, "the healthy key", func() bool {
		select {
		case <-healthy:
			return true
		default:
			return false
		}
	})
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// The held-try line goes at most once per 10s per partition ownership and
// counts the tries it suppressed, kept apart from the dead-letter hold's line:
// both may fire at once, and neither silences the other.
func TestProbeLogRate(t *testing.T) {
	p := &part{}
	now := time.Now()
	if !p.holdLogAt(now) {
		t.Error("holdLogAt(first) = false, want true")
	}
	if ok, n := p.probeLogAt(now); !ok || n != 0 {
		t.Errorf("probeLogAt(first) = %v, %d, want true, 0", ok, n)
	}
	for i := 1; i <= 5; i++ {
		if ok, _ := p.probeLogAt(now.Add(time.Duration(i) * time.Second)); ok {
			t.Errorf("probeLogAt(+%ds) = true, want false within 10s", i)
		}
	}
	if ok, n := p.probeLogAt(now.Add(10 * time.Second)); !ok || n != 5 {
		t.Errorf("probeLogAt(+10s) = %v, %d, want true, 5 suppressed", ok, n)
	}
	if ok, _ := p.probeLogAt(now.Add(11 * time.Second)); ok {
		t.Error("probeLogAt(+11s) = true, want false within 10s")
	}
}

// A held wait is a random duration in [d/2, d] of the doubling, so many held
// keys do not retry in lockstep; a counted retry keeps the exact backoffDelay.
func TestHeldWaitJitter(t *testing.T) {
	const base = 2 * time.Millisecond
	const held = 6
	ended := make(chan struct{})
	calls := 0
	var ds []time.Duration
	n, err := retryNotify(t.Context(), 1, base, ended,
		func(context.Context) error {
			calls++
			if calls <= held {
				return Unavailable(errDown)
			}
			return nil
		},
		func(_ int, _ error, d time.Duration) { ds = append(ds, d) })
	close(ended)
	if err != nil || n != 1 || calls != held+1 || len(ds) != held {
		t.Fatalf("retryNotify = (%d, %v) after %d calls, want (1, nil) after %d", n, err, calls, held+1)
	}
	jittered := false
	for i, d := range ds {
		want := backoffDelay(base, i+1)
		if d < want/2 || d > want {
			t.Errorf("held wait %d = %s, want in [%s, %s]", i+1, d, want/2, want)
		}
		jittered = jittered || d != want
	}
	if !jittered {
		t.Error("every held wait was the exact backoff, want a random one in [d/2, d]")
	}

	// A counted retry, with no era: the exact doubling, as documented.
	calls = 0
	ds = nil
	_, _ = retryNotify(t.Context(), 3, base, nil,
		func(context.Context) error {
			calls++
			if calls < 3 {
				return errDown
			}
			return nil
		},
		func(_ int, _ error, d time.Duration) { ds = append(ds, d) })
	if want := []time.Duration{base, 2 * base}; len(ds) != 2 || ds[0] != want[0] || ds[1] != want[1] {
		t.Errorf("counted backoffs %v, want %v", ds, want)
	}
}

// blockLog blocks on the first outage line that arrives after armed is set,
// as a slow log sink would.
type blockLog struct {
	armed   *atomic.Bool
	entered chan struct{}
	unblock chan struct{}
	once    *sync.Once
}

func (b blockLog) Enabled(context.Context, slog.Level) bool { return true }
func (b blockLog) Handle(_ context.Context, r slog.Record) error {
	if b.armed.Load() && strings.Contains(r.Message, "outage") {
		first := false
		b.once.Do(func() { first = true })
		if first {
			close(b.entered)
			<-b.unblock
		}
	}
	return nil
}
func (b blockLog) WithAttrs([]slog.Attr) slog.Handler { return b }
func (b blockLog) WithGroup(string) slog.Handler      { return b }

// The probe token frees when the probe's era ends, even though the abandoned
// handler ignores the cancel and keeps its slot: a held key of another
// partition recovers and retries while the abandoned one still runs. The cap
// covers live eras only.
func TestAbandonedHeldProbeFreesToken(t *testing.T) {
	gate := make(chan struct{})
	probing := make(chan struct{})
	var aCalls, bCalls, bOK atomic.Int64
	var up atomic.Bool
	w := engine(t, nil, all(short, func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 5*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			switch string(r.Key) {
			case "a":
				if aCalls.Add(1) == 2 {
					close(probing)
					<-gate // ignores the cancel: the probe is abandoned, its slot stays held
				}
				return Unavailable(errDown)
			}
			bCalls.Add(1)
			if up.Load() {
				bOK.Add(1)
				return nil
			}
			return Unavailable(errDown)
		}
	}))
	t.Cleanup(func() { close(gate) }) // the handler ignores the cancel: free it before the engine's drain waits
	assign(w, 0, 1)
	feed(w, 0, 0, "a0")
	<-probing // a's held probe holds the one token of MaxConcurrency 4
	feed(w, 1, 0, "b0")
	eventually(t, "the second partition's first try", func() bool { return bCalls.Load() >= 1 })
	<-time.After(100 * time.Millisecond)                       // b's held retry now waits for the token
	ends(t, background(func() { revoke(w, 0) }), "the revoke") // DrainTimeout 200ms: a is abandoned
	up.Store(true)
	eventually(t, "the recovered held key", func() bool { return bOK.Load() > 0 })
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// The token frees when the handler returns, before the failure log: a log sink
// blocked on one held key's outage line must not keep another partition's
// recovered key from retrying.
func TestHeldProbeTokenFreedBeforeOutageLog(t *testing.T) {
	bl := blockLog{&atomic.Bool{}, make(chan struct{}), make(chan struct{}), &sync.Once{}}
	var aCalls, bCalls, bOK atomic.Int64
	var up atomic.Bool
	w := engine(t, nil, all(func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 5*time.Millisecond
		c.Logger = slog.New(bl)
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			if string(r.Key) == "a" {
				if aCalls.Add(1) == 2 {
					bl.armed.Store(true)
				}
				return Unavailable(errDown)
			}
			bCalls.Add(1)
			if up.Load() {
				bOK.Add(1)
				return nil
			}
			return Unavailable(errDown)
		}
	}))
	t.Cleanup(func() { close(bl.unblock) }) // the sink blocks: free it before the engine's drain waits
	assign(w, 0, 1)
	feed(w, 0, 0, "a0")
	eventually(t, "the held failure log", func() bool { // bounded: a bare <-bl.entered would hang to the package timeout
		select {
		case <-bl.entered:
			return true
		default:
			return false
		}
	}) // a's held failure log blocks while a still holds the one token
	feed(w, 1, 0, "b0")
	eventually(t, "the second partition's first try", func() bool { return bCalls.Load() >= 1 })
	up.Store(true)
	eventually(t, "the recovered held key", func() bool { return bOK.Load() > 0 })
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// slowErr blocks in Unwrap, as a caller's own error type may: the error is
// inspected after the handler returns, and the token must already be free.
type slowErr struct {
	entered, unblock chan struct{}
	once             sync.Once
}

func (e *slowErr) Error() string { return "slow error" }
func (e *slowErr) Unwrap() error {
	e.once.Do(func() { close(e.entered) })
	<-e.unblock
	return nil
}

// The token frees when the handler returns, before the error is inspected: a
// caller's own Is or Unwrap method that blocks must not hold the token while
// another partition's recovered key retries.
func TestHeldProbeTokenFreedBeforeErrorInspection(t *testing.T) {
	se := &slowErr{make(chan struct{}), make(chan struct{}), sync.Once{}}
	var aCalls, bCalls, bOK atomic.Int64
	var up atomic.Bool
	w := engine(t, nil, all(func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 5*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			if string(r.Key) == "a" {
				if aCalls.Add(1) == 2 {
					return se
				}
				return Unavailable(errDown)
			}
			bCalls.Add(1)
			if up.Load() {
				bOK.Add(1)
				return nil
			}
			return Unavailable(errDown)
		}
	}))
	t.Cleanup(func() { close(se.unblock) }) // the caller's Unwrap blocks: free it before the engine's drain waits
	assign(w, 0, 1)
	feed(w, 0, 0, "a0")
	<-se.entered // a's held probe returned; its error is being unwrapped, blocked
	feed(w, 1, 0, "b0")
	eventually(t, "the second partition's first try", func() bool { return bCalls.Load() >= 1 })
	up.Store(true)
	eventually(t, "the recovered held key", func() bool { return bOK.Load() > 0 })
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// A held key waiting for a probe token reads unavailable in Progress, not
// handling: handling means running or waiting for a MaxConcurrency slot, and a
// token wait is neither.
func TestHeldProbeTokenWaitReadsUnavailable(t *testing.T) {
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	probing := make(chan struct{})
	var aCalls atomic.Int64
	prog := &Progress{}
	w := engine(t, nil, all(func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 20*time.Millisecond
		c.Progress = prog
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			if string(r.Key) == "a" && aCalls.Add(1) == 2 {
				close(probing)
				select {
				case <-gate:
				case <-ctx.Done():
				}
			}
			return Unavailable(errDown)
		}
	}))
	_ = prog.claim(w)
	assign(w, 0, 1)
	feed(w, 0, 0, "a0")
	<-probing // a's held probe holds the one token
	feed(w, 1, 0, "b0")
	<-time.After(300 * time.Millisecond) // b's first try failed and its held retry parks on the token
	seen := 0
	for range 50 {
		for _, s := range prog.Snapshot() {
			if s.Partition == 1 {
				seen++
				if s.State != ProgressUnavailable {
					t.Errorf("a held key waiting for a token reads %q, want %q", s.State, ProgressUnavailable)
				}
			}
		}
		<-time.After(10 * time.Millisecond)
	}
	if seen == 0 {
		t.Error("no Progress entry for the held partition")
	}
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// A holder that ignores the cancel keeps the token and its slot, but the
// waiter of a revoked era leaves its token wait at once: the era's end, not
// the holder's return, ends the wait. The long DrainTimeout shows the
// difference: a wait that ignored the era would hold the revoke for it.
func TestHeldProbeWaitEndsWithStubbornHolder(t *testing.T) {
	gate := make(chan struct{})
	probing := make(chan struct{})
	var aCalls, bCalls atomic.Int64
	w := engine(t, nil, all(drainFor(2*time.Second), func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 5*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			if string(r.Key) == "a" {
				if aCalls.Add(1) == 2 {
					close(probing)
					<-gate // ignores the cancel: the probe is abandoned, its slot stays held
				}
				return Unavailable(errDown)
			}
			bCalls.Add(1)
			return Unavailable(errDown)
		}
	}))
	t.Cleanup(func() { close(gate) }) // the handler ignores the cancel: free it before the engine's drain waits
	assign(w, 0, 1)
	feed(w, 0, 0, "a0")
	<-probing // a's held probe holds the one token of MaxConcurrency 4
	feed(w, 1, 0, "b0")
	eventually(t, "the second partition's first try", func() bool { return bCalls.Load() >= 1 })
	<-time.After(100 * time.Millisecond) // b's held retry now parks on the token
	from := time.Now()
	ends(t, background(func() { revoke(w, 1) }), "the revoke") // only b's partition
	if took := time.Since(from); took > time.Second {
		t.Errorf("the token wait of a revoked era held its revoke for %s with a 2s DrainTimeout", took)
	}
	if n := bCalls.Load(); n != 1 {
		t.Errorf("%d calls on the waiting key, want 1: a held try started after its era ended", n)
	}
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// A try that holds the token and waits for a slot gives the token back when
// its era ends, even though the slot never came: the token does not leak.
func TestHeldProbeTokenFreedOnSlotWaitEnd(t *testing.T) {
	gate := make(chan struct{})
	var bCalls, busy atomic.Int64
	w := engine(t, nil, all(short, func(c *Config) {
		c.MaxConcurrency, c.Backoff = 4, 400*time.Millisecond
		c.Handler = func(ctx context.Context, r *kgo.Record) error {
			if string(r.Key) == "b" {
				bCalls.Add(1)
				return Unavailable(errDown)
			}
			busy.Add(1)
			<-gate
			return nil
		}
	}))
	t.Cleanup(func() { close(gate) }) // free the busy handlers before the engine's drain waits
	assign(w, 0, 1)
	feed(w, 1, 0, "b0")
	eventually(t, "the first try", func() bool { return bCalls.Load() >= 1 })
	feed(w, 0, 0, "w0", "x1", "y2", "z3") // four first tries take every slot
	eventually(t, "the token and the four slots", func() bool {
		return busy.Load() == 4 && len(w.probes) == 1 // b's held retry holds the token, waiting for a slot
	})
	ends(t, background(func() { revoke(w, 1) }), "the revoke")
	eventually(t, "the token back", func() bool { return len(w.probes) == 0 })
	if err := w.failure(); err != nil {
		t.Error(err)
	}
}

// The held wait varies across runs: a fixed d/2 wait would repeat the same six
// durations in every run, the random one in [d/2, d] does not.
func TestHeldWaitVariesAcrossRuns(t *testing.T) {
	const base = 2 * time.Millisecond
	const held = 6
	var first []time.Duration
	for range 8 {
		calls := 0
		var ds []time.Duration
		ended := make(chan struct{})
		_, _ = retryNotify(t.Context(), 1, base, ended,
			func(context.Context) error {
				calls++
				if calls <= held {
					return Unavailable(errDown)
				}
				return nil
			},
			func(_ int, _ error, d time.Duration) { ds = append(ds, d) })
		close(ended)
		if len(ds) != held {
			t.Fatalf("got %d held waits, want %d", len(ds), held)
		}
		if first == nil {
			first = ds
			continue
		}
		same := true
		for i := range ds {
			if ds[i] != first[i] {
				same = false
			}
		}
		if !same {
			return // two runs waited differently: the wait is random, not fixed
		}
	}
	t.Error("eight runs waited the same six durations: the held wait is fixed, not random in [d/2, d]")
}

// The held-try outage line and the dead-letter hold's line keep separate
// clocks on one partition: a dead letter held does not silence the held-try
// line, and the held-try line does not silence the hold's.
func TestProbeLogBesideDeadLetterHold(t *testing.T) {
	t.Cleanup(SetDLQTimeout(200 * time.Millisecond))
	c, brokers, topic := faults(t, 1)
	dlq, group := testenv.Topic(t, brokers, 1), testenv.Group(t)
	testenv.Produce(t, brokers, keyed(topic, 0, "x0", "y1")...)
	var down atomic.Bool
	down.Store(true)
	c.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !down.Load() {
			return nil, nil, false
		}
		return dlqDown(req.(*kmsg.ProduceRequest)), nil, true
	})
	var log syncBuf
	cfg := streamConfig(brokers, topic, group)
	logTo(&log)(&cfg)
	cfg.DLQTopic, cfg.MaxAttempts, cfg.HoldDLQ, cfg.Backoff = dlq, 1, true, 2*time.Second
	cfg.Handler = func(_ context.Context, r *kgo.Record) error {
		if r.Key[0] == 'x' {
			return errors.New("boom") // an ordinary fault: dead-lettered, then held
		}
		return Unavailable(errDown) // a held key: its own outage line, on its own clock
	}
	r := launch(t, cfg, nil)
	t.Cleanup(func() { down.Store(false) }) // heal the DLQ if the test fails before it does
	eventually(t, "the dead letter held", func() bool { return len(log.lines("dead letter held")) > 0 })
	stays(t, r.done, "Run with the dead letter held")
	// The held key's first resumed try comes after the hold's line (Backoff 2s,
	// so at least 1s away): its held-try line must go anyway, on its own clock.
	// A held-try line sharing the hold's clock would wait 10s for it.
	deadline := time.After(5 * time.Second)
	for len(log.lines("handler reports an outage")) < 2 {
		select {
		case <-deadline:
			t.Fatal("the held-try outage line never went while the dead letter was held")
		case <-time.After(10 * time.Millisecond):
		}
	}
	down.Store(false) // the DLQ heals: the dead letter is produced and settles
	eventually(t, "the dead letter in the DLQ", func() bool { return len(testenv.Records(t, brokers, dlq)) == 1 })
	if _, err := r.stop(t); err != nil {
		t.Errorf("Run = %v", err)
	}
}
