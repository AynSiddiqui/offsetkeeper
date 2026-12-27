package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// unwrapErr is a caller error whose Unwrap calls Snapshot: errors.As and
// errors.Is walk an error's chain, so any worker code that judges such an
// error under w.mu deadlocks instead of returning.
type unwrapErr struct{ p *Progress }

func (e *unwrapErr) Error() string { return "caller error" }
func (e *unwrapErr) Unwrap() error { e.p.Snapshot(); return nil }

// snapCtx is a caller context whose Done and Value run caller code: a
// context.WithCancel on it calls Done, and Value reaches Snapshot.
type snapCtx struct {
	context.Context
	p *Progress
}

func (c snapCtx) Done() <-chan struct{} { c.p.Snapshot(); return c.Context.Done() }
func (c snapCtx) Value(k any) any       { c.p.Snapshot(); return c.Context.Value(k) }

// within runs f on a goroutine of its own and fails if it has not returned in
// 5s: a deadlock must fail the test, not hang the suite.
func within(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Errorf("%s: did not return within 5s (deadlock under w.mu?)", what)
	}
}

// TestProgressFinalFailedUnwrap proves finalFailed classifies a final commit
// failure's causes before it takes w.mu: a caller error whose Unwrap calls
// Snapshot must not deadlock the Run that judges the failure.
func TestProgressFinalFailedUnwrap(t *testing.T) {
	var p Progress
	w := engine(t, newGated(), func(c *Config) { c.Progress = &p })
	if err := p.claim(w); err != nil { // as Run does before its client
		t.Fatalf("claim: %v", err)
	}
	within(t, "finalFailed", func() {
		w.finalFailed(errors.Join(fmt.Errorf("commit: %w", &unwrapErr{&p})))
	})
}

// TestProgressSealResetsUnwrap proves sealResets collects the reset notices
// before it takes w.mu: errors.AsType on a fetch error's chain is caller code
// (a kgo.Dialer error's Unwrap may call Snapshot), and must not run under mu.
func TestProgressSealResetsUnwrap(t *testing.T) {
	var p Progress
	w := engine(t, newGated(), func(c *Config) { c.Progress = &p })
	if err := p.claim(w); err != nil { // as Run does before its client
		t.Fatalf("claim: %v", err)
	}
	within(t, "admit", func() {
		w.admit(kgo.NewErrFetch(&kgo.ErrGroupSession{Err: &unwrapErr{&p}}))
	})
}

// TestProgressStartStreamUnwrap proves startStream builds its contexts before
// it takes w.mu: context.WithCancel and WithoutCancel read the caller's ctx
// (Done, Value), and a caller ctx whose methods call Snapshot must not
// deadlock against the worker that already holds the claim. It also proves
// w.cancel never reaches the caller's ctx: fail runs it under w.mu, and only
// the base layer between stream and the caller's ctx keeps the caller's Done
// and Value out of that path (stopStream cancels the base outside any lock).
func TestProgressStartStreamUnwrap(t *testing.T) {
	var p Progress
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := newWorker(validConfig(), nil)
	if err := p.claim(w); err != nil { // as Run does before its client
		t.Fatalf("claim: %v", err)
	}
	within(t, "startStream", func() { w.startStream(snapCtx{base, &p}) })
	if w.cancel != nil { // not set when startStream deadlocked before the fix
		within(t, "fail", func() { w.fail(&unwrapErr{&p}) })
		w.stopStream()
	}
}

// TestProgressRecreatedPaused proves a recreated topic's partitions report
// Paused and idle once assigned again: kgo keeps their fetch paused until Run
// restarts, whatever the fresh era says (modelled on
// TestRecreatedPartitionsStayPaused).
func TestProgressRecreatedPaused(t *testing.T) {
	var p Progress
	w := engine(t, newGated(), func(c *Config) { c.Progress = &p })
	if err := p.claim(w); err != nil { // as Run does before its client
		t.Fatalf("claim: %v", err)
	}
	assign(w, 0)
	w.mu.Lock()
	w.stopTopic("t")
	w.mu.Unlock()
	if snap := p.Snapshot(); len(snap) != 0 {
		t.Errorf("Snapshot after the topic was stopped = %+v, want its partition gone although still owned", snap)
	}
	revoke(w, 0)
	lose(w, 0)
	assign(w, 0, 1)
	snap := p.Snapshot()
	if len(snap) != 2 {
		t.Fatalf("Snapshot after the reassignment = %+v, want both partitions", snap)
	}
	for _, pp := range snap {
		if !pp.Paused {
			t.Errorf("%s/%d Paused = false, want true: a recreated topic is not fetched until Run restarts", pp.Topic, pp.Partition)
		}
		if pp.State != ProgressIdle {
			t.Errorf("%s/%d State = %q, want idle", pp.Topic, pp.Partition, pp.State)
		}
		if !fetchPaused(w, pp.Partition) {
			t.Errorf("%s/%d fetch not paused, want paused", pp.Topic, pp.Partition)
		}
	}
}

// TestProgressIDMismatchResumes proves a fetched topic id mismatch alone is
// resumable (guarantee 17): the mismatched partition is dropped and paused, and
// a reassignment resumes it, so a new record is handled and Snapshot reports
// Paused false. Only a confirmed recreation stays paused until Run restarts
// (TestProgressRecreatedPaused).
func TestProgressIDMismatchResumes(t *testing.T) {
	g := newGated()
	var p Progress
	w := engine(t, g, func(c *Config) { c.Progress = &p })
	if err := p.claim(w); err != nil { // as Run does before its client
		t.Fatalf("claim: %v", err)
	}
	assign(w, 0)
	w.admit(fetchWithID(1, 0, 0, "a0"))
	g.await(t, "a0")
	g.release("a0")
	// A fetched id that differs drops and pauses the one partition.
	w.admit(fetchWithID(2, 0, 1, "b0"))
	if current(w, 0) != nil || !fetchPaused(w, 0) || g.ran("b0") {
		t.Errorf("current %v, fetch paused %v, b0 ran %v; want the partition dropped and paused", current(w, 0), fetchPaused(w, 0), g.ran("b0"))
	}
	if snap := p.Snapshot(); len(snap) != 0 {
		t.Errorf("Snapshot after the mismatch = %+v, want the partition gone although still owned", snap)
	}
	// A reassignment resumes it: only a recreated topic stays paused.
	revoke(w, 0)
	lose(w, 0)
	assign(w, 0)
	if fetchPaused(w, 0) {
		t.Error("fetch paused after the reassignment, want resumed: only a recreated topic stays paused")
	}
	w.admit(fetchWithID(2, 0, 1, "b0"))
	g.await(t, "b0")
	if snap := p.Snapshot(); len(snap) != 1 || snap[0].Paused {
		t.Errorf("Snapshot after the reassignment = %+v, want one partition, unpaused", snap)
	}
	g.release("b0")
}

// TestProgressSealedResetStopsPhase proves an era sealed by a log reset does
// not leave its record's phase as handling: the sealed record's last attempt
// ends stopped, while the era is still shown until the shutdown takes it.
func TestProgressSealedResetStopsPhase(t *testing.T) {
	g := newGated()
	var p Progress
	w := engine(t, g, func(c *Config) { c.Progress = &p })
	if err := p.claim(w); err != nil { // as Run does before its client
		t.Fatalf("claim: %v", err)
	}
	pub := make(chan struct{}, 1)
	w.published = func() { pub <- struct{}{} }
	assign(w, 0)
	feed(w, 0, 0, "a0", "a1")
	g.await(t, "a0")
	w.sealResets(kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "t", Partitions: []kgo.FetchPartition{{Partition: 0, Err: &kgo.ErrDataLoss{Topic: "t", ConsumedTo: 5, ResetTo: 1}}}}}}})
	g.release("a0")
	<-pub
	snap := p.Snapshot()
	if len(snap) != 1 {
		t.Fatalf("Snapshot = %+v, want the sealed era still shown", snap)
	}
	if pp := snap[0]; pp.State != ProgressStopped || pp.FirstUnsettledOffset != 0 {
		t.Errorf("partition = %+v, want stopped at offset 0", pp)
	}
}

// levelSink records the level of the one log line a test cares about while a
// slog handler writes it elsewhere.
type levelSink struct {
	slog.Handler
	level *slog.Level
}

func (h levelSink) Handle(ctx context.Context, r slog.Record) error {
	*h.level = r.Level
	return h.Handler.Handle(ctx, r)
}

// TestBatchPathLogsIgnoredProgress proves the batch fallback's ignored-settings
// log names Config.Progress at Warn: a caller who set it and gets an
// always-empty snapshot needs the log to explain, and a setting being ignored
// is a Warn, not an Info.
func TestBatchPathLogsIgnoredProgress(t *testing.T) {
	// Streaming-eligible (ByKey), with a callback of the caller's that keeps
	// the batch path: the fallback log must name the ignored Config.Progress.
	var level slog.Level
	var buf syncBuf
	var p Progress
	cfg := validConfig()
	cfg.Ordering = ByKey
	cfg.ClientOpts = append(cfg.ClientOpts, kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {}))
	cfg.Progress = &p
	cfg.Logger = slog.New(levelSink{slog.NewTextHandler(&buf, nil), &level})
	w := selected(t, cfg)
	w.logPath()
	if !strings.Contains(buf.String(), "Config.Progress") {
		t.Errorf("batch path log = %q, want it to name Config.Progress among the ignored settings", buf.String())
	}
	if level != slog.LevelWarn {
		t.Errorf("batch fallback log level = %v, want Warn: it ignores a setting the caller set", level)
	}
}

// TestProgressReleaseIdentity proves release drops only the holder's claim: a
// release by a worker that does not hold p leaves the holder's claim intact, and
// the holder's own release drops it.
func TestProgressReleaseIdentity(t *testing.T) {
	var p Progress
	w1, w2 := &worker{}, &worker{}
	if err := p.claim(w1); err != nil {
		t.Fatalf("claim(w1) = %v, want nil", err)
	}
	p.release(w2) // not the holder: the guard keeps w1's claim
	if err := p.claim(w2); err == nil {
		t.Error("claim(w2) after a non-holder's release = nil, want errProgressInUse")
	}
	p.release(w1)
	if err := p.claim(w2); err != nil {
		t.Errorf("claim(w2) after the holder's release = %v, want nil", err)
	}
	p.release(w2)
}

// TestProgressSnapshotSorted proves Snapshot sorts by topic and partition,
// whatever order the eras sit in under the Run's lock.
func TestProgressSnapshotSorted(t *testing.T) {
	var p Progress
	w := engine(t, newGated(), func(c *Config) { c.Progress = &p })
	if err := p.claim(w); err != nil { // as Run does before its client
		t.Fatalf("claim: %v", err)
	}
	w.onAssigned(context.Background(), w.cl, map[string][]int32{"t": {2, 0, 1}, "u": {0}})
	want := []string{"t/0", "t/1", "t/2", "u/0"}
	for range 30 { // map iteration order varies: one snapshot proves little
		snap := p.Snapshot()
		if len(snap) != len(want) {
			t.Fatalf("Snapshot = %+v, want %d partitions", snap, len(want))
		}
		for i, pp := range snap {
			got := itoa(pp.Topic, pp.Partition)
			if got != want[i] {
				t.Fatalf("Snapshot order %v, want %v", snapKeys(snap), want)
			}
		}
	}
}

func itoa(topic string, partition int32) string {
	return fmt.Sprintf("%s/%d", topic, partition)
}

func snapKeys(snap []PartitionProgress) []string {
	out := make([]string, len(snap))
	for i, pp := range snap {
		out[i] = itoa(pp.Topic, pp.Partition)
	}
	return out
}

// TestProgressStoppedStates proves the snapshot says stopped once a lane stops,
// both when the record failed and when the era ended without an error (a
// cancel): the phase of the last try never outlives the stop. The lane dawdles
// after publishing its outcome, so the test snapshots while the era is still
// owned.
func TestProgressStoppedStates(t *testing.T) {
	for name, tc := range map[string]struct {
		cancel bool
		then   func() error
	}{
		"error":  {then: func() error { return errors.New("boom") }},
		"cancel": {cancel: true, then: func() error { return context.Canceled }},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGated()
			g.then["a0"] = tc.then
			var p Progress
			w := engine(t, g, func(c *Config) { c.Progress = &p })
			if err := p.claim(w); err != nil { // as Run does before its client
				t.Fatalf("claim: %v", err)
			}
			pub, released := make(chan struct{}), make(chan struct{})
			w.published = func() { close(pub); <-released }
			assign(w, 0)
			feed(w, 0, 0, "a0", "a1")
			g.await(t, "a0")
			if tc.cancel {
				w.cancel()
			}
			g.release("a0")
			<-pub // the outcome is published, the phase stored, the era still owned
			snap := p.Snapshot()
			if len(snap) != 1 {
				close(released)
				t.Fatalf("Snapshot = %+v, want the one partition", snap)
			}
			pp := snap[0]
			close(released)
			if pp.State != ProgressStopped || pp.FirstUnsettledOffset != 0 {
				t.Errorf("partition = %+v, want stopped at offset 0", pp)
			}
		})
	}
}
