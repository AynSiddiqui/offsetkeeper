package offsetkeeper_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// TestRevokeHandoffLateResult: a real cooperative revoke hands partitions from
// member A to member B while A's handlers hold one record of every partition.
// The revoked partitions' held records are abandoned at DrainTimeout, B takes
// ownership from the committed prefix and re-handles the held record, and A's
// late handler results commit nothing: A's commit events never pass the held
// record while the handoff stands. When B leaves, the partitions return to A
// in a new era and A carries the topic on to the end.
//
// The order of B's takeover against A's revoke drain is not pinned: B may take
// the partitions while A still drains, so the assertions are about handler
// outcomes and A's commits, not about when the broker checkpoint moves.
func TestRevokeHandoffLateResult(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the handoff needs the streaming revoke")
	}
	const (
		parts  = 4
		per    = 8
		holdAt = 3 // the offset A holds, in every partition
	)
	e, ctx := harness.NewEnv(t, parts), harness.Ctx(t)
	e.Produce(t, "w1", per)

	var mu sync.Mutex
	handled := map[string]int{}  // record value -> times handled, by any member
	aCommit := map[int32]int64{} // partition -> highest offset A committed
	revoked := map[int32]bool{}  // partitions revoked from A

	release := make(chan struct{})
	var releaseOnce sync.Once
	unhold := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unhold)

	var aCalls, bCalls harness.Calls
	var nHeld atomic.Int32
	aCfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
		aCalls.Add(r, "A")
		mu.Lock()
		handled[string(r.Value)]++
		mu.Unlock()
		if r.Offset == holdAt {
			nHeld.Add(1)
			select {
			case <-release:
			case <-hctx.Done():
				return hctx.Err() // abandoned: the late error is logged, not fatal
			}
		}
		return nil
	})
	aCfg.DrainTimeout = 2 * time.Second // the revoke abandons the held records quickly
	aCfg.Hooks.OnCommit = func(ev offsetkeeper.CommitEvent) {
		mu.Lock()
		defer mu.Unlock()
		if ev.Offset > aCommit[ev.Partition] {
			aCommit[ev.Partition] = ev.Offset
		}
	}
	aCfg.Hooks.OnDrain = func(ev offsetkeeper.DrainEvent) {
		if ev.Reason != offsetkeeper.DrainReasonRevoked {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, p := range ev.Partitions {
			revoked[p] = true
		}
	}
	bCfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
		bCalls.Add(r, "B")
		mu.Lock()
		handled[string(r.Value)]++
		mu.Unlock()
		return nil
	})

	a := harness.Start(t, ctx, aCfg)
	testenv.Eventually(t, harness.WaitFor, func() bool { return nHeld.Load() == parts },
		"every partition held by A")

	b := harness.Start(t, ctx, bCfg)
	a.Until(t, "the group to stabilise with two members", func() bool {
		state, members := harness.GroupState(t, e.Brokers, e.Group)
		return state == "Stable" && members == 2
	})
	// A's revoke names the partitions actually revoked; the handoff must move at
	// least one, or the test proves nothing.
	a.Until(t, "A to be revoked of partitions", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(revoked) > 0
	})
	mu.Lock()
	var moved []int32
	for p := range revoked {
		moved = append(moved, p)
	}
	mu.Unlock()
	sort.Slice(moved, func(i, j int) bool { return moved[i] < moved[j] })

	// B takes ownership of the revoked partitions and re-handles their held
	// record: the checkpoint A left at the revoke is at or below it.
	for _, p := range moved {
		held := fmt.Sprintf("w1-%d-%d", p, holdAt)
		a.Until(t, "B to redeliver "+held, func() bool { return bCalls.Value(held) > 0 })
	}
	// A's commits for the revoked partitions never passed the held record while
	// the handoff stands: the late results committed nothing.
	mu.Lock()
	for p, off := range aCommit {
		if revoked[p] && off > holdAt {
			t.Errorf("A committed %d for revoked partition %d, want at most %d (the held record was never settled by A)", off, p, holdAt)
		}
	}
	mu.Unlock()

	mu.Lock()
	movedSet := map[int32]bool{}
	for p := range revoked {
		movedSet[p] = true
	}
	mu.Unlock()

	unhold() // A's kept partitions carry on; the revoked ones are already abandoned

	// A drains the kept partitions to the end of w1. A's poll waits out the
	// revoke callback, so this takes a DrainTimeout after the unhold.
	for p := range int32(parts) {
		if movedSet[p] {
			continue
		}
		a.Until(t, fmt.Sprintf("A to drain kept partition %d", p), func() bool {
			os := aCalls.Offsets(p)
			if len(os) != per {
				return false
			}
			seen := map[int64]bool{}
			for _, o := range os {
				seen[o] = true
			}
			for i := range int64(per) {
				if !seen[i] {
					return false
				}
			}
			return true
		})
	}
	// B drains the revoked partitions from the checkpoint A left to the end of
	// w1: the held record redelivered, everything past it handled by B alone.
	for _, p := range moved {
		for i := holdAt; i < per; i++ {
			v := fmt.Sprintf("w1-%d-%d", p, i)
			a.Until(t, "B to handle "+v, func() bool { return bCalls.Value(v) > 0 })
		}
	}
	// The counts: a kept partition's records handled once, by A alone. A
	// revoked partition's records below the held one by A before the revoke;
	// the held record by A (the abandoned attempt) and by B (the redelivery),
	// once each; the records past it by B alone, once each.
	for p := range int32(parts) {
		for i := range per {
			v := fmt.Sprintf("w1-%d-%d", p, i)
			nA, nB := aCalls.Value(v), bCalls.Value(v)
			if !movedSet[p] {
				if nA != 1 || nB != 0 {
					t.Errorf("%s of kept partition %d: handled by A %d times and B %d, want 1 and 0", v, p, nA, nB)
				}
				continue
			}
			switch {
			case int64(i) < holdAt:
				if nA < 1 {
					t.Errorf("%s of revoked partition %d: never handled by A before the revoke", v, p)
				}
			case int64(i) == holdAt:
				if nA < 1 || nB != 1 {
					t.Errorf("%s, the held record of revoked partition %d: handled by A %d times and B %d, want A at least 1 and B exactly 1 (the redelivery)", v, p, nA, nB)
				}
			default:
				if nA != 0 || nB != 1 {
					t.Errorf("%s past the held record of revoked partition %d: handled by A %d times and B %d, want 0 and 1", v, p, nA, nB)
				}
			}
		}
	}

	// B leaves: the revoked partitions return to A in a new era, and A carries
	// the topic on. A re-handles whatever the checkpoint left behind, so the
	// w1 counts above are not re-checked here; w2 is handled once, by A.
	b.Cancel()
	if err := b.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("member B exit error: %v", err)
	}
	a.Until(t, "the group to stabilise with A alone", func() bool {
		state, members := harness.GroupState(t, e.Brokers, e.Group)
		return state == "Stable" && members == 1
	})
	e.Produce(t, "w2", 2)
	a.Until(t, "w2 to drain", func() bool { return e.Drained(t) })
	for p := range int32(parts) {
		for i := range 2 {
			v := fmt.Sprintf("w2-%d-%d", p, i)
			if n := aCalls.Value(v); n != 1 {
				t.Errorf("%s handled by A %d times, want exactly 1", v, n)
			}
			if n := bCalls.Value(v); n != 0 {
				t.Errorf("%s handled by B %d times after B left, want 0", v, n)
			}
		}
	}
}

// TestRevokeHandoffIgnoresCancel is the handoff with a handler that ignores
// cancellation through the takeover: A's held handlers never see their context
// end, so the revoke's drain abandons them at DrainTimeout and must report them
// stuck. B takes the revoked partitions over and finishes them while A's
// handlers are still blocked; only then is the hold released and the abandoned
// handlers return success. Their late results commit nothing: A's commits for
// the revoked partitions never pass the held record, the broker checkpoint
// keeps B's drain through A's reacquisition, and A's wire requests show the
// held record attempted once by A and finished by B. A killed child cannot
// supply a late return either; this covers the in-process one.
func TestRevokeHandoffIgnoresCancel(t *testing.T) {
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 runs the batch path (ServerSideBalancer); the handoff needs the streaming revoke")
	}
	const (
		parts  = 4
		per    = 8
		holdAt = 3 // the offset A holds, in every partition
	)
	e, ctx := harness.NewEnv(t, parts), harness.Ctx(t)
	e.Produce(t, "w1", per)

	var mu sync.Mutex
	aCommit := map[int32]int64{} // partition -> highest offset A committed
	revoked := map[int32]bool{}  // partitions revoked from A
	stuck := 0                   // handlers the revoke abandoned past DrainTimeout

	release := make(chan struct{})
	var releaseOnce sync.Once
	unhold := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unhold)

	var aCalls, bCalls harness.Calls
	var nHeld atomic.Int32
	aCfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
		aCalls.Add(r, "A")
		if r.Offset == holdAt {
			nHeld.Add(1)
			<-release // ignores hctx.Done(): abandoned at DrainTimeout, held until released
		}
		return nil
	})
	aCfg.DrainTimeout = 2 * time.Second // the revoke abandons the held records quickly
	aCfg.Hooks.OnCommit = func(ev offsetkeeper.CommitEvent) {
		mu.Lock()
		defer mu.Unlock()
		if ev.Err == nil && ev.Offset > aCommit[ev.Partition] {
			aCommit[ev.Partition] = ev.Offset
		}
	}
	aCfg.Hooks.OnDrain = func(ev offsetkeeper.DrainEvent) {
		if ev.Reason != offsetkeeper.DrainReasonRevoked {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		stuck += ev.Stuck
		for _, p := range ev.Partitions {
			revoked[p] = true
		}
	}
	bCfg := e.Cfg(func(hctx context.Context, r *kgo.Record) error {
		bCalls.Add(r, "B")
		return nil
	})

	a := harness.Start(t, ctx, aCfg)
	testenv.Eventually(t, harness.WaitFor, func() bool { return nHeld.Load() == parts },
		"every partition held by A")

	b := harness.Start(t, ctx, bCfg)
	a.Until(t, "the group to stabilise with two members", func() bool {
		state, members := harness.GroupState(t, e.Brokers, e.Group)
		return state == "Stable" && members == 2
	})
	a.Until(t, "A to be revoked of partitions", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(revoked) > 0
	})
	// The drain abandoned A's held handlers: they ignored cancellation, so the
	// revoke had to report them stuck rather than drained.
	a.Until(t, "the revoke to report the abandoned handlers stuck", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return stuck > 0
	})
	mu.Lock()
	var moved []int32
	for p := range revoked {
		moved = append(moved, p)
	}
	movedSet := map[int32]bool{}
	for p := range revoked {
		movedSet[p] = true
	}
	mu.Unlock()
	sort.Slice(moved, func(i, j int) bool { return moved[i] < moved[j] })

	// B takes ownership of the revoked partitions while A's handlers are still
	// blocked, redelivers their held records, and drains them to the end of w1.
	for _, p := range moved {
		held := fmt.Sprintf("w1-%d-%d", p, holdAt)
		a.Until(t, "B to redeliver "+held+" while A's handler is still blocked", func() bool {
			return bCalls.Value(held) > 0
		})
		for i := holdAt; i < per; i++ {
			v := fmt.Sprintf("w1-%d-%d", p, i)
			a.Until(t, "B to handle "+v, func() bool { return bCalls.Value(v) > 0 })
		}
	}

	// A's commits for the revoked partitions never passed the held record: the
	// abandoned attempts settled nothing for them.
	mu.Lock()
	for p, off := range aCommit {
		if movedSet[p] && off > holdAt {
			t.Errorf("A committed %d for revoked partition %d, want at most %d (the held record was never settled by A)", off, p, holdAt)
		}
	}
	mu.Unlock()

	unhold() // the abandoned handlers return success, late

	// A drains the kept partitions to the end of w1.
	for p := range int32(parts) {
		if movedSet[p] {
			continue
		}
		a.Until(t, fmt.Sprintf("A to drain kept partition %d", p), func() bool {
			os := aCalls.Offsets(p)
			if len(os) != per {
				return false
			}
			seen := map[int64]bool{}
			for _, o := range os {
				seen[o] = true
			}
			for i := range int64(per) {
				if !seen[i] {
					return false
				}
			}
			return true
		})
	}
	// A's late successes committed nothing beyond the held record, on any
	// partition: the revoked ones stopped at the held record and the kept ones
	// only carry their own drain.
	mu.Lock()
	for p, off := range aCommit {
		if movedSet[p] && off > holdAt {
			t.Errorf("A committed %d for revoked partition %d after the late release, want at most %d", off, p, holdAt)
		}
	}
	mu.Unlock()

	// B leaves: the revoked partitions return to A in a new era. The broker
	// checkpoint carries B's drain: every partition stands at the end of w1,
	// and A re-handles none of w1 on the revoked partitions.
	b.Cancel()
	if err := b.Wait(t, harness.WaitFor); err != nil {
		t.Fatalf("member B exit error: %v", err)
	}
	a.Until(t, "the group to stabilise with A alone", func() bool {
		state, members := harness.GroupState(t, e.Brokers, e.Group)
		return state == "Stable" && members == 1
	})
	// The broker checkpoint carries B's drain: every partition stands at the
	// end of w1, whatever A commits late or never.
	a.Until(t, "every partition to stand at the end of w1", func() bool {
		c := e.Committed(t)
		if len(c) != parts {
			return false
		}
		for _, off := range c {
			if off != per {
				return false
			}
		}
		return true
	})
	if c := e.Committed(t); len(c) == parts {
		for p, off := range c {
			if off != per {
				t.Errorf("partition %d committed %d after the handoff, want %d (B's drain)", p, off, per)
			}
		}
	} else {
		t.Errorf("Committed answered for %d partitions, want %d", len(c), parts)
	}
	for _, p := range moved {
		for i := range int64(per) {
			if int64(i) == holdAt {
				continue // checked below as the abandoned attempt
			}
			v := fmt.Sprintf("w1-%d-%d", p, i)
			n := aCalls.Value(v)
			if int64(i) < holdAt {
				if n < 1 {
					t.Errorf("%s of revoked partition %d: never handled by A before the revoke", v, p)
				}
			} else if n != 0 {
				t.Errorf("%s of revoked partition %d: handled by A %d times past the held record, want 0 (B finished them)", v, p, n)
			}
		}
		held := fmt.Sprintf("w1-%d-%d", p, holdAt)
		if n := aCalls.Value(held); n != 1 {
			t.Errorf("%s, the held record of revoked partition %d: attempted by A %d times, want exactly 1 (the abandoned attempt)", held, p, n)
		}
		if n := bCalls.Value(held); n != 1 {
			t.Errorf("%s: handled by B %d times, want exactly 1 (the redelivery)", held, n)
		}
	}
	e.Produce(t, "w2", 2)
	a.Until(t, "w2 to drain", func() bool { return e.Drained(t) })
	for p := range int32(parts) {
		for i := range 2 {
			v := fmt.Sprintf("w2-%d-%d", p, i)
			if n := aCalls.Value(v); n != 1 {
				t.Errorf("%s handled by A %d times, want exactly 1", v, n)
			}
			if n := bCalls.Value(v); n != 0 {
				t.Errorf("%s handled by B %d times after B left, want 0", v, n)
			}
		}
	}
}

const lostEnv = "OFFSETKEEPER_LOST_CHILD" // brokers|topic|group; set only in the child

// TestHelperLostChild is the child of TestLostOwnershipHandoff: it runs member
// A's Run, prints each handled "partition-offset", blocks forever at partition
// 0 offset 2 until killed, and never settles it. Without lostEnv it does
// nothing.
func TestHelperLostChild(t *testing.T) {
	v := os.Getenv(lostEnv)
	if v == "" {
		return
	}
	f := strings.Split(v, "|")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cfg := offsetkeeper.Config{
		Brokers: strings.Split(f[0], ","), Group: f[2], Topics: []string{f[1]},
		MaxAttempts: 3, Backoff: time.Millisecond,
		ClientOpts: []kgo.Opt{kgo.SessionTimeout(6 * time.Second)}, // expire quickly, as fastGroup does
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		Handler: func(ctx context.Context, r *kgo.Record) error {
			if r.Partition == 0 && r.Offset == 2 {
				fmt.Println("handling 0-2")
				<-ctx.Done()
				return ctx.Err()
			}
			fmt.Printf("handled %d-%d\n", r.Partition, r.Offset)
			return nil
		},
	}
	t.Fatalf("Run returned before being killed: %v", offsetkeeper.Run(ctx, cfg))
}

// TestLostOwnershipHandoff: member A is SIGKILLed while its handler holds
// partition 0 offset 2, so the group loses the member without a final commit.
// Member B joins; the coordinator expires A's session, B takes ownership from
// the committed prefix, and the record A never settled is redelivered: nothing
// is lost, and no offset passed the in-flight record before its successor
// handled it.
func TestLostOwnershipHandoff(t *testing.T) {
	const per = 6
	e, ctx := harness.NewEnv(t, 2), harness.Ctx(t)
	e.Produce(t, "r", per)

	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperLostChild$", "-test.timeout=3m")
	cmd.Env = append(os.Environ(), lostEnv+"="+strings.Join([]string{strings.Join(e.Brokers, ","), e.Topic, e.Group}, "|"))
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })

	var (
		mu      sync.Mutex
		aDone   = map[string]bool{} // "partition-offset" A settled
		aStart  = map[string]bool{} // "partition-offset" A started and never settled
		started = make(chan struct{})
		once    sync.Once
	)
	go func() { // read the child's lines until it dies
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			mu.Lock()
			if line == "handling 0-2" {
				aStart["0-2"] = true
				once.Do(func() { close(started) })
			} else if s, ok := strings.CutPrefix(line, "handled "); ok {
				aDone[s] = true
			}
			mu.Unlock()
		}
	}()

	select {
	case <-started:
	case <-time.After(harness.WaitFor):
		_ = cmd.Wait()
		t.Fatal("the child never reached partition 0 offset 2")
	}
	if err := cmd.Process.Kill(); err != nil { // SIGKILL: no deferred cleanup, no final commit
		t.Fatal(err)
	}
	_ = cmd.Wait() // the pipe drains: every line the child wrote is read

	// A is dead: its checkpoint for partition 0 froze at or below the record it
	// never settled. Reading it before B starts keeps the bound exact.
	if got := e.Committed(t)[0]; got > 2 {
		t.Errorf("committed %d for partition 0 after A's death, want at most 2 (offset 2 was never settled)", got)
	}

	var bCalls harness.Calls
	b := harness.Start(t, ctx, e.Cfg(func(hctx context.Context, r *kgo.Record) error {
		bCalls.Add(r, "B")
		return nil
	}))
	// The coordinator expires A's session (6s), then B takes both partitions
	// over and redelivers the record A never settled.
	b.Until(t, "B to redeliver partition 0 offset 2", func() bool {
		return bCalls.Count(func(s harness.Seen) bool { return s.Partition == 0 && s.Offset == 2 }) > 0
	})
	b.Until(t, "every record handled and committed", func() bool { return e.Drained(t) })

	// No record was lost: every one was settled by A, started by A and redone
	// by B, or handled by B.
	mu.Lock()
	defer mu.Unlock()
	for p := range int32(2) {
		for i := range per {
			key := fmt.Sprintf("%d-%d", p, i)
			if !aDone[key] && !aStart[key] && bCalls.Count(func(s harness.Seen) bool { return s.Partition == int32(p) && s.Offset == int64(i) }) == 0 {
				t.Errorf("record %s was never handled by A or B", key)
			}
		}
	}
	if !aStart["0-2"] {
		t.Error("the child never reported starting partition 0 offset 2")
	}
	if bCalls.Count(func(s harness.Seen) bool { return s.Partition == 0 && s.Offset == 2 }) == 0 {
		t.Error("B never redelivered partition 0 offset 2")
	}
}
