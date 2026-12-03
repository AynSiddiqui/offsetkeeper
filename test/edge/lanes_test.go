package edge_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// Guarantee 13, no DLQ: offsets 0:a 1:a 2:b 3:c. a-1 fails for good while b-2 is
// still blocked; Run stops with a-1's error, cancels b's lane, and commits only
// the prefix (offset 0). Nothing is handled after the failure.
func TestKeyFailureNoDLQStopsRun(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.ProduceKeyed(t, 0, "a", "a", "b", "c")
	var c harness.Calls
	var bRunning atomic.Bool
	cancelled := make(chan struct{})
	cfg := e.Cfg(func(ctx context.Context, rec *kgo.Record) error {
		c.Add(rec, "")
		switch rec.Offset {
		case 1:
			for !bRunning.Load() { // b-2 is in flight, so the cancel has something to cut off
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Millisecond):
				}
			}
			return harness.ErrBoom
		case 2:
			bRunning.Store(true)
			<-ctx.Done() // only the failure's cancel frees it
			close(cancelled)
			return ctx.Err()
		}
		return nil
	})
	cfg.Ordering = offsetkeeper.ByKey
	cfg.MaxAttempts = 1
	err := harness.Start(t, ctx, cfg).Wait(t, harness.WaitFor)
	if !errors.Is(err, harness.ErrBoom) {
		t.Fatalf("Run returned %v, want the handler error", err)
	}
	harness.MustContain(t, "Run error", err.Error(), fmt.Sprintf("%s/0 offset 1", e.Topic))
	select {
	case <-cancelled:
	default:
		t.Error("the b lane was not cancelled when a-1 failed")
	}
	if got := e.Committed(t)[0]; got != 1 {
		t.Errorf("committed %d, want 1 (a-0 settled; a-1 failed; b-2 was cancelled)", got)
	}
}

// Guarantee 13, Goexit: a handler that never returns fails its record; Run stops
// naming it, and the settled prefix before it is kept.
func TestKeyGoexitStopsRun(t *testing.T) {
	e, ctx := harness.NewEnv(t, 1), harness.Ctx(t)
	e.ProduceKeyed(t, 0, "a", "a", "b")
	var c harness.Calls
	cfg := e.Cfg(func(ctx context.Context, rec *kgo.Record) error {
		c.Add(rec, "")
		switch rec.Offset {
		case 1:
			runtime.Goexit()
		case 2:
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	cfg.Ordering = offsetkeeper.ByKey
	err := harness.Start(t, ctx, cfg).Wait(t, harness.WaitFor)
	if err == nil {
		t.Fatal("Run returned nil though a handler never returned")
	}
	harness.MustContain(t, "Run error", err.Error(), fmt.Sprintf("%s/0 offset 1", e.Topic), "Goexit")
	if got := e.Committed(t)[0]; got != 1 {
		t.Errorf("committed %d, want exactly 1 (a-0 settled; a-1 never returned)", got)
	}
}
