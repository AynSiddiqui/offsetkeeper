package offsetkeeper_test

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// The "about 70s" of docs/CONTRACT.md guarantee 6 is kgo's behaviour, not ours:
// a JoinGroup is read with a deadline of RequestTimeoutOverhead +
// RebalanceTimeout (kgo client.go:880-885) and retried only while the session
// timeout has not passed (client.go:512-519, :1827). Cancelling Run interrupts
// neither. These tests fail if kgo changes any of that.
func TestShutdownWaitsForUnansweredJoin(t *testing.T) {
	if os.Getenv("OFFSETKEEPER_BROKERS") != "" {
		t.Skip("black-holes JoinGroup with kfake's Control; a real broker cannot be told to")
	}
	if testenv.ConsumerProtocol() {
		t.Skip("KIP-848 has no JoinGroup")
	}

	t.Run("defaults add up to 70s", func(t *testing.T) {
		cl, err := kgo.NewClient(kgo.SeedBrokers("localhost:1"))
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		for name, tc := range map[string]struct {
			opt  any
			want time.Duration
		}{
			"RequestTimeoutOverhead": {kgo.RequestTimeoutOverhead, 10 * time.Second},
			"RebalanceTimeout":       {kgo.RebalanceTimeout, time.Minute},
			"SessionTimeout":         {kgo.SessionTimeout, 45 * time.Second}, // below 70s: no retry
		} {
			if got := cl.OptValue(tc.opt); got != tc.want {
				t.Errorf("kgo default %s = %v, want %v", name, got, tc.want)
			}
		}
	})

	for name, tc := range map[string]struct {
		opts     []kgo.Opt
		min, max time.Duration // from the first JoinGroup to Run's return
		retried  bool
	}{
		// Default 10s overhead + 1s; the session timeout is already past, so one attempt.
		"one attempt": {
			[]kgo.Opt{kgo.RebalanceTimeout(time.Second), kgo.SessionTimeout(time.Second), kgo.HeartbeatInterval(100 * time.Millisecond)},
			11 * time.Second, 14 * time.Second, false,
		},
		// 1s + 1s per attempt, retried until the 8s session timeout: a short
		// RebalanceTimeout alone does not shorten the wait to overhead + itself.
		// The min allows for the last backoff (at most about 3s) that was not taken.
		"retried within the session timeout": {
			[]kgo.Opt{kgo.RequestTimeoutOverhead(time.Second), kgo.RebalanceTimeout(time.Second), kgo.SessionTimeout(8 * time.Second)},
			5 * time.Second, 12 * time.Second, true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cluster, ctx := testenv.Kfake(t), harness.Ctx(t)
			brokers := cluster.ListenAddrs()
			e := harness.Env{Brokers: brokers, Topic: testenv.Topic(t, brokers, 1), Group: testenv.Group(t), Partitions: 1}

			var joins atomic.Int32
			held := make(chan time.Time, 1)
			cluster.ControlKey(int16(kmsg.JoinGroup), func(kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				if joins.Add(1) == 1 {
					held <- time.Now()
				}
				return nil, nil, true // handled with no response: never answered
			})
			cfg := e.Cfg(func(context.Context, *kgo.Record) error { return nil })
			cfg.ClientOpts = append(cfg.ClientOpts, tc.opts...)
			rctx, cancel := context.WithCancel(ctx)
			defer cancel()
			r := harness.Start(t, rctx, cfg)

			var t0 time.Time
			select {
			case t0 = <-held:
			case <-ctx.Done():
				t.Fatal("JoinGroup never reached the broker")
			}
			cancel()
			if err := r.Wait(t, tc.max+10*time.Second); err != nil {
				t.Errorf("Run = %v, want nil", err)
			}
			d, n := time.Since(t0), joins.Load()
			t.Logf("Run returned %v after the join, %d JoinGroup request(s)", d.Round(10*time.Millisecond), n)
			// 100ms: kgo's deadline starts at its write, just before kfake sees the request.
			if d < tc.min-100*time.Millisecond || d > tc.max {
				t.Errorf("Run returned %v after the join, want between %v and %v", d, tc.min, tc.max)
			}
			if (n > 1) != tc.retried {
				t.Errorf("JoinGroup requests = %d, want retried = %v", n, tc.retried)
			}
		})
	}
}
