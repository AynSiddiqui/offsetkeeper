package offsetkeeper

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// A kgo.PreCommitFnContext veto is honored on the batch path, which is what
// ByPartition keeps by default (Config.PartitionWindow 0): the commit fails,
// Run returns the veto error and the group holds no offset. Streaming sends
// raw commit requests and bypasses the hook entirely, so the veto never runs;
// the bypass is documented (Config.PartitionWindow, docs/CONTRACT.md) and
// pinned here so a change of heart has to change this test too.
func TestPreCommitVeto(t *testing.T) {
	for name, tc := range map[string]struct{ window int }{
		"batch default": {0},
		"streaming":     {1000},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.window != 0 && testenv.ConsumerProtocol() {
				t.Skip("KIP-848 runs the batch path (ServerSideBalancer); streaming never selects")
			}
			brokers := testenv.Brokers(t)
			topic := testenv.Topic(t, brokers, 1)
			group := testenv.Group(t)
			testenv.Produce(t, brokers, records(topic, 3)...)
			var vetoes atomic.Int32
			cfg := Config{
				Brokers: brokers, Topics: []string{topic}, Group: group,
				PartitionWindow: tc.window,
				Handler:         func(context.Context, *kgo.Record) error { return nil },
				Logger:          quietLogger(),
				ClientOpts:      testenv.GroupOpts(),
			}
			// The pre-commit function travels on Run's context, as the kgo docs
			// say, not on ClientOpts.
			ctx, cancel := context.WithCancel(kgo.PreCommitFnContext(context.Background(), func(*kmsg.OffsetCommitRequest) error {
				vetoes.Add(1)
				return errors.New("veto")
			}))
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- Run(ctx, cfg) }()
			stop := func() error {
				cancel()
				select {
				case err := <-done:
					return err
				case <-time.After(30 * time.Second):
					t.Error("Run did not return after the cancel")
					return nil
				}
			}
			if tc.window == 0 {
				// The first commit is vetoed and Run returns it, uncancelled.
				select {
				case err := <-done:
					if err == nil || !strings.Contains(err.Error(), "veto") {
						t.Fatalf("Run = %v, want the veto error", err)
					}
				case <-time.After(30 * time.Second):
					t.Fatal("Run did not return the veto error")
				}
				if n := vetoes.Load(); n == 0 {
					t.Error("the pre-commit veto never ran")
				}
				if got := testenv.Committed(t, brokers, group, topic); len(got) != 0 {
					t.Errorf("committed %v though every commit was vetoed", got)
				}
				return
			}
			testenv.Eventually(t, 30*time.Second, func() bool {
				return testenv.Committed(t, brokers, group, topic)[0] == 3
			}, "the commit")
			if err := stop(); err != nil {
				t.Fatalf("Run = %v, want nil", err)
			}
			if n := vetoes.Load(); n != 0 {
				t.Errorf("the pre-commit hook ran %d times; streaming commits bypass it", n)
			}
		})
	}
}
