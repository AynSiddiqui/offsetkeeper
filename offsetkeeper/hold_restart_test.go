package offsetkeeper

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// fetchTracker records the FetchOffset of every Fetch request, so a restart
// waits until its first fetch before the test appends: an AtEnd position must
// resolve before the new record exists, or the test would race it.
type fetchTracker struct{ last atomic.Int64 }

func (f *fetchTracker) install(c *kfake.Cluster) {
	f.last.Store(-1)
	c.ControlKey(int16(kmsg.Fetch), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		for _, tc := range r.(*kmsg.FetchRequest).Topics {
			for _, pt := range tc.Partitions {
				f.last.Store(pt.FetchOffset)
			}
		}
		return nil, nil, false
	})
}

func (f *fetchTracker) atLeast(offset int64) func() bool {
	return func() bool { return f.last.Load() >= offset }
}

// reset forgets the offsets seen so far, for a restart's first fetch.
func (f *fetchTracker) reset() { f.last.Store(-1) }

// holdCfg is the streaming ByPartition config both tests run with: one
// partition, a byte bound that pauses the fetch behind the held record, and a
// backoff so long the held record is tried about once.
func holdCfg(brokers []string, topic, group string, opts ...kgo.Opt) Config {
	cfg := streamConfig(brokers, topic, group, append([]kgo.Opt{kgo.FetchMaxWait(50 * time.Millisecond)}, opts...)...)
	cfg.Ordering = ByPartition
	cfg.PartitionWindowBytes = 1
	cfg.Backoff = time.Hour
	return cfg
}

// A held (Unavailable) head, a clean stop and a restart in the same group with
// no checkpoint: the restart policy decides the held records' fate. The
// default policy redelivers them; an AtEnd start or reset starts at the log
// end and skips them, with no error and no warning (docs/CONTRACT.md, Not
// promised). These pin the current behaviour.
func TestHoldRestartPolicy(t *testing.T) {
	for _, mode := range []string{"default", "start-at-end", "reset-at-end"} {
		t.Run(mode, func(t *testing.T) {
			c, brokers, topic := faults(t, 1)
			group := testenv.Group(t)
			var log syncBuf
			var fetch fetchTracker
			fetch.install(c)
			cfg := holdCfg(brokers, topic, group)
			switch mode {
			case "start-at-end":
				cfg.ClientOpts = append(cfg.ClientOpts, kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd()))
			case "reset-at-end":
				cfg.ClientOpts = append(cfg.ClientOpts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
			}
			logTo(&log)(&cfg)
			held := make(chan struct{}, 1)
			var signaled sync.Once
			cfg.Handler = func(_ context.Context, r *kgo.Record) error {
				if r.Offset == 0 {
					signaled.Do(func() { held <- struct{}{} })
					return Unavailable(errDown)
				}
				return nil
			}
			stop := run(t, cfg)
			eventually(t, "the first fetch", fetch.atLeast(0))
			testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0, held
			<-held
			testenv.Produce(t, brokers,
				&kgo.Record{Topic: topic, Value: []byte("v")}, // 1
				&kgo.Record{Topic: topic, Value: []byte("v")}) // 2
			if err := stop(); err != nil {
				t.Fatalf("Run one: %v", err)
			}
			if got := committedAt(t, brokers, group, topic, 0); got != -1 {
				t.Fatalf("committed %d: a clean stop while the head is held commits nothing", got)
			}

			fetch.reset()
			h2 := newSkipHandler(-1)
			cfg.Handler = h2.handle
			stop2 := run(t, cfg)
			eventually(t, "the successor's first fetch", fetch.atLeast(0))
			testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 3
			eventually(t, "the successor's commit", func() bool {
				return committedAt(t, brokers, group, topic, 0) == 4
			})
			if err := stop2(); err != nil {
				t.Fatalf("Run two: %v", err)
			}
			switch mode {
			case "default":
				if !h2.saw(0, 1, 2, 3) {
					t.Errorf("successor handled %v, want 0 1 2 3: the default policy redelivers the held records", h2.offsets())
				}
				assertNoSkipWarn(t, &log)
			default:
				if !h2.saw(3) {
					t.Errorf("successor handled %v, want 3", h2.offsets())
				}
				if h2.saw(0, 1, 2) {
					t.Errorf("successor handled %v, want only 3: an AtEnd policy with no checkpoint skips the held records", h2.offsets())
				}
				assertNoSkipWarn(t, &log) // the skip is silent: no error, no warning
			}
		})
	}
}

// A checkpoint below the log start and ConsumeResetOffset(AtEnd): retention
// deleted the checkpointed and the held records, and the reset starts the
// successor at the log end, skipping the surviving records below it. The
// default policy resumes at the log start and handles them. Both warn about
// the resume above the checkpoint, but the warning cannot say how many
// surviving records were skipped (docs/CONTRACT.md, Not promised). These pin
// the current behaviour.
func TestHoldRestartBelowLogStart(t *testing.T) {
	for _, mode := range []string{"reset-at-end", "default"} {
		t.Run(mode, func(t *testing.T) {
			c, brokers, topic := faults(t, 1)
			group := testenv.Group(t)
			var log syncBuf
			var fetch fetchTracker
			fetch.install(c)
			cfg := holdCfg(brokers, topic, group)
			if mode == "reset-at-end" {
				cfg.ClientOpts = append(cfg.ClientOpts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
			}
			logTo(&log)(&cfg)
			held := make(chan struct{}, 1)
			var signaled sync.Once
			cfg.Handler = func(_ context.Context, r *kgo.Record) error {
				if r.Offset == 1 {
					signaled.Do(func() { held <- struct{}{} })
					return Unavailable(errDown)
				}
				return nil
			}
			stop := run(t, cfg)
			eventually(t, "the first fetch", fetch.atLeast(0))
			testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 0, settles
			eventually(t, "the checkpoint", func() bool {
				return committedAt(t, brokers, group, topic, 0) == 1
			})
			testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 1, held
			<-held
			testenv.Produce(t, brokers,
				&kgo.Record{Topic: topic, Value: []byte("v")}, // 2
				&kgo.Record{Topic: topic, Value: []byte("v")}) // 3
			if err := stop(); err != nil {
				t.Fatalf("Run one: %v", err)
			}
			if got := committedAt(t, brokers, group, topic, 0); got != 1 {
				t.Fatalf("committed %d, want 1", got)
			}
			deleteTo(t, brokers, topic, 2) // retention removes 0 and 1

			fetch.reset()
			h2 := newSkipHandler(-1)
			cfg.Handler = h2.handle
			stop2 := run(t, cfg)
			// Wait for a fetch at or above the log start: the successor
			// resolves the checkpoint against the log before its first fetch
			// completes, so record 4 is appended only after that.
			eventually(t, "the successor's first fetch at the log start", fetch.atLeast(2))
			testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 4
			eventually(t, "the successor's commit", func() bool {
				return committedAt(t, brokers, group, topic, 0) == 5
			})
			if err := stop2(); err != nil {
				t.Fatalf("Run two: %v", err)
			}
			switch mode {
			case "reset-at-end":
				if !h2.saw(4) {
					t.Errorf("successor handled %v, want 4", h2.offsets())
				}
				if h2.saw(2, 3) {
					t.Errorf("successor handled %v, want only 4: an AtEnd reset with a checkpoint below the log start skips the surviving records", h2.offsets())
				}
			case "default":
				if !h2.saw(2, 3, 4) {
					t.Errorf("successor handled %v, want 2 3 4: the default policy resumes at the log start", h2.offsets())
				}
			}
			assertSkipWarned(t, &log, topic, 0, 1, 2)
		})
	}
}
