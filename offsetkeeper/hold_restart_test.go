package offsetkeeper

import (
	"context"
	"slices"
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

// assertOffsets compares the complete handled slice. skipHandler.saw checks
// membership only, so it cannot reject a partial skip or an extra offset.
func assertOffsets(t *testing.T, h *skipHandler, want []int64, why string) {
	t.Helper()
	if got := h.offsets(); !slices.Equal(got, want) {
		t.Errorf("successor handled %v, want %v: %s", got, want, why)
	}
}

// progressState returns one partition's progress state, or "" when it is absent.
func progressState(p *Progress, partition int32) string {
	for _, pp := range p.Snapshot() {
		if pp.Partition == partition {
			return pp.State
		}
	}
	return ""
}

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

// A held (Unavailable) head, a clean stop and a restart in the same group: the
// held record's fate. Under an AtEnd start or reset the first Run pins the
// offset of the record it holds before handling it (guarantee 1), so the
// restart resumes from that checkpoint and redelivers the held record; the
// default policy resumes at the log start and redelivers it too. No mode skips
// it. These pin the current behaviour.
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
			progress := &Progress{}
			cfg.Progress = progress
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
			eventually(t, "the hold to enter", func() bool {
				return progressState(progress, 0) == ProgressUnavailable
			})
			testenv.Produce(t, brokers,
				&kgo.Record{Topic: topic, Value: []byte("v")}, // 1
				&kgo.Record{Topic: topic, Value: []byte("v")}) // 2
			if err := stop(); err != nil {
				t.Fatalf("Run one: %v", err)
			}
			want := int64(0)
			if mode == "default" {
				want = -1
			}
			if got := committedAt(t, brokers, group, topic, 0); got != want {
				t.Fatalf("committed %d, want %d", got, want)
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
				assertOffsets(t, h2, []int64{0, 1, 2, 3}, "the default policy redelivers the held records")
				assertNoSkipWarn(t, &log)
			default:
				assertOffsets(t, h2, []int64{0, 1, 2, 3}, "the first received offset is the checkpoint")
				assertNoSkipWarn(t, &log) // the pin redelivers the held record; no skip warning
			}
		})
	}
}

// A checkpoint below the log start: retention moved the log start past the
// checkpoint, deleting the checkpointed and held records. ConsumeResetOffset(
// AtEnd) starts the successor at the log end and skips the surviving records
// below it. ConsumeStartOffset(AtEnd) is a control: with a checkpoint it does
// not decide, so kgo resumes at the log start, as the default does. All modes
// warn about the resume above the checkpoint, but the warning compares that
// checkpoint with the log start, not the final resume position, and cannot say
// how many surviving records were skipped (docs/CONTRACT.md, Not promised).
// These pin the current behaviour.
func TestHoldRestartBelowLogStart(t *testing.T) {
	for _, mode := range []string{"start-at-end", "reset-at-end", "default"} {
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
			progress := &Progress{}
			cfg.Progress = progress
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
			eventually(t, "the hold to enter", func() bool {
				return progressState(progress, 0) == ProgressUnavailable
			})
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
			// first fetches at checkpoint 1, gets OFFSET_OUT_OF_RANGE, lists
			// offsets, then fetches at the log start. Record 4 is appended only
			// after that second fetch, so an AtEnd position cannot race it.
			eventually(t, "the successor's first fetch at the log start", fetch.atLeast(2))
			testenv.Produce(t, brokers, &kgo.Record{Topic: topic, Value: []byte("v")}) // 4
			eventually(t, "the successor's commit", func() bool {
				return committedAt(t, brokers, group, topic, 0) == 5
			})
			if err := stop2(); err != nil {
				t.Fatalf("Run two: %v", err)
			}
			switch mode {
			case "start-at-end":
				assertOffsets(t, h2, []int64{2, 3, 4}, "start-only AtEnd is a control: with a checkpoint below the log start, kgo resumes at the log start")
			case "reset-at-end":
				assertOffsets(t, h2, []int64{4}, "an AtEnd reset with a checkpoint below the log start skips the surviving records")
			case "default":
				assertOffsets(t, h2, []int64{2, 3, 4}, "the default policy resumes at the log start")
			}
			assertSkipWarned(t, &log, topic, 0, 1, 2)
		})
	}
}
