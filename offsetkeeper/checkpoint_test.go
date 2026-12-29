package offsetkeeper

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// Guarantee 24: a committed offset above the log end stops Run before it reads on
// from somewhere else.

func resetTo(o kgo.Offset) kgo.Opt { return kgo.ConsumeResetOffset(o) }

func seekTo(topic string, at int64) kgo.Opt {
	return kgo.OnPartitionsAssigned(func(_ context.Context, cl *kgo.Client, _ map[string][]int32) {
		cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: at}}})
	})
}

// limited is kversion.Stable with key at most max, or removed when max < 0.
func limited(key kmsg.Key, max int16) *kversion.Versions {
	v := kversion.Stable()
	v.SetMaxKeyVersion(int16(key), max)
	return v
}

// aboveStops runs cfg, which must end by itself with ErrLogReset for partition 0
// of topic, whose checkpoint at is above its end, having handled none of its
// records and moved nothing. kgo's own notice may come on top.
func aboveStops(t *testing.T, cfg Config, at, end int64) {
	t.Helper()
	var log syncBuf
	logTo(&log)(&cfg)
	h := newSkipHandler(-1)
	cfg.Handler = func(ctx context.Context, r *kgo.Record) error {
		if r.Partition == 0 {
			return h.handle(ctx, r)
		}
		return nil
	}
	alone, err := endsAlone(t, cfg, 20*time.Second)
	topic := cfg.Topics[0]
	want := fmt.Sprintf("offsetkeeper: %s/0: the group's committed offset %d is above the log end %d (", topic, at, end)
	if !alone || !errors.Is(err, ErrLogReset) || strings.Count(err.Error(), want) != 1 {
		t.Errorf("Run ended by itself = %v with %v, want ErrLogReset and %q once", alone, err, want)
	}
	if got := h.offsets(); len(got) != 0 {
		t.Errorf("handled %v of the partition, want nothing", got)
	}
	if got := committedAt(t, cfg.Brokers, cfg.Group, topic, 0); got != at {
		t.Errorf("checkpoint %d, want it left at %d", got, at)
	}
	if n := len(log.lines("level=ERROR", "offsetkeeper: log reset", "is above the log end")); n != 1 {
		t.Errorf("%d log reset lines, want 1:\n%s", n, log.String())
	}
}

// logEpoch is the leader epoch at the end of partition 0: Kafka starts at 0,
// Redpanda at 1.
func logEpoch(t *testing.T, brokers []string, topic string) int32 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	return ends[topic][0].LeaderEpoch
}

// Every reset policy, on every path, with and without a leader epoch.
func TestCheckpointAboveEndStopsRun(t *testing.T) {
	for name, tc := range map[string]struct {
		n     int   // records in partition 0
		epoch int32 // of the checkpoint, 5; 0 for the log's own
		opts  []kgo.Opt
	}{
		"default":        {3, -1, nil},
		"empty log":      {0, -1, nil},
		"reset to start": {3, -1, []kgo.Opt{resetTo(kgo.NewOffset().AtStart())}},
		"reset to end":   {3, -1, []kgo.Opt{resetTo(kgo.NewOffset().AtEnd())}},
		"reset exactly":  {3, -1, []kgo.Opt{resetTo(kgo.NewOffset().At(1))}},
		"no reset":       {3, -1, []kgo.Opt{resetTo(kgo.NoResetOffset())}},
		"start at end":   {3, -1, []kgo.Opt{kgo.ConsumeStartOffset(kgo.NewOffset().AtEnd())}},
		"known epoch":    {3, 0, nil},
		"later epoch":    {3, 99, []kgo.Opt{resetTo(kgo.NewOffset().AtEnd())}}, // than the log's
	} {
		for _, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				b := testenv.Brokers(t)
				topic, group := testenv.Topic(t, b, 2), testenv.Group(t)
				testenv.Produce(t, b, append(records(topic, tc.n), &kgo.Record{Topic: topic, Partition: 1})...)
				epoch := tc.epoch
				if epoch == 0 {
					epoch = logEpoch(t, b, topic)
				}
				checkpoint(t, b, group, topic, 0, 5, epoch)
				cfg := streamConfig(b, topic, group, tc.opts...)
				m.set(&cfg)
				aboveStops(t, cfg, 5, int64(tc.n))
			})
		}
	}
	// A seek of the caller's does not vouch for the checkpoint, and kgo then never
	// looks at its epoch.
	for _, to := range []int64{0, 3} {
		for _, m := range pollModes {
			t.Run(fmt.Sprintf("caller seeks to %d/%s", to, m.name), func(t *testing.T) {
				t.Parallel()
				b := testenv.Brokers(t)
				topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
				testenv.Produce(t, b, records(topic, 3)...)
				checkpoint(t, b, group, topic, 0, 5, logEpoch(t, b, topic))
				cfg := streamConfig(b, topic, group, seekTo(topic, to))
				m.set(&cfg)
				aboveStops(t, cfg, 5, 3)
			})
		}
	}
}

// Asked about an epoch it has no record of, a broker answers -1, and kgo keeps the
// offset and later resets it without a notice.
func TestCheckpointAboveEndUndefinedEpoch(t *testing.T) {
	for _, m := range pollModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			c, b, topic := faults(t, 1)
			group := testenv.Group(t)
			testenv.Produce(t, b, records(topic, 3)...)
			checkpoint(t, b, group, topic, 0, 5, 0)
			c.ControlKey(int16(kmsg.OffsetForLeaderEpoch), func(r kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				req := r.(*kmsg.OffsetForLeaderEpochRequest)
				resp := req.ResponseKind().(*kmsg.OffsetForLeaderEpochResponse)
				p := kmsg.NewOffsetForLeaderEpochResponseTopicPartition()
				p.EndOffset, p.LeaderEpoch = -1, -1
				resp.Topics = []kmsg.OffsetForLeaderEpochResponseTopic{{Topic: topic, Partitions: []kmsg.OffsetForLeaderEpochResponseTopicPartition{p}}}
				return resp, nil, true
			})
			cfg := streamConfig(b, topic, group, resetTo(kgo.NewOffset().AtEnd()))
			m.set(&cfg)
			aboveStops(t, cfg, 5, 3)
		})
	}
}

// Whether kgo can check an epoch does not matter, nor in which field an older
// version answers.
func TestCheckpointAboveEndOldVersions(t *testing.T) {
	for name, tc := range map[string]struct {
		broker, client *kversion.Versions
	}{
		"client without OffsetForLeaderEpoch v2": {nil, limited(kmsg.OffsetForLeaderEpoch, 1)},
		"client without OffsetForLeaderEpoch":    {nil, limited(kmsg.OffsetForLeaderEpoch, -1)},
		"broker without OffsetForLeaderEpoch v2": {limited(kmsg.OffsetForLeaderEpoch, 1), nil},
		"ListOffsets v0":                         {nil, limited(kmsg.ListOffsets, 0)},
		"ListOffsets without epochs":             {nil, limited(kmsg.ListOffsets, 3)},
		"OffsetFetch without epochs":             {nil, limited(kmsg.OffsetFetch, 4)},
	} {
		for _, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				var opts []kfake.Opt
				if tc.broker != nil {
					opts = append(opts, kfake.MaxVersions(tc.broker))
				}
				b := kfakeOnly(t, opts...).ListenAddrs()
				topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
				testenv.Produce(t, b, records(topic, 3)...)
				checkpoint(t, b, group, topic, 0, 5, 0)
				cfg := streamConfig(b, topic, group, resetTo(kgo.NewOffset().AtEnd()))
				if tc.client != nil {
					cfg.ClientOpts = append(cfg.ClientOpts, kgo.MaxVersions(tc.client))
				}
				m.set(&cfg)
				aboveStops(t, cfg, 5, 3)
			})
		}
	}
}

// What a check must not stop: a checkpoint the log reaches, wherever it then resumes.
func TestCheckpointInRangeStarts(t *testing.T) {
	for name, tc := range map[string]struct {
		at, del int64
		opts    func(topic string) []kgo.Opt
		want    []int64 // of three records, then a fourth
	}{
		"at the end":      {3, 0, nil, []int64{3}},
		"below the start": {1, 2, nil, []int64{2, 3}},
		"none":            {-1, 0, nil, []int64{0, 1, 2, 3}},
		"caller seeks":    {3, 0, func(topic string) []kgo.Opt { return []kgo.Opt{seekTo(topic, 0)} }, []int64{0, 1, 2, 3}},
		// The group's own offset, above the end, is not where this caller reads from.
		"kept elsewhere": {5, 0, func(topic string) []kgo.Opt {
			return []kgo.Opt{kgo.AdjustFetchOffsetsFn(func(_ context.Context, m map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
				if _, ok := m[topic][0]; ok {
					m[topic][0] = kgo.NewOffset().At(3)
				}
				return m, nil
			})}
		}, []int64{3}},
	} {
		for _, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				b := testenv.Brokers(t)
				topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
				testenv.Produce(t, b, records(topic, 3)...)
				if tc.del > 0 {
					deleteTo(t, b, topic, tc.del)
				}
				if tc.at >= 0 {
					checkpoint(t, b, group, topic, 0, tc.at, -1)
				}
				h := newSkipHandler(-1)
				cfg := streamConfig(b, topic, group)
				if tc.opts != nil {
					cfg.ClientOpts = tc.opts(topic)
				}
				m.set(&cfg)
				cfg.Handler = h.handle
				stop := run(t, cfg)
				testenv.Produce(t, b, records(topic, 1)...)
				testenv.Eventually(t, 20*time.Second, func() bool { return h.saw(tc.want...) }, "every record from the checkpoint on")
				if err := stop(); err != nil {
					t.Errorf("Run = %v", err)
				}
				if got := slices.Sorted(slices.Values(h.offsets())); !slices.Equal(got, tc.want) {
					t.Errorf("handled %v, want %v", got, tc.want)
				}
			})
		}
	}
}

// endCheck's rules, one partition with the offset 5.
func TestEndCheck(t *testing.T) {
	const refused, none = -1, -2 // none: a reply without the partition
	for name, tc := range map[string]struct {
		replies []int64
		settled int   // after so many replies; 0 for never
		low     int64 // the end Run stops on; -1 for none
	}{
		"no reply":                    {nil, 0, -1},
		"at the end":                  {[]int64{5}, 1, -1},
		"below the end":               {[]int64{9}, 1, -1},
		"low once":                    {[]int64{3}, 0, 3},
		"low three times":             {[]int64{3, 3, 3}, 3, 3},
		"an empty log":                {[]int64{0, 0, 0}, 3, 0},
		"the last low end is named":   {[]int64{3, 4, 2}, 3, 2},
		"low, then fine":              {[]int64{3, 5}, 2, -1},
		"low twice, then fine":        {[]int64{3, 3, 5}, 3, -1},
		"fine, then low":              {[]int64{5, 3, 3, 3}, 1, -1},
		"refused once":                {[]int64{refused}, 0, -1},
		"refused three times":         {[]int64{refused, refused, refused}, 3, -1},
		"low, then refused":           {[]int64{3, refused, refused}, 3, 3},
		"refused, then low":           {[]int64{refused, refused, 3}, 3, 3},
		"refused, then fine":          {[]int64{refused, 5}, 2, -1},
		"no answers":                  {[]int64{none, none, none, none}, 0, -1},
		"low, then no answers":        {[]int64{3, none, none, none}, 0, 3},
		"low among no answers":        {[]int64{none, 3, none, 3, none, 3}, 6, 3},
		"a late low after refusals":   {[]int64{refused, refused, refused, 3}, 3, 3},
		"a late fine after refusals":  {[]int64{refused, refused, refused, 5}, 3, -1},
		"a late fine after low ends":  {[]int64{3, 3, 3, 5}, 3, -1},
		"a late low, fine in between": {[]int64{3, refused, 5, 3}, 3, -1},
	} {
		t.Run(name, func(t *testing.T) {
			tp, other := topicPart{"t", 0}, topicPart{"t", 1}
			c := newEndCheck(map[topicPart]int64{tp: 5, other: 5})
			settled := 0
			for i, end := range tc.replies {
				ends := map[topicPart]int64{other: 5}
				if end != none {
					ends[tp] = end
				}
				c.judge(ends)
				if settled == 0 && c.settled(tp) {
					settled = i + 1
				}
			}
			if settled != tc.settled {
				t.Errorf("settled after reply %d, want %d", settled, tc.settled)
			}
			errs := c.errs()
			if want := fmt.Sprintf("offsetkeeper: t/0: the group's committed offset 5 is above the log end %d ", tc.low); tc.low >= 0 && (len(errs) != 1 || !errors.Is(errs[0], ErrLogReset) || !strings.HasPrefix(errs[0].Error(), want)) {
				t.Errorf("errors %v, want one with %q", errs, want)
			}
			if tc.low < 0 && len(errs) > 0 {
				t.Errorf("errors %v, want none", errs)
			}
		})
	}
}

// endsAnswer answers ListOffsets(latest) of c: answer gets the ask's number, from
// 1, and the partition, and returns its end, a code, or false to leave the
// partition out. asks counts them.
func endsAnswer(c *kfake.Cluster, answer func(ask, partition int32) (end int64, code *kerr.Error, ok bool)) (asks *atomic.Int32) {
	asks = &atomic.Int32{}
	c.ControlKey(int16(kmsg.ListOffsets), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.ListOffsetsRequest)
		if req.Topics[0].Partitions[0].Timestamp != -1 {
			return nil, nil, false
		}
		n := asks.Add(1)
		resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
		for _, t := range req.Topics {
			rt := kmsg.NewListOffsetsResponseTopic()
			rt.Topic = t.Topic
			for _, p := range t.Partitions {
				end, code, ok := answer(n, p.Partition)
				if !ok {
					continue
				}
				rp := kmsg.NewListOffsetsResponseTopicPartition()
				if rp.Partition, rp.Offset = p.Partition, end; code != nil {
					rp.ErrorCode, rp.Offset = code.Code, -1
				}
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})
	return asks
}

// A partition is judged by its own answers alone. Both checkpoints are 3, and the
// log ends there: only the scripted answers say otherwise.
func TestCheckpointAnswers(t *testing.T) {
	t.Parallel()
	low := func(p, want int32) (int64, *kerr.Error, bool) {
		if p == want {
			return 1, nil, true
		}
		return 3, nil, true
	}
	refused := kerr.TopicAuthorizationFailed
	// away is a leader election: no end for the first five asks.
	away := func(code *kerr.Error, then func(ask, p int32) (int64, *kerr.Error, bool)) func(ask, p int32) (int64, *kerr.Error, bool) {
		return func(ask, p int32) (int64, *kerr.Error, bool) {
			if ask <= 5 {
				return 0, code, true
			}
			return then(ask, p)
		}
	}
	for name, tc := range map[string]struct {
		answer func(ask, p int32) (int64, *kerr.Error, bool)
		asks   int32   // 0: as many as fit
		stops  []int32 // partitions named; none: Run starts
	}{
		// Each is low once and fine once, and the last answer of the poll is low.
		"low in turn": {func(ask, p int32) (int64, *kerr.Error, bool) { return low(p, ask%2) }, 2, nil},
		"low, then fine": {func(ask, p int32) (int64, *kerr.Error, bool) {
			if ask < 3 {
				return low(p, 0)
			}
			return 3, nil, true
		}, 3, nil},
		"low":      {func(_, p int32) (int64, *kerr.Error, bool) { return low(p, 0) }, 3, []int32{0}},
		"both low": {func(_, _ int32) (int64, *kerr.Error, bool) { return 1, nil, true }, 3, []int32{0, 1}},
		"low, then an error": {func(ask, p int32) (int64, *kerr.Error, bool) {
			if ask > 1 && p == 0 {
				return 0, refused, true
			}
			return low(p, 0)
		}, 3, []int32{0}},
		"low, then left out": {func(ask, p int32) (int64, *kerr.Error, bool) {
			end, _, _ := low(p, 0)
			return end, nil, ask == 1 || p == 1
		}, 0, []int32{0}},
		"an error, then low": {func(ask, p int32) (int64, *kerr.Error, bool) {
			if ask < 3 {
				return 0, refused, true
			}
			return low(p, 1)
		}, 3, []int32{1}},
		"only errors":                     {func(_, _ int32) (int64, *kerr.Error, bool) { return 0, refused, true }, 3, nil},
		"offsets not available, then low": {away(kerr.OffsetNotAvailable, func(_, p int32) (int64, *kerr.Error, bool) { return low(p, 0) }), 8, []int32{0}},
		"no leader, then fine":            {away(kerr.LeaderNotAvailable, func(_, p int32) (int64, *kerr.Error, bool) { return low(p, -1) }), 6, nil},
		"low once, then no leader": {func(ask, p int32) (int64, *kerr.Error, bool) {
			if ask > 1 && p == 0 {
				return 0, kerr.OffsetNotAvailable, true
			}
			return low(p, 0)
		}, 0, []int32{0}},
		"never a leader": {func(_, _ int32) (int64, *kerr.Error, bool) { return 0, kerr.OffsetNotAvailable, true }, 0, nil},
	} {
		for i, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				c, b, topic := faults(t, 2)
				group := testenv.Group(t)
				for p := range int32(2) {
					for range 3 {
						testenv.Produce(t, b, &kgo.Record{Topic: topic, Partition: p})
					}
					checkpoint(t, b, group, topic, p, 3, int32(i%2)-1) // known or not, the epoch decides nothing
				}
				asks := endsAnswer(c, tc.answer)
				var handled atomic.Int32
				cfg := streamConfig(b, topic, group)
				m.set(&cfg)
				cfg.Handler = func(context.Context, *kgo.Record) error { handled.Add(1); return nil }
				wait, stop := ending(t, cfg)
				if tc.stops == nil {
					eventually(t, "every ask", func() bool { return asks.Load() >= tc.asks })
					testenv.Produce(t, b, &kgo.Record{Topic: topic}, &kgo.Record{Topic: topic, Partition: 1})
					eventually(t, "both new records", func() bool { return handled.Load() == 2 })
					if err := stop(); err != nil {
						t.Errorf("Run = %v, want it to start", err)
					}
				} else {
					err := wait()
					for p := range int32(2) {
						if named := err != nil && strings.Contains(err.Error(), fmt.Sprintf("%s/%d: the group's committed offset 3 is above the log end 1 ", topic, p)); named != slices.Contains(tc.stops, p) {
							t.Errorf("Run = %v, names partition %d = %v", err, p, named)
						}
					}
					if !errors.Is(err, ErrLogReset) {
						t.Errorf("Run = %v, want ErrLogReset", err)
					}
				}
				if n := asks.Load(); n != tc.asks && (tc.asks != 0 || n < 3) {
					t.Errorf("%d asks, want %d (0: 3 or more)", n, tc.asks)
				}
			})
		}
	}
}

// Two partitions of one leader, or of two, do not share a fate: what one answered
// counts at once, whatever the other makes the client ask again. Every log ends at 3.
func TestCheckpointMixedAnswers(t *testing.T) {
	t.Parallel()
	refused, moved := kerr.TopicAuthorizationFailed, kerr.NotLeaderForPartition
	type script func(nth int32) (int64, *kerr.Error) // the partition's nth answer, from 1
	for name, tc := range map[string]struct {
		leaders int
		at      int64         // partition 0's checkpoint; partition 1's is 3
		backoff time.Duration // between franz-go's own retries
		p0, p1  script
		stops   bool
	}{
		// The one low end is lost if the leader change of partition 1 repeats the request.
		"low beside a leader change": {1, 5, 250 * time.Millisecond, func(n int32) (int64, *kerr.Error) {
			if n <= 3 {
				return 3, nil
			}
			return -1, kerr.OffsetNotAvailable
		}, func(n int32) (int64, *kerr.Error) {
			if n <= 3 {
				return -1, moved
			}
			return 3, nil
		}, true},
		// The good end is lost the same way, and the low one after it then stops Run.
		"fine beside a leader change": {1, 3, 250 * time.Millisecond, func(n int32) (int64, *kerr.Error) {
			switch n {
			case 1:
				return 3, nil
			case 2:
				return 2, nil
			}
			return -1, refused
		}, func(n int32) (int64, *kerr.Error) {
			if n == 1 {
				return -1, moved
			}
			return 3, nil
		}, false},
		// The low end must not wait for the other leader's retry, nor be dropped after
		// the refusals that follow it.
		"low beside a slow leader": {2, 5, 4 * time.Second, func(n int32) (int64, *kerr.Error) {
			if n == 1 {
				return 3, nil
			}
			return -1, refused
		}, func(n int32) (int64, *kerr.Error) {
			if n == 1 {
				return -1, moved
			}
			return 3, nil
		}, true},
	} {
		for _, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				c := kfakeOnly(t, kfake.NumBrokers(tc.leaders))
				b := c.ListenAddrs()
				topic, group := testenv.Topic(t, b, 2), testenv.Group(t)
				for p := range int32(2) {
					if err := c.MoveTopicPartition(topic, p, p%int32(tc.leaders)); err != nil {
						t.Fatal(err)
					}
					for range 3 {
						testenv.Produce(t, b, &kgo.Record{Topic: topic, Partition: p})
					}
				}
				checkpoint(t, b, group, topic, 0, tc.at, -1)
				checkpoint(t, b, group, topic, 1, 3, -1)
				var nth [2]atomic.Int32
				endsAnswer(c, func(_, p int32) (int64, *kerr.Error, bool) {
					end, code := []script{tc.p0, tc.p1}[p](nth[p].Add(1))
					return end, code, true
				})
				cfg := streamConfig(b, topic, group, resetTo(kgo.NewOffset().AtEnd()),
					kgo.RetryBackoffFn(func(int) time.Duration { return tc.backoff }))
				m.set(&cfg)
				alone, err := endsAlone(t, cfg, checkpointTimeout+3*time.Second)
				if alone != tc.stops || errors.Is(err, ErrLogReset) != tc.stops {
					t.Errorf("Run ended by itself = %v with %v after %d and %d answers, want ErrLogReset = %v", alone, err, nth[0].Load(), nth[1].Load(), tc.stops)
				}
			})
		}
	}
}

// A leader that does not answer costs the partitions of the others none of their
// asks: one low end, put right at the next ask, stops nobody.
func TestCheckpointSilentNeighbour(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		low  int32 // so many answers of the other leader are low
		stop bool
	}{{"low once", 1, false}, {"low", 1000, true}} {
		for _, m := range pollModes {
			t.Run(tc.name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				group := testenv.Group(t)
				c := kfakeOnly(t, kfake.NumBrokers(3))
				b, co := c.ListenAddrs(), c.CoordinatorFor(group)
				topic := testenv.Topic(t, b, 2)
				for p := range int32(2) { // partition 0's leader is the silent one
					if err := c.MoveTopicPartition(topic, p, (co+1+p)%3); err != nil {
						t.Fatal(err)
					}
					for range 3 {
						testenv.Produce(t, b, &kgo.Record{Topic: topic, Partition: p})
					}
					checkpoint(t, b, group, topic, p, 3, -1)
				}
				free := make(chan struct{})
				release := sync.OnceFunc(func() { close(free) })
				t.Cleanup(release)
				var asks atomic.Int32
				c.ControlKey(int16(kmsg.ListOffsets), func(r kmsg.Request) (kmsg.Response, error, bool) {
					c.KeepControl()
					req := r.(*kmsg.ListOffsetsRequest)
					if req.Topics[0].Partitions[0].Partition == 0 {
						c.SleepControl(func() { <-free })
						return nil, nil, false
					}
					if asks.Add(1) > tc.low {
						return nil, nil, false // the truth
					}
					resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
					p := kmsg.NewListOffsetsResponseTopicPartition()
					p.Partition, p.Offset = 1, 2
					resp.Topics = []kmsg.ListOffsetsResponseTopic{{Topic: topic, Partitions: []kmsg.ListOffsetsResponseTopicPartition{p}}}
					return resp, nil, true
				})
				var handled atomic.Int32
				cfg := streamConfig(b, topic, group)
				m.set(&cfg)
				cfg.Handler = func(_ context.Context, r *kgo.Record) error { handled.Add(1 + r.Partition*100); return nil }
				wait, stop := ending(t, cfg)
				if tc.stop {
					if err := wait(); !errors.Is(err, ErrLogReset) || !strings.Contains(err.Error(), topic+"/1: ") || strings.Contains(err.Error(), topic+"/0: ") {
						t.Errorf("Run = %v, want ErrLogReset for partition 1 alone", err)
					}
					return
				}
				testenv.Produce(t, b, &kgo.Record{Topic: topic, Partition: 1})
				testenv.Eventually(t, 3*checkpointTimeout, func() bool { return handled.Load() >= 101 }, "the new record of the healthy partition")
				release()
				if err := stop(); err != nil {
					t.Errorf("Run = %v, want it to start", err)
				}
			})
		}
	}
}

// The leader the client knows is not the leader any more, and says so or nothing at
// all: the new one is found and decides.
func TestCheckpointLeaderMoves(t *testing.T) {
	t.Parallel()
	for _, silent := range []bool{false, true} {
		for at, stops := range map[int64]bool{3: false, 5: true} {
			for _, m := range pollModes {
				t.Run(fmt.Sprintf("silent=%v/checkpoint %d/%s", silent, at, m.name), func(t *testing.T) {
					t.Parallel()
					group := testenv.Group(t)
					c := kfakeOnly(t, kfake.NumBrokers(3))
					b, co := c.ListenAddrs(), c.CoordinatorFor(group)
					topic, old := testenv.Topic(t, b, 1), (co+1)%3
					if err := c.MoveTopicPartition(topic, 0, old); err != nil {
						t.Fatal(err)
					}
					testenv.Produce(t, b, records(topic, 3)...)
					checkpoint(t, b, group, topic, 0, at, -1)
					free := make(chan struct{})
					release := sync.OnceFunc(func() { close(free) })
					t.Cleanup(release)
					var moved, asked atomic.Bool
					c.ControlKey(int16(kmsg.OffsetFetch), func(kmsg.Request) (kmsg.Response, error, bool) {
						c.KeepControl()
						if moved.CompareAndSwap(false, true) { // after the client learned of the old leader
							go func() { _ = c.MoveTopicPartition(topic, 0, (co+2)%3) }()
						}
						return nil, nil, false
					})
					c.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
						c.KeepControl()
						if c.CurrentNode() == old {
							asked.Store(true)
							if silent {
								c.SleepControl(func() { <-free })
							}
						}
						return nil, nil, false
					})
					h := newSkipHandler(-1)
					cfg := streamConfig(b, topic, group, resetTo(kgo.NewOffset().AtEnd()))
					m.set(&cfg)
					cfg.Handler = h.handle
					wait, stop := ending(t, cfg)
					if stops {
						if err := wait(); !errors.Is(err, ErrLogReset) {
							t.Errorf("Run = %v, want ErrLogReset", err)
						}
					} else {
						testenv.Produce(t, b, records(topic, 1)...)
						eventually(t, "the new record", func() bool { return h.saw(3) })
						if err := stop(); err != nil {
							t.Errorf("Run = %v, want it to start", err)
						}
					}
					if !asked.Load() {
						t.Log("the client learned of the new leader first: the old one was not asked")
					}
				})
			}
		}
	}
}

// Asks sent side by side while a leader takes its time are one look at its log,
// not three.
func TestCheckpointSlowLeader(t *testing.T) {
	t.Parallel()
	c, b, topic := faults(t, 1)
	group := testenv.Group(t)
	testenv.Produce(t, b, records(topic, 3)...)
	checkpoint(t, b, group, topic, 0, 3, -1)
	from := time.Now()
	c.ControlKey(int16(kmsg.ListOffsets), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-time.After(time.Until(from.Add(3 * time.Second))) }) // a broker that just came up
		if time.Since(from) > 3100*time.Millisecond {
			return nil, nil, false
		}
		resp := r.ResponseKind().(*kmsg.ListOffsetsResponse)
		p := kmsg.NewListOffsetsResponseTopicPartition()
		p.Offset = 2
		resp.Topics = []kmsg.ListOffsetsResponseTopic{{Topic: topic, Partitions: []kmsg.ListOffsetsResponseTopicPartition{p}}}
		return resp, nil, true
	})
	h := newSkipHandler(-1)
	cfg := streamConfig(b, topic, group)
	cfg.Handler = h.handle
	stop := run(t, cfg)
	testenv.Produce(t, b, records(topic, 1)...)
	eventually(t, "the new record", func() bool { return h.saw(3) })
	if err := stop(); err != nil {
		t.Errorf("Run = %v, want it to start", err)
	}
}

// silentLeader holds records, and a checkpoint at, in partition 0 of a topic whose
// leader answers no ListOffsets until release. It is not the group's coordinator,
// whose connection the held request would block for the commit and the leave too.
// asked waits for the first one.
func silentLeader(t *testing.T, group string, n int, at int64) (b []string, topic string, asked, release func()) {
	t.Helper()
	c := kfakeOnly(t, kfake.NumBrokers(2))
	b = c.ListenAddrs()
	topic = testenv.Topic(t, b, 1)
	if err := c.MoveTopicPartition(topic, 0, 1-c.CoordinatorFor(group)); err != nil {
		t.Fatal(err)
	}
	testenv.Produce(t, b, records(topic, n)...)
	checkpoint(t, b, group, topic, 0, at, -1)
	ch, free := make(chan struct{}), make(chan struct{})
	first := sync.OnceFunc(func() { close(ch) })
	release = sync.OnceFunc(func() { close(free) })
	t.Cleanup(release)
	c.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { first(); <-free })
		return nil, nil, false
	})
	asked = func() {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(20 * time.Second):
			t.Fatal("no leader was asked")
		}
	}
	return b, topic, asked, release
}

// A leader that does not answer delays the start and does not prevent it. A
// cancel does not wait for it.
func TestCheckpointUnanswered(t *testing.T) {
	t.Parallel()
	for _, m := range pollModes {
		for _, cancelled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cancelled=%v", m.name, cancelled), func(t *testing.T) {
				t.Parallel()
				group := testenv.Group(t)
				b, topic, asked, _ := silentLeader(t, group, 4, 3)
				h := newSkipHandler(-1)
				cfg := streamConfig(b, topic, group)
				m.set(&cfg)
				cfg.Handler = h.handle
				stop := run(t, cfg)
				asked()
				from := time.Now()
				if cancelled {
					if err := stop(); err != nil || time.Since(from) > checkpointTimeout/2 {
						t.Errorf("Run = %v, %s after the cancel", err, time.Since(from))
					}
					return
				}
				testenv.Eventually(t, 3*checkpointTimeout, func() bool { return h.saw(3) }, "the record at the checkpoint")
				if d := time.Since(from); d < checkpointTimeout-time.Second || d > checkpointTimeout+2*time.Second {
					t.Errorf("read on after %s, want about %s", d, checkpointTimeout)
				}
				if err := stop(); err != nil {
					t.Errorf("Run = %v", err)
				}
			})
		}
	}
}

// A rebalance that interrupts the check does not end it: a cooperative member keeps
// the partition and kgo fetches its offset, and so checks it, again.
func TestCheckpointInterruptedByRebalance(t *testing.T) {
	group := testenv.Group(t)
	b, topic, asked, release := silentLeader(t, group, 3, 5)
	cfg := streamConfig(b, topic, group, resetTo(kgo.NewOffset().AtEnd()), kgo.HeartbeatInterval(200*time.Millisecond))
	wait, _ := ending(t, cfg)
	asked()
	other, err := kgo.NewClient(kgo.SeedBrokers(b...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	eventually(t, "the second member to join", func() bool { _, gen := other.GroupMetadata(); return gen > 0 })
	release()
	if err := wait(); !errors.Is(err, ErrLogReset) {
		t.Errorf("Run = %v, want ErrLogReset", err)
	}
}

// Another client can carry our callback: Client.Opts returns it, and its group is
// not this Run's. A recreated topic is not read any more (guarantee 17).
func TestCheckpointNotRead(t *testing.T) {
	_, b, topic := faults(t, 1)
	var log syncBuf
	cfg := streamConfig(b, topic, testenv.Group(t))
	logTo(&log)(&cfg)
	w := startEngine(t, cfg, nil)
	other, err := kgo.NewClient(kgo.SeedBrokers(b...))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	resp := kmsg.NewPtrOffsetFetchResponse()
	p := kmsg.NewOffsetFetchResponseGroupTopicPartition()
	p.Offset = 5
	resp.Groups = []kmsg.OffsetFetchResponseGroup{{Topics: []kmsg.OffsetFetchResponseGroupTopic{{Topic: topic, Partitions: []kmsg.OffsetFetchResponseGroupTopicPartition{p}}}}}
	if err := w.onOffsetsFetched(t.Context(), other, resp); err != nil || w.failure() != nil {
		t.Errorf("another client's offset: %v, failure %v; want neither", err, w.failure())
	}
	w.recreated[topic] = true
	if err := w.onOffsetsFetched(t.Context(), w.cl, resp); err != nil || w.failure() != nil {
		t.Errorf("a recreated topic: %v, failure %v; want neither", err, w.failure())
	}
	delete(w.recreated, topic)
	for range 2 { // a rebalance before Run has ended checks again
		if err := w.onOffsetsFetched(t.Context(), w.cl, resp); err != nil || !errors.Is(w.failure(), ErrLogReset) {
			t.Errorf("our own: %v, failure %v; want ErrLogReset", err, w.failure())
		}
	}
	if n := len(log.lines("level=ERROR", "offsetkeeper: log reset")); n != 1 {
		t.Errorf("%d log reset lines, want 1", n)
	}
}

// logHook calls itself with each log line's message.
type logHook func(msg string)

func (h logHook) Enabled(context.Context, slog.Level) bool { return true }
func (h logHook) Handle(_ context.Context, r slog.Record) error {
	h(r.Message)
	return nil
}
func (h logHook) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h logHook) WithGroup(string) slog.Handler      { return h }

// The check can end before a batch Run's first poll, whose loop then never starts.
func TestCheckpointAboveEndBeforeTheFirstPoll(t *testing.T) {
	b := testenv.Brokers(t)
	topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
	checkpoint(t, b, group, topic, 0, 5, -1)
	cfg := streamConfig(b, topic, group)
	pollModes[2].set(&cfg)
	reset := make(chan struct{})
	cfg.Logger = slog.New(logHook(func(msg string) {
		switch {
		case msg == "offsetkeeper: log reset":
			close(reset)
		case strings.Contains(msg, "keeps the batch path"): // logged last before the loop
			select {
			case <-reset:
			case <-time.After(20 * time.Second):
				t.Error("no log reset while Run waited to poll")
			}
		}
	}))
	if alone, err := endsAlone(t, cfg, 25*time.Second); !alone || !errors.Is(err, ErrLogReset) {
		t.Errorf("Run ended by itself = %v with %v, want ErrLogReset", alone, err)
	}
}

// atClose is a kgo hook that calls itself with Run's worker while its client closes,
// standing for a check that ends only then.
type atClose func(*worker)

func (f atClose) OnClientClosed(cl *kgo.Client) {
	for _, h := range cl.OptValue(kgo.WithHooks).([]kgo.Hook) {
		if ours, ok := h.(selectHook); ok {
			f(ours.w)
		}
	}
}

// Whatever else ends Run, before or after the check, its error has the reset, once:
// the caller must not restart on the other cause alone.
func TestLogResetJoinsEveryError(t *testing.T) {
	t.Parallel()
	const above = "the group's committed offset 5 is above the log end 3 "
	late := kgo.WithHooks(atClose(func(w *worker) {
		w.failResets([]error{fmt.Errorf("offsetkeeper: t/0: %s(%w)", above, ErrLogReset)})
	}))
	for name, tc := range map[string]struct {
		at    int64
		dlq   string
		opts  []kgo.Opt
		cause error // beside ErrLogReset; nil for none
	}{
		"reset, then a missing DLQ":   {5, "missing", nil, kerr.UnknownTopicOrPartition},
		"a missing DLQ, then a reset": {-1, "missing", []kgo.Opt{late}, kerr.UnknownTopicOrPartition},
		"a cancel, then a reset":      {-1, "", []kgo.Opt{late}, nil},
		"a reset, then another":       {5, "", []kgo.Opt{late}, nil},
	} {
		for _, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				_, b, topic := faults(t, 1)
				group := testenv.Group(t)
				testenv.Produce(t, b, records(topic, 3)...)
				if tc.at >= 0 {
					checkpoint(t, b, group, topic, 0, tc.at, -1)
				}
				cfg := streamConfig(b, topic, group, tc.opts...)
				m.set(&cfg)
				cfg.DLQTopic = tc.dlq
				limit := 5 * time.Second
				if tc.at < 0 && tc.dlq == "" { // only the cancel ends it
					limit = time.Second
				}
				_, err := endsAlone(t, cfg, limit)
				if !errors.Is(err, ErrLogReset) || tc.cause != nil && !errors.Is(err, tc.cause) {
					t.Errorf("Run = %v, want ErrLogReset and %v", err, tc.cause)
				}
				want := 1
				if tc.at >= 0 && tc.opts != nil {
					want = 2 // two partitions, by their names
				}
				if n := strings.Count(fmt.Sprint(err), above); n != want {
					t.Errorf("Run = %v names the reset %d times, want %d", err, n, want)
				}
			})
		}
	}
}

// A partition that arrives in mid-run stops Run too, and what the member settled
// of the others is committed first.
func TestCheckpointAboveEndMidRun(t *testing.T) {
	t.Parallel()
	for _, m := range pollModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			b := testenv.Brokers(t)
			topic, group := testenv.Topic(t, b, 2), testenv.Group(t)
			var balancer []kgo.Opt // that of the mode, so that both can share the group
			var probe Config
			m.set(&probe)
			balancer = append(balancer, probe.ClientOpts...)
			// The first member takes both partitions and gives one up to Run.
			other, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(b...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
				kgo.DisableAutoCommit(), kgo.HeartbeatInterval(300 * time.Millisecond)}, balancer...)...)
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			go func() {
				for ctx.Err() == nil && !other.PollFetches(ctx).IsClientClosed() {
				}
			}()
			member := func() bool { id, gen := other.GroupMetadata(); return id != "" && gen > 0 }
			testenv.Eventually(t, 20*time.Second, member, "the first member to join")
			var mu sync.Mutex
			handled := map[int32]int64{}
			cfg := streamConfig(b, topic, group, kgo.HeartbeatInterval(300*time.Millisecond))
			m.set(&cfg)
			cfg.Handler = func(_ context.Context, r *kgo.Record) error {
				mu.Lock()
				defer mu.Unlock()
				handled[r.Partition] = r.Offset + 1
				return nil
			}
			wait, _ := ending(t, cfg)
			mine := func() map[int32]int64 { mu.Lock(); defer mu.Unlock(); return maps.Clone(handled) }
			testenv.Eventually(t, 25*time.Second, func() bool {
				testenv.Produce(t, b, &kgo.Record{Topic: topic}, &kgo.Record{Topic: topic, Partition: 1})
				return len(mine()) == 1
			}, "Run to handle records of one partition")
			var ours int32
			for ours = range mine() {
			}
			theirs := 1 - ours
			// Only a member of a live group may commit for it.
			other.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{topic: {theirs: {Epoch: -1, Offset: 1 << 20}}},
				func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
					if err == nil {
						err = kerr.ErrorForCode(resp.Topics[0].Partitions[0].ErrorCode)
					}
					if err != nil {
						t.Errorf("commit above the end: %v", err)
					}
				})
			_ = other.LeaveGroupContext(ctx)
			if err := wait(); !errors.Is(err, ErrLogReset) || !strings.Contains(err.Error(), fmt.Sprintf("%s/%d: ", topic, theirs)) || strings.Contains(err.Error(), fmt.Sprintf("%s/%d: ", topic, ours)) {
				t.Errorf("Run = %v, want ErrLogReset for partition %d alone", err, theirs)
			}
			at := testenv.Committed(t, b, group, topic)
			if got := mine(); at[ours] != got[ours] || at[theirs] != 1<<20 {
				t.Errorf("checkpoints %v after handling %v of partition %d, want that and the other left alone", at, got, ours)
			}
		})
	}
}

// With the check replaced by a caller's callback, a poll that resumes below the
// checkpoint still tells, if it returns a record.
func TestResumedBelowCheckpointStopsRun(t *testing.T) {
	t.Parallel()
	mine := kgo.OnOffsetsFetched(func(context.Context, *kgo.Client, *kmsg.OffsetFetchResponse) error { return nil })
	keep := kgo.AdjustFetchOffsetsFn(func(_ context.Context, m map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
		return m, nil
	})
	for name, opt := range map[string]kgo.Opt{"own callback": mine, "adjust keeps it": keep} {
		for _, m := range pollModes {
			t.Run(name+"/"+m.name, func(t *testing.T) {
				t.Parallel()
				b := testenv.Brokers(t)
				topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
				testenv.Produce(t, b, records(topic, 3)...)
				checkpoint(t, b, group, topic, 0, 5, -1)
				cfg := streamConfig(b, topic, group, opt)
				m.set(&cfg)
				aboveStops(t, cfg, 5, 3)
			})
		}
	}
	// Not promised (CONTRACT.md): with nothing to read below the end no poll tells.
	for _, m := range pollModes {
		t.Run("idle at the end/"+m.name, func(t *testing.T) {
			t.Parallel()
			b := testenv.Brokers(t)
			topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
			testenv.Produce(t, b, records(topic, 3)...)
			checkpoint(t, b, group, topic, 0, 5, -1)
			cfg := streamConfig(b, topic, group, mine, resetTo(kgo.NewOffset().AtEnd()))
			m.set(&cfg)
			if alone, err := endsAlone(t, cfg, 3*time.Second); alone || err != nil {
				t.Errorf("Run ended by itself = %v with %v: promise it", alone, err)
			}
		})
	}
}

// watermarked is a poll of partition 0 from offset from, under watermark hwm.
func watermarked(topic string, from, hwm int64) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{{HighWatermark: hwm, Records: []*kgo.Record{{Topic: topic, Offset: from}}}}}}}}
}

// Below the checkpoint, only the leader's word stops Run: a follower's watermark
// lags, and a seek back stays under a good one.
func TestResumedAsksTheLeader(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		at, from, hwm int64
		again         bool        // the era already received records
		code          *kerr.Error // the leader's answer; nil for the end, 3
		asks          int32
		stops         bool
	}{
		"above the end":        {5, 0, 3, false, nil, 3, true},
		"a lagging follower":   {3, 0, 2, false, nil, 1, false},
		"and no leader's word": {3, 0, 2, false, kerr.TopicAuthorizationFailed, 3, false},
		"a seek back":          {3, 0, 3, false, nil, 0, false},
		"an unknown watermark": {5, 0, -1, false, nil, 0, false},
		"a zero watermark":     {5, 0, 0, false, nil, 0, false},
		"a later poll":         {5, 1, 3, true, nil, 0, false}, // sealResets has that case
	} {
		t.Run(name, func(t *testing.T) {
			c, b, topic := faults(t, 1)
			group := testenv.Group(t)
			testenv.Produce(t, b, records(topic, 3)...)
			checkpoint(t, b, group, topic, 0, tc.at, -1)
			hold := kgo.OnOffsetsFetched(func(context.Context, *kgo.Client, *kmsg.OffsetFetchResponse) error { return nil })
			w := startEngine(t, streamConfig(b, topic, group, hold), nil)
			eventually(t, "the checkpoint in the client", func() bool { return w.cl.CommittedOffsets()[topic][0].Offset == tc.at })
			asks := endsAnswer(c, func(int32, int32) (int64, *kerr.Error, bool) { return 3, tc.code, true })
			if tc.again {
				w.admit(watermarked(topic, 0, 0))
			}
			w.admit(watermarked(topic, tc.from, tc.hwm))
			if err := w.failure(); errors.Is(err, ErrLogReset) != tc.stops {
				t.Errorf("failure %v, want a stop = %v", err, tc.stops)
			}
			if n := asks.Load(); n != tc.asks {
				t.Errorf("%d asks, want %d", n, tc.asks)
			}
		})
	}
	// Guarantee 17 covers a topic whose id changed: it stops, and Run goes on.
	for name, poll := range map[string]func(*worker, kgo.Fetches) kgo.Fetches{
		"a recreated topic": func(w *worker, f kgo.Fetches) kgo.Fetches { w.recreated[f[0].Topics[0].Topic] = true; return f },
		"two topic ids": func(_ *worker, f kgo.Fetches) kgo.Fetches {
			other := watermarked(f[0].Topics[0].Topic, 1, 3)
			f[0].Topics[0].TopicID, other[0].Topics[0].TopicID = [16]byte{1}, [16]byte{2}
			return append(f, other...)
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, b, topic := faults(t, 1)
			group := testenv.Group(t)
			checkpoint(t, b, group, topic, 0, 5, -1)
			hold := kgo.OnOffsetsFetched(func(context.Context, *kgo.Client, *kmsg.OffsetFetchResponse) error { return nil })
			w := startEngine(t, streamConfig(b, topic, group, hold), nil)
			eventually(t, "the checkpoint in the client", func() bool { return w.cl.CommittedOffsets()[topic][0].Offset == 5 })
			asks := endsAnswer(c, func(int32, int32) (int64, *kerr.Error, bool) { return 3, nil, true })
			w.admit(poll(w, watermarked(topic, 0, 3)))
			if err := w.failure(); err != nil || asks.Load() != 0 {
				t.Errorf("failure %v after %d asks, want none", err, asks.Load())
			}
		})
	}
	t.Run("batch, a later poll", func(t *testing.T) { // no eras there: every poll is looked at
		c, b, topic := faults(t, 1)
		group := testenv.Group(t)
		testenv.Produce(t, b, records(topic, 3)...)
		checkpoint(t, b, group, topic, 0, 3, -1)
		cfg := streamConfig(b, topic, group)
		staleModes[2].set(&cfg)
		w := startEngine(t, cfg, nil)
		eventually(t, "the checkpoint in the client", func() bool { return w.cl.CommittedOffsets()[topic][0].Offset == 3 })
		endsAnswer(c, func(int32, int32) (int64, *kerr.Error, bool) { return 2, nil, true })
		w.checkResumed(watermarked(topic, 3, 4), nil)
		if err := w.failure(); err != nil {
			t.Fatalf("failure %v after a good poll", err)
		}
		w.checkResumed(watermarked(topic, 0, 2), nil)
		if err := w.failure(); !errors.Is(err, ErrLogReset) {
			t.Errorf("failure %v, want ErrLogReset", err)
		}
	})
}

// Not promised (CONTRACT.md): every start stops while the log is short, whoever
// owns the partition, but once the log has outgrown the checkpoint nothing tells,
// and the records written below it are skipped.
func TestRegrownLogIsNotDetected(t *testing.T) {
	for _, m := range pollModes {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			b := testenv.Brokers(t)
			topic, group := testenv.Topic(t, b, 1), testenv.Group(t)
			testenv.Produce(t, b, records(topic, 3)...)
			checkpoint(t, b, group, topic, 0, 5, -1)
			cfg := streamConfig(b, topic, group)
			m.set(&cfg)
			aboveStops(t, cfg, 5, 3)
			aboveStops(t, cfg, 5, 3) // a supervisor's restart, or the next member
			testenv.Produce(t, b, records(topic, 4)...)
			h := newSkipHandler(-1)
			cfg.Handler = h.handle
			stop := run(t, cfg)
			testenv.Eventually(t, 20*time.Second, func() bool { return h.saw(5, 6) }, "the records from the checkpoint on")
			if err := stop(); err != nil {
				t.Errorf("Run = %v", err)
			}
			if h.saw(3) || h.saw(4) {
				t.Errorf("handled %v: the skip is gone, so change the contract", h.offsets())
			}
		})
	}
}

// One error can join several notices, in a group error that names no partition.
func TestJoinedNoticesByTheirOwnPartition(t *testing.T) {
	loss := func(p int32, reset int64) *kgo.ErrDataLoss {
		return &kgo.ErrDataLoss{Topic: "t", Partition: p, ConsumedTo: 5, ResetTo: reset}
	}
	back, also, forward := loss(0, 3), loss(1, 2), loss(2, 9)
	poll := errOn("", 0, &kgo.ErrGroupSession{Err: fmt.Errorf("offsets: %w", errors.Join(back, forward, also))})
	check := func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, back) || !errors.Is(err, also) || errors.Is(err, forward) || !errors.Is(err, ErrLogReset) {
			t.Errorf("Run = %v, want the two backward notices and ErrLogReset", err)
		}
		for _, name := range []string{"offsetkeeper: t/0: ", "offsetkeeper: t/1: "} {
			if !strings.Contains(err.Error(), name) {
				t.Errorf("Run = %v, does not name %q", err, name)
			}
		}
	}
	t.Run("streaming", func(t *testing.T) {
		buf := &syncBuf{}
		w := engine(t, newGated(), logTo(buf))
		assign(w, 0, 1, 2)
		w.admit(poll)
		check(t, w.failure())
		loggedOnce(t, buf, 2, 1) // the forward one with a warning, in the whole error
		w.mu.Lock()
		defer w.mu.Unlock()
		for p, sealed := range []bool{true, true, false} {
			if got := w.parts[topicPart{"t", int32(p)}].sealed; got != sealed {
				t.Errorf("partition %d sealed = %v, want %v", p, got, sealed)
			}
		}
	})
	t.Run("batch", func(t *testing.T) { check(t, resetErr(poll)) })
}
