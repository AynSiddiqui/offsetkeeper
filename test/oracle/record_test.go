package oracle_test

import (
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/internal/harness"
	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

var record = flag.Bool("oracle.record", false, "rewrite testdata/<fault>.json from this run's histories")

var orderings = []offsetkeeper.Ordering{offsetkeeper.ByPartition, offsetkeeper.ByKey}

func orderingName(o offsetkeeper.Ordering) string {
	if o == offsetkeeper.ByKey {
		return "ByKey"
	}
	return "ByPartition"
}

// history records one scenario and judges it with check when the test ends.
type history struct {
	t       *testing.T
	env     harness.Env
	dlq     string // DLQ topic; "" = none
	adm     *kadm.Client
	mu      sync.Mutex // guards tr; held across broker reads so no commit event can slip in between
	tr      Trace
	seenDLQ int
	echo    bool // the crash child: also print each event for the parent
}

// newHistory starts the history of scenario name. When the test ends it is
// checked against the model; a rejected history, or the history of a failed
// test, is written to testdata/failed/ for offline replay.
func newHistory(t *testing.T, name string, e harness.Env, o offsetkeeper.Ordering) *history {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	h := &history{t: t, env: e, adm: kadm.NewClient(cl), tr: Trace{Name: name, Ordering: orderingName(o), Wire: true}}
	// Registered before any Run starts, so it runs after they have all stopped.
	t.Cleanup(func() {
		defer h.judge()
		h.observe() // the model always sees the final broker state
	})
	return h
}

// judge checks the finished history and stores it if it must be kept.
func (h *history) judge() {
	t := h.t
	h.adm.Close()
	h.mu.Lock()
	defer h.mu.Unlock()
	rejected := check(h.tr)
	if rejected != nil {
		t.Errorf("model rejects the history: %v", rejected)
	}
	switch {
	case t.Failed():
		h.tr.Note = "the model accepts this history: a test assertion failed, which replaying cannot show; see the test log"
		if rejected != nil {
			h.tr.Note = "model: " + rejected.Error()
		}
		path := filepath.Join("testdata", "failed", strings.ReplaceAll(t.Name(), "/", "_")+".json")
		h.write(path)
		t.Logf("history written to test/oracle/%s", path)
	case *record:
		h.write(filepath.Join("testdata", h.tr.Name+"_"+strings.ToLower(h.tr.Ordering)+".json"))
	}
}

// write stores the history, one event per line. h.mu is held.
func (h *history) write(path string) {
	var b strings.Builder
	head, _ := json.Marshal(h.tr.Name) // marshalling strings and Events cannot fail
	b.WriteString(`{"name":` + string(head) + `,"ordering":"` + h.tr.Ordering + `",`)
	if h.tr.Wire {
		b.WriteString(`"wire":true,`)
	}
	if h.tr.Note != "" {
		note, _ := json.Marshal(h.tr.Note)
		b.WriteString(`"note":` + string(note) + `,`)
	}
	b.WriteString(`"events":[`)
	for i, e := range h.tr.Events {
		line, _ := json.Marshal(e)
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString("\n  " + string(line))
	}
	b.WriteString("\n]}\n")
	err := os.MkdirAll(filepath.Dir(path), 0o755)
	if err == nil {
		err = os.WriteFile(path, []byte(b.String()), 0o644)
	}
	if err != nil {
		h.t.Errorf("write history: %v", err)
	}
}

func (h *history) add(e Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tr.Events = append(h.tr.Events, e)
	if h.echo {
		line, _ := json.Marshal(e) // marshalling an Event cannot fail
		fmt.Printf("oracle:%s\n", line)
	}
}

// hooks records member's settle, retry and commit events.
func (h *history) hooks(member string) offsetkeeper.Hooks {
	return offsetkeeper.Hooks{
		OnSettled: func(e offsetkeeper.SettleEvent) {
			h.add(Event{Op: "settled", Member: member, P: e.Partition, Offset: e.Offset, Dead: e.DeadLettered})
		},
		OnRetry: func(e offsetkeeper.RetryEvent) {
			h.add(Event{Op: "retry", Member: member, P: e.Partition, Offset: e.Offset})
		},
		OnCommit: func(e offsetkeeper.CommitEvent) {
			ev := Event{Op: "commit", Member: member, P: e.Partition, Offset: e.Offset}
			if e.Err != nil {
				ev.Err = e.Err.Error()
			}
			h.add(ev)
		},
	}
}

// wire records member's commit requests as they leave, their successes, the
// DLQ acks as they arrive, and the assignments an OffsetFetch response names
// (kgo asks for exactly the partitions a join added). fault, if any, may delay
// or drop a frame first: a dropped request was still attempted, a dropped reply
// never arrived.
func (h *history) wire(member string, fault func(frame) bool) *wire {
	fail := func(err error) { h.t.Errorf("decode %s's wire: %v", member, err) }
	return &wire{fail: fail, on: func(f frame) bool {
		if req, ok := f.req.(*kmsg.OffsetCommitRequest); ok && !f.reply {
			for _, t := range req.Topics { // the group's only topic
				for _, p := range t.Partitions {
					h.add(Event{Op: "send", Member: member, P: p.Partition, Offset: p.Offset})
				}
			}
		}
		if fault != nil && fault(f) {
			return true
		}
		if resp, ok := f.resp.(*kmsg.OffsetFetchResponse); ok {
			// A callback of ours would turn streaming off, so the wire is the
			// only witness of the assignment. v0-v7 answer in Topics, v8+ in
			// Groups.
			add := func(ps []int32) {
				for _, p := range ps {
					h.add(Event{Op: "assigned", Member: member, P: p})
				}
			}
			for _, t := range resp.Topics {
				var ps []int32
				for _, p := range t.Partitions {
					ps = append(ps, p.Partition)
				}
				add(ps)
			}
			for _, g := range resp.Groups {
				for _, t := range g.Topics {
					var ps []int32
					for _, p := range t.Partitions {
						ps = append(ps, p.Partition)
					}
					add(ps)
				}
			}
		}
		if resp, ok := f.resp.(*kmsg.OffsetCommitResponse); ok {
			// Before the bytes reach the client, so it orders this success
			// against every member's later sends; OnCommit may come after them.
			for _, p := range succeeded(f.req.(*kmsg.OffsetCommitRequest), resp) {
				h.add(Event{Op: "reply", Member: member, P: p.Partition, Offset: p.Offset})
			}
		}
		if resp, ok := f.resp.(*kmsg.ProduceResponse); ok && produced(resp) {
			recs, err := deadLetters(f.req.(*kmsg.ProduceRequest))
			if err != nil {
				fail(err)
			}
			// Recorded before the bytes reach the client, so whatever the
			// ack lets the library do comes after this event.
			for _, r := range recs {
				h.add(Event{Op: "ack", Member: member, P: r.p, Offset: r.o})
			}
		}
		return false
	}}
}

// cfg is a Config for member with every observation installed: the hooks, the
// handler's starts and returns, and the wire, which also records the partition
// assignments. fault (nil = none) injects wire faults. It owns kgo.Dialer. No
// kgo.OnPartitionsAssigned callback: one would turn the member's streaming off.
func (h *history) cfg(member string, handler offsetkeeper.Handler, fault func(frame) bool, opts ...kgo.Opt) offsetkeeper.Config {
	c := h.env.Cfg(func(ctx context.Context, r *kgo.Record) error {
		p, o := r.Partition, r.Offset
		h.add(Event{Op: "start", Member: member, P: p, Offset: o})
		err := handler(ctx, r)
		ev := Event{Op: "returned", Member: member, P: p, Offset: o}
		if err != nil {
			ev.Err = err.Error()
		}
		h.add(ev)
		return err
	})
	c.Hooks = h.hooks(member)
	c.DLQTopic = h.dlq
	if h.tr.Ordering == "ByKey" {
		c.Ordering = offsetkeeper.ByKey
	}
	c.ClientOpts = append(c.ClientOpts,
		h.wire(member, fault).opt(),
		kgo.ProducerBatchCompression(kgo.NoCompression()), // the wire reads dead letters' headers
	)
	c.ClientOpts = append(c.ClientOpts, opts...)
	return c
}

// source runs produce (if any), then reads the next n records of the topic that
// the history has not logged yet and logs their offsets and keys: what a
// consumer can fetch. The lock keeps a running consumer's events for the new
// records behind the log entry.
func (h *history) source(n int, produce ...func()) {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, f := range produce {
		f()
	}
	from := map[int32]int64{}
	for _, e := range h.tr.Events {
		if e.Op == "log" {
			from[e.P] = e.Offsets[len(e.Offsets)-1]
		}
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(h.env.Brokers...), kgo.ConsumeTopics(h.env.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		h.t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var got []*kgo.Record
	for len(got) < n {
		fs := cl.PollFetches(ctx)
		if err := fs.Err0(); err != nil {
			h.t.Fatalf("read source: have %d of %d records: %v", len(got), n, err)
		}
		fs.EachRecord(func(r *kgo.Record) {
			if last, ok := from[r.Partition]; !ok || r.Offset > last {
				got = append(got, r)
			}
		})
	}
	slices.SortFunc(got, func(a, b *kgo.Record) int {
		return cmp.Or(cmp.Compare(a.Partition, b.Partition), cmp.Compare(a.Offset, b.Offset))
	})
	for len(got) > 0 {
		e := Event{Op: "log", P: got[0].Partition}
		for len(got) > 0 && got[0].Partition == e.P {
			var key *string // null in the trace: a nil key, unlike an empty one
			if got[0].Key != nil {
				k := string(got[0].Key)
				key = &k
			}
			e.Offsets, e.Keys = append(e.Offsets, got[0].Offset), append(e.Keys, key)
			got = got[1:]
		}
		h.tr.Events = append(h.tr.Events, e)
	}
}

// committed asks the broker for the group's committed offset per partition, -1
// for none. It returns errors instead of failing so any goroutine may call it.
func (h *history) committed() (map[int32]int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := h.adm.FetchOffsets(ctx, h.env.Group)
	if err == nil {
		err = resp.Error()
	}
	out := map[int32]int64{}
	for p := range h.env.Partitions {
		out[p] = -1
		if o, ok := resp.Lookup(h.env.Topic, p); ok && o.At >= 0 {
			out[p] = o.At
		}
	}
	return out, err
}

// observe records the broker's state: new DLQ records, then committed offsets.
func (h *history) observe() map[int32]int64 {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	offs, err := h.committed()
	if err != nil {
		h.t.Fatalf("fetch offsets: %v", err)
	}
	// Read the DLQ after the offsets: it only grows, so a dead letter the commit
	// relied on is already there.
	if h.dlq != "" {
		recs := testenv.Records(h.t, h.env.Brokers, h.dlq)
		for _, r := range recs[h.seenDLQ:] {
			p, _ := harness.Header(r, "offsetkeeper.source.partition")
			o, _ := harness.Header(r, "offsetkeeper.source.offset")
			pn, perr := strconv.ParseInt(p, 10, 32)
			on, oerr := strconv.ParseInt(o, 10, 64)
			if perr != nil || oerr != nil {
				h.t.Fatalf("DLQ record without source headers: partition %q, offset %q", p, o)
			}
			h.tr.Events = append(h.tr.Events, Event{Op: "dlq", P: int32(pn), Offset: on})
		}
		h.seenDLQ = len(recs)
	}
	for p := range h.env.Partitions {
		h.tr.Events = append(h.tr.Events, Event{Op: "broker", P: p, Offset: offs[p]})
	}
	return offs
}

// restart records that every consumer has stopped.
func (h *history) restart() {
	h.t.Helper()
	h.observe()
	h.add(Event{Op: "restart"})
}

// drain waits for the group to commit everything logged, and for OnCommit of any
// such request still in flight, then records it.
func (h *history) drain(r *harness.Runner) {
	h.t.Helper()
	want := map[int32]int64{}
	h.mu.Lock()
	for _, e := range h.tr.Events {
		if e.Op == "log" {
			want[e.P] = e.Offsets[len(e.Offsets)-1] + 1
		}
	}
	h.mu.Unlock()
	r.Until(h.t, "the group to commit everything", func() bool {
		got, err := h.committed()
		for p, w := range want {
			if got[p] != w || !h.reported(p, w) {
				return false
			}
		}
		return err == nil
	})
	h.observe()
	h.add(Event{Op: "drained"})
}

// reported reports whether a commit of offset o requested since the last restart
// has had its OnCommit; true if none was requested.
func (h *history) reported(p int32, o int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	sent, done := false, false
	for _, e := range h.tr.Events {
		switch {
		case e.Op == "restart":
			sent, done = false, false
		case e.P == p && e.Offset == o && e.Op == "send":
			sent = true
		case e.P == p && e.Offset == o && e.Op == "commit":
			done = true
		}
	}
	return !sent || done
}

// settles counts the settle events per offset of partition p by member ("" = any).
func (h *history) settles(member string, p int32) map[int64]int {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[int64]int{}
	for _, e := range h.tr.Events {
		if e.Op == "settled" && e.P == p && (member == "" || e.Member == member) {
			out[e.Offset]++
		}
	}
	return out
}
