package offsetkeeper

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const defaultPartitionWindow = 1000

// windowBytes is the default pause bound of a streaming ByPartition partition:
// keys and values held beyond it pause the fetch even with window slots left,
// so a large record cannot grow the heap with the window. Config.
// PartitionWindowBytes replaces it for both orderings; at 0 a ByKey partition
// is paused by its window alone, which counts records, not bytes.
const windowBytes = 4 << 20

// path is how a streaming-eligible Run consumes, decided once while its client
// is created. Both orderings select a path; an ineligible client keeps the
// batch path with why set.
type path struct {
	on        bool   // streaming; false: the batch path
	why       string // why not, when the Run is not streaming
	window    int
	bytes     int // pause bound on the held keys and values; 0: none
	drain     time.Duration
	grace     time.Duration // before drain ends, handler contexts are cancelled
	rebalance time.Duration
	err       error // a budget error: Run returns it without polling
}

type partitionsFunc = func(context.Context, *kgo.Client, map[string][]int32)

// selectHook also notes the group's generation (OnBrokerRead) and the loss of a
// whole assignment (OnGroupManageError). It picks the path from HookNewClient:
// before any client goroutine, so callbacks read w.path unlocked, and before kgo
// wraps and defaults the callbacks in its config, after which they no longer tell
// who set them.
type selectHook struct{ w *worker }

// OnNewClient selects once, for the client the worker creates. Client.Opts hands
// this hook to any client built from it; those later calls change nothing.
func (h selectHook) OnNewClient(cl *kgo.Client) {
	if h.w.owner.CompareAndSwap(nil, cl) {
		h.w.path = h.w.selectPath(cl)
		h.w.unseen = !h.w.isOurs(cl, cl.OptValue(kgo.OnPartitionsRevoked), h.w.onRevoked) ||
			!h.w.isOurs(cl, cl.OptValue(kgo.OnPartitionsLost), h.w.onLost)
		server, _ := cl.OptValue(kgo.ServerSideBalancer).(bool)
		h.w.epochs = server || cl.Context().Value("opt_in_kafka_next_gen_balancer_beta") != nil // see ineligible
	}
}

// OnGroupManageError follows each loss that ends a group session with an error for the
// next poll, whoever holds kgo.OnPartitionsLost. It acts only if ClientOpts hides losses
// from us: a client built from ours calls it too and cannot be told apart, while the
// callbacks can tell. With such ClientOpts that client can postpone a stop (guarantee 23).
func (h selectHook) OnGroupManageError(error) {
	h.w.mu.Lock()
	defer h.w.mu.Unlock()
	if h.w.unseen {
		clear(h.w.unfetched)
	}
}

// OnBrokerRead notes the generation before kgo acts on any response: a member of an
// idle topic can join, and be told it is unknown, without a poll returning. As a
// hook of ours it runs whatever callbacks ClientOpts sets.
func (h selectHook) OnBrokerRead(kgo.BrokerMetadata, int16, int, time.Duration, time.Duration, error) {
	if h.w.created.Load() {
		h.w.sawGeneration()
	}
}

// whose is the ctx key under which selection asks one of our callbacks for its
// worker.
type whose struct{}

// asked answers that question; a callback asked it must do nothing else.
func (w *worker) asked(ctx context.Context) bool {
	to, ok := ctx.Value(whose{}).(**worker)
	if ok {
		*to = w
	}
	return ok
}

// isOurs reports whether the callback option value f of cl is w's method ours.
func (w *worker) isOurs(cl *kgo.Client, f any, ours partitionsFunc) bool {
	fn, ok := f.(partitionsFunc)
	if !ok || fn == nil || reflect.ValueOf(fn).Pointer() != reflect.ValueOf(ours).Pointer() {
		return false
	}
	// Method values of all workers share one code pointer, so ask whose it is.
	// The match makes this a call into our own method, never into caller code.
	var got *worker
	fn(context.WithValue(cl.Context(), whose{}, &got), nil, nil)
	return got == w
}

// ineligible returns why cl cannot stream, or "" if it can. Anything it cannot
// read counts against streaming.
func (w *worker) ineligible(cl *kgo.Client) string {
	// Another Run's hook means ClientOpts came from its Client.Opts.
	hooks, ok := cl.OptValue(kgo.WithHooks).([]kgo.Hook)
	if !ok || slices.ContainsFunc(hooks, func(h kgo.Hook) bool { s, ok := h.(selectHook); return ok && s.w != w }) {
		return "ClientOpts replays another Run's client options"
	}
	switch {
	case !w.isOurs(cl, cl.OptValue(kgo.OnPartitionsAssigned), w.onAssigned):
		return "ClientOpts sets kgo.OnPartitionsAssigned"
	case !w.isOurs(cl, cl.OptValue(kgo.OnPartitionsRevoked), w.onRevoked):
		return "ClientOpts sets kgo.OnPartitionsRevoked"
	case !w.isOurs(cl, cl.OptValue(kgo.OnPartitionsLost), w.onLost):
		return "ClientOpts sets kgo.OnPartitionsLost"
	}
	if server, ok := cl.OptValue(kgo.ServerSideBalancer).(bool); !ok || server {
		return "kgo.ServerSideBalancer"
	}
	// kgo's hidden KIP-848 opt-in from before ServerSideBalancer.
	if cl.Context().Value("opt_in_kafka_next_gen_balancer_beta") != nil {
		return "kgo.WithContext carries opt_in_kafka_next_gen_balancer_beta"
	}
	balancers, ok := cl.OptValue(kgo.Balancers).([]kgo.GroupBalancer)
	if !ok {
		return "unreadable kgo.Balancers"
	}
	for _, b := range balancers {
		if !b.IsCooperative() {
			return "eager balancer " + b.ProtocolName()
		}
	}
	return ""
}

func (w *worker) selectPath(cl *kgo.Client) path {
	if w.cfg.Ordering == ByPartition && w.cfg.PartitionWindow == 0 {
		// Streaming ByPartition is opt-in: 0 keeps the batch path exactly as
		// before, with no handler cap.
		return path{why: "Config.PartitionWindow is 0 (ByPartition streams only when it is set)"}
	}
	if why := w.ineligible(cl); why != "" {
		return path{why: why}
	}
	rebalance, ok := cl.OptValue(kgo.RebalanceTimeout).(time.Duration)
	if !ok {
		return path{why: "unreadable kgo.RebalanceTimeout"}
	}
	p := path{on: true, window: w.cfg.PartitionWindow, drain: w.cfg.DrainTimeout, rebalance: rebalance}
	if p.window == 0 {
		p.window = defaultPartitionWindow
	}
	// The byte bound: PartitionWindowBytes replaces the 4 MiB default for both
	// orderings; at 0 it stays (streaming ByPartition 4 MiB, ByKey none).
	p.bytes = w.cfg.PartitionWindowBytes
	if p.bytes == 0 && w.cfg.Ordering == ByPartition {
		p.bytes = windowBytes
	}
	// A revoke drains, may wait for the commit in flight, then commits.
	budget := rebalance - 2*commitTimeout
	switch {
	case p.drain == 0:
		p.drain = max(time.Second, budget)
	case p.drain > budget && budget <= 0:
		p.err = fmt.Errorf("offsetkeeper: Config.DrainTimeout %s: with kgo.RebalanceTimeout %s (%s or less) only 0 (1s) is accepted", p.drain, rebalance, 2*commitTimeout)
	case p.drain > budget:
		p.err = fmt.Errorf("offsetkeeper: Config.DrainTimeout %s exceeds %s (kgo.RebalanceTimeout %s less two %s commits)", p.drain, budget, rebalance, commitTimeout)
	}
	p.grace = min(2*time.Second, p.drain/4)
	return p
}

// streams reports whether a callback for cl may act: cl is the client the path
// was selected on, and it streams without a budget error. The owner check comes
// first: another client's callbacks must not even read w.path.
func (w *worker) streams(cl *kgo.Client) bool {
	return cl == w.owner.Load() && w.path.on && w.path.err == nil
}

// logPath reports, once per Run, what the selected path changes for the caller.
func (w *worker) logPath() {
	p := w.path
	switch {
	case !p.on:
		var ignored []string
		if w.cfg.PartitionWindow != 0 {
			ignored = append(ignored, "Config.PartitionWindow")
		}
		if w.cfg.PartitionWindowBytes != 0 {
			ignored = append(ignored, "Config.PartitionWindowBytes")
		}
		if w.cfg.DrainTimeout != 0 {
			ignored = append(ignored, "Config.DrainTimeout")
		}
		if w.cfg.Progress != nil {
			ignored = append(ignored, "Config.Progress")
		}
		if len(ignored) > 0 {
			// A setting the caller set is being ignored: Warn, not Info.
			w.cfg.Logger.Warn("offsetkeeper: "+orderingName(w.cfg.Ordering)+" keeps the batch path", "reason", p.why, "ignored", ignored)
		} else {
			w.cfg.Logger.Info("offsetkeeper: "+orderingName(w.cfg.Ordering)+" keeps the batch path", "reason", p.why, "ignored", ignored)
		}
	case p.drain >= p.rebalance-commitTimeout:
		w.cfg.Logger.Warn("offsetkeeper: DrainTimeout plus a commit reaches kgo.RebalanceTimeout; the group may evict this member during a revoke",
			"drain_timeout", p.drain, "commit_timeout", commitTimeout, "rebalance_timeout", p.rebalance)
	}
}

// orderingName names o for a log line.
func orderingName(o Ordering) string {
	if o == ByKey {
		return "ByKey"
	}
	return "ByPartition"
}
