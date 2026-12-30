package offsetkeeper

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"regexp"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

const (
	defaultMaxAttempts = 3
	defaultBackoff     = 100 * time.Millisecond

	// maxPollRecords bounds a batch: while a rebalance is in progress, its
	// handlers and retries must finish within the group rebalance timeout, so a
	// batch must not be unbounded.
	maxPollRecords        = 500
	defaultMaxConcurrency = 64
	// fetchMaxWait bounds how long the broker may hold a fetch before answering:
	// a resumed partition is fetched only after the fetch in flight ends, so a
	// full window beside idle partitions moves about one window per FetchMaxWait.
	// The Java client's default; kgo's is 5s. Every Run sets it, the batch path
	// of the default ByPartition included.
	fetchMaxWait = 500 * time.Millisecond
	// leaveTimeout bounds the LeaveGroup at shutdown. kgo's own Close leaves with
	// a ctx that never expires, so an unreachable broker would stall Run for a minute.
	leaveTimeout = 5 * time.Second
	// dlqCheckTimeout bounds the start check of the DLQ topic: without an answer
	// by then Run starts, and the first dead letter finds out.
	dlqCheckTimeout = 5 * time.Second
	// kgo's own client-side limits, in bytes: NewClient refuses a longer group
	// (kgo config.go:289) and a produce to a longer topic fails (config.go:23,
	// producer.go:649), which for DLQTopic would be at the first dead letter.
	maxGroupLen = 16382
	maxTopicLen = 249
)

// commitTimeout bounds actual commits and commits on shutdown or error exit.
// A live batch may wait separately for a cooperative rejoin. The commit must
// survive the cancel that ended handlers. A var only so tests can shorten it.
var commitTimeout = 10 * time.Second

// Ordering is how records of one partition are scheduled.
type Ordering int

const (
	// ByPartition handles one record of a partition at a time, in offset order.
	//
	// It streams only when Config.PartitionWindow is set: a held record then
	// blocks no other partition that finds room in the partition's window and a
	// free MaxConcurrency slot, and no later poll, offsets are committed while
	// records are handled, and a revoke or a shutdown drains for at most
	// Config.DrainTimeout (docs/CONTRACT.md, guarantees 15 to 18). PartitionWindow
	// 0 keeps the batch path: one poll settles and commits before the next, with
	// no handler cap, and Config.MaxConcurrency, Config.DrainTimeout and
	// Config.PartitionWindowBytes are rejected with it.
	ByPartition Ordering = iota
	// ByKey handles records of one partition in parallel across keys, and one
	// at a time in offset order within a key.
	//
	// It does not stream when ClientOpts sets an eager balancer,
	// kgo.ServerSideBalancer, any of kgo.OnPartitionsAssigned,
	// kgo.OnPartitionsRevoked and kgo.OnPartitionsLost, or options replayed from
	// another Run's client. Records are then handled and committed one poll
	// batch at a time, and Run logs why once, at Info, or at Warn when it ignores a setting. A
	// custom balancer is trusted to report whether it is cooperative.
	// kgo.ServerSideBalancer keeps the batch path even on a broker without
	// KIP-848. A classic member of a group that other members moved to KIP-848
	// cannot be detected; fencing of its commits there is not promised.
	ByKey
)

// Handler processes one record. Its return value is the only settlement:
// nil = done; error = retry, then DLQ (or stop). Wrap with Permanent to skip retries,
// or with Unavailable to hold the record against an outage of something you need:
// where the consumer streams it is repeated, those tries uncounted and never
// dead-lettering it, until it works, returns an ordinary error (which uses the
// remaining retry budget), the run is cancelled or its era ends; on the batch paths it
// counts as an ordinary attempt. See [Unavailable].
//
// r is a copy made for this attempt: the handler may change or re-publish its
// fields (a produce rewrites its Partition and Offset) and the commit and the
// DLQ record still use the record as it was polled. The contents of Key, Value
// and Headers are shared with that record and must not be modified in place; the
// DLQ keeps them. Handler is called concurrently for different partitions, so
// state shared across records needs its own locking. With Ordering ByPartition
// (the default) it is called sequentially, in offset order, within one partition.
// With Ordering ByKey it is called concurrently for different keys of one
// partition (at most MaxConcurrency calls at once), and sequentially, in offset
// order, for one key. A record can be delivered more than once (a crash or
// rebalance before its commit, a replay), so make the handler idempotent.
//
// Handlers must honour ctx. On the batch paths Run waits for in-flight handlers
// to return, with no timeout of its own. Where the consumer streams, ctx is cancelled
// at shutdown, when the partition is lost, and shortly before DrainTimeout ends
// in a revoke; a resumed held try's ctx is also cancelled when its era ends, so a
// cooperative handler stops with the partition. A handler still running when DrainTimeout ends is abandoned: Run
// stops waiting for it and the record is redelivered, but the goroutine, the
// record and its MaxConcurrency slot are held until it returns.
type Handler func(ctx context.Context, r *kgo.Record) error

// Config configures Run. Brokers, Group, Topics and Handler are required.
type Config struct {
	Brokers []string // required; becomes kgo.SeedBrokers
	Group   string   // required consumer group
	Topics  []string // required
	Handler Handler  // required
	// MaxAttempts is the total attempts per record; 0 means 3; 1 means no retries.
	// Where the consumer streams, a retrying record holds back only its own key
	// or partition and that partition's commit; other lanes go on while the
	// partition's PartitionWindow has room, its byte bound has not paused the
	// fetch, and a MaxConcurrency slot is free. Tries held against an
	// Unavailable error are not counted (guarantee 3). On the batch paths retries run
	// inside the poll batch: a batch is up to 500
	// records per poll, handled in order per partition, and the worst-case time of
	// all its retries (the sum of the backoffs, per failing record) should stay
	// under the group rebalance timeout (kgo default 60s). The timeout applies
	// only while a rebalance is in progress: if one starts mid-batch and the batch
	// outlives it, the group evicts this member and the batch's records are
	// redelivered elsewhere. Without a rebalance a long batch is harmless;
	// heartbeats continue.
	// Example: MaxAttempts=5, Backoff=10s waits 10+20+30+30 = 90s for one record.
	MaxAttempts int
	// Backoff is the delay before the 2nd attempt, doubled each time, capped at
	// 30s; 0 means 100ms. See MaxAttempts for the budget it must fit in.
	Backoff time.Duration
	// DLQTopic "" means Run returns the error instead of dead-lettering. Run
	// rejects an entry of Topics equal to it, whatever ClientOpts says, and with
	// kgo.ConsumeRegex a pattern that matches it and no kgo.ConsumeExcludeTopics
	// pattern that does. Create it first: Run returns an error at start if the
	// broker says it does not exist, unless ClientOpts has
	// kgo.AllowAutoTopicCreation or kgo.UnknownTopicRetries(-1), which skip that
	// check (docs/CONTRACT.md, guarantee 22). With
	// kgo.DefaultProduceTopicAlways dead letters go to kgo.DefaultProduceTopic
	// instead: the checks, the log lines and the errors then name that topic.
	DLQTopic string
	// HoldDLQ holds a dead letter the DLQ has not acknowledged, where the
	// consumer streams, with no 30s produce deadline: the produce stays outstanding, one record at a time, retried
	// with a fresh record on a transient answer and a capped, cancellable
	// backoff, while Run goes on. A full kgo buffer blocks the produce's
	// goroutine, not the hold, and producing resumes when space opens; a caller's
	// kgo produce hook may run shortly after Run returns. The record stays unsettled and its partition's commit
	// waits for the ack; other partitions commit; Progress keeps showing
	// dead-letter. Run logs a Warn when the hold starts, at the 30s deadline,
	// then about every 30s per held record, at most one per 10s per partition
	// ownership; it names err only when the hold saw one, and the DLQ's own
	// refusal is franz-go's to keep, so set kgo.WithLogger to see the cause.
	// A fatal code, an unknown topic and ErrRecordTimeout still stop Run at
	// once. A revoke, a loss, a log reset or a shutdown ends
	// the held try with the era, within the drain and shutdown bounds: an ack
	// already in when the try ends may still settle the record — the dead letter
	// is durable, so the commit is safe — and one arriving later settles
	// nothing. A lost or revoked era's held dead letters can stay in franz-go's
	// buffer until the DLQ answers and land later as duplicates. Requires
	// DLQTopic: Run rejects it without one, and when the Run takes a batch path.
	// false (the default) keeps the 30s deadline: on the batch paths the wait
	// for one dead letter is bounded — one timer ends it with an error when
	// the dead letter is still unanswered 10s after the deadline at the
	// latest, whatever ended the produce first, a shutdown included, with the
	// source offset not committed — and where the consumer streams Run waits
	// until the DLQ answers, franz-go fails the record or the drain abandons
	// it, one Warn naming a dead letter still unanswered at the deadline.
	HoldDLQ bool
	Logger  *slog.Logger // nil means slog.Default()
	// ClientOpts are extra kgo options (TLS, SASL, tuning). offsetkeeper appends
	// its own group, commit and rebalance opts last, so those cannot be undone.
	// Run rejects kgo.TransactionalID beside a DLQTopic, and a kgo.WithContext
	// context that can be cancelled: to stop Run, cancel its own ctx (guarantee 22).
	// Setting a partition callback or an eager balancer keeps the consumer on
	// the batch path (see ByKey). Where the consumer streams, a commit that
	// fails as franz-go would not retry stops Run: for example an EOF on a
	// connection's first read from a client where no broker ever answered,
	// often a TLS or SASL misconfiguration (kgo.AlwaysRetryEOF retries it
	// always; franz-go retries it itself once any broker of this client has
	// answered, and for at most a minute per broker), or a dial the system
	// forbids (permission denied). A refused or timed out connection
	// is retried. A broker name that does not resolve stops Run only before the
	// first confirmed commit: once one succeeded, the resolver failing is an
	// outage, so the commit is retried like the other transient connection
	// errors and the records stay uncommitted meanwhile. A fatal code the broker
	// reports (authorization, for example) still stops Run either way. While
	// polling, a wrong TLS or SASL setup stops Run after about a minute instead
	// (docs/CONTRACT.md, guarantee 23).
	// A [kgo.OnOffsetsFetched] callback or a kgo.AdjustFetchOffsetsFn turns off Run's
	// own check of the group's offsets against the log ends (guarantee 24). Run then
	// reads on from an offset above the end where kgo.ConsumeResetOffset says, with no
	// error, unless franz-go finds the loss by the offset's leader epoch, which Run's
	// commits normally carry ([ErrLogReset], guarantee 19), or the reset is
	// kgo.NoResetOffset (guarantee 23). A seek of yours does not override the check.
	// kgo.MaxDecompressBatchBytes bounds what Run can read: a batch above it stops
	// Run, at every restart until it is raised.
	// A start/reset policy that does not resume at or before the unsettled
	// record — kgo.ConsumeStartOffset or kgo.ConsumeResetOffset with AtEnd —
	// would let the next owner skip records a hold left uncommitted after a
	// clean stop: Run pins the offset of the first record it receives for a
	// partition with no checkpoint, committing it before any handler runs, so a
	// restart redelivers from it (Not promised). Only records at or after a
	// confirmed pin are protected, per partition, so until the confirmation a
	// latest-offset policy can still skip, and retention moving the log start
	// past the checkpoint can still skip. Under every reset but AtStart and
	// RewindOffset a checkpoint below the first record received counts as none,
	// and a commit goes over a gap to the next record received, at a restart or
	// mid-run (docs/CONTRACT.md, guarantee 1). An
	// AdjustFetchOffsetsFn decides the
	// start itself and sends no pin. The default policy resumes at or before
	// the unsettled record and sends no pin.
	// A [kgo.PreCommitFnContext] function on Run's ctx runs on the batch paths'
	// commits, the pin included; the streaming commits bypass it. It gets a copy
	// of the request and may veto the commit or edit its metadata, which is read
	// when it returns. A change to anything else visible then — group, member or
	// generation, topic, partition, offset or the order of them among them —
	// fails the commit unsent, and a failed commit stops Run.
	// Producer options are not protected: kgo.RequiredAcks(kgo.LeaderAck()) or
	// kgo.NoAck(), and kgo.DisableIdempotentWrite, weaken the DLQ produce and void
	// the guarantee that a dead letter is durable before its source is committed.
	// The DLQ produce retries a transient failure with a fresh record within its
	// 30s deadline, so kgo.RecordRetries and kgo.RecordDeliveryTimeout limit one
	// produce, not the dead letter; a dead letter still pending at the deadline
	// ends the batch wait with an error when the dead letter is still
	// unanswered 10s after the deadline at the latest, whatever ended the
	// produce first, a shutdown included, and where the consumer streams the
	// wait runs until the DLQ answers, franz-go fails the record or the drain
	// abandons it — one Warn names a dead letter still unanswered at the
	// deadline — unless Config.HoldDLQ holds it. Franz-go
	// enforces them, and the deadline, only when it can safely fail the record.
	// Records above ~1 MB need kgo.ProducerBatchMaxBytes in ClientOpts for the
	// DLQ write, as franz-go defaults to ~1 MB producer batches.
	ClientOpts []kgo.Opt
	// Ordering is ByPartition (0, the default) or ByKey. With ByKey, records of
	// one partition with different keys run in parallel and records with equal
	// key bytes run one at a time in offset order; a nil key is one lane per
	// partition and an empty non-nil key is a key of its own. The commit is still
	// the contiguous settled prefix per partition, so a record settled beyond an
	// unsettled one is handled again after a crash. With ByKey the handler runs
	// concurrently for different keys of one partition.
	Ordering Ordering
	// MaxConcurrency bounds how many Handler calls run at once in the whole Run
	// (only the Handler call holds a slot, not a retry backoff, the
	// failure log or a DLQ produce). A resumed held try ([Unavailable]) takes
	// one of max(1, MaxConcurrency/4) probe tokens before its slot, so held
	// keys with slow probes leave about three quarters of the slots to healthy
	// keys from four slots up (two thirds at three, half at two, none at one);
	// first tries take no token and can still fill every slot. The cap covers
	// live eras only: a probe frees its token when its era ends even though
	// its handler slot stays held, so an abandoned handler that ignores the
	// cancel can overlap a new probe. A recovered key can wait behind the slow
	// probes of others, up to about (held keys ahead / tokens) × one probe:
	// 100 held keys with 10s timeouts and one token is about 17 minutes. With
	// ByKey, 0 means 64. With
	// ByPartition it bounds a streaming Run (see PartitionWindow), and the
	// batch fallback of such a Run when your ClientOpts make it ineligible for
	// streaming: 0 means no cap, and a ByPartition Run without a window rejects
	// any value other than 0, because that batch path has no cap. If one poll spans more
	// partitions than MaxConcurrency, Run logs a Warn once (docs/CONTRACT.md,
	// guarantee 10).
	MaxConcurrency int
	// PartitionWindow opts a ByPartition Run into streaming: ByPartition streams
	// only when it is set, and 0 keeps the batch path of v0.6.0 and before. With
	// ByKey it is the most records of one partition that may be queued, running,
	// or settled and not yet confirmed committed; a streaming ByPartition takes
	// the window you set. A partition's fetch is paused when its window is full;
	// a streaming ByPartition partition holding 4 MiB of keys and values is
	// paused too, which limits how far large records grow the heap (one poll
	// can overshoot it);
	// Config.PartitionWindowBytes replaces that bound and can bound ByKey too.
	// It bounds how many started records a crash redelivers, and it counts
	// records, not bytes: a held record keeps its whole fetch batch in memory
	// (at worst one batch per record of the window, plus the separately held
	// poll). With ByKey, 0 means 1000. Negative is rejected. Ignored on the
	// batch path.
	PartitionWindow int
	// PartitionWindowBytes bounds the keys and values a partition holds: above
	// 0 it replaces the 4 MiB bound for both orderings. The bound pauses the
	// fetch once this much is held; it resumes once nothing is held back, at
	// most half the window is in use and at most half the bound is held. A
	// settled half at the head is committed at once. One poll can
	// overshoot the bound, and one huge record too: the bound pauses the fetch,
	// it never strands a record. 0 keeps the default: a streaming ByPartition
	// pauses at 4 MiB, and a ByKey Run is not bounded by bytes (this is not a
	// ByKey default). Negative is rejected. A nonzero value with a batch
	// ByPartition Run (PartitionWindow 0) is rejected like MaxConcurrency; on
	// the batch fallback it is ignored, named in the same log as
	// PartitionWindow.
	PartitionWindowBytes int
	// DrainTimeout (streaming) bounds how long a revoke or a shutdown
	// waits for running handlers and dead-letter produces, and how long a
	// partition assigned again to this member waits for those of the ownership it
	// lost. 0 means kgo.RebalanceTimeout minus 20s (two 10s
	// commits), at least 1s: 40s with kgo's default. Where the consumer streams,
	// an explicit value above RebalanceTimeout minus 20s makes Run return an error
	// without handling anything, so with a RebalanceTimeout of 20s or less only 0
	// (1s) is accepted. If the 1s floor plus one commit reaches RebalanceTimeout,
	// Run logs a Warn: the group may evict the member first. Negative is
	// rejected. A ByPartition Run on the batch path (PartitionWindow 0) rejects
	// it, and a streaming Run that falls back to the batch path ignores it.
	DrainTimeout time.Duration
	// Hooks are optional observers; the zero value observes nothing.
	Hooks Hooks
	// Progress optionally reports what blocks each streaming partition's commit:
	// give it here and call [Progress.Snapshot] from any goroutine, including
	// hooks. One Progress serves one running Run: a Run claims it before it
	// creates its client, so a Run whose Progress is in use returns an error
	// without creating one, and the claim is dropped on every way out of Run. A
	// batch ByPartition Run (PartitionWindow 0) rejects it, like MaxConcurrency;
	// the batch fallback of a streaming Run ignores it, named in the same Warn
	// log as the other ignored settings, and its Snapshot stays empty unless
	// another Run claims the released Progress after the batch Run releases it.
	// Use one Progress per Run. The detail is guarantee 21 of docs/CONTRACT.md.
	// The zero value and a nil receiver are ready: Snapshot returns nil while no
	// streaming Run fills it. Do not copy a Progress once it is in use.
	Progress *Progress
}

// withDefaults validates c and fills defaults. It does not modify c.
func (c Config) withDefaults() (Config, error) {
	switch {
	case len(c.Brokers) == 0:
		return c, errors.New("offsetkeeper: Config.Brokers is required")
	case c.Group == "":
		return c, errors.New("offsetkeeper: Config.Group is required")
	case len(c.Topics) == 0:
		return c, errors.New("offsetkeeper: Config.Topics is required")
	case c.Handler == nil:
		return c, errors.New("offsetkeeper: Config.Handler is required")
	case c.MaxAttempts < 0:
		return c, fmt.Errorf("offsetkeeper: Config.MaxAttempts must be >= 0, got %d", c.MaxAttempts)
	case c.Backoff < 0:
		return c, fmt.Errorf("offsetkeeper: Config.Backoff must be >= 0, got %s", c.Backoff)
	case c.Ordering != ByPartition && c.Ordering != ByKey:
		return c, fmt.Errorf("offsetkeeper: Config.Ordering must be ByPartition or ByKey, got %d", c.Ordering)
	case c.MaxConcurrency < 0:
		return c, fmt.Errorf("offsetkeeper: Config.MaxConcurrency must be >= 0, got %d", c.MaxConcurrency)
	case c.PartitionWindow < 0:
		return c, fmt.Errorf("offsetkeeper: Config.PartitionWindow must be >= 0, got %d", c.PartitionWindow)
	case c.PartitionWindowBytes < 0:
		return c, fmt.Errorf("offsetkeeper: Config.PartitionWindowBytes must be >= 0, got %d", c.PartitionWindowBytes)
	case c.DrainTimeout < 0:
		return c, fmt.Errorf("offsetkeeper: Config.DrainTimeout must be >= 0, got %s", c.DrainTimeout)
	case c.Ordering == ByPartition && c.PartitionWindow == 0 && (c.MaxConcurrency != 0 || c.DrainTimeout != 0 || c.PartitionWindowBytes != 0 || c.Progress != nil):
		// The batch path has no handler cap, no drain timeout, no byte bound and
		// never fills the Progress: the combination would silently do nothing, so
		// refuse it instead. The batch fallback of a streaming Run keeps the log.
		return c, fmt.Errorf("offsetkeeper: Config.MaxConcurrency, Config.DrainTimeout, Config.PartitionWindowBytes and Config.Progress are rejected with ByPartition unless Config.PartitionWindow is set (ByPartition streams only then); set PartitionWindow to stream, or leave them unset for the batch path")
	case c.HoldDLQ && c.DLQTopic == "":
		// There is no dead letter to hold: the record would only stop Run.
		return c, errors.New("offsetkeeper: Config.HoldDLQ requires Config.DLQTopic")
	case c.DLQTopic != "" && slices.Contains(c.Topics, c.DLQTopic):
		// A dead letter would be consumed again, fail again and be re-dead-lettered forever.
		return c, fmt.Errorf("offsetkeeper: Config.DLQTopic %q must not be in Config.Topics", c.DLQTopic)
	case len(c.Group) > maxGroupLen:
		return c, fmt.Errorf("offsetkeeper: Config.Group is %d bytes, max %d", len(c.Group), maxGroupLen)
	case len(c.DLQTopic) > maxTopicLen:
		return c, fmt.Errorf("offsetkeeper: Config.DLQTopic is %d bytes, max %d", len(c.DLQTopic), maxTopicLen)
	}
	// Topics lengths are left to kgo.NewClient, which Run calls next: with
	// kgo.ConsumeRegex in ClientOpts an entry is a pattern and may be longer.
	if i := slices.Index(c.Brokers, ""); i >= 0 {
		return c, fmt.Errorf("offsetkeeper: Config.Brokers[%d] must not be empty", i)
	}
	if i := slices.Index(c.Topics, ""); i >= 0 {
		return c, fmt.Errorf("offsetkeeper: Config.Topics[%d] must not be empty", i)
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = defaultMaxAttempts
	}
	if c.Backoff == 0 {
		c.Backoff = defaultBackoff
	}
	if c.Ordering == ByKey && c.MaxConcurrency == 0 {
		// ByPartition keeps 0: no cap on a streaming Run, and the batch path
		// rejects any value above (withDefaults, above).
		c.MaxConcurrency = defaultMaxConcurrency
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c, nil
}

// worker is the state shared by the per-partition goroutines of one Run.
type worker struct {
	cfg Config
	cl  *kgo.Client
	sem chan struct{} // MaxConcurrency handler slots; nil means no bound (the ByPartition batch path, which has none, and raw test workers)
	// probes are the held-try probe tokens, max(1, MaxConcurrency/4) of them:
	// a resumed held try takes one before its handler slot, so held keys with
	// slow probes leave most slots to healthy keys from three slots up (half
	// at two, none at one). nil with a nil sem: no cap, no probe bound.
	probes chan struct{}
	closed atomic.Bool // set when Run is returning: no hook starts after it
	// proven is set once this Run has confirmed a commit, so its broker
	// addresses, TLS and SASL worked: a connection error since then is a broker
	// that died, not a misconfiguration (commit.go, transient).
	proven atomic.Bool
	// urgent, cap 1, skips the commit floor: a window just reached half full of
	// settled records, half the byte bound, or a commit pop left that much
	// settled; or a partition's handlers wait for a pin, at the first record of
	// an ownership or after a gap (admit).
	urgent    chan struct{}
	pins      bool                       // a start policy that can skip uncommitted records: a start offset past AtStart (AtStart itself, and its NoResetOffset form, do not pin), with no AdjustFetchOffsetsFn deciding the start
	pinsStale bool                       // a kgo.ConsumeResetOffset other than AtStart or RewindOffset, with no AdjustFetchOffsetsFn: a checkpoint below the log start can skip
	warned    bool                       // MaxConcurrency Warn logged; set on the batch and streaming paths
	path      path                       // streaming path, selected while the client is created
	owner     atomic.Pointer[kgo.Client] // the client path was selected on

	created    atomic.Bool        // cl is set; selectHook can run earlier, for a client built from ours
	generation atomic.Int32       // the group's last one this client joined; 0 before the first
	worked     groupSession       // the last session that got the offsets it needed, if any; mu guards it
	unfetched  map[topicPart]bool // assigned, and their offsets not fetched yet; mu guards it
	unseen     bool               // ClientOpts replaces onRevoked or onLost; set with path
	epochs     bool               // ClientOpts asks for KIP-848; set with path
	checkLimit time.Duration      // checkpointTimeout; a field only so that a test can lengthen it

	// What polls reported (polls.go); only the poll loop, on Run's goroutine, uses it.
	faults     map[topicPart]pollFault // by scope, see pollScope
	polledAt   time.Time               // when the last poll returned
	pollErrors []PollErrorEvent        // logged, OnPollError not fired yet

	// Streaming state; set by startStream. mu guards parts, draining,
	// firstErr and every part, and is never held across a handler, produce or hook.
	mu         sync.Mutex
	parts      map[topicPart]*part              // the current era of each owned partition
	draining   map[topicPart]map[*part]struct{} // dead eras with records still waited for
	ctx        context.Context                  // of the streaming Run
	cancel     context.CancelFunc
	baseCancel context.CancelFunc // of the layer between the caller's ctx and cancel; stopStream runs it outside mu
	firstErr   error
	resets     []error // the log resets that stop Run
	// drainEntry is a test hook: it runs as a drain goroutine starts, standing
	// for one the scheduler runs late. nil outside tests.
	drainEntry func()
	// published is a test hook: it runs once a record's outcome is published and
	// mu is free, standing for a lane that is slow from there. nil outside tests.
	published func()
	wg        sync.WaitGroup // lanes, drain waits, the committer, its requests and topic checks

	// cbMu is held for a revoke callback, and by shutdown while it drains and
	// commits, so that each waits for the other; its hooks run under it.
	cbMu      sync.Mutex
	lostParts []*part // lost while closing: shutdown reports them
	taken     []*part // by the last revoke or shutdown; a loss reaches the uncommitted ones
	finalErrs []error // of final commits while closing

	// Commits and topic identity; mu guards all but commitMu, kick and inflight. commitMu is
	// held from a prefix snapshot until its result is applied, and taken before mu.
	commitMu       sync.Mutex
	ackMember      string          // member and generation of the last assignment:
	ackGen         int32           // the only ones a commit may carry
	kick           chan struct{}   // cap 1, never closed: there may be something to commit
	inflight       atomic.Int32    // commit requests not yet answered
	callCtx        context.Context // of commit requests; cancelled only as Run exits
	callCancel     context.CancelFunc
	closing        bool            // a shutdown began
	drainDeadline  time.Time       // of that shutdown
	commitDeadline time.Time       // by which each of its final commits ends
	launched       time.Time       // when the last background attempt started
	unknown        map[string]bool // topics a commit was told are unknown, warned once
	noResult       map[string]bool // topics a commit response left out, warned once
	recreated      map[string]bool // topics recreated under us, stopped until Run restarts
	checking       map[string]bool // topics with that question outstanding
	zeroIDs        bool            // test hook: fetched topic ids read as zero
}

type topicPart struct {
	topic     string
	partition int32
}

// byPartition groups a poll's records per partition, in offset order. We group
// ourselves because EachPartition may visit one partition several times (split
// fetches), which would run two goroutines on it at once and let a later chunk's
// commit jump past an earlier chunk's failure.
func byPartition(fetches kgo.Fetches) map[topicPart][]*kgo.Record {
	byPart := map[topicPart][]*kgo.Record{}
	fetches.EachRecord(func(r *kgo.Record) {
		k := topicPart{r.Topic, r.Partition}
		byPart[k] = append(byPart[k], r)
	})
	// kgo hands a partition's records out in offset order; sorting makes the
	// order we commit by independent of that.
	for _, recs := range byPart {
		slices.SortFunc(recs, func(a, b *kgo.Record) int { return cmp.Compare(a.Offset, b.Offset) })
	}
	return byPart
}

// prefixLen counts the leading settled records of items.
func prefixLen(items []*item) int {
	k := 0
	for k < len(items) && items[k].done {
		k++
	}
	return k
}

// newWorker returns the worker for cfg, which withDefaults has validated.
func newWorker(cfg Config, cl *kgo.Client) *worker {
	w := &worker{cfg: cfg, cl: cl, urgent: make(chan struct{}, 1), unfetched: map[topicPart]bool{}, checkLimit: checkpointTimeout}
	// ByKey always bounds the Handler calls, by default. A ByPartition Run has a
	// cap only when it set one explicitly; raw test workers may skip this and
	// leave sem nil for no bound.
	if cfg.Ordering == ByKey || cfg.MaxConcurrency != 0 {
		w.sem = make(chan struct{}, cfg.MaxConcurrency)
		// Held tries probe behind their own, smaller cap, so a partition full
		// of held keys leaves about three quarters of the slots to healthy
		// ones from four slots up (two thirds at three, half at two, none at
		// one). max(1, ...) keeps one probe going even below four slots.
		w.probes = make(chan struct{}, max(1, cfg.MaxConcurrency/4))
	}
	return w
}

// errEraEnded stops a record whose partition's era ended before it started. It is
// Permanent, so no retry follows.
var errEraEnded = Permanent(errors.New("offsetkeeper: the partition was revoked or lost before the record started"))

// item is one record's outcome in a batch. Only its lane's goroutine writes it,
// and batch reads it after wg.Wait.
type item struct {
	rec               *kgo.Record
	done              bool
	lastErr           error
	admitted, started time.Time // poll returned; first attempt started
	settledAt         time.Time
	ended             <-chan struct{} // streaming: closed once the first attempt may not start
	phase             *uint32         // streaming: the phase cell [Progress.Snapshot] reads, shared with the child; nil unless Config.Progress is set
	part              *part           // streaming: the era holding the record, for its per-partition hold log; nil on the batch path
}

// laneResult is one lane's outcome for a batch. Each lane goroutine writes only
// its own laneResult; batch reads them after wg.Wait.
type laneResult struct {
	cur *item // record being handled now; names the culprit if the goroutine dies
	err error // non-nil: a record could not be settled and Run must stop
}

// partBatch is one partition's records in a batch, in offset order, and its lanes.
type partBatch struct {
	items []*item
	lanes []*laneResult
}

// Run consumes until ctx is cancelled (returns nil) or a record cannot be settled
// (returns the error). If a final commit fails, or a poll delivers a backward log
// reset (below), that error is returned even after a cancel. It creates and closes its own kgo.Client and validates cfg
// first. Every other error a poll returns is logged as a fetch error and passed to
// Hooks.OnPollError, and Run keeps running, on a deleted topic too, except for a
// batch above kgo.MaxDecompressBatchBytes and for a permanent cause, such as a
// wrong password, a missing ACL or a kgo.InstanceID another member holds, that
// polls keep reporting for 60s: Run returns those, the batch where the consumer
// streams 60s after its report (docs/CONTRACT.md, guarantee 23). franz-go does
// not report every failure to a poll, so alert on lag too. A poll that resumes a
// partition above the offsets already known for it is logged once per partition,
// ownership and log start: "log start is past the last known checkpoint, possible
// replay gap". The check is an offset comparison that cannot see inside the gap,
// so a partition that is empty stays silent and a transactional topic whose gap
// held only control markers can warn falsely.
//
// Run returns an error before it handles anything if the effective
// kgo.MaxVersions caps OffsetCommit below v1 or omits it, or if a kgo.MinVersions
// in ClientOpts replaces the OffsetCommit v1 minimum Run sets (add OffsetCommit
// v1 to it): v0 carries no member or generation (docs/CONTRACT.md, guarantee 20).
// So it does for a kgo.WithContext context that can be cancelled and, with a
// DLQTopic, for a subscription that would consume its own dead letters, a
// kgo.TransactionalID, and a topic every answer of the broker calls unknown or
// invalid; it waits up to 5s for those answers and starts without one
// (guarantee 22).
// It also stops on a log reset that kgo reports with *kgo.ErrDataLoss, and its
// error wraps that. On the batch paths this is a reset with ResetTo below
// ConsumedTo, and nothing of that poll is handled or committed. Where the
// consumer streams, a backward reset is ResetTo below the larger of ConsumedTo and the
// next offset after the last record received; Run stops on one (for a partition
// it no longer owns: ResetTo below ConsumedTo), on any reset of a partition
// whose records are uncommitted when the poll is inspected, and on a record
// whose offset does not rise above the last one received. A sealed partition is
// not committed. The
// error joins the first processing error with every such reset. Reconcile the
// group's committed offsets with the log before you restart Run (guarantee 19); a
// commit that landed before kgo noticed the reset is not undone.
// Run stops as well when the group's offset for a partition it is assigned is
// above the log end, before it handles a record of it. It asks the leaders for that
// at every assignment, for up to 5s, and reads a partition without an answer
// unchecked (guarantee 24). All these errors match [ErrLogReset].
//
// Where the consumer streams (see ByKey), a shutdown starts no new record, cancels the
// handler contexts, drains every partition under one DrainTimeout, commits the
// settled prefixes and leaves the group. The leave is best effort: a dynamic
// member sends LeaveGroup; a static member (kgo.InstanceID) skips it and stays
// until its session expires. Run returns within DrainTimeout plus 25s, plus up
// to 2s for kgo's close, provided caller code outside handlers returns:
// Config.Hooks, the log sink and kgo callbacks. A final commit refused
// because the group moved on is only logged. A dead-letter produce still
// unanswered at the drain deadline is abandoned.
//
// On the batch paths, shutdown waits for in-flight handlers to return before
// committing (there is no drain timeout; handlers must honour ctx). With an
// unreachable broker Run returns about 17s after the cancel, not counting
// handler time, ClientOpts OnPartitionsRevoked/Lost callbacks, Config.Hooks,
// the log sink or kgo callbacks, which are unbounded like handlers.
//
// A live batch's commit can wait for a rejoin for up to the larger of
// RebalanceTimeout and 10s before the 10s commit clock starts. Cancelling Run
// starts that clock if the commit has not already started.
//
// On either path, while a group join or sync is in flight (for example in a slow
// rebalance), Run also waits for it: an unanswered join takes about 70s (10s
// RequestTimeoutOverhead + 60s RebalanceTimeout). An unanswered join is retried
// until SessionTimeout (45s by default) has passed, so lowering RebalanceTimeout
// alone does not shorten the wait accordingly: lower
// [kgo.RequestTimeoutOverhead], [kgo.RebalanceTimeout] and [kgo.SessionTimeout]
// together through ClientOpts. A join followed by an unanswered sync takes up to
// about 130s with the defaults (derived from kgo's source, not tested), and no
// upper bound is promised then. On the batch paths an already sent, unanswered
// DLQ produce ends the wait with an error at the latest 10s after its 30s
// deadline, whatever ended the produce first, a shutdown included; the shutdown
// then returns nil with the record unsettled if the rest of the cleanup
// succeeds (docs/CONTRACT.md guarantee 6).
// Its produce runs on a goroutine of its own that no one waits for and that
// calls only ProduceSync, so a caller's kgo produce hook may run shortly after
// Run returns.
func Run(ctx context.Context, cfg Config) (err error) {
	cfg, err = cfg.withDefaults()
	if err != nil {
		return err
	}
	w := newWorker(cfg, nil)
	if cfg.Progress != nil {
		// Claim before the client: the loser of the race returns the error
		// without creating a client or joining the group.
		if err := cfg.Progress.claim(w); err != nil {
			return err
		}
		defer cfg.Progress.release(w) // every way out of Run drops the pointer
	}
	// Before the client: kgo can call onAssigned inside NewClient.
	w.startStream(ctx)
	defer w.stopStream()
	cl, err := w.newClient()
	if err != nil {
		return fmt.Errorf("offsetkeeper: create client: %w", err)
	}
	if !w.path.on && cfg.Progress != nil {
		// A batch Run never fills the Progress: it keeps the claim only while its
		// client is created, and the deferred release then finds nothing to drop.
		cfg.Progress.release(w)
	}
	// After the close below, when no kgo callback runs any more: one can find a log
	// reset at any time until then, a failed start included.
	defer func() { err = w.joinFailures(err) }()
	defer func() {
		// Close alone hangs if the last poll did not AllowRebalance (error exit).
		cl.AllowRebalance()
		// Close would leave with a ctx that never expires; leaving first with a
		// bounded one keeps Close from waiting on that request (kgo client.go:1371-1374).
		lctx, cancel := context.WithTimeout(context.Background(), leaveTimeout)
		defer cancel()
		_ = cl.LeaveGroupContext(lctx) // best effort: the session timeout evicts us anyway
		cl.Close()
	}()

	defer w.closed.Store(true) // runs before the client closes
	// Not polled yet; a join may be in flight, so the close above still applies.
	if err := offsetCommitErr(cl); err != nil {
		return err
	}
	if err := w.clientOptsErr(); err != nil {
		return err
	}
	if w.path.err != nil {
		return w.path.err
	}
	if w.cfg.HoldDLQ && !w.path.on {
		// A held dead letter is a streaming feature: the batch paths keep the
		// 30s deadline and the stop it ends in. The deferred close cleans the
		// client up; nothing was polled.
		return fmt.Errorf("offsetkeeper: Config.HoldDLQ needs the streaming path, but this Run takes the batch path: %s", w.path.why)
	}
	w.logPath()
	if err := w.missingDLQErr(ctx); err != nil {
		return err
	}
	if w.path.on {
		return w.runStream()
	}
	// w.ctx ends with the caller's ctx, and when a kgo callback or a hook fails Run.
	// Checking it first means a Run that starts cancelled never polls.
	for w.ctx.Err() == nil {
		fetches := cl.PollRecords(w.ctx, maxPollRecords)
		if fetches.IsClientClosed() {
			return w.failure()
		}
		over := w.ctx.Err() != nil // now: the log sink or a hook may cancel Run on what it is told
		// Before the ctx check: a reset in the poll a cancel ended still counts.
		err := resetErr(fetches)
		fatal := map[*kgo.ErrDataLoss]bool{}
		if joined, ok := err.(interface{ Unwrap() []error }); ok { // errors.Join
			for _, e := range joined.Unwrap() {
				if dl, ok := errors.AsType[*kgo.ErrDataLoss](e); ok {
					fatal[dl] = true
				}
				cfg.Logger.Error("offsetkeeper: log reset", "err", e)
			}
		}
		w.logFetchErrors(fetches, over, fatal)
		w.warnSkips(fetches, nil)
		var stop error
		if !over {
			stop = w.pollErr(fetches)
			for _, err := range unreadable(fetches) {
				stop = errors.Join(stop, err)
			}
		}
		w.firePollErrors()
		// A done ctx without a failure is the shutdown path. The previous batch was
		// already committed, so nothing is pending.
		if err != nil || w.ctx.Err() != nil {
			return errors.Join(err, stop, w.failure())
		}
		// The poll's records first: a poll can bring the last good ones and the
		// error that ends its partition.
		if err := errors.Join(w.batch(ctx, fetches), stop); err != nil {
			return errors.Join(err, w.failure())
		}
		// The loop condition stops here after a cancel: no poll, since kgo
		// would re-take the rebalance gate for nothing.
		cl.AllowRebalance()
	}
	return w.failure()
}

// resetErr stops a batch Run before it handles a poll in which kgo reset a
// partition backward (ResetTo below ConsumedTo): the log was truncated or
// diverged, and what a commit would cover may be replaced. Nothing of that poll
// is handled or committed. A commit that landed before kgo reported the reset
// stays (docs/CONTRACT.md, Not promised).
func resetErr(fetches kgo.Fetches) error {
	var errs []error
	for _, fe := range fetches.Errors() {
		for _, dl := range dataLosses(fe.Err) {
			if dl.ResetTo < dl.ConsumedTo {
				errs = appendDistinct(errs, resetError(dl))
			}
		}
	}
	return errors.Join(errs...)
}

// offsetCommitErr rejects a client whose OffsetCommit could run below v1: v0
// carries no member or generation, so the broker cannot fence a former owner's
// commit. newClient prepends a floor of v1; this checks the effective options.
func offsetCommitErr(cl *kgo.Client) error {
	key := int16(kmsg.OffsetCommit)
	hi, ok := cl.OptValue(kgo.MaxVersions).(*kversion.Versions)
	if !ok {
		return errors.New("offsetkeeper: kgo.MaxVersions is unreadable, so OffsetCommit v1 or above cannot be confirmed")
	}
	if hi != nil {
		if v, _ := hi.LookupMaxKeyVersion(key); v < 1 { // -1 when the key is omitted
			return errors.New("offsetkeeper: kgo.MaxVersions caps OffsetCommit below v1 or omits it: v0 carries no member or generation, so a former owner's commit cannot be fenced; allow OffsetCommit v1 or above")
		}
	}
	lo, ok := cl.OptValue(kgo.MinVersions).(*kversion.Versions)
	if !ok {
		return errors.New("offsetkeeper: kgo.MinVersions is unreadable, so OffsetCommit v1 or above cannot be confirmed")
	}
	if lo != nil {
		if v, has := lo.LookupMaxKeyVersion(key); has && v >= 1 {
			return nil
		}
	}
	return errors.New("offsetkeeper: kgo.MinVersions replaces the OffsetCommit v1 minimum offsetkeeper sets (v0 carries no member or generation): add OffsetCommit v1 to kgo.MinVersions")
}

// dlqTopic is the topic a dead letter reaches: Config.DLQTopic, unless
// kgo.DefaultProduceTopicAlways redirects every produce. "" means no DLQ.
func (w *worker) dlqTopic() string {
	if always, _ := w.cl.OptValue(kgo.DefaultProduceTopicAlways).(bool); always && w.cfg.DLQTopic != "" {
		topic, _ := w.cl.OptValue(kgo.DefaultProduceTopic).(string)
		return topic
	}
	return w.cfg.DLQTopic
}

// clientOptsErr rejects effective options whose harm would show only later: at
// the first dead letter, at the final commit, or as a dead letter that is
// consumed, fails and is dead-lettered again without end.
func (w *worker) clientOptsErr() error {
	if ctx, ok := w.cl.OptValue(kgo.WithContext).(context.Context); ok && ctx.Done() != nil {
		return errors.New("offsetkeeper: kgo.WithContext carries a context that can be cancelled, and cancelling it closes the client before Run commits what it settled: cancel the ctx given to Run instead, or pass context.WithoutCancel")
	}
	dlq := w.dlqTopic()
	if dlq == "" {
		return nil
	}
	if v := w.cl.OptValues(kgo.TransactionalID); len(v) == 2 && v[1] == true {
		return errors.New("offsetkeeper: kgo.TransactionalID is not supported with Config.DLQTopic: Run produces dead letters outside a transaction, so the first one would fail")
	}
	consumes := func(entry string) bool { return entry == dlq }
	if re, _ := w.cl.OptValue(kgo.ConsumeRegex).(bool); re {
		consumes = func(pattern string) bool { // unanchored, as kgo matches; NewClient compiled each one
			ok, _ := regexp.MatchString(pattern, dlq)
			return ok
		}
	}
	topics, _ := w.cl.OptValue(kgo.ConsumeTopics).([]string)
	excluded, _ := w.cl.OptValue(kgo.ConsumeExcludeTopics).([]string) // empty without ConsumeRegex
	if i := slices.IndexFunc(topics, consumes); i >= 0 && !slices.ContainsFunc(excluded, consumes) {
		return fmt.Errorf("offsetkeeper: Config.Topics entry %q would consume the dead-letter topic %q, and a dead letter that fails again is dead-lettered again without end: narrow it, or exclude the topic with kgo.ConsumeExcludeTopics", topics[i], dlq)
	}
	return nil
}

// dlqQuestion asks for one topic and cannot create it. Metadata below v4 has no
// field that forbids it, and a broker with auto creation then creates every topic
// a request names. kgo picks the version per broker connection, just before it
// encodes the request, so the topic is dropped here: the answer then has no topic,
// or at v0 every one that exists, and does not say that this one is missing. A
// type of its own also keeps kgo from storing the answer as its own metadata.
type dlqQuestion struct{ *kmsg.MetadataRequest }

func (q dlqQuestion) SetVersion(v int16) {
	if v < 4 {
		q.Topics = []kmsg.MetadataRequestTopic{} // names none; nil would ask for all, as v0 does with either
	}
	q.MetadataRequest.SetVersion(v)
}

// missingDLQErr returns an error if every answer of the brokers is that the DLQ
// topic does not exist. It asks up to kgo.UnknownTopicRetries + 1 times, since one
// broker may not have heard of a new topic yet, but for dlqCheckTimeout at most.
// Everything else is nil and leaves it to the first dead letter: no answer in
// time, a failed ask, an authorization error, a cancel, a broker or client limited
// to Metadata below v4 (see dlqQuestion), or a topic the produce would create.
func (w *worker) missingDLQErr(ctx context.Context) error {
	topic := w.dlqTopic()
	create, _ := w.cl.OptValue(kgo.AllowAutoTopicCreation).(bool)
	retries, _ := w.cl.OptValue(kgo.UnknownTopicRetries).(int64)
	if topic == "" || create || retries < 0 { // below 0 franz-go never gives up
		return nil
	}
	limit, cancel := context.WithTimeout(ctx, dlqCheckTimeout)
	defer cancel()
	var missing error                  // what every answer so far said
	asks := int(min(retries, 100)) + 1 // the timeout ends it long before 100
	_, _ = retry(limit, asks, 200*time.Millisecond, func(limit context.Context) error {
		req := kmsg.NewPtrMetadataRequest()
		req.AllowAutoTopicCreation = false
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = &topic
		req.Topics = append(req.Topics, rt)
		resp, err := w.cl.Request(limit, dlqQuestion{req})
		if err != nil && limit.Err() != nil {
			return missing // the limit cut this ask short: the answers before it stand
		}
		missing = nil
		if meta, ok := resp.(*kmsg.MetadataResponse); ok && err == nil {
			for _, t := range meta.Topics {
				if t.Topic == nil || *t.Topic != topic {
					continue // a v0 answer lists every topic, with errors of their own
				}
				if err := kerr.ErrorForCode(t.ErrorCode); err == kerr.UnknownTopicOrPartition || err == kerr.InvalidTopicException {
					missing = err
				}
			}
		}
		return missing
	})
	if missing == nil || ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("offsetkeeper: Config.DLQTopic: the broker has no topic %q, so no dead letter could be written; create it before Run starts: %w", topic, missing)
}

// logFetchErrors warns of a poll's fetch errors and queues each for OnPollError;
// once Run is ending, only the resets. An error whose notices are all in logged is
// skipped and each one is added, so a notice is logged once, a fatal one by whoever
// stopped on it.
func (w *worker) logFetchErrors(fetches kgo.Fetches, resetsOnly bool, logged map[*kgo.ErrDataLoss]bool) {
	for _, fe := range fetches.Errors() {
		resets, known := dataLosses(fe.Err), len(logged)
		for _, dl := range resets {
			logged[dl] = true
		}
		// A cancelled poll's own error says nothing.
		if len(resets) > 0 && len(logged) == known || len(resets) == 0 && resetsOnly {
			continue
		}
		w.cfg.Logger.Warn("offsetkeeper: fetch error", "topic", fe.Topic, "partition", fe.Partition, "err", fe.Err)
		w.pollErrors = append(w.pollErrors, PollErrorEvent{Topic: fe.Topic, Partition: pollScope(fe).partition, Err: fe.Err})
	}
}

// warnSkips warns when a poll resumes a partition above the offsets already
// known for it: the records between are gone before they were handled
// (retention or truncation), and a replay gap is possible. An era that
// received records compares with the last offset it received: those are
// handled from memory, so only a gap above them lost anything. A fresh era
// compares with the group's committed offset, the highest of what this Run
// committed for the partition and what the client last read of the group, so a
// partition another member advanced is not warned about on a rebalance, and a
// streaming era's own raw commits, which update no kgo cache, are still
// accounted for. A compaction gap keeps the log's start, a partition with no
// commit has no expectation, and a log start at or below 0 warns nothing: the
// check is cheap when no partition is a candidate. One warning per partition,
// ownership and log start. The check is an offset comparison and cannot see
// inside the gap: a partition kgo stripped for being empty, and a gap that
// held only transaction control markers, aborted records or records compacted
// away, are not distinguishable from deleted user records, so a transactional
// topic can warn falsely (README, "Plan for these limits"). mixed names the
// partitions of a changed topic id, which are not this Run's records to account
// for. Only the poll loops call it. mu guards the era and recreated set read
// here; the committed offsets and the log run after it is released, so no user
// handler runs under mu.
func (w *worker) warnSkips(fetches kgo.Fetches, mixed map[topicPart]bool) {
	type gap struct {
		tp        topicPart
		start     int64
		first     int64 // the chunk's first record: nothing at or past it was skipped
		committed int64 // what this Run's era committed; 0 for a fresh era or the batch path
		p         *part // the era; nil on the batch path, which has no eras
	}
	var fresh, received []gap
	next := map[topicPart]int64{} // past the chunk before, when a poll returns a partition in several
	// The highest log start among a partition's chunks judges all of them: a
	// later one can tell of a deletion that the gap before an earlier one shows.
	starts := map[topicPart]int64{}
	fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
		tp := topicPart{fp.Topic, fp.Partition}
		starts[tp] = max(starts[tp], fp.LogStartOffset)
	})
	w.mu.Lock()
	fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
		tp := topicPart{fp.Topic, fp.Partition}
		if len(fp.Records) == 0 || mixed[tp] || w.recreated[fp.Topic] {
			return
		}
		p, prev := w.parts[tp], next[tp]
		next[tp] = fp.Records[len(fp.Records)-1].Offset + 1
		if prev == 0 && p != nil {
			prev = p.prev
		}
		start, first := starts[tp], fp.Records[0].Offset
		if start <= 0 {
			return
		}
		if prev > 0 {
			// Records this member already received are handled from memory: only
			// a gap above the last offset received could have deleted them.
			if prev < min(start, first) && (p == nil || start > p.warnedSkip) {
				if p != nil {
					p.warnedSkip = start
				}
				received = append(received, gap{tp, start, first, prev, p})
			}
			return
		}
		if p != nil && start <= p.warnedSkip {
			return // this ownership already warned about this log start
		}
		fresh = append(fresh, gap{tp, start, first, committedOf(p), p})
	})
	w.mu.Unlock()
	var committed map[string]map[int32]kgo.EpochOffset
	if len(fresh) > 0 { // no candidate: no committed-offset map to copy
		committed = w.cl.CommittedOffsets()
	}
	// One warning per partition: a fresh candidate is its earliest chunk, so it
	// goes first, then the received gaps in chunk order.
	warned := map[topicPart]bool{}
	for _, g := range fresh {
		want, has := g.committed, g.committed > 0
		if eo, ok := committed[g.tp.topic][g.tp.partition]; ok {
			has, want = true, max(want, eo.Offset)
		}
		if !has || want >= min(g.start, g.first) {
			continue
		}
		if g.p != nil {
			g.p.warnedSkip = g.start
		}
		warned[g.tp] = true
		w.warnSkip(g.tp, g.start, want)
	}
	for _, g := range received {
		if !warned[g.tp] {
			warned[g.tp] = true
			w.warnSkip(g.tp, g.start, g.committed)
		}
	}
}

// committedOf is p's committed offset, or 0 for the batch path, which has no
// eras.
func committedOf(p *part) int64 {
	if p == nil {
		return 0
	}
	return p.committed
}

// warnSkip logs the skip warning: one per partition, ownership and log start,
// and the callers above have already deduplicated it.
func (w *worker) warnSkip(tp topicPart, start, expected int64) {
	w.cfg.Logger.Warn("offsetkeeper: log start is past the last known checkpoint, possible replay gap",
		"topic", tp.topic, "partition", tp.partition,
		"expected_offset", expected, "start_offset", start)
}

// newClient creates Run's client, selects w.path and sets w.cl. It is the only
// client Run creates: closing a second one would close the caller's SASL
// mechanisms.
func (w *worker) newClient() (*kgo.Client, error) {
	cfg := w.cfg
	// Ours first, so a ClientOpts kgo.MinVersions replaces it and offsetCommitErr
	// asks for v1 back; kgo has no per-request minimum or merge.
	floor := &kversion.Versions{}
	floor.SetMaxKeyVersion(int16(kmsg.OffsetCommit), 1)
	opts := []kgo.Opt{kgo.MinVersions(floor)}
	// Ours go first: a ClientOpts callback replaces ours, never the reverse, and
	// our hook (WithHooks appends) runs before a caller's can see this client.
	opts = append(opts, kgo.WithHooks(selectHook{w}), kgo.OnPartitionsAssigned(w.onAssigned), kgo.OnPartitionsRevoked(w.onRevoked), kgo.OnPartitionsLost(w.onLost))
	// After the callbacks, which a test replays by index; a ClientOpts value
	// later still wins. Every Run sets the wait, the batch path of the default
	// ByPartition included.
	opts = append(opts, kgo.FetchMaxWait(fetchMaxWait), kgo.OnOffsetsFetched(w.onOffsetsFetched))
	opts = append(opts, cfg.ClientOpts...)
	// These go last: later options win, so a ClientOpts value cannot turn
	// auto-commit back on or drop the rebalance gate the commit path relies on.
	opts = append(opts,
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	cl, err := kgo.NewClient(opts...)
	w.cl = cl
	if err == nil {
		w.created.Store(true)
		start, _ := cl.OptValue(kgo.ConsumeStartOffset).(kgo.Offset)
		adjust, _ := cl.OptValue(kgo.AdjustFetchOffsetsFn).(func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error))
		// Both AtStart forms read the whole log, so they never skip and need no
		// pin; the NoResetOffset form starts at the log start too. Any other
		// start — AtEnd, or AtStart moved past the log start by a positive
		// Relative — can skip, so it pins. Comparing the whole Offset keeps
		// AtStart().Relative(positive) pinning.
		w.pins = start != kgo.NewOffset().AtStart() && start != kgo.NoResetOffset().AtStart() && adjust == nil
		reset, _ := cl.OptValue(kgo.ConsumeResetOffset).(kgo.Offset)
		rewind := reset.EpochOffset().Offset == kgo.RewindOffset(0).EpochOffset().Offset
		w.pinsStale = reset != kgo.NewOffset().AtStart() && !rewind && adjust == nil
	}
	return cl, err
}

// batch handles one poll: one goroutine per lane (a partition is one lane with
// ByPartition), then one synchronous commit of every partition's settled prefix.
// It commits even when it is about to return an error or the ctx is done, so
// work already settled is not redone.
func (w *worker) batch(ctx context.Context, fetches kgo.Fetches) error {
	admitted := time.Now()
	// A failure in one lane cancels the others: Run is about to return, so
	// their remaining records would only be redelivered. Handlers that fail
	// because of this cancel are unsettled, same as on shutdown.
	bctx, cancel := context.WithCancel(ctx)
	defer cancel()

	byPart := byPartition(fetches) // one lane per key (or per partition) holds by construction
	if w.sem != nil && len(byPart) > w.cfg.MaxConcurrency && !w.warned {
		w.warned = true
		w.cfg.Logger.Warn("offsetkeeper: Config.MaxConcurrency is below the partitions of one poll", "max_concurrency", w.cfg.MaxConcurrency, "partitions", len(byPart))
	}

	if pins := w.unpinned(byPart); len(pins) > 0 {
		first := make([]*kgo.Record, 0, len(pins))
		for tp := range pins {
			first = append(first, before(byPart[tp][0]))
		}
		if err := w.commitBatch(ctx, first, false); err != nil {
			return fmt.Errorf("offsetkeeper: commit: %w", err)
		}
	}

	var (
		wg    sync.WaitGroup
		parts []*partBatch
	)
	for _, recs := range byPart {
		pb := &partBatch{items: make([]*item, len(recs))}
		for i, r := range recs {
			pb.items[i] = &item{rec: r, admitted: admitted}
		}
		parts = append(parts, pb)
		for _, lane := range w.lanes(pb.items) {
			res := &laneResult{}
			pb.lanes = append(pb.lanes, res)
			wg.Go(func() {
				returned := false
				defer func() {
					if returned {
						return
					}
					// The goroutine is unwinding without returning: runtime.Goexit
					// (t.FailNow, t.Skip, a library) that recover() cannot stop.
					// The record in hand is neither settled nor failed, and kgo
					// will not redeliver the rest of the batch, so Run must stop
					// or the next batch's commit would skip it.
					res.err = goexitError(res.cur.rec)
					cancel()
				}()
				w.runLane(bctx, lane, res)
				returned = true
				if res.err != nil {
					cancel()
				}
			})
		}
	}
	wg.Wait()

	// The prefix of a partition is the leading run of settled items, whichever
	// lane settled them; a lane's stop leaves a hole that ends the prefix.
	var (
		toCommit []*kgo.Record
		prefix   = make([]int, len(parts))
		errs     []error
	)
	for i, pb := range parts {
		prefix[i] = prefixLen(pb.items)
		if k := prefix[i]; k > 0 {
			toCommit = append(toCommit, commitRecord(pb.items, nil, k, w.pinsStale))
		}
		for _, l := range pb.lanes {
			if l.err != nil {
				errs = append(errs, l.err)
			}
		}
	}
	if len(toCommit) > 0 {
		// CommitRecords commits offset+1 of the highest record per partition with
		// no contiguity check, so we pass only the last record of each settled prefix.
		cerr := w.commitBatch(ctx, toCommit, len(errs) != 0)
		if cerr != nil {
			errs = append(errs, fmt.Errorf("offsetkeeper: commit: %w", cerr))
		}
		if w.cfg.Hooks.OnCommit != nil {
			for i, pb := range parts {
				if k := prefix[i]; k > 0 {
					ev := commitEvent(pb.items, k, cerr)
					ev.Offset = commitRecord(pb.items, nil, k, w.pinsStale).Offset + 1
					safeHook(w, "OnCommit", w.cfg.Hooks.OnCommit, ev)
				}
			}
		}
	}
	return errors.Join(errs...)
}

// unpinned returns the partitions of byPart whose restart could skip what this
// poll brought: no checkpoint and a start policy that can skip, or a checkpoint
// below the first record, out of range once the log start passes it, and such a
// reset.
func (w *worker) unpinned(byPart map[topicPart][]*kgo.Record) map[topicPart]bool {
	if !w.pins && !w.pinsStale || len(byPart) == 0 {
		return nil
	}
	known := w.cl.CommittedOffsets()
	out := map[topicPart]bool{}
	for tp, recs := range byPart {
		at, ok := known[tp.topic][tp.partition]
		if !ok && w.pins || ok && w.pinsStale && at.Offset < recs[0].Offset {
			out[tp] = true
		}
	}
	return out
}

// commitBatch gives a live batch a separate, bounded wait for kgo to finish
// joining and syncing before starting the ordinary commit timeout.
func (w *worker) commitBatch(ctx context.Context, records []*kgo.Record, stopping bool) error {
	if stopping || ctx.Err() != nil {
		// The settled prefix still commits on shutdown or a processing error.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		defer cancel()
		return commitConfirmed(cctx, w.cl, records)
	}

	rebalance := w.cl.OptValue(kgo.RebalanceTimeout).(time.Duration)
	cctx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancel(nil)
	expire := func() { cancel(context.DeadlineExceeded) }
	timer := time.AfterFunc(max(rebalance, commitTimeout), expire)
	var once sync.Once
	start := func() {
		once.Do(func() { timer.Reset(commitTimeout) })
	}
	// Either sending the commit or cancelling Run starts the 10s clock,
	// whichever happens first. A later pre-commit cannot extend shutdown.
	stop := context.AfterFunc(ctx, start)
	defer func() {
		stop()
		once.Do(func() {})
		timer.Stop()
	}()
	hook := kgo.PreCommitFnContext(context.Background(), func(*kmsg.OffsetCommitRequest) error {
		start()
		return nil
	})
	err := commitConfirmed(commitClockContext{cctx, hook}, w.cl, records)
	if errors.Is(err, context.Canceled) && errors.Is(context.Cause(cctx), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return err
}

// commitConfirmed commits records like kgo.CommitRecords, which reports only
// the errors a response carries: a response may leave a requested partition
// out, and that partition is then not confirmed. Here every requested
// partition must come back with code 0 — a response that repeats it and
// carries any other code fails on that code — or the error names the first
// left out. A [kgo.PreCommitFnContext] function on ctx may veto the commit or
// edit its metadata, on a copy of the request (see guardPreCommit).
func commitConfirmed(ctx context.Context, cl *kgo.Client, records []*kgo.Record) error {
	offsets := map[string]map[int32]kgo.EpochOffset{}
	for _, r := range records {
		ps := offsets[r.Topic]
		if ps == nil {
			ps = map[int32]kgo.EpochOffset{}
			offsets[r.Topic] = ps
		}
		if at, ok := ps[r.Partition]; ok && at.Offset >= r.Offset+1 {
			continue // the highest offset per partition wins, as CommitRecords does
		}
		ps[r.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset + 1}
	}
	var rerr error
	ctx = commitGuardContext{ctx, kgo.PreCommitFnContext(context.Background(), nil)}
	cl.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, req *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			rerr = err
			return
		}
		for _, rt := range req.Topics {
			for _, rp := range rt.Partitions {
				if e := confirmed(resp, rt, rp.Partition); e != nil {
					if errors.Is(e, errNoResult) {
						e = fmt.Errorf("%s/%d: %w", rt.Topic, rp.Partition, e)
					}
					rerr = e
					return
				}
			}
		}
	})
	return rerr
}

// confirmed is the response's verdict for reqTopic's partition: a response
// names its topics by id when the request did, else by name. A response may
// repeat a partition, so any nonzero code among its results for the partition
// is the verdict, even one after a code 0; a partition the response leaves out
// entirely is errNoResult.
func confirmed(resp *kmsg.OffsetCommitResponse, reqTopic kmsg.OffsetCommitRequestTopic, partition int32) error {
	var found bool
	for _, t := range resp.Topics {
		if t.TopicID != noID && t.TopicID != reqTopic.TopicID || t.TopicID == noID && t.Topic != reqTopic.Topic {
			continue
		}
		for _, p := range t.Partitions {
			if p.Partition == partition {
				found = true
				if e := kerr.ErrorForCode(p.ErrorCode); e != nil {
					return e
				}
			}
		}
	}
	if !found {
		return errNoResult
	}
	return nil
}

var errCommitAltered = errors.New("a kgo.PreCommitFnContext function changed more than the commit's metadata, so the commit was not sent")

// commitGuardContext wraps the pre-commit function of its context, identified
// by kgo's own key as in commitClockContext, with guardPreCommit.
type commitGuardContext struct {
	context.Context
	probe context.Context
}

func (c commitGuardContext) Value(key any) any {
	v := c.Context.Value(key)
	if fn, ok := v.(func(*kmsg.OffsetCommitRequest) error); ok && c.probe.Value(key) != nil {
		return guardPreCommit(fn)
	}
	return v
}

// guardPreCommit runs fn and fails the commit if fn changed what is committed,
// or under whose membership: we would report the records we meant as committed.
func guardPreCommit(fn func(*kmsg.OffsetCommitRequest) error) func(*kmsg.OffsetCommitRequest) error {
	return func(req *kmsg.OffsetCommitRequest) error {
		// fn gets a copy, never the request kgo sends and re-sends: only its
		// metadata comes back, so nothing it keeps can reach a commit.
		want, theirs := withoutMetadata(req), withoutMetadata(req)
		copyMetadata(&theirs, req)
		if err := fn(&theirs); err != nil {
			return err
		}
		if !reflect.DeepEqual(withoutMetadata(&theirs), want) {
			return errCommitAltered
		}
		copyMetadata(req, &theirs)
		return nil
	}
}

// copyMetadata copies the metadata of from's partitions to to's, which has the
// same partitions in the same order.
func copyMetadata(to, from *kmsg.OffsetCommitRequest) {
	for i, t := range from.Topics {
		for j, p := range t.Partitions {
			if p.Metadata != nil {
				p.Metadata = kmsg.StringPtr(*p.Metadata)
			}
			to.Topics[i].Partitions[j].Metadata = p.Metadata
		}
	}
}

// withoutMetadata is a copy of req that shares nothing fn could write to,
// UnknownTags aside, with every partition's metadata dropped.
func withoutMetadata(req *kmsg.OffsetCommitRequest) kmsg.OffsetCommitRequest {
	r := *req
	if r.InstanceID != nil {
		id := *r.InstanceID
		r.InstanceID = &id
	}
	r.Topics = slices.Clone(r.Topics)
	for i := range r.Topics {
		r.Topics[i].Partitions = slices.Clone(r.Topics[i].Partitions)
		for j := range r.Topics[i].Partitions {
			r.Topics[i].Partitions[j].Metadata = nil
		}
	}
	return r
}

// commitClockContext composes kgo's pre-commit context callback with one the
// caller may have provided, using kgo's own context to identify its key.
type commitClockContext struct {
	context.Context
	clock context.Context
}

func (c commitClockContext) Value(key any) any {
	if start, ok := c.clock.Value(key).(func(*kmsg.OffsetCommitRequest) error); ok {
		return func(req *kmsg.OffsetCommitRequest) error {
			if err := start(req); err != nil {
				return err
			}
			if fn, ok := c.Context.Value(key).(func(*kmsg.OffsetCommitRequest) error); ok {
				return fn(req)
			}
			return nil
		}
	}
	return c.Context.Value(key)
}

// commitEvent describes the commit attempt of items[:k], k > 0, of one partition.
// Its numbers describe that attempted prefix whether or not the commit succeeded.
func commitEvent(items []*item, k int, err error) CommitEvent {
	var latest time.Time
	var gap time.Duration
	for _, it := range items[:k] {
		if it.settledAt.After(latest) {
			latest = it.settledAt
		}
		gap = max(gap, latest.Sub(it.settledAt)) // it was committable only once every lower offset had settled
	}
	last := items[k-1].rec
	return CommitEvent{Topic: last.Topic, Partition: last.Partition, Offset: last.Offset + 1, Records: k, GapWait: gap, InFlight: len(items) - k, Err: err}
}

// runLane settles items (one lane, offset order) one at a time and stops at the
// first record that is not settled: a later record of the lane must never be
// handled, and the prefix must never reach past it. res.err stays nil when it
// stopped because ctx is done.
func (w *worker) runLane(ctx context.Context, items []*item, res *laneResult) {
	for _, it := range items {
		if ctx.Err() != nil {
			return
		}
		res.cur = it
		if ok, err := w.settle(ctx, it); !ok {
			res.err = err
			return
		}
	}
}

// acquire takes a MaxConcurrency slot, or returns ctx.Err() if ctx ends first.
// Only the handler call holds a slot, never a backoff wait or a DLQ produce.
func (w *worker) acquire(ctx context.Context) error {
	return w.acquireUnless(ctx, nil)
}

// take takes one of the slots — a handler slot or a probe token — or returns
// ctx.Err() if ctx ends first, or errEraEnded once ended is closed. A nil slots
// or a nil ended never is a gate.
func take(ctx context.Context, slots chan struct{}, ended <-chan struct{}) error {
	if slots == nil {
		err := ctx.Err()
		if err == nil && isClosed(ended) {
			err = errEraEnded
		}
		return err
	}
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-ended:
		return errEraEnded
	}
	// select picks at random when both are ready; a cancelled run, or an ended
	// era, must not start a handler.
	err := ctx.Err()
	if err == nil && isClosed(ended) {
		err = errEraEnded
	}
	if err != nil {
		<-slots
	}
	return err
}

// acquireUnless is acquire that also gives up, with errEraEnded, once ended is
// closed. A nil ended never is.
func (w *worker) acquireUnless(ctx context.Context, ended <-chan struct{}) error {
	return take(ctx, w.sem, ended)
}

func (w *worker) release() {
	if w.sem != nil {
		<-w.sem
	}
}

// acquireProbe takes one of the probe tokens bounding how many held tries of
// one Run probe at once, before the handler slot: the wait ends with the era,
// like the slot's. Only a resumed held try takes one; a nil probes is no
// bound.
func (w *worker) acquireProbe(ctx context.Context, ended <-chan struct{}) error {
	return take(ctx, w.probes, ended)
}

// releaseProbe frees the token its holder took, on every exit of the try —
// return, panic or runtime.Goexit — like the handler slot's release.
func (w *worker) releaseProbe() {
	if w.probes != nil {
		<-w.probes
	}
}

// goexitError says that handling r unwound without returning.
func goexitError(r *kgo.Record) error {
	return fmt.Errorf("offsetkeeper: handler or hook for %s/%d offset %d did not return (runtime.Goexit)", r.Topic, r.Partition, r.Offset)
}

// settle reports whether it.rec is settled: its handler returned nil, or its DLQ
// record was acked; it then records the outcome in it. (false, nil) means ctx
// ended first and the record stays unsettled; (false, err) means Run must stop.
func (w *worker) settle(ctx context.Context, it *item) (bool, error) {
	attempts, dead, ok, err := w.resolve(ctx, it)
	if ok {
		if dead {
			w.logDeadLettered(it.rec, attempts)
		}
		w.finish(it, attempts, dead)
	}
	return ok, err
}

// resolve is settle without the settled bookkeeping and reports: it runs the
// attempts and the DLQ produce, and leaves marking it to the caller.
func (w *worker) resolve(ctx context.Context, it *item) (attempts int, dead, ok bool, err error) {
	r := it.rec
	attempts, err = retryNotify(ctx, w.cfg.MaxAttempts, w.cfg.Backoff, it.ended, func(ctx context.Context) error {
		ended := it.ended
		if !it.started.IsZero() && !isUnavailable(it.lastErr) {
			ended = nil // a record already started keeps its retries while its era drains; a held one does not
		}
		// A resumed held try probes behind a token of its own, taken before
		// its handler slot, so many held keys with slow probes cannot take
		// every slot and starve the healthy ones. The token frees on every
		// exit of the try, like the slot's.
		resumed := ended != nil && !it.started.IsZero()
		free := func() {}
		if resumed {
			if err := w.acquireProbe(ctx, ended); err != nil {
				return err
			}
			free = sync.OnceFunc(w.releaseProbe)
			defer free()
		}
		// Every attempt reads handling from here, before the slot wait. Set once
		// any probe token is held, so a held try waiting for one still reads
		// unavailable.
		if it.phase != nil {
			atomic.StoreUint32(it.phase, phaseHandling)
		}
		if err := w.acquireUnless(ctx, ended); err != nil {
			return err
		}
		// A resumed held try also runs on a context that ends with its era, so a
		// cooperative handler stops with the partition instead of outlasting a
		// revoke. First calls and counted retries keep the era's context.
		hctx := ctx
		if resumed {
			var cancel context.CancelFunc
			hctx, cancel = context.WithCancel(ctx)
			// ended is a channel, not a context: a watcher of its own, owned by
			// this call, ends the try's context when the era does.
			bridge, watched := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(watched)
				select {
				case <-it.ended:
					cancel()
					free()
				case <-bridge:
				}
			}()
			defer func() { close(bridge); <-watched; cancel() }()
		}
		// handle frees the slot on return, so the logs below run without one: a
		// slow log sink must not hold up other keys.
		err := w.handle(hctx, it)
		free()
		if err != nil {
			// A resumed held try whose era ended returns whatever the tear-down
			// left it, cancel or not: not a verdict on the record. Keep its hold
			// as lastErr so nothing reports the try late, and log nothing but a
			// panic.
			eraEnded := hctx != ctx && isClosed(it.ended)
			if !eraEnded {
				it.lastErr = err
			}
			var pe *panicError
			if errors.As(err, &pe) {
				w.cfg.Logger.Error("offsetkeeper: handler panic", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "panic", pe.val, "stack", string(pe.stack))
			}
			if !eraEnded && ctx.Err() == nil {
				msg := "offsetkeeper: handler failed"
				attrs := []any{"topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "err", err}
				log := true
				if isUnavailable(err) {
					msg = "offsetkeeper: handler reports an outage"
					// A held try's outage line: at most one per 10s per partition
					// ownership, counting the tries it suppressed. A first try's
					// line and every counted retry's line stay as they were.
					if resumed && it.part != nil {
						w.mu.Lock()
						due, suppressed := it.part.probeLogAt(time.Now())
						w.mu.Unlock()
						log = due
						if due && suppressed > 0 {
							attrs = append(attrs, "suppressed", suppressed)
						}
					}
				}
				if log {
					w.cfg.Logger.Warn(msg, attrs...)
				}
			}
		}
		return err
	}, func(attempt int, err error, backoff time.Duration) {
		// Once, outside any lock: the caller's error can run code of its own (As,
		// Unwrap), which may call Snapshot, and the phase and the event below
		// share this one verdict.
		unavailable := isUnavailable(err)
		if it.phase != nil {
			if unavailable {
				atomic.StoreUint32(it.phase, phaseUnavailable)
			} else {
				atomic.StoreUint32(it.phase, phaseBackoff)
			}
		}
		safeHook(w, "OnRetry", w.cfg.Hooks.OnRetry, RetryEvent{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Attempt: attempt, Err: err, Backoff: backoff, Unavailable: unavailable})
	})
	if err == nil {
		return attempts, false, true, nil
	}
	// By identity, never errors.Is: the error may be a handler's own, whose Is
	// method is caller code and must not impersonate this sentinel. Only
	// acquireUnless and acquireProbe return it, and retryNotify hands it on
	// unwrapped.
	if err == errEraEnded {
		return 0, false, false, nil
	}
	if ctx.Err() != nil {
		// A handler error while ctx is cancelled is usually the handler giving up
		// because of the cancel: not evidence the record is bad, so no DLQ. it.lastErr
		// keeps it; settleChild passes on a failure that is not the cancel itself.
		return attempts, false, false, nil
	}
	herr := fmt.Errorf("offsetkeeper: %s/%d offset %d failed after %d attempt(s): %w", r.Topic, r.Partition, r.Offset, attempts, err)
	if w.cfg.DLQTopic == "" || isUnavailable(err) { // an outage (batch path): the record is not bad
		return attempts, false, false, herr
	}
	if it.phase != nil {
		atomic.StoreUint32(it.phase, phaseDeadLetter) // the produce below may wait
	}
	if derr := w.deadLetter(ctx, it, attempts, err); derr != nil {
		if derr == errEraEnded {
			// The era ended while the dead letter was held: the record stays
			// unsettled, nothing commits past it, and a late ack settles nothing.
			return attempts, false, false, nil
		}
		if ctx.Err() != nil {
			if !isCancel(derr) {
				it.lastErr = errors.Join(err, derr) // r stays unsettled; logLate may report why
			}
			return attempts, false, false, nil // produce was cut short by shutdown
		}
		return attempts, false, false, errors.Join(herr, derr)
	}
	return attempts, true, true, nil
}

// Without this line a MaxAttempts=1 failure is indistinguishable from a dropped record.
func (w *worker) logDeadLettered(r *kgo.Record, attempts int) {
	w.cfg.Logger.Warn("offsetkeeper: dead-lettered", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "dlq_topic", w.dlqTopic(), "attempts", attempts)
}

// finish marks it settled and fires OnSettled.
func (w *worker) finish(it *item, attempts int, dead bool) {
	it.done, it.settledAt = true, time.Now()
	w.reportSettled(it, attempts, dead)
}

// reportSettled fires OnSettled for it, whose settledAt is set.
func (w *worker) reportSettled(it *item, attempts int, dead bool) {
	r := it.rec
	safeHook(w, "OnSettled", w.cfg.Hooks.OnSettled, SettleEvent{
		Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Attempts: attempts, DeadLettered: dead, LastErr: it.lastErr,
		QueueWait: it.started.Sub(it.admitted), HandleTime: it.settledAt.Sub(it.started),
	})
}

// panicError is a recovered handler panic; settle logs it once the slot is free.
type panicError struct {
	val   any
	stack []byte
}

func (e *panicError) Error() string { return fmt.Sprintf("handler panic: %v", e.val) }

// handle makes one attempt for it under the slot the caller acquired and frees
// the slot on return, panic or runtime.Goexit. A panic becomes a *panicError, so
// one bad record cannot kill the process or its partition.
func (w *worker) handle(ctx context.Context, it *item) (err error) {
	defer w.release()
	if it.started.IsZero() {
		it.started = time.Now()
	}
	returned := false
	defer func() {
		// Not p != nil: under GODEBUG=panicnil=1 a panic(nil) recovers as nil. A
		// runtime.Goexit comes here too, but it unwinds on and nothing reads err.
		if p := recover(); !returned {
			err = &panicError{p, debug.Stack()}
		}
	}()
	// A fresh copy per attempt: kgo's produce path rewrites Partition and Offset
	// on a record it is given, and it.rec is what the commit and the DLQ read.
	c := *it.rec
	err = w.cfg.Handler(ctx, &c)
	returned = true
	return err
}
