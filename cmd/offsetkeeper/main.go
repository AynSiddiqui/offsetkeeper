// Command offsetkeeper provides CLI tools for managing dead-letter queues.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/internal/dlq"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"
)

// pingTimeout bounds the initial broker reachability probe; var so tests can shorten it.
var pingTimeout = 15 * time.Second

// previewTimeout bounds one -dry-run preview: connection and scan together.
// var so tests can shorten it.
var previewTimeout = 30 * time.Second

// previewRowCap is the default of -max-rows: the rows one -dry-run preview
// prints. Reaching it makes the result incomplete, even when the cap happens
// to coincide with the last row: the preview cannot tell. var so tests can
// shorten it.
var previewRowCap = 10_000

// onceFlag is a bool flag that accepts only the bare form or =true, and only
// once: -dry-run and -skip-missing-route. The value is not echoed on
// rejection: it may be a misplaced password.
type onceFlag struct {
	name string
	seen bool
}

func (o *onceFlag) String() string { return "true" }

func (o *onceFlag) IsBoolFlag() bool { return true }

func (o *onceFlag) Set(v string) error {
	if o.seen || v != "true" {
		return fmt.Errorf("value for -%[1]s: only the bare flag or -%[1]s=true is accepted, at most once", o.name)
	}
	o.seen = true
	return nil
}

// topicList is -allow-topic: a repeatable, comma-separated list of destination
// topics. It counts its own parses, like intFlag, so a spelling the flag
// package took as another flag's value never reaches Set and the surplus is
// refused before connecting.
type topicList struct {
	seen   int
	topics []string
}

func (l *topicList) String() string { return strings.Join(l.topics, ",") }

func (l *topicList) Set(v string) error {
	for _, t := range strings.Split(v, ",") {
		if t = strings.TrimSpace(t); t == "" {
			return errors.New("value for -allow-topic: every comma-separated topic name must be non-empty")
		}
		l.topics = append(l.topics, t)
	}
	l.seen++
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// run parses CLI args and executes the requested subcommand.
// Returns 0 on success, 1 on runtime error, 2 on usage/flag error.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	// Before anything can be echoed. A password file's content is redacted
	// from where it is read.
	stderr = redact(stderr, os.Getenv(passwordEnv))
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	switch args[0] {
	case "dlq":
		return runDLQ(ctx, args[1:], stdout, stderr)
	case "-h", "--help", "-help", "help":
		printUsage(stderr)
		return 2
	default:
		fmt.Fprintf(stderr, "unknown command: %s\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: offsetkeeper <command> [flags]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Commands:")
	fmt.Fprintln(w, "  dlq list    List records in a dead-letter queue")
	fmt.Fprintln(w, "  dlq replay  Replay records from a dead-letter queue")
}

func printDLQUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: offsetkeeper dlq <subcommand> [flags]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Subcommands:")
	fmt.Fprintln(w, "  list    List records in a dead-letter queue")
	fmt.Fprintln(w, "  replay  Replay records from a dead-letter queue")
}

func initFlagSet(name, usage string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: %s\n\nFlags:\n", usage)
		fs.PrintDefaults()
	}
	return fs
}

func parseBrokers(raw string) []string {
	var list []string
	for _, b := range strings.Split(raw, ",") {
		if b = strings.TrimSpace(b); b != "" {
			list = append(list, b)
		}
	}
	return list
}

// newClient creates a client for brokers with the connection options of
// [connFlags]. It fails fast by pinging the brokers with a 15s timeout.
func newClient(ctx context.Context, brokers []string, connOpts []kgo.Opt) (*kgo.Client, error) {
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers...)}, connOpts...)...)
	if err != nil {
		return nil, fmt.Errorf("create client: %w", err)
	}
	pctx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := cl.Ping(pctx); err != nil {
		cl.Close()
		// Not wrapped: ownText must cut the broker's words before the hint.
		return nil, fmt.Errorf("connect to brokers %s: %s (%s)", strings.Join(brokers, ","), ownText(err), connectHint(err))
	}
	return cl, nil
}

// escape makes free text safe for one tab-separated line: backslash, quote,
// tab, newline and other control or non-printable characters become Go escapes.
func escape(s string) string {
	q := strconv.Quote(s)
	return q[1 : len(q)-1]
}

func validateCommon(fs *flag.FlagSet, brokers, topic string, stderr io.Writer) ([]string, bool) {
	if fs.NArg() > 0 {
		// Not echoed: a stray argument may be a password.
		fmt.Fprintf(stderr, "unexpected positional arguments (%d)\n", fs.NArg())
		fs.Usage()
		return nil, false
	}
	if brokers == "" || topic == "" {
		fmt.Fprintln(stderr, "error: -brokers and -topic are required")
		fs.Usage()
		return nil, false
	}
	brokerList := parseBrokers(brokers)
	if len(brokerList) == 0 {
		fmt.Fprintln(stderr, "error: -brokers must contain at least one broker address")
		fs.Usage()
		return nil, false
	}
	return brokerList, true
}

func runDLQ(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printDLQUsage(stderr)
		return 2
	}
	switch args[0] {
	case "list":
		return runDLQList(ctx, args[1:], stdout, stderr)
	case "replay":
		return runDLQReplay(ctx, args[1:], stdout, stderr)
	case "-h", "--help", "-help", "help":
		printDLQUsage(stderr)
		return 2
	default:
		fmt.Fprintf(stderr, "unknown dlq subcommand: %s\n", args[0])
		printDLQUsage(stderr)
		return 2
	}
}

func runDLQList(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := initFlagSet("dlq list", "offsetkeeper dlq list -brokers <brokers> -topic <topic> "+connUsage+"\n\n"+
		"Rows print as they arrive: offsets in order within a partition, partitions interleaved.\n"+
		"source_topic and error are escaped (\\t, \\n, \\\\, \\\", non-printable bytes) so each record is one line.", stderr)
	brokers := fs.String("brokers", "", "comma-separated Kafka broker addresses (required)")
	topic := fs.String("topic", "", "DLQ topic name (required)")
	conn := addConnFlags(fs)
	if !parseFlags(fs, args) {
		return 2
	}
	brokerList, ok := validateCommon(fs, *brokers, *topic, stderr)
	if !ok {
		return 2
	}
	// list has no -dry-run flag: any argument spelling it was taken as
	// another flag's value. Its own fixed refusal: replay's advice to pass
	// -dry-run on its own does not apply to a subcommand without the flag.
	if flagSpellings(args, "dry-run") > 0 {
		fmt.Fprintln(stderr, errSwallowedDryRunList)
		return 2
	}
	connOpts, secret, err := conn.options(fs, stderr)
	stderr = redact(stderr, secret)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		fs.Usage()
		return 2
	}
	withSASL := secret != ""

	cl, err := newClient(ctx, brokerList, connOpts)
	if err != nil {
		return fail(stderr, err, withSASL)
	}
	defer cl.Close()

	// The header waits for the first row or a clean finish, so a failed List
	// (missing topic) prints no header. A failed write stops the listing.
	headerDone := false
	header := func() error {
		if headerDone {
			return nil
		}
		headerDone = true
		_, err := fmt.Fprintln(stdout, "partition\toffset\tsource_topic\tsource_partition\tsource_offset\tattempts\terror")
		return err
	}
	err = dlq.List(ctx, cl, *topic, func(e dlq.Entry) error {
		if err := header(); err != nil {
			return err
		}
		_, err := fmt.Fprintf(stdout, "%d\t%d\t%s\t%d\t%d\t%d\t%s\n", e.Record.Partition, e.Record.Offset, escape(e.SourceTopic), e.SourcePartition, e.SourceOffset, e.Attempts, escape(e.Err))
		return err
	})
	if err == nil {
		err = header()
	}
	if err != nil {
		return fail(stderr, err, withSASL)
	}
	return 0
}

// flagSpellings counts the raw arguments that spell the flag name: the exact
// -name and --name, and the -name=<value> and --name=<value> prefixes.
// -topic=-dry-run does not match: it names a topic literally.
func flagSpellings(args []string, name string) int {
	n := 0
	for _, a := range args {
		if a == "-"+name || a == "--"+name || strings.HasPrefix(a, "-"+name+"=") || strings.HasPrefix(a, "--"+name+"=") {
			n++
		}
	}
	return n
}

// errSwallowedDryRun is the fixed refusal when an argument spelling -dry-run
// was taken as another flag's value instead: it echoes no value, which may be
// a misplaced password.
const errSwallowedDryRun = "error: -dry-run was taken as another flag's value; pass it on its own, as -dry-run or -dry-run=true"

// errSwallowedMaxRows is the same refusal for -max-rows, which bounds the
// preview only.
const errSwallowedMaxRows = "error: -max-rows was taken as another flag's value; pass it on its own, as -max-rows N or -max-rows=N, with -dry-run"

// errSwallowedLimit is the same refusal for -limit, which bounds a bulk
// replay.
const errSwallowedLimit = "error: -limit was taken as another flag's value; pass it on its own, as -limit N or -limit=N, with a bulk replay"

// errSwallowedRate is the same refusal for -rate, which paces a bulk replay.
const errSwallowedRate = "error: -rate was taken as another flag's value; pass it on its own, as -rate N or -rate=N, with a bulk replay"

// errSwallowedSkip is the same refusal for -skip-missing-route, which bounds a
// bulk replay.
const errSwallowedSkip = "error: -skip-missing-route was taken as another flag's value; pass it on its own, as -skip-missing-route or -skip-missing-route=true, with a bulk replay"

// errSwallowedAllowTopic is the same refusal for -allow-topic, which restricts
// a live replay's destinations.
const errSwallowedAllowTopic = "error: -allow-topic was taken as another flag's value; pass it on its own, as -allow-topic topic or -allow-topic=topic, with a live replay"

// intFlag is an int flag that counts its own parses, because a spelling the
// flag package took as another flag's value never reaches Set: runDLQReplay
// matches the count against the arguments' spellings and refuses a surplus
// before connecting. A flag that must appear at most once refuses seen > 1.
type intFlag struct {
	seen  int
	value int
}

func (m *intFlag) String() string { return strconv.Itoa(m.value) }

func (m *intFlag) Set(v string) error {
	n, err := strconv.ParseInt(v, 0, strconv.IntSize)
	if err != nil {
		// Worded as the flag package's own int flag words them: the value is
		// not echoed (it may be a misplaced password), only the flag is named.
		var ne *strconv.NumError
		if errors.As(err, &ne) && ne.Err == strconv.ErrRange {
			return errors.New("value out of range")
		}
		return errors.New("parse error")
	}
	m.seen++
	m.value = int(n)
	return nil
}

// errSwallowedDryRunList is the same refusal for dlq list, which has no
// -dry-run flag: it points at the subcommand that does.
const errSwallowedDryRunList = "error: -dry-run was taken as another flag's value; dlq list has no -dry-run flag; to preview a replay, use dlq replay -dry-run"

func runDLQReplay(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := initFlagSet("dlq replay", "offsetkeeper dlq replay -brokers <brokers> -topic <topic> [-partition <partition> -offset <offset>] [-limit N] [-rate N] [-skip-missing-route] [-allow-topic topic] [-dry-run] [-max-rows N] "+connUsage+"\n\n"+
		"-dry-run previews a bulk replay without publishing, committing or joining anything. It accepts only the bare -dry-run or -dry-run=true, once, and rejects -partition and -offset with it. -max-rows N bounds the rows the preview prints (positive, -dry-run only). It prints the per-partition ranges and their candidate records; a live replay refuses to run while any range is past-end or inconsistent. A completed scan with no anomaly exits 0, anything else is incomplete and exits 1, and a usage error exits 2.\n"+
		"-limit N stops a bulk replay after N records; the next replay resumes at the following record. -rate N spaces the record publishes to at most N per second, the first at once. Both are bulk only: they refuse -partition, -offset and -dry-run, and zero, negative, repeated or non-integer values exit 2 before connecting.\n"+
		"-skip-missing-route makes a bulk replay skip, report and move the checkpoint past records with no "+dlq.HeaderSourceTopic+" header instead of stopping at the first; the run exits 1 when it skipped any. An empty header still stops it. Bulk only: it refuses -partition, -offset and -dry-run.\n"+
		"-allow-topic topic restricts the destinations a live replay publishes to: a record naming another topic stops the replay before it is published. Repeat the flag or comma-separate the names. It applies to the bulk and the single replay, and refuses -dry-run.", stderr)
	brokers := fs.String("brokers", "", "comma-separated Kafka broker addresses (required)")
	topic := fs.String("topic", "", "DLQ topic name (required)")
	conn := addConnFlags(fs)
	partition := fs.Int("partition", -1, "partition of the DLQ record to replay (must be given with -offset)")
	offset := fs.Int64("offset", -1, "offset of the DLQ record to replay (must be given with -partition)")
	limit := &intFlag{}
	fs.Var(limit, "limit", "records the bulk replay stops after; the next replay resumes at the following record (positive; bulk only)")
	rate := &intFlag{}
	fs.Var(rate, "rate", "the bulk replay's record publishes per second at most, the first at once (positive; bulk only)")
	skip := &onceFlag{name: "skip-missing-route"}
	fs.Var(skip, "skip-missing-route", "bulk replay skips and reports records with no "+dlq.HeaderSourceTopic+" header, moving the checkpoint past them, and exits 1 when it skipped any (bulk only)")
	allow := &topicList{}
	fs.Var(allow, "allow-topic", "destination topics a live replay may publish to; repeat or comma-separate (bulk and single replay)")
	maxRows := &intFlag{value: previewRowCap}
	fs.Var(maxRows, "max-rows", "rows -dry-run prints at most (positive; -dry-run only)")
	dry := &onceFlag{name: "dry-run"}
	fs.Var(dry, "dry-run", "preview a bulk replay, read-only: accepts only -dry-run or -dry-run=true, once; bulk only")
	if !parseFlags(fs, args) {
		return 2
	}
	brokerList, ok := validateCommon(fs, *brokers, *topic, stderr)
	if !ok {
		return 2
	}
	// Go's flag package accepts -dry-run as the value of any string flag, so
	// `-topic -dry-run -topic t` would swallow the preview request and run a
	// live replay, even when a later -dry-run sets the flag. Count the
	// arguments that spell the flag against the one the flag itself took: any
	// surplus was swallowed. Refuse before connecting; stray positional
	// arguments were already refused above.
	parsed := 0
	if dry.seen {
		parsed = 1
	}
	if flagSpellings(args, "dry-run") > parsed {
		fmt.Fprintln(stderr, errSwallowedDryRun)
		return 2
	}
	// The same swallowing hole as -dry-run: -topic -max-rows=1 -topic dlq takes
	// the cap as a string value and would run a live replay. A repeated genuine
	// -max-rows parses once per spelling, so only a surplus was swallowed.
	if n := flagSpellings(args, "max-rows"); n > maxRows.seen {
		fmt.Fprintln(stderr, errSwallowedMaxRows)
		return 2
	}
	// -limit and -rate have the same hole: -topic -limit=10 -topic dlq would
	// run an unpaced replay of the second topic.
	if n := flagSpellings(args, "limit"); n > limit.seen {
		fmt.Fprintln(stderr, errSwallowedLimit)
		return 2
	}
	if n := flagSpellings(args, "rate"); n > rate.seen {
		fmt.Fprintln(stderr, errSwallowedRate)
		return 2
	}
	parsedSkip := 0
	if skip.seen {
		parsedSkip = 1
	}
	if flagSpellings(args, "skip-missing-route") > parsedSkip {
		fmt.Fprintln(stderr, errSwallowedSkip)
		return 2
	}
	if n := flagSpellings(args, "allow-topic"); n > allow.seen {
		fmt.Fprintln(stderr, errSwallowedAllowTopic)
		return 2
	}

	var partitionSet, offsetSet, maxRowsSet, limitSet, rateSet bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "partition":
			partitionSet = true
		case "offset":
			offsetSet = true
		case "max-rows":
			maxRowsSet = true
		case "limit":
			limitSet = true
		case "rate":
			rateSet = true
		}
	})
	// -max-rows bounds the preview only: without -dry-run, or with a cap that
	// cannot bound anything, it is a usage error, refused before connecting.
	if maxRowsSet && !dry.seen {
		fmt.Fprintln(stderr, "error: -max-rows applies to -dry-run only")
		fs.Usage()
		return 2
	}
	if maxRowsSet && maxRows.value <= 0 {
		fmt.Fprintln(stderr, "error: -max-rows must be positive")
		fs.Usage()
		return 2
	}
	if dry.seen && (partitionSet || offsetSet) {
		fmt.Fprintln(stderr, "error: -dry-run previews bulk replay only: drop -partition and -offset")
		fs.Usage()
		return 2
	}
	if partitionSet != offsetSet {
		fmt.Fprintln(stderr, "error: -partition and -offset must be given together")
		fs.Usage()
		return 2
	}
	if partitionSet && (*partition < 0 || *offset < 0) {
		fmt.Fprintln(stderr, "error: -partition and -offset must be non-negative")
		fs.Usage()
		return 2
	}
	// A Kafka partition is an int32; int32(*partition) would silently wrap.
	if partitionSet && *partition > math.MaxInt32 {
		fmt.Fprintf(stderr, "error: -partition must be <= %d\n", math.MaxInt32)
		fs.Usage()
		return 2
	}
	// -limit, -rate and -skip-missing-route change a bulk replay only, once
	// each, with a positive count where they take one: a usage error, refused
	// before connecting.
	if (limitSet || rateSet || skip.seen) && (partitionSet || offsetSet || dry.seen) {
		fmt.Fprintln(stderr, "error: -limit, -rate and -skip-missing-route apply to bulk replay only: drop -partition, -offset and -dry-run")
		fs.Usage()
		return 2
	}
	if limit.seen > 1 {
		fmt.Fprintln(stderr, "error: -limit may be given at most once")
		fs.Usage()
		return 2
	}
	if rate.seen > 1 {
		fmt.Fprintln(stderr, "error: -rate may be given at most once")
		fs.Usage()
		return 2
	}
	if limitSet && limit.value <= 0 {
		fmt.Fprintln(stderr, "error: -limit must be positive")
		fs.Usage()
		return 2
	}
	if rateSet && rate.value <= 0 {
		fmt.Fprintln(stderr, "error: -rate must be positive")
		fs.Usage()
		return 2
	}
	// -allow-topic restricts a live replay only: the preview publishes nothing,
	// so the list would change nothing there.
	if allow.seen > 0 && dry.seen {
		fmt.Fprintln(stderr, "error: -allow-topic applies to a live replay only: drop -dry-run")
		fs.Usage()
		return 2
	}

	connOpts, secret, err := conn.options(fs, stderr)
	stderr = redact(stderr, secret)
	if err != nil {
		if dry.seen {
			// Fixed diagnostic: a connection-flag error may quote a file path
			// or an environment variable name. A rejected connection flag is a
			// usage error: exit 2, as without -dry-run.
			fmt.Fprintln(stderr, "offsetkeeper: preview: the connection flags were rejected; check -tls, -tls-ca, -tls-cert, -tls-key, -tls-server-name, -sasl-mechanism, -sasl-user, -sasl-password-file and -sasl-allow-plaintext")
			return 2
		}
		fmt.Fprintf(stderr, "error: %v\n", err)
		fs.Usage()
		return 2
	}
	withSASL := secret != ""

	if dry.seen {
		return runDLQReplayPreview(ctx, brokerList, *topic, maxRows.value, connOpts, stdout, stderr)
	}

	cl, err := newClient(ctx, brokerList, connOpts)
	if err != nil {
		return fail(stderr, err, withSASL)
	}
	defer cl.Close()

	if partitionSet {
		if err := dlq.ReplayOne(ctx, cl, *topic, int32(*partition), *offset, allow.topics...); err != nil {
			return fail(stderr, err, withSASL)
		}
		return printReplayed(stdout, stderr, 1, 0, false)
	}

	skipped := 0
	// The skip callback exists only with the flag: without it a record with no
	// source route stops the replay, as before.
	var skipCB func(dlq.Entry)
	if skip.seen {
		skipCB = func(e dlq.Entry) {
			skipped++
			fmt.Fprintf(stderr, "warning: %s %d/%d has no %s header; skipped\n", e.Record.Topic, e.Record.Partition, e.Record.Offset, dlq.HeaderSourceTopic)
		}
	}
	n, err := dlq.ReplayAllOpts(ctx, cl, *topic, dlq.ReplayOpts{
		Limit:            limit.value,
		Rate:             rate.value,
		AllowTopics:      allow.topics,
		SkipMissingRoute: skipCB,
		// Offsets the replay had not reached are gone once the log start has
		// passed them: name them before the run resumes, and again while it
		// runs if the log start moves past the read. Retention and
		// DeleteRecords are examples of causes, not verified ones. The exit
		// code is unchanged.
		WarnCheckpoint: func(partition int32, checkpoint, start int64) {
			fmt.Fprintf(stderr, "warning: %s partition %d: replay checkpoint %d is below log start %d; %d offset(s) below log start; replay starts no earlier than offset %d\n",
				*topic, partition, checkpoint, start, start-checkpoint, start)
		},
		WarnLost: func(partition int32, next, start int64) {
			fmt.Fprintf(stderr, "warning: %s partition %d: replay next offset %d is below log start %d; %d offset(s) below log start; replay starts no earlier than offset %d\n",
				*topic, partition, next, start, start-next, start)
		},
	})
	if err != nil {
		if limitSet || rateSet {
			// A bounded or paced run can be long and is often
			// cancelled: say how far it got. The count leads the
			// line because under SASL ownText keeps only the text up
			// to the broker's error. Without the flags the output
			// is unchanged.
			err = fmt.Errorf("replayed %d record(s), then: %w", n, err)
		}
		return fail(stderr, err, withSASL)
	}
	code := printReplayed(stdout, stderr, n, limit.value, limitSet || rateSet)
	if skipped > 0 {
		// Non-zero, so a supervisor never reads a skipped run as a clean one.
		code = 1
		if _, err := fmt.Fprintf(stdout, "skipped %d record(s) with no %s header\n", skipped, dlq.HeaderSourceTopic); err != nil {
			fmt.Fprintf(stderr, "offsetkeeper: %v\n", err)
		}
	}
	return code
}

// errPreviewCap stops the scan when the row cap is reached; the result is
// incomplete even if the cap coincided with the last row.
var errPreviewCap = errors.New("preview row cap reached")

// errPreviewRoute stops the scan at a record with no source route: the only
// route check replay performs, and replay stops there.
var errPreviewRoute = errors.New("preview missing route")

// previewWriter remembers the first write error so the preview can report a
// fixed diagnostic and exit 1 even when the final marker cannot be written.
type previewWriter struct {
	w   io.Writer
	err error
}

func (p *previewWriter) Write(b []byte) (int, error) {
	if p.err != nil {
		return 0, p.err
	}
	n, err := p.w.Write(b)
	if err != nil && p.err == nil {
		p.err = err
	}
	return n, err
}

// previewEscape escapes record-derived text for one row and bounds the escaped
// text at 256 bytes with an explicit truncation marker. When the escaped text
// overflows, it walks the input rune by rune and stops before the limit, so
// neither a rune nor a backslash escape is ever split.
func previewEscape(s string) string {
	const marker = "…(truncated)"
	if e := escape(s); len(e) <= 256 {
		return e
	}
	lim := 256 - len(marker)
	var b strings.Builder
	for _, r := range s {
		q := escape(string(r))
		if b.Len()+len(q) > lim {
			break
		}
		b.WriteString(q)
	}
	return b.String() + marker
}

// runDLQReplayPreview is dlq replay -dry-run: a read-only bulk preview. It
// never produces, commits, creates topics or joins a group, and prints only
// fixed diagnostics: raw broker, write and record errors stay off both streams.
func runDLQReplayPreview(ctx context.Context, brokers []string, topic string, maxRows int, connOpts []kgo.Opt, stdout, stderr io.Writer) int {
	// The deadline covers connection and scan together.
	pctx, cancel := context.WithTimeout(ctx, previewTimeout)
	defer cancel()

	// Preview-only client options: a Metadata v4+ floor (v4+ carries
	// allow-auto-topic-creation, and franz-go never sets it, so a broker that
	// offers only v3 fails instead of auto-creating), a 1 MiB cap on every
	// fetch, and no client metrics: a default client pushes telemetry to a
	// broker advertising the subscription, and a preview promises read-only
	// requests. Fetches stay concurrent: one in flight across all brokers lets
	// an idle broker hold the only slot while others wait. The same options
	// apply to Ping.
	var minV kversion.Versions
	minV.SetMaxKeyVersion(3, 4) // Metadata
	connOpts = append(connOpts, kgo.MinVersions(&minV), kgo.FetchMaxBytes(1<<20), kgo.DisableClientMetrics())

	out := &previewWriter{w: stdout}
	anomaly := false
	rows := 0

	// ctxDone reports the scan's context once it is done: the callbacks stop
	// at the next range or row instead of printing over a dead context. Many
	// individually finite slow writes can otherwise outwait the deadline.
	ctxDone := func() error {
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case pctx.Err() != nil:
			return pctx.Err()
		}
		return nil
	}

	cl, err := newClient(pctx, brokers, connOpts)
	if err != nil {
		return previewFailure(ctx, pctx, out, err, anomaly, rows, maxRows, stdout, stderr)
	}
	defer cl.Close()

	err = dlq.Preview(pctx, cl, topic,
		func(ranges []dlq.PreviewRange) error {
			if err := ctxDone(); err != nil {
				return err
			}
			fmt.Fprintln(out, "ADVISORY: preview only, not a reservation: records, offsets, retention and topic identity can drift before a real replay")
			fmt.Fprintln(out, "ADVISORY: replay appends via the producer partitioner, reaches subscribed groups and may apply stale or duplicate events; fix the handler and choose a duplicate policy first")
			fmt.Fprintln(out, "partition\tstart\tsaved\tend\teffective\tstatus")
			for _, r := range ranges {
				if err := ctxDone(); err != nil {
					return err
				}
				saved := "unset"
				if r.HasSaved {
					saved = strconv.FormatInt(r.Saved, 10)
				}
				if r.Status == dlq.PreviewPastEnd || r.Status == dlq.PreviewInconsistent {
					anomaly = true
				}
				// An observation with no readable span (past-end, end below
				// start) prints the empty range at From, never a reversed
				// [From, End).
				effEnd := r.End
				if effEnd < r.From {
					effEnd = r.From
				}
				fmt.Fprintf(out, "%d\t%d\t%s\t%d\t[%d,%d)\t%s\n", r.Partition, r.Start, saved, r.End, r.From, effEnd, r.Status)
			}
			// No checkpoint was reported for a partition with a nonempty
			// offset range: a bulk replay starts at the retained start and may
			// republish all retained visible records there. Say it in words,
			// not only in the status column; an empty range stays quiet. Check
			// the context and the writer before each line, as the surrounding
			// output does.
			for _, r := range ranges {
				if r.Status == dlq.PreviewUnset && r.End > r.From {
					if err := ctxDone(); err != nil {
						return err
					}
					if out.err != nil {
						return out.err
					}
					fmt.Fprintf(out, "ADVISORY: partition %d: no checkpoint was reported; a bulk replay starts at the retained start and may republish all retained visible records\n", r.Partition)
				}
			}
			return out.err
		},
		func(row dlq.PreviewRow) error {
			if err := ctxDone(); err != nil {
				return err
			}
			rows++
			if row.Status != dlq.PreviewValid {
				anomaly = true
			}
			dest := previewEscape(row.Destination)
			part, off := "?", "?"
			if row.Status == dlq.PreviewValid || strings.HasSuffix(row.Status, "-offset") {
				part = strconv.FormatInt(int64(row.SourcePartition), 10)
			}
			if row.Status == dlq.PreviewValid {
				off = strconv.FormatInt(row.SourceOffset, 10)
			}
			// source= is the coordinates only: the destination field already
			// carries the route topic, and repeating it here would repeat the
			// header text a second time.
			source := part + "/" + off
			// The destination is bounded, already escaped text in a
			// space-separated line: the literal quotes keep it one field, and
			// %q would escape its backslashes a second time.
			fmt.Fprintf(out, "record dlq=%d/%d destination=\"%s\" source=%s status=%s\n", row.Partition, row.Offset, dest, source, row.Status)
			if row.Status == dlq.PreviewMissingRoute {
				return errPreviewRoute
			}
			if out.err != nil {
				return out.err
			}
			// The cap makes the result incomplete even when the cap happens to
			// coincide with the last row: the preview cannot tell.
			if rows >= maxRows {
				return errPreviewCap
			}
			return nil
		})

	return previewFailure(ctx, pctx, out, err, anomaly, rows, maxRows, stdout, stderr)
}

// previewFailure maps a preview outcome to its exit code and fixed message:
// 0 only on a completed scan with no anomaly, 1 on everything else. It never
// prints err itself: raw errors may quote broker text or record content.
func previewFailure(ctx, pctx context.Context, out *previewWriter, err error, anomaly bool, rows int, maxRows int, stdout, stderr io.Writer) int {
	switch {
	case out.err != nil:
		fmt.Fprintln(stderr, "offsetkeeper: preview could not write its output")
		return 1
	case errors.Is(err, errPreviewCap):
		fmt.Fprintf(stdout, "result incomplete: row cap of %d reached\n", maxRows)
		return 1
	case errors.Is(err, errPreviewRoute):
		fmt.Fprintln(stdout, "result incomplete: a record has no source route; replay stops there")
		return 1
	case err != nil:
		// The parent context decides between cancellation and the preview's own
		// deadline; a deadline may have missed an unseen tail.
		switch {
		case ctx.Err() != nil:
			fmt.Fprintln(stdout, "result incomplete: cancelled")
		case pctx.Err() != nil:
			fmt.Fprintln(stdout, "result incomplete: deadline; unseen tail possible")
		default:
			fmt.Fprintln(stderr, "offsetkeeper: preview failed: check broker connectivity, ACLs and topic names")
		}
		return 1
	case ctx.Err() != nil:
		// The scan finished, but the context died while the ranges or rows
		// were printing: the success marker must not print over it.
		fmt.Fprintln(stdout, "result incomplete: cancelled")
		return 1
	case pctx.Err() != nil:
		fmt.Fprintln(stdout, "result incomplete: deadline; unseen tail possible")
		return 1
	case anomaly:
		fmt.Fprintln(stdout, "result incomplete: anomaly in the ranges or records above")
		return 1
	default:
		if _, werr := fmt.Fprintf(stdout, "result complete: %d record(s) previewed; advisory only\n", rows); werr != nil {
			fmt.Fprintln(stderr, "offsetkeeper: preview could not write its output")
			return 1
		}
		return 0
	}
}

// fail prints a runtime error and returns its exit code. With SASL, text the
// broker wrote is dropped.
func fail(stderr io.Writer, err error, withSASL bool) int {
	msg := err.Error()
	if withSASL {
		msg = ownText(err)
	}
	fmt.Fprintf(stderr, "offsetkeeper: %s\n", msg)
	return 1
}

// printReplayed prints the replay summary. A limit above 0 that the count
// reached adds the note that the replay stopped at the limit, not at the end
// of the queue: more records may remain. paced reports that -limit or -rate
// was set: a summary write that returns an error then leads its stderr line
// with the count, like a failed or cancelled run does, so the count survives
// the lost summary (a closed pipe ends the process before the write returns).
func printReplayed(stdout, stderr io.Writer, n, limit int, paced bool) int {
	msg := fmt.Sprintf("replayed %d record(s)", n)
	if limit > 0 && n >= limit {
		msg += fmt.Sprintf("; stopped at -limit %d, more records may remain", limit)
	}
	if _, err := fmt.Fprintln(stdout, msg); err != nil {
		if paced {
			fmt.Fprintf(stderr, "offsetkeeper: replayed %d record(s), then: %v\n", n, err)
		} else {
			fmt.Fprintf(stderr, "offsetkeeper: %v\n", err)
		}
		return 1
	}
	return 0
}
