// Command restartprobe is the consumer of TestBrokerRestartStreaming, built by
// that test and run inside its okw-restart-<run id> compose project, on the same Docker
// network as the broker it must survive the restart of. It streams the topic
// with offsetkeeper and rewrites its state as JSON to PROBE_OUT (a bind mount
// the test on the host reads) every 200ms, and once more after Run returns or
// the signal arrives. The test judges the report: whether Run returned by
// itself, whether every produced record settled, and whether a commit covered
// an offset no handler settled.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
	"github.com/twmb/franz-go/pkg/kgo"
)

// trackedDialer dials for real and records every connection it hands kgo, so
// the test can cut them on command. Stopping the broker container leaves the
// client's connections zombies: kgo does not notice on its own and hangs its
// requests on them for the whole outage, so the resolver's "no such host"
// never reaches the commit path (the stable-point review saw Runs stop 2 of 5
// times, a race on whether the connection breaks first). Closed at the test's
// command, a connection ends the way a clean broker shutdown ends it: kgo
// learns it is dead and the next request dials again — and with the broker
// container stopped, that dial meets the resolver's real "no such host".
type trackedDialer struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (d *trackedDialer) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	c, err := new(net.Dialer).DialContext(ctx, network, addr)
	if err == nil {
		d.mu.Lock()
		d.conns = append(d.conns, c)
		d.mu.Unlock()
	}
	return c, err
}

// cut closes every connection recorded and reports how many.
func (d *trackedDialer) cut() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := len(d.conns)
	for _, c := range d.conns {
		_ = c.Close() // a connection kgo already dropped closes with an error nothing needs
	}
	d.conns = nil
	return n
}

// report is the probe's state file. It mirrors restartReport in
// test/failover/restart_test.go, which reads it; the two must stay in step.
type report struct {
	Handled        int      `json:"handled"`        // distinct offsets the handler settled
	Commits        int      `json:"commits"`        // successful commit attempts
	MaxCommitted   int64    `json:"maxCommitted"`   // furthest offset a successful commit covered
	CommitNotFound int      `json:"commitNotFound"` // failed commits whose error is a NXDOMAIN: the test's proof the fault was met
	RunReturned    bool     `json:"runReturned"`    // Run returned before the signal: only a cancellation may end one
	RunErr         string   `json:"runErr"`         // the error Run returned, when RunReturned
	Violations     []string `json:"violations"`     // commits past the settled prefix and malformed records
}

func main() {
	brokers := strings.Split(os.Getenv("PROBE_BROKERS"), ",")
	topic, group, out := os.Getenv("PROBE_TOPIC"), os.Getenv("PROBE_GROUP"), os.Getenv("PROBE_OUT")
	if brokers[0] == "" || topic == "" || group == "" || out == "" {
		fmt.Fprintln(os.Stderr, "restartprobe: PROBE_BROKERS, PROBE_TOPIC, PROBE_GROUP and PROBE_OUT are required")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	// The dialer wraps every connection kgo makes; SIGUSR1 is the test's
	// command to cut them (see trackedDialer).
	var dialer trackedDialer
	usr1 := make(chan os.Signal, 1)
	signal.Notify(usr1, syscall.SIGUSR1)
	sigDone := make(chan struct{})
	go func() {
		for {
			select {
			case <-usr1:
				fmt.Fprintf(os.Stderr, "restartprobe: cut %d connection(s) on the test's command\n", dialer.cut())
			case <-sigDone:
				return
			}
		}
	}()
	defer close(sigDone) // the owner of the signal goroutine: main waits for Run, then returns

	// mu guards the report and the maps behind it. settled holds every offset
	// whose handler returned nil; checked is the furthest offset a successful
	// commit covered, so a commit past an unsettled record shows up as an
	// offset in [checked, e.Offset) that settled never holds.
	var mu sync.Mutex
	var (
		rep      = report{}
		settled  = map[int64]bool{}
		checked  int64
		violated int
	)
	write := func() {
		mu.Lock()
		rep.Handled = len(settled)
		b, err := json.Marshal(rep)
		mu.Unlock()
		if err != nil {
			fmt.Fprintf(os.Stderr, "restartprobe: state: %v\n", err)
			return
		}
		// A rename makes every read of out see a whole report, never a half
		// written one.
		tmp := out + ".tmp"
		if err := os.WriteFile(tmp, b, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "restartprobe: write %s: %v\n", tmp, err)
			return
		}
		if err := os.Rename(tmp, out); err != nil {
			fmt.Fprintf(os.Stderr, "restartprobe: rename to %s: %v\n", out, err)
		}
	}

	// The one Run goroutine; main owns it through errCh, which has room for
	// its single result, so the goroutine never blocks. Main reads that result
	// until Run returns — on the signal's cancellation or, when the fault is
	// the bug, on its own — but on the cancellation it writes the last report
	// and exits without waiting for Run to settle.
	errCh := make(chan error, 1)
	go func() {
		errCh <- offsetkeeper.Run(ctx, offsetkeeper.Config{
			Brokers: brokers, Group: group, Topics: []string{topic},
			Ordering: offsetkeeper.ByPartition, PartitionWindow: 1000,
			ClientOpts: []kgo.Opt{kgo.Dialer(dialer.dial)},
			Logger:     slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
			Handler: func(_ context.Context, r *kgo.Record) error {
				// The stand-in for handler work: the ~1000-record backlog
				// settles in ~10s, less than the 15s outage. What keeps the
				// commit loop retrying against the vanished name while the
				// broker is away is the uncommitted prefix, not the backlog
				// outlasting the outage.
				time.Sleep(10 * time.Millisecond)
				if id, err := strconv.ParseInt(string(r.Value), 10, 64); err != nil || id != r.Offset+1 {
					mu.Lock()
					if violated < 10 {
						violated++
						rep.Violations = append(rep.Violations, fmt.Sprintf("record %q at offset %d is not the value %d the test produced there", r.Value, r.Offset, r.Offset+1))
					}
					mu.Unlock()
					return nil
				}
				mu.Lock()
				settled[r.Offset] = true
				mu.Unlock()
				return nil
			},
			Hooks: offsetkeeper.Hooks{
				OnCommit: func(e offsetkeeper.CommitEvent) {
					mu.Lock()
					defer mu.Unlock()
					if e.Err != nil {
						// Count the outage the test must meet: a commit that
						// failed because the broker's name stopped resolving
						// (NXDOMAIN), the error class PR #67's fix
						// reclassifies as transient once a commit is proven.
						var dnsErr *net.DNSError
						if errors.As(e.Err, &dnsErr) && dnsErr.IsNotFound {
							rep.CommitNotFound++
						}
						return
					}
					rep.Commits++
					rep.MaxCommitted = max(rep.MaxCommitted, e.Offset)
					// A commit may never cover an offset whose handler never
					// returned: settle publishes after the handler returns and
					// before any hook of this commit runs.
					for o := checked; o < e.Offset; o++ {
						if !settled[o] && violated < 10 {
							violated++
							rep.Violations = append(rep.Violations, fmt.Sprintf("commit %d/%d covers offset %d no handler settled", e.Partition, e.Offset, o))
						}
					}
					checked = max(checked, e.Offset)
				},
			},
		})
	}()

	write()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-errCh:
			// A return of its own is the failure the test judges; the probe
			// stays up until the signal so the test can still read the report.
			mu.Lock()
			if ctx.Err() == nil {
				rep.RunReturned = true
				rep.RunErr = short(err)
			}
			mu.Unlock()
			write()
		case <-tick.C:
			write()
		case <-ctx.Done():
			write()
			return
		}
	}
}

// short collapses an error to one line of at most 160 characters, as the
// failover harness does for its own reports.
func short(err error) string {
	s := fmt.Sprint(err)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i] + " (+more)"
	}
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}
