//go:build failover

package failover

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The restart test's fixed settings. restartPort is the broker's host-side
// listener, fixed as the chaos cluster's 29091-29093 are: one of two concurrent
// runs fails to bind it instead of colliding on names. restartRecords is
// produced before the restart; at the probe's 10ms stand-in for handler work
// the whole backlog settles in about 10s, less than restartHold, so what keeps
// the commit loop retrying while the broker is away is the uncommitted prefix
// blocking the commit, not a backlog outlasting the outage.
const (
	restartPort    = "127.0.0.1:29094"
	restartRecords = 1000
	restartHold    = 15 * time.Second
)

// restartProject is this run's compose project: the run id suffixes every
// name the project produces (the containers, the network, the image and the
// broker's alias), so this test's teardown and the workflow's cleanup step
// match exactly this run's objects and never another run's.
func restartProject() string { return "okw-restart-" + runID }

// restartCompose is the compose file of this run's restart project, written
// into a temp dir next to the probe binary and its Dockerfile. The broker has
// two listeners: EXTERNAL, published on the host for the test's producer and
// admin client, and INTERNAL, advertised under the network alias below, which
// is what the probe dials from inside the network. The alias is multi-label
// on purpose: with the broker container stopped, Docker's resolver forwards
// the name upstream, and a multi-label name under a reserved TLD answers a
// real NXDOMAIN — "no such host", the error PR #67's fix reclassifies. (A
// single-label name answers SERVFAIL, "server misbehaving", on hosts whose
// upstream does so; that is not IsNotFound and would exercise neither side of
// the fix.) Stopping the broker container removes the alias from the resolver,
// which is the outage the fix must ride out.
const restartCompose = `
name: %[1]s
services:
  kafka:
    image: apache/kafka:4.4.0
    ports: ["127.0.0.1:29094:9092"]
    networks:
      default:
        aliases: [kafka.%[1]s.example]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: EXTERNAL://:9092,INTERNAL://:19092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: EXTERNAL://localhost:29094,INTERNAL://kafka.%[1]s.example:19092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@%[1]s-kafka-1:9093
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_HEAP_OPTS: "-Xmx768m -Xms768m"
  consumer:
    build: .
    volumes: ["./out:/out", "./resolv.conf:/etc/resolv.conf:ro"]
    environment:
      PROBE_BROKERS: kafka.%[1]s.example:19092
      PROBE_TOPIC: %[2]s
      PROBE_GROUP: %[3]s
      PROBE_OUT: /out/state.json
`

// restartResolv points the consumer at Docker's embedded resolver with no
// search domains: the host's search domains would make the Go resolver try
// suffixed names too, and one upstream answering SERVFAIL there would hide
// the NXDOMAIN of the name itself.
const restartResolv = "nameserver 127.0.0.11\noptions ndots:0\n"

// restartDockerfile bakes the probe, already built for the host by the test,
// into a scratch image: no toolchain in the build, nothing to download.
const restartDockerfile = "FROM scratch\nCOPY probe /probe\nENTRYPOINT [\"/probe\"]\n"

// restartReport mirrors the probe's JSON report (test/failover/restartprobe);
// the two must stay in step.
type restartReport struct {
	Handled        int      `json:"handled"`
	Commits        int      `json:"commits"`
	MaxCommitted   int64    `json:"maxCommitted"`
	CommitNotFound int      `json:"commitNotFound"`
	RunReturned    bool     `json:"runReturned"`
	RunErr         string   `json:"runErr"`
	Violations     []string `json:"violations"`
}

// readRestartReport reads the probe's state file, reporting ok false while it
// is absent or torn between a write and its rename.
func readRestartReport(path string) (rep restartReport, ok bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return restartReport{}, false
	}
	if err := json.Unmarshal(b, &rep); err != nil {
		return restartReport{}, false
	}
	return rep, true
}

// holdFor keeps a fault window open, polling until d has passed. The harness
// has no clock to inject and the outage length is the fault itself.
func holdFor(d time.Duration) {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		<-tick.C
	}
}

// TestBrokerRestartStreaming restarts the only broker of a single-node
// cluster while a streaming Run consumes it from inside the Docker network
// (this run's okw-restart-<run id> compose project), so the broker's name
// really stops resolving: the chaos cluster publishes localhost, where no
// name ever vanishes (stable-point review 2026-12-27, items 1-3). After the
// first confirmed commit it stops the broker and cuts the client's
// connections, so the commit loop meets the resolver's "no such host". It
// fails if the streaming Run returns by itself, loses a produced record,
// commits an offset no handler settled, meets no vanished name during the
// outage (no commit failed with a NXDOMAIN — a run that never felt the fault
// proves nothing), or does not commit the whole log again after the broker
// returns. With the PR #67 fix (commit.go transient: the '!proven &&' before
// dns.IsNotFound) the Run rides the outage out; without it, the first commit
// that meets the vanished name is judged permanent and Run returns.
func TestBrokerRestartStreaming(t *testing.T) {
	t0 = time.Now()
	topic, group := "restart-"+runID, "restart-group-"+runID
	project := restartProject()

	dir := t.TempDir()
	// The probe is built here, on the host, for this host: the compose build
	// only copies it into a scratch image, so CI needs no toolchain inside
	// Docker and the image builds in seconds.
	probe := filepath.Join(dir, "probe")
	build := exec.Command("go", "build", "-o", probe, "./restartprobe")
	// A static binary: the image is scratch, with no libc to run a
	// dynamically linked one.
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("go build ./restartprobe = %v", err)
	}
	for name, content := range map[string]string{
		"Dockerfile":   restartDockerfile,
		"compose.yaml": fmt.Sprintf(restartCompose, project, topic, group),
		"resolv.conf":  restartResolv,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	composeFile := filepath.Join(dir, "compose.yaml")
	compose := func(args ...string) error {
		return docker(append([]string{"compose", "-p", project, "-f", composeFile}, args...)...)
	}
	// down -v takes this project's containers, the network and the broker's
	// anonymous volume; the image is removed by its exact project-scoped
	// name. The project carries this run's id, so nothing another run made
	// can be matched. The image exists only once the consumer was built: a
	// run that failed before that has no image to remove, and its absence is
	// not an error this run caused.
	t.Cleanup(func() {
		if err := compose("down", "-v"); err != nil {
			t.Errorf("compose down: %v", err)
		}
		image := project + "-consumer"
		if err := docker("image", "inspect", image); err == nil {
			if err := docker("image", "rm", image); err != nil {
				t.Errorf("image rm %s: %v", image, err)
			}
		}
	})

	if err := compose("up", "-d", "kafka"); err != nil {
		t.Fatalf("compose up kafka: %v", err)
	}
	rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer rcancel()
	if !waitRestartBroker(rctx) {
		t.Fatalf("the broker did not answer metadata on %s within 5m", restartPort)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(restartPort))
	if err != nil {
		t.Fatalf("kgo.NewClient = %v", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	if _, err := adm.CreateTopic(rctx, 1, 1, nil, topic); err != nil {
		t.Fatalf("CreateTopic %s = %v", topic, err)
	}

	// Produce the whole log first: the probe's default start policy begins at
	// the log start, so every record must be there before it joins.
	pcl, err := kgo.NewClient(kgo.SeedBrokers(restartPort), kgo.RecordDeliveryTimeout(60*time.Second))
	if err != nil {
		t.Fatalf("kgo.NewClient for the producer = %v", err)
	}
	defer pcl.Close()
	var (
		pmu     sync.Mutex
		packed  int64
		produce error
	)
	for i := range restartRecords {
		value := []byte(strconv.Itoa(i + 1))
		pcl.Produce(rctx, &kgo.Record{Topic: topic, Value: value}, func(_ *kgo.Record, err error) {
			pmu.Lock()
			defer pmu.Unlock()
			if err != nil {
				if produce == nil {
					produce = err
				}
				return
			}
			packed++
		})
	}
	if !pollEvery(rctx, 100*time.Millisecond, time.Now().Add(90*time.Second), func() bool {
		pmu.Lock()
		defer pmu.Unlock()
		return produce != nil || packed == restartRecords
	}) {
		pmu.Lock()
		n, e := packed, produce
		pmu.Unlock()
		t.Fatalf("produce: %d of %d records acked within 90s (last error: %v)", n, restartRecords, e)
	}
	pmu.Lock()
	e := produce
	pmu.Unlock()
	if e != nil {
		t.Fatalf("produce: %v", e)
	}
	logf("RESTART produced %d records", restartRecords)

	// Start the probe and wait for its first confirmed commit with a backlog
	// still settling: the fix retries the vanished name only once a commit has
	// succeeded, so a restart before the first one would test the wrong rule.
	outDir := filepath.Join(dir, "out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", outDir, err)
	}
	statePath := filepath.Join(outDir, "state.json")
	if err := compose("up", "-d", "--build", "consumer"); err != nil {
		t.Fatalf("compose up consumer: %v", err)
	}
	ready := pollEvery(rctx, 250*time.Millisecond, time.Now().Add(2*time.Minute), func() bool {
		rep, ok := readRestartReport(statePath)
		if !ok {
			return false
		}
		return rep.RunReturned || (rep.Commits >= 1 && rep.Handled >= 100)
	})
	rep, ok := readRestartReport(statePath)
	if !ready || (!rep.RunReturned && (rep.Commits < 1 || rep.Handled < 100)) {
		_ = docker("compose", "-p", project, "-f", composeFile, "logs", "--no-color", "consumer")
		t.Fatalf("the probe never reached its first commit with 100 records settled before the restart (report ok=%v: %+v)", ok, rep)
	}
	if rep.RunReturned {
		t.Fatalf("the streaming Run returned by itself before the restart: %s", rep.RunErr)
	}
	logf("RESTART restarting the only broker after %dms of streaming (commit %d, settled %d)",
		time.Since(t0).Milliseconds(), rep.Commits, rep.Handled)

	// The fault: stop the broker container, so its name leaves the Docker
	// resolver for the whole hold. Stopping leaves the client's connections
	// zombies that kgo does not notice on its own and would hang its requests
	// on for the whole outage, hiding the vanished name; the SIGUSR1 cuts
	// them the way a clean broker shutdown does, so the next request dials
	// again and meets the resolver's real "no such host" (see the probe's
	// trackedDialer). Without it the fault is a race the review saw stop Runs
	// 2 of 5 times, and the fix under test would go unjudged.
	if err := compose("stop", "kafka"); err != nil {
		t.Fatalf("compose stop kafka: %v", err)
	}
	// The evidence is ordered: what the probe counted before the cut does not
	// prove this outage was met, so only failures from here on count.
	before, ok := readRestartReport(statePath)
	if !ok {
		t.Fatalf("no state file at %s after the broker stopped", statePath)
	}
	if err := compose("kill", "-s", "USR1", "consumer"); err != nil {
		t.Fatalf("compose kill -s USR1 consumer: %v", err)
	}
	holdFor(restartHold)
	during, ok := readRestartReport(statePath)
	if !ok {
		t.Fatalf("no state file at %s during the outage", statePath)
	}
	if !during.RunReturned && (during.CommitNotFound <= before.CommitNotFound || during.MaxCommitted >= restartRecords) {
		t.Errorf("the fault was never met: during the outage NXDOMAIN commit failures went %d -> %d with %d of %d committed, so this run proves nothing about the fix",
			before.CommitNotFound, during.CommitNotFound, during.MaxCommitted, restartRecords)
	}
	if err := compose("start", "kafka"); err != nil {
		t.Fatalf("compose start kafka: %v", err)
	}
	// Recovery gets a fresh bounded context: rctx started at the first boot,
	// and a slow first half would otherwise shorten — or already have spent —
	// the waits below.
	rctx2, rcancel2 := context.WithTimeout(context.Background(), 5*time.Minute)
	defer rcancel2()
	if !waitRestartBroker(rctx2) {
		t.Fatalf("the broker did not answer metadata again within 5m after the restart")
	}

	// Wait for the recovery to be judged on a fresh bounded context too: the
	// probe must commit the whole log again, and a Run that never commits
	// again must not pass by settling Handled during the outage.
	fctx, fcancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer fcancel()
	pollEvery(fctx, 500*time.Millisecond, time.Now().Add(3*time.Minute), func() bool {
		r, ok := readRestartReport(statePath)
		if !ok {
			return false
		}
		return r.RunReturned || r.MaxCommitted >= restartRecords
	})
	rep, ok = readRestartReport(statePath)
	if !ok {
		t.Fatalf("the probe never wrote a state file at %s", statePath)
	}
	logf("RESTART report: %+v", rep)
	if rep.RunReturned {
		t.Errorf("the streaming Run returned by itself during the restart: %s", rep.RunErr)
	}
	if rep.Handled < restartRecords {
		t.Errorf("the restart lost records: settled %d of %d", rep.Handled, restartRecords)
	}
	for _, v := range rep.Violations {
		t.Errorf("commit or record violation: %s", v)
	}
	if rep.Commits == 0 {
		t.Errorf("the probe never committed")
	}
	if rep.MaxCommitted < restartRecords {
		t.Errorf("the restart did not finish the log: MaxCommitted %d of %d after the broker returned", rep.MaxCommitted, restartRecords)
	}
}

// waitRestartBroker polls until the broker answers metadata on its host-side
// listener, or ctx is done, whichever comes first (the 5m budget below is the
// outer bound for a caller that passes a longer context).
func waitRestartBroker(ctx context.Context) bool {
	return pollEvery(ctx, time.Second, time.Now().Add(5*time.Minute), func() bool {
		cl, err := kgo.NewClient(kgo.SeedBrokers(restartPort))
		if err != nil {
			return false
		}
		defer cl.Close()
		_, err = kadm.NewClient(cl).ListTopics(ctx)
		return err == nil
	})
}

// pollEvery runs check every interval until it returns true, ctx is done or
// the deadline passes, and reports whether check succeeded.
func pollEvery(ctx context.Context, interval time.Duration, deadline time.Time, check func() bool) bool {
	for time.Now().Before(deadline) {
		if check() {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(interval):
		}
	}
	if ctx.Err() != nil {
		return false
	}
	return check()
}
