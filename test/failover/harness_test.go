//go:build failover

// Package failover is the failover and truncation harness: a real three-node
// Kafka cluster (cluster.sh) under broker faults, and an unclean-election log
// truncation under running consumers, judged against docs/CONTRACT.md. It sits
// behind the "failover" build tag, so normal go test ./... skips it. One
// command runs it (Docker required; every object it creates carries this
// run's id in its name, and the teardown removes only those names):
//
//	go test -tags failover -count=1 -timeout 20m -v ./test/failover/
package failover

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// runID is this run's id, suffixing every container, volume and network the
// cluster uses. TestMain sets it before any test runs; the tests name this
// run's containers with broker, so a fault can only ever touch what this run
// created.
var runID string

// brokers is the cluster cluster.sh starts, published on loopback.
var brokers = []string{"localhost:29091", "localhost:29092", "localhost:29093"}

// t0 is when the running test started; logf times lines from it. Each test
// sets it; the tests never run in parallel.
var t0 time.Time

func TestMain(m *testing.M) {
	// Every object carries the run id, so the teardown removes exactly this
	// run's names and nothing another run can have. The workflow passes the
	// same id to its always step; a run without one gets a random id. A failed
	// up (the fixed host ports may belong to another run) has already removed
	// its own partial names. A failed down fails the run too: the cluster may
	// outlive the process, so the failure must not pass as a green run.
	runID = os.Getenv("OKW_FO_RUN")
	if runID == "" {
		runID = randomRunID()
	}
	run := func(args ...string) error {
		cmd := exec.Command("./cluster.sh", args...)
		cmd.Env = append(os.Environ(), "OKW_FO_RUN="+runID)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
	down := func() error { return run("down") }
	err := run("up")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cluster.sh up: %v\n", err)
		os.Exit(1)
	}
	if !waitBrokers() {
		fmt.Fprintln(os.Stderr, "the cluster did not answer metadata within 3m")
		if derr := down(); derr != nil {
			fmt.Fprintf(os.Stderr, "cluster.sh down: %v\n", derr)
		}
		os.Exit(1)
	}
	code := m.Run()
	if derr := down(); derr != nil {
		fmt.Fprintf(os.Stderr, "cluster.sh down: %v\n", derr)
		code = 1
	}
	os.Exit(code)
}

// waitBrokers polls until the cluster answers metadata and every one of the
// three registered brokers answers on its own. Waiting for the first answer
// alone is not enough: a topic created against metadata that is still missing
// a broker can fail with INVALID_REPLICATION_FACTOR under RF 3.
func waitBrokers() bool {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return false
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		if _, err := adm.ListTopics(context.Background()); err == nil && allBrokersAnswer() {
			return true
		}
		time.Sleep(time.Second)
	}
	return false
}

// allBrokersAnswer reports whether every registered broker serves metadata on
// its own published address.
func allBrokersAnswer() bool {
	for _, b := range brokers {
		cl, err := kgo.NewClient(kgo.SeedBrokers(b))
		if err != nil {
			return false
		}
		_, err = kadm.NewClient(cl).ListTopics(context.Background())
		cl.Close()
		if err != nil {
			return false
		}
	}
	return true
}

func logf(f string, a ...any) {
	fmt.Printf("%6.1fs "+f+"\n", append([]any{time.Since(t0).Seconds()}, a...)...)
}

// docker runs a docker command, logs it, and lets the caller judge the error.
func docker(args ...string) error {
	out, err := exec.Command("docker", args...).CombinedOutput()
	logf("docker %s: %s %v", strings.Join(args, " "), strings.TrimSpace(string(out)), err)
	return err
}

// randomRunID is the fallback run id when the environment does not carry one.
func randomRunID() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// broker is the container name of node n in this run's cluster. The name
// carries the run id, so faults and inspections can only ever name a
// container this run created.
func broker(n int) string { return fmt.Sprintf("okw-fo-k%d-%s", n, runID) }

// waitForState polls docker inspect until the container's running and paused
// flags match, for up to 15s. A fault whose command returned an error, or whose
// state never reached the intended one, is reported by the caller.
func waitForState(c string, running, paused bool) bool {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		out, err := exec.Command("docker", "inspect", "-f", "{{.State.Running}} {{.State.Paused}}", c).Output()
		if err == nil {
			var r, p bool
			if _, serr := fmt.Sscanf(string(out), "%t %t", &r, &p); serr == nil && r == running && p == paused {
				return true
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	return false
}

// short collapses an error to one line of at most 160 characters.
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
