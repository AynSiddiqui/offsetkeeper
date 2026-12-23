//go:build failover

// Package failover is the failover and truncation harness: a real three-node
// Kafka cluster (cluster.sh) under broker faults, and an unclean-election log
// truncation under running consumers, judged against docs/CONTRACT.md. It sits
// behind the "failover" build tag, so normal go test ./... skips it. One
// command runs it (Docker required; it starts and removes only its own
// okw-fo-* containers, network and volumes):
//
//	go test -tags failover -count=1 -timeout 20m -v ./test/failover/
package failover

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// brokers is the cluster cluster.sh starts, published on loopback.
var brokers = []string{"localhost:29091", "localhost:29092", "localhost:29093"}

// t0 is when the running test started; logf times lines from it. Each test
// sets it; the tests never run in parallel.
var t0 time.Time

func TestMain(m *testing.M) {
	run := func(args ...string) error {
		cmd := exec.Command("./cluster.sh", args...)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
	down := func() {
		if err := run("down"); err != nil {
			fmt.Fprintf(os.Stderr, "cluster.sh down: %v\n", err)
		}
	}
	down() // start from a clean slate; it removes only okw-fo-* names
	if err := run("up"); err != nil {
		fmt.Fprintf(os.Stderr, "cluster.sh up: %v\n", err)
		down() // a partial start can still leave containers behind
		os.Exit(1)
	}
	if !waitBrokers() {
		fmt.Fprintln(os.Stderr, "the cluster did not answer metadata within 3m")
		down()
		os.Exit(1)
	}
	code := m.Run()
	down()
	os.Exit(code)
}

// waitBrokers polls ListTopics until the cluster answers metadata.
func waitBrokers() bool {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return false
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		if _, err := adm.ListTopics(context.Background()); err == nil {
			return true
		}
		time.Sleep(time.Second)
	}
	return false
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
