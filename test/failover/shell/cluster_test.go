// Package shell tests the ownership rules of test/failover/cluster.sh with a
// docker stand-in, so they run without Docker and without the failover build
// tag: a concurrent loser must remove nothing, a failed start must remove only
// its own records, a failed cleanup must keep its state, a docker daemon error
// must keep its state rather than claim a recorded container gone, and down
// must leave a cluster it did not create alone.
package shell

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// clusterSh is the script under test, in the parent directory.
const clusterSh = "../cluster.sh"

// mockDocker stands in for the docker CLI. Its state is a registry directory:
// containers/<name> holds "ID TOKEN", networks/<name> holds the TOKEN. Every
// call is appended to MOCK_LOG. MOCK_FAIL_CREATE and MOCK_FAIL_START name a
// container whose create, or whose start after a successful create, fails;
// MOCK_FAIL_RM fails every removal; MOCK_DAEMON_DOWN fails every command the
// way an unreachable daemon does; and MOCK_DELAY_CREATE delays the network
// create to open the concurrent-start race.
const mockDocker = `#!/usr/bin/env bash
set -u
reg=${MOCK_REGISTRY:?MOCK_REGISTRY required}
[ -n "${MOCK_LOG:-}" ] && echo "docker $*" >>"$MOCK_LOG"
cmd=${1:-}
shift 2>/dev/null || true
log() { echo "mock docker: $*" >&2; }
if [ -n "${MOCK_DAEMON_DOWN:-}" ]; then
  echo "mock docker: Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?" >&2
  exit 1
fi
# containers_named TOKEN prints the names whose token matches, for debugging.
case $cmd in
ps)
  shift # -aq
  filter=""
  while [ $# -gt 0 ]; do
    if [ "$1" = "--filter" ]; then filter=${2:-}; shift 2; else shift; fi
  done
  case $filter in
  name=*)
    n=${filter#name=}
    n=${n#\^}
    n=${n%\$}
    [ -f "$reg/containers/$n" ] && echo "$n"
    ;;
  id=*)
    id=${filter#id=}
    for f in "$reg/containers"/*; do
      [ -e "$f" ] || continue
      [ "$(cut -d' ' -f1 "$f")" = "$id" ] && basename "$f"
    done
    ;;
  esac
  exit 0
  ;;
network)
  sub=${1:-}
  shift 2>/dev/null || true
  case $sub in
  ls)
    filter=""
    while [ $# -gt 0 ]; do
      if [ "$1" = "--filter" ]; then filter=${2:-}; shift 2; else shift; fi
    done
    case $filter in
    name=*)
      n=${filter#name=}
      n=${n#\^}
      n=${n%\$}
      [ -f "$reg/networks/$n" ] && echo "$n"
      ;;
    esac
    exit 0
    ;;
  create)
    tok="" name=""
    while [ $# -gt 0 ]; do
      case $1 in
      --label)
        case ${2:-} in okw-fo-run=*) tok=${2#okw-fo-run=} ;; esac
        shift 2
        ;;
      *) name=${1:-}; shift ;;
      esac
    done
    [ -z "${MOCK_DELAY_CREATE:-}" ] || sleep "$MOCK_DELAY_CREATE"
    if [ -f "$reg/networks/$name" ]; then
      log "network $name taken"
      exit 1
    fi
    mkdir -p "$reg/networks"
    echo "$tok" >"$reg/networks/$name"
    echo "nid-$name"
    ;;
  inspect)
    fmt=""
    if [ "${1:-}" = "-f" ]; then fmt=${2:-}; shift 2; fi
    target=${1:-}
    if [ -f "$reg/networks/$target" ]; then
      [ -n "$fmt" ] && cat "$reg/networks/$target"
      exit 0
    fi
    log "no such network $target"
    exit 1
    ;;
  rm)
    name=${1:-}
    if [ -n "${MOCK_FAIL_RM:-}" ]; then log "network rm fails"; exit 1; fi
    [ -f "$reg/networks/$name" ] || { log "no such network $name"; exit 1; }
    rm "$reg/networks/$name"
    ;;
  *) log "unknown network subcommand $sub"; exit 1 ;;
  esac
  ;;
create)
  tok="" name=""
  while [ $# -gt 0 ]; do
    case $1 in
    --name) name=${2:-}; shift 2 ;;
    --label)
      case ${2:-} in okw-fo-run=*) tok=${2#okw-fo-run=} ;; esac
      shift 2
      ;;
    *) shift ;;
    esac
  done
  if [ -n "${MOCK_FAIL_CREATE:-}" ] && [ "$name" = "$MOCK_FAIL_CREATE" ]; then
    log "create $name fails"
    exit 1
  fi
  if [ -f "$reg/containers/$name" ]; then
    log "name $name taken"
    exit 1
  fi
  mkdir -p "$reg/containers"
  echo "cid-$name $tok" >"$reg/containers/$name"
  echo "cid-$name"
  ;;
start)
  target=${1:-}
  for f in "$reg/containers"/*; do
    [ -e "$f" ] || continue
    [ "$(cut -d' ' -f1 "$f")" = "$target" ] || continue
    if [ -n "${MOCK_FAIL_START:-}" ] && [ "$(basename "$f")" = "$MOCK_FAIL_START" ]; then
      log "start $(basename "$f") fails"
      exit 1
    fi
    exit 0
  done
  log "no such container $target"
  exit 1
  ;;
inspect)
  fmt=""
  if [ "${1:-}" = "-f" ]; then fmt=${2:-}; shift 2; fi
  target=${1:-}
  for f in "$reg/containers"/*; do
    [ -e "$f" ] || continue
    cid=$(cut -d' ' -f1 "$f")
    if [ "$cid" = "$target" ] || [ "$(basename "$f")" = "$target" ]; then
      [ -n "$fmt" ] && cut -d' ' -f2 "$f"
      exit 0
    fi
  done
  log "no such object $target"
  exit 1
  ;;
rm)
  target=""
  while [ $# -gt 0 ]; do
    case $1 in
    -f | -v) shift ;;
    *) target=${1:-}; shift ;;
    esac
  done
  if [ -n "${MOCK_FAIL_RM:-}" ]; then log "rm fails"; exit 1; fi
  for f in "$reg/containers"/*; do
    [ -e "$f" ] || continue
    if [ "$(cut -d' ' -f1 "$f")" = "$target" ]; then
      rm "$f"
      exit 0
    fi
  done
  log "no such container $target"
  exit 1
  ;;
*)
  log "unknown command $cmd"
  exit 1
  ;;
esac
`

// standIn builds the mock bin directory and returns its PATH entry and the
// registry directory.
func standIn(t *testing.T) (path, reg string) {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("MkdirAll(%s) = %v", bin, err)
	}
	script := filepath.Join(bin, "docker")
	if err := os.WriteFile(script, []byte(mockDocker), 0o755); err != nil {
		t.Fatalf("WriteFile(%s) = %v", script, err)
	}
	return bin, filepath.Join(dir, "registry")
}

// cluster runs cluster.sh with the stand-in on PATH, this invocation's log and
// state file, and any extra MOCK_ settings.
func cluster(t *testing.T, args []string, bin, reg, logPath, statePath string, mock ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(clusterSh, args...)
	cmd.Env = append(os.Environ(),
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"MOCK_REGISTRY="+reg,
		"MOCK_LOG="+logPath,
		"OKW_FO_STATE="+statePath,
	)
	cmd.Env = append(cmd.Env, mock...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// exitCode reports an exec error's exit code, or -1.
func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}

// registry lists the mock registry's container names and network names.
func registry(t *testing.T, reg string) (containers, networks []string) {
	t.Helper()
	for _, kind := range []string{"containers", "networks"} {
		entries, err := os.ReadDir(filepath.Join(reg, kind))
		if err != nil {
			continue
		}
		for _, e := range entries {
			if kind == "containers" {
				containers = append(containers, e.Name())
			} else {
				networks = append(networks, e.Name())
			}
		}
	}
	return containers, networks
}

// TestUpDownRoundTrip is the happy path: up records the token, the network and
// the three containers in the state file; id prints a recorded container's ID;
// down removes exactly them and the state file; a second down removes nothing.
func TestUpDownRoundTrip(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	state, logP := filepath.Join(dir, "state"), filepath.Join(dir, "up.log")
	out, err := cluster(t, []string{"up"}, bin, reg, logP, state)
	if err != nil {
		t.Fatalf("up = %v: %s", err, out)
	}
	rec, err := os.ReadFile(state)
	if err != nil {
		t.Fatalf("state file = %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(rec)), "\n")
	if len(lines) != 5 {
		t.Errorf("state file has %d lines, want 5 (token, network, 3 containers): %q", len(lines), rec)
	}
	if c, n := registry(t, reg); len(c) != 3 || len(n) != 1 {
		t.Errorf("registry after up = %v %v, want 3 containers and 1 network", c, n)
	}
	if left, _ := filepath.Glob(state + ".*"); len(left) != 0 {
		t.Errorf("private state files left after up: %v", left)
	}
	// id answers with the recorded ID, so faults never name a container that
	// might belong to another run, and refuses a name it never recorded.
	if out, err = cluster(t, []string{"id", "okw-fo-k2"}, bin, reg, logP, state); err != nil || strings.TrimSpace(out) != "cid-okw-fo-k2" {
		t.Errorf("id okw-fo-k2 = %q (%v), want cid-okw-fo-k2", out, err)
	}
	if out, err = cluster(t, []string{"id", "okw-fo-k9"}, bin, reg, logP, state); exitCode(err) != 1 {
		t.Errorf("id of an unrecorded name = %q (%v), want a refusal", out, err)
	}
	if out, err = cluster(t, []string{"down"}, bin, reg, logP, state); err != nil {
		t.Fatalf("down = %v: %s", err, out)
	}
	if c, n := registry(t, reg); len(c) != 0 || len(n) != 0 {
		t.Errorf("registry after down = %v %v, want empty", c, n)
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Errorf("state file after down = %v, want removed", err)
	}
	if out, err = cluster(t, []string{"down"}, bin, reg, logP, state); err != nil || !strings.Contains(out, "removing nothing") {
		t.Errorf("down with no state = %q, %v, want a no-op", out, err)
	}
}

// TestConcurrentStarters: two starts race on a shared state path. Exactly one
// creates the cluster; the loser removes nothing, keeps no state and exits as
// a refusal, so its caller never runs down against the winner's cluster. The
// delayed network create opens the interleaving the shared state file got
// wrong: the loser sits between its name checks and its network create while
// the winner creates and publishes everything.
func TestConcurrentStarters(t *testing.T) {
	for round := range 10 {
		t.Run(strconv.Itoa(round), func(t *testing.T) {
			bin, reg := standIn(t)
			dir := t.TempDir()
			state := filepath.Join(dir, "state")
			var mu sync.Mutex
			var outs [2]struct {
				out string
				err error
			}
			var wg sync.WaitGroup
			for n := range 2 {
				wg.Go(func() {
					mock := []string{}
					if n == 1 {
						mock = append(mock, "MOCK_DELAY_CREATE=0.3")
					}
					out, err := cluster(t, []string{"up"}, bin, reg, filepath.Join(dir, "up"+strconv.Itoa(n)+".log"), state, mock...)
					mu.Lock()
					outs[n] = struct {
						out string
						err error
					}{out, err}
					mu.Unlock()
				})
			}
			wg.Wait()
			winner, loser := -1, -1
			for n := range 2 {
				switch {
				case outs[n].err == nil:
					if winner >= 0 {
						t.Fatalf("starters %d and %d both succeeded", winner, n)
					}
					winner = n
				case exitCode(outs[n].err) == 2:
					loser = n
				default:
					t.Fatalf("starter %d exited %d (%v): %s", n, exitCode(outs[n].err), outs[n].err, outs[n].out)
				}
			}
			if winner < 0 || loser < 0 {
				t.Fatalf("starters = %+v, want one success and one refusal", outs)
			}
			// The loser removed nothing: no container or network removal was
			// issued under its log, and no state of its own or the winner's was
			// left or touched.
			logP := filepath.Join(dir, "up"+strconv.Itoa(loser)+".log")
			logged, err := os.ReadFile(logP)
			if err != nil {
				t.Fatalf("loser log = %v", err)
			}
			for _, line := range strings.Split(string(logged), "\n") {
				if strings.Contains(line, "docker rm ") || strings.Contains(line, "docker network rm ") {
					t.Errorf("the losing starter removed something: %q", line)
				}
			}
			if left, _ := filepath.Glob(state + ".*"); len(left) != 0 {
				t.Errorf("private state files left after the race: %v", left)
			}
			// The winner's cluster is whole and owned by the published state.
			rec, err := os.ReadFile(state)
			if err != nil {
				t.Fatalf("state file after the race = %v", err)
			}
			c, net := registry(t, reg)
			if len(c) != 3 || len(net) != 1 {
				t.Fatalf("registry after the race = %v %v, want the winner's 3 containers and 1 network", c, net)
			}
			tok := strings.SplitN(strings.TrimSpace(string(rec)), "\n", 2)[0]
			for _, name := range c {
				body, err := os.ReadFile(filepath.Join(reg, "containers", name))
				if err != nil || !strings.HasSuffix(strings.TrimSpace(string(body)), tok) {
					t.Errorf("container %s does not carry the state token %q: %q %v", name, tok, body, err)
				}
			}
			// The winner tears its own cluster down.
			if out, err := cluster(t, []string{"down"}, bin, reg, filepath.Join(dir, "down.log"), state); err != nil {
				t.Errorf("down = %v: %s", err, out)
			}
			if c, net := registry(t, reg); len(c) != 0 || len(net) != 0 {
				t.Errorf("registry after down = %v %v, want empty", c, net)
			}
		})
	}
}

// TestFailedStartRemovesOnlyItsOwn: a start that fails midway removes the
// containers and network it recorded, keeps no state file and exits as a
// refusal, because it owns nothing afterwards. A container that was created but
// failed to start is recorded before the start, so it is removed too: its ID
// was never lost with the failed docker run.
func TestFailedStartRemovesOnlyItsOwn(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	state, logP := filepath.Join(dir, "state"), filepath.Join(dir, "up.log")
	out, err := cluster(t, []string{"up"}, bin, reg, logP, state, "MOCK_FAIL_START=okw-fo-k2")
	if exitCode(err) != 2 {
		t.Fatalf("up with a failing container = %v (exit %d): %s", err, exitCode(err), out)
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Errorf("state file after a failed start = %v, want none", err)
	}
	if left, _ := filepath.Glob(state + ".*"); len(left) != 0 {
		t.Errorf("private state files left after a failed start: %v", left)
	}
	if c, n := registry(t, reg); len(c) != 0 || len(n) != 0 {
		t.Errorf("registry after a failed start = %v %v, want the failed start's own records gone", c, n)
	}
	logged, err := os.ReadFile(logP)
	if err != nil {
		t.Fatalf("log = %v", err)
	}
	for _, want := range []string{"docker rm -f -v cid-okw-fo-k1", "docker rm -f -v cid-okw-fo-k2", "docker network rm okw-fo-net"} {
		if !strings.Contains(string(logged), want) {
			t.Errorf("log lacks %q:\n%s", want, logged)
		}
	}
}

// TestFailedCreateRemovesOnlyItsOwn: a container that was never created leaves
// nothing to remove, and the start that fails before it removes only the
// records of the containers it did create.
func TestFailedCreateRemovesOnlyItsOwn(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	state, logP := filepath.Join(dir, "state"), filepath.Join(dir, "up.log")
	out, err := cluster(t, []string{"up"}, bin, reg, logP, state, "MOCK_FAIL_CREATE=okw-fo-k2")
	if exitCode(err) != 2 {
		t.Fatalf("up with a failing create = %v (exit %d): %s", err, exitCode(err), out)
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Errorf("state file after a failed start = %v, want none", err)
	}
	if left, _ := filepath.Glob(state + ".*"); len(left) != 0 {
		t.Errorf("private state files left after a failed start: %v", left)
	}
	if c, n := registry(t, reg); len(c) != 0 || len(n) != 0 {
		t.Errorf("registry after a failed start = %v %v, want the failed start's own records gone", c, n)
	}
	logged, err := os.ReadFile(logP)
	if err != nil {
		t.Fatalf("log = %v", err)
	}
	if !strings.Contains(string(logged), "docker rm -f -v cid-okw-fo-k1") {
		t.Errorf("log lacks the removal of the created container:\n%s", logged)
	}
	if strings.Contains(string(logged), "cid-okw-fo-k2") {
		t.Errorf("log removed a container that was never created:\n%s", logged)
	}
}

// TestDaemonErrorKeepsState: a docker failure while checking a recorded
// resource is not an answer that the resource is gone. down must not claim the
// recorded containers gone, must keep the state file for a retry, and must
// leave the registry untouched.
func TestDaemonErrorKeepsState(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	state, logP := filepath.Join(dir, "state"), filepath.Join(dir, "down.log")
	if err := os.MkdirAll(filepath.Join(reg, "containers"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(reg, "networks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(reg, "containers", "okw-fo-k1"), []byte("cid-okw-fo-k1 aaaaaaaa\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(reg, "networks", "okw-fo-net"), []byte("aaaaaaaa\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(state, []byte("aaaaaaaa\nnetwork okw-fo-net\ncontainer cid-okw-fo-k1 okw-fo-k1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := cluster(t, []string{"down"}, bin, reg, logP, state, "MOCK_DAEMON_DOWN=1")
	if exitCode(err) != 1 {
		t.Fatalf("down with a daemon error = %v (exit %d): %s", err, exitCode(err), out)
	}
	if strings.Contains(out, "already gone") {
		t.Errorf("down claimed a recorded resource gone on a daemon error: %s", out)
	}
	if !strings.Contains(out, "cannot inspect") {
		t.Errorf("down output lacks the inspect failure: %s", out)
	}
	if c, n := registry(t, reg); len(c) != 1 || len(n) != 1 {
		t.Errorf("registry after a failed down = %v %v, want the records untouched", c, n)
	}
	if _, err := os.Stat(state); err != nil {
		t.Errorf("state file removed by a failed down = %v, want kept", err)
	}
}

// TestCleanupFailureKeepsState: when the removal itself fails, the private
// state is kept, the failure is propagated, and a down on that state retries
// (and still fails, still keeping the state).
func TestCleanupFailureKeepsState(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	state, logP := filepath.Join(dir, "state"), filepath.Join(dir, "up.log")
	out, err := cluster(t, []string{"up"}, bin, reg, logP, state, "MOCK_FAIL_START=okw-fo-k2", "MOCK_FAIL_RM=1")
	if exitCode(err) != 1 {
		t.Fatalf("up with a failing cleanup = %v (exit %d): %s", err, exitCode(err), out)
	}
	if !strings.Contains(out, "state kept at") || !strings.Contains(out, "OKW_FO_STATE=") {
		t.Errorf("up output lacks the kept-state recovery command: %s", out)
	}
	left, _ := filepath.Glob(state + ".*")
	if len(left) != 1 {
		t.Fatalf("kept private states = %v, want one", left)
	}
	priv := left[0]
	// k1 was created and started, k2 created before its failing start: both
	// records are kept, with the network, when every removal fails.
	if c, n := registry(t, reg); len(c) != 2 || len(n) != 1 {
		t.Errorf("registry after a failed cleanup = %v %v, want the unremovable records kept", c, n)
	}
	if out, err = cluster(t, []string{"down"}, bin, reg, logP, priv, "MOCK_FAIL_RM=1"); exitCode(err) != 1 {
		t.Errorf("down on the kept state = %v (exit %d): %s", err, exitCode(err), out)
	}
	if _, err := os.Stat(priv); err != nil {
		t.Errorf("kept state removed by a failing down = %v, want kept", err)
	}
}

// TestDownLeavesForeignCluster: a state file whose records carry another
// run's token leaves them alone, fails, and keeps the state file.
func TestDownLeavesForeignCluster(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	state, logP := filepath.Join(dir, "state"), filepath.Join(dir, "down.log")
	if err := os.MkdirAll(filepath.Join(reg, "containers"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(reg, "networks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(reg, "containers", "okw-fo-k1"), []byte("cid-okw-fo-k1 deadbeef\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(reg, "networks", "okw-fo-net"), []byte("deadbeef\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(state, []byte("aaaaaaaa\nnetwork okw-fo-net\ncontainer cid-okw-fo-k1 okw-fo-k1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := cluster(t, []string{"down"}, bin, reg, logP, state)
	if exitCode(err) != 1 {
		t.Fatalf("down on a foreign cluster = %v (exit %d): %s", err, exitCode(err), out)
	}
	if !strings.Contains(out, "does not carry this run's token") {
		t.Errorf("down output = %s, want the token refusal", out)
	}
	if c, n := registry(t, reg); len(c) != 1 || len(n) != 1 {
		t.Errorf("registry after down = %v %v, want the foreign cluster untouched", c, n)
	}
	if _, err := os.Stat(state); err != nil {
		t.Errorf("state file removed by a failed down = %v, want kept", err)
	}
}
