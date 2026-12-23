// Package shell tests the ownership rules of test/failover/cluster.sh with a
// docker stand-in, so they run without Docker and without the failover build
// tag: every object carries the run id, a second concurrent run fails on the
// fixed host ports and its teardown removes nothing of the winner's, and a
// docker daemon error fails down rather than passing as a clean teardown.
package shell

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// clusterSh is the script under test, in the parent directory.
const clusterSh = "../cluster.sh"

// mockDocker stands in for the docker CLI. Its state is a registry directory:
// containers/<name> holds the container's host port mappings, ports/<hostport>
// is a directory per bound host port (mkdir makes binding atomic, the way a
// port allocation is), and networks/<name> marks a network. Every call is
// appended to MOCK_LOG. MOCK_FAIL_START names a container whose start fails;
// MOCK_DAEMON_DOWN fails every command the way an unreachable daemon does; and
// MOCK_DELAY_CREATE delays the network create to open the concurrent-start
// race.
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
# name_matches NAME FILTER: docker's name filter is a regex, matched anywhere
# in the name unless anchored.
name_matches() { echo "$1" | grep -Eq -- "${2#name=}"; }
# listed FILTER DIR prints the entries of DIR whose name matches FILTER.
listed() {
  local filter=$1 dir=$2 f
  case $filter in name=*) ;; *) return 0 ;; esac
  for f in "$dir"/*; do
    [ -e "$f" ] || continue
    name_matches "$(basename "$f")" "$filter" && echo "$(basename "$f")"
  done
}
case $cmd in
ps)
  shift # -aq
  filter=""
  while [ $# -gt 0 ]; do
    if [ "$1" = "--filter" ]; then filter=${2:-}; shift 2; else shift; fi
  done
  mkdir -p "$reg/containers"
  listed "$filter" "$reg/containers"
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
    mkdir -p "$reg/networks"
    listed "$filter" "$reg/networks"
    exit 0
    ;;
  create)
    name=""
    while [ $# -gt 0 ]; do
      case $1 in
      --label) shift 2 ;;
      *) name=${1:-}; shift ;;
      esac
    done
    [ -n "${MOCK_DELAY_CREATE:-}" ] && sleep "$MOCK_DELAY_CREATE"
    mkdir -p "$reg/networks"
    # noclobber makes the create atomic: a name can only be taken once.
    if ! (set -o noclobber; echo created >"$reg/networks/$name") 2>/dev/null; then
      log "network $name taken"
      exit 1
    fi
    echo "nid-$name"
    ;;
  rm)
    name=${1:-}
    [ -f "$reg/networks/$name" ] || { log "no such network $name"; exit 1; }
    rm "$reg/networks/$name"
    ;;
  *) log "unknown network subcommand $sub"; exit 1 ;;
  esac
  ;;
create)
  name="" ports=""
  while [ $# -gt 0 ]; do
    case $1 in
    --name) name=${2:-}; shift 2 ;;
    -p) ports="${ports}${ports:+ }${2:-}"; shift 2 ;;
    -e) shift 2 ;;
    *) shift ;;
    esac
  done
  mkdir -p "$reg/containers" "$reg/ports"
  if [ -f "$reg/containers/$name" ]; then
    log "name $name taken"
    exit 1
  fi
  # Binding a host port that is already allocated fails the create, the way
  # docker fails a second run over the same fixed ports.
  for p in $ports; do
    host=${p#*:}
    host=${host%%:*}
    if ! mkdir "$reg/ports/$host" 2>/dev/null; then
      log "port $host is already allocated"
      exit 1
    fi
  done
  echo "$ports" >"$reg/containers/$name"
  echo "cid-$name"
  ;;
start)
  target=${1:-}
  for f in "$reg/containers"/*; do
    [ -e "$f" ] || continue
    n=$(basename "$f")
    [ "$n" = "$target" ] || [ "cid-$n" = "$target" ] || continue
    if [ -n "${MOCK_FAIL_START:-}" ] && [ "$n" = "$MOCK_FAIL_START" ]; then
      log "start $n fails"
      exit 1
    fi
    exit 0
  done
  log "no such container $target"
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
  for f in "$reg/containers"/*; do
    [ -e "$f" ] || continue
    n=$(basename "$f")
    [ "$n" = "$target" ] || [ "cid-$n" = "$target" ] || continue
    # Release the container's host ports.
    for p in $(cat "$f"); do
      host=${p#*:}
      host=${host%%:*}
      rmdir "$reg/ports/$host" 2>/dev/null || true
    done
    rm "$f"
    exit 0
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

// cluster runs cluster.sh with the stand-in on PATH, this invocation's log,
// the given run id, and any extra MOCK_ settings.
func cluster(t *testing.T, args []string, bin, reg, logPath, runID string, mock ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(clusterSh, args...)
	cmd.Env = append(os.Environ(),
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"MOCK_REGISTRY="+reg,
		"MOCK_LOG="+logPath,
		"OKW_FO_RUN="+runID,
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

// TestUpDownRoundTrip is the happy path: up creates the three containers and
// the network, all named with the run id; down removes exactly them; a second
// down finds everything already absent and succeeds.
func TestUpDownRoundTrip(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	logP := filepath.Join(dir, "up.log")
	out, err := cluster(t, []string{"up"}, bin, reg, logP, "aaaa1111")
	if err != nil {
		t.Fatalf("up = %v: %s", err, out)
	}
	c, n := registry(t, reg)
	want := []string{"okw-fo-k1-aaaa1111", "okw-fo-k2-aaaa1111", "okw-fo-k3-aaaa1111"}
	if len(c) != 3 || len(n) != 1 || n[0] != "okw-fo-net-aaaa1111" {
		t.Fatalf("registry after up = %v %v, want %v and okw-fo-net-aaaa1111", c, n, want)
	}
	for _, name := range want {
		if !slices.Contains(c, name) {
			t.Errorf("registry lacks %s: %v", name, c)
		}
	}
	if out, err = cluster(t, []string{"down"}, bin, reg, logP, "aaaa1111"); err != nil {
		t.Fatalf("down = %v: %s", err, out)
	}
	if c, n := registry(t, reg); len(c) != 0 || len(n) != 0 {
		t.Errorf("registry after down = %v %v, want empty", c, n)
	}
	if ports, _ := os.ReadDir(filepath.Join(reg, "ports")); len(ports) != 0 {
		t.Errorf("host ports left after down: %d", len(ports))
	}
	// Everything is already absent: down must treat that as success.
	if out, err = cluster(t, []string{"down"}, bin, reg, logP, "aaaa1111"); err != nil {
		t.Errorf("second down = %v: %s", err, out)
	}
}

// TestConcurrentStarters: two starts with different run ids race on the fixed
// host ports. Exactly one creates the cluster; the loser fails, and its
// teardown removes nothing of the winner's: the winner's containers, network
// and ports are all still there, and no removal in the loser's log names one
// of the winner's objects.
func TestConcurrentStarters(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	var mu sync.Mutex
	var outs [2]struct {
		out string
		err error
	}
	var wg sync.WaitGroup
	for n, runID := range [2]string{"aaaa1111", "bbbb2222"} {
		wg.Go(func() {
			mock := []string{}
			if n == 1 {
				mock = append(mock, "MOCK_DELAY_CREATE=0.3")
			}
			out, err := cluster(t, []string{"up"}, bin, reg, filepath.Join(dir, "up"+strconv.Itoa(n)+".log"), runID, mock...)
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
		case outs[n].err != nil:
			loser = n
		default:
			t.Fatalf("starter %d: neither success nor failure", n)
		}
	}
	if winner < 0 || loser < 0 {
		t.Fatalf("starters = %+v, want one success and one failure", outs)
	}
	winRun, loseRun := [2]string{"aaaa1111", "bbbb2222"}[winner], [2]string{"aaaa1111", "bbbb2222"}[loser]
	// The winner's cluster is whole.
	c, n := registry(t, reg)
	if len(c) != 3 || len(n) != 1 || n[0] != "okw-fo-net-"+winRun {
		t.Fatalf("registry after the race = %v %v, want the winner's 3 containers and network", c, n)
	}
	for i := range 3 {
		name := "okw-fo-k" + strconv.Itoa(i+1) + "-" + winRun
		if !slices.Contains(c, name) {
			t.Errorf("registry lacks the winner's %s: %v", name, c)
		}
	}
	if ports, _ := os.ReadDir(filepath.Join(reg, "ports")); len(ports) != 3 {
		t.Errorf("host ports after the race = %d, want the winner's 3", len(ports))
	}
	// The loser removed nothing of the winner's: no removal in its log names a
	// winner object, the loser's own names are gone, and the winner's cluster
	// is untouched.
	for _, name := range c {
		if strings.Contains(name, loseRun) {
			t.Errorf("the loser left its own %s behind: %v", loseRun, c)
		}
	}
	logged, err := os.ReadFile(filepath.Join(dir, "up"+strconv.Itoa(loser)+".log"))
	if err != nil {
		t.Fatalf("loser log = %v", err)
	}
	for _, line := range strings.Split(string(logged), "\n") {
		if !strings.Contains(line, "docker rm ") && !strings.Contains(line, "docker network rm ") {
			continue
		}
		if strings.Contains(line, winRun) {
			t.Errorf("the losing starter removed the winner's %s: %q", winRun, line)
		}
	}
	if c, n := registry(t, reg); len(c) != 3 {
		t.Errorf("registry = %v %v after the loser's teardown, want the winner untouched", c, n)
	}
	// The winner tears its own cluster down.
	if out, err := cluster(t, []string{"down"}, bin, reg, filepath.Join(dir, "down.log"), winRun); err != nil {
		t.Errorf("down = %v: %s", err, out)
	}
	if c, n := registry(t, reg); len(c) != 0 || len(n) != 0 {
		t.Errorf("registry after down = %v %v, want empty", c, n)
	}
}

// TestDaemonErrorFailsDown: down must not pass as a clean teardown when
// docker cannot be queried.
func TestDaemonErrorFailsDown(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	logP := filepath.Join(dir, "down.log")
	if out, err := cluster(t, []string{"up"}, bin, reg, logP, "aaaa1111"); err != nil {
		t.Fatalf("up = %v: %s", err, out)
	}
	if out, err := cluster(t, []string{"down"}, bin, reg, logP, "aaaa1111", "MOCK_DAEMON_DOWN=1"); exitCode(err) == 0 {
		t.Errorf("down with a daemon error = %v: %s", err, out)
	}
	if c, n := registry(t, reg); len(c) != 3 || len(n) != 1 {
		t.Errorf("registry after a failed down = %v %v, want the cluster untouched", c, n)
	}
	if out, err := cluster(t, []string{"down"}, bin, reg, logP, "aaaa1111"); err != nil {
		t.Errorf("down after the daemon recovered = %v: %s", err, out)
	}
}

// TestFailedStartRemovesOnlyItsOwn: a start that fails midway removes the
// containers and network it created and leaves the registry empty; the next
// start with the same run id succeeds, because nothing of the failed run is
// left to collide with.
func TestFailedStartRemovesOnlyItsOwn(t *testing.T) {
	bin, reg := standIn(t)
	dir := t.TempDir()
	logP := filepath.Join(dir, "up.log")
	out, err := cluster(t, []string{"up"}, bin, reg, logP, "aaaa1111", "MOCK_FAIL_START=okw-fo-k2-aaaa1111")
	if err == nil {
		t.Fatalf("up with a failing container = %s", out)
	}
	if c, n := registry(t, reg); len(c) != 0 || len(n) != 0 {
		t.Errorf("registry after a failed start = %v %v, want the failed start's own names gone", c, n)
	}
	if ports, _ := os.ReadDir(filepath.Join(reg, "ports")); len(ports) != 0 {
		t.Errorf("host ports left after a failed start: %d", len(ports))
	}
	logged, err := os.ReadFile(logP)
	if err != nil {
		t.Fatalf("log = %v", err)
	}
	for _, want := range []string{"docker rm -f -v okw-fo-k1-aaaa1111", "docker rm -f -v okw-fo-k2-aaaa1111", "docker network rm okw-fo-net-aaaa1111"} {
		if !strings.Contains(string(logged), want) {
			t.Errorf("log lacks %q:\n%s", want, logged)
		}
	}
	if out, err = cluster(t, []string{"up"}, bin, reg, logP, "aaaa1111"); err != nil {
		t.Errorf("up after a failed start = %v: %s", err, out)
	}
}
