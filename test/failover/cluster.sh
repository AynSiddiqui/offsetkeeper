#!/usr/bin/env bash
# Three-node KRaft cluster, RF 3, min ISR 2, for the failover harness.
#
# Ownership: this harness never removes a container it did not create in the
# current run. "up" refuses to start over an existing okw-fo-* name or network,
# records what it creates in a private state file of its own, labelled with a
# per-invocation token, and publishes that file to the shared state path only
# once everything is up and no other start published first: two concurrent
# starts cannot share or overwrite one state file, and a losing start removes
# nothing but its own (usually no) records. "down" removes exactly the
# containers and the network recorded in the state file, verifies each one
# carries the recorded token and is gone afterwards, keeps the state file when
# a removal fails so a later run can retry, and touches nothing else on the
# host.
set -euo pipefail
# The state path is per job when CI sets RUNNER_TEMP, so a concurrent job's
# teardown never sees this job's state; OKW_FO_STATE overrides for manual runs.
state=${OKW_FO_STATE:-${RUNNER_TEMP:-${TMPDIR:-/tmp}}/okw-fo-harness-$(id -u).state}

refuse() { echo "cluster.sh: $1" >&2; exit 1; }

# collide is the exit code for a refused up: the names or the state file belong
# to another run, and this invocation owns nothing, so the caller must not run
# down (its state file would be another run's).
readonly collide=2

# container_token ID prints the okw-fo-run label of a container.
container_token() {
  docker inspect -f '{{index .Config.Labels "okw-fo-run"}}' "$1" 2>/dev/null || true
}

# network_token NAME prints the okw-fo-run label of a network.
network_token() {
  docker network inspect -f '{{index .Labels "okw-fo-run"}}' "$1" 2>/dev/null || true
}

# remove_recorded FILE removes exactly the resources FILE records, each
# verified to carry FILE's token, and reports whether every removal succeeded.
# A resource without the token is left alone: it is another run's. Containers
# go first, whatever the file order: the network still holds them while a
# broker is attached.
remove_recorded() {
  local file=$1 tok failed=0 kind id name
  tok=$(head -1 "$file")
  while read -r kind id name; do
    [ "$kind" = container ] || continue
    if ! docker inspect "$id" >/dev/null 2>&1; then
      echo "cluster.sh: $name ($id) is already gone"
      continue
    fi
    [ "$(container_token "$id")" = "$tok" ] || { echo "cluster.sh: $name ($id) does not carry this run's token; leaving it alone" >&2; failed=1; continue; }
    docker rm -f -v "$id" >/dev/null || { echo "cluster.sh: could not remove $name ($id)" >&2; failed=1; continue; }
    [ -z "$(docker ps -aq --filter "id=$id")" ] || { echo "cluster.sh: $name ($id) is still present after removal" >&2; failed=1; }
  done <"$file"
  while read -r kind id name; do
    [ "$kind" = network ] || continue
    if ! docker network inspect "$id" >/dev/null 2>&1; then
      echo "cluster.sh: network $id is already gone"
      continue
    fi
    [ "$(network_token "$id")" = "$tok" ] || { echo "cluster.sh: network $id does not carry this run's token; leaving it alone" >&2; failed=1; continue; }
    docker network rm "$id" >/dev/null 2>&1 || { echo "cluster.sh: could not remove network $id" >&2; failed=1; }
  done <"$file"
  [ "$failed" = 0 ]
}

case ${1:-up} in
up)
  for i in 1 2 3; do
    [ -z "$(docker ps -aq --filter name="^okw-fo-k$i\$")" ] || {
      echo "cluster.sh: okw-fo-k$i already exists; refusing to remove a container this harness did not create in this run (clean a leftover with: ./cluster.sh down)" >&2
      exit "$collide"
    }
  done
  [ -z "$(docker network ls -q --filter name='^okw-fo-net\$')" ] || {
    echo "cluster.sh: okw-fo-net already exists; refusing to remove a network this harness did not create in this run" >&2
    exit "$collide"
  }
  [ ! -f "$state" ] || { echo "cluster.sh: a cluster state file exists at $state; run ./cluster.sh down first" >&2; exit "$collide"; }

  # Private state per invocation: a concurrent start records to its own file
  # and can never overwrite this token, nor have its records removed by
  # another start's teardown.
  priv=$(mktemp "${state}.XXXXXX") || refuse "cannot create a private state file beside $state"
  tok=$(od -An -tx1 -N8 /dev/urandom | tr -d ' \n')
  printf '%s\n' "$tok" >"$priv"

  # abort gives up: it removes exactly what this invocation recorded. When
  # every removal succeeds this invocation owns nothing, so it exits as a
  # refusal and the caller must not run down (a state file at the shared path
  # would be another run's). When a removal fails the private state is kept
  # for a retry, and the error is propagated.
  abort() {
    echo "cluster.sh: $1" >&2
    if ! remove_recorded "$priv"; then
      echo "cluster.sh: cleanup failed; state kept at $priv; remove the cluster with: OKW_FO_STATE=$priv $0 down" >&2
      exit 1
    fi
    rm -f "$priv"
    exit "$collide"
  }

  docker network create --label "okw-fo-run=$tok" okw-fo-net >/dev/null || abort "could not create network okw-fo-net (another start may own it)"
  echo "network okw-fo-net" >>"$priv"
  for i in 1 2 3; do
    if ! id=$(docker run -d --name "okw-fo-k$i" --hostname "okw-fo-k$i" --network okw-fo-net \
      -p "127.0.0.1:2909$i:9092" --memory 2g --label "okw-fo-run=$tok" \
      -e KAFKA_NODE_ID=$i -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=INTERNAL://:19092,CONTROLLER://:9093,HOST://:9092 \
      -e KAFKA_ADVERTISED_LISTENERS=INTERNAL://okw-fo-k$i:19092,HOST://localhost:2909$i \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,HOST:PLAINTEXT \
      -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@okw-fo-k1:9093,2@okw-fo-k2:9093,3@okw-fo-k3:9093 \
      -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 \
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 -e KAFKA_MIN_INSYNC_REPLICAS=2 -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 \
      -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_HEAP_OPTS="-Xmx768m -Xms768m" \
      apache/kafka:4.4.0); then
      abort "could not start okw-fo-k$i"
    fi
    echo "container $id okw-fo-k$i" >>"$priv"
  done
  # Publish: only one start can own the shared state file, and it is the one
  # that created the cluster. A start that loses here removes its own records.
  if (set -o noclobber; cat "$priv" >"$state") 2>/dev/null; then
    rm -f "$priv"
  else
    abort "the state file $state appeared during this start; refusing"
  fi
  ;;
down)
  if [ ! -f "$state" ]; then
    echo "cluster.sh: no state file at $state; nothing recorded as created by this harness, removing nothing"
    exit 0
  fi
  if ! remove_recorded "$state"; then
    echo "cluster.sh: cleanup incomplete; state kept at $state; rerun down once the cause is fixed" >&2
    exit 1
  fi
  rm -f "$state"
  echo "cluster.sh: the cluster this run created is gone" ;;
*)
  refuse "unknown command ${1}; use up or down" ;;
esac