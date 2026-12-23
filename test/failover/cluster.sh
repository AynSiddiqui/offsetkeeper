#!/usr/bin/env bash
# Three-node KRaft cluster, RF 3, min ISR 2, for the failover harness.
#
# Ownership: this harness never removes a container it did not create in the
# current run. "up" refuses to start over an existing okw-fo-* name or network,
# labels everything it creates with a per-run token, and records the created
# container and network IDs in a state file. "down" removes exactly the
# containers and the network recorded there, verifies each one carries the run
# token and is gone afterwards, and touches nothing else on the host.
set -euo pipefail
state=${OKW_FO_STATE:-${TMPDIR:-/tmp}/okw-fo-harness-$(id -u).state}

refuse() { echo "cluster.sh: $1" >&2; exit 1; }

# collide is the exit code for a refused up: the names belong to another run,
# and no state file was written, so the caller must not run down.
readonly collide=2

# container_token ID prints the okw-fo-run label of a container.
container_token() {
  docker inspect -f '{{index .Config.Labels "okw-fo-run"}}' "$1" 2>/dev/null || true
}

# network_token NAME prints the okw-fo-run label of a network.
network_token() {
  docker network inspect -f '{{index .Labels "okw-fo-run"}}' "$1" 2>/dev/null || true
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

  tok=$(od -An -tx1 -N8 /dev/urandom | tr -d ' \n')
  : >"$state"
  echo "$tok" >"$state"
  docker network create --label "okw-fo-run=$tok" okw-fo-net >/dev/null
  echo "network okw-fo-net" >>"$state"
  for i in 1 2 3; do
    id=$(docker run -d --name "okw-fo-k$i" --hostname "okw-fo-k$i" --network okw-fo-net \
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
      apache/kafka:4.4.0)
    echo "container $id okw-fo-k$i" >>"$state"
  done ;;
down)
  if [ ! -f "$state" ]; then
    echo "cluster.sh: no state file at $state; nothing recorded as created by this harness, removing nothing"
    exit 0
  fi
  tok=$(head -1 "$state")
  failed=0
  # Containers first: the network still holds them while a broker is attached.
  while read -r kind id name; do
    [ "$kind" = container ] || continue
    if ! docker inspect "$id" >/dev/null 2>&1; then
      echo "cluster.sh: $name ($id) is already gone"
      continue
    fi
    [ "$(container_token "$id")" = "$tok" ] || { echo "cluster.sh: $name ($id) does not carry this run's token; leaving it alone" >&2; failed=1; continue; }
    docker rm -f -v "$id" >/dev/null || { echo "cluster.sh: could not remove $name ($id)" >&2; failed=1; continue; }
    [ -z "$(docker ps -aq --filter "id=$id")" ] || { echo "cluster.sh: $name ($id) is still present after removal" >&2; failed=1; }
  done <"$state"
  while read -r kind id name; do
    [ "$kind" = network ] || continue
    if ! docker network inspect "$id" >/dev/null 2>&1; then
      echo "cluster.sh: network $id is already gone"
      continue
    fi
    [ "$(network_token "$id")" = "$tok" ] || { echo "cluster.sh: network $id does not carry this run's token; leaving it alone" >&2; failed=1; continue; }
    docker network rm "$id" >/dev/null 2>&1 || echo "cluster.sh: network $id was not removed (a container may still be attached)" >&2
  done <"$state"
  rm -f "$state"
  [ "$failed" = 0 ] || exit 1
  echo "cluster.sh: the cluster this run created is gone" ;;
*)
  refuse "unknown command ${1}; use up or down" ;;
esac