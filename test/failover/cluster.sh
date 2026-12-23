#!/usr/bin/env bash
# Three-node KRaft cluster, RF 3, min ISR 2, for the failover harness.
#
# Ownership: every object this script creates carries a run id in its name:
# okw-fo-k1-<id> .. okw-fo-k3-<id> and okw-fo-net-<id>; the only volumes are the
# containers' anonymous ones, which "rm -v" takes with them. The id comes from
# OKW_FO_RUN (the harness generates one per run and passes it to every
# invocation); a manual up without one generates a random id and prints it.
# "down" removes exactly the names carrying this run's id, so no other run's
# container or network is touched: there is no state to keep
# and nothing to prove, only names no one else can have. The host ports stay
# fixed (127.0.0.1:29091-29093), so a second concurrent run fails to start
# instead of colliding on names, and its teardown removes only its own (usually
# no) names. "down" treats an already-absent object as success and returns
# non-zero if anything with the run id still exists afterwards or docker cannot
# be queried; a failed down fails the harness run.
set -euo pipefail
runid=${OKW_FO_RUN:-}

refuse() { echo "cluster.sh: $1" >&2; exit 1; }
# docker reads a name filter as a regular expression: a "." in the id would
# match, and remove, another run's objects.
[[ $runid =~ ^[a-z0-9-]*$ ]] || refuse "OKW_FO_RUN may hold only a-z, 0-9 and -"

# remove_run removes every container and network whose name carries this run's
# id, containers first: the network still holds a broker while it is attached.
# Listing is by name filter, so an object that is already gone lists as nothing
# and is success; a docker command that cannot be answered is a failure, never
# an answer that the object is gone. Afterwards nothing with the run id may
# remain.
remove_run() {
  local failed=0 i name ids left netleft
  for i in 1 2 3; do
    name="okw-fo-k$i-$runid"
    if ! ids=$(docker ps -aq --filter "name=^${name}\$"); then
      echo "cluster.sh: docker ps failed while looking for $name" >&2
      failed=1
      continue
    fi
    [ -z "$ids" ] && continue
    # shellcheck disable=SC2086 # one id per line, words are the ids
    docker rm -f -v $ids >/dev/null || { echo "cluster.sh: could not remove $name" >&2; failed=1; }
  done
  name="okw-fo-net-$runid"
  if ! ids=$(docker network ls -q --filter "name=^${name}\$"); then
    echo "cluster.sh: docker network ls failed while looking for $name" >&2
    failed=1
  else
    # shellcheck disable=SC2086 # one id per line, words are the ids
    [ -z "$ids" ] || docker network rm $ids >/dev/null || { echo "cluster.sh: could not remove $name" >&2; failed=1; }
  fi
  if ! left=$(docker ps -aq --filter "name=$runid") || ! netleft=$(docker network ls -q --filter "name=$runid"); then
    echo "cluster.sh: docker cannot be queried to verify the run is gone" >&2
    return 1
  fi
  if [ -n "$left$netleft" ]; then
    echo "cluster.sh: objects still carry run id $runid: $left $netleft" >&2
    failed=1
  fi
  [ "$failed" = 0 ]
}

case ${1:-up} in
up)
  if [ -z "$runid" ]; then
    runid=$(od -An -tx1 -N4 /dev/urandom | tr -d ' \n')
    echo "cluster.sh: no run id given; using $runid; remove this cluster later with: OKW_FO_RUN=$runid $0 down" >&2
  fi
  # The network create failing here means another run already holds this id.
  docker network create "okw-fo-net-$runid" >/dev/null || refuse "could not create network okw-fo-net-$runid"
  for i in 1 2 3; do
    # The fixed host ports are what a concurrent run collides on; a failed
    # create or start leaves this run's partial names for remove_run to take
    # back, and nothing of any other run.
    if ! cid=$(docker create --name "okw-fo-k$i-$runid" --hostname "okw-fo-k$i-$runid" --network "okw-fo-net-$runid" \
      -p "127.0.0.1:2909$i:9092" --memory 2g \
      -e KAFKA_NODE_ID=$i -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=INTERNAL://:19092,CONTROLLER://:9093,HOST://:9092 \
      -e KAFKA_ADVERTISED_LISTENERS=INTERNAL://okw-fo-k$i-$runid:19092,HOST://localhost:2909$i \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,HOST:PLAINTEXT \
      -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@okw-fo-k1-$runid:9093,2@okw-fo-k2-$runid:9093,3@okw-fo-k3-$runid:9093 \
      -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 \
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 -e KAFKA_MIN_INSYNC_REPLICAS=2 -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 \
      -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_HEAP_OPTS="-Xmx768m -Xms768m" \
      apache/kafka:4.4.0); then
      echo "cluster.sh: could not create okw-fo-k$i-$runid (a fixed host port may belong to another run)" >&2
      remove_run
      exit 1
    fi
    if ! docker start "$cid" >/dev/null; then
      echo "cluster.sh: could not start okw-fo-k$i-$runid" >&2
      remove_run
      exit 1
    fi
  done
  echo "cluster.sh: run $runid is up on localhost:29091-29093"
  ;;
down)
  [ -n "$runid" ] || { echo "cluster.sh: no run id (OKW_FO_RUN); removing nothing"; exit 0; }
  if ! remove_run; then
    echo "cluster.sh: cleanup of run $runid failed" >&2
    exit 1
  fi
  echo "cluster.sh: run $runid is gone"
  ;;
*)
  refuse "unknown command ${1:-}; use up or down"
  ;;
esac