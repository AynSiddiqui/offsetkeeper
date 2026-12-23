#!/usr/bin/env bash
# Three-node KRaft cluster, RF 3, min ISR 2, for the failover harness. Names
# and ports are unique to this harness; "down" removes only these names, with
# their volumes, and tolerates an already-gone cluster.
set -euo pipefail
case ${1:-up} in
up)
  docker network create okw-fo-net >/dev/null
  for i in 1 2 3; do
    docker run -d --name okw-fo-k$i --hostname okw-fo-k$i --network okw-fo-net -p 127.0.0.1:2909$i:9092 --memory 2g \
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
      apache/kafka:4.4.0 >/dev/null
  done ;;
down)
  docker rm -f -v okw-fo-k1 okw-fo-k2 okw-fo-k3 2>/dev/null || true
  docker network rm okw-fo-net 2>/dev/null || true ;;
esac