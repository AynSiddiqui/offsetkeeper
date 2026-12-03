#!/usr/bin/env bash
# Poison-pill walkthrough on the Kafka from compose.yaml. Leaves the broker up.
set -euo pipefail
cd "$(dirname "$0")/../.."

id=$(date +%s)-$$ # fresh topics and group on every run
topic=orders-$id dlq=orders-$id.dlq group=billing-$id
brokers=localhost:9092
kafka() { docker compose exec -T kafka "/opt/kafka/bin/$1" --bootstrap-server "$brokers" "${@:2}"; }
consume() { go run ./examples/poison-pill -brokers "$brokers" -group "$group" -topic "$topic" -dlq "$dlq" "$@"; }

docker compose up -d kafka
for i in {1..60}; do
	kafka kafka-topics.sh --list >/dev/null 2>&1 && break
	if ((i == 60)); then echo "kafka did not become ready" >&2; exit 1; fi
	sleep 1
done
for t in "$topic" "$dlq"; do
	kafka kafka-topics.sh --create --topic "$t" --partitions 1 --replication-factor 1
done

echo '--- produce 3 orders, the second is bad JSON'
printf '%s\n' '{"id":1,"amount":10}' '{"id":2,"amount":30,}' '{"id":3,"amount":20}' |
	kafka kafka-console-producer.sh --topic "$topic"
echo '--- consume'
consume -expect 3
echo '--- offsetkeeper dlq list'
go run ./cmd/offsetkeeper dlq list -brokers "$brokers" -topic "$dlq"
echo '--- after deploying the fix: offsetkeeper dlq replay'
go run ./cmd/offsetkeeper dlq replay -brokers "$brokers" -topic "$dlq"
echo '--- consume with the fixed handler'
consume -expect 1 -fixed
