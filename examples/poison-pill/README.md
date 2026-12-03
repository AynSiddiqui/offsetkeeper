# Poison pill: bad JSON to DLQ, list, fix, replay

Needs Go 1.26+ and Docker. From the repository root (stop the broker afterwards with `docker compose down -v`):

```bash
./examples/poison-pill/run.sh
```

1. [The handler](main.go) returns `offsetkeeper.Permanent` for undecodable JSON: no retries, straight to the DLQ.
2. `offsetkeeper dlq list` shows where it came from and why.
3. Replay re-sends the same bytes, so deploy the consumer fix first (here `-fixed` tolerates a trailing comma).
4. `offsetkeeper dlq replay` puts it back on the source topic, behind records already there.

Output of a real run (Apache Kafka 4.4.0; Docker, topic creation and Kafka warnings removed):

```text
--- produce 3 orders, the second is bad JSON
--- consume
billed order 1: 10
dead-lettered offset 1 after 1 attempt: decode order: invalid character '}' looking for beginning of object key string
billed order 3: 20
--- offsetkeeper dlq list
partition	offset	source_topic	source_partition	source_offset	attempts	error
0	0	orders-1796283635-429019	0	1	1	decode order: invalid character '}' looking for beginning of object key string
--- after deploying the fix: offsetkeeper dlq replay
replayed 1 record(s)
--- consume with the fixed handler
billed order 2: 30
```
