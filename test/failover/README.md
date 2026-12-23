# Failover and truncation harness

Broker-fault and log-truncation tests for `offsetkeeper`, run against a real
three-node Kafka cluster (RF 3, min ISR 2). They live behind the `failover`
build tag, so a normal `go test ./...` never sees them; they need Docker and a
few minutes.

One command runs everything (chaos failover, then an unclean-election
truncation), starting and stopping its own cluster:

```sh
go test -tags failover -count=1 -timeout 25m -v ./test/failover/
```

The run exits non-zero if any of these happens:

- a produced record is **lost** (acked but neither handled nor dead-lettered),
- a commit covers an **unhandled** record (an early commit),
- a consumer **variant does not drain** to final lag 0,
- the truncation does **not** make `Run` return an error wrapping
  `*kgo.ErrDataLoss`, or a group's committed offset moves off the value it held
  at the truncation.

Duplicates are reported, not failed: the contract is at-least-once, so a handler
may see a record twice.

The weekly job in `.github/workflows/failover.yml` runs the same command and can
also be triggered manually with **Run workflow**.

## Cleanup

`TestMain` removes the cluster (`okw-fo-*` containers, network, and volumes) when
the tests finish. If a run is interrupted before that, remove the leftovers with:

```sh
./test/failover/cluster.sh down
```

`cluster.sh up` brings the three brokers up on `localhost:29091-29093`; the
tests connect to those. Nothing outside the `okw-fo-*` names is touched.