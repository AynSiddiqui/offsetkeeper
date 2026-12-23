# Failover and truncation harness

Broker-fault and log-truncation tests for `offsetkeeper`, run against a real
three-node Kafka cluster (RF 3, min ISR 2). They live behind the `failover`
build tag, so a normal `go test ./...` never sees them; they need Docker and a
few minutes.

One command runs everything (chaos failover over four consumer variants, then
an unclean-election truncation over three consumer groups), starting and
stopping its own cluster:

```sh
go test -tags failover -count=1 -timeout 25m -v ./test/failover/
```

The run exits non-zero if any of these happens:

- a produced record is **lost** (acked but neither handled nor dead-lettered),
- a commit covers a record **no handler was ever entered for** (an early
  commit), or a partition's records were **entered out of offset order**,
- a **poison record never reached the DLQ**, or a DLQ record does not reconcile
  against the source coordinate and payload it claims,
- a consumer **variant does not drain** to final lag 0, re-read after every
  member has exited, or a variant's run was **vacuous** (nothing acked, no
  successful broker-commit observation, or no dead-lettered poison record),
- the truncation does **not** make `Run` return an error wrapping
  `*kgo.ErrDataLoss` within 45s of the observed election, the log end does not
  shrink below the committed offset, a group's committed offset moves off the
  value it held at the truncation, not even between samples.

The chaos variants pin the protocol each runs on the broker: `ByPartition-848`
must be on KIP-848 and `ByPartition-batch` on the classic cooperative protocol
(the batch path the rebalance-loop bug lived on, forced with a caller partition
callback), next to the two streaming orderings.

Duplicates are reported, not failed: the contract is at-least-once, so a handler
may see a record twice.

The weekly job in `.github/workflows/failover.yml` runs the same command and can
also be triggered manually with **Run workflow**.

## Cleanup

The harness never removes a container it did not create in the current run:
`cluster.sh up` refuses to start over an existing `okw-fo-*` name or network,
labels everything it creates with a per-run token, and records the created
IDs in a state file. `TestMain` removes exactly those when the tests finish;
if a run is interrupted, the weekly job's `always` step runs the same
ownership-checked teardown. To remove a leftover cluster by hand:

```sh
./test/failover/cluster.sh down
```

`cluster.sh up` brings the three brokers up on `localhost:29091-29093`; the
tests connect to those. If the names are already taken by a leftover cluster,
`up` fails instead of removing it; run `down` first. Nothing outside the
recorded, token-checked IDs is touched.