# Failover and truncation harness

Broker-fault and log-truncation tests for `offsetkeeper`, run against a real
three-node Kafka cluster (RF 3, min ISR 2). They live behind the `failover`
build tag, so a normal `go test ./...` never sees them; they need Docker and a
few minutes.

One command runs everything — in file order: chaos failover over four
consumer variants, then a single-node broker restart under a streaming Run,
then an unclean-election truncation over three consumer groups — starting and
stopping its own cluster:

```sh
go test -tags failover -count=1 -timeout 27m -v ./test/failover/
```

The run exits non-zero if any of these happens:

- a produced record is **lost** (acked but neither handled nor dead-lettered),
- a sampled commit covers a record **no handler was entered for** (an early
  commit), or a partition's records were **entered out of offset order**. The
  entry check is a sampled first-entry check: commits are sampled at the
  commit hooks and every 500ms, so a commit applied and superseded between
  samples can be missed, and it establishes neither settlement (the loss and
  DLQ reconciliation does that) nor the order of redeliveries,
- a **poison record never reached the DLQ**, or a DLQ record does not reconcile
  against the source coordinate and payload it claims,
- a consumer **variant does not drain** to final lag 0, re-read after every
  member has exited, or a variant's run was **vacuous** (nothing acked, no
  successful broker-commit observation, or no dead-lettered poison record),
- the truncation does **not** make `Run` return `ErrLogReset`, for franz-go's
  `*kgo.ErrDataLoss` or, after a rejoin, for the committed offset above the log
  end, within 45s of the observed election (each Run's return
  time is compared with the election, not just the wait), the log end does not
  shrink below the committed offset, or a sample of a group's committed
  offsets catches one off the value it held at the truncation. The offset
  check samples every 500ms while the Runs stop and claims no more than those
  samples: a move between samples can be missed, and a sample that cannot
  answer (a faulted broker, a partition error, re-reads that disagreed) is
  reported as inconclusive,
- a member that joins after the truncation, with a checkpoint above the log end
  that names no leader epoch, does **not** return `ErrLogReset` within 45s,
  handles a record, or moves that checkpoint.

The chaos variants pin the protocol each runs on the broker: `ByPartition-848`
must be on KIP-848 and `ByPartition-batch` on the classic cooperative protocol
(the batch path the rebalance-loop bug lived on, forced with a caller partition
callback), next to the two streaming orderings.

Duplicates are reported, not failed: the contract is at-least-once, so a handler
may see a record twice.

The weekly job in `.github/workflows/failover.yml` runs the same command and can
also be triggered manually with **Run workflow**.

## Broker restart under a streaming Run

`TestBrokerRestartStreaming` is the real-broker proof of the fix in
`offsetkeeper/commit.go` (PR #67): a name that stops resolving after a
confirmed commit is an outage, not a configuration problem. It brings up its
own single-node compose project (`okw-restart-<run id>`, removed by
`t.Cleanup` and by the workflow's `always` step), produces 1000 records, and
streams them with a probe container that dials the broker's network alias
(`kafka.okw-restart-<run id>.example`) from inside the Docker network. The
broker's host-side listener is the fixed `127.0.0.1:29094`, so of two
concurrent runs, one fails to bind it instead of colliding on names. After the
first confirmed commit it stops the broker — the alias leaves the resolver and
answers a real NXDOMAIN — and cuts the client's connections, so the commit
loop meets the vanished name instead of hanging on a zombie connection. The
test fails if the streaming Run returns by itself, if a produced record is
never settled, if a commit covers an offset no handler settled, if no commit
failed with a NXDOMAIN during the outage (a run that never met the fault would
otherwise pass), or if the committed offset does not reach the end of the log
again after the broker returns. It fails with the fix reverted: the first
commit that meets the vanished name is judged permanent and Run returns. (The
review saw Runs stop only 2 of 5 times before the test came to cut the client's
connections itself — the fault, not the fix, is what became deterministic.)

## Cleanup

Every object the harness creates carries this run's id in its name: the
cluster's `okw-fo-k1-<id>` .. `okw-fo-k3-<id>` and `okw-fo-net-<id>`, and the
restart test's `okw-restart-<id>-kafka-1`, `okw-restart-<id>-consumer-1`, its
`okw-restart-<id>_default` network and its `okw-restart-<id>-consumer` image.
`TestMain` generates the id (or takes `OKW_FO_RUN` from the environment) and
passes it to every `cluster.sh` invocation, so `down` removes exactly the
names carrying this run's id — no other run's container or network can be
matched. The restart test's cleanup matches only its own compose project (the
workflow's `always` step matches the same project by its Compose label), and
the host ports stay fixed (`localhost:29091-29093` and `29094`): of two
concurrent runs, one fails to start instead of colliding on names, and its teardown
removes only its own (usually no) names. `down` treats an already-absent object
as success and returns non-zero if anything with the run id still exists
afterwards or docker cannot be queried; `TestMain` fails the run when down
fails, so a leftover cluster never passes as green. The weekly job's `always`
step passes the same run id (`OKW_FO_RUN`), so it tears down exactly that job's
cluster and restart project even if the test process was killed.

To remove a leftover cluster by hand, use the run id `up` printed (a manual
`up` without `OKW_FO_RUN` generates one and prints the teardown command):

```sh
OKW_FO_RUN=<run-id> ./test/failover/cluster.sh down
```

`cluster.sh up` brings the three brokers up on `localhost:29091-29093`; the
tests connect to those. If those ports are already bound by a running cluster,
`up` fails instead of removing it; run `down` with that run's id first. Nothing
outside the names carrying this run's id is touched.