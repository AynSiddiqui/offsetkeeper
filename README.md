# offsetkeeper: Go Kafka consumer with retries and a dead letter queue (franz-go)

![offsetkeeper: Go Kafka consumer with retries, a dead letter queue and at-least-once offset commits](docs/assets/banner.svg)

**A Kafka consumer runtime for Go that commits offsets only after processing: at-least-once delivery, bounded retries, and a dead letter queue whose broker ack comes before the offset commit (with default producer settings), and optional key-ordered concurrency.**

[![Go Reference](https://pkg.go.dev/badge/github.com/AynSiddiqui/offsetkeeper/offsetkeeper.svg)](https://pkg.go.dev/github.com/AynSiddiqui/offsetkeeper/offsetkeeper)
[![CI](https://github.com/AynSiddiqui/offsetkeeper/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/AynSiddiqui/offsetkeeper/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.securityscorecards.dev/projects/github.com/AynSiddiqui/offsetkeeper/badge)](https://scorecard.dev/viewer/?uri=github.com/AynSiddiqui/offsetkeeper)
[![Release](https://img.shields.io/github/v/release/AynSiddiqui/offsetkeeper)](https://github.com/AynSiddiqui/offsetkeeper/releases)
[![License](https://img.shields.io/github/license/AynSiddiqui/offsetkeeper)](LICENSE)

- **No commit past a failed record.** The committed offset only covers a contiguous run of records that succeeded or reached the DLQ.
- **Built-in retries and DLQ.** Set `MaxAttempts` and `DLQTopic`; with default producer settings the source offset waits for the broker's ack of the dead letter.
- **Outage hold.** Wrap a handler error in `Unavailable` to mark a downstream outage, not a bad record: where the consumer streams, the record is repeated while it returns `Unavailable`, until it works or its era ends — those tries are uncounted in `MaxAttempts` and never dead-letter it (a later ordinary error uses the remaining retry budget and can dead-letter it); on the batch paths it counts as an attempt and `Run` returns it.
- **Checkpoint progress.** Where the consumer streams, `Config.Progress` reports what blocks each owned partition's commit while records are handled: the confirmed offset, the first unsettled record and its age, the window and overflow counts, the fetch pause and the blocking record's state.
- **Key-ordered concurrency, opt in.** With `Ordering: ByKey`, distinct keys of a partition run concurrently and each key stays in order. See [Key-ordered concurrency](#key-ordered-concurrency).
- **Redrive from the command line.** `offsetkeeper dlq list` and `dlq replay`. Apache-2.0, built on [franz-go](https://github.com/twmb/franz-go).

**Status:** v0.8.0. Before v1.0.0 the API may change in a minor release; the [changelog](CHANGELOG.md) says when.

```bash
go get github.com/AynSiddiqui/offsetkeeper/offsetkeeper
```

## How a record is processed

```mermaid
flowchart TD
    F[Fetch up to 500 records] --> H["Handler: one record at a time per partition (per key with ByKey)"]
    H -->|nil| S[Settled]
    H -->|error or panic| R{Attempts left and not Permanent?}
    R -->|yes| B[Wait: doubling backoff, max 30s] --> H
    R -->|no| D{DLQTopic set?}
    D -->|no| X[Run returns an error, record stays uncommitted]
    D -->|yes| P[Produce to DLQ]
    P -->|broker ack| S
    P -->|fails| X
    S --> C["Commit each partition's contiguous settled prefix: after the batch, or with ByKey or a streaming ByPartition while records are handled"]
```

Where the consumer streams, an `Unavailable` error holds instead of following that path to its end: the record is repeated with doubling backoff (cap 30s) while it returns `Unavailable`, until it works, the run is cancelled or its era ends; those tries never dead-letter it (guarantee 3). On the batch paths an `Unavailable` error counts as an ordinary attempt.

## Quickstart

You need Go 1.26 or newer, a broker on `localhost:9092`, and the topics `my-topic` and `my-topic.dlq` ([local demo](#local-demo) creates all of it with Docker).

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := offsetkeeper.Run(ctx, offsetkeeper.Config{
		Brokers:     []string{"localhost:9092"},
		Group:       "my-group",
		Topics:      []string{"my-topic"},
		MaxAttempts: 3,
		DLQTopic:    "my-topic.dlq",
		Handler: func(_ context.Context, r *kgo.Record) error {
			log.Printf("handled %s", r.Value)
			return nil
		},
	}); err != nil {
		log.Fatal(err)
	}
}
```

## Examples

Runnable programs in [examples/](examples/), each with sample output:

- [silent-commit](examples/silent-commit/): a hand-rolled loop commits past a failed record; offsetkeeper does not (no Docker).
- [slow-key](examples/slow-key/): one slow key with `ByPartition` and `ByKey` (no Docker).
- [poison-pill](examples/poison-pill/): bad JSON to the DLQ, `dlq list`, fix, `dlq replay` (Docker).
- [otel](examples/otel/): OpenTelemetry spans and metrics from `Config.Hooks` (no Docker, separate module).
- [stall](examples/stall/): see a stalled commit from outside the library: a tracker, counters and snapshots over `Config.Hooks` (no Docker, separate module).

## When to use it, when not to

| Use offsetkeeper when | Look elsewhere when |
|---|---|
| Losing a record is worse than handling it twice | You need exactly-once processing: delivery is at-least-once, so side effects must be idempotent |
| Records must be handled in order per partition, or per key with distinct keys of a partition concurrent ([`Ordering: ByKey`](#key-ordered-concurrency)) | One slow record must never delay its partition: with `ByPartition` the records behind it wait (on the default batch path, so does the next poll). With streaming `ByKey` only its key waits, until `PartitionWindow` records wait to be committed and the partition pauses, or every `MaxConcurrency` slot is held |
| A bad record should be retried, then parked in a DLQ | You need non-blocking retry topics: retries here block their partition (only their key with `ByKey`) |
| You run Kafka or a wire-compatible broker such as Redpanda | You use Pulsar, RabbitMQ or another protocol |
| Handlers take one record at a time | You need a batch handler API |

## Comparison

### Versus your own consume loop

On franz-go, sarama or confluent-kafka-go you can build all of this yourself. These are the parts to write and test:

| Concern | In your own loop | In offsetkeeper |
|---|---|---|
| Commit after processing | Turn auto-commit off, commit yourself | Auto-commit is disabled; commits after each batch, or while records are handled where the consumer streams |
| A failure in the middle of a batch | Track the contiguous prefix (franz-go's `CommitRecords` does not check for gaps) | Never commits past an unsettled record |
| Retries | Bound them, back off, stop on shutdown | `MaxAttempts`, `Backoff`, `Permanent`, and the `Unavailable` outage hold |
| Dead letter queue | Produce, wait for the ack, only then commit | Built in |
| Rebalance and shutdown | Hold the rebalance, commit with a context that outlives cancel | Built in, with [documented limits](docs/CONTRACT.md#not-promised) |
| Redrive | Write a tool | `offsetkeeper dlq replay` |

The price: you get one record at a time per partition (per key with `ByKey`) and offsetkeeper's commit policy, not your own.

### Other projects with dead-letter handling

Both are Java; notes checked 2026-12-02.

- **Spring Kafka** has dead-letter topics. On a request for a first-class replay API ([#4523](https://github.com/spring-projects/spring-kafka/issues/4523)), a maintainer replied that it "sounds more like service or product not a framework API".
- **Confluent Parallel Consumer**: the request for max retries and a callback, a potential DLQ hook, was still open ([#196](https://github.com/confluentinc/parallel-consumer/issues/196)).

## Guarantees

[docs/CONTRACT.md](docs/CONTRACT.md) is the full contract; each guarantee there names the test that proves it.

- **At-least-once delivery.** Handlers may see a record more than once and must be idempotent. Redelivery needs a recoverable source, a stored checkpoint that was not above the log end, and a start/reset policy that resumes at or before the unsettled record (the default does): a hold lives in memory, and a clean stop can leave no checkpoint. Under a latest-offset policy `Run` pins the offset of the first record it receives for a partition with no checkpoint — committing it before handling anything — so a restart redelivers from it; but only records at or after a confirmed pin are protected, per partition, and until the confirmation, with a `kgo.AdjustFetchOffsetsFn` (no pin), or when retention moves the log start past the checkpoint, records can still be skipped, with no error ([the rule](docs/CONTRACT.md#not-promised)).
- **Per-partition order.** With the default `Ordering: ByPartition`, records are handled sequentially in offset order within a partition; with `ByKey`, order is per key instead. There is no order across partitions. A streaming Run (`ByKey`, or `ByPartition` with `Config.PartitionWindow`) lets a held record block only its own partition while a handler slot is free (`MaxConcurrency`); the batch path finishes one poll before the next.
- **Confirmed DLQ before commit.** A record that still fails after its retries goes to the DLQ, and its source offset is committed only after the broker acks the DLQ write. `ClientOpts` that weaken acks or disable idempotence void this. With `Config.HoldDLQ` on a streaming path a dead letter the DLQ has not acked is held instead of stopping `Run`: the record stays unsettled, its partition's commit waits for the ack, other partitions commit, and the era's end (revoke, loss, reset, shutdown) ends the hold — an ack already in when the try ends may still settle it, one arriving later settles nothing; a fatal code still stops `Run`.
- **Outage hold.** An error wrapped in `Unavailable` is an outage, not a bad record: where the consumer streams it is repeated while it returns `Unavailable`, and those tries never dead-letter it (a later ordinary error uses the remaining retry budget and can dead-letter it); on the batch paths it counts as an attempt and `Run` returns it.
- **No commit past failure.** Offsets never advance beyond an unsettled record (a record that failed without a DLQ, or whose DLQ write failed).
- **Rebalance timeout.** On the batch paths, handlers and retries must finish within the rebalance timeout if a rebalance begins mid-batch. Streaming drains a revoke for at most `DrainTimeout`.

**Plan for these limits.** `ByKey` streams by default; `ByPartition` streams only when you set `Config.PartitionWindow`, and otherwise keeps the batch behaviour of v0.6.0 and before. Where the consumer streams, `Run` returns an error when a commit fails with an error franz-go would not retry, or when a shutdown's final commit fails — a refusal because ownership moved is only logged; run it under a supervisor. A streaming revoke's final commit that fails transiently — a retriable code, no answer by the deadline, or a dropped connection — does not stop `Run`: it is logged, up to `PartitionWindow` records per revoked partition run again under the next owner — though a successor with no checkpoint and a log-end reset can skip the revoked records — and a fatal code still stops `Run`. What survives a broker outage in a committed streaming Run is transient background commit errors and fetch outages, not a pending dead letter: on the batch paths a dead letter still unanswered 10s after the 30s DLQ deadline ends its wait with an error, and where the consumer streams `Run` waits until the DLQ answers, franz-go fails the record or the drain abandons it — unless you set `Config.HoldDLQ`, where the consumer streams it is held instead: `Run` goes on, the record stays unsettled and its partition's commit waits for the DLQ ack, `Progress` shows dead-letter and a `Warn` logs when the hold starts, at the 30s deadline, then about every 30s per held record, at most one per 10s per partition ownership, naming err only when the hold saw one; the DLQ's own refusal is franz-go's to keep, so set `kgo.WithLogger` to see the cause; the hold ends with the era, an ack already in when the try ends may still settle the record and one arriving later settles nothing, and a lost or revoked era's held dead letters can stay in franz-go's buffer until the DLQ answers and land later as duplicates. If the Run loses its group session, up to `PartitionWindow` records per partition run again, with an intact checkpoint and a retained log. A DLQ produce that fails transiently is retried with a fresh record within its 30s deadline, so a dead letter can be written twice; `kgo.RecordRetries` can be outlasted by up to 30s, or longer while franz-go cannot safely fail the record. The dead-letter retry also applies to the batch path: every transient error is retried there, and a first-read EOF joins them once franz-go retries it itself — once any broker of this client has answered, and for at most a minute per broker; `kgo.AlwaysRetryEOF` extends the retry. Commit retry and tolerance are streaming-only: the batch path (the default for `ByPartition`, and the fallback for `ByKey` under an eager or `kgo.ServerSideBalancer` balancer, or a partition callback of yours in `ClientOpts`) finishes one poll before the next and still returns an error when a commit fails or times out. An outage hold has the same split: where the consumer streams, an `Unavailable` record is repeated until it works, returns an ordinary error or its era ends. It blocks its own lane, and its whole partition once `PartitionWindow` fills behind it. Each held key of a `ByKey` Run probes on its own, behind its share of `max(1, MaxConcurrency/4)` probe tokens and with waits randomized in `[d/2, d]` of the doubling, so many held keys neither take every `MaxConcurrency` slot (first tries take no token, and at `MaxConcurrency` 1 the cap gains nothing) nor probe a down service in lockstep; the cap covers live eras only, so an abandoned handler that ignores the cancel can overlap a new probe; the held-try "handler reports an outage" line goes at most once per 10s per partition ownership, naming how many tries it suppressed. A handler whose outage timeout is slow still holds its slot while probing, so handlers need short timeouts, and a recovered key can wait behind the slow probes of others, up to about (held keys ahead / tokens) × one probe; a record wrongly marked unavailable blocks its lane until someone sees `RetryEvent.Unavailable` or the lag. On the batch paths an `Unavailable` error is counted like any other and `Run` returns it after the last attempt. `Run` logs one warning per partition, ownership and log start when it resumes a partition above the offsets already known for it: "log start is past the last known checkpoint, possible replay gap". A streaming era compares with the last offset it received, a fresh one with the group's committed offset, so a rebalance onto a partition another member advanced does not warn, and records already held in memory are not reported. It stays silent for a compaction gap, a first start and a normal resume. The warning is an offset comparison that cannot see inside the gap: a transactional topic whose gap held only control markers or aborted records can warn falsely, and a partition whose unread records were all deleted (the log is empty and kgo strips it) stays silent. A topic that does not exist or a broker unreachable at the start can still be silent, and no dedicated alert is guaranteed. On brokers without `OffsetCommit` v10 (Apache Kafka 3.9, Redpanda v26.2), stop consumers before you delete and recreate a topic: a late commit can skip records of the new one. With v10 too, before the coordinator applies a recreation, guarantee 17 does not establish whether a commit can move the recreated topic's offset.

Also plan for these ([known issues](CHANGELOG.md#known-issues) of v0.8.0):

- **A permanent consumer error stops the whole `Run`.** A wrong SASL password, a missing ACL or a `kgo.InstanceID` another member holds does after about a minute, and so does a batch above `kgo.MaxDecompressBatchBytes` (at once on the batch paths), even if only one topic or partition is affected ([guarantee 23](docs/CONTRACT.md)). A restart meets the same error until you fix it, so restart with a delay (but see `ErrLogReset` below). `Config.Hooks.OnPollError` reports each error a poll returns before that.
- **Not every permanent error reaches `Run`.** franz-go does not report some of them, or only once ([the list](docs/CONTRACT.md#not-promised)): `Run` then stays alive and handles nothing from what the error affects. Alert on consumer group lag.
- **Do not restart `Run` unattended after `offsetkeeper.ErrLogReset`.** It means that a log and the group's offset do not fit: the log may have lost records the offset counts on, or the offset may be wrong, for example set by another tool. `Run` stops when franz-go reports a truncation, and when the offset is above the log end, if a leader tells it so within 5s. Stop the whole group, compare its offsets with the logs and reset them first ([guarantee 24](docs/CONTRACT.md) has the steps). If the log grows past an offset that carries no leader epoch before you do, the next start skips the records below it, with no error. Other tools can commit such an offset, and so does `Run` where OffsetCommit is limited below v6.
- **Streaming `ByKey` has no byte bound by default.** With large records, set `Config.PartitionWindowBytes`.
- **`dlq replay` writes to the topic each record names.** Restrict write access to the DLQ topic as you do for its source topics. `-allow-topic` restricts the destinations a replay publishes to.

## Key-ordered concurrency

By default each partition is handled in order. With `Ordering: offsetkeeper.ByKey`, distinct keys of a partition run concurrently, and records with the same key run one at a time in offset order while this member owns the partition. Records with a nil key share one lane, and `MaxConcurrency` (default 64) bounds handler calls at once in a `Run`.

`ByKey` streams by default, and `ByPartition` only when `Config.PartitionWindow` is set (see below for when your `ClientOpts` keep the batch behaviour). Where the consumer streams, a held record holds back neither other partitions nor later polls while a handler slot is free (`MaxConcurrency`), and settled prefixes are committed while records are handled. At most `PartitionWindow` records of a partition wait to be committed (1000 by default with `ByKey`; a streaming `ByPartition` takes the window you set); a streaming `ByPartition` fetch is paused when the window is full or the partition holds 4 MiB of keys and values, `Config.PartitionWindowBytes` replaces that bound for both orderings, and a `ByKey` fetch without it is paused only when its window is full, since its window counts records, not bytes. A revoke or a shutdown drains for at most `DrainTimeout`, and a handler still running then is abandoned and its record redelivered. With an eager balancer, `kgo.ServerSideBalancer` or a partition callback of your own in `ClientOpts`, the consumer keeps the batch behaviour: the next batch starts after the whole batch has settled and committed ([guarantees 15 to 18](docs/CONTRACT.md#streaming)). Streaming sends raw commit requests, so a `kgo.PreCommitFnContext` of yours does not run on them; it does on the batch path.

The commit is still the contiguous settled prefix, so a record settled beyond an unsettled one is handled again after a restart: keep handlers [idempotent](docs/IDEMPOTENCY.md). `Config.Hooks` observes settlements, retries, commits and poll errors; its errors can include user data, so do not export them as metric labels.

Where the consumer streams, `Config.Progress` optionally reports what blocks each owned partition's commit: `Progress.Snapshot` is safe to call from any goroutine, including hooks and an error's `Unwrap`, and shows per owned partition the offset this Run confirmed, the first unsettled record and its age, the window, overflow and buffered-byte counts, the fetch pause and the blocking record's state. The full contract — what an empty snapshot does and does not mean, the recreated-topic and topic-id Warn cases, the batch-path rules, the alerting advice and the test names — is [guarantee 21](docs/CONTRACT.md).

Measured with v0.3.0 (batch `ByKey`, before streaming) on an in-process kfake broker (not a real one), 5 ms handler, uniform keys, `MaxConcurrency` 64: `ByKey` had 12.1× the throughput of v0.2.2 on 4 partitions and 3.37× on 16. With a 0 ms handler `ByKey` was 6–9% slower than v0.2.2. Settings: Intel i5-10500H, GOMAXPROCS 12, Linux amd64, Go 1.27.4, 1000 keys, 400 records of 256 B per iteration, `MaxAttempts` 3, 10 runs of `BenchmarkKeyLanes`. One machine, not a promise.

Measured during v0.7.0 development, on commit f101481 (streaming `ByPartition` with `Config.PartitionWindow` 1000), with 12 partitions × 1000 records of 256 B preloaded behind a gate, 2 ms handler, time to commit the whole backlog: batch `ByPartition` drained at 405 records/s; streaming `ByPartition` reached 4624 records/s on an in-process kfake broker and 4816 records/s on Apache Kafka 4.4.0 (11.4× and 11.9×), and streaming `ByKey` the same workload reached 20339 records/s on kfake. A single partition with a 2 ms handler stays serial (398 records/s). Settings: aarch64, 20 CPUs, Linux, Go 1.27.4, 10 runs of `BenchmarkSustained` with `-benchtime=1x`. One machine, not a promise.

## Operating

- **Topics & sizing:** Pre-create source topics, and the DLQ topic as a plain, non-compacted, non-transactional topic: `Run` returns an error at start if the broker says the DLQ topic does not exist, or if a `kgo.ConsumeRegex` pattern would consume it ([guarantee 22](docs/CONTRACT.md)). A DLQ record equals source key+value+headers plus ~4.2 KiB of offsetkeeper headers; the DLQ topic `max.message.bytes` and producer `ProducerBatchMaxBytes` must both fit it. Records above ~1 MB need `kgo.ProducerBatchMaxBytes` in `ClientOpts` for the DLQ write (franz-go default producer batch limit is ~1 MB). If a consumed topic is deleted while running, it is logged as a fetch error and `Run` keeps running.
- **Time budget (batch paths):** Budget serial handlers (per partition, or per key with `ByKey`), retries, backoffs, DLQ writes and commits to finish within the group rebalance timeout if a rebalance begins mid-batch. On shutdown, `Run` waits for in-flight handlers to return before committing (no internal drain timeout); handlers must honour `ctx`. Streaming is bounded by `DrainTimeout` instead.
- **Replay limits:** Run one `dlq replay` at a time per DLQ. Replay writes to the topic named in the record's `offsetkeeper.source.topic` header, with the tool's own credentials and no check of that name, so whoever can write to the DLQ topic chooses the destination; `-dry-run` prints it and `-allow-topic` restricts it. It routes via the partitioner and strips every reserved `offsetkeeper.` header except the complete earlier sets of a dead letter of a dead letter, so the topic it returns to can replay it on. Subject to broker retention and group offset expiry (which can cause duplicates); `ReplayOne` does not advance the bulk checkpoint. An invisible tail offset waits until cancelled (Ctrl-C).

## DLQ tools: list and replay dead letters

Install the CLI tool:

```bash
go install github.com/AynSiddiqui/offsetkeeper/cmd/offsetkeeper@v0.8.0

# Or, from a checkout:
go install ./cmd/offsetkeeper
```

From v0.4.0, releases also attach binary archives to the [releases page](https://github.com/AynSiddiqui/offsetkeeper/releases). Verify a download before unpacking it: `gh attestation verify <file> --repo AynSiddiqui/offsetkeeper --signer-workflow AynSiddiqui/offsetkeeper/.github/workflows/release.yml`.

### Local demo

From a checkout of this repository:

```bash
docker compose up -d kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic my-topic --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic my-topic.dlq --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic my-topic <<< "hello offsetkeeper"
```

Then run the quickstart from your own module (save it as `main.go`):

```bash
mkdir offsetkeeper-demo && cd offsetkeeper-demo
go mod init example.com/demo
# save the quickstart above as main.go here
go get github.com/AynSiddiqui/offsetkeeper/offsetkeeper
go run .
```

List records in a dead-letter queue (streams rows as they are read; free-text columns are escaped):

```bash
offsetkeeper dlq list -brokers localhost:9092 -topic my-topic.dlq
```

Replay records back to their source topics. The CLI connects in plaintext unless told otherwise (see [TLS and SASL](#tls-and-sasl)).

```bash
# Replay all records not yet replayed by a previous full replay
offsetkeeper dlq replay -brokers localhost:9092 -topic my-topic.dlq

# Replay in checked batches: stop after 100 records, the next run resumes
# at the following one
offsetkeeper dlq replay -brokers localhost:9092 -topic my-topic.dlq -limit 100

# Space the record publishes to at most 50 per second, so a just-recovered
# service is not flooded
offsetkeeper dlq replay -brokers localhost:9092 -topic my-topic.dlq -rate 50

# Replay a single record by partition and offset
offsetkeeper dlq replay -brokers localhost:9092 -topic my-topic.dlq -partition 0 -offset 42

# Restrict the destinations a replay may publish to (repeatable or
# comma-separated, from v0.8.0); a record naming another topic stops the replay
offsetkeeper dlq replay -brokers localhost:9092 -topic my-topic.dlq -allow-topic my-topic

# Skip records with no offsetkeeper.source.topic header instead of stopping
# at the first; the run exits 1 when it skipped any (from v0.8.0)
offsetkeeper dlq replay -brokers localhost:9092 -topic my-topic.dlq -skip-missing-route

# Preview what a bulk replay would publish, without changing anything
# (from v0.6.0)
offsetkeeper dlq replay -brokers localhost:9092 -topic my-topic.dlq -dry-run
```

Running `replay` without `-partition` and `-offset` replays every record not yet replayed by a previous full replay (tracked via a consumer group). A single-record replay is not tracked. A replayed record is produced to its source topic again, so every group consuming that topic receives it, after records already there. If a saved checkpoint is past the log end, or a partition's range is inconsistent, a bulk replay exits 1 before it publishes anything. Otherwise, if a partition's log start has passed the saved replay checkpoint (retention or `DeleteRecords`, for example), a bulk replay prints a stderr line naming the topic, the partition, the checkpoint, the log start and the number of offsets below it; the replay starts no earlier than the log start. It prints a similar line, with the next offset to read, before the next record that follows such a gap while the run is in progress; if everything left above the read is deleted, the run ends with that line for the partition once its read has waited briefly and the partition's log start has reached its end — an invisible transaction-marker tail still waits until it is cancelled (Ctrl-C). The exit code is unchanged. The start-of-run line repeats on each run while the saved checkpoint stays below the log start; each run judges the checkpoint and log start it finds. The count can include records replayed singly and transaction markers.

`-limit N` stops a bulk replay after N records the broker acked and the replay checkpoint recorded: the run prints that it stopped at the limit and that more records may remain, and the next replay resumes each partition at its saved checkpoint, which is the offset after the last record replayed, or at the log start if that is later (partitions interleave in one run), so a queue can be replayed in checked batches. `-rate N` spaces the start of the run's record publishes to at most N per second (the client's own retries of a record are not paced, and broker arrivals can bunch, so this bounds neither requests nor arrivals): the first record goes out at once, each later one waits on a timer that a cancel (Ctrl-C) ends at once while keeping every checkpoint, and pacing adds no final delay. The wait runs from just before the previous publish, so broker round trips do not stretch the interval; a publish or commit slower than the interval still delays the next record, so round trips can lower the real rate below N. A paced run can outlast topic retention: choose a rate that drains the queue well within the DLQ topic's retention, or records can expire before they are replayed. Both are bulk only: they refuse `-partition`/`-offset` and `-dry-run`, and zero, negative, repeated, swallowed (taken as another flag's value) or non-integer values exit 2 before connecting, like the other `replay` flag guards. A publish is still acknowledged before the replay checkpoint is committed, so neither flag moves the checkpoint past a record it did not publish, while the DLQ retains it; the one record in flight when a cancel lands can be replayed again (at-least-once, as ever). A run that fails after replay has started, or is cancelled, with either flag set leads its stderr line with how many records it had replayed, including when writing the summary returns an error (a closed pipe ends the process first); a failed initial connection replays nothing and prints no count; without the flags the error line carries no count.

`-allow-topic topic` restricts the destinations a live replay publishes to: a record whose route names a topic outside the list stops the replay with an error before that record is published — even with `-skip-missing-route` set — and the records after it are not reached. Repeat the flag or comma-separate the names. It applies to the bulk and the single-record replay. It checks only the topic this replay writes to: when that topic is itself a DLQ, the record can carry an earlier route, so pass the flag on that DLQ's replay too. Without it, a replay writes to whatever topic the record names, so restrict write access to the DLQ topic as you do for its source topics. With `-dry-run` it is a usage error (the preview publishes nothing), and an empty name or a swallowed spelling (taken as another flag's value) exits 2 before connecting.

`-skip-missing-route` makes a bulk replay pass a record with no `offsetkeeper.source.topic` header instead of stopping at the first: it prints a stderr line naming the record, moves the checkpoint past it and goes on, and the run exits 1 when it skipped any, so a supervisor never reads a skipped run as a clean one. Without the flag the behaviour is unchanged: the replay stops at the first such record and the checkpoint stays before it. Only an absent header is skipped: an empty one still stops the replay. Skipped records do not count towards `-limit` and `-rate` does not pace them. Bulk only: it refuses `-partition`/`-offset` and `-dry-run`, and a repeated or swallowed spelling exits 2 before connecting.

`-dry-run` is a read-only preview of a bulk replay, and only of a bulk replay: it accepts the bare `-dry-run` or `-dry-run=true`, once, and refuses `-partition`/`-offset` before connecting. It sends no produce, offset commit, topic creation, group membership or telemetry request, and every Metadata request uses v4 or above with auto-creation disabled. It prints each partition's retained start, the replay group's saved checkpoint, the exclusive end and the effective range with a status (`resume`, `first-or-expired-or-unavailable`, `retention-past-checkpoint`, `past-end`, `inconsistent`), then the candidate records of each effective range (a live replay publishes none of them if any partition is `past-end` or `inconsistent`) with their decoded route — `source=partition/offset`, or `?` when a coordinate is not valid — never payloads, keys or raw errors. A 30-second deadline and a row cap bound the scan: the cap is 10,000 rows by default, raise or lower it with `-max-rows N` (positive, `-dry-run` only; without `-dry-run` it is a usage error and exits 2 before connecting). Reaching the cap is always incomplete, even when the cap equals the record count: the preview cannot tell whether records remain, so previewing N records clean needs `-max-rows` greater than N. The deadline covers connection and scan together and every Fetch request is capped at 1 MiB, so a byte-heavy DLQ takes proportionally more fetch requests; a slow or high-latency broker can push a large scan past the deadline, which is labelled incomplete rather than wrong. On Redpanda v26.2.7, one broker on localhost (one partition, 100,000 records, `-max-rows 100001`), a preview completed in 0.18 s at ~250 B per record and 0.56 s at ~8.4 KiB per record; those numbers do not transfer to a slower or remote broker. A cap, deadline, cancellation, past-end or inconsistent checkpoint, a missing route or any other anomaly exits 1 and is labelled incomplete; a runtime failure also exits 1 and may print only on stderr; a completed scan with no anomaly exits 0, and a usage error exits 2. Only the range statuses `past-end` and `inconsistent` are anomalies; `resume`, `first-or-expired-or-unavailable` and `retention-past-checkpoint` are informational, and a record row with a malformed coordinate is also an anomaly that exits 1. Only a checkpoint past End is past-end: one at End is caught up, and a fully replayed DLQ previews clean and exits 0. The preview is advisory, not a reservation: replay appends via the producer partitioner, reaches the source topic's subscribed groups and may apply stale or duplicate events, which is distinct from automatic redelivery — fix the handler and choose a duplicate/staleness policy before replaying. Checkpoints, retention, records and topic identity can all drift after a preview. A `-dry-run` that the flag package would take as another flag's value (an exact `-dry-run`/`--dry-run`, or a `-dry-run=`/`--dry-run=` prefix) is refused with exit 2 before connecting, with a message that echoes no value, instead of running a live replay; on `replay`, pass it on its own or as `-dry-run=true`. `dlq list` has no `-dry-run` flag and refuses a swallowed spelling with its own message pointing at `dlq replay -dry-run`. When the swallowed value also fails to parse (for example `-max-rows -dry-run`), the reworded flag error answers first: still a fixed message that echoes nothing, still exit 2 before connecting. To pass a literal value that looks like the flag, use the `-flag=value` form, for example `-topic=-dry-run`. Exit 1 means incomplete or failed; a failure may print only on stderr.

### TLS and SASL

Both subcommands take the same connection flags. All of them except `-tls` (system root CAs) need v0.4.0 or later.

| Flag | Meaning |
|---|---|
| `-tls` | Connect over TLS, verifying brokers with the system root CAs |
| `-tls-ca <file>` | Trust only the CAs in this PEM file |
| `-tls-cert <file>`, `-tls-key <file>` | Client certificate and unencrypted private key (PEM) for mutual TLS |
| `-tls-server-name <name>` | Verify this name in every broker certificate instead of the broker's host |
| `-sasl-mechanism <m>` | `plain`, `scram-sha-256` or `scram-sha-512` |
| `-sasl-user <user>` | SASL username |
| `-sasl-password-file <file>` | Read the password from a file; one trailing LF or CRLF is ignored |
| `-sasl-allow-plaintext` | Allow `plain` without TLS, which sends the password unencrypted |

Any `-tls-*` flag turns TLS on, with TLS 1.2 or newer. `plain` without TLS is refused unless you pass `-sasl-allow-plaintext`; SCRAM is allowed without TLS, but the records then travel unencrypted. There is no option to skip certificate verification.

**Handling secrets.** The password comes from `OFFSETKEEPER_SASL_PASSWORD` or `-sasl-password-file` (set only one). No flag takes it as a value, so it is not in the process arguments (what `ps` shows by default) unless you put it there. An environment variable is still readable by your own user and by root. Keep the password file and the client key readable by their owner only (`chmod 600`), or mount them from a secret store that restricts access; the CLI warns, but goes on, when others can read them.

What the CLI does to keep a secret out of its messages:

- In everything it writes to stderr, it replaces the password, as is or Go-quoted, with `[redacted]`. A password from a file is replaced once the file has been read. Other encodings are not recognised, and stdout (the dead letters themselves) is not filtered.
- Errors about flags and about reading files do not repeat flag values, unknown flag names or file paths.
- With SASL, the text a broker adds to a Kafka error is dropped; you see the error code and its standard description.

```bash
# SASL_SSL with SCRAM-SHA-512 and a private CA. The password is set for this
# one command, not exported into the shell.
read -rs pw
OFFSETKEEPER_SASL_PASSWORD="$pw" offsetkeeper dlq list -brokers broker:9093 -topic my-topic.dlq \
  -tls-ca ca.pem -sasl-mechanism scram-sha-512 -sasl-user ops
unset pw

# Mutual TLS
offsetkeeper dlq replay -brokers broker:9094 -topic my-topic.dlq \
  -tls-ca ca.pem -tls-cert client.crt -tls-key client.key
```

The SASL and mutual TLS paths are tested against Apache Kafka 4.4.0 in CI (job `kafka-auth`); to run them from a local checkout with Docker:

```bash
OFFSETKEEPER_AUTH_KAFKA=1 go test -race -count=1 -run TestAuthKafka -v ./cmd/offsetkeeper/
```

## FAQ

### How do I add a dead letter queue to a Kafka consumer in Go?

Create the DLQ topic, then set `Config.DLQTopic`. The dead letter keeps the source key, value and headers and adds `offsetkeeper.*` headers naming the source topic, partition, offset, error and attempt count.

### How do I retry failed records with franz-go before sending them to a DLQ?

Return an error from the handler. `MaxAttempts` is the total number of attempts (default 3) and `Backoff` the first delay (default 100ms), doubled up to 30s. Wrap an error in `offsetkeeper.Permanent` to skip the retries. Wrap it in `offsetkeeper.Unavailable` when the failure is an outage of something you need, not a fault of the record: where the consumer streams, the record is held — repeated, those tries uncounted and never dead-lettering it — until it works, returns an ordinary error or its partition's era ends.

### How do I commit a Kafka offset only after processing succeeds?

`Run` does it: auto-commit is off, and it commits, per partition, only up to the last record before the first unsettled one: after each batch, or while records are handled where the consumer streams. A record is settled when the handler returns nil or its dead letter is acked.

### Can this stop my Kafka consumer from losing messages?

It never commits past a record that has not succeeded or reached the DLQ, so a crash redelivers instead of skipping — if the restart resumes at or before the unsettled record (the default does, unless the stored checkpoint was above the log end): a hold lives in memory, and a clean stop can leave no checkpoint, so under an `AtEnd` policy `Run` pins the offset of the first record it receives for such a partition before handling anything, and a restart redelivers from it; but only records at or after a confirmed pin are protected, per partition, and until the confirmation, with a `kgo.AdjustFetchOffsetsFn` (no pin), or when retention moves the log start past the checkpoint, records can still be skipped, with no error ([the rule](docs/CONTRACT.md#not-promised)). It cannot protect against topic retention expiring records before they are read, a broker or topic configured to lose acknowledged writes, `ClientOpts` that weaken DLQ acks, or a handler that returns nil before its work is durable.

### Can I handle different keys of one partition concurrently?

Yes, set `Ordering: offsetkeeper.ByKey`. Each key stays in offset order while the member owns the partition, and the commit never passes an unsettled record. See [Key-ordered concurrency](#key-ordered-concurrency).

### What happens to a poison pill?

With a DLQ it is retried (or not, if `Permanent`), dead-lettered, and the partition moves on. Without one, `Run` returns an error and the record is delivered again on restart. Deserialization is yours: handlers get the raw `*kgo.Record`.

### What if the DLQ write fails?

`Run` commits what already settled and returns the error. The failed record stays uncommitted; it is redelivered only if the restart resumes at or before it and retention kept it. With `Config.HoldDLQ` on a streaming path, a dead letter a transient DLQ outage has not acked is held instead of returning the error: `Run` goes on with the record unsettled, and the era's end returns it to the next owner. See [CONTRACT.md](docs/CONTRACT.md#not-promised) for the case of a broker that never answers.

### Does it support SASL and TLS?

The library takes franz-go options through `Config.ClientOpts`, including TLS and SASL. `Run` sets the brokers, group, topics, manual commits and the rebalance gate itself, and refuses a few options at start ([guarantees 20 and 22](docs/CONTRACT.md)). The CLI supports TLS (system or custom CA, mutual TLS) and SASL PLAIN and SCRAM; see [TLS and SASL](#tls-and-sasl). OAuth, Kerberos and AWS IAM are not supported by the CLI.

## Compatibility

| | Tested in CI |
|---|---|
| Go | 1.26.x and 1.27.x (in-process kfake broker) |
| Apache Kafka | 3.9.2 (classic) and 4.4.0 (classic and KIP-848) on Go 1.27.x |
| Redpanda | v26.2.7 (classic) on Go 1.27.x |

The module uses franz-go v1.22.5 (`go 1.26.0` minimum). Other broker versions are not tested here. See [docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) for the exact compatibility matrix across broker, group protocol (`classic` / `KIP-848`), `Ordering`, and Go version.

## Roadmap

Follow [issues](https://github.com/AynSiddiqui/offsetkeeper/issues) and the [changelog](CHANGELOG.md).

## Documentation

- [Go reference](https://pkg.go.dev/github.com/AynSiddiqui/offsetkeeper/offsetkeeper)
- [docs/CONTRACT.md](docs/CONTRACT.md): what is guaranteed, and the test behind each guarantee
- [docs/IDEMPOTENCY.md](docs/IDEMPOTENCY.md): deduplicating handlers and tracking progress
- [docs/CONTRIBUTING.md](docs/CONTRIBUTING.md): workflow: tests, commits, review and releases
- [docs/STYLE.md](docs/STYLE.md): how the code is written

## Contributing

See [docs/CONTRIBUTING.md](docs/CONTRIBUTING.md) to contribute, and [docs/SECURITY.md](docs/SECURITY.md) to report a vulnerability.

## How this is built

Agents implement against the tests, and the owner can explain every line of the
commit path.

## License

Apache-2.0. See [LICENSE](LICENSE).
