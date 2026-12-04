# Contract

What offsetkeeper promises, and the test that proves each promise. A promise
without a passing test is not a promise. Tests run on an in-process kfake
cluster, Apache Kafka and Redpanda.

## Guarantees

1. **At-least-once.** A handler may see a record more than once (crash,
   rebalance, failed commit). A record whose handler returned nil is never
   lost. [IDEMPOTENCY.md](IDEMPOTENCY.md) shows how to live with that.
   Proof: `TestCrashBeforeCommitRedelivers`, `TestKafkaKeyIsNotMessageID`.
2. **Order within a partition.** With `Ordering: ByPartition` (the default),
   records of one partition are handled one at a
   time in offset order; the next starts only after the previous is settled,
   including across split fetches of the same partition.
   Partitions run concurrently; there is no order across partitions.
   With `Ordering: ByKey`, guarantee 9 replaces this one.
   Proof: `TestPartitionOrder`, `TestBatchSplitFetchSamePartition` (internal).
3. **Settlement.** A handler returning nil settles the record. An error is
   retried for at most `MaxAttempts` total attempts with doubling backoff,
   unless wrapped in `Permanent`; a recovered panic counts as an error. After the
   last attempt, with `DLQTopic` the DLQ record is produced and its ack settles
   the source. Without `DLQTopic`, or if the DLQ produce fails, `Run` returns an
   error naming topic, partition and offset, and commits nothing at or past it.
   A DLQ produce that keeps failing with a retriable broker error is cut off
   after 30s and counts as failed. A handler goroutine that ends without
   returning (`runtime.Goexit`, for example `t.FailNow`) is a failure of that
   record too: `Run` returns an error and the partition's earlier settled
   records stay committed.
   Proof: `TestNoCommitPastFailedRecord`, `TestFailedDLQPublishDoesNotSettleSource`,
   `TestPermanentSkipsRetries`, `TestHandlerPanicIsAnError`,
   `TestHandlerReturnOwnsSettlement`, `TestHandlerGoexitStopsRun`,
   `TestDLQProduceTimeoutStopsRun` (kfake only).
4. **Commit.** Offsets are committed synchronously after each poll batch, at the
   highest contiguous settled offset per partition (offset plus one). Never past an
   unsettled record. When `Run` stops on an error, the settled prefix of every
   partition is committed first, not only the failing one's. A commit error makes
   `Run` return it. Handlers cannot change the committed offset by modifying
   their record.
   Proof: `TestNoCommitPastFailedRecord`, `TestHandlerReturnOwnsSettlement`,
   `TestErrorExitCommitsOtherPartitions`, `TestBatchErrorCommitsOtherPartitions` (internal),
   `TestCommitErrorStopsRun` (kfake only), `TestHandlerCannotMoveCommit`.
5. **Rebalance.** A rebalance waits until the current batch is settled and
   committed. If a rebalance begins while a batch is in flight, the consumer
   is evicted only if the remaining batch work exceeds the rebalance timeout.
   With the default cooperative balancer a member also keeps consuming while its
   rejoin is in flight, and the commit of such a batch waits for the join and
   sync to end. If that takes more than the 10s commit limit, even on a healthy
   cluster, `Run` returns a `commit: context deadline exceeded` error and the
   batch is redelivered.
   Proof: `TestRebalanceDuringHandler`, `TestCommitDuringSlowRebalance` (kfake only).
6. **Shutdown.** On context cancel, cancellation is observed between records:
   no new records or retries are started. Records whose handler already returned
   nil or settled via DLQ are committed, then `Run` returns nil (or any commit
   error if committing fails). Unsettled records are redelivered later. A
   handler that fails only because of the cancel is not dead-lettered.
   If the broker is unreachable, `Run` still returns: the final commit is
   bounded at 10s and the group leave at 5s, then kgo's close adds up to 2s,
   so about 17s after the cancel (handlers excluded; they are not bounded, and
   neither are `OnPartitionsRevoked`/`Lost` callbacks set through `ClientOpts`).
   While a group join or sync is in flight (the first join, or a rebalance),
   `Run` also waits for it: an unanswered join takes about 70s (10s
   `RequestTimeoutOverhead` + 60s `RebalanceTimeout`). An unanswered join is
   retried until `SessionTimeout` (45s by default) has passed, so lowering
   `RebalanceTimeout` alone does not shorten the wait accordingly: lower
   `RequestTimeoutOverhead`, `RebalanceTimeout` and `SessionTimeout` together
   through `ClientOpts`. A join followed by an unanswered sync takes up to
   about 130s with the defaults (derived from kgo's source, not tested); no
   upper bound is promised then. The 17s also excludes a DLQ produce that was
   sent and never answered (see Not promised).
   Proof: `TestShutdownDrains`, `TestShutdownDrainsWithDLQ`,
   `TestNoRecordHandledAfterCancel`, `TestRetryBackoffStopsOnShutdown`,
   `TestRun_BrokerBlackholeBoundedShutdown`, `TestRunLeavesGroupOnShutdown`,
   `TestShutdownDuringDLQProduce`, `TestShutdownWaitsForUnansweredJoin` (kfake
   only).
7. **DLQ record.** Same key, value and headers as the source, plus
   `offsetkeeper.source.topic`, `offsetkeeper.source.partition`,
   `offsetkeeper.source.offset`, `offsetkeeper.error` (capped at 4 KiB) and
   `offsetkeeper.attempts`. Mutating topic or offset in the handler does not
   alter these headers. The DLQ write is confirmed before the source offset is
   committed, and a replayed record is processed once more. On replay, records
   are produced to their original source topic with the partition chosen by the
   broker partitioner, and all headers prefixed with `offsetkeeper.` are
   reserved and stripped before replaying. Replay is subject to topic retention
   (expired records cannot be replayed) and consumer group offset expiry (an
   expired `offsetkeeper-replay.<topic>` group offset may duplicate a retained
   queue). `ReplayOne` is independent of `ReplayAll`'s tracking (group
   `offsetkeeper-replay.<topic>`): it does not move that group's offset, so a
   later `ReplayAll` replays the same record again if it is still uncheckpointed
   and retained. If a DLQ topic contains an invisible terminal marker (e.g. from
   transactional writers), list or replay waits for a visible record or
   cancellation (Ctrl-C). Proof: `TestDLQWriteConfirmedBeforeSourceCommit`,
   `TestReplayedRecordIsProcessedOnceMore`, `TestDLQNamesOriginalSource`,
   `TestDLQErrorHeaderCapped`, `TestDLQDuplicatedWhenCommitIsLost` (kfake only).
   A stop between the DLQ ack and the source commit writes the dead letter again
   on redelivery.
8. **Publish.** `Publisher.Publish` returns nil only after the broker has
   acked every record with acks=all and idempotence enabled. The same durability
   guarantee applies to the DLQ produce under `Run` when using default
   `Config.ClientOpts`. Weakening options passed to `NewPublisher` (for
   publishing) or `Config.ClientOpts` (for DLQ produce) void this guarantee.
   Proof: `TestProduceIsAcknowledged`, `TestPublishUsesAcksAllAndIdempotence` (kfake only).

9. **Key order.** With `Ordering: ByKey`, records with equal key bytes in one
   topic-partition are handled one at a time in offset order, across retries and
   dead-lettering; records of different keys run in parallel. A nil key is one
   serial lane per partition; an empty non-nil key is a key of its own.
   Proof: `TestKeyOrder`, `TestKeylessSerialLane`, `TestEmptyKeyArrivesNonNil`.
10. **Concurrency bound.** With `ByKey`, at most `MaxConcurrency` Handler calls
    run at once in the whole `Run`. Only the Handler call holds a slot: a record
    waiting out a retry backoff, the failure log lines and a DLQ produce hold
    none. `ByPartition` takes no slot. `Run` logs one `Warn`
    when a poll spans more partitions than `MaxConcurrency`.
    Proof: `TestMaxConcurrencyBound`, `TestDLQHoldsNoSlotAndWaitsForAck`,
    `TestBackoffDoesNotHoldSlot`, `TestSlotNotHeldWhileLogging`,
    `TestSemaphoreOnlyForByKey`, `TestMaxConcurrencyWarn`, `TestNoSlotAfterCancel`
    (internal).
11. **Failure isolation.** With `ByKey`, a key that is retrying or dead-lettering
    blocks only its own lane. The commit never passes its unsettled record, and
    its lane continues after the DLQ ack.
    Proof: `TestFailingKeyIsolated`, `TestKeyedDLQConfirmedBeforeCommit`.
12. **Prefix commit.** With `ByKey`, the commit is offset plus one of the last
    record of the contiguous settled prefix of the records received, per
    partition; offset gaps (compaction, transaction markers) do not matter.
    Records settled beyond a gap are handled again after a crash or restart.
    Proof: `TestKeyCommitContiguousPrefix`, `TestCrashRedeliversBeyondPrefix`,
    `TestPrefixSkipsOffsetGaps` (internal).
13. **Errors.** With `ByKey`, a record that cannot be settled (no `DLQTopic`, DLQ
    produce failed, `runtime.Goexit`) stops `Run`: the other lanes are cancelled,
    every partition's settled prefix is committed first, and `Run` returns the
    error naming topic, partition and offset.
    Proof: `TestKeyFailureNoDLQStopsRun`, `TestKeyGoexitStopsRun`.
14. **Hooks.** Each hook in `Config.Hooks` fires once per event and may be nil.
    `OnSettled` and `OnRetry` run on the lane goroutines, `OnCommit` on `Run`'s
    goroutine after the commit returns. `OnRetry` fires only when another attempt
    is scheduled, never for a `Permanent` error and not once the cancel is seen.
    A hook that panics is recovered and logged at `Error`; `Run` carries on. A
    hook must return normally: `runtime.Goexit` in `OnSettled` or `OnRetry` stops
    `Run` as in a handler; in `OnCommit` the goroutine that called `Run` exits
    (the commit has already returned). No hook starts after `Run` returns.
    `CommitEvent` numbers describe the attempted prefix; check `Err` before
    reading them as committed. Hooks apply to both orderings.
    Proof: `TestHooksSettledRetryCommit`, `TestHookPanicDoesNotStopRun`,
    `TestNoHookAfterRun`, `TestSafeHookSkipsAfterClosed` (internal),
    `TestNoRetryEventWithoutRetry` (internal), `TestCommitEventMetrics`
    (internal), `TestSettleEventDurations` (internal),
    `TestCommitHookReportsError` (kfake only).

## Not promised

- **Exactly-once side effects.** Make handlers idempotent.
- **Order across partitions.**
- **Skipping records settled beyond an unsettled one after a crash.** The commit
  is the contiguous prefix, so with `ByKey` a restart handles those records again.
- **Protection when `ClientOpts` weaken acks** (for example `kgo.RequiredAcks`
  below all, or disabling idempotence). Such options void guarantees 3, 7 and 8.
- **Handler batches longer than the rebalance timeout.** A poll batch, retries
  included, must finish within the group rebalance timeout (kgo default 60s)
  once a rebalance starts, or the group may evict the consumer and redeliver
  the batch. Heartbeats continue in the background while processing, so a long
  batch causes eviction only if a rebalance begins mid-batch and outlives the
  rebalance timeout. A batch is up to 500 records per poll, handled in order
  per partition (per key with `ByKey`). The worst-case retry time of one
  record is the sum of its backoffs (doubling from `Backoff`, capped at 30s
  each) and must fit in that batch time budget. For example `MaxAttempts=5,
  Backoff=10s` waits 10+20+30+30 = 90s for one failing record; if a rebalance
  begins early in that window, the member is evicted.
- **A bounded wait on a DLQ produce the broker never answers.** The 30s DLQ
  timeout turns a produce that fails with a broker error into a `Run` error.
  If the request was already sent and no response ever arrives, kgo cannot
  fail the record safely (idempotent produce), so `Run` waits until kgo fails
  it, for example when the connection drops.
- **A drain timeout on shutdown for handlers that ignore `ctx`.** `Run` waits
  for in-flight partition handlers to return (`wg.Wait`) before committing
  settled offsets and returning; there is no internal drain timeout. Handlers
  must honour `ctx.Done()`.
- **A commit that outwaits a rebalance.** With the default cooperative
  balancer, a batch committed while the member's rejoin is in flight waits for
  the join and sync. Past 10s, `Run` returns `commit: context deadline
  exceeded`, even on a healthy cluster; the batch is redelivered (guarantee 5).
  Supervise `Run` and restart it.
- **Termination on topic deletion.** If a consumed topic is deleted while
  `Run` is active, franz-go reports fetch errors which `Run` logs at `Warn`, and
  `Run` continues running without crashing or terminating.
- **Automatic large-record batch sizing for DLQ produce.** Records above ~1 MB
  (franz-go default batch limit ~1,000,012 bytes) need
  `kgo.ProducerBatchMaxBytes` in `Config.ClientOpts` for the DLQ write;
  otherwise the produce fails with `ErrMessageTooLarge` and `Run` halts.
