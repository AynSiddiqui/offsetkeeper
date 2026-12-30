# Contract

What offsetkeeper promises, and the test that proves each promise. A promise
without a passing test is not a promise. Tests run on an in-process kfake
cluster, Apache Kafka and Redpanda.

## Guarantees

1. **At-least-once.** A handler may see a record more than once (crash,
   rebalance, failed commit). A record whose handler returned nil is never
   lost. [IDEMPOTENCY.md](IDEMPOTENCY.md) shows how to live with that.
   Redelivery needs a recoverable source, a stored checkpoint that was not above
   the log end (guarantee 24), and a start/reset policy that resumes at or before
   the unsettled record (the default does). A hold lives in
   memory, and a clean stop can leave no checkpoint: a latest-offset start
   policy would then skip records a Run received but never committed, so under
   one (`kgo.ConsumeStartOffset` or `ConsumeResetOffset` past `AtStart`, with no
   `AdjustFetchOffsetsFn`) Run commits the offset of the first record it
   receives for a partition with no checkpoint — the pin — before any handler
   runs, and waits for the broker to confirm it. Where the consumer streams, a
   refused pin is retried and gates its partition's handlers until confirmed, a
   fatal code stops `Run`, and a reply for an old era starts nothing; on the
   batch paths a pin that fails stops `Run` before any handler of that poll.
   A poll that returns a partition in several chunks counts once for the pin,
   and gap detection judges the gap before each chunk, warning once per
   partition with the earliest expected offset
   (`TestSplitPollOncePerPoll`, `TestSplitPollGapWarned`).
   Only records at or after a *confirmed* pin are protected, per partition.
   Until then — nothing received yet, or the partition lost, revoked or stopped
   before the confirmation, its final commit refused, `Run` cancelled, or a
   crash — a latest-offset policy can still skip, with no error (Not promised).
   Under every reset that can skip — every `ConsumeResetOffset` but `AtStart`
   and `RewindOffset`, which resume at or before the last record consumed — a
   checkpoint below the log start skips too. `Run` never receives some offsets
   (transaction markers, aborted, compacted or deleted records), so one past the
   last settled record can be such an offset, and retention can pass it while
   the next record received is still in the log and unsettled. Under such a
   reset the checkpoint therefore names that next record. A commit whose settled
   prefix is followed by a gap carries the offset of the next record received,
   held records included, instead of one past the last settled record: nothing
   received lies between the two, so no unhandled record is passed.
   `CommitEvent.Offset` is that offset. A record received above the checkpoint
   with nothing received before it uncommitted is pinned before its handler
   runs, as for a partition with no checkpoint: the first record of an
   ownership, one that arrives after a gap mid-run, and on the batch paths the
   first record of any poll that begins after a gap. Where the consumer streams
   and earlier records are still uncommitted, the record's handler does not wait:
   the commit that settles those carries its offset, or a pin follows a commit
   already sent. On a topic with transactions or compaction this costs up to one
   more commit per gap, and on the batch paths one more that stops `Run` when it
   fails. Each such commit carries the leader epoch of the record it names, where
   OffsetCommit v6 or later is in use. A crash before that commit is confirmed, a
   stop while a record received before the gap is still unsettled, or a stop before
   any record arrives after the gap, can still skip the records after the gap
   (Not promised). The surviving records below a reset are still skipped. With a
   checkpoint at the first record received, with an `AdjustFetchOffsetsFn`, or
   on the default policy, no pin is sent. Retention can still skip records, with
   no error (Not promised).
   Proof: `TestCrashBeforeCommitRedelivers`, `TestKafkaKeyIsNotMessageID`,
   `TestHoldRestartPolicy`, `TestHoldRestartBelowLogStart` (kfake only),
   `TestStaleCheckpointRedelivers`, `TestStaleCheckpointRedeliversAtStart`,
   `TestStaleCheckpointMidRunGap`, `TestStaleCheckpointGapInFlight`, `TestStaleCheckpointGapUnsettled`,
   `TestStaleCheckpointOtherResets`, `TestStaleCheckpointSafeResets`
   (kfake only), `TestGapRedelivers`, `TestGapLeaderEpoch`, `TestGapHeldAtStop`,
   `TestGapCommitInFlight`, `TestGapLaneOutlivesPop` (kfake only),
   `TestGapClaims`, `TestNextWaitsForPin` (internal),
   `TestPinGatesDispatch`, `TestPinRefusedIsRetried`,
   `TestPinIsolation`, `TestPinRevokeCarriesPin`, `TestPinPendingShutdown`,
   `TestPinPendingRevoke`, `TestPinNotSent`, `TestPinStartPolicy`,
   `TestPinBatch`, `TestPinBatchRefused` (kfake only).
2. **Order within a partition.** With `Ordering: ByPartition` (the default),
   records of one partition are handled one at a
   time in offset order; the next starts only after the previous is settled,
   including across split fetches of the same partition. Partitions run
   concurrently, and where the consumer streams (see "Streaming") a held
   record blocks only its own partition: later polls of other partitions are
   fetched and handled while it runs, and its own later records wait for its
   handler. Three exceptions qualify that. A held record also holds a
   `MaxConcurrency` slot and its partition's window entries: with a single
   slot it holds the only one and blocks every partition (guarantee 10), and
   a full window pauses only that partition's fetch (guarantee 15). Across an
   ownership era the wait is bounded (guarantee 9): after a revoke or a loss,
   a reassigned partition's records start when the earlier handlers have
   returned or `DrainTimeout` has passed, and an abandoned handler may overlap
   its successor, this member's reassignment included. And on the batch paths
   (an eager or server-side balancer, a partition callback of yours, or
   options replayed from another `Run`'s client) a held record holds the whole
   poll batch (guarantees 4 to 6). There is no order across partitions.
   With `Ordering: ByKey`, guarantee 9 replaces this one.
   Proof: `TestPartitionOrder`, `TestBatchSplitFetchSamePartition`,
   `TestStreamCrossPollProgress`, `TestStreamingPartitionSerial` (internal).
3. **Settlement.** A handler returning nil settles the record. An error is
   retried for at most `MaxAttempts` total attempts with doubling backoff,
   unless wrapped in `Permanent`; a recovered panic counts as an error,
   `panic(nil)` under `GODEBUG=panicnil=1` included. An error
   wrapped in `Unavailable` marks an outage of something the handler needs, not
   a fault of the record, and wins over `Permanent` when an error carries both.
   Where the consumer streams, the record is repeated with doubling backoff
   (cap 30s), each held wait a random duration in [d/2, d] so held keys do not
   probe in lockstep, until it works, returns an ordinary error, the run is cancelled or
   the partition's era ends: the held tries are not counted in `MaxAttempts` and
   the record is never dead-lettered for them. An ordinary error uses the
   remaining retry budget and can dead-letter it. On the batch paths an `Unavailable` error counts as
   an ordinary failed attempt: after the last one `Run` returns it and commits
   nothing at or past it. After the
   last counted attempt, with `DLQTopic` the DLQ record is produced and its ack settles
   the source. Without `DLQTopic`, or if the DLQ produce fails, `Run` returns an
   error naming topic, partition and offset, and commits nothing at or past it.
   A DLQ produce that fails transiently (a retriable broker code, a connection
   error, a cancellation) is retried with a fresh record within the 30s
   deadline, on the batch path as on the streaming one; The 30s deadline cancels the produce context, and franz-go can continue retrying while it cannot safely fail the record, so on a streaming `Run` without `HoldDLQ` it counts as failed only once franz-go fails it (Not promised); on the batch paths the wait is bounded, as below. A first-read
   EOF is retried by franz-go itself once any broker of this client has answered,
   on either path, confirmed commit or not, and for at most a minute per broker
   from that broker's first immediate EOF: usually a
   broker that died mid-connection, though a listener with wrong TLS or SASL
   settings looks the same, so check the listeners if it persists. It fails as
   before only when no broker of the client ever answered — a TLS or SASL misconfiguration usually means — or once a broker's immediate EOFs last more than a minute, which franz-go treats as a configuration problem; `kgo.AlwaysRetryEOF` retries it in every case. At the 30s deadline the produce is cancelled, and `Run` stops with an error once franz-go fails the record; one franz-go cannot fail safely is still unanswered: on the batch paths one still unanswered 10s after the deadline ends the wait with an error, and where the consumer streams without `HoldDLQ` the wait runs until the DLQ answers, franz-go fails the record or the drain abandons it, one `Warn` naming a dead letter still unanswered at the 30s deadline. On the batch paths the wait for one dead letter is bounded: the deadline cancels the produce, franz-go cannot fail a record already sent safely, and one timer from the start of the wait ends it with an error 10s after the deadline at the latest — whatever ended the produce first: the deadline, a failing sibling lane or a shutdown. The bound is on that wait, not on `Run`: the prefix commit, the other lanes, the leave and the close come after it. The source offset is not committed, and a successful answer already in still settles, while a failed reply is terminal only if it is not retried successfully; offsetkeeper produces no fresh record while one is unanswered, though franz-go may re-send the same one. Each wait that ends unanswered logs one `Warn` naming its source record and the DLQ, on the lane and before `Run` returns, so a failing sibling lane's error or a shutdown's nil leaves nothing silent. A produce blocked on a full `kgo.MaxBufferedRecords` buffer and one `kgo.ManualFlushing` never flushes are bounded the same way. Proof (kfake only): `TestDLQBatchUnansweredStopsRun`, `TestDLQBatchFallbackUnansweredStopsRun`, `TestDLQBatchAckWithinGraceSettles`, `TestDLQBatchBufferFullBounded`, `TestDLQBatchManualFlushingStopsRun`, `TestDLQBatchCancelThenAckSettles`, `TestDLQBatchGoexitHookSettlesNothing`, `TestDLQBatchUnansweredLogsWarn`, `TestDLQBatchReturnedTransientThenHeals`, `TestDLQStreamingUnansweredStillWaits`. A fatal code, an unknown topic and kgo's own record retry or deadline limit (`ErrRecordRetries`,
   `ErrRecordTimeout`) fail as fast as before. With `Config.HoldDLQ` and a streaming path, however, a dead letter still pending at the deadline is held instead of stopping `Run`: the produce stays outstanding with no per-record deadline, one record at a time, a fresh one only after a transient answer and a capped cancellable backoff, while `Run` goes on; a full kgo buffer blocks the produce's goroutine, not the hold, and producing resumes when space opens (with `kgo.ManualFlushing` a full buffer stops `Run`, as without `HoldDLQ`). The record stays unsettled and its partition's commit waits for the ack; other partitions commit; `Progress` keeps showing dead-letter. `Run` logs a `Warn` when the hold starts, at the 30s deadline, then about every 30s per held record, at most one per 10s per partition ownership; it names err only when the hold saw one, and the DLQ's own refusal is franz-go's to keep, so set `kgo.WithLogger` to see the cause. A fatal code, an unknown topic and `ErrRecordTimeout` still stop `Run` at once, and a revoke, a loss, a log reset or a shutdown ends the held try with the era (guarantees 16 and 18): an ack already in when the try ends may still settle the record — the dead letter is durable, so the commit is safe — and one arriving later settles nothing. A lost or revoked era's held dead letters can stay in franz-go's buffer until the DLQ answers and land later as duplicates (Not promised). `Run` rejects `HoldDLQ` without a `DLQTopic` and when it takes a batch path. A handler goroutine that ends without
   returning (`runtime.Goexit`, for example `t.FailNow`) is a failure of that
   record too: `Run` returns an error and the partition's earlier settled
   records stay committed.
   Proof: `TestNoCommitPastFailedRecord`, `TestFailedDLQPublishDoesNotSettleSource`,
   `TestPermanentSkipsRetries`, `TestHandlerPanicIsAnError`,
   `TestHandlerPanicNilCompat`,
   `TestHandlerReturnOwnsSettlement`, `TestHandlerGoexitStopsRun`,
   `TestDLQProduceTimeoutStopsRun`, `TestLostPartitionDeadLetterKeepsOthers`,
   `TestDeadLetterFirstReadEOF` (kfake only), `TestUnavailableWraps`,
   `TestUnavailableHolds`, `TestFailureAfterHoldIsCounted`,
   `TestBatchUnavailableStopsRunNotDLQ`, `TestBatchUnavailableWinsOverPermanent`,
   `TestDLQHoldRefusedThenHeals`, `TestDLQHoldUnansweredThenHeals`,
   `TestDLQHoldNeighbourCancelWhileHeld`, `TestDLQHoldReturnedTransientThenHeals`,
   `TestDLQHoldFatalStopsRun`, `TestDLQHoldRecordTimeoutStopsRun`,
   `TestDLQHoldStopWaitsForLateAck`, `TestDLQHoldBufferFullDoesNotBlock`,
   `TestDLQHoldLossAndResetEndHold`, `TestEndOfHeldEra`,
   `TestDLQHoldWarnOmitsNilErr`, `TestHoldDLQRejected` (kfake only),
   `TestDLQBatchUnansweredStopsRun`, `TestDLQBatchFallbackUnansweredStopsRun`,
   `TestDLQBatchAckWithinGraceSettles`, `TestDLQBatchBufferFullBounded`,
   `TestDLQBatchManualFlushingStopsRun` (kfake only),
   `TestDLQBatchStaggeredFailuresBounded`, `TestDLQBatchSiblingUnavailableBounded`,
   `TestDLQBatchCancelBounded`, `TestDLQBatchSettledPrefixCommits`,
   `TestDLQBatchLingerHealthy`, `TestDLQBatchReturnedTransientThenHeals`,
   `TestDLQStreamingUnansweredStillWaits` (kfake only),
   `TestDLQStreamingUnansweredLogsWarn`, `TestDLQStreamingLateAckAfterWarnSettles`,
   `TestDLQStreamingAckedLogsNoUnansweredWarn` (kfake only),
   `TestHoldLogRate`, `TestDLQHoldLingerHealthy`, `TestDLQHoldRevokeInFlight`,
   `TestDLQHoldUnknownTopicStops`.
4. **Commit.** Offsets are committed synchronously after each poll batch, at the
   highest contiguous settled offset per partition (offset plus one). Never past an
   unsettled record. A commit succeeds only when the broker confirms every
   requested partition: a response that leaves one out makes `Run` return an
   error. When `Run` stops on an error, the settled prefix of every
   partition is committed first, not only the failing one's. A commit error makes
   `Run` return it. Handlers cannot change the committed offset by modifying
   their record. Under a latest-offset start policy the pin (guarantee 1) is the
   one commit that is not a settled prefix, apart from the commit that crosses a
   gap (guarantee 1): on the batch paths it is committed
   before the batch's handlers, and a pin that fails stops `Run` before any
   handler of that poll. A `kgo.PreCommitFnContext` function on `Run`'s ctx runs
   on every batch-path commit (the pin, after a batch, on an error exit and on
   shutdown) with a copy of the request: it may veto the commit or edit its
   metadata, taken as it is when the function returns, and any other change
   visible then — group, member or generation, instance id, topic, partition,
   offset, leader epoch, retention time or their order among them — fails the
   commit unsent. A failed commit stops `Run`.
   Proof: `TestPreCommitAlteredRejected`, `TestPreCommitMetadataKept`,
   `TestPreCommitRetainedRequest`, `TestPreCommitInstanceIDCopied`,
   `TestPreCommitVeto`, `TestNoCommitPastFailedRecord`, `TestHandlerReturnOwnsSettlement`,
   `TestErrorExitCommitsOtherPartitions`, `TestBatchErrorCommitsOtherPartitions` (internal),
   `TestCommitErrorStopsRun`, `TestCommitMustConfirmEveryPartition` (kfake only),
   `TestHandlerCannotMoveCommit`, `TestPinBatchRefused` (kfake only).
   Where the consumer streams (see "Streaming"), commits do not wait for a poll batch:
   guarantee 17 replaces "after each poll batch" and "A commit error makes `Run`
   return it"; the prefix rules stand.
5. **Rebalance.** A rebalance waits until the current batch is settled and
   committed. If a rebalance begins while a batch is in flight, the consumer
   is evicted only if the remaining batch work exceeds the rebalance timeout.
   With the default cooperative balancer a member also keeps consuming while its
   rejoin is in flight, and the commit of such a batch waits for the join and
   sync to end. A live batch has up to the larger of `RebalanceTimeout` and 10s
   for that wait, then 10s for the commit itself. If either wait expires,
   `Run` returns a `commit: context deadline exceeded` error and uncommitted
   records are redelivered. Cancelling `Run` starts the 10s clock if the commit
   has not started yet. A batch ending on a handler error has the original 10s
   combined limit.
   Proof: `TestRebalanceDuringHandler`, `TestCommitDuringSlowRebalance` (kfake only).
   Where the consumer streams, guarantee 16 replaces this one.
6. **Shutdown.** On context cancel, cancellation is observed between records:
   no new records or retries are started. Records whose handler already returned
   nil or settled via DLQ are committed, then `Run` returns nil (or any commit
   error if committing fails). Unsettled records are redelivered later, if the
   restart resumes at or before them and retention kept them (Not promised). A
   handler that fails only because of the cancel is not dead-lettered.
   If the broker is unreachable, `Run` still returns: the final commit is
   bounded at 10s and the group leave at 5s (a static member skips it), then
   kgo's close adds up to 2s,
   so about 17s after the cancel (handlers excluded; they are not bounded, and
   neither are `OnPartitionsRevoked`/`Lost` callbacks set through `ClientOpts`,
   `Config.Hooks`, the log sink or kgo callbacks such as a
   `PreCommitFnContext` function: the bound assumes caller code outside
   handlers returns).
   While a group join or sync is in flight (the first join, or a rebalance),
   `Run` also waits for it: an unanswered join takes about 70s (10s
   `RequestTimeoutOverhead` + 60s `RebalanceTimeout`). An unanswered join is
   retried until `SessionTimeout` (45s by default) has passed, so lowering
   `RebalanceTimeout` alone does not shorten the wait accordingly: lower
   `RequestTimeoutOverhead`, `RebalanceTimeout` and `SessionTimeout` together
   through `ClientOpts`. A join followed by an unanswered sync takes up to
   about 130s with the defaults (derived from kgo's source, not tested); no
   upper bound is promised then. The 17s also excludes a DLQ produce that was
   sent and never answered: on the batch paths that wait is bounded — one timer ends it with an error 10s after the produce's 30s deadline at the latest, a shutdown included — and the shutdown then returns nil with the record unsettled, to be redelivered, provided the rest of the cleanup succeeds (see Not promised); where the consumer streams without `Config.HoldDLQ` it waits until the DLQ answers, franz-go fails the record or the drain abandons it (guarantee 18). With `Config.HoldDLQ`, a dead letter held at the cancel ends with its era like any held record: `Run` returns nil if the shutdown succeeds, with nothing committed past it. Proof (kfake only): `TestDLQHoldStopWhileHeld`.
   Proof: `TestShutdownDrains`, `TestShutdownDrainsWithDLQ`,
   `TestNoRecordHandledAfterCancel`, `TestRetryBackoffStopsOnShutdown`,
   `TestRun_BrokerBlackholeBoundedShutdown`, `TestRunLeavesGroupOnShutdown`,
   `TestShutdownDuringDLQProduce`, `TestShutdownWaitsForUnansweredJoin` (kfake
   only). Where the consumer streams, guarantee 18 replaces the time bound and the
   commit rules of this one; the cancel rules and the join and sync exclusion
   stand.
7. **DLQ record.** Same key, value and headers as the source, plus
   `offsetkeeper.source.topic`, `offsetkeeper.source.partition`,
   `offsetkeeper.source.offset`, `offsetkeeper.error` (capped at 4 KiB) and
   `offsetkeeper.attempts`. Mutating topic or offset in the handler does not
   alter these headers. The DLQ write is confirmed before the source offset is
   committed, and a replayed record is processed once more. On replay, records
   are produced to their original source topic with the partition chosen by the
   broker partitioner, and all headers prefixed with `offsetkeeper.` are
   reserved and stripped before replaying, with one exception: in a dead letter
   of a dead letter, each complete earlier set (the five headers in a row, as
   the dead-letter write appends them) survives, so the record's next replay
   still finds its route. Replay is subject to topic retention
   (expired records cannot be replayed) and consumer group offset expiry (an
   expired `offsetkeeper-replay.<topic>` group offset may duplicate a retained
   queue). `offsetkeeper dlq replay`
   without `-partition`/`-offset` (the CLI only; `ReplayAll` reports nothing),
   unless it refuses the run (below),
   warns on stderr for each partition whose saved replay checkpoint is below
   the retained log start, naming the topic, the partition, the checkpoint,
   the log start and the number of offsets below it, before it replays
   anything; the replay starts no earlier than the log start. While the run
   is in progress it warns again, naming the next offset instead of the
   checkpoint, before a record that follows a gap the log start has passed;
   compaction and transaction-marker gaps at or above the log start warn
   nothing. Retention and `DeleteRecords` are examples of causes, not
   verified ones, and the exit code is unchanged. A first replay (no
   checkpoint) and a checkpoint at the log start warn nothing before the
   run. The start-of-run line repeats on each run while the saved checkpoint stays below the log start; each run judges the checkpoint and log start it finds. The count can include records replayed singly and transaction
   markers. If everything left above a deletion made mid-run is gone, a bulk
   replay ends with the warning for that partition: after a brief wait without
   a record it reads the log start and finishes a partition whose start has
   reached the end of its range, naming the next offset and the offsets below
   it, and exits 0; `dlq list`, `-dry-run` and a single replay keep waiting
   until cancelled. In a bulk replay a finished partition leaves the consumer, so records that
   keep arriving on it cannot keep the run from noticing the deleted tail, and
   a log-start lookup that fails or times out for a partition ends nothing for it: the next idle wait
   asks again. A bulk replay also stops with an error when the reply one
   record's checkpoint commit finally returns carries conflicting results for
   its partition — an error and a success in either order; a coordinator
   migration the client retries internally never reaches the replay, and only
   the reply that ends the retries is judged: the record is published before
   the replay stops, and whether the next run repeats it depends on the offset
   the broker saved. Before it publishes or commits anything, a bulk replay
   refuses with an error if any partition's saved checkpoint is past the log end,
   or its range is inconsistent: the two anomalies `-dry-run` reports. A
   checkpoint at the log end is caught up and is not refused. The destination is
   the topic the record's `offsetkeeper.source.topic` header names; replay checks
   that name against nothing, so whoever can write to the DLQ topic chooses where
   the replay's credentials write. `-allow-topic topic` (repeatable,
   comma-separated) restricts that choice: a record whose route names a topic
   outside the list stops the replay with an error before it is published, on
   the bulk and the single-record path, and even with `-skip-missing-route`;
   without the flag the behaviour is unchanged. `-skip-missing-route` (bulk
   only) makes a bulk replay pass a record with no `offsetkeeper.source.topic`
   header instead of stopping at the first: it reports the record on stderr,
   moves the checkpoint past it and goes on, and the run exits 1 when it
   skipped any; without the flag the replay stops at the first such record and
   the checkpoint stays before it. Skipped records neither count towards
   `-limit` nor wait for `-rate`. Only an absent header is skipped. An empty one
   is a broken route, and the last header of a record counts even after a good
   one: the replay stops there with or without the flag, and the checkpoint stays
   before it.
   Proof:
   `TestReplayAllRefusesImpossibleCheckpoint`, `TestCheckReplayRanges`,
   `TestReplayRetentionWarning`, `TestReplayMidRunWarning`,
   `TestReplayMarkerGapNoWarn`, `TestReplayEmptiedPartitionWarns`,
   `TestReplayLimitWarning`, `TestReplayTrimmedNoCheckpointNoWarn`,
   `TestReplayCheckpointAtLogStartNoWarn`, `TestReplayAllDeletedMidRunEnds`,
   `TestReplayEndsWhileOtherPartitionWritten`,
   `TestReplayStaggeredDeletionWhileFinishedPartitionWritten`,
   `TestReplayEndsWhileOtherLookupFails`, `TestReplaySurvivesListOffsetsFault`,
   `TestReplayPartialDeletionReplaysRest`,
   `TestListDryRunSingleReplayKeepWaiting`,
   `TestReplayAllConflictingCheckpointReply`,
   `TestReplayAllSkipMissingRoute`, `TestReplayAllSkipIsNotPaced`,
   `TestReplayAllEmptyRouteStops`, `TestReplayAllAllowTopics`, `TestEdgeRecordShapes_ReservedHeaders`,
   `TestReplayChainedDLQStripsOnlyLastSet`, `TestStripReservedLastSet`,
   `TestSkipMissingRouteFlag`, `TestAllowTopicFlag`.
   `ReplayOne` is independent of `ReplayAll`'s tracking (group
   `offsetkeeper-replay.<topic>`): it does not move that group's offset, so a
   later `ReplayAll` replays the same record again if it is still uncheckpointed
   and retained. If a DLQ topic contains an invisible terminal marker (e.g. from
   transactional writers), list or replay waits for a visible record or
   cancellation (Ctrl-C).

   `offsetkeeper dlq replay -limit N` stops a bulk replay after N records the
   broker acked and the replay checkpoint recorded, printing that more records
   may remain; the next replay resumes each partition at its saved checkpoint,
   which is the offset after the last record replayed, or at the log start if that
   is later. `-rate N` spaces the start of the run's record publishes to
   at most N per second (the client's own retries of a record are not paced): the first record publishes at once, each later one
   waits on a timer that ends with the run's context, the wait runs from
   just before the previous publish, and pacing adds no final delay; a
   publish or commit slower than the interval still delays the next record,
   so round trips can lower the real rate below N. Neither flag moves the
   checkpoint past a record it did not publish, while the DLQ retains it; only
   `-skip-missing-route` does, past each record it skips and without waiting for
   the rate. The one record in flight when a cancel lands can be replayed again
   (at-least-once). A run that fails after replay has started, or is
   cancelled, with either flag set leads its stderr line with how many
   records it had replayed, including when writing the summary returns an
   error (a closed pipe ends the process first); a failed initial connection
   replays nothing and prints no count; without them the error line carries no
   count. Proof:
   `TestPaceLimitResume`, `TestPaceLimitAboveQueue`, `TestPaceRateSpacing`,
   `TestPaceRateCancelDuringWait`, `TestPaceSlowCommit`, `TestPaceFailCounts`,
   `TestPaceFlagRejections`, `TestPaceSummaryWriteFailureCounts`.

   `offsetkeeper dlq replay -dry-run` previews that bulk replay without
   changing anything: it sends no Produce, OffsetCommit, CreateTopics, group
   membership or telemetry request, and every Metadata request uses v4 or above with
   auto-creation disabled, so the preview neither creates a missing topic nor
   joins the replay group. The preview shares its range selection with `ReplayAll` (effective start is
   `max(start, saved)`) and is advisory, not a reservation: it prints each
   partition's start, saved, end and effective range with a status (`resume`,
   `first-or-expired-or-unavailable`, `retention-past-checkpoint`, `past-end`,
   `inconsistent`), then the candidate records of each effective range (a
   live replay publishes none of them if any partition is `past-end` or
   `inconsistent`) with their decoded route — `source=partition/offset`, or `?` when a coordinate is not
   valid — never payloads, keys or raw broker errors. A 30-second
   deadline and a row cap bound the scan: the cap is 10,000 rows by default,
   adjustable with `-max-rows N` (positive, `-dry-run` only; `-max-rows`
   without `-dry-run` is a usage error, exit 2 before any connection).
   Reaching the cap is always incomplete, even when the cap equals the record
   count: the preview cannot tell whether records remain, so previewing N
   records clean needs `-max-rows` greater than N. The deadline covers
   connection and scan together and every Fetch request is capped at 1 MiB, so
   a byte-heavy DLQ takes proportionally more fetch requests: a slow or
   high-latency broker can push a large scan past the deadline, which exits 1
   labelled incomplete rather than wrong. On Redpanda v26.2.7, one broker on
   localhost (Go 1.27.4, linux/arm64, one partition, 100,000 records, `-max-rows
   100001`), a preview completed in 0.18 s at ~250 B per record and 0.56 s at
   ~8.4 KiB per record; those numbers do not transfer to a slower or remote
   broker. A cap, deadline, cancellation,
   past-end checkpoint, inconsistent observation, missing route or any other
   anomaly exits 1 and is labelled incomplete; a runtime failure also exits 1,
   and may print only on stderr; a completed scan with no anomaly exits 0; a
   usage error exits 2. Of the range
   statuses, only `past-end` and `inconsistent` are anomalies:
   `resume`, `first-or-expired-or-unavailable` and `retention-past-checkpoint`
   are informational; a record row with a malformed coordinate is also an
   anomaly and exits 1. Only a checkpoint past End is
   past-end: one at End is caught up, and a fully replayed DLQ previews clean
   and exits 0. A partition for which no checkpoint was reported prints one
   line, only for a nonempty offset range, saying a bulk replay starts at the
   retained start and may republish all retained visible records. The flag
   accepts only the bare `-dry-run` or
   `-dry-run=true`, once, and rejects `-partition`/`-offset` with it before any
   connection. A `-dry-run` that the flag package would consume, in `dlq replay`
   or `dlq list`, as another flag's value (an exact `-dry-run`/`--dry-run`, or a `-dry-run=`/`--dry-run=`
   prefix) is a usage error: exit 2 before any connection, with a fixed message
   that echoes no value, instead of a live replay; `-topic=-dry-run` still
   names a topic literally. A swallowed `-max-rows` is refused the same way:
   exit 2 before any connection, instead of a live replay; `-topic=-max-rows`
   still names a topic literally, and a repeated genuine `-max-rows` still
   parses. When the consumed value also fails to parse (for
   example `-max-rows -dry-run`), the reworded flag error `invalid value for
   -<flag>` answers first: still a fixed message that echoes nothing, still
   exit 2 before any connection. The `dlq list` refusal is its own message pointing
   at `dlq replay -dry-run`: list has no `-dry-run` flag, so replay's advice to
   pass it on its own does not apply. Exit 1 means incomplete or failed; a failure may
   print only on stderr.

   Proof: `TestDLQWriteConfirmedBeforeSourceCommit`,
   `TestReplayedRecordIsProcessedOnceMore`, `TestDLQNamesOriginalSource`,
   `TestDLQErrorHeaderCapped`, `TestDLQDuplicatedWhenCommitIsLost` (kfake only).
   Preview proof: `TestPreviewRanges`, `TestPreviewDecodeAgreement`,
   `TestPreviewUncertainty`, `TestPreviewIncomplete`, `TestPreviewFrozenParity`,
   `TestPreviewFlagsAndWire`, `TestPreviewMetadataFloor`,
   `TestPreviewMultiBrokerFetchStall`, `TestPreviewSwallowedDryRun`,
   `TestPreviewSwallowedMaxRows`, `TestPreviewUnsetCheckpointWarns`.
   A stop between the DLQ ack and the source commit writes the dead letter again
   on redelivery. A transient produce failure is retried with a fresh record
   within the 30s deadline, so a produce the broker acked but whose ack never
   reached `Run` can be written twice: the DLQ can hold the same record twice.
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
   Where the consumer streams, this also holds across ownership eras on one member:
   after a revoke or a loss, records of a reassigned partition start only when
   the earlier handlers and dead-letter produces have returned, or
   `DrainTimeout` has passed since that loss; past it they are abandoned and may
   overlap. It does not hold across members while two own the partition. Proof:
   `TestNewEraWaitsForOldEra`, `TestRevokeOfWaitingEraKeepsChain`,
   `TestLostOfWaitingEraKeepsChain`, `TestLostAssignLostAssignOneStuck`,
   `TestRevokeHandoffLateResult`, `TestLostOwnershipHandoff`.
10. **Concurrency bound.** At most `MaxConcurrency` Handler calls
    run at once in the whole `Run`, with either ordering. Only the Handler call
    holds a slot: a record waiting out a retry backoff, the failure log lines
    and a DLQ produce hold none; a held record's backoff wait holds none either.
    Where the consumer streams, a retrying record
    also holds its lane, so its own partition waits for the retry while other
    partitions go on. A held record gives up its slot wait when its era ends,
    with or without a semaphore. A resumed held try takes one of
    max(1, `MaxConcurrency`/4) probe tokens before its handler slot, so held
    keys with slow probes leave about three quarters of the slots to healthy
    keys from four slots up (two thirds at three, half at two, none at one);
    first tries take no token and can still fill every slot. The cap covers
    live eras only: a probe frees its token when its era ends even though its
    handler slot stays held, so an abandoned handler that ignores the cancel
    can overlap a new probe. The token wait ends with the era too, and with no
    cap there is no token bound. A recovered key can wait behind the slow
    probes of others, up to about (held keys ahead / tokens) × one probe:
    100 held keys with 10s timeouts and one token is about 17 minutes.
    `Run` logs one `Warn`
    when a poll spans more partitions than `MaxConcurrency`.
    Proof: `TestMaxConcurrencyBound`, `TestDLQHoldsNoSlotAndWaitsForAck`,
    `TestBackoffDoesNotHoldSlot`, `TestSlotNotHeldWhileLogging`,
    `TestSemaphoreForBothOrderings`, `TestStreamSlotBound`, `TestBatchSlotBound`,
    `TestMaxConcurrencyWarn`, `TestNoSlotAfterCancel`,
    `TestStreamRetryBlocksOwnPartitionOnly`,
    `TestHeldRecordEndsWithItsEra`, `TestHeldTryWithoutSlotEndsWithEra`
    (internal); the probe tokens (internal): `TestHeldProbeCap`,
    `TestHeldProbesDoNotStarveHealthyKeys`, `TestHeldProbeMaxConcurrencyOne`,
    `TestHeldProbeWaitEndsOnRevoke`, `TestHeldProbeWaitEndsOnShutdown`,
    `TestAbandonedHeldProbeFreesToken`, `TestHeldProbeTokenFreedOnSlotWaitEnd`,
    `TestHeldProbeTokenFreedBeforeOutageLog`,
    `TestHeldProbeTokenFreedBeforeErrorInspection`,
    `TestHeldProbeTokenWaitReadsUnavailable`,
    `TestHeldProbeWaitEndsWithStubbornHolder`.
    Where the consumer streams, an abandoned handler keeps its slot until
    it returns. Proof: `TestAbandonedHandlerKeepsSlot`,
    `TestStreamingMaxConcurrencyWarn` (internal).
11. **Failure isolation.** With `ByKey`, a key that is retrying, held against
    an outage or dead-lettering blocks only its own lane. The commit never passes
    its unsettled record, and
    its lane continues after the DLQ ack. Other keys of the partition go on while
    its window has room and its byte bound has not paused the fetch (guarantee 15) and a handler slot is free (guarantee 10):
    a stalled key holds its window entries and, with a window or `MaxConcurrency`
    of one, can keep another key from starting. With `ByKey` each held key probes
    behind its share of max(1, `MaxConcurrency`/4) probe tokens, and its waits
    are randomized in [d/2, d] of the doubling, so many held keys neither take
    every slot nor probe in lockstep — first tries take no token, and at
    `MaxConcurrency` 1 the cap gains nothing; a handler whose outage timeout is
    slow still holds its slot while probing, so handlers need short timeouts,
    and a recovered key can wait behind the slow probes of others, up to about
    (held keys ahead / tokens) × one probe. The held-try
    "handler reports an outage" line goes at most once per 10s per partition
    ownership, counting the tries it suppressed; a record wrongly
    marked unavailable blocks its lane until someone sees `RetryEvent.Unavailable`
    or the lag.
    Proof: `TestFailingKeyIsolated`, `TestKeyedDLQConfirmedBeforeCommit`,
    `TestUnavailableHolds`, and the bounded, jittered probes (internal):
    `TestHeldProbeCap`, `TestHeldOutageLogRate`, `TestProbeLogRate`,
    `TestHeldWaitJitter`, `TestHeldWaitVariesAcrossRuns`,
    `TestProbeLogBesideDeadLetterHold`.
12. **Prefix commit.** The commit is offset plus one of the last
    record of the contiguous settled prefix of the records received, per
    partition, with either ordering; offset gaps (compaction, transaction
    markers) do not matter.
    Records settled beyond a gap are handled again after a crash or restart.
    Proof: `TestKeyCommitContiguousPrefix`, `TestCrashRedeliversBeyondPrefix`,
    `TestPrefixSkipsOffsetGaps` (internal). Where the consumer streams, the records
    received are those of the current ownership of the partition. The pin is the
    one commit that is not a settled prefix, apart from the commit that crosses a
    gap under a reset that can skip (guarantee 1): under a latest-offset start
    policy, the offset of the first record received for a partition with no
    checkpoint, or with one below it, is committed before any handler runs,
    settling no record (guarantee 1). Proof: `TestPinGatesDispatch`,
    `TestPinBatch`, `TestGapRedelivers` (kfake only).
13. **Errors.** A record that cannot be settled (no `DLQTopic`, DLQ
    produce failed, `runtime.Goexit`) stops `Run`: with `ByKey` or where the
    consumer streams the other lanes are cancelled, and every partition's
    settled prefix is committed first, best effort under the ownership and
    deadline rules of guarantee 18 — a final commit the broker refuses because
    ownership moved is logged and its records may be handled again or skipped
    (Not promised), and a handler
    still running when `DrainTimeout` ends is abandoned and its record
    redelivered — then `Run` returns the error naming topic, partition and
    offset. On the batch paths the current batch finishes first and the
    settled prefixes are committed.
    Proof: `TestKeyFailureNoDLQStopsRun`, `TestKeyGoexitStopsRun`. With
    `Config.HoldDLQ` a dead letter the DLQ does not acknowledge does not stop
    `Run` where the consumer streams: it is held while the record stays
    unsettled (guarantee 3); a fatal code still stops `Run` at once. Proof
    (kfake only): `TestDLQHoldRefusedThenHeals`, `TestDLQHoldFatalStopsRun`.
    Where the consumer
    streams, the stop drains as in guarantee 18. Partition loss cancels the produce context of its dead letter: the record stays unsettled, the dead letter may still land, and a cancellation franz-go acts on fails the dead letters buffered behind it too;
    those are retried within their remaining deadlines and can
    still fail like any dead letter; the neighbour's cancellation alone does not
    stop `Run`. Proof: `TestLostPartitionDeadLetterKeepsOthers` (kfake only). A
    failure reported after its
    handler was abandoned or its partition lost is logged and does not stop
    `Run`; the record is redelivered. Proof: `TestStreamingDLQFailureDrains`,
    `TestStreamingGoexitDrains`, `TestGoexitAfterAbandonDoesNotStopRun`,
    `TestLateHandlerErrorLogged`, `TestLateSuccessNotLogged`,
    `TestLateDLQErrorLogged` (kfake only),
    `TestFatalOutcomeStartsNoSuccessor` (internal).
14. **Hooks.** Each hook in `Config.Hooks` may be nil and fires once per event.
    A hook that panics is recovered and logged at `Error`; `Run` carries on. A
    hook must return normally: `runtime.Goexit` stops `Run` as in a handler (from
    `OnCommit` on the batch paths the goroutine that called `Run` exits). No hook
    starts after `Run` returns. `Run` releases the locks that handling and
    committing a record take before it calls a hook. Where the consumer
    streams, one barrier stays: a revoke and a shutdown take turns, a revoke's
    `OnCommit` and
    `OnDrain` and a shutdown's `OnCommit` run inside that turn, and franz-go lets
    no poll return and does not rejoin until the revoke callback returns. A hook
    must not wait for the `Run` that fired it, nor close, or leave the group
    with, a client of that `Run` that your code captured (for example through a
    `kgo` hook): either can deadlock. `OnSettled` runs on lane goroutines
    and fires only for a settlement `Run` accepted. `OnRetry` fires only when
    another attempt is scheduled, never for a `Permanent` error and not once the
    cancel is seen. `OnCommit` fires once per partition per commit attempt, after
    the commit returns or its local wait expires, never for zero records; check
    `Err` before reading its numbers as committed. A pin settles no record and
    fires no `OnCommit` (guarantee 1). On the batch paths it runs on
    `Run`'s goroutine. Where the consumer streams, the committing goroutine waits for
    it, and a late reply fires nothing; `OnWindowFull` fires once each time a
    partition's fetch is paused; `OnDrain` fires once per topic for each revoke,
    loss or shutdown that takes partitions of it, with the reason
    (`DrainReasonRevoked`, `DrainReasonLost` or `DrainReasonShutdown`), the
    partitions and the drained, cancelled and stuck counts; a partition lost
    while a revoke or a shutdown drains it, before its final commit is sent, is
    reported once, as lost; a loss after that leaves the revoke's or shutdown's
    reason. A record settled while draining and then lost is in neither `Drained`
    nor `Cancelled`, but is redelivered. Where the consumer streams,
    `runtime.Goexit` in any hook stops `Run` with an error, except in a hook run
    for an abandoned handler, which is only logged. A slow hook delays the
    goroutine that waits for it; where the consumer streams, a slow background
    `OnCommit` delays the next background commit, and with it the first handler
    of a partition whose pin is not yet confirmed.
    It must not block. Time spent in hooks is outside the
    time bounds of guarantees 16 and 18, which assume hooks return promptly: a
    slow hook of a revoke can also leave a shutdown no time for its final commit.
    `OnWindowFull` and `OnDrain` never fire on the
    batch paths. `OnPollError` fires on every path, on a goroutine of its own that
    the polling one waits for, once per `offsetkeeper: fetch error` line and after
    it: before the poll's records are handled on the batch paths, once they are
    admitted where the consumer streams. `Topic` is empty for an error of the client or its group,
    and `Partition` is -1 for that and for an error of a whole topic. A log reset
    that stops `Run` (guarantee 19) and the error of a poll a cancel ended fire
    none. An event does not say whether franz-go will recover.
    Proof: `TestHooksSettledRetryCommit`, `TestHookPanicDoesNotStopRun`,
    `TestNoHookAfterRun`, `TestSafeHookSkipsAfterClosed` (internal),
    `TestNoRetryEventWithoutRetry` (internal), `TestCommitEventMetrics`
    (internal), `TestSettleEventDurations` (internal), `TestCommitHookReportsError`
    (kfake only), `TestStreamingHookLifecycle`, `TestWindowFullHookOncePerPause`,
    `TestPinBatch`, `TestPinOnCommit` (kfake only),
    `TestDrainHookReasons`, `TestSlowCommitHookDoesNotDelayRevoke`,
    `TestRevokeHookGoexitReleasesPollGate`,
    `TestLostWithoutReassignmentReportsDrain`, `TestLossReachesTakenEras`,
    `TestOnPollError` (kfake only), `TestOnPollErrorOfTheClient`,
    `TestNoticeLoggedOnce`, `TestCancelledPollNotAdmitted`.

### Streaming

`Ordering: ByKey` streams, and `Ordering: ByPartition` streams only when
`Config.PartitionWindow` is set (0 keeps the batch path, with no handler cap and
`Config.MaxConcurrency` and `Config.DrainTimeout` rejected), when the
client uses the classic group protocol, every
balancer is cooperative (the default), `ClientOpts` sets none of
`OnPartitionsAssigned`, `OnPartitionsRevoked` and `OnPartitionsLost`, and its
options were not replayed from another `Run`'s client. Otherwise (an eager
balancer, `kgo.ServerSideBalancer`, a callback of yours) the consumer keeps the
batch behaviour of guarantees 4 to 6, `Run` logs why once, and guarantees 15 to
18 do not apply. `Run` never replaces your callbacks. Where the consumer
streams, what an outage does not stop is a transient failure of a revoke's final
commit, logged and left to the next owner (guarantee 16), a background commit
that fails transiently, retried (guarantee 17), and fetch outages; a transiently failing DLQ
produce is retried within its 30s deadline, which can write a dead letter twice
(guarantees 3 and 7). A pending dead letter is not covered: on the batch paths the wait ends per dead letter with an error when one is still unanswered 10s after that dead letter's 30s deadline, a failing sibling lane or a shutdown included (guarantee 3), and where the consumer streams a `Run` without `HoldDLQ` waits until the DLQ answers, franz-go fails the record or the drain abandons it — unless `Config.HoldDLQ` is set, where the consumer streams it is held instead (guarantee 3). Proof (kfake only): `TestDLQHoldRefusedThenHeals`, `TestHoldDLQRejected`. A committed streaming Run that loses its group session runs up to `PartitionWindow` records per partition again, with an intact checkpoint and a retained log. `Run` still stops on a dead letter franz-go fails after the 30s deadline (guarantee 3), on your `kgo.RecordRetries` and `kgo.RecordDeliveryTimeout`
limits on a DLQ produce (`ErrRecordRetries` and `ErrRecordTimeout` are not
retried, Not promised), on a first-read EOF franz-go does not retry — from a client where no broker ever answered, usually a TLS or SASL misconfiguration, or once a broker's immediate EOFs last more than a minute; franz-go retries it itself once any broker of this client has answered and for at most a minute per broker, and `kgo.AlwaysRetryEOF` retries it always — and when a commit meets a dial the system forbids or, before the first confirmed commit, a broker name that does not resolve (guarantee 17). The 30s deadline cancels the produce context, and franz-go can continue retrying while it cannot safely fail the record, for example while the broker cannot be reached or resolved: a streaming `Run` without `HoldDLQ` can then wait well past 30s with the record unsettled, without stopping (Not promised); the batch paths end the wait with an error 10s after the deadline at the latest, whatever ended the produce first (guarantee 3). The batch fallback still stops on a commit failure.
In that batch fallback, if you
set no `OnPartitionsAssigned`, newly assigned partitions wait for the current
batch. A custom balancer is trusted to report whether it is cooperative.
A `kgo.MaxVersions` that caps `OffsetCommit` below v1 is no fallback: `Run`
returns an error (guarantee 20).
Proof: `TestStreamingEligibility`, `TestIneligibleKeepsBatch`,
`TestBudgetErrorPollsNothing`, `TestAssignmentBeforeFirstPoll`,
`TestBetaContextKeyStillHonoured`, `TestCallerPartitionCallbacksKeepBatch`,
`TestSelectionKeepsSASLOpen`, `TestFallbackAssignWaitsForBatch`. The tests of
guarantees 15 to 18 that inject broker faults run on kfake only.

Where the consumer streams, `Config.Progress` optionally reports what blocks
each owned partition's commit; the full contract, including its proof tests,
is guarantee 21.

15. **Window.** At most `PartitionWindow` records of a partition (1000 by
    default with `ByKey`; a streaming `ByPartition` takes the window you set)
    are queued, running or settled and not yet confirmed committed. A
    streaming `ByPartition` partition holding 4 MiB of keys and values is
    paused too; `Config.PartitionWindowBytes` replaces that bound for both
    orderings (0 leaves it: streaming `ByPartition` 4 MiB, `ByKey` not bounded
    by bytes): the bound pauses the fetch once this much is held, one poll can
    overshoot it and one huge record too; a `ByKey` partition without it is paused by its window alone,
    so its window counts records, not bytes. A full
    partition's fetch is paused; it resumes once the records held beyond the
    window have entered it, at most half of it is in use and, where a byte bound
    applies, at most half of that bound is held, whichever of the two paused it. A resumed
    partition is fetched only after the broker answers the fetch in flight,
    which with idle partitions beside it lasts up to `kgo.FetchMaxWait`:
    offsetkeeper bounds that wait at 500ms, the Java client's
    default, in every Run, the batch path included, and a `ClientOpts` value wins. Beyond the window
    `Run` holds at most one poll (500 records) per paused partition; franz-go's
    own fetch buffers are separate. franz-go drops a paused partition's buffered
    fetch and fetches it again after the resume, which costs memory and fetch
    traffic. After a crash, at most `PartitionWindow`
    previously started records per partition are handled again; guarantee 17
    names the exception. When a partition is revoked or lost, its queued, held
    and settled records are released (for a revoke, before it waits for the reply
    to its final commit); up to `PartitionWindow` unfinished
    handlers or dead-letter produces per such loss remain until they return.
    `Run` stops waiting for them after `DrainTimeout` and logs their number at
    `Error`. The record bounds do not bound bytes: franz-go decodes a fetch batch
    into one block, so a single retained record keeps its whole batch in memory,
    and the byte bound counts keys and values, not those blocks: a single
    huge record can still exceed it, and is still handled: the bound pauses the
    fetch, it never strands a record.
    Proof: `TestWindowBound`, `TestWindowResumesAfterCommit`, `TestFetchMaxWaitDefault`,
    `TestStreamByteBoundPauses`, `TestStreamBytesDoNotPauseKey`,
    `TestWindowBytesHoldsAndResumes`, `TestWindowBytesOneHugeRecord`,
    `TestWindowBytesZeroUnchanged`,
    `TestResumeAfterRevokeWhilePaused`, `TestHeldBoundManyPartitions`,
    `TestDeadEraDropsQueued`, `TestRepeatedLossStuckDLQRetention`,
    `TestCrashRedeliversBeyondPrefix`, `TestCrashReplayWithinWindow`,
    `TestFinalCommitReleasesRecordsBeforeReply` (kfake only).

16. **Revoke.** A revoke stops starting records of the revoked partitions, waits
    up to `DrainTimeout` (default `RebalanceTimeout` minus 20s, at least 1s),
    cancels handler contexts shortly before that bound, abandons what is left,
    and commits the settled prefix if the member is unchanged. A record already
    started keeps its retries until the cancel. A record held against an outage
    ends at once with the era instead, in its backoff wait, its probe-token wait
    or its slot wait,
    with or without a semaphore: it is not counted, retried or dead-lettered, and
    a resumed held try runs on a context cancelled with the era, so a
    cooperative handler stops too. A held try that succeeds during the revoke can still settle while the era accepts results; the final commit includes it only if it is in the contiguous settled prefix. A dead letter held by `Config.HoldDLQ` ends with the era too: an ack already there still settles it, otherwise the record stays unsettled and a late ack of its produce commits nothing for the era that ended. Proof (kfake only): `TestDLQHoldRevokeWhileHeld`, `TestDLQHoldRevokeInFlight`.
    It returns within `DrainTimeout`
    plus 20s. No partition is polled meanwhile. A revoke commit the broker
    refuses because ownership moved is logged. A failure of it that an outage
    caused — a retriable code, no answer by the deadline, or a dropped
    connection — is logged at `Warn` and does not stop `Run`: the revoked
    partitions' records are left to the next owner — at most `PartitionWindow`
    per partition run again, though a next owner that starts at the log end with
    nothing committed skips them (Not promised) — and the partitions the member
    keeps carry on — unless the revoke's final commit timed out locally: it
    still holds the commit gate until the parked request returns, so the kept
    partitions cannot commit meanwhile, and a full window stops their fetching.
    Any other failure stops `Run` with a `commit:` error; each cause of a
    multi-partition failure is judged on its own, so one fatal code stops `Run`
    even when a neighbour's is transient. A closing `Run` returns every final
    commit failure after its first processing error, except a refusal because
    ownership moved, which is only logged. A lost partition
    (`OnPartitionsLost`, or a
    changed member id) is not committed, no record of it starts after the loss,
    and its late results are ignored, also when a revoke or a shutdown is already
    draining it, before its final commit is sent. If the derived `DrainTimeout` plus 10s
    reaches `RebalanceTimeout`, `Run` logs a `Warn`: the group may evict the
    member first.
    Proof: `TestEmptyRevokeIsNoop`, `TestRevokeDrainsLanes`,
    `TestRevokeCommitsPrefix`, `TestRevokeCancelsBeforeAbandon`,
    `TestRevokeAbandonsStuck`, `TestRevokedChildDoesNotHandle`,
    `TestRevokeDrainKeepsRetrying`, `TestRevokeDrainBlocksPoll`,
    `TestChangedMemberRevokeCleansPart`, `TestUnknownMemberOwnedCallsLost`,
    `TestLossStopsLaneWhileCommitHeld`, `TestDrainTimeoutDerived`,
    `TestRevokeCommitErrorStopsRun`, `TestRevokeCommitOutageKeepsRun`,
    `TestRevokeCommitMixedStopsRun`, `TestRevokeCommitOutageWhileClosing`,
    `TestHeldRecordEndsWithItsEra`, `TestHeldTryContextEndsWithEra`,
    `TestHeldTrySuccessSettlesIfOwned`, `TestFirstCallKeepsEraContext`,
    `TestHeldWaitWithoutSlotEndsOnRevoke`,
    `TestLossReachesTakenEras`,
    `TestTakenReleasedAfterHandoff`,
    `TestBrokerLossDuringShutdown` (kfake only).

17. **Ownership and commits.** Every commit carries a member id and generation,
    never an empty member, and the broker rejects it once either is stale. A
    background commit carries the pair under which its prefix was read; a final
    commit of a revoke or a shutdown checks the member id only and carries the
    member's current generation, which a join in flight may have moved after the
    prefix was read. The broker does not check partition ownership itself: `Run`
    sends only for partitions it still owns under a
    generation whose revocations it has processed. Commits are sent while records
    are being handled; background commits start at most every 100ms (client
    retries inside one commit are not spaced by this), except that a commit goes
    out at once when half a partition's window has settled, or, for a partition
    bounded by bytes (a streaming `ByPartition` at 4 MiB, either ordering with
    `Config.PartitionWindowBytes`), half its byte bound settled at the head, so
    a full window is freed as soon as its settled half is, not one 100ms floor
    later. A pin (guarantee 1) that a partition's handlers wait for goes out at
    once too: at the first record of an ownership, or at the first record after
    a gap when nothing received before it is uncommitted. One
    background commit may be two concurrent requests, one for topics with an id
    and one for topics without. A commit is bounded at 10s; one that times out may or may not have
    been applied and advances nothing in `Run`.
    A background commit is retried when it fails because of membership, a
    rebalance, a timeout, a retriable broker error, a refused or timed out
    connection or one that dropped, or when the response omits a partition
    (logged once per topic). Any other error (for example authorization, or a
    protocol or configuration error) stops `Run`. As franz-go treats them, that
    includes an EOF on a connection's first read from a client where no broker
    ever answered — often a TLS or SASL misconfiguration; `kgo.AlwaysRetryEOF`
    in `ClientOpts` retries it in every case. franz-go retries a first-read EOF
    itself once any broker of this client has answered and for at most a minute
    per broker from that broker's first immediate EOF, usually a broker that died
    mid-connection (a listener with wrong TLS or SASL settings looks the same, so
    check the listeners if it persists), so it does not stop `Run` whether or not this `Run` has
    confirmed a commit, and the records stay uncommitted meanwhile. A broker
    name that does not resolve stops `Run` only before the first confirmed
    commit, the rule a first-read EOF has: once a commit worked, the resolver
    failing is an outage, so the commit is retried like the other transient
    connection errors. A dial the system forbids (permission denied) and a fatal
    code the broker reports still stop `Run` either way.
    A pin (guarantee 1) commits like any other: it carries the member id and
    generation, a refused or unanswered one is retried by the commit loop while
    its partition's handlers stay gated, a fatal code stops `Run`, and a reply
    for an old era dispatches nothing. This retry and gating are streaming; on
    the batch paths a pin that fails stops `Run` before any handler of that poll
    (guarantee 4). Proof: `TestPinRefusedIsRetried`,
    `TestPinPendingShutdown`, `TestPinPendingRevoke`,
    `TestPinOldEraLateReplyOpensNoGate` (internal).
    No new background commit is sent while an earlier request is still
    outstanding; the final commit of a revoke or shutdown does not wait for it.
    Exception to ordering: any attempt that was sent and not answered, including
    one the client retried inside a commit that then succeeded, may reach the
    broker after a newer commit of the same member and generation; the committed
    offset then moves **back**. Records are then handled again, possibly more
    than `PartitionWindow` of them, and a former owner still cannot rewind a new
    one. None is skipped while the log still holds the offset moved back to; if
    retention has passed it, a reset that can skip resumes later (Not promised).
    A fetched topic id that differs from a partition's stops that partition until
    it is assigned again. `UNKNOWN_TOPIC_ID` alone may be transient and stops
    nothing. If fresh metadata shows a different id for a consumed topic, it was
    deleted and recreated: `Run` stops fetching and handling it until restarted
    and starts no new commit for it. A commit sent at negotiated `OffsetCommit`
    v10 carries the old topic id. After the group coordinator has applied the
    recreation, the tested broker rejects that old id; before then it may accept
    the commit, and whether it can move the recreated topic's offset is not
    established. A commit sent by name (v9 or lower negotiated, by the broker or
    your `MaxVersions`, or a topic without an id) can, if it was sent before the
    recreation was confirmed.
    [COMPATIBILITY.md](COMPATIBILITY.md) lists the negotiated version per tested
    broker. If kgo first reports the recreation as a log reset (seen on Redpanda
    with fetch sessions, which fetch the new log at the old offset), guarantee 19
    applies instead: the partition is sealed and `Run` stops with an error.
    Proof: `TestStaleSnapshotCommitFenced`, `TestAckGateSuspendsCommit`,
    `TestLostCommitsNothing`, `TestNoRewindAfterRevoke`,
    `TestCommitSkipsEmptyMember`, `TestCommitTimeoutPopsNothing`,
    `TestNoSecondCommitWhileFirstOutstanding`,
    `TestFinalCommitDuringOutstandingBackground`,
    `TestLateCommitSuccessPopsNothing`, `TestLateBufferedReplyNeverPops`,
    `TestTimelyReplyBlockedByStateLock`, `TestLateOwnCommitReplaysButNeverSkips`,
    `TestRetriedCommitEarlierAttemptLandsLate`,
    `TestPartialCommitResponsePopsOnlyConfirmed`,
    `TestCommitResultMatchedByTopicID`, `TestZeroTopicIDCommitsByName`,
    `TestMixedIdentityCommitsSeparately`, `TestForcedZeroIDTakeover`,
    `TestStreamingStaticMembershipFenced`, `TestCommitErrorRearms`,
    `TestHalfWindowSettledCommitsAtOnce`, `TestHalfByteBoundSettledCommitsAtOnce`,
    `TestPinSkipsCommitFloor` (internal),
    `TestWindowBytesGapDoesNotResignal`, `TestWindowBytesGapDoesNotSpinCommits`,
    `TestCommitFatalErrorStopsRun`, `TestTransientCommitErrors`,
    `TestPermanentDialClassification`, `TestFirstReadEOFClassification`,
    `TestDNSLossAfterCommitKeepsRun`, `TestFirstReadEOFBeforeCommitKeepsRun`,
    `TestFirstReadEOFRetriedAfterProvenCommit`,
    `TestMissingResultWarnsOnce`, `TestCommitDoesNotCrossTopicRecreation`,
    `TestTransientUnknownTopicIDRecovers`, `TestRecreatedTopicStaysStopped`,
    `TestFinalSkipsRecreatedDetachedEra`,
    `TestChangedTopicIDTearsDownOnePartition`,
    `TestConflictingTopicIDsAdmitNeither`, `TestZeroIDAdoptsOnlyOnEmptyLedger`.

18. **Streaming shutdown.** On context cancel, or when a record cannot be
    settled, no new record starts, handler contexts are cancelled, and all
    partitions drain together under one `DrainTimeout`; handlers and dead-letter
    produces still running then are abandoned. A record held against an outage
    ends at once with its era: `Run` does not fail because a record is held; it
    returns nil if shutdown succeeds, with nothing committed past it and no dead letter for it. A dead letter held by `Config.HoldDLQ` ends the same way: the shutdown returns nil with nothing committed past it, the unanswered produce is abandoned and can still land (Not promised). A held dead letter ends at once unless its ack is already in, which still settles it; one still within its first 30s — in flight, not yet held — is waited for on a stop up to `DrainTimeout`, as without `HoldDLQ`. Proof (kfake only): `TestDLQHoldStopWhileHeld`, `TestDLQHoldStopWaitsForLateAck`. No background commit starts after
    the stop, and all final commits share one deadline (`DrainTimeout` plus 20s).
    The settled prefixes are committed and the group is left, best effort: a
    dynamic member sends `LeaveGroup`; a static member (`kgo.InstanceID`) skips it
    and stays until its session expires. `Run` returns
    within `DrainTimeout` plus 25s (two 10s commit waits and the 5s leave), plus
    up to 2s for kgo's close; a join or sync in flight is waited for as in
    guarantee 6, and as there the bound assumes caller code outside handlers
    returns. A final commit refused because ownership moved (illegal
    generation, unknown member, fenced instance, rebalance in progress, or
    membership already gone) is logged only; the records may be handled again
    or skipped (Not promised). Any
    other final commit failure is returned as `commit: …`, joined after the first
    processing error.
    Proof: `TestStreamingPrefixProgress`, `TestShutdownDrainsLanes`,
    `TestShutdownBoundedWithStuckHandler`,
    `TestShutdownBoundedWithStuckDLQ` (kfake only),
    `TestShutdownDuringRevokeNoRewind`, `TestRevokeDuringShutdownWaitsForIt`,
    `TestShutdownDuringRevokeBounded`, `TestShutdownDrainParallelBound`,
    `TestLeaveTimeRevokeIsNoop`, `TestShutdownWaitsDrainingEras`,
    `TestAssignWhileClosingCreatesNoParts`,
    `TestStreamingBlackholeShutdownBound`, `TestShutdownReturnsFinalCommitError`,
    `TestFinalCommitFencingLoggedOnly`, `TestShutdownShortDrainWithActiveCommit`,
    `TestShutdownNeverReportsClientClosed`, `TestNoBackgroundCommitAfterCancel`,
    `TestShutdownWhileHeld`.

19. **Log reset.** When kgo reports that the log was truncated or diverged
    (`*kgo.ErrDataLoss`, the notice), the records at or below its cursor may
    have been replaced, so a commit past them would skip them. A backward reset
    delivered by a poll always stops `Run`, a poll that a cancel ended included:
    `Run` then returns an error, not nil. Backward means `ResetTo` below
    `ConsumedTo` on the batch paths, and `ResetTo` below
    `max(next, ConsumedTo)` where the consumer streams, `next` being one past the
    last record the partition received, held records included. A topic stopped
    as recreated is not covered (guarantee 17).

    Where the consumer streams, a poll is checked as soon as it returns, and the lock
    that check takes is where the ledger is sampled and the cutoff for new
    commits. First, a notice seals its partition if the partition then has
    uncommitted records (whatever `ResetTo`: even `ResetTo == ConsumedTo` can
    leave replaced records below the cursor), or if the reset is backward. A
    notice with nothing uncommitted and a reset to the cursor or beyond is only
    logged. A notice with `ResetTo` below `ConsumedTo` for a partition this
    member no longer owns stops `Run` too: a commit made while it did may sit
    past replaced records. Then any record with an offset below the next one
    expected seals the partition (a
    duplicate, or a reversal within or across polls; an equal offset is the
    ordinary next record and forward gaps are legal). A partition whose topic id
    changed is torn down instead (guarantee 17).

    A sealed partition gets no further background or final commit and that
    poll's records of it are dropped. Its running handlers finish or are
    abandoned as in guarantee 18 and their outcomes are dropped; other
    partitions are committed as usual. A loss of it before its final commit is
    read is reported by `OnDrain` as lost; the read, under the state lock, is
    the cutoff even when it sends no request. On the batch paths nothing of the
    poll is handled or committed.

    `Run`'s error joins the first processing error, if any, with every distinct
    reset failure of the poll: each names its partition and offsets and wraps its
    `*kgo.ErrDataLoss` when there is one (`errors.Is` and `errors.As` reach it),
    and each fatal one is logged once at Error (`offsetkeeper: log reset`). Every
    one of them matches `ErrLogReset`. An error that joins several notices is read
    notice by notice, each for the partition it names. Notices are distinct unless
    the same notice pointer is delivered again. Before you restart `Run`, reconcile
    the group's committed offsets with the log, as guarantee 24 describes: `Run`
    does not truncate its own ledger or move the checkpoint.
    Proof: `TestFetchResetSealsEra`, `TestBackwardResetEmptyLedgerFails`,
    `TestResetBelowReceivedFails`, `TestUnownedBackwardResetFails`,
    `TestOverlapWithNoticeWrapsIt`, `TestFetchCoordinatesMustIncrease`,
    `TestFreshEraWithTopicIDChecksOffsets`,
    `TestOtherTopicIDBelowNextTearsDown`, `TestCancelledPollNotAdmitted`,
    `TestDataLossNothingUncommittedContinues`, `TestResetJoinsEarlierFailure`,
    `TestEveryResetNamed`, `TestForwardNoticeInCancelledPollLogged`,
    `TestNoticeLoggedOnce`, `TestDistinctNoticesBothKept`, `TestAppendDistinct`,
    `TestLossOfResetSealedEraReportsLost`,
    `TestLossAfterFinalCommitOfResetSealedEra`, `TestResetErrBackwardOnly`,
    `TestBatchResetErrNamesEvery`, `TestJoinedNoticesByTheirOwnPartition`, and on
    kfake only:
    `TestFreshEraBackwardResetFails`, `TestFetchResetKeepsOtherPartitions`,
    `TestFetchResetWire`, `TestFetchResetWhileCommitOutstanding`,
    `TestResetNoticeSealsBeforeLogging`, `TestResetInCancelledPoll`,
    `TestBatchResetStopsRun`, `TestBatchResetInCancelledPoll`,
    `TestBatchWarnOnlyNoticeLogged`,
    `TestNoticeAtCursorWithNewRecordContinues`, `TestReplayWithNoticeWrapsIt`,
    `TestCommittedReplayWithNoticeFails`.

20. **Commit version.** Every offset commit is sent at `OffsetCommit` v1 or
    above, which carries the member id and generation, so the broker can refuse
    a former owner's commit. `Run` sets `kgo.MinVersions` with `OffsetCommit` at
    v1 before your `ClientOpts`, and on every path returns an error at start,
    before it handles anything or writes a commit, if the effective
    `kgo.MaxVersions` caps `OffsetCommit` below v1 or omits it, or if your
    `kgo.MinVersions` replaces that minimum without `OffsetCommit` at v1 or above
    (add it; a stricter minimum is kept). A broker that offers `OffsetCommit`
    only at v0 gets no write: the commit fails with a version error that stops
    `Run`, and a streaming commit answered at v0 is not retried. Kafka 4.x
    removed `OffsetCommit` v0 and v1 (KIP-896), so a cap below v1 is rejected,
    not worked around.
    Proof: `TestOffsetCommitV0CapRejected`, `TestOffsetCommitMinVersions` (the
    rows where `Run` starts are kfake only), `TestOffsetCommitBrokerFloor`
    (kfake only), `TestVerdictRejectsV0Response`.

21. **Progress.** Where the consumer streams, `Config.Progress` reports what
    blocks each owned partition's commit. `Progress.Snapshot` returns one
    `PartitionProgress` per currently owned partition, sorted by topic and
    partition, safe to call from any goroutine, including hooks and an error's
    `Unwrap`: it copies state under the Run's lock without holding it across
    user code, takes one clock reading for all ages and never reads the broker,
    so it cannot tell an in-flight commit from an unanswered one. It covers
    only the partitions the Run currently owns: a revoked, lost or draining
    partition leaves the snapshot at once, and the final commits of a revoke or
    a shutdown are not shown, so an empty snapshot does not mean the Run
    finished. A partition whose topic was recreated or changed its topic id
    leaves the snapshot too, although this Run still owns it, until a
    reassignment: `Run` logs a Warn in either case, so alert on that log. The
    two Warn cases differ (guarantee 17): fresh metadata that confirms a
    recreation stops the topic's partitions until Run restarts, and a
    reassignment leaves them paused, idle and Paused; a fetched topic id
    mismatch alone drops and pauses that one partition, and a reassignment
    resumes it, unpaused, and it handles records again.
    `ConfirmedNextOffset` is the next offset this Run
    confirmed for
    the era and `Confirmed` reports it: a fresh era after a reassignment
    reports false and 0, unknown what the broker holds from another member, and
    a lost commit reply can leave it behind; it can also be ahead of the broker:
    under guarantee 17 an old unanswered commit may land later and move the
    offset back, while the field keeps the maximum. A confirmed pin (guarantee 1)
    counts too, at offset 0 included: it reports true and the pinned offset
    although no record has settled. Under a reset that can skip it moves over a
    gap to the next record received (guarantee 1). The first unsettled offset is -1
    when every record of the window is settled: records held beyond the window
    (`OverflowRecords`) may still be waiting, so -1 does not mean the partition
    has nothing left. `FirstUnsettledAge` runs from the blocking
    record's admission, held time included. `idle` means an empty window, not
    caught up: a partition whose fetch is failing reads idle too. `queued` at
    the head of the window can mean an older era of the partition is still
    draining, an unconfirmed pin gating the partition's records, or a slow
    `OnSettled`. `handling` covers waiting for a
    `MaxConcurrency` slot: with every slot held by one partition, the others
    read handling with a growing age although their handlers have not started.
    `stopped` shows only briefly as Run ends: a revoked or lost partition leaves
    the snapshot at once. Later versions may add state values, so a switch on
    the state needs a default.
    A batch `ByPartition` Run (`Config.PartitionWindow` 0) rejects
    `Config.Progress` like `MaxConcurrency`; the batch fallback of a streaming
    Run ignores it, named in the same Warn log as the other ignored settings.
    The batch path holds the claim only
    while its client is created, then releases it, and never fills it: its
    snapshot stays empty, as before the Run, after the Run returned, and for a
    nil receiver or the zero value, which return nil. Use one Progress per
    Run: a batch Run releases its claim after its client is created, and a
    later Run can claim it and fill the snapshot. One Progress serves one
    running Run: a Run claims it before it creates its client, so a Run whose
    Progress is in use returns an error without creating one, and the claim is
    dropped on every way out of Run. The per-record cost is one small allocation
    and a few atomic stores (`BenchmarkProgressRecord`).
    Alert on a stall, not on age alone: `WindowRecords` above 0 with
    `ConfirmedNextOffset` unchanged for minutes. Then diagnose: `SettledPrefixRecords`
    above 0 points to commits; an age growing on the same `FirstUnsettledOffset`
    points to a hold, a slow handler, or an unconfirmed pin — look for the
    commit warning. Partitions a Run should own missing from
    the snapshot also need attention (a lost group session empties it until the
    member rejoins). `WindowRecords` counts unsettled records too, so above 0
    alone does not establish settlement, and age alone misses commit outages.
    `State` describes the first unsettled record, so it cannot explain why a
    settled prefix has not committed. A held record flips between unavailable
    and handling on each try, and the blocking record's age stayed near 0
    through a short commit outage with the fetch paused.
    Proof: `TestProgressNilAndUnbound`, `TestProgressUnavailableHold`,
    `TestProgressStates`, `TestProgressWaitingForCommit`,
    `TestProgressRevokeAndLoss`, `TestProgressAfterRun`,
    `TestProgressReuse`, `TestProgressSnapshotFromUnwrap`,
    `TestProgressConcurrentClaim`, `TestProgressSnapshotWhileRunning`,
    `TestProgressStoppedStates`, `TestProgressSnapshotSorted`,
    `TestProgressReleaseIdentity`, `TestProgressFinalFailedUnwrap`,
    `TestProgressSealResetsUnwrap`, `TestProgressStartStreamUnwrap`,
    `TestProgressRecreatedPaused`, `TestProgressSealedResetStopsPhase`,
    `TestBatchPathLogsIgnoredProgress`,
    `TestPinProgressConfirmedZero` (kfake only), `TestProgressIDMismatchResumes`.

22. **Start checks.** On every path `Run` returns an error at start, before it
    handles anything or writes a commit, for a configuration whose harm would
    show only later. It reads the effective client options:
    - **A subscription that would consume its own dead letters**, each of which
      could fail again and be dead-lettered again without end: an entry of
      `Config.Topics` equal to `DLQTopic`, which is refused whatever `ClientOpts`
      excludes or redirects, or with `kgo.ConsumeRegex` a pattern
      that matches it anywhere in the name, as franz-go and a KIP-848 broker
      match, while no `kgo.ConsumeExcludeTopics` pattern does. With
      `kgo.DefaultProduceTopicAlways` dead letters go to
      `kgo.DefaultProduceTopic`, so that topic is checked too, here and below, and
      log lines and errors about a dead letter name it.
      `Config.Topics` replaces a `kgo.ConsumeTopics` in `ClientOpts`, and franz-go
      refuses `kgo.ConsumePartitions` and `kgo.ShareGroup` beside a group. A
      subscription your code changes later, through a `*kgo.Client` one of your
      hooks or callbacks kept, is not checked.
    - **`kgo.TransactionalID` with a `DLQTopic`**: dead letters are produced
      outside a transaction, so the first one would fail. Without a `DLQTopic`
      `Run` produces nothing and accepts it.
    - **A `kgo.WithContext` context that can be cancelled**: its cancel closes the
      client before the final commit. Cancel the ctx given to `Run`.
    - **A DLQ topic that does not exist.** `Run` asks the broker for the topic, and
      stops if every answer is that it is unknown, or that its name is invalid. It
      asks up to `kgo.UnknownTopicRetries` + 1 times (by default 5 times in about
      3s), whatever `kgo.RecordRetries` is, which gives a topic just created time to
      reach every broker, but for 5s at most. If the budget is larger, or a later
      ask is still open then, it stops if there was an answer and every one was
      that. An ask that fails before that, once franz-go's own request retries are
      used up, lets `Run` start.
      The question never creates the topic. Metadata v4 and later can say so;
      where the client's `kgo.MaxVersions` or the broker allows only an older
      version, on which a broker with auto-creation creates any topic a request
      names, `Run` does not name the topic, and a missing one does not stop it. The
      errors of other topics in an answer do not count. The check is skipped
      with `kgo.UnknownTopicRetries(-1)` and with `kgo.AllowAutoTopicCreation`,
      where the first dead letter creates the topic if the broker allows it and the
      name is valid. Any other outcome lets `Run` start, and the first dead letter
      then decides (guarantee 3): an authorization error, an unreachable broker, no
      answer within 5s. The client can join the group before the check ends, and a
      refused `Run` can then take partitions from the other members until it leaves. An
      unanswered request delays the start by those 5s, and by up to
      `kgo.RequestTimeoutOverhead` (10s) if the broker answers nothing behind it
      on the same connection. A cancel ends the check like any shutdown.

    Proof: `TestDLQSubscriptionRejected`, `TestDLQSubscriptionAccepted`,
    `TestClientOptsRejected`, `TestMissingDLQStopsStart`,
    `TestDLQQuestionNamesNoTopicBelowV4` (internal), and on kfake only:
    `TestMissingDLQStopsAtLimit`, `TestDLQCheckInconclusiveStarts`,
    `TestDLQCheckIgnoresOtherTopics`,
    `TestDLQCheckNeverCreates`, `TestMissingDLQAutoCreated`,
    `TestCancelDuringDLQCheck`, `TestDeadLetterNamesRealTopic`.

23. **Permanent consumer errors.** `Run` logs each error a poll returns at `Warn`
    (`offsetkeeper: fetch error`), passes it to `Hooks.OnPollError` and leaves the
    retry to franz-go. On every path it returns an error, which wraps the cause
    and names the partition, the topic, or the group, for two of them:
    - **A batch above `kgo.MaxDecompressBatchBytes`**
      (`*kgo.ErrDecompressTooLarge`). One report is enough: franz-go repeats none
      and reads nothing past the batch, and it returns the records before it in
      earlier polls. On the batch paths `Run` stops at the report. Where the
      consumer streams it goes on for 60s first, so that a group restarted on the
      batch again and again still gets through its other records. If the partition
      leaves this member within the 60s, `Run` does not stop: the next owner meets
      the batch. If `Run` ends within them for another reason, its error has the
      batch too: also if your logger or `OnPollError` cancels `Run` on that very
      report, or another error of the same poll ends it. A restart meets the batch
      again until you raise the limit, or move the group's offset past it and give up
      its records.
    - **A permanent cause that polls keep reporting for 60s.** The causes are an
      authorization failure of the topic or the group; a refused SASL login,
      mechanism or state; a `kgo.InstanceID` another member holds
      (`FENCED_INSTANCE_ID` stops the older member of a classic group,
      `UNRELEASED_INSTANCE_ID` the newer one of a KIP-848 group); a group that
      is full, or refuses the member's protocol, assignor, session timeout, group
      id or regular expression; an unsupported version or an invalid request; an
      invalid topic name; an offset out of range under a `kgo.NoResetOffset`
      reset; and a compression or message format the broker cannot serve. Until
      the client has joined its group, so are a TLS certificate it does not trust
      and a connection the broker closes unanswered, which is how a missing TLS or
      SASL setup looks; an outage behind a load balancer looks the same after
      that, and is waited out, by a member of an idle topic too.

    The 60s cover the same cause for the same scope: a partition, a topic, or the
    client and its group. They start over at a record received in that scope (any
    record, for the client and its group), at another error of the scope, at more
    than 60s without a report, and after a rebalance:
    - for a partition, once this member has joined another generation of its group,
      since the partition may have been another member's meanwhile;
    - for the client and its group, once this member has joined another generation and
      in that one also got the offsets of its partitions, or had none to get. A broker
      can accept every join and refuse every offset fetch, and a fetch that a rebalance
      interrupted is still to be done after a join that brings nothing new. With
      `kgo.ServerSideBalancer` it is enough that both happened since the first report,
      in any order: a KIP-848 generation also moves without a join;
    - never for a topic.

    `Run` learns from its kgo callbacks whether the offsets came, so one of yours in
    `ClientOpts` that replaces ours hides a part of it from the 60s of the client and
    its group:
    - `kgo.OnOffsetsFetched`: it never sees that the offsets came, so only a join that
      leaves the member without partitions starts the 60s over;
    - `kgo.OnPartitionsAssigned`: it does not see such a join, so only fetched offsets
      do;
    - `kgo.OnPartitionsRevoked` or `kgo.OnPartitionsLost`: it does not see that a
      partition was taken before its offset came. After one, a join that brings the
      member nothing new does not count, even if it still holds other partitions, until
      offsets come or franz-go tells its hooks that a group session failed
      (`kgo.HookGroupManageError`); the joins after that do. Not every group error a
      poll reports does that, nor every loss under KIP-848. A client you build from
      `Client.Opts` of `Run`'s client shares the hook: with one of these two callbacks
      yours, its group errors can postpone the stop of `Run` without end.

    `Run` sees reports only: a fetch that works and returns no record is invisible
    to it, so this is repeated evidence, not proof that nothing worked in between.
    The 60s are fixed, and no bound on when `Run` returns: a report can only prove
    its error up to the poll before it, so `Run` stops at a later one, after about
    70s with franz-go's defaults.

    One such error stops the whole `Run`, its healthy partitions included, and a
    restart meets it again: restart with a delay, and alert on restarts. On the
    batch paths the records of that poll are handled and committed first, and an
    error of theirs is joined to this one; if `OnPollError` or your logger cancels
    `Run`, they are not handled, and `Run` returns the error all the same. Where the
    consumer streams, `Run` shuts down as in guarantee 18: settled prefixes are
    committed, and the rest is redelivered.
    Proof: `TestPollStopPolicy` (internal), `TestOversizedBatchStopsRun`,
    `TestOversizedBatchLeavesTimeForTheRest`, `TestOversizedBatchOfAnotherOwner`
    (internal), `TestCancelKeepsTheOversizedBatch`,
    `TestOversizedBatchBesideAnotherFailure` (internal),
    `TestDuplicateInstanceStopsOne`, and on kfake only:
    `TestPermanentPollErrorStopsRun`, `TestCrashedInstanceIsWaitedFor`,
    `TestGroupFull`, `TestJoinThenRefused`, `TestStandbyRefused`,
    `TestOutageDoesNotStopRun`,
    `TestIdleMemberOutageDoesNotStopRun`,
    `TestHealedPollErrorDoesNotStopRun`, `TestPollStopJoinsTheBatch`.

24. **Checkpoint above the log end.** The group's offset for a partition can be
    above the end of its log: the log lost its tail, or another tool committed a
    wrong offset. On every path and under every reset policy `Run` then returns an
    error that matches `ErrLogReset` and names the partition, the offset and the
    log end, before it handles a record of that partition. It leaves the offset
    alone. Its other partitions stop as for any error that ends `Run` (guarantees
    13 and 18).

    `Run` checks the offsets of the partitions it is assigned, at the start and at
    every rebalance, before it reads them. It asks each leader by itself for the log
    ends, so a slow or silent one holds up no answer of another, and it asks the new
    leader of a partition that moved. That takes up to 5s, and begins again after a
    rebalance that interrupts it. Each partition is judged by itself:
    - one answer at or above the offset clears it: a leader that just took over can
      report less than the log holds;
    - three answers without such an end settle it. A refusal for good is one of the
      three; an answer that asks for a retry, as during an election, is not;
    - a lower end that no answer cleared stops `Run`, once the partition is settled or
      the 5s are up, however late that end came and also if the other answers were
      errors;
    - a partition whose leaders told no end in the 5s, or refused three times, is
      read unchecked. No later poll checks it: the next assignment does.

    The leader epoch of the offset makes no difference. franz-go checks one only if
    the broker supports it and still has a record of it, and if no callback of yours
    seeks. If a poll still brings franz-go's own notice (`*kgo.ErrDataLoss`,
    guarantee 19), `Run`'s error has both. A topic stopped as recreated is not
    checked (guarantee 17).

    From that moment the verdict is in `Run`'s error, whatever ends the check, the
    session or `Run`: a rebalance, a cancel, a missing DLQ topic at the start, a
    partition that is still being asked about, or the close. It stays there if the log
    grows past the offset meanwhile. `Run` stops when the check of all its partitions
    has ended, so that one error names every offset found. Before that moment a low end
    is no verdict: if the check is interrupted after one or two, a rebalance begins it
    again, and a cancelled `Run` returns nil and leaves it to the next start.

    The cost is one `ListOffsets` round per assignment. If a leader does not answer,
    the partitions assigned with it wait up to 5s. With a cooperative balancer those
    `Run` already owned are read on; an eager one gives all of them back at every
    rebalance, so all wait. If that broker also coordinates the group, commits can
    wait behind the unanswered request. The check can stop `Run` without a loss, when
    a leader reports a low end and not the right one in three answers or 5s, or when
    the group's offsets were copied to a cluster whose log is behind them, or belong
    to a topic of the same name that was deleted.

    Two options in `ClientOpts` turn the check off, and nothing takes its place:
    - your own `kgo.OnOffsetsFetched`, which replaces it, a nil one and one replayed
      from another Run's `Client.Opts` included;
    - `kgo.AdjustFetchOffsetsFn`, since you may not read from the group's offsets.

    If `Run` then starts at an offset above the log end, it reads on where
    `kgo.ConsumeResetOffset` says, with no error. The same holds for a partition that
    is read unchecked, as above. Two things can still stop `Run`: franz-go reports the
    loss if the offset has a leader epoch (guarantee 19), and `kgo.NoResetOffset` makes
    the offset a permanent error (guarantee 23).

    A seek of yours, for example in `kgo.OnPartitionsAssigned`, does not override a
    bad offset: reset the group's offset instead.

    **After `ErrLogReset`**, do not let a supervisor restart `Run` by itself. Each
    start stops only while the log is still shorter than the offset. Once new records
    have passed it nothing shows the loss, and `Run` skips the records below it
    (Not promised). Another member of the group can do the same, so:
    1. stop every member of the group, and keep them stopped;
    2. compare the group's offsets with the start and the end of each log, for
       example with `kafka-consumer-groups.sh --describe`;
    3. reset each affected partition to the first offset you do not know to be
       handled, or to the log start if you cannot tell, which handles records again;
    4. start the members.
    Proof: `TestCheckpointAboveEndStopsRun`, `TestCheckpointInRangeStarts`,
    `TestCheckpointAboveEndBeforeTheFirstPoll`, `TestCheckpointAboveEndMidRun`,
    `TestCheckpointNotChecked`, `TestTruncation` (failover harness), and on
    kfake only: `TestEndCheck` (internal), `TestCheckpointAboveEndOldVersions`,
    `TestCheckpointAboveEndUndefinedEpoch`, `TestCheckpointAnswers`,
    `TestCheckpointMixedAnswers`, `TestCheckpointLeaderMoves`,
    `TestCheckpointSilentNeighbour`, `TestCheckpointSlowLeader`,
    `TestCheckpointUnanswered`, `TestCheckpointInterruptedByRebalance`,
    `TestCheckpointVerdictIsKept`,
    `TestCheckpointNotRead`, `TestLogResetJoinsEveryError`.

## Not promised

- **Exactly-once side effects.** Make handlers idempotent.
- **A received record above a stored offset that the log start passes**, under a
  reset that can skip (every `ConsumeResetOffset` but `AtStart` and
  `RewindOffset`). If retention or `DeleteRecords` moves the log start past the
  stored offset, a restart resumes where the reset says and skips the records in
  between, received or not, with no error. Offsets that are never delivered
  (aborted records, transaction markers, compacted records) make this possible
  with no unread record deleted, since the stored offset can be one of them. Once a
  record is received after such a gap, a confirmed commit over the gap names that
  record (guarantee 1). What remains:
  - a stop before any record arrives after the gap. A transactional topic ends in a
    marker whenever its last transaction is complete, so this is its normal idle
    state: records written while `Run` is down are skipped if the log start passes
    that marker before the restart;
  - a crash, a lost partition or a failed final commit before the commit that
    crosses the gap is confirmed;
  - a stop while a record received before the gap is unsettled, since no commit
    passes that record;
  - a late commit that moves the stored offset back, with or without a gap
    (guarantee 17);
  - an `AdjustFetchOffsetsFn` in `ClientOpts`, which turns these commits off.

  The default reset resumes at the log start instead, so it skips nothing that is
  still in the log.
- **Redelivery from a checkpoint that was above the log end and carries no leader
  epoch, once `Run` cannot tell.** Another tool can commit one, and so does `Run`
  where `kgo.MaxVersions` or the broker limits OffsetCommit below v6 (guarantee 20
  allows v1 and later), or where the record has no epoch. Guarantee 24 stops `Run`
  while the log is shorter than the checkpoint. What remains:
  - a log that lost its tail and grew past the checkpoint again before a member is
    assigned the partition, after a stop by guarantee 24 too: `Run` resumes at the
    checkpoint and skips the records below it, handled or not, with no error,
    whatever the reset policy. Proof: `TestRegrownLogIsNotDetected`;
  - no leader told its log end in the 5s of the check, or your `ClientOpts` turned it
    off: `Run` reads on where the reset policy says, with no error, although the log
    is still short. Proof: `TestCheckpointNotChecked`.

  Otherwise the commits `Run` sends carry the leader epoch of the record they name;
  with one, and OffsetFetch v5 and OffsetForLeaderEpoch v2 on client and broker,
  franz-go can detect the loss after the log has grown again too, and guarantee 19
  applies. It cannot if the broker answers that it has no record of that epoch (end
  offset -1). What franz-go v1.22.5 does then depends on when it asks:
  - at a start it keeps the offset and tells no poll, so a log that diverged below an
    offset it still reaches goes unnoticed;
  - for a partition this member already reads, `kgo.ConsumeResetOffset` decides where
    it goes on, and a poll brings a notice. A reset backward stops `Run` (guarantee
    19). `AtStart` is one, unless retention has deleted all that this member read:
    `Run` can then go on at the log start, with no notice if that is past the next
    offset. With `AtEnd` on a log that is no shorter it goes on at the end of the log
    and skips the records written since the last one this member read; the notice is
    then only logged and passed to `OnPollError`, unless records are uncommitted where
    the consumer streams. With `kgo.NoResetOffset` it keeps the offset and tells no
    poll.
    Proof (kfake only): `TestUndefinedEpochMidRun`.

  After a log loses data, compare the group's offsets with the log end before you
  start `Run`.
- **Returning every permanent consumer error.** Guarantee 23 covers the causes it
  lists, once polls report them. `Run` stays alive, and handles nothing from what
  the error affects, for:
  - an oversized batch whose partition was paused when franz-go met it (a full
    window, where the consumer streams): franz-go v1.22.5 drops its only report,
    and the partition stays silent. Proof (kfake only):
    `TestOversizedBatchDroppedWhilePaused`;
  - an error franz-go reports once and does not retry: a partition with no
    checkpoint under `kgo.ConsumeStartOffset` with `AtCommitted`, or one whose
    checkpoint the broker refused or left out. One `Warn` and one `OnPollError`
    are all there is;
  - an error with no Kafka error code, which can be an outage: a batch that is
    corrupt or cannot be decompressed, a response over a client size limit, and
    whatever your own dialer, SASL mechanism or kgo callbacks return;
  - a KIP-848 member the broker refuses after it joined, because the group is full
    or does not know the assignor: franz-go joins again and tells no poll
    (`TestGroupFull`);
  - a broker or load balancer that resets each connection (TCP RST) instead of
    closing it: franz-go v1.22.5 dials again and tells no poll;
  - a cause reported less than once in 60s, for example because each batch takes
    longer than that on the batch paths;
  - an unknown or deleted topic (below).

  The other way round, `Run` can stop for an error that would have healed: an ACL
  or a login that is repaired later than 60s, or the instance id of a crashed
  member whose session is longer than that. A supervisor's restart covers those.
  Alert on consumer group lag for all of them.
- **Order across partitions.**
- **Skipping records settled beyond an unsettled one after a crash.** The commit
  is the contiguous prefix, so a restart handles those records again.
- **Redelivery after a failed final commit.** A final commit that fails
  transiently — a timeout, a retriable code, or a dropped connection — leaves
  its records settled and not confirmed committed (a lost reply means the broker
  may have committed them, so read the stored offset before you replay): a
  revoke logs the failure and keeps
  `Run` going (guarantee 16), while a shutdown returns it (guarantee 18). A
  refusal because ownership moved is logged too. The next owner may handle
  those records again, or skip them with a latest-offset policy or retention.
  Proof: `TestRevokeCommitOutageKeepsRun`,
  `TestRevokeCommitOutageWhileClosing`, `TestFinalCommitFencingLoggedOnly`
  (kfake only).
- **Redelivery of records an outage hold left unsettled.** At-least-once needs
  a recoverable source and a start/reset policy that resumes at or before the
  unsettled record (the default does: franz-go starts a group with no
  checkpoint at the beginning of the log). A hold lives in memory: a clean stop
  leaves the held record uncommitted, and can leave the partition with no
  checkpoint at all. Under a policy that can skip (`kgo.ConsumeStartOffset`
  past `AtStart`, or a `ConsumeResetOffset` that can skip: every one but
  `AtStart` and `RewindOffset`) Run closes that case itself: it pins the first
  offset it receives — for a partition with no checkpoint, or with one below
  that offset — before handling anything, and a restart redelivers
  from it (guarantee 1). But only records at or after a *confirmed* pin are
  protected, per partition: until then — nothing received yet, or the partition
  lost, revoked, its final commit refused, or `Run` cancelled before the
  confirmation, or a crash — a latest-offset policy may still skip, with no
  error and no dead letter. Retention moving the log start past the checkpoint
  and deleting unsettled records at or above it also still skips — and a stop
  while a record received before a gap is unsettled can still skip it and
  the records after it (guarantee 1). The resume warning, when there is a
  checkpoint to
  compare, compares that checkpoint with the log start, not the position the
  client finally resumes from, so it cannot say how many surviving records were
  skipped.

  An `AdjustFetchOffsetsFn` in `ClientOpts` decides the start itself, so Run
  sends no pin and the manual recovery still applies to it: before the stop,
  note `FirstUnsettledOffset` from each `Progress` snapshot, per partition and
  across every member (empty after `Run` returns), commit that offset while the
  group is empty, then restart; it helps only if your function keeps a committed
  offset. Only a
  value of 0 or more that is still in the log helps: -1 (a settled window, even
  with overflow records waiting) names no offset, and an offset below the log
  start cannot protect the surviving records under a reset to `AtEnd`. With no
  usable value, restart on the default policy and handle the whole retained
  log.

  The default policy suits a group that already has a checkpoint, or that wants
  the full log. `ConsumeStartOffset(AtEnd)` matters only with no checkpoint;
  `ConsumeResetOffset(AtEnd)` decides an out-of-range first fetch and also sets
  the start unless a start is set, while, with no checkpoint, an explicit
  `AtStart` start resumes at the log start.
  Proof: `TestHoldRestartPolicy`, `TestHoldRestartBelowLogStart` (kfake only),
  `TestPinGatesDispatch`, `TestPinRefusedIsRetried`, `TestPinNotSent`,
  `TestPinBatch` (kfake only).
- **Protection when `ClientOpts` weaken acks** (for example `kgo.RequiredAcks`
  below all, or disabling idempotence). Such options void guarantees 3, 7 and 8.
- **Handler batches longer than the rebalance timeout** (batch paths only). A poll batch, retries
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
- **A DLQ produce the broker never answers, or cannot be sent.** The 30s deadline cancels the produce context, and franz-go can continue retrying while it cannot safely fail the record; a produce it does fail becomes a `Run` error.
  On the batch paths the wait is bounded: if the request was already sent and
  no response ever arrives, kgo cannot fail the record safely (idempotent
  produce), and one timer from the start of the wait ends it with an error 10s
  after the 30s deadline at the latest — whatever ended the produce first: the
  deadline, a failing sibling lane or a shutdown (guarantees 3 and 6); the dead
  letter may still land, so redelivery can write it twice. The batch
  dead letter's produce runs on a goroutine of its own that no one waits for
  and that calls only `ProduceSync`, so a caller's kgo produce hook may run
  shortly after `Run` returns; `Config.Hooks` and `Config.Logger` are not
  affected. A full `kgo.MaxBufferedRecords` buffer and `kgo.ManualFlushing`
  bound the same way.
  A streaming `Run` without `Config.HoldDLQ` still waits until franz-go fails
  the record, for example when the connection drops, and can wait well past the
  30s; a broker that keeps refusing the write can do the same. Streaming
  abandons an in-flight produce at the drain deadline (guarantees 16 and 18).
  With `Config.HoldDLQ` the streaming wait is the era, not an answer: a held dead letter ends at a revoke, a loss, a log reset or a shutdown (guarantees 16 and 18), however long the produce takes, and an abandoned produce can still land.
- **Held dead letters left in franz-go's buffer.** A DLQ that does not answer
  cannot have its sent produces, or the records buffered behind them, failed.
  A lost or revoked era's held dead letters can stay in franz-go's buffer until
  the DLQ answers, and they then land as duplicates; a hold's produce waits for
  room in the buffer in its own goroutine, so the hold itself keeps watching
  its era.
- **kgo's record-level limits on a DLQ produce.** `ErrRecordRetries` and
  `ErrRecordTimeout` are not retried: franz-go fails every record buffered for
  a partition with the first one's error, so one record whose kgo retry or
  deadline limit ran out can, when franz-go can safely fail the record, fail a
  neighbour's dead letter with the same error, and that failure stops `Run` as any DLQ failure does. A retry does get
  a fresh record, so `kgo.RecordRetries` bounds one produce, not the dead
  letter: the retry loop can outlast it by up to the 30s deadline, or longer while franz-go cannot safely fail the record, or for a `Config.HoldDLQ` hold, for as long as the era lives.
- **A fatal reply to a revoke commit that arrives late.** The final commit
  waits at most its deadline for the broker; a reply arriving after it, even a
  fatal one, is not applied to that commit — `Run` has moved on — and only a
  later commit sees the failure, and stops `Run` then.
- **A dead letter written twice.** A transient produce failure is retried with
  a fresh record within the 30s deadline, so a produce the broker acked but
  whose ack never reached `Run` can land twice (guarantee 7). A `Config.HoldDLQ`
  hold retries a transient answer for as long as its era lives, with the same
  risk.
- **A drain timeout on shutdown for handlers that ignore `ctx`** (batch paths
  only; streaming has guarantee 18). `Run` waits
  for in-flight partition handlers to return (`wg.Wait`) before committing
  settled offsets and returning; there is no internal drain timeout. Handlers
  must honour `ctx.Done()`.
- **A commit that outwaits every rebalance.** In the batch paths, a live batch
  waits at most the larger of `RebalanceTimeout` and 10s for the join and sync.
  A wait that expires returns `commit: context deadline exceeded`; uncommitted
  records are redelivered (guarantee 5). Supervise `Run` and restart it.
- **Termination on topic deletion.** If a consumed topic is deleted while
  `Run` is active, franz-go reports fetch errors which `Run` logs at `Warn`, and
  `Run` continues running without crashing or terminating.
- **Automatic large-record batch sizing for DLQ produce.** Records above ~1 MB
  (franz-go default batch limit ~1,000,012 bytes) need
  `kgo.ProducerBatchMaxBytes` in `Config.ClientOpts` for the DLQ write;
  otherwise the produce fails with `ErrMessageTooLarge` and `Run` halts.
- **At most `PartitionWindow` replay after an ambiguous commit attempt**
  (including one retried by the client). See guarantee 17.
- **A recreated topic's offsets when `OffsetCommit` is negotiated at v9 or
  lower** (an older broker or your `MaxVersions`), or for a topic with no id.
  Commits go by topic name there, so one dispatched before `Run` confirms the
  recreation can move the new topic's committed offset. The client cannot
  prevent this.
- **Freeing memory held by handlers that ignore `ctx`.** An abandoned handler
  keeps its record until it returns, and repeated losses add up.
- **Order across members while two own a partition.** During a session expiry
  the same key may run on two members.
- **Request order across broker connections.** A commit-order guarantee does not
  extend across a lost connection or a coordinator move; Redpanda's ordering is
  unverified.
- **Noticing a log reset before a commit lands.** kgo can detect the loss when
  it validates an offset (`ListOffsets` or `OffsetForLeaderEpoch`), before it
  fetches any replacement, but `Run` learns of it only when a poll returns the
  notice. Until then a commit of records handled from the old log can land, on
  every path, and a request already sent can still apply. Guarantee 19 stops
  `Run` at the notice; it does not undo those commits. A reset that kgo finds
  after the last poll of a shutting-down `Run` is not seen, and the final commit
  still goes.
- **Fencing for a classic member of a group moved to KIP-848** by other members:
  `Run` cannot detect it (unverified).
