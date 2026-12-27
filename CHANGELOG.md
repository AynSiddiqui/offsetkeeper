# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning: [SemVer](https://semver.org/).

## [Unreleased]

Upgrade note: no existing exported identifier changed, but the default `ByPartition` Run rejects `Config.MaxConcurrency` and `Config.DrainTimeout` as v0.5.0 already did, and now also the new `Config.PartitionWindowBytes` and `Config.Progress`, and none of them has an effect on the batch path, and streaming `ByPartition` is opt-in: set `Config.PartitionWindow` to get it. A v0.5.0 or v0.6.0 `ByKey` Run needs no configuration change; it gains the warning under *Added* and, where it streams, the earlier commit under *Changed*. Where the consumer streams, `Run` returns only the first processing error, not every error of the run; a handler abandoned at `DrainTimeout` can overlap the next owner's; and after a crash up to `PartitionWindow` settled records per partition are redelivered. See *Changed*.

### Added

- **Dead-letter hold: `Config.HoldDLQ`.** Where the consumer streams, `Config.HoldDLQ` holds a dead letter the DLQ has not acknowledged instead of stopping `Run` at the 30s DLQ deadline: the produce stays outstanding with no per-record deadline, one record at a time, a fresh one only after a transient answer and a capped cancellable backoff, while `Run` goes on; a full kgo buffer blocks the produce's goroutine, not the hold, and producing resumes when space opens. The record stays unsettled and its partition's commit waits for the ack; other partitions commit; `Progress` keeps showing dead-letter. `Run` logs a `Warn` when the hold starts, at the 30s deadline, then about every 30s per held record, at most one per 10s per partition ownership; the `Warn` names err only when the hold saw one, and the DLQ's own refusal is franz-go's to keep, so set `kgo.WithLogger` to see the cause (a too-small replica factor, for example). A fatal code, an unknown topic and kgo's own `ErrRecordTimeout` still stop `Run` at once; a revoke, a loss, a log reset or a shutdown ends the held try with the era: an ack already in when the try ends may still settle the record — the dead letter is durable, so the commit is safe — and one arriving later settles nothing. A lost or revoked era's held dead letters can stay in franz-go's buffer until the DLQ answers and land later as duplicates (Contract "Not promised"). `Run` rejects it without `DLQTopic` and when it takes a batch path. The default (false) stops `Run` at the deadline as before. The cost: a wrongly configured DLQ (too few replicas, for example) stalls its partition instead of stopping `Run` — watch the "dead letter held" `Warn` and the Progress dead-letter state. Contract guarantees 3, 6, 13, 16 and 18 and the "Streaming" section. Proof (kfake only): `TestDLQHoldRefusedThenHeals`, `TestDLQHoldUnansweredThenHeals`, `TestDLQHoldNeighbourCancelWhileHeld`, `TestDLQHoldReturnedTransientThenHeals`, `TestDLQHoldStopWhileHeld`, `TestDLQHoldStopWaitsForLateAck`, `TestDLQHoldRevokeWhileHeld`, `TestDLQHoldFatalStopsRun`, `TestDLQHoldRecordTimeoutStopsRun`, `TestDLQHoldBufferFullDoesNotBlock`, `TestDLQHoldLossAndResetEndHold`, `TestEndOfHeldEra`, `TestDLQHoldWarnOmitsNilErr`, `TestHoldLogRate`, `TestHoldDLQRejected`, `TestDLQHoldLingerHealthy`, `TestDLQHoldRevokeInFlight`, `TestDLQHoldUnknownTopicStops`.

- **Checkpoint progress: `Config.Progress` and `Progress.Snapshot`.** Where the consumer streams, `Config.Progress` reports what blocks each owned partition's commit: `Snapshot` returns one `PartitionProgress` per currently owned partition — the next offset this Run confirmed (`ConfirmedNextOffset`, `Confirmed`), the first unsettled offset and its age (`FirstUnsettledAge`), the window, overflow (`OverflowRecords`) and buffered-byte counts, the fetch pause and the blocking record's state (`ProgressIdle` through `ProgressWaitingForCommit`; later versions may add values) — safe to call from any goroutine, including hooks and an error's `Unwrap`. A batch `ByPartition` Run (`PartitionWindow` 0) rejects it like `MaxConcurrency`; the batch fallback of a streaming Run ignores it, named in the same Warn log. The full contract, the alerting advice and the test names are in Contract guarantee 21.

- **Per-partition byte bound: `Config.PartitionWindowBytes`.** A per-partition bound on the keys and values a streaming Run holds: above 0 it replaces the 4 MiB pause bound for both orderings — the bound pauses the fetch once this much is held, one poll can overshoot it and one huge record too, and a paused fetch resumes only once nothing is held back, at most half the window is in use and at most half the bound is held; a settled half at the head commits at once. 0 keeps the default: a streaming `ByPartition` pauses at 4 MiB, and a `ByKey` Run is not bounded by bytes (it is not a `ByKey` default). Negative is rejected; a nonzero value with a batch `ByPartition` Run (`PartitionWindow` 0) is rejected like `MaxConcurrency`, and on the batch fallback it is ignored, named in the same log as `PartitionWindow`. Contract guarantees 15 and 17.

- **Outage hold: `Unavailable(err)`.** A handler error wrapped in `Unavailable` marks an outage of something the handler needs, not a fault of the record, and wins over `Permanent` in either order. Where the consumer streams, the record is repeated with doubling backoff (cap 30s) until it works, the run is cancelled or the partition's era ends: the tries are not counted in `MaxAttempts`, the record is never dead-lettered for them (a later ordinary error uses the remaining retry budget and can dead-letter it), it blocks its own lane, and its whole partition once `PartitionWindow` fills behind it, and a revoke or a loss ends it at once — in its backoff wait, its slot wait, or a resumed try whose context is then cancelled with the era; a shutdown that succeeds returns nil while one is held. On the batch paths an `Unavailable` error counts as an ordinary failed attempt: after the last one `Run` returns it, with no dead letter and no commit past it. `RetryEvent` gains `Unavailable`, and the handler logs "handler reports an outage" at `Warn`. A record wrongly marked unavailable blocks its lane until someone sees the event or the lag, and with `ByKey` each held key probes on its own, so handlers need short outage timeouts. Contract guarantees 3, 10, 11, 16 and 18.

- `Run` warns when records were deleted before they were handled: a poll that resumes a partition above the offsets already known for it logs one `Warn` per partition, ownership and log start, worded "log start is past the last known checkpoint, possible replay gap", naming the topic, partition, expected offset and new start. A streaming era compares with the last offset it received, so records already held in memory are not reported; a fresh era compares with the group's committed offset, so a rebalance onto a partition another member advanced does not warn. A compaction gap, a first start and a normal resume do not warn. The check cannot see inside the gap: a transactional topic whose gap held only control markers or aborted records can warn falsely. With no candidates the check copies no committed-offset map.

### Changed

- **Docs: one rule for redelivery, in [Contract "Not promised"](docs/CONTRACT.md#not-promised) and linked from the README, `Config.ClientOpts` and `Unavailable`.** At-least-once needs a recoverable source and a start/reset policy that resumes at or before the unsettled record (the default does): a hold lives in memory, a clean stop can leave no checkpoint, and retention moving the log start past the checkpoint can then skip records, with no error. A latest-offset policy now pins the first offset a Run receives for such a partition rather than skipping it (see *Fixed*), though only records at or after a confirmed pin are protected. `Unavailable` now says the held backoff count is per in-memory hold, counted ordinary attempts can dead-letter a good record after timeouts spread over hours, and a hold longer than topic retention can lose unread records. The Progress docs say the state describes the first unsettled record, so alert when `WindowRecords` stays above 0 while `ConfirmedNextOffset` does not advance for minutes; diagnose a settled prefix as commits, and a stable `FirstUnsettledOffset` with growing age as a hold or slow handler. New kfake tests `TestHoldRestartPolicy` and `TestHoldRestartBelowLogStart` pin the current restart behaviour.

- **franz-go v1.22.5, and a broker name that stops resolving no longer stops a streaming Run that has committed.** On v1.22.4 one heartbeat that met a refused connection could end the group session at once, long before the session timeout (franz-go #1638); v1.22.5 retries requests while a broker is down or restarting, retries a first-read EOF itself once any broker of this client has answered, and for at most a minute per broker from that broker's first immediate EOF (usually a broker that died mid-connection, though a listener with wrong TLS or SASL settings looks the same, so check the listeners if it persists; `kgo.AlwaysRetryEOF` retries it always), and returns bad TLS or SASL config from polls and from producing to a new topic after `MetadataMinAge`. With it, a background commit that meets a broker name that does not resolve (`no such host`) after the first confirmed commit is retried like the other transient connection errors, and `Run` resumes when the name resolves again; before the first confirmed commit it still stops `Run`, as a configuration problem. A dial the system forbids (permission denied) and a fatal broker code still stop `Run` either way. Proof: `TestDNSLossAfterCommitKeepsRun`, `TestPermanentDialClassification`, `TestFirstReadEOFClassification`, `TestDeadLetterFirstReadEOF`. Contract guarantee 17.

- **Most outages do not stop a streaming Run.** A revoke's final commit that fails transiently — a retriable code, no answer by the deadline, or a dropped connection — is logged at `Warn` and left to the next owner (which may skip the records when nothing is committed yet; see "Not promised"): at most `PartitionWindow` records per revoked partition run again, and the kept partitions carry on — unless the revoke's final commit timed out locally: it still holds the commit gate until the parked request returns, so the kept partitions cannot commit meanwhile and a full window stops their fetching. A background commit that fails transiently is retried. What survives a broker outage in a committed streaming Run is transient background commit errors and fetch outages, not a pending dead letter: one still pending at the 30s deadline can stop `Run`, on either path; v1.22.5 does this where v1.22.4 kept waiting. If the Run loses its group session, up to `PartitionWindow` records per partition run again, with an intact checkpoint and a retained log. A DLQ produce that fails transiently is retried with a fresh record within its 30s deadline, so a dead letter can be written twice and `kgo.RecordRetries` can be outlasted by up to 30s, or longer while franz-go cannot safely fail the record; a fatal code, an unknown topic and kgo's own `ErrRecordRetries`/`ErrRecordTimeout` fail as fast as before. `Run` still stops on a dead letter franz-go fails after the 30s deadline (guarantee 3), on your `kgo.RecordRetries` and `kgo.RecordDeliveryTimeout` limits on a DLQ produce, on a first-read EOF franz-go does not retry — from a client where no broker ever answered, usually a TLS or SASL misconfiguration, or once a broker's immediate EOFs last more than a minute; franz-go retries it itself once any broker of this client has answered and for at most a minute per broker, and `kgo.AlwaysRetryEOF` retries it always — and when a commit meets a dial the system forbids or, before the first confirmed commit, a broker name that does not resolve (guarantee 17). The 30s deadline cancels the produce context, and franz-go can continue retrying while it cannot safely fail the record, for example while the broker cannot be reached or resolved: `Run` can then wait well past 30s with the record unsettled, without stopping (Not promised). A fatal code still stops `Run`, judged per cause, so one fatal code stops it even when a neighbour's failure is transient, and a closing `Run` returns every final commit failure except a refusal because ownership moved, which is only logged. The dead-letter retry also applies to the batch path: every transient error is retried there, and a first-read EOF joins them once franz-go retries it itself; a dead letter still pending when the 30s deadline passes can stop `Run` on either path, however the broker answered. Commit retry and tolerance are streaming-only: the batch path still stops on a commit failure. Contract guarantees 3, 7, 13, 16 and 17 and the "Streaming" section; the `ClientOpts` comment and the README limits name the costs.
- **`ByPartition` streaming is opt-in.** `ByPartition` streams with the same engine as `ByKey` only when `Config.PartitionWindow` is set: a held record then blocks only its own partition, later polls of other partitions are fetched and handled while it runs, settled prefixes are committed while records are handled, and a revoke or a shutdown drains for a bounded `DrainTimeout` instead of ending the current batch. With `Config.PartitionWindow` 0 (the default) `ByPartition` keeps the v0.6.0 batch behaviour, apart from the 500ms `kgo.FetchMaxWait` every Run now sets (below): one poll settles and commits before the next, no handler cap, and `Run` rejects `MaxConcurrency`, `DrainTimeout`, `PartitionWindowBytes` and `Progress` with it, because the batch path has none of them. With a window set, `MaxConcurrency` 0 means no cap and any explicit value is honored, as is `DrainTimeout`. `ByKey` keeps its defaults: it streams with a `MaxConcurrency` default of 64 and a `PartitionWindow` default of 1000. The batch fallback for a streaming Run is reached by your own `ClientOpts`: an eager or `kgo.ServerSideBalancer` balancer, an `OnPartitionsAssigned`/`Revoked`/`Lost` callback, or options replayed from another `Run`'s client. Contract guarantees 2, 10, 12 and 13 and the "Streaming" section cover both orderings.
- **Memory.** A streaming Run's `PartitionWindow` caps the admitted unconfirmed records per partition, (1000 by default with `ByKey`; a streaming `ByPartition` takes the window you set), and up to one further poll can be retained beyond it; a streaming `ByPartition` Run now also pauses a partition at 4 MiB of held keys and values, which limits how far large records grow the heap; one poll can overshoot it. A `ByKey` window counts records, not bytes, and its fetch is never paused by the byte bound unless `Config.PartitionWindowBytes` sets one. The record bounds still do not bound franz-go's fetch-block memory; one huge record can exceed the byte bound.
- **Load.** A streaming `ByPartition` Run handles one record per partition at a time but advances every lagging partition at once: more handlers run at once than on the batch path, so downstream load rises with the number of lagging partitions. `MaxConcurrency` caps the handler calls when you set one; 0 means no cap.
- **Redelivery.** After a crash, up to `PartitionWindow` previously started records per partition are handled again, not only the records beyond the committed prefix. Keep handlers idempotent (docs/IDEMPOTENCY.md).
- **First error.** Where the consumer streams, `Run` returns the first processing error and stops; it no longer joins every error of the run. Log resets are still joined with it.
- **Abandoned handlers.** A handler still running at `DrainTimeout` is abandoned: its partition's next owner can start the same records while the abandoned handler runs, so its effects can overlap the next owner's. `Run` logs the number at `Error`; the abandoned handler keeps its records and slot until it returns.
- A streaming Run also sends a background commit at once when the commit just confirmed leaves half a window settled at the head of a partition (with `ByPartition`, or half its byte bound settled): records that settled while that commit was in flight no longer wait out the 100ms floor. Contract guarantee 17.
- A streaming `ByPartition` Run also sends a background commit at once when half its 4 MiB byte bound has settled at the head, and with `Config.PartitionWindowBytes` set either ordering does the same at half that bound. Contract guarantee 17.
- The 500ms `kgo.FetchMaxWait` that v0.6.0 set for streaming `ByKey` now applies to every Run, the batch path of the default `ByPartition` included. A `ClientOpts` value still wins.
- The batch-path fallback log is `Warn` instead of `Info` when it ignores a setting you set (`Config.PartitionWindow`, `Config.PartitionWindowBytes`, `Config.DrainTimeout`, `Config.Progress`). This also reaches v0.6.0 `ByKey` Runs that set `Config.PartitionWindow` or `Config.DrainTimeout` and keep the batch path, for example under KIP-848 (`kgo.ServerSideBalancer()`).

### Fixed

- **A latest-offset restart no longer skips records a Run received but never committed, once the broker has confirmed the first offset it received.** With no checkpoint for a partition and a start policy past `AtStart` (`kgo.ConsumeStartOffset` or `kgo.ConsumeResetOffset` with `AtEnd`, no `kgo.AdjustFetchOffsetsFn`), `Run` commits the offset of the first record it receives for that partition — a pin — before any handler runs and waits for the broker to confirm it: streaming gates the partition's handlers on the confirmation (a refused or unanswered pin is retried by the commit loop and keeps the gate shut, a fatal code stops `Run`, a reply for an old era starts nothing, and a part torn down or shutting down with the pin pending starts no handler and blocks no drain), and the batch path commits it before the batch's handlers; on the batch paths a pin that fails stops `Run` before any handler of that poll. A pin settles no record, fires no `OnCommit`, and a confirmed pin at offset 0 opens the gate. With a checkpoint (0 included), with `kgo.AdjustFetchOffsetsFn` or on the default policy no pin is sent and the behaviour is unchanged. For `AtEnd` users, note two costs: each new partition's first handler now waits for one commit round trip, and a clean stop with a pin the broker refuses now returns an error where it returned nil, except when ownership moved, which is only logged. Contract guarantees 1, 12, 14, 17 and "Not promised". Proof (kfake only): `TestPinGatesDispatch`, `TestPinRefusedIsRetried`, `TestPinIsolation`, `TestPinRevokeCarriesPin`, `TestPinOnCommit`, `TestPinPendingShutdown`, `TestPinPendingRevoke`, `TestPinNotSent`, `TestPinStartPolicy`, `TestPinBatch`, `TestPinBatchRefused`, `TestPinProgressConfirmedZero`, `TestHoldRestartPolicy`.

### Known issues

Not new, now documented:

- Where the consumer streams (`ByKey` by default, `ByPartition` with `Config.PartitionWindow`), `Run` can stop with an error when a commit fails with an error franz-go would not retry, or when a shutdown's final commit fails (guarantees 17 and 18); a background commit that times out or is refused for membership or a rebalance is retried instead. On the batch path `Run` returns an error when a commit fails or times out, for example while the group coordinator is down or a rejoin outlasts the batch's wait (guarantee 5). Run it under a supervisor that restarts it.
- Where the consumer streams, commits are raw `OffsetCommit` requests: a `kgo.PreCommitFnContext` of yours does not run on them, and cannot veto them. It does on the batch path.
- With default reset and client logging, `Run` can be silent when a topic does not exist, or when no broker is reachable at the start, and no dedicated alert is guaranteed. Records retention deleted before they were handled log a warning (see *Added* above), but the check is an offset comparison that cannot see inside the gap: a partition whose unread records were all deleted (the log is empty, which kgo strips from the fetch) stays silent, and a transactional topic whose gap held only control markers or aborted records can warn falsely. Alert on consumer group lag as well.

## [v0.6.0] - 2026-12-24

No exported identifier changed. Upgrade from v0.5.0: it fixes a handler error that could commit past a failed record.

### Added

- CLI: `offsetkeeper dlq replay -dry-run` takes `-max-rows N` (positive, `-dry-run` only, default 10,000) to bound the rows the preview prints: raising it lets a DLQ larger than the default cap preview clean, within the 30-second deadline. Every Fetch request is capped at 1 MiB, so a byte-heavy queue takes proportionally more requests and a slow or high-latency broker can still cut a large scan off, labelled incomplete; reaching the cap is incomplete even when it equals the record count, so a clean preview of N records needs `-max-rows` greater than N. `-max-rows` without `-dry-run` is a usage error and exits 2 before connecting. Contract guarantee 7.
- CLI: `offsetkeeper dlq replay -dry-run` previews a bulk replay read-only. It accepts only the bare `-dry-run` or `-dry-run=true`, once, and refuses `-partition`/`-offset` before connecting. The preview sends no produce, offset commit, topic creation or group membership request, and every Metadata request uses v4 or above with auto-creation disabled. It prints each partition's retained start, saved checkpoint, exclusive end and effective range with a status, then the records the replay would publish with their decoded route, never payloads, keys or raw errors, bounded by a 30-second deadline and a row cap (10,000 rows by default; `-max-rows` adjusts it). A completed scan with no anomaly exits 0; a cap, deadline, cancellation, past-end or inconsistent checkpoint, a missing route or any anomaly exits non-zero as incomplete. The preview is advisory, not a reservation. Contract guarantee 7.

### Changed

- Docs: guarantee 17 now says a final commit of a revoke or shutdown checks the member id only and carries the member's current generation, which a join in flight may have moved after the prefix was read; guarantees 6 and 18 and the `Run` doc say the shutdown bounds assume caller code outside handlers — `Config.Hooks`, the log sink, kgo callbacks — returns.
- Streaming `ByKey` sends a background commit at once when half a partition's window has settled, instead of waiting out the 100ms floor of an attempt in flight: a full window used to be freed by at most one commit per 100ms, capping a partition at about window/10 records per second however fast the handlers are. Contract guarantee 17.
- Streaming `ByKey` now sets `kgo.FetchMaxWait` to 500ms, the Java client's default, instead of franz-go's 5s: a partition whose full window emptied resumes fetching about ten times sooner when idle partitions sit beside it. A `ClientOpts` `kgo.FetchMaxWait` still wins. Contract guarantee 15.
- The `MaxConcurrency` warning on the batch path no longer ends with a stale claim about one handler per partition.
- `CONTRACT.md` guarantee 17 and `COMPATIBILITY.md` now claim only what was observed for an `OffsetCommit` v10 commit across a topic recreation: after the group coordinator has applied the recreation, the tested broker rejects the old topic id; before then a coordinator may accept the commit, and whether it can move the recreated topic's offset is not established.

### Fixed

- Streaming `ByKey`: a first-read EOF on a background commit no longer stops `Run` once this `Run` has confirmed a commit. A broker killed mid-connection made the next background commit die with franz-go's `ErrFirstReadEOF` ("broker closed the connection immediately … is TLS missing?"), which franz-go refuses to retry as a possible TLS or SASL misconfiguration; with one commit already confirmed the configuration is proven, so the EOF is retried like the other transient connection errors and the records stay uncommitted meanwhile. Before any commit has succeeded the EOF still stops `Run` by default (`kgo.AlwaysRetryEOF` retries it), and a dial that cannot succeed (no such host, permission denied) or a fatal broker code (authorization, for example) still stops it either way. The retry covers background commits only: a revoke's final commit that dies on a first-read EOF still stops `Run` with a `commit:` error. Contract guarantees 16 and 17.
- CLI: `dlq replay` refuses a `-max-rows` that the flag package would take as another flag's value (an exact `-max-rows`/`--max-rows`, or a `-max-rows=`/`--max-rows=` prefix, as in `-topic -max-rows=1 -topic dlq`) with exit 2 before connecting, instead of running a live replay; `-topic=-max-rows` still replays a topic literally named `-max-rows`, and a repeated genuine `-max-rows` still parses. Contract guarantee 7.
- A batch commit now counts as successful only when the broker confirms every requested partition: a response that leaves a partition out makes `Run` return an error instead of reporting success. Contract guarantee 4.
- A commit response that repeats a partition and carries a nonzero code among its results now fails the commit instead of reporting the first result's success, on both commit paths: a batch commit's error goes to `Run` and its `OnCommit` events, and a streaming background commit retries a retriable code or stops `Run` on a fatal one (a final commit keeps its existing policy). Contract guarantees 4 and 17.
- A handler error whose `Is` method matches every target no longer impersonates the internal revoked-or-lost sentinel: the record now fails with the handler's error (or dead-letters), instead of being left unsettled while `Run` polls on with no progress and no failure.
- A live batch can wait up to its rebalance timeout (at least 10s) for a cooperative rejoin before the 10s commit clock starts. Cancellation starts that clock if it has not started yet. This avoids restarting a member solely because a healthy rejoin outlasts 10s. Contract guarantee 5.
- CLI: `dlq list` refuses a swallowed `-dry-run` with its own fixed message pointing at `dlq replay -dry-run`; the refusal it shared with replay told the user to pass `-dry-run` on its own, which `dlq list` does not have. Contract guarantee 7.
- CLI: `dlq replay` and `dlq list` refuse a `-dry-run` that the flag package would take as another flag's value (an exact `-dry-run`/`--dry-run`, or a `-dry-run=`/`--dry-run=` prefix) with exit 2 before connecting, instead of running a live replay; `-topic=-dry-run` still replays a topic literally named `-dry-run`. Contract guarantee 7.
- `dlq replay -dry-run` prints one line per partition for which no checkpoint was reported and whose offset range is nonempty, saying a bulk replay starts at the retained start and may republish all retained visible records. Contract guarantee 7.

### Known issues

Not new, now documented:

- With `ByPartition`, one poll (up to 500 records) is finished before the next. Under a backlog a poll can hold records of one partition only, so a member may work through its partitions one at a time.
- With `ByPartition`, and with `ByKey` where it does not stream, `Run` returns an error when a commit fails or the commit times out, for example while the group coordinator is down. Streaming `ByKey` can also stop `Run` on a commit failure (guarantees 16 and 17). Run it under a supervisor that restarts it.
- With default reset and client logging, `Run` can be silent when retention deleted records before they were handled, when a topic does not exist, or when no broker is reachable at the start, and no dedicated alert is guaranteed. Alert on consumer group lag as well.

## [v0.5.0] - 2026-12-11

Pre-1.0 behaviour change: no exported identifier was removed or changed, but `Run` can now stop with an error where v0.4 continued (a log reset, an `OffsetCommit` cap below v1), and `ByKey` streams by default, which changes when commits happen, when and where `OnCommit` runs, and how a revoke or a shutdown ends a handler. See *Changed*.

### Added

- Streaming `ByKey`: a held key no longer blocks other keys or later polls, offsets are committed while records are handled, and a revoke or a shutdown drains for a bounded time. Contract guarantees 15 to 18.
- `Config.PartitionWindow` and `Config.DrainTimeout` for streaming `ByKey`. Negative values, and nonzero values with `ByPartition`, are rejected. Where `ByKey` streams, a `DrainTimeout` above `kgo.RebalanceTimeout` minus 20s makes `Run` return an error before handling anything. Where it keeps the batch behaviour (an eager balancer, `kgo.ServerSideBalancer`, an `OnPartitions*` callback in `ClientOpts`, or options replayed from another `Run`'s client) both are ignored and `Run` logs why once.
- `Hooks.OnWindowFull` and `Hooks.OnDrain`, with `WindowFullEvent` and `DrainEvent`, for streaming `ByKey`.
- `DrainReasonRevoked`, `DrainReasonLost` and `DrainReasonShutdown`, the values of `DrainEvent.Reason`.

### Changed

- **A start error for `OffsetCommit` below v1.** `Run` now returns an error before it handles anything, on every path, if `kgo.MaxVersions` in `ClientOpts` caps `OffsetCommit` below v1 or omits it, or if your `kgo.MinVersions` replaces offsetkeeper's `OffsetCommit` v1 minimum without one (add `OffsetCommit` v1). v0 carries no member or generation, so a former owner's commit could not be fenced. Apache Kafka 4.x removed `OffsetCommit` v0 and v1. A broker that offers only v0 gets no commit and `Run` stops with a version error. A stricter `kgo.MinVersions` is kept.
- **`Run` stops on a log reset instead of continuing.** A backward reset reported by kgo (`*kgo.ErrDataLoss`) stops `Run` with an error that wraps it, even when `ctx` was just cancelled. Backward means `ResetTo` below `ConsumedTo` on the batch paths (the poll's records are not handled), and `ResetTo` below the larger of `ConsumedTo` and the next offset after the last record received where `ByKey` streams, also for a partition no longer owned (compared with `ConsumedTo` only). Where `ByKey` streams, any such report for a partition with uncommitted records, and any record whose offset does not rise above the last one received, stop `Run` too; that partition is sealed and nothing more of it commits. The error joins the first processing error with every reset. Reconcile the group's committed offsets before restarting. A commit that landed before kgo noticed the reset is not undone. Contract guarantee 19.
- **`ByKey` now streams** with the default client options (classic group protocol, cooperative balancers, no `OnPartitions*` callback in `ClientOpts`). Compared with v0.4:
  - Commits happen while records are handled, not after each poll batch. A background commit that fails with a retriable or membership error is retried instead of stopping `Run`; `OnCommit` fires more often, off `Run`'s goroutine.
  - A handler still running after `Config.DrainTimeout` (default `RebalanceTimeout` minus 20s) is abandoned at a revoke or shutdown; handler contexts are also cancelled when a partition is lost and shortly before a revoke's bound.
  - Commits are raw `OffsetCommit` requests. A commit error that franz-go would not retry, such as a first-read EOF, stops `Run`.
- `ByKey` on the batch path, without a `kgo.OnPartitionsAssigned` of yours: a new assignment now waits for the batch in hand.
- Tests: the v0.4 test `TestCommitHookReportsError` now has two cases, because the default `ByKey` path changed. The batch case keeps the v0.4 assertions (one `OnCommit`, at offset 3). The streaming case asserts only that every `OnCommit` carries the error: streaming commits as records settle, so their number and offsets are not fixed. The test's fake commit response now names the topic id too; without it an `OffsetCommit` v10 response has no result for the partition, which streaming retries.

## [v0.4.1] - 2026-12-04

### Fixed

- `Run` rejects a `Config.DLQTopic` over 249 bytes at start, instead of failing at the first dead letter, and names `Config.Group` when it is over 16382 bytes (kgo's client-side limits).
- Docs: the shutdown wait for an unanswered group join is retried until `SessionTimeout` has passed, so lowering `kgo.RebalanceTimeout` alone, as previously suggested, does not shorten it accordingly.

## [v0.4.0] - 2026-12-03

### Added

- CLI: `-tls-ca`, `-tls-cert` and `-tls-key` (mutual TLS) and `-tls-server-name`; any of them turns TLS on.
- CLI: SASL with `-sasl-mechanism plain|scram-sha-256|scram-sha-512` and `-sasl-user`. The password comes from `OFFSETKEEPER_SASL_PASSWORD` or `-sasl-password-file`, never from a flag value. `plain` without TLS is refused unless `-sasl-allow-plaintext` is given.
- CLI: on stderr, the password (as is or Go-quoted, not other encodings) is replaced with `[redacted]`, and with SASL the text a broker adds to a Kafka error is dropped.
- CLI: a warning when the password file or client key is readable by group or others.
- CLI: connection errors say which flags to check (credentials, mechanism, untrusted or misnamed certificate, missing client certificate).
- `test/oracle`: a reference model of the delivery contract that checks every recorded run (handler starts and returns, DLQ acks and commits as seen on the wire, broker offsets), with fault scenarios for lost commit replies, a crash after the DLQ ack, revocation and eviction, on both orderings. 56 fixtures, 28 of them known-bad histories it must reject.
- `examples/`: silent-commit, slow-key, poison-pill and an OpenTelemetry hooks recipe.
- Releases attach `offsetkeeper` CLI binaries (linux, darwin, windows; amd64, arm64) with SHA-256 checksums and build provenance, an OpenSSF Scorecard workflow, and CodeQL analysis on every push and PR.

### Changed

- CLI: errors no longer repeat command-line text that may be a misplaced password: positional arguments are counted, a malformed value names only its flag, and an unknown flag is given by position.
- CLI: TLS connections require TLS 1.2 or newer (Go's current default, now set explicitly).

## [v0.3.0] - 2026-12-03

### Added

- `Config.Ordering` (`ByPartition`, the default, or `ByKey`): with `ByKey`, records of one partition with different keys run in parallel inside each poll batch, and records with the same key run one at a time in offset order while the member owns the partition. The commit stays the contiguous settled prefix per partition.
- `Config.MaxConcurrency`: bounds handler calls running at once in a `Run` with `ByKey` (default 64).
- `Config.Hooks` with `OnSettled`, `OnRetry` and `OnCommit` observers and their event types.
- Contract guarantees 9 to 14 and their tests.
- `docs/IDEMPOTENCY.md`: a deduplication and progress-tracking recipe, including the second dead letter a crash between the DLQ ack and the commit produces.
- Tested: the KIP-848 consumer group protocol (`kgo.ServerSideBalancer()` in `Config.ClientOpts`) on Apache Kafka 4.4.0, with `ByPartition` and with `ByKey` (batch mode). Other brokers and versions are unverified.

### Changed

- Docs: README rewritten for first-time readers (diagram, comparison, FAQ, compatibility); package doc tightened.

### Known issues

- Not new, now documented (CONTRACT 5 and "Not promised"): if a cooperative rejoin stays in flight for more than 10s while a batch commits, `Run` returns `commit: context deadline exceeded`, even on a healthy cluster. The batch is redelivered.

## [v0.2.2] - 2026-12-02

### Fixed

- Docs: v0.2.1's about 17s shutdown bound does not hold while a group join or sync is in flight; CONTRACT 6 and the Run godoc now say so.

### Security

- franz-go v1.22.4 (upstream security fixes; govulncheck reports no called vulnerability in offsetkeeper).

## [v0.2.1] - 2026-11-28

### Fixed

- `Run` no longer stalls 50-70s at shutdown when the broker is unreachable: the group leave is bounded at 5s, so `Run` returns about 17s after the cancel (10s commit + 5s leave + kgo's close).

## [v0.2.0] - 2026-11-28

Pre-1.0 breaking release: the import path changed.

### Changed

- **BREAKING:** the library moved from the module root to `offsetkeeper/`. Change `import "github.com/AynSiddiqui/offsetkeeper"` to `import "github.com/AynSiddiqui/offsetkeeper/offsetkeeper"` and run `go get github.com/AynSiddiqui/offsetkeeper/offsetkeeper`; `offsetkeeper.X` calls are unchanged. The CLI install path is unchanged.
- `CONTRACT.md`, `CONTRIBUTING.md`, `STYLE.md`, `SECURITY.md` and `CODE_OF_CONDUCT.md` moved into `docs/`; update links to them.

## [v0.1.0] - 2026-11-20

First release.

### Added

- `Run`: a Kafka consumer runtime on franz-go with at-least-once delivery, in-order handling per partition, bounded retries with capped backoff, and a dead-letter queue whose write is acked before the source offset is committed. It never commits past an unsettled record.
- `Config` validation: required fields, no empty broker or topic names, and no `DLQTopic` that is also consumed.
- `Permanent` to skip retries. Handler panics and `runtime.Goexit` count as failures. Each handler attempt gets its own copy of the record, so a handler cannot move the committed offset.
- DLQ records keep the source key, value and headers and add `offsetkeeper.*` headers; the error text is capped at 4 KiB, and each dead-letter is logged at `Warn`.
- `Publisher`: an acknowledged producer on franz-go defaults (acks=all, idempotent) that rejects nil records.
- `offsetkeeper dlq list` (streams rows, escapes free text) and `offsetkeeper dlq replay` (one record, or every record not yet replayed), with `-tls` and a 15s connection check.
- `CONTRACT.md`, with a named test for every guarantee. Contract and edge-case suites run on kfake, Apache Kafka and Redpanda.

[Unreleased]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.6.0...HEAD
[v0.6.0]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.5.0...v0.6.0
[v0.5.0]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.4.1...v0.5.0
[v0.4.1]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.4.0...v0.4.1
[v0.4.0]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.3.0...v0.4.0
[v0.3.0]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.2.2...v0.3.0
[v0.2.2]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.2.1...v0.2.2
[v0.2.1]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.2.0...v0.2.1
[v0.2.0]: https://github.com/AynSiddiqui/offsetkeeper/compare/v0.1.0...v0.2.0
[v0.1.0]: https://github.com/AynSiddiqui/offsetkeeper/releases/tag/v0.1.0
