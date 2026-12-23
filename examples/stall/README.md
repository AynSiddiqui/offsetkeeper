# Stall: see a stalled commit from outside the library

A consumer that stops committing leaves a gap between what the handler saw
and what the broker durably holds. This example observes that gap without
changing the library and without guessing past its evidence.

The shape, in the order the code does it:

1. **Wrap the handler** (`Tracker.Wrap` in `tracker.go`). Every handler entry
   opens an attempt identified by an incrementing id assigned under the
   mutex, so two attempts of one record never collide, even when their
   clocks read the same time. `defer` closes the entry, so a panicking or
   `Goexit`'ing handler removes its own entry and keeps its meaning.
   Two bounds stop growth: `MaxOpen` (default 1024) caps the open attempts;
   `maxPartitions` caps the distinct partitions the counters, the read
   history and the open attempts share. Attempts past `MaxOpen` still run.
   `Dropped` counts the refused events and reads: events and reads for
   partitions past the cap, and attempts past `MaxOpen`; a refused attempt on
   a tracked partition also counts on its line.
2. **Count hooks** (`Tracker.Hooks`). `OnSettled`, `OnRetry` and `OnCommit`
   are counted per partition and composed with the caller's own hooks, which
   keep running. No histories, no diagnosis engine: counters only, and a
   failed commit is counted, never judged.
3. **Snapshot** (`Tracker.Snapshot`). The caller's loop calls it; it reads
   the end offsets (`ListEndOffsets`) and the group checkpoints
   (`FetchOffsetsForTopics`, which answers `none` for every partition with
   no saved checkpoint - never committed, expired or deleted) with a client
   built from the config's brokers and `ReadOpts` - the caller's `ClientOpts`
   stay with the consumer, so a group callback there cannot disable the
   reads, and TLS and SASL users must put those options in `ReadOpts` - each
   read under its own 5s timeout. It returns facts per partition with a known fact - hook
   counts, read history or an open attempt - including hook-only partitions
   whose reads never succeeded: open attempts with their ages, the counters,
   the checkpoint and end offset, and the lag only where both reads are fresh
   and the group has a checkpoint; the lag covers every partition of the
   topics, including those owned by other group members. Everywhere else it
   says `unknown` and ages the time of the last good read. It never states a
   cause and never promises anything about redelivery. The tracker lock is
   held only to copy state and sample the clock; all output happens outside
   it, in the caller.
4. **Print signals** (`printSnapshots` in `main.go`). One line per partition
   with a relevant fact, in topic then partition order: an open attempt, a
   failed commit, facts the bounds refused, a read that aged past its last
   good read, a checkpoint of none with the end ahead, or a checkpoint behind
   the end. A partition without one prints nothing: absence of events is not
   a stall.

The demo hangs one partition's handler and lets the snapshots age it:

```bash
cd examples/stall
go run .
```

```text
2026-12-23T06:19:10+05:30 stall-demo/0: open=offset 0 age 500ms checkpoint=none end=2 lag=unknown settled=0 retried=0 commit-events=0 commit-failed=0 dropped=0
run ended; dropped facts: 0
```

`commit-events` counts commit events, never offsets: it says how many commit
attempts succeeded, not what they committed.

## The stall table

| Symptom | Facts you see | What you cannot know | Safe next step |
|---|---|---|---|
| Commit stops while records flow | An open attempt aging; checkpoint frozen or none; end fresh; `lag` when a checkpoint exists | What the handler waits on, and whether the stall is in the handler or downstream of it | Inspect what the handler calls; do not restart on this evidence alone |
| Checkpoint behind the end, no open attempt | `lag` above 0; counters static or `settled` rising without `commit-events` | Why the commit has not moved: a lower unsettled offset, a commit in flight, lost ownership, or a terminal transaction marker counted in the end offset, which gives a caught-up consumer of a transactional topic a small lag | Read the group checkpoint before acting; never replay on this evidence |
| Checkpoint none, end ahead, no open attempt | `checkpoint=none`; `end` fresh above 0; `open=none` | Whether the group ever committed - `none` also covers an expired or deleted checkpoint - and whether a consumer is meant to be running | Check whether a consumer is running; read the group checkpoint before concluding records were never consumed |
| `commit-failed` above 0 | The count of failed commit attempts | Whether any failed commit was applied: the outcome may be ambiguous | Read the group checkpoint before intervening |
| Reads failing | `unknown` with the time of the last good read | Any current broker state | Fix connectivity; treat the last good times as stale, the values as unknown |
| `Dropped` above 0 | The count of refused events and reads: events and reads for partitions past the cap, and attempts past `MaxOpen` (per partition as `dropped`) | How many attempts are open beyond the bound, or which partitions were refused | Raise `MaxOpen` or the partition cap; treat the facts as incomplete |

The table is the whole diagnosis surface: the example prints facts, and the
table names what each fact does and does not prove. One read coupling to
know: the checkpoint read covers every topic in a single call, and one
topic's error fails that whole call, so a single failing topic ages every
checkpoint, not only its own. There is no cause engine and no promise about
redelivery anywhere in the code.

## Redaction

Record keys, values, error text and panic values never reach a line. The
example hands `offsetkeeper.Run` a logger that drops the `err` and `panic`
attributes (`redactHandler` in `main.go`) at every handler entry point and
every depth - records, attributes bound with `With`, and groups nested in
either - because the library logs handler errors and recovered panic values
there; the demo reports failure with a fixed line, never the error text.
`Tracker` never stores an error: hooks count events, and the wrapper never
touches the handler's error.

## Tests

`go test -race ./...` runs against kfake, no Docker, no `time.Sleep`: hung
handler, panic and `Goexit` cleanup, overlapping attempts of one record, the
attempt-id counter, the attempt age never negative under contention, both
reads failing (injected, and via `ReadOpts`), group callbacks in `ClientOpts`
leaving the reads alive, a group with no saved checkpoint reading
`checkpoint=none`, stale lag showing `unknown`, the printed line per
stall-table row, the hook-only partition, the shared partition cap under
churn and a refused partition never shown with `dropped=0`, no leak through
the real logger, redaction of bound, grouped and nested-group attributes, the
failure line, the bound reached, and the quiet healthy control with hook
composition. Each test has one executed mutant that fails it.

## Caveats

Verified against kfake only; not run against a real broker, and the human
"5 faults in 60 seconds" drill has not been performed. Nothing here claims
a real-broker result.
