# Stall: see a stalled commit from outside the library

A consumer that stops committing leaves a gap between what the handler saw
and what the broker durably holds. This example observes that gap without
changing the library and without guessing past its evidence.

The shape, in the order the code does it:

1. **Wrap the handler** (`Tracker.Wrap` in `tracker.go`). Every handler entry
   opens an attempt keyed by topic, partition, offset and start time, so a
   redelivery or a superseded owner's attempt never overwrites a live one.
   `defer` closes the entry, so a panicking or `Goexit`'ing handler removes
   its own entry and keeps its meaning. The bound (`MaxOpen`, default 1024)
   stops growth: attempts past it still run but are counted by `Dropped` and
   never tracked.
2. **Count hooks** (`Tracker.Hooks`). `OnSettled`, `OnRetry` and `OnCommit`
   are counted per partition and composed with the caller's own hooks, which
   keep running. No histories, no diagnosis engine: counters only, and a
   failed commit is counted, never judged.
3. **Snapshot** (`Tracker.Snapshot`). The caller's loop calls it; it reads
   the end offsets (`ListEndOffsets`) and the group checkpoints
   (`FetchOffsets`) with a client built from the config's brokers and
   `ClientOpts`, so TLS and SASL carry over, under its own 5s timeout. It
   returns facts per partition: open attempts with their ages, the counters,
   the checkpoint and end offset, and the lag only where both reads are fresh
   and the group has a checkpoint. Everywhere else it says `unknown` and
   ages the time of the last good read. It never states a cause and never
   promises anything about redelivery. The tracker lock is held only to copy
   state; all output happens outside it, in the caller.
4. **Print signals** (`printSnapshots` in `main.go`). One line per partition
   with an open attempt older than `stallAfter`. A partition without one
   prints nothing: absence of events is not a stall.

The demo hangs one partition's handler and lets the snapshots age it:

```bash
cd examples/stall
go run .
```

```text
2026-12-23T04:10:22+05:30 stall-demo/0: open=offset 0 age 1.5s checkpoint=none end=2 lag=unknown settled=0 retried=0 committed=0 commit-failed=0
run ended; untracked attempts: 0
```

## The stall table

| Symptom | Facts you see | What you cannot know | Safe next step |
|---|---|---|---|
| Commit stops while records flow | An open attempt aging; checkpoint frozen; end ahead; `lag` growing | What the handler waits on, and whether the stall is in the handler or downstream of it | Inspect what the handler calls; do not restart on this evidence alone |
| Checkpoint behind the end, no open attempt | `lag` growing; counters static or `settled` rising without `committed` | Why the commit has not moved: a lower unsettled offset, a commit in flight, or lost ownership | Read the group checkpoint before acting; never replay on this evidence |
| `commit-failed` above 0 | The count of failed commit attempts | Whether any failed commit was applied: the outcome is ambiguous on every path | Read the group checkpoint before intervening |
| Reads failing | `unknown` with the time of the last good read | Any current broker state | Fix connectivity; treat the last good times as stale, the values as unknown |
| `Dropped` above 0 | The count of attempts the bound refused | How many attempts are open beyond the bound | Raise `MaxOpen`; treat the open facts as incomplete |
| Checkpoint ahead of your commits | A fresh checkpoint above what this consumer committed | Ownership: another member may have committed | Read the group and the checkpoint before acting |

The table is the whole diagnosis surface: the example prints facts, and the
table names what each fact does and does not prove. There is no cause engine
and no promise about redelivery anywhere in the code.

## Redaction

Record keys, values, error text and panic values never reach a line. The
example hands `offsetkeeper.Run` a logger that drops the `err` and `panic`
attributes (`redactHandler` in `main.go`), because the library logs handler
errors and recovered panic values there; the demo reports failure with a
fixed line, never the error text. `Tracker` never stores an error: hooks
count events, and the wrapper never touches the handler's error.

## Tests

`go test -race ./...` runs against kfake, no Docker, no `time.Sleep`: hung
handler, panic and `Goexit` cleanup, overlapping attempts of one record,
both reads failing, stale lag showing `unknown`, no leak through the real
logger and the failure line, the bound reached, the quiet healthy control
with hook composition, and the caller's `ClientOpts` reaching the reads.
Each claim has one executed mutant that fails its test; see the task report.

## Caveats

Verified against kfake only; not run against a real broker, and the human
"5 faults in 60 seconds" drill has not been performed. Nothing here claims
a real-broker result.