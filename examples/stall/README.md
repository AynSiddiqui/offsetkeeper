# Stall: explain a stalled commit before the gap closes

A consumer that stops committing leaves a gap between what the handler saw and
what the broker durably holds. This example diagnoses the gap while it is open,
without changing the library and without guessing past its evidence.

The engine (`engine.go`, `diag.go`) wraps `cfg.Handler` in a bounded,
concurrency-safe tracker (open attempts with ages, returned outcomes, bounded
settled rings), records the library's existing `Hooks`, and reads the broker
end offset (`ListEndOffsets`) and the group checkpoint (`FetchOffsets`) with a
client independent of the consumer. Each read reports its own failures and
ages its last known value. Every tick it prints one line per partition with a
signal, plus a lifecycle line when the run starts and ends.

The recipe, in the order the code does it:

1. Wrap the handler. `Engine.wrap` counts handler entries and returns; the
   wrapper never stores the handler's error, and the tracker is bounded
   (`maxOpen`, default 1024; rings of 32 settles and 8 outcomes) so a long
   stall cannot grow memory. Hitting a bound is itself reported
   ("observations incomplete").
2. Record the hooks. `Hooks()` wires `OnSettled`, `OnRetry`, `OnCommit`,
   `OnWindowFull` and `OnDrain` into per-partition state. `OnCommit.Err` is
   kept as a failure marker only: a failed commit is ambiguous on every path
   and is never called unapplied.
3. Read the broker independently. `reads.go` reads end offsets and checkpoints
   with its own `kgo.Client`. A failed read never overwrites the last known
   value; it marks the failure so the line can age it (`read-failed(stale=…)`).
4. Diagnose conservatively. `diagnose` prints a line only for signals the
   observations prove, and says `unknown` where the evidence cannot separate
   causes. Record keys, values and raw error text never reach a line.

Run it (its own module, in-process kfake, no Docker; Go 1.26+):

```bash
cd examples/stall
go run .
```

The demo stalls one partition's handler and lets a second partition's settled
records wait on the same batch, so the batch barrier holds the healthy
partition's commit with it:

```text
started: group=stall-demo-group topics=stall-demo tick=500ms stall-after=1s max-open=1024
2026-12-23T03:20:58+05:30 stall-demo/1: committed=none checkpoint=none end=2 lag=? idle=1.498s open=offset 0 age 1.498s attempts 1 | handler open at offset 0 for 1.498s (attempt 1): what it waits on and whether the stall is here: unknown | action: inspect what the handler waits on downstream
2026-12-23T03:20:58+05:30 stall-demo/0: committed=none checkpoint=none end=2 lag=? idle=1.498s open=none | settled at offset 1 at 2026-12-23T03:20:57+05:30 without a confirmed commit: unknown why - a lower offset unsettled, the batch commit still running, or ownership lost | action: read the group checkpoint before intervening
Run ended cleanly; confirmed commits: stall-demo/0=2,stall-demo/1=1; open handlers at end: 0 (still running or abandoned: unknown)
```

A genuinely quiet healthy run - one that keeps up and prints nothing but its
lifecycle lines - is `TestQuietHealthyControl`.

## What a line may and may not claim

- An open handler entry is direct evidence a handler is running; what it waits
  on, and whether the stall is in the handler or downstream, stays unknown.
- No `OnRetry`/`OnSettled` event does not prove a first attempt is open: it may
  be queued work, no fetched record, or a DLQ write after `MaxAttempts=1` or
  `Permanent`. The line says the stage is unknown.
- A settle without a confirmed commit does not prove a batch barrier: a lower
  gap or lost ownership fit too. The line joins the settle with any open handler
  below it and otherwise says unknown why.
- A failed commit is ambiguous: it may or may not have been applied. The action
  is to read the group checkpoint, never to replay on this evidence.
- A checkpoint ahead of this consumer's last confirmed commit may belong to
  another member; ownership stays unknown.
- Read failures age the last known value and say durable progress is unknown.

## Tests

`go test -race ./...` runs the fault cases against kfake (fault injection
copies the `ControlKey` technique from `offsetkeeper/reset_test.go`): hung
first call, long backoff, unanswered DLQ write, `Permanent` with and without a
DLQ, ambiguous commit error, batch barrier, log reset, empty partition,
same-partition gap, reassignment with unknown ownership, checkpoint read
failure, the quiet healthy control, and the bounded tracker. Tests poll to a
deadline - no `time.Sleep` - and assert only what the printed output can prove.

## Caveats

The example is verified against kfake only; it has not been run against a real
broker, and the human "5 faults in 60 seconds" drill has not been performed.
Nothing here claims a real-broker result.
