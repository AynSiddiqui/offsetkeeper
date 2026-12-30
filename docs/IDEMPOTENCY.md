# Idempotent handlers and tracking progress

Delivery is at-least-once ([CONTRACT.md](CONTRACT.md) guarantee 1). A handler
sees a record again after a crash, a failed commit, a rebalance that evicts the
member, a replay, or, with `ByKey`, a restart after the record settled beyond an
unsettled one.

## Deduplicate in the same transaction as the effect

Take the ID from the event itself: a header or value field your producer sets.
`topic/partition/offset` identifies a redelivery but not a replay, which writes
the record again at a new offset. The Kafka key is not a message ID either.

```go
func handle(db *sql.DB) offsetkeeper.Handler {
	return func(ctx context.Context, r *kgo.Record) error {
		id, err := eventID(r) // yours: read the producer's ID
		if err != nil {
			return offsetkeeper.Permanent(err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback() // no-op after Commit
		res, err := tx.ExecContext(ctx, `INSERT INTO processed (id) VALUES ($1) ON CONFLICT DO NOTHING`, id)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return err // n == 0: already done, nil settles it
		}
		if err := apply(ctx, tx, r.Value); err != nil { // yours: the effect
			return err
		}
		return tx.Commit()
	}
}
```

An effect outside the database (an HTTP call, a mail) needs the receiver to
accept `id` as an idempotency key. Keep processed IDs at least as long as a
record can come back: topic retention, including the DLQ's if you replay.

## The dead-letter queue can hold duplicates

The DLQ write is acked before the source offset is committed. A crash between
the two redelivers the record, which fails again and is dead-lettered a second
time. Both dead letters carry the same `offsetkeeper.source.topic`,
`offsetkeeper.source.partition` and `offsetkeeper.source.offset` headers.
`offsetkeeper dlq replay` does not deduplicate them: it replays both, and the
handler's ID check above is what makes that harmless.

## Progress

Only a commit is progress that survives a restart. `OnSettled` is not: with
`ByKey` a settled record can sit beyond an unsettled one.

```go
cfg.Hooks.OnCommit = func(e offsetkeeper.CommitEvent) {
	if e.Err != nil {
		commitErrors.Add(1) // the offset below was only attempted
		return
	}
	progress.Store(fmt.Sprintf("%s/%d", e.Topic, e.Partition), e.Offset) // next offset to read
}
```

The work that fires a hook waits for it, so hooks must not block: count or
store, export elsewhere. A growing `GapWait` means settled records are waiting
behind a slow key. Nothing is committed past an unsettled record (and on the
batch paths nothing at all while a batch is running), so alert on consumer
group lag from the broker rather than on the absence of events. `Run` returns on
a record it cannot settle, on a failed commit and on a consumer error that does
not heal; run it under a supervisor that restarts it with a delay. The exception
is an error that matches `offsetkeeper.ErrLogReset`: reset the group's offsets
first ([guarantee 24](CONTRACT.md)).
