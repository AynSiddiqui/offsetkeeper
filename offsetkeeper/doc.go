// Package offsetkeeper is a Kafka consumer runtime for Go on franz-go with
// retries, a dead letter queue (DLQ) and at-least-once offset commits after
// processing. Records are handled in order within a partition (or, with
// Config.Ordering ByKey, in order within a key, distinct keys concurrently),
// and no offset is committed past a record that is unsettled: one still being
// handled, skipped, or failed. A failed record settles only when its
// dead-letter write is acked.
//
// The guarantees are in [docs/CONTRACT.md]; each one names the test that proves it.
//
// # How records are handled
//
// Run polls up to 500 records and groups them by partition. With the default
// ByPartition, one record of a partition is handled at a time, in offset
// order, and stops at the first record that is not settled (handled without
// error, or acked by the DLQ). With Config.Ordering set to ByKey, a
// partition's records are split into lanes by key: one goroutine per key hands
// its records to the Handler in offset order, so same-key order holds while
// this member owns the partition. Lanes run in parallel (at most
// Config.MaxConcurrency handler calls at once), and the commit is still the
// contiguous settled prefix of the partition.
//
// ByKey streams (see [ByKey] for when it cannot): there is no batch to wait
// for. Run keeps polling, a held record blocks only its own partition or key,
// each partition admits at most Config.PartitionWindow records (1000 by default
// with ByKey) that are not yet confirmed committed (one more poll can be held
// back beyond them), and settled prefixes are
// committed while records are handled. A revoke or a shutdown drains for at
// most Config.DrainTimeout (0 derives RebalanceTimeout minus 20s, at least 1s).
// Config.Hooks observes settlements, retries, commits, full windows, drains and
// the errors polls return.
//
// ByPartition streams only when Config.PartitionWindow is set, which makes the
// one record per partition a streaming lane; 0 keeps the batch path, with no
// handler cap and Config.MaxConcurrency, Config.DrainTimeout,
// Config.PartitionWindowBytes and Config.Progress rejected.
//
// Config.Progress optionally reports what blocks each streaming partition's
// commit while a Run goes (guarantee 21 in [docs/CONTRACT.md]).
//
// With an eager or server-side balancer, a partition callback of your own, or
// options replayed from another Run's client, the consumer keeps the batch
// behaviour: one goroutine per partition (one per key with ByKey) hands its
// records to the Handler in offset order and each lane stops at the first
// unsettled record, and when every goroutine is done Run commits the last
// record of each partition's contiguous settled prefix, then calls
// AllowRebalance and polls again. On cancel no new
// record is started, the settled prefix is committed and Run returns nil (or
// the commit error). If a record cannot be settled (no DLQ, or the DLQ write
// failed), the other partitions are cancelled, every partition's settled
// prefix is committed, and Run returns the error.
//
// A supervisor can restart Run after an error, with a delay, but not after one
// that matches [ErrLogReset]: the group's offsets must be reset first.
//
// Example:
//
//	err := offsetkeeper.Run(ctx, offsetkeeper.Config{
//		Brokers:  []string{"localhost:9092"},
//		Group:    "billing",
//		Topics:   []string{"invoices"},
//		DLQTopic: "invoices.dlq",
//		Handler: func(ctx context.Context, r *kgo.Record) error {
//			return process(ctx, r.Value) // nil settles; an error retries, then dead-letters
//		},
//	})
//
// [docs/CONTRACT.md]: https://github.com/AynSiddiqui/offsetkeeper/blob/main/docs/CONTRACT.md
package offsetkeeper
