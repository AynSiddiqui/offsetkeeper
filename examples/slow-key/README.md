# Slow key: ByPartition versus ByKey

One partition, 64 keys, every `hot-0` record takes 200 ms. Needs Go 1.26+, no Docker. From the repository root:

```bash
go run ./examples/slow-key
```

```text
640 records, 64 keys, 1 partition; hot-0 takes 200ms per record, others 2ms (kfake)
ByPartition  3.34s   191 msg/s  other-key records done in first 200ms: 0  hot-0 offsets [0 64 128 192 256 320 384 448 512 576] in order: true
ByKey        2.00s   319 msg/s  other-key records done in first 200ms: 492  hot-0 offsets [0 64 128 192 256 320 384 448 512 576] in order: true
ByKey still waits for the whole poll batch: the second batch starts only after hot-0 finishes the first.
```

An illustration on one machine and an in-process broker, not a benchmark. "In order" also means no two `hot-0` calls overlapped.
