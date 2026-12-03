# Silent commit: a hand-rolled loop loses a record

The same 6 records, offset 3 always failing. Needs Go 1.26+, no Docker. From the repository root:

```bash
go run ./examples/silent-commit
```

```text
6 records, handling offset 3 always fails (in-process kfake broker)
hand-rolled  handled ok [0 1 2 4 5], committed 6, lost [3]
offsetkeeper handled ok [0 1 2], committed 3, lost []
hand-rolled mistake: it skipped failed offset 3 and marked a later record, so a restart never sees 3 again.
offsetkeeper (no DLQTopic): Run returned the error; a restart redelivers from offset 3.
```

The loop is [`naive` in main.go](main.go). A careful loop can avoid this; with a `DLQTopic`, offsetkeeper would dead-letter offset 3 and carry on.
