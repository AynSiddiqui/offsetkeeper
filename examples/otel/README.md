# OpenTelemetry from offsetkeeper hooks

[hooks.go](hooks.go) turns `Config.Hooks` into spans and metrics named after the OTel [messaging conventions](https://github.com/open-telemetry/semantic-conventions/tree/v1.45.0/docs/messaging) v1.45.0 (**status: Development**, names may change).
Copy it into your service. This is a separate module (offsetkeeper v0.3.0), so the library gains no dependency. No Docker:

```bash
cd examples/otel && go run .
```

```text
span process orders kind=consumer kafka.offset=0
span process orders kind=consumer kafka.offset=1
span process orders kind=consumer kafka.offset=2 error.type=_OTHER
span commit orders  kind=client   messaging.batch.message_count=3
metric messaging.client.consumed.messages count=3 unit={message}
metric messaging.process.duration count=3 unit=s
metric offsetkeeper.retries count=1 unit={retry}
```

Limits: hooks carry no context or headers, so spans have no producer link and handler spans do not nest under them; the commit span has no duration; handler errors are not exported. `messaging.client.consumed.messages` counts at settlement (semconv v1.45.0 counts on delivery), and `offsetkeeper.retries` is a custom metric.
