# Compatibility

Exact compatibility matrix for `offsetkeeper` across broker and version, group protocol (`classic` vs `KIP-848`), `Config.Ordering`, and Go version.

## Status definitions

- **tested** — Verified by a passing CI job in [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) or recorded local test run.
- **documented** — Stated in repository documentation or code comments without a dedicated CI tuple.
- **unknown** — Not tested here; no support claim is made.

From v0.5.0, `Ordering: ByKey` **streams** with the default client options. From v0.7.0, `Ordering: ByPartition` streams only when `Config.PartitionWindow` is set; with it 0 (the default) `ByPartition` stays **batch-scoped**, as through v0.6.0, with no handler cap and `Config.MaxConcurrency` and `Config.DrainTimeout` rejected. Both orderings remain batch-scoped in the fallback configurations listed in [`CONTRACT.md`](CONTRACT.md#streaming). On the batch path, a poll batch settles and commits before the next poll.

## Matrix

| Broker + version | Group protocol | Ordering | Go version | Status | Evidence / notes |
|---|---|---|---|---|---|
| `kfake` (`franz-go/pkg/kfake` in `go.mod`) | `classic` | `ByPartition` | `1.26.x` | **tested** | `ci.yml` job `test` (`go: 1.26.x`) |
| `kfake` (`franz-go/pkg/kfake` in `go.mod`) | `classic` | `ByPartition` | `1.27.x` | **tested** | `ci.yml` job `test` (`go: 1.27.x`) |
| `kfake` (`franz-go/pkg/kfake` in `go.mod`) | `classic` | `ByKey` (streaming, and the batch fallback) | `1.26.x` | **tested** | `ci.yml` job `test` (`go: 1.26.x`) |
| `kfake` (`franz-go/pkg/kfake` in `go.mod`) | `classic` | `ByKey` (streaming, and the batch fallback) | `1.27.x` | **tested** | `ci.yml` job `test` (`go: 1.27.x`) |
| `kfake` (`franz-go/pkg/kfake` in `go.mod`) | `KIP-848` | `ByPartition` | `1.27.x` | **tested** | Local `OFFSETKEEPER_GROUP_PROTOCOL=consumer` run of `TestConsumerProtocolProbe/ByPartition` (`go1.27.4`); not a CI job |
| `kfake` (`franz-go/pkg/kfake` in `go.mod`) | `KIP-848` | `ByKey` (batch) | `1.27.x` | **tested** | Local `OFFSETKEEPER_GROUP_PROTOCOL=consumer` run of `TestConsumerProtocolProbe/ByKey` (`go1.27.4`); not a CI job |
| `kfake` (`franz-go/pkg/kfake` in `go.mod`) | `KIP-848` | `ByPartition`, `ByKey` | `1.26.x` | **unknown** | Not run |
| Apache Kafka `4.4.0` (`apache/kafka:4.4.0`) | `classic` | `ByPartition` | `1.27.x` | **tested** | `ci.yml` job `kafka` |
| Apache Kafka `4.4.0` (`apache/kafka:4.4.0`) | `classic` | `ByKey` (streaming, and the batch fallback) | `1.27.x` | **tested** | `ci.yml` job `kafka` |
| Apache Kafka `4.4.0` (`apache/kafka:4.4.0`) | `KIP-848` | `ByPartition` | `1.27.x` | **tested** | `ci.yml` job `kafka-kip848` (`OFFSETKEEPER_GROUP_PROTOCOL=consumer`: full suite + `TestConsumerProtocolProbe/ByPartition`, verified locally on `go1.27.4`; v0.3.0 probe) |
| Apache Kafka `4.4.0` (`apache/kafka:4.4.0`) | `KIP-848` | `ByKey` (batch) | `1.27.x` | **tested** | `ci.yml` job `kafka-kip848` (`OFFSETKEEPER_GROUP_PROTOCOL=consumer`: full suite + `TestConsumerProtocolProbe/ByKey`, verified locally on `go1.27.4`; v0.3.0 probe) |
| Apache Kafka `4.4.0` (`apache/kafka:4.4.0`) | `classic`, `KIP-848` | `ByPartition`, `ByKey` | `1.26.x` | **unknown** | Real-broker CI jobs run `Go 1.27.x` only |
| Apache Kafka `3.9.2` (`apache/kafka:3.9.2`) | `classic` | `ByPartition` | `1.27.x` | **tested** | `ci.yml` job `kafka-3-9` (verified locally on `go1.27.4`) |
| Apache Kafka `3.9.2` (`apache/kafka:3.9.2`) | `classic` | `ByKey` (streaming, and the batch fallback) | `1.27.x` | **tested** | `ci.yml` job `kafka-3-9` |
| Apache Kafka `3.9.2` (`apache/kafka:3.9.2`) | `classic` | `ByPartition`, `ByKey` | `1.26.x` | **unknown** | Real-broker CI jobs run `Go 1.27.x` only |
| Apache Kafka `3.9.2` (`apache/kafka:3.9.2`) | `KIP-848` | `ByPartition`, `ByKey` | `1.26.x`, `1.27.x` | **unknown** | Not tested (KIP-848 is preview-only in 3.9.x and disabled by default) |
| Redpanda `v26.2.7` (`redpandadata/redpanda:v26.2.7`) | `classic` | `ByPartition` | `1.27.x` | **tested** | `ci.yml` job `redpanda` |
| Redpanda `v26.2.7` (`redpandadata/redpanda:v26.2.7`) | `classic` | `ByKey` (streaming, and the batch fallback) | `1.27.x` | **tested** | `ci.yml` job `redpanda` |
| Redpanda `v26.2.7` (`redpandadata/redpanda:v26.2.7`) | `classic` | `ByPartition`, `ByKey` | `1.26.x` | **unknown** | Real-broker CI jobs run `Go 1.27.x` only |
| Redpanda `v26.2.7` (`redpandadata/redpanda:v26.2.7`) | `KIP-848` | `ByPartition`, `ByKey` | `1.26.x`, `1.27.x` | **unknown** | Not tested |
| Other Kafka / wire-compatible brokers | `classic` | `ByPartition`, `ByKey` | `1.26.0+` | **documented** | `README.md` and `go.mod` (`franz-go v1.22.4`, `go 1.26.0`); other broker versions are not tested here |
| Broker lacking KIP-848 | `KIP-848` (`kgo.ServerSideBalancer()`) | `ByPartition`, `ByKey` (batch fallback) | `1.26.0+` | **documented** | [`internal/testenv/testenv.go`](../internal/testenv/testenv.go): `franz-go` falls back to classic without an error when the broker lacks KIP-848; untested |
| Any broker | `KIP-848` | `ByKey` (streaming) | `1.26.0+` | **not implemented** | `ByKey` keeps the batch path under `kgo.ServerSideBalancer()` ([`CONTRACT.md`](CONTRACT.md#streaming)) |

## Negotiated `OffsetCommit` version and recreated topics

Streaming Runs commit by topic id when `OffsetCommit` v10 is negotiated, and by topic name below that (streaming `ByKey` from v0.5.0; streaming `ByPartition` with `Config.PartitionWindow` from v0.7.0).

| Broker + version | Negotiated `OffsetCommit` | Evidence |
|---|---|---|
| Apache Kafka `4.4.0` | v10 | `TestCommitDoesNotCrossTopicRecreation` passes after the coordinator observes the new topic ID (single-broker local run) |
| Redpanda `v26.2.7` | v8 | the same test skips, reporting that the broker that answered the commit offers v8 (local run) |
| Apache Kafka `3.9.2` | v9 | the same test skips, reporting that the broker that answered the commit offers v9 (local run) |

**Below v10, a commit sent before `Run` has confirmed that a topic was deleted and recreated can move the recreated topic's committed offset.** A consumer that then starts from that offset skips the new topic's records below it. Confirmation takes a fetch error and a metadata answer, so it is not immediate. Once it is confirmed, `Run` starts no new commit for the topic until restarted; a commit by name that was already sent may still land. `kgo.MaxVersions` in `Config.ClientOpts` can lower the version on any broker, and a topic without an id is committed by name whatever the broker.

## How KIP-848 is verified

Passing `kgo.ServerSideBalancer()` in `Config.ClientOpts` opts a consumer into the KIP-848 consumer group protocol when the broker supports it, and `franz-go` falls back silently to the classic protocol when it does not.

When `OFFSETKEEPER_GROUP_PROTOCOL=consumer` is set, [`internal/testenv.GroupOpts`](../internal/testenv/testenv.go) appends `kgo.ServerSideBalancer()` to harness-managed runs, and `TestConsumerProtocolProbe` in [`offsetkeeper/group_protocol_test.go`](../offsetkeeper/group_protocol_test.go) runs both `ByPartition` and `ByKey`, asserting that:

- `ConsumerGroupDescribe` (API key 69) lists the active members with `type=1` and `assignor=uniform`.
- Classic `DescribeGroups` returns `GROUP_ID_NOT_FOUND` for the same group.

Tests that construct `offsetkeeper.Config` directly without `harness.NewEnv` remain on the classic group protocol during `OFFSETKEEPER_GROUP_PROTOCOL=consumer` runs.
