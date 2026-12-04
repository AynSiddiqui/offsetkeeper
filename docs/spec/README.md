# Streaming ByKey (v0.5, not yet implemented): bounded TLC model
**Modelled:** group generation, member id, assignment and checkpoint; classic cooperative rebalance (join, sync, callbacks);
a per-partition ledger of at most W; key lanes; the set of draining eras; prefix commit with ack gate and fence; commits
applied, rejected, reply lost or late; revoke drain, abandon, Lost, expiry, crash, takeover; shutdown (drain, commit, leave).

**Not modelled:** retries and the DLQ (one running step, then settle), DLQ failure, Goexit, held records and memory, pause,
MaxConcurrency, hooks, topic identity, partial errors, offset gaps, KIP-848, static membership, time, liveness, and a commit
call still running after its local wait (a timeout frees the committer at once). A new era reads its base inside onAssigned.
Except with `NoFIFO`, a newer commit from a member id voids its older timed-out ones.

| Config | Bounds | Expected |
|---|---|---|
| `Streaming.cfg` | 2 members, 1 partition, keys <a,a,b,nil>, W=2, 4 generations, 2 ids each, 2 expiries, 1 crash, 1 timeout, 1 shutdown | no error |
| `BrokenFence.cfg` | as Streaming, `Fence=FALSE` | `NoOldOwnerRewind` violated |
| `BrokenChain.cfg` | 1 member, 3 ids, no crash, timeout or shutdown, `BrokenChain=TRUE` | `SameKeyOneAtATimeInOffsetOrder` violated; no error with `FALSE` |
| `SilentRejoin.cfg` | as Streaming, no crash, timeout or shutdown, `SilentRejoin=TRUE` | `CheckpointMonotonic` violated |
| `NoFIFO.cfg` | as Streaming, 1 expiry, no crash, `NoFIFO=TRUE` | no error; `CheckpointMonotonic` and `ReplayBound` are left out because both fail |

Run from this directory (the one-member symmetry warning in `BrokenChain.cfg` is harmless):

    TLA=~/.local/opt/tla   # holds jdk/ and tla2tools.jar
    $TLA/jdk/bin/java -XX:+UseParallelGC -Xmx5g -cp $TLA/tla2tools.jar tlc2.TLC \
      -workers auto -metadir "$(mktemp -d)" -config Streaming.cfg Streaming.tla
**CI:** [`spec.yml`](../../.github/workflows/spec.yml) runs every row (and `BrokenChain` with `FALSE`) when this directory changes.
**Local evidence (2026-12-04):** the three "violated" configs fail as listed; `BrokenChain` with `FALSE` passes (142,056 distinct
states), as does a reduced Streaming (1 expiry, no crash or timeout; 15,306,237). Ack gate off passed on those reduced bounds only
(an earlier run). **`NoFIFO.cfg` is unverified** (25.6M distinct states, no violation, not completed); **full `Streaming.cfg` was not run.**

Tools: Temurin 21.0.13.1+2 x64, `OpenJDK21U-jdk_x64_linux_hotspot_21.0.13.1_2.tar.gz`, sha256 `bb8a93f9ae6e7a693b2b721e85dbeff26ae1a77447985a8d7afcdd9c7cf6222e`;
tla2tools.jar v1.7.4 (TLC 2.19), sha256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`.
