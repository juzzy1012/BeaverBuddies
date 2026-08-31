# Multiplayer reliability test strategy

The automated suite is intentionally transport- and game-runtime-independent so
the synchronization backend can be exercised on every pull request without a
Steam client or Timberborn installation. The full game and Steam configurations
are also built locally before release.

## Invariants

- A frame is delivered completely and in order, or its peer is disconnected.
- Invalid authoritative data is fatal; no deterministic event is silently lost.
- Every epoch is bound to one checkpoint, and checkpoint bytes contribute to the
  same hash on the host and every client.
- Setup is ordered as map, state, initialization, queued events, then an explicit
  synchronization-complete marker.
- A client cannot become ready for another socket or before setup is complete.
- One slow, malformed, or flooding peer cannot stall or exhaust the host.
- Event authorization order, broadcast order, and hash order are identical.
- Start, close, disconnect, timeout, and reconnect completion are one-shot state
  transitions.
- Reconnect attempts have generation checks and an immutable absolute deadline.
- Map archives are bounded and checked structurally, by path, expanded size,
  compression ratio, entry data, and CRC before scene teardown.

## Automated coverage

The fast suite contains table-driven, fault-injection, concurrency, loopback,
state-model, and deterministic fuzz cases for:

- strict gzip/UTF-8 handling, expansion limits, corruption, and truncation;
- fragmented byte-stream reads, hostile return counts, EOF at every boundary,
  argument contracts, and atomic concurrent frame writes;
- event schema validation, stable ordering, hash convergence, map binding,
  queue bounds, body/header deadlines, and observer isolation;
- simultaneous initial clients, late-join retry coordination, socket-bound ready
  credentials, pre-ready input rejection, immutable broadcasts, slow-client
  isolation, ready timeouts, maximum clients, and shutdown during setup;
- counted wait queues, packet byte streams, multi-listener fallback and shutdown,
  IPv4/IPv6 TCP, large transfers, blocked-read cancellation, and connect/close
  races;
- reconnect backoff/deadline/generation models and concurrent one-shot completion;
- valid, corrupt, hostile, oversized, traversing, duplicate, high-ratio, and
  randomized ZIP checkpoint corpora.

The harness shuffles cases on each repeat and prints the exact seed for replay.
CI runs ten repeats for every Windows/Linux and Debug/Release combination. The
scheduled soak runs 250 repeats for two seeds on both operating systems.

## Commands

```bash
# One complete deterministic pass
dotnet run --project TimberNet.IntegrationTests/TimberNet.IntegrationTests.csproj -c Release

# Repeated shuffled stress
dotnet run --project TimberNet.IntegrationTests/TimberNet.IntegrationTests.csproj -c Release -- --repeat 100 --seed 20260809

# Focused reproduction
dotnet run --project TimberNet.IntegrationTests/TimberNet.IntegrationTests.csproj -c Release -- --filter reconnect --seed 20260809 --ordered
```

## Release-only manual gates

Automated CI cannot substitute for the final two-machine test because it cannot
launch two Steam accounts and two Timberborn instances. Before publishing a
release, run a host/client soak over both TCP and Steam that covers initial join,
several hours of play, forced disconnect/reconnect, a running-session late join,
host cancellation, client cancellation, and return-to-menu cleanup. Compare
checkpoint hashes and deterministic hashes after every reload.
