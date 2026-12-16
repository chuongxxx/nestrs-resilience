# nestrs-resilience

Nestrust Rust source for this integration.

## Rolling circuit for Opossum-style outbound calls

The existing `ResiliencePolicy` consecutive-failure breaker is unchanged.
Use `OpossumCircuitRegistry` when migrating a named outbound circuit from
Opossum 5.0.1. Share one registry for the lifetime of the application
(e.g. as an explicit Nest value provider); do not reconstruct it per request:

```rust,ignore
let breakers = OpossumCircuitRegistry::default();
let called_service = breakers.register("outbound-provider", OpossumCircuitOptions {
    timeout: Duration::from_secs(8),
    ..Default::default()
})?;
let outcome = called_service.execute(|| async {
    client.call_once().await
}).await;
// Match Action(error), Timeout, or Open (including a busy half-open probe).
```

First successful configuration wins per exact name; each circuit owns its
state. Use a bounded, application-defined set of names. By default the action
deadline is 5 seconds, the rolling window is 10 seconds in 10 buckets,
the error rate must be strictly above 50%, and the reset period is 30 seconds.
The next call after the reset can acquire exactly one half-open probe.
A successful probe closes the circuit; a failed or dropped probe reopens it.
Old in-flight actions cannot overwrite a newer breaker generation. Snapshot
counts are refreshed from the rolling buckets on access and record attempted
calls (including fast rejections) and failed/timed-out actions.
No background timer or external connectivity is needed for phase progression.

`execute_or_else` optionally calls a caller-supplied fallback once on a typed
error; its result does not affect breaker statistics. Neither operation
retries automatically. A local timeout drops the Rust action future but cannot
undo work already accepted by a remote service; retain application-level
idempotency for side-effecting requests.

This is not a full Opossum API. Event subscriptions, full stats and latency
percentiles, capacity/error filters, warm-up, response caching, explicit health
checks, and background lifecycle callbacks are not provided. Use
`snapshot()` for phase, rolling fires/failures and probe status.

```sh
cargo test --locked --all-features --all-targets
cargo package --locked
```

The test suite exercises synthetic operations, including an isolated loopback
socket. The upstream main workflow uses crates.io Trusted Publishing only
after verification.
