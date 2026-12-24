# Design principles: go-moex

The invariants are in [AGENTS.md](../AGENTS.md); this page names the boundaries to preserve.

## Layering

- Follow the [root client](../client.go) to the [FORTS section](../forts/client.go). Verify the transport for the requested operation: [ISS](../internal/iss/) handles reference and historical data, [FIX](../internal/fix/) handles order flow, and [SIMBA](../internal/simba/) provides market data.
- Keep wire encoding, session recovery and venue-specific null values in the relevant transport. Keep FORTS mapping in [forts](../forts/). Do not infer the available products or methods from a roadmap.

## Contract

- Preserve side mapping and the difference between absent and zero price or quantity.
- Distinguish [feed-level recovery](../forts/feed.go) from [per-instrument RptSeq handling](../forts/booksession.go). An unresolved RptSeq gap invalidates the instrument's [local book](../orderbook/). Never publish a partial recovery as a complete snapshot.
- Use [project notes](handoff.md) to locate decisions. Verify them against the active implementation and fixtures before changing behaviour.

## Hot path

- Keep the transport allocation-conscious. Local fixtures do not establish colocation latency or live exchange connectivity; do not confuse parser time with network time.
- Do not add reflection or allocations to hot paths; measure before and after under identical conditions.
