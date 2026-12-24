# Product: go-moex

Go SDK for trading and market data on the Moscow Exchange (MOEX), built for high-frequency, low-latency trading infrastructure in the same style as `go-okx` and `go-bybit`.

- Module path: `github.com/tonymontanov/go-moex`
- Transport model (README): three independent MOEX transports:
  - **ISS** (HTTP/REST) — reference data and historical candles; public, no credentials (free tier ~15 min delayed).
  - **FIX Gate** (FIX 4.4 / TCP) — order entry (New/Cancel/Replace/MassCancel); requires a broker/exchange-issued FIX session.
  - **SIMBA SPECTRA** (SBE / UDP multicast) — live order book; requires exchange colocation or a broker low-latency circuit.
- Status (README): v1.0 FORTS (futures + options) MVP, code-complete and unit-tested; live order entry and market data require credentials and colocation. Shares and full exchange coverage are planned.
- Connectivity model and open questions: [docs/handoff.md](handoff.md).
- Project specification: [docs/TS-SINGLE-EXCHANGE-SDK.md](TS-SINGLE-EXCHANGE-SDK.md).

## Who it is for

Go engineers building trading connectors and market-data services on MOEX; the desk's trading core and sibling tools.

## What it provides

- A shared, allocation-conscious transport layer under section-specific clients; [forts](../forts/) section for the derivatives market.
- [ISS](../internal/iss/) reference and historical data, [FIX](../internal/fix/) order flow and [SIMBA](../internal/simba/) market data; an order book with feed-level recovery and per-instrument RptSeq handling.

## Boundaries

- Single exchange; cross-exchange unification stays with the caller.
- Do not infer available products or methods from a roadmap; verify the transport for the requested operation.
- Live connectivity, publication, tagging, committing and pushing require authorization where applicable ([SECURITY.md](SECURITY.md)).

## Success

A change preserves wire encoding, session recovery, venue-specific null values, side mapping, the difference between absent and zero price or quantity, and never publishes a partial recovery as a complete snapshot.
