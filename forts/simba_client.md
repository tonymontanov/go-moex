# SIMBA client

Use one `forts.SIMBAClient` per receiver lifetime. Subscribe before delivery.
The client combines the paired FUT-INFO directory with ORDERS-LOG A/B
sequencing, snapshot assembly and per-instrument RptSeq checks. The
[example consumer](../cmd/simba-replay/testdata/consumer/main.go) reads
a framed recording using the public SDK.

## Input and observation

For Linux multicast, pass the eight channels to `Run(ctx, config)` and
read `Snapshot(securityID, time.Now())` from another goroutine.
Stopping the receiver revokes all books. A successful join alone does
not establish readiness.

For a recording, use `SIMBAClientConfig{Offline: true, Replay: source}`.
Deliver `SIMBAPacket` values via `HandlePacket` in original receive order.
Data may be reused after the call. Keep the original line and Received
timestamp. Call `Recover(ctx)` once both UDP legs have had a chance to fill
a gap, before a covering snapshot or the end of the recording. This is the
offline equivalent of the live gap timer. Check its error and the resulting
view. Always call `EndOfInput()` before reading the final result. Offline
playback never needs a network connection when using an in-memory source.

`Snapshot(id, at)` returns a value with no references to engine data.
Changing the returned value cannot affect the client or a subsequent read.
The view is current state evaluated at the supplied time. It does not
reconstruct historical state.

- `Valid` covers the book. When false, levels are withheld and `Reason`
  explains the failure. A best bid above the best ask yields `crossed_book`
  until the spread is nonnegative or a side disappears. Equal prices are
  allowed. A valid book may be empty or one-sided. Check
  `HasBid` and `HasAsk` separately. Prices are Decimal5 mantissas.
- `Generation` counts usable snapshot or EmptyBook bases for this
  instrument within this client. Successful Replay preserves it. A new
  covering snapshot after loss advances it. The directory has a separate
  generation returned by [Lookup](futures_directory.md).
- After EmptyBook, the clearing packet's session may belong to the previous
  generation. The view reports `unknown_session` until an explicit
  Incremental session or a complete covering empty snapshot confirms it.
  The latter preserves the clear's age, watermark and unsequenced base
  for the rebroadcast. If the clear was lost, a sessionless heartbeat
  immediately after the gap allows a new session's snapshot to replace
  the base only if it covers that heartbeat and starts no earlier.
- `Packet` is the consumed feed cursor, including declared losses.
  `Watermark` is the base packet. `RptSeq` and `HasRptSeq` belong to this
  instrument. A pending gap, an unfinished transaction or active Replay
  suspends publication even if the previous engine still has orders.
- `Age` uses exchange SendingTime in UTC nanoseconds. Heartbeats, late
  duplicates and the time of downloading Replay do not refresh it.
  `MaxAge` sets an optional book age limit. For a merged snapshot the
  client accounts for the applied suffix.
- `Phase`, `PhaseAge` and `PhaseReason` are independent of book validity.
  An open discrete auction is distinct from continuous trading. A schedule
  alone does not open an auction. A halt on an applicable group or session
  overrides instrument readiness. Older events cannot reverse that state
  and increment `LatePhases`. Events are tracked by session, so a halt
  announced before the book switches sessions still applies after the switch.
  A FUT-INFO Incremental gap suspends phase publication until filled or
  reset. Loss of a FUT-INFO Replay cycle independently suspends publication
  until both lines close a fresh paired cycle with their next resets.
  Each closing SequenceReset must follow all advertised definitions and
  have the next expected packet number on its line. This catches missing
  group statuses after the last definition. Treat an unknown phase as
  unavailable.

The bundled decoder identifies SecurityGroupStatus (template 22) but
does not specify its fields or membership rules. Supply `DecodeGroup`
with a verified schema and the affected instruments for the session.
It receives a borrowed packet and a zero-based message index. For overlapping
groups the adapter must report the effective halt for the affected members.
Without a resolver, template 22 makes the phase unknown (`unresolved_group`).
No phase or book view is an order authorization.

## Replay and the CLI

`SpectraTestReplay(stand, budget)` selects the two fixed test servers.
`NewSIMBAReplay` accepts distinct endpoints and a dialer. Both use the
same protected budget directory and reserve each pair before opening
connections. Supply an existing absolute directory with mode 0700,
shared by callers on the same outbound IP. A busy reservation returns
`ErrReplayBusy`. An unsuccessful connection attempt still costs budget.

The client requests both UDP neighbors with each gap and checks the
entire pair before passing any recovered packet to the feed. A range
must have contiguous numbers, matching bytes, v10 ORDERS-LOG messages,
a common session, nondecreasing sending times and exact agreement with
the UDP copies, including those received during the request. The client
keeps those copies until verification even when the feed advances beyond
the normal duplicate window. An unusable anchor returns `ErrSIMBARange`
before a request. Disagreeing copies return `ErrSIMBAConflict`. Each range
can recover up to 64 missing packets. `Repair` splits longer windows only
at observed UDP packets. Before requesting each range, it checks that the
split packet has the expected sequence number and session and that its
sending time falls within the remaining window. A failed repair with
outstanding loss leaves the book unavailable until a covering snapshot
or a new clear.

- `pair` returns the transport pair or the existing busy response.
  It cannot establish the caller's UDP context on its own.
- `fetch -verify-range` includes the UDP neighbors. With `-batch` it
  splits longer windows at observed UDP packets and publishes only
  after all ranges pass. The legacy single-number request without
  `-verify-range` checks matching A/B neighbors locally. Prefix recovery
  has its own snapshot and right-boundary checks.
- `survey` validates stored interior pairs against original neighbors
  before inserting them. Interior-only files cannot prove the servers
  echoed those neighbors. The candidate's `View` is the public client
  result for the selected snapshot window, with phase evaluated at the
  end of the recording. `Result` also checks the BestPrices transaction.
- `verify` retains its independent reference model and compares client
  levels and RptSeq at common transaction ends. It excludes NonQuote
  orders from the client comparison while counting their RptSeq updates.
  The original BestPrices comparison retains all orders. It reports unavailable
  points separately. Filtered recordings can omit transaction terminators.

## Rollback

Stop the receiver and withdraw all views. Rebuild the CLI and its consumers
together against the previous SDK revision. Revert callers to their previous
BookSession and FUT-INFO integrations. Keep the shared Replay budget and
original recordings. Discard in-memory books, pending repairs and phase
state. Require fresh complete snapshots and session confirmation before
using levels again.
