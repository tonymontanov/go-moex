# FORTS futures directory

Use a zero-value `forts.FuturesDirectory` for one FUT-INFO receiver lifetime.
Pass each `forts.SIMBAPacket` to `HandlePacket` in receive order, for example
as the callback of `forts.ReceiveSIMBA`. The directory copies definition
bodies before the buffer can be reused. Discard the directory when the
receiver stops or its source changes. The single-line symbol cache and
`InstrumentSession.Ready` retain their existing behavior for filtered feeds.

```go
func contract(d *forts.FuturesDirectory, session, id int32, at time.Time,
    maxAge time.Duration, ref *plaza.FuturesDirectory) (forts.Future, error) {
    return d.Lookup(session, id, at, maxAge, ref)
}
```

Use the exchange session and numeric SecurityID whenever available.
`BySymbol` checks both names on both lines and returns
`forts.ErrAmbiguousSymbol` for multiple IDs. A successful lookup owns its
two definitions, including events, legs and underlyings. Prices and tick
values are decimal. Use `A.Instrument.ContractMultiplierExact` for a
fractional multiplier. Check the matching flag on each definition before
using an optional value. For example, `A.Present.StrikePrice` is false
for an absent strike and true for an explicit zero. The legacy
`Instrument` still represents both with decimal zero.

## Acceptance

- A new SequenceReset on either line withdraws the previous result. The
  directory requires the same reset SendingTime and NewSeqNo, schema,
  exchange session, report count and set of IDs on A and B. Each line must
  deliver consecutive replay packets and exactly TotNumReports unique
  definitions. Filtered cycles cannot establish completeness.
- During collection, starting at SequenceReset, the sending and receive
  clocks must each advance by 0 to 1 second per packet on that line.
  A regression or longer gap discards the partial cycle until the next
  reset, even when the packet number happens to match. The one-second
  limit is a conservative SDK policy for gaps between adjacent packets.
  A slow feed may therefore lose availability. It does not impose a
  one-second limit on the entire cycle or change the lookup age window.
- The selected SBE definition bodies must match byte for byte. SendingTime
  and Received remain independent for each line. All four timestamps must
  fall within the caller's positive age window ending at `at`. Both cycles
  must be complete by then. Status messages cannot refresh those ages.
- LastTradingDay comes from event 7 and ClearingDay from event 101. Only
  event 101 with flag `0x80000` and a present time supplies ExpirationTime.
  Zero means unconfirmed. Keep the raw value without assuming a time zone
  or Unix time unit.
- Pass nil when no REFDATA snapshot is available. Otherwise the snapshot
  must have reached ONLINE by `at`. Match one contract by session and ID,
  its unique base, both exchange names, trade mode, step, step price, exact
  size and last trade date when supplied. The result records the snapshot
  life, ONLINE timestamp and both rows with their positive revisions.
  For JSON input use positive fixed-point decimals without signs or
  exponents. Step and step price allow up to 11 integer and 5 fractional
  digits (d16.5). Size allows up to 8 of each (d16.8).
- SettlementCurrency comes exclusively from SIMBA SettlCurrency (120).
  Missing evidence leaves both code and source empty. Quote, underlying
  and REFDATA base currencies remain separate. Neither tick values nor
  `fut_vcb.curr` establish a settlement currency.

## Offline use and rollback

`simba-replay survey` accepts `-refdata` with the public JSON from
`plaza-feerate -directory`. The default `-definition-max-age 16s` is an
offline policy of roughly two observed cycles (see
[the capture notes](../docs/pcap-findings-2026-09-02.md#8-дополнение-15092026-раскладка-securitydefinition-схемы-8-a2)).
The cutoff is the archive end. An archive ending in a partial cycle has
no confirmed terms. The existing JSON field ExpirationDay retains the
clearing date for compatibility.

To roll back, stop using the directory, discard its in-memory state and
restore the previous SDK and replay binary together. Remove the two new
survey flags from invocations. No stored data or feed format changes are
required. Do not treat legacy cache readiness as two-line confirmation.

## Local artifact check

Run from the repository root to verify the cache and comparison files
are ignored and no tracked or unignored artifacts are included.

```sh
git check-ignore -q .tmp/gocache/ &&
git check-ignore -q .tmp/base.json &&
test -z "$(git ls-files --cached --others --exclude-standard -- .tmp/)"
```
