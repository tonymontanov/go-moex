# Verifying changes to the MOEX SDK

## A local contract check

Run from the [module root](../go.mod). This [existing test](../forts/stream_test.go) illustrates a specific contract. Select a test that actually exercises the change.

```sh
go test -count=1 -v ./forts -run '^TestBookSessionGapResync$'
```

An unresolved RptSeq gap clears the instrument's book and returns it to BookCollecting. The test checks that a snapshot and the buffered update restore BookLive without applying the duplicate packet twice.

For wire changes check [FIX message round trips](../internal/fix/message_test.go) and [session behavior](../internal/fix/session_test.go). For market data check snapshot, delta, null-field and recovery cases. Local fixtures do not establish colocation latency or live exchange connectivity.

## When changing behavior

- For a bug fix, confirm that the original case fails for the expected reason before the fix and passes afterwards. Add a focused regression case if needed. Include a nearby case that should remain unchanged. For a new operation test both valid and invalid input.
- Check that the selected tests ran. Inspect test names, assertions, skipped cases and the exit status. A run reporting no matching tests provides no evidence.
- Check formatting with `gofmt -l` on changed Go files. Run `go vet ./...` from the module root. For concurrent code use `go test -race -count=1 ./forts` when testing the example package, or substitute the package that owns the changed behavior. Inspect package tests for external dependencies first.
- For a hot path choose or add a benchmark for the changed operation. Use identical input, Go version, machine and settings. Select the benchmark by name with `-bench`, skip unrelated tests with `-run '^$'` and collect `-benchmem -count=3`. Compare median ns/op, B/op and allocs/op. Investigate increased allocations. Separate local processing costs from time spent waiting for a network response.
- Record the observed result and its limits. A fixture verifies the implemented contract for those inputs. It cannot prove the behavior of a live venue.

## SIMBA book continuity

Run the offline book suite and allocation checks from the module root.

```sh
go test -race -count=1 -run '^(TestBookSession|TestBookStream|TestFeed|TestDelayedDeltaFromBeforeReset|TestEngine|TestTechBreakFixture|TestLevelsToDecimal|TestSideFromMDEntryType)' ./forts ./orderbook
go test -count=1 -run 'ZeroAlloc|SteadyStateAllocs' ./internal/simba ./orderbook ./forts ./internal/twime
```

`FeedExpected` tracks packet numbers. `Engine.LastSeq` tracks one instrument's
RptSeq. A packet may carry multiple updates and a transaction may span
multiple packets. An unfinished transaction keeps the preceding committed
book visible until the next fragment or the gap timeout. Replay suspends
readiness. Declared packet loss requires a covering snapshot for every
instrument, including instruments that received no subsequent update.
An isolated RptSeq gap or unknown order invalidates that instrument.

A damaged packet raises the recovery watermark to at least its readable
packet number. If the first number is unreadable, wait for a usable
cursor. A same-generation snapshot must also cover the instrument's
previously observed RptSeq. A late Snapshot packet with no stored copy
does not invalidate live instruments. An assembly using an unverifiable
fragment must be discarded.

The clearing capture exercises a lost EmptyBook. A complete snapshot can
confirm a changed session after a declared gap followed by a sessionless
heartbeat. The snapshot must cover that heartbeat and start no earlier
than its sending time. An explicit incremental session or a successfully
merged snapshot ends this exception.

For capture playback set `BookSessionConfig.Offline` and call
`EndOfInput` after the last packet, including early exits. This checks
an unfinished transaction synchronously instead of relying on playback
speed. Gap recovery still uses timers. Finish before reading final engine
state or serializing results exposed to callbacks.

Check that local build and test outputs remain excluded from Git.
Both paths should match the root `/.tmp/` rule and the last command
should produce no output.

```sh
git check-ignore -v .tmp/gocache/trim.txt .tmp/round1-final-race.log
git ls-files -- .tmp/
```

The session checks queued copies and retains exact bytes for the most
recent 256 packets per feed. An unverifiable late copy in the current
incremental range revokes readiness. Treat `BookCollecting` and closure
of the watch channel as revocations. Watch updates contain full depth
snapshots up to the requested depth, so intermediate updates can coalesce.
Packet continuity alone cannot detect complete silence after a valid
transaction. Consumers must also enforce their own freshness limits.

The two-instrument captures omit messages for other instruments. The
fixture oracle restores missing transaction boundary flags in memory
using the next transaction time or a covering snapshot. It compares all
levels and RptSeq against the captured snapshots. The raw capture tests
separately exercise A/B reordering and rejection of missing terminators.
Neither test establishes live multicast latency.

To roll back, stop the affected sessions, restore the previous SDK
revision together with its tests and rebuild the consumer. Discard local
book state and require fresh complete snapshots before using levels again.
The previous implementation can report Live after a lost tail, so keep
dependent trading disabled until continuity has been independently verified.
