# Private account recordings

Pass the filtered events of one `ReadAccountWithFunds` or `ReadAccountWithChecks`
connection, in callback order, to `AccountRecorder.WriteEvent`. Stop on any
error. Use a private file (0600), call `Finish`, sync and close it before
publishing. The SHA-256 trailer detects damaged or truncated data. It does
not authenticate the source.

## What v2 preserves

Each line between the account header and the trailer represents one callback.
`received_ns` is the Unix time in nanoseconds at entry to the account listener,
before decoding. `Event.ReceivedNS` is restored by `AccountEvents`. When the
caller supplies zero, the recorder samples its own clock. Older v2 writers
sampled at write time. The file cannot distinguish these clock sources.
Timestamps may be equal. Decreasing timestamps invalidate the record.

| Source | Data available to replay |
| --- | --- |
| All four streams | Stream name, life changes, close, online, begin, commit, rollback, clear with table and threshold, row ID and revision |
| POS position | Instrument, signed current quantity, both signed openings via `Row.PositionOpening()` |
| PART part | Free, blocked and VM reserve amounts as exact decimal strings, limits flag and the original calendar timestamp via `Row.ParticipantMoney()` |
| Removed or filtered row | ID, revision and removal flag only, without private fields |

An omitted zero-valued integer in the common row decodes to zero. The separate
opening object distinguishes two explicit zero openings from unavailable
fields. `AccountRecord.MissingFields` flags any non-deleted POS or PART row
without its extension, including a row later replaced or rolled back. It
does not assert that a particular instrument was present. Check
`Snapshot.ExplicitPosition` for that. A change of session does not itself
establish an updated calendar opening or a new PART balance.

This is the filtered SDK view. It cannot recover other clients' data, the
original CGate bytes or the distinction between an actual deletion and a
row filtered out by the listener. No new fields are required on disk.
The ordinary three-stream v1 record remains separate.

## Comparing a replay

Use `ReplayAccount` for the final state or `AccountEvents` with an event
limit for intermediate states. The limit includes control messages. On
failure no prefix is returned. Apply the validated events in order to a
fresh `NewParticipantReplica`. After each boundary call
`s, reason := replica.Snapshot()` and compare `s.Cursors` for Book, Trades,
Positions and Participant. An open transaction keeps
the previous revisions. A commit applies the pending rows and clears,
a rollback discards them, and a clear outside a transaction acts immediately.
A normal clear advances the retention floor without advancing the row revision.
A full clear resets the table cursor. Life and close reset the stream cursor.
`Interrupted` remains set after a subsequent complete snapshot.

The PART table revision can exceed `Funds.Revision` when a tombstone
for another ID follows the selected row. Compare both. The order snapshot
and the selected funds still have separate readiness checks.

The offline check below compares the gateway model with a separate replay
process, including every cursor and the bytes produced by the SDK writer.

```sh
go test -race -count=1 -run '^Test(AccountRecord|PositionConflict|Funds|AccountCapture)' ./forts/plaza ./forts/twimetest
```

## Rollback

Finish or discard the in-progress recording before switching binaries.
Restore the previous reader and writer together and start a fresh snapshot.
Keep closed v2 files unchanged. The earlier reader can decode the same v2
lines but does not expose the PART cursor or flag missing extensions across
the history. Consumers requiring those checks must keep the updated reader.
