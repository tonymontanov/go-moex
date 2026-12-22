# TWIME attempts, transmission and recovery

## Local admission

Install a `forts.TWIMESendGuard` with `client.SetTWIMESendGuard` before
`Connect`. The client retains the callback across reconnects. A nil callback
keeps the existing unguarded behavior. Configure it for each new client.

The callback receives the caller's context, the numeric SBE template and
the actual ClOrdID from the encoded trading frame. Use a single local
critical section or compare-and-swap to validate the epoch, deadline and
revocation state and consume one permit. Serialize revocation with that
same operation. The grant is the decision point. A later revocation cannot
recall a granted write. Keep the callback bounded and independent of disk,
network, logging and SDK calls.

The session waits for recovery, pacing and the write lock, registers the
attempt, checks the context and asks for a grant per trading frame. It
checks the context again before the socket write. A refusal returns
`forts.ErrTWIMESendRevoked` through `errors.Is`. No frame in the batch
is written. A local refusal before `Write` releases the whole batch's
trading budget and wakes callers waiting for capacity. A socket write
keeps its charge even if it fails. An earlier grant in a refused batch
remains spent. Each retry and each leg of a caller-emulated cancel/create
replacement needs a new grant.
A native replacement is one frame. Session traffic, including heartbeats
and requests for historical replies, does not consume trading permits.

## Bounded journal

Use a separate writer per journal. The SDK preallocates 4096 slots shared
by both directions, including the slot being written. The size is an SDK
default. It sets a bound in events, with no wall-clock latency guarantee.
A batch fits in full or is refused in full. A single background consumer
formats and redacts owned copies in admission order. It exits when idle.
Provide any file rotation in the writer, which runs on that consumer.

`NewGuardedTWIMEJournal` blocks batches containing new orders or replacements
when admission fails or the journal already knows of an output failure.
Cancellations and session traffic remain available subject to the trading
guard. Replies still reach their handlers. `NewTWIMEJournal` is best effort.
Both modes latch overflow, a missing writer and write failures. Overflow
drains the admitted prefix. A failed write stops output so no line is
appended to a torn record. Start a new journal after a failure. A later
writer error cannot revoke a previously admitted attempt.

`Snapshot()` reads counters and any known error without waiting for output.
`Status()` waits for events admitted up to the call, including on failure.
A stalled writer can stall this barrier. Never call it from the writer,
send guard or a TWIME handler. For a clean pause stop submitting, wait for
callers, close the client, check `Status()`, then flush, sync and close the
owned destination as applicable. Include error paths in this cleanup.
Only the owner can guarantee persistence and checkpoint its remaining
CHASE checks together with the reconciled state.

| Counter | Meaning |
| --- | --- |
| Enqueued, EnqueuedReceived | Outgoing attempts and incoming frames admitted to memory |
| Sent, Received | Complete lines accepted by the writer, including a complete line followed by an error |
| Transmitted | Whole outgoing frames covered by the byte count from the socket, including a complete frame with an error |
| Aborted | Outgoing frames stopped at the final context or permit check |
| TransportErrors | Failed socket writes, including short writes |
| Dropped | Events that could not enter the journal or could not be written completely |

Attempts include session frames. A local abort or transport error makes
the certification transcript incomplete and is reported by `Status()`.
The journal continues collecting evidence while its storage is healthy.
No counter proves exchange acceptance.

## Uncertain outcomes

A request with no bytes written releases its local ClOrdID reservation.
A prefix, a complete write with an error, a disconnect before the reply
or a canceled wait leaves an unresolved outcome. The caller must retain
the exposure reservation until independent reconciliation. Concurrent
reuse and reuse of an unresolved ID return `forts.ErrTWIMERequestReserved`
before a new waiter can overwrite the original one. Inspect
`client.TWIMEUncertainIDs()` for reconciliation. These IDs remain fenced
for the lifetime of the client across reconnects. Use fresh IDs for new
requests. The SDK never automatically resubmits an order.

After a crash, preserve the original file. `forts.ReadTWIMEJournalPrefix`
streams complete lines and returns the usable byte count. A missing final
newline returns `io.ErrUnexpectedEOF`. This checks framing only. An empty
file or a clean line boundary can hide a lost in-memory tail. Neither a
line nor its absence resolves a request. The SDK cannot recover the
gateway's permits, exposure or CHASE budget from this transcript. Start
a new process with the gateway guard closed and keep entry disabled until
independent reconciliation. Never replay attempts from the file.

## Confirming application

Call `client.SetTWIMEApply(fn)` before the first connection to enable managed
delivery. The function receives an owned `forts.TWIMEApplication` value for
each numbered response, including recovery. Inspect `TemplateID` and the
corresponding field, such as `Execution` for 7019. Return `event.SeqNo, nil`
only after committing the effect. Return an error on rejection, including
capacity exhaustion. Merely putting work in an asynchronous queue cannot
confirm application. The callback runs on the reader. Keep it bounded and
never wait for a trade, disconnect or another frame there.

`client.TWIMEState()` exposes inclusive sequence numbers for the current
session and retains the final state and `Err` after disconnect.

| Field | Meaning |
| --- | --- |
| Received | Last complete numbered frame, including a short SBE root block |
| Decoded | Last reply successfully decoded with the template decoder |
| Applied | Contiguous prefix accepted by the owner and processed locally |
| Next | Next live number during the session, then Applied + 1 after disconnect |

At fresh login the starting prefix is the gateway's initial next number
minus one. This assumes a starting point and proves nothing about earlier
history. Automatic recovery starts at the same client's saved `Applied + 1`.
Session rejects do not advance these fields. A malformed reply, a missing
execution identity, a wrong acknowledgement or an application error ends
managed delivery at the first unconfirmed number. Inspect the error with
`errors.Is(state.Err, forts.ErrTWIMEApply)` for application failures.
A sender waiting on recovery cannot pass its final write check on failure.
A successful send guard may have consumed its permit before a gap became
visible. Never reuse that permit.

Seed the instrument mapping and starting positions before managed delivery.
The client retains unresolved creation and replacement terms across reconnects.
A replayed replacement can therefore create its successor after the original
waiter has failed. The uncertain request ID remains reserved. Retirement
waits for a local commit already in progress. It does not wait for the owner
callback, whose late result is discarded if its session has ended.

Before invoking the owner, the client checks early fills against the pending
order and rejects missing quantities in creation and cancellation replies.
Zero is a valid quantity. The validated symbol is used for both the order and
the position even if the mapping changes during the callback.

The execution key is trading session, security, order and trade match ID.
A changed report type or a changed leg price on a multileg report is a conflict.
An exact repeat has `Duplicate == true` and still needs its own sequence
acknowledgement. Two distinct match IDs represent separate executions even
when price and quantity match. The owner callback precedes local publication.
Keep the owner's effects idempotent by identity. If the connection ends after
the owner committed but before acknowledgement, replay can arrive with
`Duplicate == false`. A late acknowledgement cannot advance a retired
session. Synchronize owner state across reconnects if callbacks can overlap.
The SDK keeps its cursor and execution map in memory for one client lifetime.

For a socket-free integration test use `twimetest.NewPipe(t)`, configure
`TWIME.Addr` with the gateway's `Addr()` and pass the stream to
`client.ConnectTWIMEConn(ctx, conn)`. The client owns the stream. See
[the downstream example](../forts/twimetest/managed_test.go) for a missed
execution followed by normal trading through this same connection.

## Rollback

Stop submissions, close the session and preserve the journal, owner state,
last applied number and uncertain IDs. Reconcile any unconfirmed effects
before resuming. To restore automatic delivery create a fresh client without
`SetTWIMEApply`. To revert the SDK version also remove the new API calls and
rebuild against the previous revision. A fresh client does not inherit the
old cursor, execution identities or reservations. Keep admission closed until
the reconciled state and the owner's send restrictions have been restored.
