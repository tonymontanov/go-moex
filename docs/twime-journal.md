# TWIME attempts, transmission and recovery

## Gateway-owned trading budget

Create one budget per login with `budget, err := cfg.TWIME.NewTradingBudget(cancelReserve)`.
Check the error before connecting. Keep this object across reconnects and
pass `budget.Bind(ctx)` to **every** `client.Connect` or
`client.ConnectTWIMEConn` call. Trading calls use their usual contexts.
The SDK checks the login and rate before dialing. A mismatch returns
an invalid request recognizable by `errors.Is(err, moex.ErrTWIMEBudgetMismatch)`.
Correct the binding before retrying. Reusing the budget
preserves the sliding window and any outstanding FloodReject penalty
in memory. A fresh budget or an unbound connection has independent state.
The budget does not coordinate separate processes.

For rate N and reserve R (0 through N), each sliding second admits at
most N trading frames, of which at most N−R can be non-cancels. Cancels
can use all available slots. Only single, iceberg, mass and BF-limit
mass cancellation requests qualify, subject to the same send guard.
Replacements use regular capacity. A mixed batch must fit both limits
as a whole. Heartbeats and retransmission requests are free.

`budget.Check(regular, cancels)` returns a retry delay and an error.
For example, use `Check(1, 0)` for a new order and `Check(0, 1)` for
a cancellation. An error indicates invalid counts or an impossible
batch. With nil error, zero delay means capacity is available now.
The check never reserves capacity. Another sender can take the slot.
Bound sessions return a rate-limit error immediately on exhaustion
or penalty, including for cancels. Use `errors.As` with
`var be *moex.TWIMEBudgetError` to read `be.Wait` on temporary local
refusals. The delay accounts for both the server penalty and the time
needed to free enough slots for the batch, whichever is longer.
`client.TWIMEState().Penalty` reports the active server pause
while connected. Recovery, authorization, socket I/O and reply waits
still apply. The gateway owns scheduling and any retry decision.

To roll back, stop submissions, drain outstanding calls and close the
session. Allow the last one-second window and any server penalty to
expire before reconnecting without `Bind`. This restores per-session
pacing with no reserve and blocking budget waits.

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

After recovery, budget admission and acquisition of the write lock, the
session registers the attempt, checks the context and asks for a grant
per trading frame. It rechecks the trading budget and the context before
the socket write in both pacing modes. A guard refusal returns
`forts.ErrTWIMESendRevoked` through `errors.Is`. No frame in the batch
is written. A local refusal before `Write` releases the whole batch's
trading budget and wakes callers waiting for capacity. They recheck the
available slots and any remaining FloodReject penalty. A socket write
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

If the caller's deadline expires while queued for a write, the call returns
`context.DeadlineExceeded` without a network error. A socket write timeout
ends the session and matches `moex.IsNetwork(err)`. Use `errors.Is` to check
the underlying socket error. When the caller's deadline limits the write
and expires, the error also matches `context.DeadlineExceeded`.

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

In automatic mode the SDK advances `Applied` only after local processing
succeeds. A rejected response ends the session at the first unconfirmed
sequence. For an unknown execution instrument, supply the verified mapping
with `SetSecurityID` before reconnecting the same client. Recovery retries
the execution. A successful replay leaves `TWIMEFillConflict()` set for
external reconciliation, so new orders and replacements remain blocked.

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
| Applied | Contiguous prefix processed locally and, in managed mode, accepted by the owner |
| InitialNext | Server position from the login acknowledgement |
| ServerNext | Highest valid server position observed, retained after disconnect |
| Next | Next live number during the session, then Applied + 1 after disconnect |

At fresh login the starting prefix is the gateway's initial next number
minus one. This assumes a starting point and proves nothing about earlier
history. Automatic recovery starts at the same client's saved `Applied + 1`.
Session rejects do not advance these fields. A malformed reply, a missing
execution identity, a wrong acknowledgement or an application error ends
managed delivery at the first unconfirmed number. Inspect the error with
`errors.Is(state.Err, forts.ErrTWIMEApply)` for application failures.

Both modes block trading requests while applying a numbered reply.
A prepared order that reaches the final write check during application
or recovery can be refused even after the send guard has granted a permit.
This local refusal returns `moex.ErrorKindInvalidRequest` with code
`SendBlocked`. No bytes were written. Never reuse that permit.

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

## Reconciliation from a checkpoint

Keep the server position and the owner's confirmation separately. A server
position of 1001 means 1000 numbered replies starting at 1. The SDK limits
each recovery interval to 1000 replies in blocks of at most 10.
`MaxRecoverMessages` can lower this limit. A negative value disables replay.
The limit applies before any request is sent. No automatic tail is substituted.

| Value | Meaning |
| --- | --- |
| `PreviousServerNext` | Last observed server position saved with the checkpoint, including any unfinished gap |
| `ConfirmedNext` | First number outside the independently confirmed prefix |
| `ServerNext` | Expected server position matched against the new login |
| `[First, Next)` | Exact range read for comparison, with a hash for every number |

For example, after a disconnect with server position 1002 and a confirmed
first reply, read [2, 1002). Without a verified checkpoint the full range
[1, 1002) fails. A checkpoint at 1002 needs no retransmission. An empty
certification history still fails. The last-five certification sample cannot
be restored, even when it happens to contain every reply.

1. Keep admission closed. Obtain a durable `forts.TWIMECheckpoint` for one
   trading session, account, symbol and security ID. Supply the signed opening
   quantity and average entry price at the boundary, plus the unique 7019
   reports already included for this session. A flat position has a zero
   average price. Save each confirmed mass cancellation in
   `MassCancelOrders` (7017, unique by order ID) and each final reply in
   `MassCancelSummaries` (7007, unique by request ID). Keep individual
   replies even when the summary is still pending. Older checkpoints
   without these records cannot identify copies of pre-checkpoint replies.
   Retain the old checkpoint until the replacement is durable.
2. Use a separate guarded journal and the designated test Recovery tunnel.
   Call `forts.ReadTWIMEHistoryFrom(ctx, cfg, serverNext, checkpoint, verify)`.
   The verifier must check the saved boundary and position against independent
   records for the same environment and login, match each numbered event
   against the owner's journal and confirm the resulting position. It receives
   owned copies, including system events and empty-book notifications.
   Verify account ownership independently and resolve the instrument of each
   cancellation and replacement from the original order. For each
   `mass-cancel-order`, set `event.MassCancelOrder.RequestID` from the
   verified original request before returning. This lets a later 7007
   account for the order after restore. Retain `*event.MassCancelOrder`
   for the next checkpoint. The wire client ID may refer to the order or
   the group, or be null. Use zero only for an unsolicited reply with no
   associated request. Without this binding, a reply with the order's ID
   or a null ID cannot establish the count for a later summary.
   Verify the removed quantity against the remaining order
   quantity and count distinct orders across the boundary. For a `mass-cancel`
   summary (7007), look up the original request by `ClientID` to establish
   the account, session and requested scope. The reply carries no session
   or instrument. Both fields remain zero. `TotalAffectedOrders` may be
   zero and does not identify individual cancellations. The legacy
   `OrderEvents()` still rejects a history containing this unscoped summary.
   Return an error on ambiguity. Verification must have no publication
   side effects.
3. Configure the matching trading client, guarded journal, security mapping,
   send guard and any managed application callback before restore. Call
   `client.RestoreTWIMEExecutions(history, symbol, session)` on the fresh client.
   When using a futures directory, install it before restore and book
   subscription. It must confirm the session, security ID and unique exchange
   names. The checkpoint may use the exchange alias. The restored position,
   book updates labelled with either exchange name and subsequent fills use
   the primary symbol. Both names work with `GetSymbolPosition`.
   Installing the directory later can migrate an untouched restored position
   until an order or execution has bound its name. Manually seeded positions
   require separate reconciliation.
   Only a successful checkpoint restore installs the opening position plus
   unique subsequent fills and sets the resume point to `history.Next`.
   Realized P&L covers the replay interval. The legacy full-history operation
   starts flat and leaves the working cursor alone. Neither operation restores
   open orders, grants trading permission or persists the owner's state.

Reject a backward server position, any change during the read, incomplete
blocks or failed verification. After disconnect, take one snapshot with
`state := client.TWIMEState()`. Save `state.ServerNext` as
`TWIMECheckpoint.PreviousServerNext` and use `state.Applied + 1` for
`ConfirmedNext` only after independently confirming that prefix.
Reconnecting the same client carries both positions automatically.
Even if the gap exceeds the limit at login, a validated acknowledgement
can raise `ServerNext` without advancing `Next` or `Applied`.
If a heartbeat advances from 9 to 12 during replay, the session stops.
The resume point stays at the first unconfirmed reply and a subsequent
login at 10 fails. A number alone cannot identify a new session that has
already reused or exceeded a previous sequence number.

FloodReject (5007), SessionReject (5008) and BusinessMessageReject (5009)
are unnumbered. Even exact coverage cannot establish acceptance, rejection
or non-transmission of a missing request. Retain uncertain IDs and exposure
until independent reconciliation. Never retry because a reply is absent.

## Rollback

Stop submissions, close the session and preserve the journal, owner state,
last applied number and uncertain IDs. Reconcile any unconfirmed effects
before resuming. To restore automatic delivery create a fresh client without
`SetTWIMEApply`. To revert the SDK version also remove the new API calls and
rebuild against the previous revision. A fresh client does not inherit the
old cursor, execution identities or reservations. Keep admission closed until
the reconciled state and the owner's send restrictions have been restored.
When removing checkpoint support, preserve both cursors and the opening
position. Only use the legacy full-history restore if the entire interval
fits and the opening position is independently verified flat. Otherwise
keep the route blocked. Never pass a suffix to a full-history consumer.
