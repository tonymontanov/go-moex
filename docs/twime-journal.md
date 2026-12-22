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
