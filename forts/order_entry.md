# FORTS order entry

## TWIME identity and recovery

Use a fresh decimal ClOrdID from 1 through 18446744073709551614 for
each command, or leave ClientOrderID empty for automatic generation.
The SDK normalizes both ClientOrderID and OrigClientOrderID. For example,
`041` and `41` refer to the same ID. The order and its cancellation or
replacement each need their own ID. If an OrderID accompanies the original
client ID, both must identify the same tracked order. FIX IDs remain text.

Reservation covers new orders, replacements, single cancellations and
mass cancellations on one Client across reconnects. Generated IDs skip
occupied values. Explicit reuse fails locally. A proven zero-byte
send releases its ID unless a recovered response claimed it first. A
transmitted ID stays reserved for this client's lifetime, even on rejection
or after a late reply. Memory for the ID set grows with distinct requests.
TWIMEUncertainIDs returns a sorted copy of the separate list of requests
that returned without a definitive outcome. A timeout does not authorize
a retry. Preserve used IDs and reconcile outstanding exposure externally
across process restarts. Include the saved IDs in `TWIMECheckpoint.UsedClOrdIDs`,
especially for requests without a numbered reply and orders absent from
the checkpoint's fills. `RestoreTWIMEExecutions` reserves these IDs together
with IDs from checkpoint reports and the recovered session's replies.
With full history or an older checkpoint, only IDs present in those reports
and replies can be recovered. A reservation alone establishes no outcome
and creates no open order.

An execution can answer CreateOrder before the new-order acknowledgement.
The reader checks the response against the request and previously bound
order before applying it or invoking the application owner. A conflicting
response blocks new orders and replacements, including those still waiting
for recovery or rate limits. Cancellations remain available during
reconciliation. Cancel a tracked order with its OrderID or original
client ID. The SDK uses the saved SecurityID and account even after
the symbol mapping changes.

During recovery without the original request, Quantity is a lower bound
derived from reported executions and remaining contracts. For an external
replacement without a known Side, the first execution or late original
acknowledgement accepted by the client establishes the side of the entire
replacement chain. A conflicting side fails validation before TWIMEApply.

## TWIME replacement quantities

`ModifyOrderRequest.ReplaceMode` is optional. Its empty value keeps the
existing automatic choice of mode 0 for zero `NewQuantity` and mode 1
for a positive value. Explicit modes apply only to TWIME.

| ReplaceMode (forts/types) | Wire mode | NewQuantity | Remainder before any new match |
| --- | --- | --- | --- |
| `TWIMEReplaceKeepLeaves` | 0 | Zero | Current working remainder |
| `TWIMEReplaceSetLeaves` | 1 | Positive | NewQuantity |
| `TWIMEReplaceSetTotal` | 3 | Positive | NewQuantity minus cumulative fills, floored at zero |

Mode 2, unknown modes and incompatible quantities fail before reservation.
If an acknowledgement already reflects a fill whose execution report is
pending, the SDK rejects any replacement of that order locally before
reserving its ID. This includes automatic modes 0 and 1. Cancellation
remains available. Once the missing reports arrive, the caller can retry
with the same unused ID. This is a local safeguard because the SDK cannot
apply a successful [TWIME OrderReplaceResponse (7018)](https://docshub.moex.com/docs/protocols/derivatives/twime/specification/app_level#orderreplaceresponse-message-id7018)
while the previous order still has fills awaiting prices.

Mode 3 also requires a tracked order with a complete execution chain.
A late acknowledgement cannot increase the remainder reported by an
execution on that order. A gap between reported fills and the observed
remainder on any order in the chain blocks mode 3 until the missing
execution is accounted for.
The SDK rechecks these conditions at write authorization, including
after a configured send guard returns. A failed check at this boundary
returns ErrTWIMESendRevoked without transmitting the request.

For an order of ten with four filled, mode 1 with eight leaves eight
working. Mode 3 with eight leaves four. After one further fill the latter
order has Quantity 8, CumQty 5 and LeavesQty 3. Only distinct executions
change the position. A replacement reply can already reflect an immediate
fill whose execution price will arrive later. A late execution on a
replaced order updates its successors without counting that match twice.
The client rejects an execution that would exceed a known total after
subtracting the quantity confirmed as canceled.

An execution carrying the replacement ClOrdID can arrive before the
replacement reply. It updates the position and binds a single successor
to the predecessor. Later executions for that OrderID remain subject to
the replacement limit even if they omit ClOrdID. Until the reply, the
successor shows only its own fills and cannot be replaced again.
The matching reply closes the predecessor, combines both orders' fills
and average prices, and completes ModifyOrder. It cannot increase the
observed remainder or contradict a confirmed cancellation of the successor.

The local model treats OrderQty in a 7018 as the successor's remainder.
When the target is already reached, it returns an addressed 7017 for the
old order. ModifyOrder then returns that order with Canceled status,
its original ClientOrderID, the replacement request's TWIMECancelID and
the removed TWIMECancelQty. This profile requires the old ClOrdLinkID,
the exact remaining quantity and the cancel flag without another cancel
cause. Confirm these wire conventions with the venue before deployment.
A null ClOrdID can close the working order without confirming a request.
An exact replay of that cancellation advances the sequence without
another order update. In managed mode the owner must still acknowledge
the reply marked Duplicate.
Never infer success from the order disappearing.

On reconnect the same client can match a missed 7017 or 7018 to its
original intent. The uncertain ID remains fenced. After a restart match
history events against the persisted request ID, session and old order.
For a cancel event Remaining is the quantity removed. The reply alone
cannot identify the requested mode. The single-contract reconciliation
helpers retain their narrower scope.

## TWIME mass cancellation

A 7017 with FlagMassCancel closes one order. Its ClOrdID can identify
the current order, including a replacement, or the outstanding mass
cancel request. A null ClOrdID carries no request identity. When the
reply omits the request ID, the client can count it only for a unique
authorized mass cancel in scope. Overlapping requests can make this
ambiguous and require reconciliation. An unsolicited reply for an unknown
order never contributes to a request count.

For `CancelFutures`, configure `SetFuturesDirectory` before creating or
replacing orders. The client retains the confirmed product type for
each order. A symbol registered with `SetSecurityID` alone supplies no
product type. For `CancelAllOrders` with an empty symbol, an account
ending in `%%%` selects every account of the login.

Only the matching 7007 settles the request. Its count must match the
distinct individual cancellations committed for that request. An exact
replay does not increment the count or publish another order update.
A conflicting replay prevents that request from succeeding even if
the count matches. The addressed fields TWIMECancelID and TWIMECancelQty
stay zero.

Checkpoint verifiers receive individual events as `mass-cancel-order`
and summaries as `mass-cancel`. Use the persisted request and order
state to check the scope and total across the checkpoint boundary.
An individual reply with an unbound ClOrdID reserves the ID through
recovery. A later summary must cover at least the distinct orders
already observed with that ID.

## Exact prices and confirmed ticks

CreateOrder and ModifyOrder require exact Price16.5 values. FIX requires
a nonzero price. TWIME requires a positive price for both requests and
executions (`LastPx`). The SDK rejects negative prices in order replies
and executions before publishing them, including during Recovery.
The [signed Decimal5 encoding](../docs/twime-notes-2026-09-15.md)
does not establish whether the exchange accepts negative prices.

Extra trailing zeros are harmless. Prices requiring rounding, such as
`1.000001`, fail locally. Quantities are whole contracts. TWIME accepts
1 through 4294967294, with zero allowed only as NewQuantity to keep the
working quantity. FIX requires positive int64 quantities on both paths.

To require tick validation for outright futures, configure the
[dual-line futures directory](futures_directory.md) before trading.

```go
trading := client.Trading()
trading.SetFuturesDirectory(directory, exchangeSessionID, maxAge)
```

TWIME orders resolved through the directory use the primary exchange
symbol for OrderInfo and positions. An ambiguous primary symbol blocks
submission even when ExpectedSecurityID selects one definition.
The saved alternate name also works for filtering open orders and
identifying a replacement or cancellation.

Each new order or replacement checks the current pair of definitions
and requires an exact multiple of MinPriceIncrement. For TWIME, set
ExpectedSecurityID on either request to pin the ID and check the symbol
against that definition. Without a pin, the directory resolves a unique
symbol across both lines. Stale, incomplete or conflicting data blocks
submission. Passing nil also blocks submission. The check runs before
reservation. Use the send guard for revocation while queued. Clients
that never configure a directory still check price format and sign.
SetSecurityID supplies no tick data.

## TWIME cancellation by symbol

With a futures directory, `CancelAllOrders` for a nonempty symbol and
`CancelOrder` for an untracked order require a fresh definition in the
configured session. The primary symbol and exchange alias must identify
one instrument. Only a confirmed new order or replacement through the
alias can refresh a stale primary mapping. If a position already uses
the alias, reconcile it before switching to the primary symbol. A
cancellation never rewrites the mapping or falls back to cached data
when directory validation fails.

The client checks the directory generation and freshness before writing
an external cancellation. If recovery identifies the order while the
request is queued, authorization fails. A subsequent cancellation of
the known order uses its saved instrument and account.

Without a directory, mass cancellation by symbol requires an explicit
`SetSecurityID` binding from the caller's reference data. A single SIMBA
feed observation is insufficient. Supply the configured seven-character
alphanumeric TWIME account or leave the request account empty to use it.

For mass cancellation by symbol, the client checks the binding before
and after the send guard. It rejects conflicts with working orders and
outstanding submissions in scope, including requests that timed out after
transmission. Neither can supply a missing SecurityID. An empty symbol
still selects all instruments.

## Rollback

Stop new submissions, preserve the request log and reconcile original
orders, successors, fills and uncertain IDs.

- To roll back replacement modes, disable total-target requests before
  removing ReplaceMode from callers. Sending the same positive quantity
  without that field would select mode 1.
- To roll back directory binding, remove calls to SetFuturesDirectory
  and the replacement ExpectedSecurityID field from the consumer.

Restore the previous SDK revision and its tests, then rebuild. Keep independent
ID, price, quantity and target checks in place before resuming. Never
resubmit uncertain commands as part of rollback.
