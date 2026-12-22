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
a retry. Preserve the used IDs and reconcile outstanding exposure
externally across process restarts.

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
replacement without a known Side, the first validated execution of the
replacement establishes its side.

## Exact prices and confirmed ticks

CreateOrder and ModifyOrder accept nonzero, exact Price16.5 values.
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
that never configure a directory retain wire-only price validation.
SetSecurityID supplies no tick data.

## Rollback

Stop new submissions, preserve the request log and reconcile orders,
fills and uncertain IDs. Remove calls to SetFuturesDirectory and the
replacement ExpectedSecurityID field from the consumer, restore the
previous SDK revision and its tests, then rebuild. Keep independent
ID, price, quantity and target checks in place before resuming. Never
resubmit uncertain commands as part of rollback.
