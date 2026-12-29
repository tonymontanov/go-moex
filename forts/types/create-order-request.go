/*
FILE: forts/types/create-order-request.go

DESCRIPTION:
Parameters for TradingClient.CreateOrder → FIX 'New Order Single' (§4.1.1).
*/
package types

import "github.com/shopspring/decimal"

// CreateOrderRequest — new order parameters.
type CreateOrderRequest struct {
	// ClOrdLinkID — внешний номер TWIME, тег 583. Ноль оставляет обычное
	// поведение SDK. Область уникальности обеспечивает владелец сессии.
	ClOrdLinkID int32
	// ExpectedSecurityID проверяется перед TWIME-отправкой, когда известна привязка.
	ExpectedSecurityID int32

	Symbol string
	Side   Side
	// Price — limit price. Mandatory: FORTS FIX Gate has no Market OrdType
	// (see enums.go doc) — pass an aggressive price + TimeInForceIOC/FOK to
	// emulate one. Must be nonzero and exactly representable in Price16.5.
	// TWIME requires a positive price.
	// SetFuturesDirectory additionally enforces the confirmed price step.
	Price decimal.Decimal
	// Quantity — order size in contracts (must be > 0).
	Quantity int64
	// ClientOrderID (tag 11) is generated when empty. FIX treats it as
	// text. TWIME accepts decimal integers in [1, 2^64-2], ignoring
	// leading zeros. Use a fresh ID for every transmitted request.
	ClientOrderID string
	// TimeInForce — default TimeInForceDay if zero value.
	TimeInForce TimeInForce
	// Account — 3-symbol client code (tag 1). Required by FIX Gate for New
	// Order Single ("1 Account Y* String3").
	Account string
	// ExpireDateYYYYMMDD — mandatory when TimeInForce == TimeInForceGTD.
	ExpireDateYYYYMMDD string
}
