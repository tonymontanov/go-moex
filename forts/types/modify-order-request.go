/*
FILE: forts/types/modify-order-request.go

DESCRIPTION:
Parameters for TradingClient.ModifyOrder → FIX 'Order Cancel/Replace
Request' (§4.1.4). FORTS supports price/quantity replace only (no side
switch, no symbol switch).
*/
package types

import "github.com/shopspring/decimal"

// ModifyOrderRequest — order price/quantity replace parameters. Identify
// the original as in CancelOrderRequest.
type ModifyOrderRequest struct {
	// ClOrdLinkID — внешний номер TWIME, тег 583. Ноль оставляет обычное
	// поведение SDK. Область уникальности обеспечивает владелец сессии.
	ClOrdLinkID int32
	// ExpectedSecurityID pins the TWIME instrument when nonzero.
	ExpectedSecurityID int32

	Symbol string
	Side   Side
	// ClientOrderID — new ClOrdID for the replaced order (tag 11, mandatory).
	// If empty, the SDK generates one. TWIME uses the same canonical
	// decimal format for this ID and OrigClientOrderID.
	ClientOrderID     string
	OrderID           int64
	OrigClientOrderID string
	// NewPrice follows the same exact price and tick rules as CreateOrderRequest.Price.
	NewPrice decimal.Decimal
	// NewQuantity is mandatory and positive on FIX. On TWIME zero
	// preserves the working quantity, positive values replace it.
	NewQuantity int64
}
