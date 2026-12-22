/*
FILE: forts/types/modify-order-request.go

DESCRIPTION:
Parameters for TradingClient.ModifyOrder over TWIME or FIX Gate.
FORTS supports price/quantity replace only (no side or symbol switch).
*/
package types

import "github.com/shopspring/decimal"

// TWIMEReplaceMode selects the quantity basis of OrderReplaceRequest.
// The empty value preserves the SDK's automatic choice.
type TWIMEReplaceMode string

const (
	// TWIMEReplaceKeepLeaves keeps the current remainder. NewQuantity must be zero.
	TWIMEReplaceKeepLeaves TWIMEReplaceMode = "0"
	// TWIMEReplaceSetLeaves sets a positive new remainder, excluding prior fills.
	TWIMEReplaceSetLeaves TWIMEReplaceMode = "1"
	// TWIMEReplaceSetTotal sets a positive target including all prior fills.
	// An addressed cancellation at or below CumQty returns the canceled order.
	TWIMEReplaceSetTotal TWIMEReplaceMode = "3"
)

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
	// NewQuantity is mandatory and positive on FIX. By default on TWIME
	// zero preserves the remainder and a positive value sets a new remainder.
	NewQuantity int64
	// ReplaceMode overrides the automatic choice on TWIME only.
	ReplaceMode TWIMEReplaceMode
}
