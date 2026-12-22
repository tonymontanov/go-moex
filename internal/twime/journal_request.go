package twime

import "github.com/tonymontanov/go-moex/internal/sbe"

// request decodes the owned client frame on the consumer. Offsets mirror
// the Append methods in messages.go. Reads are bounded by the fixed slot.
// CertificationLine checks the actual header, length and every byte by
// re-encoding before it emits a redacted line.
func (e *journalEvent) request() (Marshaler, error) {
	b := e.body[:]
	switch e.header.TemplateID {
	case TemplateEstablish:
		return Establish{Timestamp: sbe.U64(b, 0), KeepaliveInterval: sbe.U32(b, 8), Credentials: string(b[12 : 12+CredentialsLen])}, nil
	case TemplateSequence:
		return DecodeSequence(b)
	case TemplateTerminate:
		return DecodeTerminate(b)
	case TemplateRetransmitRequest:
		return RetransmitRequest{Timestamp: sbe.U64(b, 0), FromSeqNo: sbe.U64(b, 8), Count: sbe.U32(b, 16)}, nil
	case TemplateNewOrderSingle:
		return NewOrderSingle{
			ClOrdID: sbe.U64(b, 0), ExpireDate: sbe.U64(b, 8), Price: sbe.I64(b, 16),
			SecurityID: sbe.I32(b, 24), ClOrdLinkID: sbe.I32(b, 28), OrderQty: sbe.U32(b, 32),
			ComplianceID: ComplianceID(b[36]), TimeInForce: TimeInForce(b[37]), Side: Side(b[38]),
			ClientFlags: ClientFlags(b[39]), Account: string(b[40 : 40+AccountLen]),
		}, nil
	case TemplateNewOrderIceberg:
		return NewOrderIceberg{
			ClOrdID: sbe.U64(b, 0), ExpireDate: sbe.U64(b, 8), Price: sbe.I64(b, 16),
			SecurityID: sbe.I32(b, 24), ClOrdLinkID: sbe.I32(b, 28), DisplayQty: sbe.U32(b, 32),
			DisplayVarianceQty: sbe.U32(b, 36), OrderQty: sbe.U32(b, 40), ComplianceID: ComplianceID(b[44]),
			Side: Side(b[45]), ClientFlags: ClientFlags(b[46]), Account: string(b[47 : 47+AccountLen]),
		}, nil
	case TemplateNewOrderIcebergX:
		return NewOrderIcebergX{
			ClOrdID: sbe.U64(b, 0), ExpireDate: sbe.U64(b, 8), Price: sbe.I64(b, 16),
			SecurityID: sbe.I32(b, 24), ClOrdLinkID: sbe.I32(b, 28), DisplayQty: sbe.U32(b, 32),
			DisplayVarianceQty: sbe.U32(b, 36), OrderQty: sbe.U32(b, 40), ComplianceID: ComplianceID(b[44]),
			TimeInForce: TimeInForce(b[45]), Side: Side(b[46]), ClientFlags: ClientFlags(b[47]), Account: string(b[48 : 48+AccountLen]),
		}, nil
	case TemplateOrderCancelRequest, TemplateOrderIcebergCancelRequest:
		m := OrderCancelRequest{
			ClOrdID: sbe.U64(b, 0), OrderID: sbe.I64(b, 8), SecurityID: sbe.I32(b, 16),
			ClientFlags: ClientFlags(b[20]), Account: string(b[21 : 21+AccountLen]),
		}
		if e.header.TemplateID == TemplateOrderIcebergCancelRequest {
			return OrderIcebergCancelRequest(m), nil
		}
		return m, nil
	case TemplateOrderReplaceRequest:
		return OrderReplaceRequest{
			ClOrdID: sbe.U64(b, 0), OrderID: sbe.I64(b, 8), Price: sbe.I64(b, 16),
			OrderQty: sbe.U32(b, 24), ClOrdLinkID: sbe.I32(b, 28), SecurityID: sbe.I32(b, 32),
			ComplianceID: ComplianceID(b[36]), Mode: ReplaceMode(b[37]), ClientFlags: ClientFlags(b[38]),
			Account: string(b[39 : 39+AccountLen]),
		}, nil
	case TemplateOrderIcebergReplaceRequest:
		return OrderIcebergReplaceRequest{
			ClOrdID: sbe.U64(b, 0), OrderID: sbe.I64(b, 8), Price: sbe.I64(b, 16),
			ClOrdLinkID: sbe.I32(b, 24), SecurityID: sbe.I32(b, 28), ComplianceID: ComplianceID(b[32]),
			ClientFlags: ClientFlags(b[33]), Account: string(b[34 : 34+AccountLen]),
		}, nil
	case TemplateOrderMassCancelRequest:
		return OrderMassCancelRequest{
			ClOrdID: sbe.U64(b, 0), ClOrdLinkID: sbe.I32(b, 8), SecurityID: sbe.I32(b, 12),
			SecurityType: SecurityType(b[16]), Side: Side(b[17]), Account: string(b[18 : 18+AccountLen]),
			SecurityGroup: string(b[25 : 25+SecurityGroupLen]),
		}, nil
	case TemplateOrderMassCancelByBFLimitRequest:
		return OrderMassCancelByBFLimitRequest{ClOrdID: sbe.U64(b, 0), Account: string(b[8 : 8+AccountLen])}, nil
	}
	return nil, errJournalFrame
}
