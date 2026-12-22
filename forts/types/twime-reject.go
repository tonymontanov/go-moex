package types

// TWIMEBusinessReject сохраняет реквизиты ответа 5009. NewOrder означает,
// что при получении сообщения SDK ещё ожидал ответ на постановку.
type TWIMEBusinessReject struct {
	ClOrdID, Timestamp uint64
	OrdRejReason       int32
	NewOrder           bool
}

func (*TWIMEBusinessReject) Error() string { return "TWIME BusinessMessageReject" }
