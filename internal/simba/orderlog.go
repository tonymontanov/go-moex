package simba

import (
	"encoding/binary"
	"errors"
	"math"
)

// OrderLogIdentity checks the entire v10 ORDERS-LOG datagram before it
// can serve as Replay evidence. Sessionless messages cannot bind a gap.
func OrderLogIdentity(raw []byte, seq uint32) (uint32, uint64, error) {
	p, err := ParsePacket(raw, SchemaVersion10)
	if err != nil {
		return 0, 0, err
	}
	inc, ok := p.Incremental()
	h := p.Header()
	if !ok || h.IsStartOfSnapshot() || h.IsEndOfSnapshot() || inc.TransactTime > h.SendingTime || inc.ExchangeTradingSessionID == 0 || inc.ExchangeTradingSessionID == NullUint32 || h.MsgSeqNum != seq || h.SendingTime == 0 || h.SendingTime > math.MaxInt64 {
		return 0, 0, errors.New("неподходящий номер, сессия или время инкрементального пакета")
	}
	for count := 0; ; count++ {
		msg, has, err := p.Next()
		if err != nil {
			return 0, 0, err
		}
		if !has {
			if count == 0 {
				return 0, 0, errors.New("пакет не содержит сообщений")
			}
			return inc.ExchangeTradingSessionID, h.SendingTime, nil
		}
		if msg.Header.SchemaID != SchemaID || msg.Header.Version != SchemaVersion10 {
			return 0, 0, ErrSchemaVersion
		}
		size := int(msg.Header.BlockLength)
		valid := false
		switch msg.Kind {
		case KindHeartbeat:
			valid = size == 0 && count == 0 && len(raw) == 36 && h.IsLastFragment()
		// A SequenceReset cannot establish continuity across a loss.
		case KindEmptyBook:
			valid = size == 4 && count == 0 && len(raw) == 40 && h.IsLastFragment()
		case KindBestPrices:
			_, decoded := msg.BestPrices()
			valid = size == 0 && decoded && binary.LittleEndian.Uint16(msg.Body()) == 36
		case KindOrderUpdate, KindOrderExecution:
			want := 50
			if msg.Kind == KindOrderExecution {
				want = 74
			}
			body := msg.Body()
			valid = size == want && body[size-2] <= 2 && (body[size-1] == '0' || body[size-1] == '1')
		}
		if !valid {
			return 0, 0, errors.New("некорректное сообщение ORDERS-LOG v10")
		}
	}
}
