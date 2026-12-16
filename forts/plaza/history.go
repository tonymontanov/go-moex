package plaza

// ClearedPositions — исторический срез CLR, не начальная позиция текущей сессии.
type ClearedPositions struct {
	Life int64
	Rows []ClearedPosition
}
type ClearedPosition struct {
	Instrument, Session  int32
	Revision, Begin, End int64
	Moment               string
}
type History struct{ *Replica }

func NewClearedPositions(account string) *History {
	r := &Replica{clearing: true, account: account, states: make(map[Stream]*streamState)}
	r.reset(Clearing, 0)
	r.reset(Participant, 0)
	return &History{r}
}
func (h *History) Snapshot() *ClearedPositions {
	s := h.states[Clearing]
	if !s.online || s.life <= 0 || s.tx || !h.ParticipantVisible() {
		return nil
	}
	result := &ClearedPositions{Life: s.life, Rows: []ClearedPosition{}}
	for _, r := range s.rows("fut_pos") {
		if r.Instrument <= 0 || r.Session <= 0 || r.exchangeMoment == "" {
			return nil
		}
		result.Rows = append(result.Rows, ClearedPosition{r.Instrument, r.Session, r.Rev, r.tradeOpening, r.Quantity, r.exchangeMoment})
	}
	return result
}
