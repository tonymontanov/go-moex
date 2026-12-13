package plaza

// ParticipantMoney — поля part выбранного раздела. Moment — календарное
// время обновления строки из CGate без часового пояса, суммы — десятичные рубли.
type ParticipantMoney struct {
	Free      string `json:"money_free"`
	Blocked   string `json:"money_blocked"`
	VMReserve string `json:"vm_reserve"`
	LimitsSet bool   `json:"limits_set"`
	Moment    string `json:"moment"`
}

type FundsSnapshot struct {
	Account  string `json:"account"`
	Life     int64  `json:"part_life"`
	Revision int64  `json:"part_revision"`
	ParticipantMoney
}

// ParticipantFunds публикует только единственную денежную строку после
// commit и ONLINE. Пустая строка видимости не подтверждает нулевые средства.
func (r *Replica) ParticipantFunds() (FundsSnapshot, bool) {
	s := r.states[Participant]
	if s == nil || s.tx || !s.online || s.life <= 0 {
		return FundsSnapshot{}, false
	}
	rows := s.rows("part")
	if len(rows) != 1 || rows[0].funds == nil {
		return FundsSnapshot{}, false
	}
	return FundsSnapshot{Account: r.account, Life: s.life, Revision: rows[0].Rev, ParticipantMoney: *rows[0].funds}, true
}
