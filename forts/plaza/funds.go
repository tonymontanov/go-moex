package plaza

import "errors"

// ParticipantMoney — поля part выбранного раздела. Moment — календарное
// время обновления строки из CGate без часового пояса, суммы — десятичные рубли.
type ParticipantMoney struct {
	Free      string `json:"money_free"`
	Blocked   string `json:"money_blocked"`
	VMReserve string `json:"vm_reserve"`
	LimitsSet bool   `json:"limits_set"`
	Moment    string `json:"moment"`
}

// ParticipantMoney returns a copy of the selected PART fields. Visibility-only
// rows and tombstones carry no monetary evidence.
func (r *Row) ParticipantMoney() (ParticipantMoney, bool) {
	if r == nil || r.Removed || r.funds == nil {
		return ParticipantMoney{}, false
	}
	return *r.funds, true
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
	if r.replicaErr != nil || s == nil || s.tx || !s.online || s.life <= 0 {
		return FundsSnapshot{}, false
	}
	rows := s.rows("part")
	if len(rows) != 1 || rows[0].funds == nil {
		return FundsSnapshot{}, false
	}
	return FundsSnapshot{Account: r.account, Life: s.life, Revision: rows[0].Rev, ParticipantMoney: *rows[0].funds}, true
}

type fundsRevision struct {
	rev   int64
	money ParticipantMoney
}

// Проверка до фильтрации повторов в таблице. Сравниваем только денежную
// строку своего раздела. История сохраняется при переподключении в той же
// жизни потока. Откат не меняет ни историю, ни опубликованную строку.
func (r *Replica) checkFunds(s *streamState) error {
	last := r.fundsByLife[s.life]
	for _, e := range s.pending {
		if e.Table != "part" || e.Row == nil || e.Row.Removed || e.Row.funds == nil {
			continue
		}
		if s.life <= 0 {
			return errors.New("part: missing replication life")
		}
		next := fundsRevision{rev: e.Row.Rev, money: *e.Row.funds}
		if next.rev < last.rev {
			return errors.New("part: funds revision regressed")
		}
		if next.rev == last.rev && next.money != last.money {
			return errors.New("part: conflicting funds at same revision")
		}
		last = next
	}
	if last.rev > 0 {
		if r.fundsByLife == nil {
			r.fundsByLife = make(map[int64]fundsRevision)
		}
		r.fundsByLife[s.life] = last
	}
	return nil
}
