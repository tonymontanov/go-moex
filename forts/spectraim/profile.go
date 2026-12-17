package spectraim

import "math"

// Margin содержит параметры соответствующего уровня из одного среза INFO.
type Margin struct {
	Rule, Calendar, Inter int32
	ShortRatio            float64
}

type Profile struct {
	SettlementID, Account                                           string
	Settlement, Firm, Client                                        Margin
	FirmDelivery, BrokerType, ClientDelivery, NoDiscount, RiskLevel int32
	FirmWeight, DefaultWeight, ClientWeight, GORatio                float64
	DefaultNOV, ClientNOV                                           int8
}

func (p Profile) valid(account string) bool {
	if p.Account != account || !accountPattern.MatchString(account) || !instrumentPattern.MatchString(p.SettlementID) || len(p.SettlementID) > 12 || p.Settlement.ShortRatio != 1 {
		return false
	}
	for i, m := range []Margin{p.Settlement, p.Firm, p.Client} {
		if (i < 2 && (m.Rule < 2 || m.Rule > 4)) || (i == 2 && m.Rule != 0) || m.Calendar < 3 || m.Calendar > 4 || m.Inter < 3 || m.Inter > 4 || !(m.ShortRatio >= 0 && m.ShortRatio <= 1) {
			return false
		}
	}
	// Клиент может наследовать NClr2Delivery и ExpWeight от фирмы.
	if p.ClientWeight != -1 && !(p.ClientWeight >= 0 && p.ClientWeight <= 1) {
		return false
	}
	for _, v := range []float64{p.FirmWeight, p.DefaultWeight} {
		if !(v >= 0 && v <= 1) {
			return false
		}
	}
	return p.FirmDelivery >= 0 && p.ClientDelivery >= -1 && p.BrokerType >= 0 && p.BrokerType <= 2 &&
		p.NoDiscount >= 0 && p.NoDiscount <= 1 && p.RiskLevel >= 0 && p.RiskLevel <= 4 &&
		p.GORatio > 0 && !math.IsInf(p.GORatio, 0) && p.DefaultNOV >= 0 && p.DefaultNOV <= 1 && p.ClientNOV >= -1 && p.ClientNOV <= 1
}
