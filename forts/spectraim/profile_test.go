package spectraim

import "testing"

func TestProfile(t *testing.T) {
	m := Margin{Rule: 4, Calendar: 4, Inter: 4, ShortRatio: 1}
	base := Profile{Account: "TEST001", SettlementID: "12345", Settlement: m, Firm: m, Client: Margin{Calendar: 3, Inter: 3, ShortRatio: 1}, GORatio: 1}
	for _, tc := range []struct {
		name  string
		valid bool
		edit  func(*Profile)
	}{
		{"base", true, func(*Profile) {}},
		{"inherit", true, func(p *Profile) { p.ClientDelivery = -1; p.ClientWeight = -1 }},
		{"identifier", true, func(p *Profile) { p.SettlementID = "123456789012" }},
		{"too-long", false, func(p *Profile) { p.SettlementID = "1234567890123" }},
		{"ratio", false, func(p *Profile) { p.Settlement.ShortRatio = 0 }},
		{"negative", false, func(p *Profile) { p.ClientWeight = -0.5 }},
		{"firm", false, func(p *Profile) { p.FirmWeight = -1 }},
		{"delivery", false, func(p *Profile) { p.ClientDelivery = -2 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := base
			tc.edit(&p)
			if p.valid(base.Account) != tc.valid {
				t.Fatal("неверная проверка профиля")
			}
		})
	}
}
