package main

import "testing"

func TestSurveyAgreesOnBothDefinitions(t *testing.T) {
	a := surveyTerms{PriceTick: "0.001", TickValue: "1", ContractSize: "1000", ExpirationDay: 20270319, Quote: "RUB"}
	c := candidate{terms: [2]surveyTerms{a, a}}
	if !c.agreeTerms() || c.Terms == nil || *c.Terms != a {
		t.Fatal("нет подтверждения")
	}
	for _, change := range []func(*surveyTerms){
		func(b *surveyTerms) { b.ContractSize = "100" },
		func(b *surveyTerms) { b.TickValue = "10" },
		func(b *surveyTerms) { b.ExpirationDay++ },
		func(b *surveyTerms) { b.SettleCurrency = "USD" },
		func(b *surveyTerms) { b.Status = "suspended" },
	} {
		c.terms[1] = a
		change(&c.terms[1])
		if c.agreeTerms() || c.Terms != nil {
			t.Fatal("расхождение справочника принято")
		}
	}
}
