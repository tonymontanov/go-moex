// Package spectraim представляет расчёт фьючерсного портфеля в SpectraIM.
// Результаты моделирования не подтверждают полноту исходных данных или разрешение на торги.
package spectraim

import (
	"context"
	"errors"
	"math"
	"regexp"
)

type Position struct {
	Instrument                 string
	Quantity, ClearingQuantity int64
	AveragePrice               float64
}

type Order struct {
	ID         string
	Instrument string
	Buy        bool
	Price      float64
	Quantity   int64
}

// Portfolio описывает одного клиента. Источник обязан подтвердить полноту исходного
// среза, включая явную позицию по целевому фьючерсу, даже при нулевом остатке.
type Portfolio struct {
	Account   string
	Positions []Position
	Orders    []Order
}

// Requirements хранит результаты в единицах API. Доступность уровней фирмы
// и расчётного кода зависит от редакции библиотеки и охвата портфеля.
type Requirements struct {
	Volatility, Delivery, Client, Firm, Settlement float64
}

type Comparison struct {
	Before, After Requirements
}

// Calculator принадлежит одному расчёту. До вызова должны быть загружены
// параметры и иерархия. Закрыть экземпляр необходимо и при ошибке.
type Calculator interface {
	SetPosition(account string, position Position) (Requirements, error)
	ChangeOrder(account string, change Order) (Requirements, error)
}

var accountPattern = regexp.MustCompile("^[A-Za-z0-9]{7}$")
var instrumentPattern = regexp.MustCompile("^[A-Za-z0-9_][A-Za-z0-9_.-]{0,23}$")
var ErrInput = errors.New("неполный или противоречивый портфель SpectraIM")
var ErrResult = errors.New("некорректное обеспечение SpectraIM")

func validPrice(v float64) bool { return v > 0 && !math.IsInf(v, 0) }

func validOrder(o Order) bool {
	return instrumentPattern.MatchString(o.Instrument) && validPrice(o.Price) && o.Quantity > 0
}

func (r Requirements) valid() bool {
	for _, v := range []float64{r.Volatility, r.Delivery, r.Client, r.Firm, r.Settlement} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return false
		}
	}
	return true
}

func validate(p Portfolio, next Order, replaceID string) (Order, error) {
	if !accountPattern.MatchString(p.Account) || next.ID != "" || !validOrder(next) {
		return Order{}, ErrInput
	}
	positions := make(map[string]bool)
	for _, v := range p.Positions {
		if !instrumentPattern.MatchString(v.Instrument) || positions[v.Instrument] || !(validPrice(v.AveragePrice) || v.Quantity == 0 && v.AveragePrice == 0) {
			return Order{}, ErrInput
		}
		positions[v.Instrument] = true
	}
	if !positions[next.Instrument] {
		return Order{}, ErrInput
	}
	orders := make(map[string]Order)
	for _, o := range p.Orders {
		if o.ID == "" || !validOrder(o) || !positions[o.Instrument] || orders[o.ID].ID != "" {
			return Order{}, ErrInput
		}
		orders[o.ID] = o
	}
	old := orders[replaceID]
	if replaceID != "" && (old.ID == "" || old.Instrument != next.Instrument || old.Buy != next.Buy) {
		return Order{}, ErrInput
	}
	return old, nil
}

// Compare воспроизводит исходное состояние один раз. При замене сначала
// вычитает точный остаток своей заявки по старой цене. Вызовы меняют только
// локальную модель обеспечения. Изменять переданные срезы во время вызова нельзя.
func Compare(ctx context.Context, c Calculator, p Portfolio, next Order, replaceID string) (Comparison, error) {
	old, err := validate(p, next, replaceID)
	if err != nil || c == nil {
		return Comparison{}, ErrInput
	}
	var current Requirements
	check := func(r Requirements, err error) error {
		if err != nil {
			return err
		}
		if !r.valid() {
			return ErrResult
		}
		current = r
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return Comparison{}, err
	}
	for _, v := range p.Positions {
		if err := check(c.SetPosition(p.Account, v)); err != nil {
			return Comparison{}, err
		}
	}
	for _, o := range p.Orders {
		if err := check(c.ChangeOrder(p.Account, o)); err != nil {
			return Comparison{}, err
		}
	}
	before := current
	if replaceID != "" {
		old.Quantity = -old.Quantity
		if err := check(c.ChangeOrder(p.Account, old)); err != nil {
			return Comparison{}, err
		}
	}
	if err := check(c.ChangeOrder(p.Account, next)); err != nil {
		return Comparison{}, err
	}
	return Comparison{Before: before, After: current}, nil
}
