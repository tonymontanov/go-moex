//go:build amd64 && cgo && spectraim

package spectraim

/*
#include <stdlib.h>
#include "bridge.h"
*/
import "C"

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"unsafe"
)

type nativeCalculator struct{ handle C.intptr_t }

var _ Calculator = nativeCalculator{}

func result(code C.int32_t, v C.im_result) (Requirements, error) {
	if code != 0 {
		return Requirements{}, fmt.Errorf("SpectraIM: код %d", int32(code))
	}
	return Requirements{float64(v.volatility), float64(v.delivery), float64(v.client), float64(v.firm), float64(v.settlement)}, nil
}

func (n nativeCalculator) SetPosition(account string, p Position) (Requirements, error) {
	a, i := C.CString(account), C.CString(p.Instrument)
	defer C.free(unsafe.Pointer(a))
	defer C.free(unsafe.Pointer(i))
	var out C.im_result
	rc := C.im_position(n.handle, a, i, C.int64_t(p.Quantity), C.double(p.AveragePrice), C.int64_t(p.ClearingQuantity), &out)
	return result(rc, out)
}
func (n nativeCalculator) ChangeOrder(account string, o Order) (Requirements, error) {
	a, i := C.CString(account), C.CString(o.Instrument)
	defer C.free(unsafe.Pointer(a))
	defer C.free(unsafe.Pointer(i))
	var buy C.int32_t
	if o.Buy {
		buy = 1
	}
	var out C.im_result
	rc := C.im_order(n.handle, a, i, buy, C.double(o.Price), C.int64_t(o.Quantity), &out)
	return result(rc, out)
}

var process sync.Mutex

func margin(m Margin) C.im_margin {
	return C.im_margin{rule: C.int32_t(m.Rule), calendar: C.int32_t(m.Calendar), inter: C.int32_t(m.Inter), short_ratio: C.double(m.ShortRatio)}
}

func register(n nativeCalculator, p Profile) C.int32_t {
	s, b, a := C.CString(p.SettlementID), C.CString(p.Account[:4]), C.CString(p.Account)
	defer C.free(unsafe.Pointer(s))
	defer C.free(unsafe.Pointer(b))
	defer C.free(unsafe.Pointer(a))
	profile := C.im_profile{settlement: margin(p.Settlement), firm: margin(p.Firm), client: margin(p.Client),
		firm_delivery: C.int32_t(p.FirmDelivery), broker_type: C.int32_t(p.BrokerType), client_delivery: C.int32_t(p.ClientDelivery),
		no_discount: C.int32_t(p.NoDiscount), risk_level: C.int32_t(p.RiskLevel), firm_weight: C.double(p.FirmWeight),
		default_weight: C.double(p.DefaultWeight), client_weight: C.double(p.ClientWeight), go_ratio: C.double(p.GORatio),
		default_nov: C.int8_t(p.DefaultNOV), client_nov: C.int8_t(p.ClientNOV)}
	return C.im_register(n.handle, s, b, a, &profile)
}

// CompareT1 требует изолированный процесс с выделенным роутером im.t1 на
// локальном порту 4002 и неизменяемым ini из тестового комплекта 9.12.4418.
// Внешний процесс отвечает за маршрут, срок выполнения нативных вызовов и
// полноту исходного портфеля. Результат одного клиента недостаточен для
// подтверждения покрытия всей фирмы и расчётного кода.
func CompareT1(ctx context.Context, ini, login, password string, profile Profile, p Portfolio, next Order, replaceID string) (out Comparison, err error) {
	if _, e := validate(p, next, replaceID); e != nil || !profile.valid(p.Account) {
		return Comparison{}, ErrInput
	}
	if ctx.Err() != nil {
		return Comparison{}, ctx.Err()
	}
	for _, v := range []string{ini, login, password} {
		if v == "" || strings.IndexByte(v, 0) >= 0 {
			return Comparison{}, ErrInput
		}
	}
	if !process.TryLock() {
		return Comparison{}, errors.New("SpectraIM уже занят")
	}
	defer process.Unlock()
	raw, e := os.ReadFile(ini)
	if e != nil || fmt.Sprintf("%x", sha256.Sum256(raw)) != "36904bf9e0b6c43c80ff2fd6fe7fe59fe70a940b16811acbe4bb612b86fd98d9" {
		return Comparison{}, ErrInput
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if Version() != "9.12.80.4897" {
		return Comparison{}, errors.New("непроверенная версия SpectraIM")
	}
	path, user, secret := C.CString(ini), C.CString(login), C.CString(password)
	defer C.free(unsafe.Pointer(path))
	defer C.free(unsafe.Pointer(user))
	defer func() {
		clear(unsafe.Slice((*byte)(unsafe.Pointer(secret)), len(password)))
		C.free(unsafe.Pointer(secret))
	}()
	check := func(code C.int32_t) error {
		if code != 0 {
			return fmt.Errorf("SpectraIM: код %d", int32(code))
		}
		return nil
	}
	cleanup := func(code C.int32_t) {
		if e := errors.Join(check(code), ctx.Err()); e != nil {
			err = errors.Join(err, e)
			out = Comparison{}
		}
	}
	if e = check(C.im_init(path, user, secret)); e != nil {
		return Comparison{}, e
	}
	defer func() { cleanup(C.im_deinit()) }()
	var n nativeCalculator
	if e = check(C.im_create(&n.handle)); e != nil {
		return Comparison{}, e
	}
	defer func() { cleanup(C.im_destroy(n.handle)) }()
	if ctx.Err() != nil {
		return Comparison{}, ctx.Err()
	}
	if e = check(C.im_load(n.handle)); e != nil {
		return Comparison{}, e
	}
	if ctx.Err() != nil {
		return Comparison{}, ctx.Err()
	}
	if e = check(register(n, profile)); e != nil {
		return Comparison{}, e
	}
	return Compare(ctx, n, p, next, replaceID)
}
