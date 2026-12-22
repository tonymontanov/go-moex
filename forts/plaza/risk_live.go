//go:build linux && amd64 && cgate && cgo

package plaza

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

func ReadRiskParameters(ctx context.Context, account, dir, ini string, port int) (RiskParameters, error) {
	return riskSnapshot(ctx, false, false, func(emit func(Event) error) error {
		return readStreams(ctx, account, dir, ini, port, emit, []Stream{riskInfo}, "", false)
	})
}

func (l *listener) decodeRisk(name string, r Row, value func(string) []byte) (Row, error) {
	if len(l.account) != 7 {
		return Row{}, errors.New("missing risk account")
	}
	switch name {
	case "investor", "dealer", "rmt_im":
		if fieldText(value("client_code")) != l.account {
			return r, nil
		}
	case "brokers_base_contracts_params":
		if fieldText(value("broker_code")) != l.account[:4] {
			return r, nil
		}
	}
	values := make(map[string]string)
	invalid := errors.New("invalid risk parameter")
	for _, spec := range strings.Fields(riskLayout(l.name)[name]) {
		k, kind, _ := strings.Cut(spec, ":")
		if k == "client_code" || k == "broker_code" {
			continue
		}
		b := value(k)
		var text string
		switch {
		case kind == "i1" && len(b) == 1:
			text = strconv.Itoa(int(int8(b[0])))
		case kind == "i4" && len(b) == 4:
			text = strconv.FormatInt(int64(int32(binary.LittleEndian.Uint32(b))), 10)
		case kind == "i8" && len(b) == 8:
			text = strconv.FormatInt(int64(binary.LittleEndian.Uint64(b)), 10)
		case kind == "f" && len(b) == 8:
			n := math.Float64frombits(binary.LittleEndian.Uint64(b))
			if math.IsNaN(n) || math.IsInf(n, 0) {
				return Row{}, invalid
			}
			text = strconv.FormatFloat(n, 'g', -1, 64)
		case kind == "t":
			t, err := exchangeTime(b)
			if err != nil {
				return Row{}, err
			}
			text = t
		case strings.HasPrefix(kind, "d"):
			_, digits, _ := strings.Cut(kind, ".")
			scale, e := strconv.Atoi(digits)
			if e != nil {
				return Row{}, invalid
			}
			text, e = readDecimal(kind, b, int32(scale))
			if e != nil {
				return Row{}, e
			}
		case strings.HasPrefix(kind, "c"):
			text = fieldText(b)
			if !utf8.ValidString(text) {
				return Row{}, invalid
			}
		default:
			return Row{}, errors.New("unsupported risk field " + name + "." + k)
		}
		values[k] = text
	}
	raw, err := json.Marshal(values)
	r.selectedClient, r.riskData = true, string(raw)
	return r, err
}

// ReadRiskPair получает INFO и REFDATA на одном соединении. Границы
// потоков независимы, поэтому возвращаются оба номера жизни.
func ReadRiskPair(ctx context.Context, account, login, dir, ini string, port int) (RiskParameters, error) {
	if login == "" {
		return RiskParameters{}, errors.New("missing risk profile")
	}
	return riskSnapshot(ctx, true, false, func(emit func(Event) error) error {
		return readStreams(ctx, account, dir, ini, port, emit, []Stream{riskInfo, riskReference}, login, false)
	})
}

// ReadRiskMonitor добавляет к параметрам биржевую оценку без заявок.
// Доступ к RMT проверяется отдельно от обычного чтения INFO и REFDATA.
func ReadRiskMonitor(ctx context.Context, account, login, dir, ini string, port int) (RiskParameters, error) {
	if login == "" {
		return RiskParameters{}, errors.New("missing risk profile")
	}
	return riskSnapshot(ctx, true, true, func(emit func(Event) error) error {
		return readStreams(ctx, account, dir, ini, port, emit, []Stream{riskInfo, riskReference, riskMonitor}, login, false)
	})
}

// ObserveRiskMonitor возвращает конечный согласованный срез и статистику
// непрерывной подписки после первого снимка. Не выдаёт разрешение на торги.
func ObserveRiskMonitor(ctx context.Context, account, login, dir, ini string, port int, duration time.Duration) (RiskParameters, error) {
	if login == "" || duration <= 0 {
		return RiskParameters{}, errors.New("invalid risk observation")
	}
	return observeRisk(ctx, true, true, duration, time.Now, func(emit func(Event) error, poll func() error) error {
		return pollStreams(ctx, account, dir, ini, port, emit, []Stream{riskInfo, riskReference, riskMonitor}, login, false, poll)
	})
}
