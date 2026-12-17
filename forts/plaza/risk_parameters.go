package plaza

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

const riskInfo Stream = "FORTS_INFO_REPL"

// Параметры фьючерсов для диагностики покрытия. Это не результат расчёта
// начальной маржи. Отсутствие строки клиента не означает нулевой риск.
type RiskParameters struct {
	Life   int64                      `json:"life"`
	Online time.Time                  `json:"online_at"`
	Tables map[string][]RiskParameter `json:"tables"`
	Digest string                     `json:"sha256"`
}

type RiskParameter struct {
	Revision int64             `json:"revision"`
	Values   map[string]string `json:"values"`
}

var riskFields = map[string]string{
	"currency_params":               "currency_id:i4 radius:f",
	"base_contracts_params":         "base_contract_code:c25 code_mcs:c25 volat_num:i1 has_options:i1 percent_rate:d16.5 somc:f msp_type:i1 currency_id:i4 spot_price:f mr1:f mr2:f mr3:f mr1_lrc:f mr2_lrc:f mr3_lrc:f mr1_mrc:f mr2_mrc:f mr3_mrc:f mr1_hrc:f mr2_hrc:f mr3_hrc:f mr1_erc:f mr2_erc:f mr3_erc:f lk1:i8 lk2:i8 risk_points_n:i4 window_size:f option_model:i1 asset_class:i4 cf_risk:f signs:i4",
	"futures_params":                "isin:c25 isin_id:i4 base_contract_code:c25 risk_range_center:d16.5 spread_aspect:i1 step_price:f exp_date:t settlement_price:d16.5 min_step:f lot:i4 xlot_volume:f attribute:i4 interest_rate_risk_up:f interest_rate_risk_down:f time_to_expiration:f normalized_spot:f mr_addon_up:f mr_addon_down:f enforce_ims_half_netting:i1 tas_base_fut_isin_id:i4",
	"investor":                      "client_code:c7 calendar_spread_margin_type:i1 num_clr_2delivery:i4 exp_weight:d3.2 coeff_im:d16.5 no_fut_discount:i1 short_option_minimum_charge_ratio:d5.3 ics_margin_type:i1 is_blank:i4 client_risk_level:i4 xstatus:i8 not_use_nov:i4",
	"dealer":                        "client_code:c7 margin_type:i1 calendar_spread_margin_type:i1 check_limit_on_withdrawal:i1 limit_tied_money:i1 num_clr_2delivery:i4 exp_weight:d3.2 coeff_im:d16.5 no_fut_discount:i1 num_clr_2delivery_client_default:i4 exp_weight_client_default:d3.2 no_fut_discount_client_default:i1 short_option_minimum_charge_ratio:d5.3 ics_margin_type:i1 order_allowed_in_morning_session:i1 order_allowed_in_weekend_session:i1 not_use_nov_client_default:i1",
	"common_params":                 "common_rev:i4 edge_coeff:f",
	"brokers_base_contracts_params": "broker_code:c4 base_contract_code:c25 coeff_im:d16.5",
}

func riskSnapshot(ctx context.Context, read func(func(Event) error) error) (RiskParameters, error) {
	var out RiskParameters
	replica := &Replica{states: make(map[Stream]*streamState)}
	replica.reset(riskInfo, 0)
	done := errors.New("risk snapshot complete")
	type key struct {
		table string
		rev   int64
	}
	seen := make(map[key]Row)
	err := read(func(e Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.Stream != riskInfo || e.Kind == "close" {
			return fmt.Errorf("risk stream closed before ONLINE: life=%d rows=%d", replica.states[riskInfo].life, len(seen))
		}
		if e.Kind == "life" {
			clear(seen)
		}
		s := replica.states[riskInfo]
		// В исходном снимке INFO биржа может очистить таблицу до
		// заполнения. Сброс применяем в той же транзакции, что и данные.
		reset := func(change Event) bool {
			if change.Kind != "clear" || change.Value != math.MaxInt64 {
				return false
			}
			for k := range seen {
				if k.table == change.Table {
					delete(seen, k)
				}
			}
			return true
		}
		if !s.tx {
			reset(e)
		}
		if e.Kind == "commit" {
			for _, change := range s.pending {
				if reset(change) || change.Kind != "row" {
					continue
				}
				row := *change.Row
				k := key{change.Table, row.Rev}
				if old, ok := seen[k]; ok && old != row {
					return errors.New("conflicting risk parameters")
				}
				seen[k] = row
			}
		}
		if err := replica.Apply(e); err != nil {
			return err
		}
		if e.Kind != "online" {
			return nil
		}
		tables := make(map[string][]RiskParameter)
		for name := range riskFields {
			tables[name] = []RiskParameter{}
			for _, row := range s.rows(name) {
				if !row.selectedClient {
					continue
				}
				var values map[string]string
				if json.Unmarshal([]byte(row.riskData), &values) != nil || len(values) == 0 {
					return errors.New("invalid risk row")
				}
				tables[name] = append(tables[name], RiskParameter{row.Rev, values})
			}
		}
		if len(tables["futures_params"]) == 0 || len(tables["base_contracts_params"]) == 0 {
			return errors.New("no futures risk data")
		}
		raw, err := json.Marshal(tables)
		if err != nil {
			return err
		}
		out = RiskParameters{s.life, time.Now().UTC(), tables, fmt.Sprintf("%x", sha256.Sum256(raw))}
		return done
	})
	if errors.Is(err, done) {
		return out, nil
	}
	if err == nil {
		err = errors.New("incomplete risk stream")
	}
	return RiskParameters{}, err
}
