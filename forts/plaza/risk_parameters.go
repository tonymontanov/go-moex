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
const riskMonitor Stream = "FORTS_RMT_REPL"

var monitorFields = map[string]string{"rmt_im": "client_code:c7 rev_heartbeat:i8 sess_id:i4 im_time:t client_risk_level:i4 rmt_im:d16.2 rmt_posrisk:d16.2 rmt_posrisk_at_settl:d16.2 rmt_vm:d26.2 rmt_vm_at_settl:d26.2 rmt_nov:d26.2 rmt_premium:d26.2"}

// Параметры фьючерсов для диагностики покрытия. Это не результат расчёта
// начальной маржи. Отсутствие строки клиента не означает нулевой риск.
type RiskParameters struct {
	Window        *RiskWindow                `json:"window,omitempty"`
	MonitorLife   int64                      `json:"monitor_life,omitempty"`
	ReferenceLife int64                      `json:"reference_life,omitempty"`
	Life          int64                      `json:"life"`
	Online        time.Time                  `json:"online_at"`
	Tables        map[string][]RiskParameter `json:"tables"`
	Digest        string                     `json:"sha256"`
}

type RiskParameter struct {
	Revision int64             `json:"revision"`
	Values   map[string]string `json:"values"`
}

var riskFields = map[string]string{
	"multileg_dictionary":           "isin_id:i4 isin_id_leg:i4 leg_order_no:i1",
	"currency_params":               "currency_id:i4 radius:f",
	"base_contracts_params":         "base_contract_code:c25 code_mcs:c25 volat_num:i1 has_options:i1 percent_rate:d16.5 somc:f msp_type:i1 currency_id:i4 spot_price:f mr1:f mr2:f mr3:f mr1_lrc:f mr2_lrc:f mr3_lrc:f mr1_mrc:f mr2_mrc:f mr3_mrc:f mr1_hrc:f mr2_hrc:f mr3_hrc:f mr1_erc:f mr2_erc:f mr3_erc:f lk1:i8 lk2:i8 risk_points_n:i4 window_size:f option_model:i1 asset_class:i4 cf_risk:f signs:i4",
	"futures_params":                "isin:c25 isin_id:i4 base_contract_code:c25 risk_range_center:d16.5 spread_aspect:i1 step_price:f exp_date:t settlement_price:d16.5 min_step:f lot:i4 xlot_volume:f attribute:i4 interest_rate_risk_up:f interest_rate_risk_down:f time_to_expiration:f normalized_spot:f mr_addon_up:f mr_addon_down:f enforce_ims_half_netting:i1 tas_base_fut_isin_id:i4",
	"investor":                      "client_code:c7 calendar_spread_margin_type:i1 num_clr_2delivery:i4 exp_weight:d3.2 coeff_im:d16.5 no_fut_discount:i1 short_option_minimum_charge_ratio:d5.3 ics_margin_type:i1 is_blank:i4 client_risk_level:i4 xstatus:i8 not_use_nov:i4",
	"dealer":                        "client_code:c7 margin_type:i1 calendar_spread_margin_type:i1 check_limit_on_withdrawal:i1 limit_tied_money:i1 num_clr_2delivery:i4 exp_weight:d3.2 coeff_im:d16.5 no_fut_discount:i1 num_clr_2delivery_client_default:i4 exp_weight_client_default:d3.2 no_fut_discount_client_default:i1 short_option_minimum_charge_ratio:d5.3 ics_margin_type:i1 order_allowed_in_morning_session:i1 order_allowed_in_weekend_session:i1 not_use_nov_client_default:i1",
	"common_params":                 "common_rev:i4 edge_coeff:f",
	"brokers_base_contracts_params": "broker_code:c4 base_contract_code:c25 coeff_im:d16.5",
}

const riskReference Stream = "risk_reference"

var referenceRiskFields = map[string]string{
	"user":              "client_code:c7 login:c20",
	"investor":          riskFields["investor"],
	"fut_sess_contents": "sess_id:i4 isin_id:i4 isin:c25 base_contract_code:c25 buy_deposit:d16.2 sell_deposit:d16.2 buy_deposit_lrc:d16.2 sell_deposit_lrc:d16.2 buy_deposit_mrc:d16.2 sell_deposit_mrc:d16.2 buy_deposit_hrc:d16.2 sell_deposit_hrc:d16.2 buy_deposit_erc:d16.2 sell_deposit_erc:d16.2",
}

func riskLayout(stream Stream) map[string]string {
	if stream == riskMonitor {
		return monitorFields
	}
	if stream == riskReference {
		return referenceRiskFields
	}
	return riskFields
}

// RiskWindow описывает наблюдение после совместного ONLINE. Счётчик RMT
// учитывает только строки выбранного клиента в завершённых транзакциях.
type RiskWindow struct {
	Started        time.Time       `json:"started_at"`
	Initial        *RiskParameters `json:"initial"`
	MonitorCommits uint64          `json:"monitor_commits"`
	Commits        uint64          `json:"commits"`
	Rollbacks      uint64          `json:"rollbacks"`
	MonitorRows    uint64          `json:"monitor_rows"`
}

func riskSnapshot(ctx context.Context, pair, monitor bool, read func(func(Event) error) error) (RiskParameters, error) {
	return observeRisk(ctx, pair, monitor, 0, time.Now, func(emit func(Event) error, _ func() error) error { return read(emit) })
}

func observeRisk(ctx context.Context, pair, monitor bool, duration time.Duration, now func() time.Time, read func(func(Event) error, func() error) error) (RiskParameters, error) {
	var started time.Time
	var window RiskWindow
	var out RiskParameters
	replica := &Replica{states: make(map[Stream]*streamState)}
	replica.reset(riskInfo, 0)
	if monitor {
		replica.reset(riskMonitor, 0)
	}
	if pair {
		replica.reset(riskReference, 0)
	}
	done := errors.New("risk snapshot complete")
	type key struct {
		stream Stream
		table  string
		rev    int64
	}
	seen := make(map[key]Row)
	required := map[Stream][]string{riskInfo: {"futures_params", "base_contracts_params"}, riskReference: {"user", "fut_sess_contents"}}
	capture := func() error {
		tables := make(map[string][]RiskParameter)
		for stream, state := range replica.states {
			for name := range riskLayout(stream) {
				if name == "user" {
					continue
				}
				label := name
				if stream == riskReference {
					label = "reference_" + name
				}
				tables[label] = []RiskParameter{}
				for _, row := range state.rows(name) {
					if !row.selectedClient {
						continue
					}
					var values map[string]string
					if json.Unmarshal([]byte(row.riskData), &values) != nil || len(values) == 0 {
						return errors.New("invalid risk row")
					}
					tables[label] = append(tables[label], RiskParameter{row.Rev, values})
				}
			}
		}
		if pair {
			if monitor {
				out.MonitorLife = replica.states[riskMonitor].life
			}
			out.ReferenceLife = replica.states[riskReference].life
			if len(tables["reference_fut_sess_contents"]) == 0 {
				return errors.New("missing risk reference")
			}
		}
		if len(tables["futures_params"]) == 0 || len(tables["base_contracts_params"]) == 0 {
			return errors.New("no futures risk data")
		}
		raw, err := json.Marshal(tables)
		if err != nil {
			return err
		}
		out.Life, out.Online, out.Tables, out.Digest = replica.states[riskInfo].life, now().UTC(), tables, fmt.Sprintf("%x", sha256.Sum256(raw))
		return nil
	}
	err := read(func(e Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if replica.states[e.Stream] == nil || e.Kind == "close" {
			return fmt.Errorf("risk stream closed before ONLINE: life=%d rows=%d", replica.states[riskInfo].life, len(seen))
		}
		if e.Kind == "life" {
			if !started.IsZero() {
				return errors.New("risk stream generation reset")
			}
			for k := range seen {
				if k.stream == e.Stream {
					delete(seen, k)
				}
			}
		}
		s := replica.states[e.Stream]
		// В исходном снимке INFO биржа может очистить таблицу до
		// заполнения. Сброс применяем в той же транзакции, что и данные.
		reset := func(change Event) bool {
			if change.Kind != "clear" || change.Value != math.MaxInt64 {
				return false
			}
			for k := range seen {
				if k.stream == e.Stream && k.table == change.Table {
					delete(seen, k)
				}
			}
			return true
		}
		if !started.IsZero() && e.Kind == "clear" && e.Value == math.MaxInt64 && !s.tx {
			return errors.New("risk table reset")
		}
		if !s.tx {
			reset(e)
		}
		if e.Kind == "commit" {
			for _, change := range s.pending {
				if reset(change) {
					if !started.IsZero() {
						return errors.New("risk table reset")
					}
					continue
				}
				if change.Kind != "row" {
					continue
				}
				row := *change.Row
				k := key{e.Stream, change.Table, row.Rev}
				if old, ok := seen[k]; ok && old != row {
					return errors.New("conflicting risk parameters")
				}
				if _, exists := seen[k]; duration > 0 && len(seen) >= 250000 && !exists {
					return errors.New("risk observation revision limit")
				}
				seen[k] = row
			}
		}
		if duration > 0 && len(s.pending) >= 250000 && (e.Kind == "row" || e.Kind == "clear") {
			return errors.New("risk transaction limit")
		}
		var prior int64
		if t := s.tables["rmt_im"]; t != nil {
			prior = t.rev
		}
		if err := replica.Apply(e); err != nil {
			return err
		}
		if !started.IsZero() {
			switch e.Kind {
			case "commit":
				window.Commits++
				if e.Stream == riskMonitor {
					window.MonitorCommits++
					if table := s.tables["rmt_im"]; table != nil && table.rev > prior {
						for _, row := range table.rows {
							if row.selectedClient && row.Rev > prior {
								window.MonitorRows++
							}
						}
					}
				}
			case "rollback":
				window.Rollbacks++
			}
			if e.Kind == "commit" || (e.Kind == "clear" && !s.tx) {
				for _, name := range required[e.Stream] {
					t := s.tables[name]
					if t == nil || len(t.rows) == 0 {
						return fmt.Errorf("risk table lost: %s", name)
					}
				}
			}
		}
		for _, state := range replica.states {
			if !state.online || state.tx {
				return nil
			}
		}
		if pair && len(replica.states[riskReference].rows("user")) == 0 {
			return errors.New("risk profile not confirmed")
		}
		if duration == 0 {
			if err := capture(); err != nil {
				return err
			}
			return done
		}
		return nil
	}, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, state := range replica.states {
			if !state.online || state.tx {
				return nil
			}
		}
		if started.IsZero() {
			if err := capture(); err != nil {
				return err
			}
			started = now()
			initial := out
			window.Started, window.Initial = started.UTC(), &initial
			out = RiskParameters{}
			return nil
		}
		if now().Sub(started) < duration {
			return nil
		}
		if err := capture(); err != nil {
			return err
		}
		out.Window = &window
		return done
	})
	if ctx.Err() != nil {
		return RiskParameters{}, ctx.Err()
	}
	if errors.Is(err, done) {
		return out, nil
	}
	if err == nil {
		err = errors.New("incomplete risk stream")
	}
	return RiskParameters{}, err
}
