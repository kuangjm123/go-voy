package ledger

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"time"

	aigwv1 "go-voy/api/aigw/v1"
	"go-voy/pkg/controlplane/pricing"
)

// PostgresStore implements LedgerStore against PostgreSQL via standard
// database/sql using ON CONFLICT (event_id) DO NOTHING and SELECT FOR UPDATE.
type PostgresStore struct {
	db  *sql.DB
	ttl time.Duration

	peMu          sync.RWMutex
	pricingEngine *pricing.Engine
}

// NewPostgresStore wraps an open *sql.DB connection pool.
func NewPostgresStore(db *sql.DB) *PostgresStore {
	return &PostgresStore{db: db, ttl: defaultReservationTTL}
}

// SetPricingEngine attaches a dynamic pricing engine for automatic settlement
// and query-time cost computation.
func (p *PostgresStore) SetPricingEngine(engine *pricing.Engine) {
	p.peMu.Lock()
	p.pricingEngine = engine
	p.peMu.Unlock()
}

func (p *PostgresStore) getPricingEngine() *pricing.Engine {
	p.peMu.RLock()
	eng := p.pricingEngine
	p.peMu.RUnlock()
	return eng
}

// InitSchema applies the embedded PostgreSQL DDL.
func (p *PostgresStore) InitSchema(ctx context.Context) error {
	_, err := p.db.ExecContext(ctx, SchemaSQL)
	return err
}

func (p *PostgresStore) UpsertPricingRule(ctx context.Context, rule PricingRule) error {
	_, err := p.db.ExecContext(ctx, `
		INSERT INTO pricing_rules (
			pricing_version, provider, upstream_model, currency,
			input_micros_per_1k, output_micros_per_1k,
			cached_input_micros_per_1k, cache_creation_micros_per_1k, reasoning_micros_per_1k
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (pricing_version, provider, upstream_model)
		DO UPDATE SET currency = EXCLUDED.currency,
		              input_micros_per_1k = EXCLUDED.input_micros_per_1k,
		              output_micros_per_1k = EXCLUDED.output_micros_per_1k,
		              cached_input_micros_per_1k = EXCLUDED.cached_input_micros_per_1k,
		              cache_creation_micros_per_1k = EXCLUDED.cache_creation_micros_per_1k,
		              reasoning_micros_per_1k = EXCLUDED.reasoning_micros_per_1k
	`, rule.PricingVersion, rule.Provider, rule.UpstreamModel, rule.Currency,
		rule.InputMicrosPer1K, rule.OutputMicrosPer1K,
		rule.CachedInputMicrosPer1K, rule.CacheCreationMicrosPer1K, rule.ReasoningMicrosPer1K)
	return err
}

func (p *PostgresStore) ListPricingRules(ctx context.Context) ([]PricingRule, error) {
	rows, err := p.db.QueryContext(ctx, `
		SELECT pricing_version, provider, upstream_model, currency,
		       input_micros_per_1k, output_micros_per_1k,
		       cached_input_micros_per_1k, cache_creation_micros_per_1k, reasoning_micros_per_1k
		FROM pricing_rules
		ORDER BY pricing_version ASC, provider ASC, upstream_model ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PricingRule
	for rows.Next() {
		var r PricingRule
		if err := rows.Scan(&r.PricingVersion, &r.Provider, &r.UpstreamModel, &r.Currency,
			&r.InputMicrosPer1K, &r.OutputMicrosPer1K,
			&r.CachedInputMicrosPer1K, &r.CacheCreationMicrosPer1K, &r.ReasoningMicrosPer1K); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *PostgresStore) SaveUsageReport(ctx context.Context, report *aigwv1.UsageReport) (bool, error) {
	if report == nil || report.GetEventId() == "" || report.GetRequestUuid() == "" {
		return false, errors.New("invalid usage report")
	}
	attemptsJSON, _ := json.Marshal(report.GetAttempts())
	var teamID, memberID, vkID string
	if report.GetIdentity() != nil {
		teamID = report.GetIdentity().GetTeamId()
		memberID = report.GetIdentity().GetMemberId()
		vkID = report.GetIdentity().GetVirtualKeyId()
	}
	occurred := time.Now().UTC()
	if report.GetOccurredAt() != nil {
		occurred = report.GetOccurredAt().AsTime().UTC()
	}
	var durMs, ttfbMs, ttftMs, tpotMs int64
	if report.GetDuration() != nil {
		durMs = report.GetDuration().AsDuration().Milliseconds()
	}
	if report.GetTtfb() != nil {
		ttfbMs = report.GetTtfb().AsDuration().Milliseconds()
	}
	if report.GetTtft() != nil {
		ttftMs = report.GetTtft().AsDuration().Milliseconds()
	}
	if report.GetTpot() != nil {
		tpotMs = report.GetTpot().AsDuration().Milliseconds()
	}
	res, err := p.db.ExecContext(ctx, `
		INSERT INTO usage_reports (
			event_id, request_uuid, request_id, node_id, occurred_at, duration_ms, ttfb_ms,
			team_id, member_id, virtual_key_id, requested_model, upstream_model, api_path,
			response_code, failure_reason, token_usage_source, prompt_tokens, completion_tokens,
			total_tokens, config_generation, pricing_version, attempts_json, streamed,
			ttft_ms, tpot_ms, cached_input_tokens, cache_creation_tokens, reasoning_tokens,
			user_prompt
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29)
		ON CONFLICT (event_id) DO NOTHING
	`, report.GetEventId(), report.GetRequestUuid(), report.GetRequestId(), report.GetNodeId(),
		occurred, durMs, ttfbMs, teamID, memberID, vkID,
		report.GetRequestedModel(), report.GetUpstreamModel(), report.GetApiPath(),
		int(report.GetResponseCode()), report.GetFailureReason(), report.GetTokenUsageSource().String(),
		int64(report.GetPromptTokens()), int64(report.GetCompletionTokens()), int64(report.GetTotalTokens()),
		report.GetConfigGeneration(), report.GetPricingVersion(), string(attemptsJSON), report.GetStreamed(),
		ttftMs, tpotMs, int64(report.GetCachedInputTokens()), int64(report.GetCacheCreationTokens()), int64(report.GetReasoningTokens()),
		report.GetUserPrompt())
	if err != nil {
		return false, err
	}
	rows, _ := res.RowsAffected()
	return rows == 0, nil
}

func (p *PostgresStore) ApplyBillingEvent(ctx context.Context, ev *aigwv1.BillingEvent) (duplicate bool, conflict bool, err error) {
	if ev == nil || ev.GetEventId() == "" || ev.GetReservationId() == "" {
		return false, false, errors.New("invalid billing event")
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return false, false, err
	}
	defer func() { _ = tx.Rollback() }()

	attemptsJSON, _ := json.Marshal(ev.GetAttempts())
	var teamID, memberID, vkID string
	if ev.GetIdentity() != nil {
		teamID = ev.GetIdentity().GetTeamId()
		memberID = ev.GetIdentity().GetMemberId()
		vkID = ev.GetIdentity().GetVirtualKeyId()
	}
	occurred := time.Now().UTC()
	if ev.GetOccurredAt() != nil {
		occurred = ev.GetOccurredAt().AsTime().UTC()
	}

	res, err := tx.ExecContext(ctx, `
		INSERT INTO billing_events (
			event_id, request_uuid, request_id, reservation_id, idempotency_key, occurred_at,
			team_id, member_id, virtual_key_id, event_type, currency, estimated_amount_micros,
			actual_amount_micros, prompt_tokens, completion_tokens, total_tokens,
			token_usage_source, pricing_version, reason, config_generation, node_id, attempts_json
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)
		ON CONFLICT (event_id) DO NOTHING
	`, ev.GetEventId(), ev.GetRequestUuid(), ev.GetRequestId(), ev.GetReservationId(), ev.GetIdempotencyKey(),
		occurred, teamID, memberID, vkID, ev.GetEventType().String(), ev.GetCurrency(),
		ev.EstimatedAmountMicros, ev.ActualAmountMicros, int64(ev.GetPromptTokens()),
		int64(ev.GetCompletionTokens()), int64(ev.GetTotalTokens()), ev.GetTokenUsageSource().String(),
		ev.GetPricingVersion(), ev.GetReason(), ev.GetConfigGeneration(), ev.GetNodeId(), string(attemptsJSON))
	if err != nil {
		return false, false, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		_ = tx.Commit()
		return true, false, nil
	}

	var curState string
	var curCurr string
	var curReqUUID string
	var curTeamID string
	err = tx.QueryRowContext(ctx, `
		SELECT state, currency, request_uuid, team_id
		FROM billing_reservations
		WHERE reservation_id = $1
		FOR UPDATE
	`, ev.GetReservationId()).Scan(&curState, &curCurr, &curReqUUID, &curTeamID)
	exists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, false, err
	}

	switch ev.GetEventType() {
	case aigwv1.BillingEventType_BILLING_RESERVE:
		est := int64(0)
		if ev.EstimatedAmountMicros != nil {
			est = *ev.EstimatedAmountMicros
		}
		if !exists {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO billing_reservations (reservation_id, request_uuid, team_id, member_id, virtual_key_id, state, currency, estimated_micros, pricing_version, expires_at, created_at, updated_at)
				VALUES ($1,$2,$3,$4,$5,'RESERVED',$6,$7,$8,$9,$10,$10)
			`, ev.GetReservationId(), ev.GetRequestUuid(), teamID, memberID, vkID, ev.GetCurrency(), est, ev.GetPricingVersion(), occurred.Add(p.ttl), occurred); err != nil {
				return false, false, err
			}
			if err := insertLedgerEntry(ctx, tx, ev.GetEventId(), ev.GetReservationId(), ev.GetRequestUuid(), teamID, EntryReserveHold, ev.GetCurrency(), est, ev.GetReason()); err != nil {
				return false, false, err
			}
		} else {
			conflict = true
		}

	case aigwv1.BillingEventType_BILLING_SETTLE:
		actual := p.resolveActualPG(ctx, tx, ev)
		if !exists {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO billing_reservations (reservation_id, request_uuid, team_id, member_id, virtual_key_id, state, currency, estimated_micros, actual_micros, pricing_version, expires_at, created_at, updated_at)
				VALUES ($1,$2,$3,$4,$5,'SETTLED',$6,0,$7,$8,$9,$10,$10)
			`, ev.GetReservationId(), ev.GetRequestUuid(), teamID, memberID, vkID, ev.GetCurrency(), actual, ev.GetPricingVersion(), occurred.Add(p.ttl), occurred); err != nil {
				return false, false, err
			}
			if err := insertLedgerEntry(ctx, tx, ev.GetEventId(), ev.GetReservationId(), ev.GetRequestUuid(), teamID, EntrySettleAdjust, ev.GetCurrency(), actual, ev.GetReason()); err != nil {
				return false, false, err
			}
		} else if ReservationState(curState) == StateReserved || ReservationState(curState) == StateUnknown || ReservationState(curState) == StateExpired {
			var held int64
			if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(delta_micros),0) FROM ledger_entries WHERE reservation_id=$1`, ev.GetReservationId()).Scan(&held); err != nil {
				return false, false, err
			}
			if err := insertLedgerEntry(ctx, tx, ev.GetEventId(), ev.GetReservationId(), curReqUUID, curTeamID, EntrySettleAdjust, curCurr, actual-held, ev.GetReason()); err != nil {
				return false, false, err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE billing_reservations SET state='SETTLED', actual_micros=$2, updated_at=$3 WHERE reservation_id=$1`, ev.GetReservationId(), actual, occurred); err != nil {
				return false, false, err
			}
		} else {
			conflict = true
		}

	case aigwv1.BillingEventType_BILLING_RELEASE:
		if !exists {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO billing_reservations (reservation_id, request_uuid, team_id, member_id, virtual_key_id, state, currency, estimated_micros, actual_micros, pricing_version, expires_at, created_at, updated_at)
				VALUES ($1,$2,$3,$4,$5,'RELEASED',$6,0,0,$7,$8,$9,$9)
			`, ev.GetReservationId(), ev.GetRequestUuid(), teamID, memberID, vkID, ev.GetCurrency(), ev.GetPricingVersion(), occurred.Add(p.ttl), occurred); err != nil {
				return false, false, err
			}
		} else if ReservationState(curState) == StateReserved {
			var held int64
			if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(delta_micros),0) FROM ledger_entries WHERE reservation_id=$1`, ev.GetReservationId()).Scan(&held); err != nil {
				return false, false, err
			}
			if held != 0 {
				if err := insertLedgerEntry(ctx, tx, ev.GetEventId(), ev.GetReservationId(), curReqUUID, curTeamID, EntryReleaseUnhold, curCurr, -held, ev.GetReason()); err != nil {
					return false, false, err
				}
			}
			if _, err := tx.ExecContext(ctx, `UPDATE billing_reservations SET state='RELEASED', actual_micros=0, updated_at=$2 WHERE reservation_id=$1`, ev.GetReservationId(), occurred); err != nil {
				return false, false, err
			}
		} else {
			conflict = true
		}

	case aigwv1.BillingEventType_BILLING_UNKNOWN:
		if !exists {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO billing_reservations (reservation_id, request_uuid, team_id, member_id, virtual_key_id, state, currency, estimated_micros, pricing_version, expires_at, created_at, updated_at)
				VALUES ($1,$2,$3,$4,$5,'UNKNOWN',$6,0,$7,$8,$9,$9)
			`, ev.GetReservationId(), ev.GetRequestUuid(), teamID, memberID, vkID, ev.GetCurrency(), ev.GetPricingVersion(), occurred.Add(p.ttl), occurred); err != nil {
				return false, false, err
			}
		} else if ReservationState(curState) == StateReserved {
			if _, err := tx.ExecContext(ctx, `UPDATE billing_reservations SET state='UNKNOWN', updated_at=$2 WHERE reservation_id=$1`, ev.GetReservationId(), occurred); err != nil {
				return false, false, err
			}
		} else {
			conflict = true
		}

	case aigwv1.BillingEventType_BILLING_EXPIRE:
		if !exists || ReservationState(curState) != StateReserved {
			conflict = true
		} else {
			if err := insertLedgerEntry(ctx, tx, ev.GetEventId(), ev.GetReservationId(), curReqUUID, curTeamID, EntryExpireMark, curCurr, 0, ev.GetReason()); err != nil {
				return false, false, err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE billing_reservations SET state='EXPIRED', updated_at=$2 WHERE reservation_id=$1`, ev.GetReservationId(), occurred); err != nil {
				return false, false, err
			}
		}

	case aigwv1.BillingEventType_BILLING_ADJUST:
		if !exists {
			conflict = true
		} else {
			var delta int64
			if ev.ActualAmountMicros != nil {
				delta = *ev.ActualAmountMicros
			}
			if err := insertLedgerEntry(ctx, tx, ev.GetEventId(), ev.GetReservationId(), curReqUUID, curTeamID, EntryManualAdjust, curCurr, delta, ev.GetReason()); err != nil {
				return false, false, err
			}
			var sum int64
			if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(delta_micros),0) FROM ledger_entries WHERE reservation_id=$1`, ev.GetReservationId()).Scan(&sum); err != nil {
				return false, false, err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE billing_reservations SET state='SETTLED', actual_micros=$2, updated_at=$3 WHERE reservation_id=$1`, ev.GetReservationId(), sum, occurred); err != nil {
				return false, false, err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return false, false, err
	}
	return false, conflict, nil
}

func (p *PostgresStore) resolveActualPG(ctx context.Context, tx *sql.Tx, ev *aigwv1.BillingEvent) int64 {
	if len(ev.GetAttempts()) > 0 {
		last := ev.GetAttempts()[len(ev.GetAttempts())-1]
		model := ev.GetUpstreamModel()
		if model == "" && ev.GetRequestUuid() != "" {
			_ = tx.QueryRowContext(ctx, `SELECT upstream_model FROM usage_reports WHERE request_uuid=$1 LIMIT 1`, ev.GetRequestUuid()).Scan(&model)
		}
		var rule PricingRule
		var err error
		if model != "" {
			err = tx.QueryRowContext(ctx, `
				SELECT pricing_version, provider, upstream_model, currency,
				       input_micros_per_1k, output_micros_per_1k,
				       cached_input_micros_per_1k, cache_creation_micros_per_1k, reasoning_micros_per_1k
				FROM pricing_rules
				WHERE pricing_version=$1 AND provider=$2 AND upstream_model IN ($3, '*')
				ORDER BY CASE WHEN upstream_model=$3 THEN 0 ELSE 1 END
				LIMIT 1
			`, ev.GetPricingVersion(), last.GetProvider(), model).Scan(
				&rule.PricingVersion, &rule.Provider, &rule.UpstreamModel, &rule.Currency,
				&rule.InputMicrosPer1K, &rule.OutputMicrosPer1K,
				&rule.CachedInputMicrosPer1K, &rule.CacheCreationMicrosPer1K, &rule.ReasoningMicrosPer1K)
		} else {
			err = tx.QueryRowContext(ctx, `
				SELECT pricing_version, provider, upstream_model, currency,
				       input_micros_per_1k, output_micros_per_1k,
				       cached_input_micros_per_1k, cache_creation_micros_per_1k, reasoning_micros_per_1k
				FROM pricing_rules
				WHERE pricing_version=$1 AND provider=$2
				ORDER BY CASE WHEN upstream_model='*' THEN 0 ELSE 1 END, upstream_model ASC
				LIMIT 1
			`, ev.GetPricingVersion(), last.GetProvider()).Scan(
				&rule.PricingVersion, &rule.Provider, &rule.UpstreamModel, &rule.Currency,
				&rule.InputMicrosPer1K, &rule.OutputMicrosPer1K,
				&rule.CachedInputMicrosPer1K, &rule.CacheCreationMicrosPer1K, &rule.ReasoningMicrosPer1K)
		}
		if err == nil {
			return ComputeMicrosDetailed(rule, ev.GetPromptTokens(), ev.GetCompletionTokens(),
				ev.GetCachedInputTokens(), ev.GetCacheCreationTokens(), ev.GetReasoningTokens())
		}
		if eng := p.getPricingEngine(); eng != nil {
			var reqModel string
			if ev.GetRequestUuid() != "" {
				_ = tx.QueryRowContext(ctx, `SELECT requested_model FROM usage_reports WHERE request_uuid=$1 LIMIT 1`, ev.GetRequestUuid()).Scan(&reqModel)
			}
			if reqModel == "" {
				reqModel = model
			}
			var occ time.Time
			if ev.GetOccurredAt() != nil {
				occ = ev.GetOccurredAt().AsTime().UTC()
			}
			var keyID string
			if ev.GetIdentity() != nil {
				keyID = ev.GetIdentity().GetVirtualKeyId()
			}
			norm := pricing.NormalizedFromTotalPrompt(
				int64(ev.GetPromptTokens()),
				int64(ev.GetCompletionTokens()),
				int64(ev.GetCachedInputTokens()),
				int64(ev.GetCacheCreationTokens()),
				0,
			)
			tariff, cost := eng.ComputeCost(pricing.ResolveRequest{
				Provider:   last.GetProvider(),
				KeyID:      keyID,
				Model:      reqModel,
				Served:     model,
				OccurredAt: occ,
			}, norm)
			if tariff.Found {
				return cost.CostMicros
			}
		}
	}
	if ev.ActualAmountMicros != nil {
		return *ev.ActualAmountMicros
	}
	return 0
}

func insertLedgerEntry(ctx context.Context, tx *sql.Tx, eventID, resID, reqUUID, teamID string, et EntryType, curr string, delta int64, reason string) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO ledger_entries (event_id, reservation_id, request_uuid, team_id, entry_type, currency, delta_micros, reason)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (event_id, entry_type) DO NOTHING
	`, eventID, resID, reqUUID, teamID, string(et), curr, delta, reason)
	return err
}

func (p *PostgresStore) GetReservation(ctx context.Context, reservationID string) (*ReservationRecord, bool, error) {
	var r ReservationRecord
	var stateStr string
	var actual sql.NullInt64
	err := p.db.QueryRowContext(ctx, `
		SELECT reservation_id, request_uuid, team_id, member_id, virtual_key_id, state, currency, estimated_micros, actual_micros, pricing_version, expires_at, created_at, updated_at
		FROM billing_reservations WHERE reservation_id=$1
	`, reservationID).Scan(&r.ReservationID, &r.RequestUUID, &r.TeamID, &r.MemberID, &r.VirtualKeyID, &stateStr, &r.Currency, &r.EstimatedMicros, &actual, &r.PricingVersion, &r.ExpiresAt, &r.CreatedAt, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	r.State = ReservationState(stateStr)
	if actual.Valid {
		v := actual.Int64
		r.ActualMicros = &v
	}
	return &r, true, nil
}

func (p *PostgresStore) GetUsageByRequestUUID(ctx context.Context, requestUUID string) (*aigwv1.UsageReport, bool, error) {
	var eventID, reqID, userPrompt string
	var pt, ct, tt int64
	err := p.db.QueryRowContext(ctx, `
		SELECT event_id, request_id, prompt_tokens, completion_tokens, total_tokens, COALESCE(user_prompt, '')
		FROM usage_reports WHERE request_uuid=$1 LIMIT 1
	`, requestUUID).Scan(&eventID, &reqID, &pt, &ct, &tt, &userPrompt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return &aigwv1.UsageReport{
		EventId:          eventID,
		RequestUuid:      requestUUID,
		RequestId:        reqID,
		PromptTokens:     uint64(pt),
		CompletionTokens: uint64(ct),
		TotalTokens:      uint64(tt),
		UserPrompt:       userPrompt,
	}, true, nil
}

func (p *PostgresStore) LedgerSum(ctx context.Context, reservationID string) (int64, error) {
	var sum int64
	err := p.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(delta_micros),0) FROM ledger_entries WHERE reservation_id=$1`, reservationID).Scan(&sum)
	return sum, err
}

func (p *PostgresStore) LedgerEntries(ctx context.Context, reservationID string) ([]LedgerEntry, error) {
	rows, err := p.db.QueryContext(ctx, `
		SELECT event_id, reservation_id, request_uuid, team_id, entry_type, currency, delta_micros, reason, created_at
		FROM ledger_entries WHERE reservation_id=$1 ORDER BY entry_id ASC
	`, reservationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LedgerEntry
	for rows.Next() {
		var e LedgerEntry
		var et string
		if err := rows.Scan(&e.EventID, &e.ReservationID, &e.RequestUUID, &e.TeamID, &et, &e.Currency, &e.DeltaMicros, &e.Reason, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.EntryType = EntryType(et)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (p *PostgresStore) ListRecentLedgerEntries(ctx context.Context, teamID string, limit int) ([]LedgerEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.db.QueryContext(ctx, `
		SELECT event_id, reservation_id, request_uuid, team_id, entry_type, currency, delta_micros, reason, created_at
		FROM ledger_entries
		WHERE ($1 = '' OR team_id = $1)
		ORDER BY entry_id DESC
		LIMIT $2
	`, teamID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LedgerEntry
	for rows.Next() {
		var e LedgerEntry
		var et string
		if err := rows.Scan(&e.EventID, &e.ReservationID, &e.RequestUUID, &e.TeamID, &et, &e.Currency, &e.DeltaMicros, &e.Reason, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.EntryType = EntryType(et)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (p *PostgresStore) ListUsageReports(ctx context.Context, teamID string, limit int) ([]UsageLogRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.db.QueryContext(ctx, `
		SELECT event_id, request_uuid, request_id, node_id, occurred_at, duration_ms, ttfb_ms,
		       ttft_ms, tpot_ms, team_id, member_id, virtual_key_id, requested_model, upstream_model,
		       api_path, response_code, failure_reason, token_usage_source,
		       prompt_tokens, completion_tokens, total_tokens,
		       cached_input_tokens, cache_creation_tokens, reasoning_tokens,
		       pricing_version, streamed, COALESCE(user_prompt, ''), COALESCE(attempts_json::text, '[]')
		FROM usage_reports
		WHERE ($1 = '' OR team_id = $1)
		ORDER BY occurred_at DESC
		LIMIT $2
	`, teamID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var bp *pricing.BlockPricer
	if eng := p.getPricingEngine(); eng != nil {
		bp = eng.NewBlockPricer()
	}
	var out []UsageLogRecord
	for rows.Next() {
		var r UsageLogRecord
		var attemptsRaw string
		if err := rows.Scan(&r.EventID, &r.RequestUUID, &r.RequestID, &r.NodeID, &r.OccurredAt,
			&r.DurationMs, &r.TTFBMs, &r.TTFTMs, &r.TPOTMs, &r.TeamID, &r.MemberID, &r.VirtualKeyID,
			&r.RequestedModel, &r.UpstreamModel, &r.APIPath, &r.ResponseCode, &r.FailureReason,
			&r.TokenUsageSource, &r.PromptTokens, &r.CompletionTokens, &r.TotalTokens,
			&r.CachedInputTokens, &r.CacheCreationTokens, &r.ReasoningTokens,
			&r.PricingVersion, &r.Streamed, &r.UserPrompt, &attemptsRaw); err != nil {
			return nil, err
		}
		if attemptsRaw != "" && attemptsRaw != "[]" {
			var attempts []*aigwv1.AttemptReport
			if json.Unmarshal([]byte(attemptsRaw), &attempts) == nil {
				r.Provider = lastAttemptProvider(attempts)
			}
		}
		if bp != nil {
			r.EstimatedCostMicros, r.PricingSource = computeDynamicUsageCost(
				bp, r.Provider, r.VirtualKeyID, r.RequestedModel, r.UpstreamModel, r.OccurredAt,
				r.PromptTokens, r.CompletionTokens, r.CachedInputTokens, r.CacheCreationTokens,
			)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *PostgresStore) GetUsageSummary(ctx context.Context, teamID string, since time.Time) (UsageSummary, error) {
	var sum UsageSummary
	err := p.db.QueryRowContext(ctx, `
		SELECT COUNT(*),
		       COALESCE(SUM(CASE WHEN response_code >= 400 OR response_code = 0 THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(prompt_tokens), 0),
		       COALESCE(SUM(completion_tokens), 0),
		       COALESCE(SUM(total_tokens), 0),
		       COALESCE(SUM(cached_input_tokens), 0),
		       COALESCE(SUM(cache_creation_tokens), 0),
		       COALESCE(SUM(reasoning_tokens), 0),
		       COALESCE(AVG(duration_ms)::BIGINT, 0),
		       COALESCE(AVG(NULLIF(ttft_ms, 0))::BIGINT, 0)
		FROM usage_reports
		WHERE ($1 = '' OR team_id = $1) AND ($2::timestamptz = '0001-01-01 00:00:00+00'::timestamptz OR occurred_at >= $2)
	`, teamID, since.UTC()).Scan(
		&sum.TotalRequests, &sum.ErrorRequests,
		&sum.PromptTokens, &sum.CompletionTokens, &sum.TotalTokens,
		&sum.CachedInputTokens, &sum.CacheCreationTokens, &sum.ReasoningTokens,
		&sum.AvgDurationMs, &sum.AvgTTFTMs,
	)
	if err != nil {
		return sum, err
	}
	_ = p.db.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(delta_micros), 0)
		FROM ledger_entries
		WHERE ($1 = '' OR team_id = $1) AND ($2::timestamptz = '0001-01-01 00:00:00+00'::timestamptz OR created_at >= $2)
	`, teamID, since.UTC()).Scan(&sum.SettledSpendMicros)

	rows, err := p.db.QueryContext(ctx, `
		SELECT COALESCE(NULLIF(upstream_model, ''), NULLIF(requested_model, ''), 'unknown') AS model,
		       COUNT(*),
		       COALESCE(SUM(CASE WHEN response_code >= 400 OR response_code = 0 THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(prompt_tokens), 0),
		       COALESCE(SUM(completion_tokens), 0),
		       COALESCE(SUM(total_tokens), 0),
		       COALESCE(SUM(cached_input_tokens), 0),
		       COALESCE(SUM(cache_creation_tokens), 0)
		FROM usage_reports
		WHERE ($1 = '' OR team_id = $1) AND ($2::timestamptz = '0001-01-01 00:00:00+00'::timestamptz OR occurred_at >= $2)
		GROUP BY 1
		ORDER BY 6 DESC
		LIMIT 50
	`, teamID, since.UTC())
	if err == nil {
		defer rows.Close()
		var bp *pricing.BlockPricer
		if eng := p.getPricingEngine(); eng != nil {
			bp = eng.NewBlockPricer()
		}
		for rows.Next() {
			var ms ModelUsageStats
			var cachedIn, cacheCr int64
			if sErr := rows.Scan(&ms.Model, &ms.Requests, &ms.Errors, &ms.PromptTokens, &ms.CompletionTokens, &ms.TotalTokens, &cachedIn, &cacheCr); sErr == nil {
				if bp != nil {
					ms.SpendMicros, _ = computeDynamicUsageCost(bp, "", "", ms.Model, ms.Model, time.Time{}, ms.PromptTokens, ms.CompletionTokens, cachedIn, cacheCr)
					sum.ComputedSpendMicros += ms.SpendMicros
				}
				sum.ByModel = append(sum.ByModel, ms)
			}
		}
	}
	if sum.SettledSpendMicros != 0 {
		sum.TotalSpendMicros = sum.SettledSpendMicros
	} else {
		sum.TotalSpendMicros = sum.ComputedSpendMicros
	}
	return sum, nil
}

func (p *PostgresStore) ListExpiredReservations(ctx context.Context, now time.Time) ([]*ReservationRecord, error) {
	rows, err := p.db.QueryContext(ctx, `
		SELECT reservation_id, request_uuid, team_id, member_id, virtual_key_id, currency, estimated_micros, pricing_version, expires_at
		FROM billing_reservations WHERE state='RESERVED' AND expires_at <= $1
	`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*ReservationRecord
	for rows.Next() {
		r := &ReservationRecord{State: StateReserved}
		if err := rows.Scan(&r.ReservationID, &r.RequestUUID, &r.TeamID, &r.MemberID, &r.VirtualKeyID, &r.Currency, &r.EstimatedMicros, &r.PricingVersion, &r.ExpiresAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *PostgresStore) ListUnknownWithUsage(ctx context.Context) ([]UnknownReconcileCandidate, error) {
	rows, err := p.db.QueryContext(ctx, `
		SELECT r.reservation_id, r.request_uuid, r.team_id, r.member_id, r.virtual_key_id, r.state, r.currency, r.estimated_micros, r.pricing_version,
		       u.event_id, u.prompt_tokens, u.completion_tokens, u.total_tokens,
		       COALESCE(u.cached_input_tokens, 0), COALESCE(u.cache_creation_tokens, 0), COALESCE(u.reasoning_tokens, 0),
		       u.upstream_model, COALESCE(u.attempts_json, '[]')
		FROM billing_reservations r
		JOIN usage_reports u ON r.request_uuid = u.request_uuid
		WHERE r.state IN ('UNKNOWN', 'EXPIRED')
		  AND u.token_usage_source IN ('TOKEN_USAGE_UPSTREAM', 'TOKEN_USAGE_ESTIMATED')
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []UnknownReconcileCandidate
	for rows.Next() {
		r := &ReservationRecord{}
		var stateStr, uEventID, upModel, attemptsRaw string
		var pt, ct, tt, cachedIn, cacheCr, reasonTok int64
		if err := rows.Scan(&r.ReservationID, &r.RequestUUID, &r.TeamID, &r.MemberID, &r.VirtualKeyID, &stateStr, &r.Currency, &r.EstimatedMicros, &r.PricingVersion, &uEventID, &pt, &ct, &tt, &cachedIn, &cacheCr, &reasonTok, &upModel, &attemptsRaw); err != nil {
			return nil, err
		}
		var attempts []*aigwv1.AttemptReport
		if attemptsRaw != "" && attemptsRaw != "[]" {
			_ = json.Unmarshal([]byte(attemptsRaw), &attempts)
		}
		r.State = ReservationState(stateStr)
		out = append(out, UnknownReconcileCandidate{
			Reservation: r,
			Usage: &aigwv1.UsageReport{
				EventId:             uEventID,
				RequestUuid:         r.RequestUUID,
				PromptTokens:        uint64(pt),
				CompletionTokens:    uint64(ct),
				TotalTokens:         uint64(tt),
				CachedInputTokens:   uint64(cachedIn),
				CacheCreationTokens: uint64(cacheCr),
				ReasoningTokens:     uint64(reasonTok),
				UpstreamModel:       upModel,
				Attempts:            attempts,
			},
		})
	}
	return out, rows.Err()
}
