package main

import (
	"context"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
	"trml/internal/storage"
)

type klineFetchFunc func(ctx context.Context, symbol, interval string, limit int) ([]model.Candle, error)

func effectiveCandleCloseUTC(c model.Candle) time.Time {
	ct := c.CloseTime.UTC()
	if !ct.IsZero() && ct.UnixMilli()%1000 == 999 {
		return ct.Add(time.Millisecond)
	}
	return ct
}

func findMarkoutCloseAtOrAfter(closedBars []model.Candle, target time.Time) (float64, bool) {
	for _, c := range closedBars {
		if c.Close <= 0 || math.IsNaN(c.Close) || math.IsInf(c.Close, 0) {
			continue
		}
		effClose := effectiveCandleCloseUTC(c)
		if !effClose.Before(target) {
			return c.Close, true
		}
	}
	return 0, false
}

// resolvePendingOrderMarkouts passively resolves missing 1h/4h/24h post-signal markouts
// for recent submitted, filled, expired, or canceled entry orders using closed 1h klines.
func resolvePendingOrderMarkouts(
	ctx context.Context,
	repo storage.Repository,
	fetchFn klineFetchFunc,
	mode string,
	now time.Time,
	limit int,
) int {
	if repo == nil || fetchFn == nil || ctx == nil || ctx.Err() != nil {
		return 0
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	pending, err := repo.ListPendingMarkoutOrders(ctx, mode, now, limit)
	if err != nil {
		slog.Debug("markout worker failed to list pending orders", "mode", mode, "err", err)
		return 0
	}
	if len(pending) == 0 {
		return 0
	}

	maxBarsBySym := make(map[string]int, len(pending))
	for _, ord := range pending {
		if ord.Symbol == "" || ord.SubmittedAt.IsZero() {
			continue
		}
		needBars := int(math.Ceil(now.Sub(ord.SubmittedAt).Hours())) + 4
		if needBars < 36 {
			needBars = 36
		}
		if needBars > 720 {
			needBars = 720
		}
		if needBars > maxBarsBySym[ord.Symbol] {
			maxBarsBySym[ord.Symbol] = needBars
		}
	}

	candlesBySym := make(map[string][]model.Candle, len(maxBarsBySym))
	for sym, nBars := range maxBarsBySym {
		if ctx.Err() != nil {
			break
		}
		raw, fErr := fetchFn(ctx, sym, "1h", nBars)
		if fErr != nil || len(raw) == 0 {
			continue
		}
		closed := make([]model.Candle, 0, len(raw))
		for _, c := range raw {
			if c.CloseTime.IsZero() || c.Close <= 0 {
				continue
			}
			if !effectiveCandleCloseUTC(c).After(now) {
				closed = append(closed, c)
			}
		}
		slices.SortFunc(closed, func(a, b model.Candle) int {
			return a.CloseTime.Compare(b.CloseTime)
		})
		candlesBySym[sym] = closed
	}

	updatedCount := 0
	for _, ord := range pending {
		if ctx.Err() != nil {
			break
		}
		bars := candlesBySym[ord.Symbol]
		if len(bars) == 0 || ord.SignalPrice.LessThanOrEqual(decimal.Zero) || ord.SubmittedAt.IsZero() {
			continue
		}

		resolveHorizon := func(existing *float64, offset time.Duration) (*float64, bool) {
			if existing != nil {
				return nil, false
			}
			target := ord.SubmittedAt.UTC().Add(offset)
			if now.Before(target) {
				return nil, false
			}
			px, ok := findMarkoutCloseAtOrAfter(bars, target)
			if !ok {
				return nil, false
			}
			bps, okBps := model.ComputeDirectionalMarkoutBps(ord.Side, ord.SignalPrice, decimal.NewFromFloat(px))
			if !okBps {
				return nil, false
			}
			return &bps, true
		}

		m1h, ok1h := resolveHorizon(ord.Markout1hBps, 1*time.Hour)
		m4h, ok4h := resolveHorizon(ord.Markout4hBps, 4*time.Hour)
		m24h, ok24h := resolveHorizon(ord.Markout24hBps, 24*time.Hour)
		if !ok1h && !ok4h && !ok24h {
			continue
		}
		if err := repo.UpdateExecutionOrderMarkouts(ctx, ord.ClientOrderID, m1h, m4h, m24h, now); err != nil {
			slog.Warn("markout worker failed to update markouts", "clientOrderID", ord.ClientOrderID, "err", err)
			continue
		}
		updatedCount++
	}
	return updatedCount
}
