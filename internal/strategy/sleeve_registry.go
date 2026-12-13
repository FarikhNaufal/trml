package strategy

import (
	"strings"
	"time"

	"trml/internal/config"
	"trml/internal/model"
)

// SleeveEvalInput carries pure market/bar/regime/symbol state for evaluating any registered Duo sleeve.
type SleeveEvalInput struct {
	Snapshot        model.MarketSnapshot
	Candles1h       []model.Candle
	Candles2h       []model.Candle
	Candles4h       []model.Candle
	Candles8h       []model.Candle
	BTCRegime       BTC4hRegime
	BTCRegimeValid  bool
	BTC1dBull       bool
	BTC1dValid      bool
	BTC1dEMA50      float64
	ListingTime     time.Time
	HasActiveSymbol bool
	IsDailyBreached bool
}

// SleeveSpec describes static identity, trigger duration, config mapping, and evaluator for a canonical Duo sleeve.
type SleeveSpec struct {
	ID                    string
	ShortTag              string
	Side                  model.Side
	TriggerDuration       time.Duration
	DefaultEntryOrderType string
	IsStandby             bool
	IsCompanion           bool
	configOf              func(EvaluatorConfig) DuoSleeveConfig
	appConfigOf           func(*config.Config) config.DuoSleeveConfig
	evaluate              func(SleeveEvalInput, EvaluatorConfig) DuoCandidate
}

// Evaluate dispatches candidate evaluation through this sleeve's registered evaluator, failing closed if unset.
func (s SleeveSpec) Evaluate(in SleeveEvalInput, cfg EvaluatorConfig) DuoCandidate {
	if s.evaluate == nil {
		return DuoCandidate{
			Symbol:     in.Snapshot.Symbol,
			StrategyID: NormalizeStrategyID(s.ID),
			Approved:   false,
			Reason:     "UNKNOWN_STRATEGY_ID",
		}
	}
	return s.evaluate(in, cfg)
}

// Config extracts the EvaluatorConfig sleeve section for this sleeve.
func (s SleeveSpec) Config(cfg EvaluatorConfig) DuoSleeveConfig {
	if s.configOf == nil {
		return DuoSleeveConfig{}
	}
	return s.configOf(cfg)
}

// AppConfig extracts the config.Config sleeve section for this sleeve.
func (s SleeveSpec) AppConfig(cfg *config.Config) config.DuoSleeveConfig {
	if cfg == nil || s.appConfigOf == nil {
		return config.DuoSleeveConfig{}
	}
	return s.appConfigOf(cfg)
}

var duoSleeveSpecs = [5]SleeveSpec{
	{
		ID:                    StrategyIDSLV2CTA4hLong,
		ShortTag:              "SLV2",
		Side:                  model.SideLong,
		TriggerDuration:       4 * time.Hour,
		DefaultEntryOrderType: "MARKET",
		IsStandby:             false,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV2 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV2 },
		evaluate: func(in SleeveEvalInput, cfg EvaluatorConfig) DuoCandidate {
			return EvaluateSLV2LongCandidate(in.Snapshot, in.Candles4h, in.BTCRegime, in.BTCRegimeValid, in.ListingTime, in.HasActiveSymbol, in.IsDailyBreached, cfg)
		},
	},
	{
		ID:                    StrategyIDSLV3Trend2hShort,
		ShortTag:              "SLV3",
		Side:                  model.SideShort,
		TriggerDuration:       2 * time.Hour,
		DefaultEntryOrderType: "LIMIT",
		IsStandby:             false,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV3 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV3 },
		evaluate: func(in SleeveEvalInput, cfg EvaluatorConfig) DuoCandidate {
			return EvaluateSLV3ShortCandidate(in.Snapshot, in.Candles2h, in.ListingTime, in.HasActiveSymbol, in.IsDailyBreached, cfg)
		},
	},
	{
		ID:                    StrategyIDSLV4Carry4hLong,
		ShortTag:              "SLV4",
		Side:                  model.SideLong,
		TriggerDuration:       4 * time.Hour,
		DefaultEntryOrderType: "MARKET",
		IsStandby:             false,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV4 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV4 },
		evaluate: func(in SleeveEvalInput, cfg EvaluatorConfig) DuoCandidate {
			return EvaluateSLV4Carry4hLongCandidate(in.Snapshot, in.Candles4h, in.BTCRegime, in.BTCRegimeValid, in.ListingTime, in.HasActiveSymbol, in.IsDailyBreached, cfg)
		},
	},
	{
		ID:                    StrategyIDSLV5Pullback1hShort,
		ShortTag:              "SLV5",
		Side:                  model.SideShort,
		TriggerDuration:       1 * time.Hour,
		DefaultEntryOrderType: "MARKET",
		IsStandby:             true,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV5 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV5 },
		evaluate: func(in SleeveEvalInput, cfg EvaluatorConfig) DuoCandidate {
			return EvaluateSLV5Pullback1hShortCandidate(in.Snapshot, in.Candles1h, in.Candles4h, in.BTCRegime, in.BTCRegimeValid, in.ListingTime, in.HasActiveSymbol, in.IsDailyBreached, cfg)
		},
	},
	{
		ID:                    StrategyIDSLV6H8TrendLong,
		ShortTag:              "SLV6",
		Side:                  model.SideLong,
		TriggerDuration:       8 * time.Hour,
		DefaultEntryOrderType: "MARKET",
		IsStandby:             false,
		IsCompanion:           true,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV6 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV6 },
		evaluate: func(in SleeveEvalInput, cfg EvaluatorConfig) DuoCandidate {
			return EvaluateSLV6H8TrendLongCandidate(in.Snapshot, in.Candles8h, in.BTC1dBull, in.BTC1dValid, in.BTC1dEMA50, in.ListingTime, in.HasActiveSymbol, in.IsDailyBreached, cfg)
		},
	},
}

// EvaluateSleeve evaluates a candidate using the registered sleeve evaluator, failing closed if unknown.
func EvaluateSleeve(strategyID string, in SleeveEvalInput, cfg EvaluatorConfig) DuoCandidate {
	spec, ok := LookupSleeveSpec(strategyID)
	if !ok {
		return DuoCandidate{
			Symbol:     in.Snapshot.Symbol,
			StrategyID: NormalizeStrategyID(strategyID),
			Approved:   false,
			Reason:     "UNKNOWN_STRATEGY_ID",
		}
	}
	return spec.Evaluate(in, cfg)
}

// AllSleeveSpecs returns a copy of all registered canonical Duo sleeve descriptors in canonical order.
func AllSleeveSpecs() []SleeveSpec {
	out := make([]SleeveSpec, len(duoSleeveSpecs))
	copy(out, duoSleeveSpecs[:])
	return out
}

// LookupSleeveSpec resolves a production strategy identifier (trimmed, case-insensitive) to its SleeveSpec.
func LookupSleeveSpec(strategyID string) (SleeveSpec, bool) {
	upper := strings.ToUpper(strings.TrimSpace(strategyID))
	for _, spec := range duoSleeveSpecs {
		if spec.ID == upper {
			return spec, true
		}
	}
	return SleeveSpec{}, false
}
