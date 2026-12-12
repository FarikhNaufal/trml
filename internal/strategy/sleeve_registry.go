package strategy

import (
	"strings"
	"time"

	"trml/internal/config"
	"trml/internal/model"
)

// SleeveSpec describes static identity, timeframe, data dependencies, and config mapping for a canonical Duo sleeve.
type SleeveSpec struct {
	ID                    string
	ShortTag              string
	Side                  model.Side
	TriggerInterval       string
	TriggerDuration       time.Duration
	SupportingDuration    time.Duration
	DefaultEntryOrderType string
	UsesBTCRegime         bool
	UsesSettledFunding    bool
	IsStandby             bool
	HistoryCap            int
	configOf              func(EvaluatorConfig) DuoSleeveConfig
	appConfigOf           func(*config.Config) config.DuoSleeveConfig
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

var duoSleeveSpecs = [4]SleeveSpec{
	{
		ID:                    StrategyIDSLV2CTA4hLong,
		ShortTag:              "SLV2",
		Side:                  model.SideLong,
		TriggerInterval:       "4h",
		TriggerDuration:       4 * time.Hour,
		SupportingDuration:    0,
		DefaultEntryOrderType: "MARKET",
		UsesBTCRegime:         true,
		UsesSettledFunding:    false,
		IsStandby:             false,
		HistoryCap:            SLV2HistoryCap,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV2 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV2 },
	},
	{
		ID:                    StrategyIDSLV3Trend2hShort,
		ShortTag:              "SLV3",
		Side:                  model.SideShort,
		TriggerInterval:       "2h",
		TriggerDuration:       2 * time.Hour,
		SupportingDuration:    0,
		DefaultEntryOrderType: "LIMIT",
		UsesBTCRegime:         false,
		UsesSettledFunding:    false,
		IsStandby:             false,
		HistoryCap:            SLV3HistoryCap,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV3 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV3 },
	},
	{
		ID:                    StrategyIDSLV4Carry4hLong,
		ShortTag:              "SLV4",
		Side:                  model.SideLong,
		TriggerInterval:       "4h",
		TriggerDuration:       4 * time.Hour,
		SupportingDuration:    0,
		DefaultEntryOrderType: "MARKET",
		UsesBTCRegime:         true,
		UsesSettledFunding:    true,
		IsStandby:             false,
		HistoryCap:            SLV2HistoryCap,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV4 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV4 },
	},
	{
		ID:                    StrategyIDSLV5Pullback1hShort,
		ShortTag:              "SLV5",
		Side:                  model.SideShort,
		TriggerInterval:       "1h",
		TriggerDuration:       1 * time.Hour,
		SupportingDuration:    4 * time.Hour,
		DefaultEntryOrderType: "MARKET",
		UsesBTCRegime:         true,
		UsesSettledFunding:    false,
		IsStandby:             true,
		HistoryCap:            SLV5HistoryCap,
		configOf:              func(cfg EvaluatorConfig) DuoSleeveConfig { return cfg.SLV5 },
		appConfigOf:           func(cfg *config.Config) config.DuoSleeveConfig { return cfg.Duo.SLV5 },
	},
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
