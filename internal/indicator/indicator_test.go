package indicator

import (
	"math"
	"testing"
	"time"

	"trml/internal/model"
)

func TestCalculateEMA(t *testing.T) {
	candles := make([]model.Candle, 10)
	now := time.Now().UTC()
	for i := 0; i < 10; i++ {
		candles[i] = model.Candle{
			OpenTime: now.Add(time.Duration(i*5) * time.Minute),
			Close:    100.0,
		}
	}

	ema := CalculateEMA(candles, 5)
	if math.Abs(ema-100.0) > 1e-6 {
		t.Errorf("expected EMA 100, got %f", ema)
	}
}

func TestCalculateEfficiencyRatio(t *testing.T) {
	now := time.Now().UTC()

	// Straight monotonic trend => ER == 1.0
	trend := make([]model.Candle, 21)
	for i := range trend {
		trend[i] = model.Candle{
			OpenTime: now.Add(time.Duration(i) * 4 * time.Hour),
			Close:    100.0 + float64(i)*2.0,
		}
	}
	erTrend, ok := CalculateEfficiencyRatio(trend, 20)
	if !ok || math.Abs(erTrend-1.0) > 1e-9 {
		t.Fatalf("expected ER=1.0 for monotonic trend, got %.6f (ok=%v)", erTrend, ok)
	}

	// Oscillating back to origin => ER == 0.0
	chop := make([]model.Candle, 21)
	for i := range chop {
		c := 100.0
		if i%2 == 1 {
			c = 104.0
		}
		chop[i] = model.Candle{
			OpenTime: now.Add(time.Duration(i) * 4 * time.Hour),
			Close:    c,
		}
	}
	erChop, ok := CalculateEfficiencyRatio(chop, 20)
	if !ok || erChop > 1e-9 {
		t.Fatalf("expected ER=0.0 for full mean-reverting chop, got %.6f (ok=%v)", erChop, ok)
	}

	// Insufficient bars => ok=false
	if _, okShort := CalculateEfficiencyRatio(trend[:20], 20); okShort {
		t.Fatalf("expected ok=false when candle count <= period")
	}
}

func TestCalculateVolumeRatio(t *testing.T) {
	now := time.Now().UTC()
	candles := make([]model.Candle, 21)
	for i := 0; i < 20; i++ {
		candles[i] = model.Candle{
			OpenTime:        now.Add(time.Duration(i) * time.Hour),
			QuoteVolumeUSDT: 1_000_000.0,
		}
	}
	candles[20] = model.Candle{
		OpenTime:        now.Add(20 * time.Hour),
		QuoteVolumeUSDT: 2_500_000.0,
	}
	vr := CalculateVolumeRatio(candles, 20)
	if math.Abs(vr-2.5) > 1e-9 {
		t.Fatalf("expected volume ratio 2.5, got %.6f", vr)
	}

	candles[5].QuoteVolumeUSDT = math.NaN()
	if vrNaN := CalculateVolumeRatio(candles, 20); vrNaN != 0.0 {
		t.Fatalf("expected 0.0 on NaN quote volume, got %f", vrNaN)
	}
}

func TestIndicators_NaNAndInfRejection(t *testing.T) {
	now := time.Now().UTC()

	// 1. EMA Safe with NaN / Inf
	candles := make([]model.Candle, 10)
	for i := 0; i < 10; i++ {
		candles[i] = model.Candle{
			OpenTime: now.Add(time.Duration(i*5) * time.Minute),
			Close:    100.0,
		}
	}
	candles[4].Close = math.NaN()
	if _, ok := CalculateEMASafe(candles, 5); ok {
		t.Errorf("expected CalculateEMASafe to reject NaN close")
	}

	// 2. ATR Safe with NaN / Inf
	candlesATR := make([]model.Candle, 20)
	for i := 0; i < 20; i++ {
		candlesATR[i] = model.Candle{
			OpenTime: now.Add(time.Duration(i*5) * time.Minute),
			High:     110.0,
			Low:      90.0,
			Close:    100.0,
		}
	}
	candlesATR[5].High = math.NaN()
	if _, ok := CalculateATRSafe(candlesATR, 14); ok {
		t.Errorf("expected CalculateATRSafe to reject NaN high")
	}

	// 3. Efficiency Ratio with NaN / Inf
	candlesER := make([]model.Candle, 21)
	for i := range candlesER {
		candlesER[i] = model.Candle{
			OpenTime: now.Add(time.Duration(i) * time.Hour),
			Close:    100.0 + float64(i),
		}
	}
	candlesER[10].Close = math.Inf(1)
	if _, ok := CalculateEfficiencyRatio(candlesER, 20); ok {
		t.Errorf("expected CalculateEfficiencyRatio to reject +Inf close")
	}
}
