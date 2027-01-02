package strategy

import (
	"testing"
	"time"

	"trml/internal/model"
)

func naiveMergeInterval(existing, recentSub []model.Candle, targetDur, step time.Duration, maxBars int) []model.Candle {
	completed := resampleCompletedIntervalStrict(recentSub, targetDur, step)
	var lastOpen time.Time
	if len(existing) > 0 {
		lastOpen = existing[len(existing)-1].OpenTime
	}
	out := append([]model.Candle(nil), existing...)
	for _, c := range completed {
		if !lastOpen.IsZero() && !c.OpenTime.After(lastOpen) {
			continue
		}
		out = append(out, c)
		lastOpen = c.OpenTime
	}
	if maxBars > 0 && len(out) > maxBars {
		out = append([]model.Candle(nil), out[len(out)-maxBars:]...)
	}
	return out
}

func makeSubCandles15m(start time.Time, count int) []model.Candle {
	out := make([]model.Candle, count)
	for i := 0; i < count; i++ {
		op := start.Add(time.Duration(i) * 15 * time.Minute)
		px := 100.0 + float64(i)*0.1
		out[i] = model.Candle{
			OpenTime:          op,
			CloseTime:         op.Add(15*time.Minute - time.Millisecond),
			Open:              px,
			High:              px + 0.5,
			Low:               px - 0.5,
			Close:             px + 0.05,
			VolumeBase:        10,
			QuoteVolumeUSDT:   1000,
			TakerBuyQuoteUSDT: 500,
		}
	}
	return out
}

func assertCandlesEqual(t *testing.T, label string, got, want []model.Candle) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s length mismatch: got=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		if !got[i].OpenTime.Equal(want[i].OpenTime) || !got[i].CloseTime.Equal(want[i].CloseTime) ||
			got[i].Open != want[i].Open || got[i].High != want[i].High ||
			got[i].Low != want[i].Low || got[i].Close != want[i].Close ||
			got[i].QuoteVolumeUSDT != want[i].QuoteVolumeUSDT {
			t.Fatalf("%s[%d] mismatch: got=%+v want=%+v", label, i, got[i], want[i])
		}
	}
}

func TestMergeCompletedCandlesAndMulti4h_InPlaceBufferParity(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)

	// Case 1: maxBars=3, incremental overlap + batch larger than maxBars + duplicate zero-appended batch.
	all15m := makeSubCandles15m(t0, 12*8) // 24 hours (twelve 2h bars)
	for _, maxBars := range []int{0, 3, 5} {
		var got, want []model.Candle
		// Feed windows shifting forward by 2 or 8 hours (tests total<=maxBars, keep>0, keep<=0, and appended==0).
		windows := [][2]int{{0, 16}, {8, 32}, {8, 32}, {24, 80}, {64, 96}}
		for _, w := range windows {
			sub := all15m[w[0]:w[1]]
			got = MergeCompleted2HourlyCandle(got, sub, 15*time.Minute, maxBars)
			want = naiveMergeInterval(want, sub, 2*time.Hour, 15*time.Minute, maxBars)
			assertCandlesEqual(t, "MergeCompleted2HourlyCandle", got, want)
		}
	}

	// Case 2: Multi-4h bar (8h from 2x4h bars) with cap truncation and duplicate close guard.
	sub16h := makeSubCandles15m(t0, 16*4*4) // 64h = 16 four-hour bars = 8 eight-hour bars
	bars4h := ResampleCompleted4HourlyStrict(sub16h, 15*time.Minute)
	if len(bars4h) != 16 {
		t.Fatalf("expected 16 4h bars, got %d", len(bars4h))
	}

	var got8h, want8h []model.Candle
	maxBars8h := 3
	for i := 2; i <= len(bars4h); i += 2 {
		closeUTC := bars4h[i-1].OpenTime.Add(4 * time.Hour)
		got8h = MergeCompleted8HourlyFrom4h(got8h, bars4h[:i], closeUTC, maxBars8h)
		// Duplicate call for same closeUTC must be idempotent.
		got8h = MergeCompleted8HourlyFrom4h(got8h, bars4h[:i], closeUTC, maxBars8h)

		// Naive append + truncate to maxBars8h for oracle check.
		b0, b1 := bars4h[i-2], bars4h[i-1]
		hi := b0.High
		if b1.High > hi {
			hi = b1.High
		}
		lo := b0.Low
		if b1.Low < lo {
			lo = b1.Low
		}
		want8h = append(want8h, model.Candle{
			OpenTime:        b0.OpenTime,
			CloseTime:       b1.CloseTime,
			Open:            b0.Open,
			High:            hi,
			Low:             lo,
			Close:           b1.Close,
			VolumeBase:      b0.VolumeBase + b1.VolumeBase,
			QuoteVolumeUSDT: b0.QuoteVolumeUSDT + b1.QuoteVolumeUSDT,
		})
		if len(want8h) > maxBars8h {
			want8h = want8h[len(want8h)-maxBars8h:]
		}
		assertCandlesEqual(t, "MergeCompleted8HourlyFrom4h", got8h, want8h)
	}
}

func TestResampleFastPathMatchesMapPath(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	base := makeSubCandles15m(t0, 64) // 16 hours

	// Gapped sequence (drop one candle from middle bucket)
	gapped := append([]model.Candle(nil), base[:20]...)
	gapped = append(gapped, base[21:]...)

	// Partial trailing bucket
	partial := base[:61]

	// Out-of-order + duplicate
	unordered := append([]model.Candle(nil), base...)
	unordered[5], unordered[6] = unordered[6], unordered[5]
	unordered = append(unordered, base[10])

	for _, td := range []time.Duration{2 * time.Hour, 4 * time.Hour, 8 * time.Hour} {
		for _, tc := range []struct {
			name string
			in   []model.Candle
		}{
			{"sorted_full", base},
			{"gapped", gapped},
			{"partial", partial},
			{"unordered_dup", unordered},
		} {
			got := resampleCompletedIntervalStrict(tc.in, td, 15*time.Minute)
			want := resampleCompletedIntervalStrictMap(tc.in, td, 15*time.Minute)
			assertCandlesEqual(t, tc.name+"_"+td.String(), got, want)
		}
	}
}

func TestResampleStrictMap_OutOfOrderFirstOpenAndLastClose(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	base := makeSubCandles15m(t0, 8) // one 2h bucket (8 x 15m)
	// Swap first and last sub-bar inside the same 2h bucket.
	swapped := append([]model.Candle(nil), base...)
	swapped[0], swapped[7] = swapped[7], swapped[0]
	got := resampleCompletedIntervalStrictMap(swapped, 2*time.Hour, 15*time.Minute)
	if len(got) != 1 {
		t.Fatalf("expected 1 resampled bar, got %d", len(got))
	}
	if got[0].Open != base[0].Open || got[0].Close != base[7].Close {
		t.Fatalf("expected earliest Open=%v and latest Close=%v, got Open=%v Close=%v",
			base[0].Open, base[7].Close, got[0].Open, got[0].Close)
	}
}
