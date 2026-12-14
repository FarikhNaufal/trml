package data

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestFundingManager_LookupAndSettlement(t *testing.T) {
	fm := NewFundingManager("")

	t0 := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	t8 := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	t16 := time.Date(2026, 10, 1, 16, 0, 0, 0, time.UTC)

	rates := []HistoricalFundingRate{
		{FundingTime: t0, FundingRate: 0.0001, IntervalHours: 8},
		{FundingTime: t8, FundingRate: -0.0002, IntervalHours: 8},
		{FundingTime: t16, FundingRate: 0.0003, IntervalHours: 8},
	}

	fm.SetRatesForTesting("SOLUSDT", rates)

	// Test 1: Before t0
	rBefore := fm.GetFundingRate("SOLUSDT", time.Date(2026, 9, 30, 23, 50, 0, 0, time.UTC))
	if rBefore != 0.0001 {
		t.Fatalf("expected 0.0001 before t0, got %f", rBefore)
	}

	// Test 2: Exactly at t8
	rAtT8 := fm.GetFundingRate("SOLUSDT", t8)
	if rAtT8 != -0.0002 {
		t.Fatalf("expected -0.0002 at t8, got %f", rAtT8)
	}

	// Test 3: Between t8 and t16
	rMid := fm.GetFundingRate("SOLUSDT", time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC))
	if rMid != -0.0002 {
		t.Fatalf("expected -0.0002 between t8 and t16, got %f", rMid)
	}

	// Test 4: CheckSettlement during candle covering 08:00
	cOpen := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	cClose := time.Date(2026, 10, 1, 8, 4, 59, 0, time.UTC)
	rate, settled := fm.CheckSettlement("SOLUSDT", cOpen, cClose)
	if !settled || rate != -0.0002 {
		t.Fatalf("expected settlement at 08:00 candle with -0.0002, got settled=%v rate=%f", settled, rate)
	}

	// Test 5: CheckSettlement during non-settlement candle
	cOpen2 := time.Date(2026, 10, 1, 8, 5, 0, 0, time.UTC)
	cClose2 := time.Date(2026, 10, 1, 8, 9, 59, 0, time.UTC)
	_, settled2 := fm.CheckSettlement("SOLUSDT", cOpen2, cClose2)
	if settled2 {
		t.Fatalf("did not expect settlement at 08:05 candle")
	}

	// Test 6: GetFundingRateStrictWithInterval infers 1h/4h/8h intervals
	t1 := time.Date(2026, 10, 2, 0, 0, 0, 0, time.UTC)
	fm.SetRatesForTesting("FASTUSDT", []HistoricalFundingRate{
		{FundingTime: t1, FundingRate: -0.00005, IntervalHours: 1},
		{FundingTime: t1.Add(time.Hour), FundingRate: -0.00008, IntervalHours: 1},
	})
	rate1h, iv1h, ok1h := fm.GetFundingRateStrictWithInterval("FASTUSDT", t1.Add(90*time.Minute), 4*time.Hour)
	if !ok1h || iv1h != 1.0 || rate1h != -0.00008 {
		t.Fatalf("expected 1h funding rate=-0.00008 interval=1.0, got rate=%v iv=%v ok=%v", rate1h, iv1h, ok1h)
	}

	// Test 7: CheckSettlement returns neutral (0, false) for symbols with missing funding history
	missingRate, missingSettled := fm.CheckSettlement("MISSINGUSDT", cOpen, cClose)
	if missingSettled || missingRate != 0 {
		t.Fatalf("expected neutral (0, false) for missing symbol funding settlement, got settled=%v rate=%v", missingSettled, missingRate)
	}
}

func TestFundingManager_FetchLiveAPIFundingRange(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "funding_test_*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	fm := NewFundingManager(tmpDir)
	fm.SetAllowRESTFallback(true)
	ctx := context.Background()

	// Fetch last 2 days of SOLUSDT
	to := time.Now().UTC()
	from := to.AddDate(0, 0, -2)

	rates, err := fm.fetchLiveAPIFundingRange(ctx, "SOLUSDT", from, to)
	if err != nil {
		t.Skipf("fetchLiveAPIFundingRange skipped (network unavailable or rate limited): %v", err)
	}

	if len(rates) == 0 {
		t.Fatal("expected at least 1 funding rate from Binance API")
	}

	for _, r := range rates {
		if r.FundingTime.IsZero() {
			t.Fatalf("invalid zero funding time in %+v", r)
		}
	}
}

func TestFundingManager_RESTPaginationAndIntervalInference(t *testing.T) {
	t0 := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	totalRows := 1250
	type item struct {
		Symbol      string `json:"symbol"`
		FundingRate string `json:"fundingRate"`
		FundingTime int64  `json:"fundingTime"`
	}
	all := make([]item, totalRows)
	for i := 0; i < totalRows; i++ {
		all[i] = item{
			Symbol:      "FAST1HUSDT",
			FundingRate: "-0.00005",
			FundingTime: t0.Add(time.Duration(i) * time.Hour).UnixMilli(),
		}
	}

	pageCalls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pageCalls++
		q := r.URL.Query()
		startMs, _ := strconv.ParseInt(q.Get("startTime"), 10, 64)
		endMs, _ := strconv.ParseInt(q.Get("endTime"), 10, 64)
		var out []item
		for _, it := range all {
			if it.FundingTime >= startMs && it.FundingTime <= endMs {
				out = append(out, it)
				if len(out) == 1000 {
					break
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()

	fm := NewFundingManager(t.TempDir())
	fm.apiBaseURL = srv.URL
	fm.SetAllowRESTFallback(true)

	rates, err := fm.queryBinanceFundingAPI(context.Background(), "FAST1HUSDT", all[0].FundingTime, all[totalRows-1].FundingTime)
	if err != nil {
		t.Fatalf("queryBinanceFundingAPI failed: %v", err)
	}
	if pageCalls != 2 {
		t.Fatalf("expected 2 paginated REST requests for 1250 rows, got %d", pageCalls)
	}
	if len(rates) != totalRows {
		t.Fatalf("expected all %d paginated rates, got %d", totalRows, len(rates))
	}
	fm.SetRatesForTesting("FAST1HUSDT", rates)
	rate, iv, ok := fm.GetFundingRateStrictWithInterval("FAST1HUSDT", t0.Add(1240*time.Hour+10*time.Minute), 4*time.Hour)
	if !ok || iv != 1.0 || rate != -0.00005 {
		t.Fatalf("expected paginated REST 1h interval inference iv=1.0 rate=-0.00005, got ok=%v iv=%v rate=%v", ok, iv, rate)
	}
}

func TestFundingManager_CheckSettlementBinarySearchAndUnsortedRates(t *testing.T) {
	fm := NewFundingManager("")
	t0 := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	t8 := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	t16 := time.Date(2026, 10, 1, 16, 0, 0, 0, time.UTC)

	// Intentionally pass unsorted rates; SetRatesForTesting must copy & sort without mutating input.
	unsorted := []HistoricalFundingRate{
		{FundingTime: t16, FundingRate: 0.0003, IntervalHours: 8},
		{FundingTime: t0, FundingRate: 0.0001, IntervalHours: 8},
		{FundingTime: t8, FundingRate: -0.0002, IntervalHours: 8},
	}
	fm.SetRatesForTesting("BTCUSDT", unsorted)
	if !unsorted[0].FundingTime.Equal(t16) {
		t.Fatalf("expected input slice not to be mutated in-place")
	}

	// Exact-second closeTime triggers half-open [openSec, closeSec): 00:00..08:00 does NOT settle t8, 07:45..08:00 DOES NOT settle t8.
	if r, ok := fm.CheckSettlement("BTCUSDT", t0.Add(7*time.Hour+45*time.Minute), t8); ok || r != 0 {
		t.Fatalf("expected exclusive upper bound at exact-second closeTime not to match t8, got ok=%v r=%v", ok, r)
	}
	// Millisecond closeTime (..:59.999) triggers inclusive bound: 00:00..08:00:00.000 vs 07:45..08:00:00.999.
	cOpenInc := t8.Add(-15 * time.Minute)
	cCloseInc := t8.Add(999 * time.Millisecond)
	if r, ok := fm.CheckSettlement("BTCUSDT", cOpenInc, cCloseInc); !ok || r != -0.0002 {
		t.Fatalf("expected inclusive upper bound at millisecond closeTime to match t8=-0.0002, got ok=%v r=%v", ok, r)
	}
	// Candle before first settlement and after last settlement must return false.
	if _, ok := fm.CheckSettlement("BTCUSDT", t0.Add(-15*time.Minute), t0); ok {
		t.Fatalf("did not expect settlement strictly before t0 with exact-second close")
	}
	if _, ok := fm.CheckSettlement("BTCUSDT", t16.Add(15*time.Minute), t16.Add(30*time.Minute-time.Millisecond)); ok {
		t.Fatalf("did not expect settlement after last funding timestamp t16")
	}
	// Exact start boundary [t16, t16+15m) must settle t16.
	if r, ok := fm.CheckSettlement("BTCUSDT", t16, t16.Add(15*time.Minute)); !ok || r != 0.0003 {
		t.Fatalf("expected settlement at t16=0.0003, got ok=%v r=%v", ok, r)
	}
}
