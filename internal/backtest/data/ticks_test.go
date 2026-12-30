package data

import (
	"archive/zip"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func buildMockZip(t *testing.T, name, content string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	fw, err := zw.Create(name)
	if err != nil {
		t.Fatalf("zip create: %v", err)
	}
	if _, err := fw.Write([]byte(content)); err != nil {
		t.Fatalf("zip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	return buf.Bytes()
}

func TestTickCSVBinAndDownloaderRoundTrip(t *testing.T) {
	day := time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
	aggCSV := strings.Join([]string{
		"agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker",
		"2,100.5,3.0,11,11,1768003199500,true",
		"1,100.0,1.5,10,10,1768003199000,false",
		"3,bad,1.0,12,12,1768003199900,false",
	}, "\n")
	bookCSV := strings.Join([]string{
		"update_id,best_bid_price,best_bid_qty,best_ask_price,best_ask_qty,transaction_time,event_time",
		"10,99.9,5.0,100.1,4.0,1768003199000,1768003199005",
		"11,101.0,1.0,100.0,1.0,1768003199100,1768003199105", // crossed -> skip
		"12,100.0,6.0,100.2,3.0,1768003200500,1768003200505", // next UTC day if past midnight
	}, "\n")

	aggZip := buildMockZip(t, "SOLUSDT-aggTrades-2026-01-10.csv", aggCSV)
	bookZip := buildMockZip(t, "SOLUSDT-bookTicker-2026-01-10.csv", bookCSV)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "aggTrades/SOLUSDT/SOLUSDT-aggTrades-2026-01-10.zip"):
			_, _ = w.Write(aggZip)
		case strings.Contains(r.URL.Path, "bookTicker/SOLUSDT/SOLUSDT-bookTicker-2026-01-10.zip"):
			_, _ = w.Write(bookZip)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cacheDir := t.TempDir() + "/cache"
	dl := NewTickDownloader(cacheDir)
	dl.SetBaseURL(srv.URL)

	ctx := context.Background()
	aggs, err := dl.FetchAggTradesDay(ctx, "SOLUSDT", day)
	if err != nil {
		t.Fatalf("FetchAggTradesDay failed: %v", err)
	}
	if len(aggs) != 2 || aggs[0].AggTradeID != 1 || aggs[1].AggTradeID != 2 || !aggs[1].IsBuyerMaker {
		t.Fatalf("unexpected parsed aggTrades: %+v", aggs)
	}

	books, err := dl.FetchBookTickerDay(ctx, "SOLUSDT", day)
	if err != nil {
		t.Fatalf("FetchBookTickerDay failed: %v", err)
	}
	if len(books) != 2 || books[0].UpdateID != 10 || books[1].UpdateID != 12 {
		t.Fatalf("unexpected parsed bookTickers: %+v", books)
	}

	// Verify offline cache hit and DiskTickProvider cross-midnight slice
	dlOffline := NewTickDownloader(cacheDir)
	dlOffline.SetOffline(true)
	aOff, bOff, aErr, bErr := dlOffline.VerifyTickDay("SOLUSDT", day, true, true)
	if aErr != nil || bErr != nil || aOff != 2 || bOff != 2 {
		t.Fatalf("VerifyTickDay mismatch: a=%d b=%d aErr=%v bErr=%v", aOff, bOff, aErr, bErr)
	}

	// Also seed next day (2026-01-10 23:59:59 -> 2026-01-11 00:00:01)
	nextDay := day.Add(24 * time.Hour)
	midMs := nextDay.UnixMilli()
	if err := WriteCompactAggTradesBin(dl.AggTradesBinPath("SOLUSDT", nextDay), []HistoricalAggTrade{
		{Symbol: "SOLUSDT", AggTradeID: 99, TimeMs: midMs + 500, Price: 100.6, Qty: 2.0, IsBuyerMaker: false},
	}); err != nil {
		t.Fatalf("seed next day failed: %v", err)
	}
	if err := WriteCompactAggTradesBin(dl.AggTradesBinPath("SOLUSDT", day), []HistoricalAggTrade{
		{Symbol: "SOLUSDT", AggTradeID: 98, TimeMs: midMs - 500, Price: 100.4, Qty: 1.0, IsBuyerMaker: true},
	}); err != nil {
		t.Fatalf("reseed day failed: %v", err)
	}

	dirs := ResolveBacktestDirs(cacheDir)
	prov := NewDiskTickProvider(dirs.TickStoreDir, 4)
	sl, ok := prov.LoadWindow("SOLUSDT", midMs-1000, midMs+1000)
	if !ok || len(sl.AggTrades) != 2 {
		t.Fatalf("expected 2 aggTrades across midnight boundary, ok=%v got=%+v", ok, sl.AggTrades)
	}
}
