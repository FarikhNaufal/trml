package data

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// TickDownloader downloads Binance Vision daily aggTrades and bookTicker ZIP archives
// and compiles them into compact CRC32-verified .tbin/.bbin files under store_tick/.
type TickDownloader struct {
	dirs         BacktestDirs
	baseURL      string
	offline      bool
	onboardDates map[string]time.Time
	httpClient   *BacktestHTTPClient
}

// NewTickDownloader creates a TickDownloader rooted at the given cacheDir's store_tick directory.
func NewTickDownloader(cacheDir string) *TickDownloader {
	dirs := ResolveBacktestDirs(cacheDir)
	return &TickDownloader{
		dirs:       dirs,
		baseURL:    "https://data.binance.vision/data/futures/um",
		httpClient: NewBacktestHTTPClient(BacktestHTTPConfig{AllowRESTFallback: false}),
	}
}

func (d *TickDownloader) SetBaseURL(url string) {
	u := strings.TrimRight(strings.TrimSpace(url), "/")
	if u != "" {
		d.baseURL = u
	}
}

func (d *TickDownloader) SetOffline(offline bool) {
	d.offline = offline
}

func (d *TickDownloader) SetHTTPClient(client *BacktestHTTPClient) {
	if client != nil {
		d.httpClient = client
	}
}

func (d *TickDownloader) SetOnboardDates(dates map[string]time.Time) {
	d.onboardDates = dates
}

// AggTradesBinPath returns the deterministic compact cache path for one symbol-day of aggTrades.
func (d *TickDownloader) AggTradesBinPath(symbol string, day time.Time) string {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	return filepath.Join(d.dirs.TickStoreDir, sym, "aggTrades", day.UTC().Format("2006-01-02")+".tbin")
}

// BookTickerBinPath returns the deterministic compact cache path for one symbol-day of bookTickers.
func (d *TickDownloader) BookTickerBinPath(symbol string, day time.Time) string {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	return filepath.Join(d.dirs.TickStoreDir, sym, "bookTicker", day.UTC().Format("2006-01-02")+".bbin")
}

// FetchAggTradesDay loads a cached .tbin or downloads a closed daily aggTrades ZIP from Binance Vision.
func (d *TickDownloader) FetchAggTradesDay(ctx context.Context, symbol string, day time.Time) ([]HistoricalAggTrade, error) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	dayUTC := time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
	binPath := d.AggTradesBinPath(sym, dayUTC)

	if trades, err := ReadCompactAggTradesBin(binPath, sym); err == nil {
		return trades, nil
	}
	if d.offline {
		return nil, fmt.Errorf("offline: missing aggTrades cache %s", binPath)
	}
	nowUTC := time.Now().UTC()
	todayUTC := time.Date(nowUTC.Year(), nowUTC.Month(), nowUTC.Day(), 0, 0, 0, 0, time.UTC)
	if !dayUTC.Before(todayUTC) {
		return nil, fmt.Errorf("refusing unclosed aggTrades day %s", dayUTC.Format("2006-01-02"))
	}
	if d.onboardDates != nil {
		if ob := d.onboardDates[sym]; !ob.IsZero() && dayUTC.Add(24*time.Hour).Before(ob) {
			return nil, fmt.Errorf("day %s precedes onboard date for %s", dayUTC.Format("2006-01-02"), sym)
		}
	}

	ds := dayUTC.Format("2006-01-02")
	url := fmt.Sprintf("%s/daily/aggTrades/%s/%s-aggTrades-%s.zip", d.baseURL, sym, sym, ds)
	csvBytes, err := d.downloadFirstCSV(ctx, url)
	if err != nil {
		return nil, err
	}
	trades, err := ParseBinanceAggTradesCSV(bytes.NewReader(csvBytes), sym)
	if err != nil {
		return nil, err
	}
	if err := WriteCompactAggTradesBin(binPath, trades); err != nil {
		return nil, err
	}
	return trades, nil
}

// FetchBookTickerDay loads a cached .bbin or downloads a closed daily bookTicker ZIP from Binance Vision.
func (d *TickDownloader) FetchBookTickerDay(ctx context.Context, symbol string, day time.Time) ([]HistoricalBookTicker, error) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	dayUTC := time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
	binPath := d.BookTickerBinPath(sym, dayUTC)

	if quotes, err := ReadCompactBookTickerBin(binPath, sym); err == nil {
		return quotes, nil
	}
	if d.offline {
		return nil, fmt.Errorf("offline: missing bookTicker cache %s", binPath)
	}
	nowUTC := time.Now().UTC()
	todayUTC := time.Date(nowUTC.Year(), nowUTC.Month(), nowUTC.Day(), 0, 0, 0, 0, time.UTC)
	if !dayUTC.Before(todayUTC) {
		return nil, fmt.Errorf("refusing unclosed bookTicker day %s", dayUTC.Format("2006-01-02"))
	}
	if d.onboardDates != nil {
		if ob := d.onboardDates[sym]; !ob.IsZero() && dayUTC.Add(24*time.Hour).Before(ob) {
			return nil, fmt.Errorf("day %s precedes onboard date for %s", dayUTC.Format("2006-01-02"), sym)
		}
	}

	ds := dayUTC.Format("2006-01-02")
	url := fmt.Sprintf("%s/daily/bookTicker/%s/%s-bookTicker-%s.zip", d.baseURL, sym, sym, ds)
	csvBytes, err := d.downloadFirstCSV(ctx, url)
	if err != nil {
		return nil, err
	}
	quotes, err := ParseBinanceBookTickerCSV(bytes.NewReader(csvBytes), sym)
	if err != nil {
		return nil, err
	}
	if err := WriteCompactBookTickerBin(binPath, quotes); err != nil {
		return nil, err
	}
	return quotes, nil
}

// VerifyTickDay validates CRC32 integrity and record counts for one cached symbol-day.
func (d *TickDownloader) VerifyTickDay(symbol string, day time.Time, checkAgg, checkBook bool) (aggCount, bookCount int, aggErr, bookErr error) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	dayUTC := time.Date(day.UTC().Year(), day.UTC().Month(), day.UTC().Day(), 0, 0, 0, 0, time.UTC)
	if checkAgg {
		p := d.AggTradesBinPath(sym, dayUTC)
		if _, err := os.Stat(p); err != nil {
			aggErr = err
		} else if tr, err := ReadCompactAggTradesBin(p, sym); err != nil {
			aggErr = err
		} else {
			aggCount = len(tr)
		}
	}
	if checkBook {
		p := d.BookTickerBinPath(sym, dayUTC)
		if _, err := os.Stat(p); err != nil {
			bookErr = err
		} else if qs, err := ReadCompactBookTickerBin(p, sym); err != nil {
			bookErr = err
		} else {
			bookCount = len(qs)
		}
	}
	return aggCount, bookCount, aggErr, bookErr
}

func (d *TickDownloader) downloadFirstCSV(ctx context.Context, rawURL string) ([]byte, error) {
	zipBytes, status, err := d.httpClient.GetVision(ctx, rawURL)
	if err != nil {
		return nil, err
	}
	if status == 404 {
		return nil, fmt.Errorf("tick archive not found (HTTP 404): %s", rawURL)
	}
	zr, err := zip.NewReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		return nil, fmt.Errorf("unzip %s: %w", rawURL, err)
	}
	for _, f := range zr.File {
		if strings.HasSuffix(strings.ToLower(f.Name), ".csv") {
			rc, err := f.Open()
			if err != nil {
				return nil, fmt.Errorf("open %s in zip: %w", f.Name, err)
			}
			b, rErr := io.ReadAll(rc)
			_ = rc.Close()
			if rErr != nil {
				return nil, fmt.Errorf("read %s in zip: %w", f.Name, rErr)
			}
			return b, nil
		}
	}
	return nil, fmt.Errorf("no csv entry found inside %s", rawURL)
}
