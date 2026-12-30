package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"trml/internal/backtest/data"
	"trml/internal/backtest/runner"
)

func handleDataTicksCommand(sub string, args []string) {
	fs := flag.NewFlagSet("data "+sub, flag.ExitOnError)
	symbolsFlag := fs.String("symbols", "BTCUSDT,ETHUSDT,SOLUSDT", "Comma-separated symbols")
	fromFlag := fs.String("from", "2026-01-01", "Start date (YYYY-MM-DD)")
	toFlag := fs.String("to", "2026-01-02", "End date (YYYY-MM-DD)")
	cacheDirFlag := fs.String("cache-dir", filepath.Join("data", "backtest", "cache"), "Cache directory")
	aggFlag := fs.Bool("agg-trades", true, "Download/verify aggTrades archives")
	bookFlag := fs.Bool("book-ticker", true, "Download/verify bookTicker archives")
	workersFlag := fs.Int("workers", 4, "Concurrent download workers")
	offlineFlag := fs.Bool("offline", false, "Strict offline mode: zero network requests")
	_ = fs.Parse(args)

	from, to := resolveDateRange(false, false, false, *fromFlag, *toFlag)
	fromDay := time.Date(from.UTC().Year(), from.UTC().Month(), from.UTC().Day(), 0, 0, 0, 0, time.UTC)
	toDay := time.Date(to.UTC().Year(), to.UTC().Month(), to.UTC().Day(), 0, 0, 0, 0, time.UTC)
	symbols := runner.SplitSymbols(*symbolsFlag)
	if len(symbols) == 0 {
		fmt.Fprintln(os.Stderr, "No symbols specified for", sub)
		os.Exit(1)
	}

	dl := data.NewTickDownloader(*cacheDirFlag)
	dl.SetOffline(*offlineFlag)

	type tickJob struct {
		sym string
		day time.Time
	}
	var jobs []tickJob
	for _, sym := range symbols {
		for d := fromDay; !d.After(toDay); d = d.AddDate(0, 0, 1) {
			jobs = append(jobs, tickJob{sym: sym, day: d})
		}
	}

	switch sub {
	case "fetch-ticks":
		workers := *workersFlag
		if workers < 1 {
			workers = 1
		}
		if workers > len(jobs) {
			workers = len(jobs)
		}
		fmt.Printf("Mengunduh tick Binance Vision (%d symbol-days, agg=%v, book=%v, workers=%d)...\n",
			len(jobs), *aggFlag, *bookFlag, workers)
		jobCh := make(chan tickJob, len(jobs))
		for _, j := range jobs {
			jobCh <- j
		}
		close(jobCh)

		var mu sync.Mutex
		var wg sync.WaitGroup
		var okAgg, okBook, errCount int
		ctx := context.Background()

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := range jobCh {
					ds := j.day.Format("2006-01-02")
					var msg []string
					if *aggFlag {
						tr, err := dl.FetchAggTradesDay(ctx, j.sym, j.day)
						if err != nil {
							mu.Lock()
							errCount++
							slog.Warn("fetch aggTrades gagal", "symbol", j.sym, "day", ds, "err", err)
							mu.Unlock()
						} else {
							mu.Lock()
							okAgg++
							mu.Unlock()
							msg = append(msg, fmt.Sprintf("agg=%d", len(tr)))
						}
					}
					if *bookFlag {
						qs, err := dl.FetchBookTickerDay(ctx, j.sym, j.day)
						if err != nil {
							mu.Lock()
							errCount++
							slog.Warn("fetch bookTicker gagal", "symbol", j.sym, "day", ds, "err", err)
							mu.Unlock()
						} else {
							mu.Lock()
							okBook++
							mu.Unlock()
							msg = append(msg, fmt.Sprintf("book=%d", len(qs)))
						}
					}
					if len(msg) > 0 {
						mu.Lock()
						fmt.Printf("  [OK] %-12s %s (%s)\n", j.sym, ds, strings.Join(msg, ", "))
						mu.Unlock()
					}
				}
			}()
		}
		wg.Wait()
		fmt.Printf("Selesai fetch-ticks: aggOK=%d bookOK=%d errors=%d\n", okAgg, okBook, errCount)

	case "verify-ticks":
		var aggOK, aggBad, bookOK, bookBad int
		for _, j := range jobs {
			ac, bc, ae, be := dl.VerifyTickDay(j.sym, j.day, *aggFlag, *bookFlag)
			ds := j.day.Format("2006-01-02")
			if *aggFlag {
				if ae != nil {
					aggBad++
					fmt.Printf("[MISS] %-12s %s aggTrades: %v\n", j.sym, ds, ae)
				} else {
					aggOK++
					fmt.Printf("[OK]   %-12s %s aggTrades: %d rows\n", j.sym, ds, ac)
				}
			}
			if *bookFlag {
				if be != nil {
					bookBad++
					fmt.Printf("[MISS] %-12s %s bookTicker: %v\n", j.sym, ds, be)
				} else {
					bookOK++
					fmt.Printf("[OK]   %-12s %s bookTicker: %d rows\n", j.sym, ds, bc)
				}
			}
		}
		fmt.Printf("Ringkasan verify-ticks: agg=%d/%d book=%d/%d\n", aggOK, aggOK+aggBad, bookOK, bookOK+bookBad)
	}
}
