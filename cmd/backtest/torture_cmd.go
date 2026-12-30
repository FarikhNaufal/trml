package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"trml/internal/backtest/data"
	"trml/internal/backtest/runner"
)

func handleTortureCommand(args []string) {
	fs := flag.NewFlagSet("torture", flag.ExitOnError)
	cf := registerCommonFlags(fs, false)
	iterations := fs.Int("iterations", 20, "Number of perturbed torture iterations")
	jitterBps := fs.Float64("jitter-bps", 15.0, "OHLC price jitter sigma in bps")
	dropProb := fs.Float64("drop-prob", 0.01, "Random bar drop probability on non-benchmark symbols")
	extraLatBps := fs.Float64("extra-latency-bps", 5.0, "Mean random extra adverse latency in bps (uniform 0..2x)")
	testDelay2 := fs.Bool("test-delay2", true, "Also test SignalDelayBars+1 delayed entry")
	workers := fs.Int("workers", 4, "Bounded worker count")
	seed := fs.Int64("seed", 42, "Deterministic RNG seed")
	_ = fs.Parse(args)
	visited := visitedFlags(fs)

	ctx := context.Background()
	common := cf.toRunnerOptions(visited)
	ds, err := runner.PrepareDataset(ctx, common)
	if err != nil {
		slog.Error("Gagal menyiapkan dataset torture", "err", err)
		os.Exit(1)
	}
	defer ds.Close()

	_, md, err := runner.ExecuteTorture(ctx, ds, runner.TortureOptions{
		CommonOptions:   common,
		Iterations:      *iterations,
		Seed:            *seed,
		Workers:         *workers,
		PriceJitterBps:  *jitterBps,
		BarDropProb:     *dropProb,
		ExtraLatencyBps: *extraLatBps,
		TestDelayBar2:   *testDelay2,
	})
	if err != nil {
		slog.Error("Torture test gagal", "err", err)
		os.Exit(1)
	}
	fmt.Println(md)
}

func handlePlateauCommand(args []string) {
	fs := flag.NewFlagSet("plateau", flag.ExitOnError)
	cf := registerCommonFlags(fs, false)
	deltaPct := fs.Float64("delta-pct", 20.0, "Parameter perturbation percentage (+/-)")
	sleeve := fs.String("sleeve", "all", "Sleeve filter: all | SLV2 | SLV3 | SLV6 | SLV7")
	workers := fs.Int("workers", 4, "Bounded worker count")
	_ = fs.Parse(args)
	visited := visitedFlags(fs)

	ctx := context.Background()
	common := cf.toRunnerOptions(visited)
	ds, err := runner.PrepareDataset(ctx, common)
	if err != nil {
		slog.Error("Gagal menyiapkan dataset plateau", "err", err)
		os.Exit(1)
	}
	defer ds.Close()

	_, md, err := runner.ExecutePlateau(ctx, ds, runner.PlateauOptions{
		CommonOptions: common,
		DeltaPct:      *deltaPct,
		SleeveFilter:  *sleeve,
		Workers:       *workers,
	})
	if err != nil {
		slog.Error("Plateau analysis gagal", "err", err)
		os.Exit(1)
	}
	fmt.Println(md)
}

func handleCPCVCommand(args []string) {
	fs := flag.NewFlagSet("cpcv", flag.ExitOnError)
	cf := registerCommonFlags(fs, false)
	groups := fs.Int("groups", 8, "Number of contiguous blocks/groups (even 4..14 for multi-candidate PBO)")
	testGroups := fs.Int("test-groups", 2, "Number of test groups per split (single-strategy mode)")
	purgeDays := fs.Int("purge-days", 3, "Purge observations before each test boundary")
	embargoDays := fs.Int("embargo-days", 2, "Embargo observations after each test boundary")
	candidates := fs.String("candidates", "", "Comma-separated candidate daily.csv or equity.csv paths for CPCV/PBO + SPA")
	benchmark := fs.String("benchmark", "", "Optional benchmark daily.csv or equity.csv path for Hansen SPA")
	spaIters := fs.Int("spa-iters", 2000, "Stationary bootstrap iterations for Hansen SPA")
	spaBlockDays := fs.Float64("spa-block-days", 5.0, "Expected block length in days for Hansen SPA")
	seed := fs.Int64("seed", 42, "Deterministic RNG seed for Hansen SPA")
	_ = fs.Parse(args)
	visited := visitedFlags(fs)

	opts := runner.CPCVOptions{
		CommonOptions: cf.toRunnerOptions(visited),
		Groups:        *groups,
		TestGroups:    *testGroups,
		PurgeDays:     *purgeDays,
		EmbargoDays:   *embargoDays,
		SPAIterations: *spaIters,
		SPABlockDays:  *spaBlockDays,
		Seed:          *seed,
		BenchmarkCSV:  strings.TrimSpace(*benchmark),
	}

	if strings.TrimSpace(*candidates) != "" {
		var paths []string
		for _, p := range strings.Split(*candidates, ",") {
			if t := strings.TrimSpace(p); t != "" {
				paths = append(paths, t)
			}
		}
		_, _, md, err := runner.EvaluateCandidateCSVsCPCVSPA(paths, opts.BenchmarkCSV, opts)
		if err != nil {
			slog.Error("CPCV/SPA multi-candidate gagal", "err", err)
			os.Exit(1)
		}
		fmt.Println(md)
		return
	}

	ctx := context.Background()
	ds, err := runner.PrepareDataset(ctx, opts.CommonOptions)
	if err != nil {
		slog.Error("Gagal menyiapkan dataset CPCV", "err", err)
		os.Exit(1)
	}
	defer ds.Close()

	_, md, err := runner.ExecuteCPCVSingle(ctx, ds, opts)
	if err != nil {
		slog.Error("CPCV single-strategy gagal", "err", err)
		os.Exit(1)
	}
	fmt.Println(md)
}

func handleVaultCommand(args []string) {
	if len(args) < 1 {
		fmt.Println("Usage: backtest vault [list|lock] [options]")
		os.Exit(1)
	}
	sub := args[0]
	fs := flag.NewFlagSet("vault "+sub, flag.ExitOnError)
	cacheDirFlag := fs.String("cache-dir", filepath.Join("data", "backtest", "cache"), "Cache directory")
	nameFlag := fs.String("name", "", "Vault name")
	fromFlag := fs.String("from", "", "Start date (YYYY-MM-DD)")
	toFlag := fs.String("to", "", "End date (YYYY-MM-DD)")
	maxOpensFlag := fs.Int("max-opens", 1, "Maximum allowed opens before CONSUMED")
	noteFlag := fs.String("note", "", "Optional vault note")
	_ = fs.Parse(args[1:])

	dirs := data.ResolveBacktestDirs(*cacheDirFlag)
	store, err := data.OpenBacktestStore(dirs.DBPath)
	if err != nil {
		slog.Error("Gagal membuka backtest.db", "err", err)
		os.Exit(1)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	switch sub {
	case "list":
		vaults, err := store.ListHoldoutVaults(ctx)
		if err != nil {
			slog.Error("Gagal membaca holdout_vaults", "err", err)
			os.Exit(1)
		}
		if len(vaults) == 0 {
			fmt.Println("Belum ada holdout vault terdaftar di backtest.db.")
			return
		}
		fmt.Printf("| %-20s | %-22s | %-8s | %-7s | %-24s | %-20s |\n",
			"Vault", "Window", "Status", "Opens", "LastRunID", "Note")
		fmt.Println("|:---------------------|:-----------------------|:---------|:--------|:-------------------------|:---------------------|")
		for _, v := range vaults {
			fmt.Printf("| %-20s | %s..%s | %-8s | %d/%-5d | %-24s | %-20s |\n",
				v.VaultName, v.FromUTC, v.ToUTC, v.Status, v.OpenCount, v.MaxOpens, v.LastRunID, v.Note)
		}
	case "lock":
		if strings.TrimSpace(*nameFlag) == "" || strings.TrimSpace(*fromFlag) == "" || strings.TrimSpace(*toFlag) == "" {
			fmt.Fprintln(os.Stderr, "vault lock requires --name, --from, and --to")
			os.Exit(1)
		}
		if err := store.LockHoldoutVault(ctx, data.HoldoutVaultRecord{
			VaultName: *nameFlag,
			FromUTC:   *fromFlag,
			ToUTC:     *toFlag,
			MaxOpens:  *maxOpensFlag,
			Note:      *noteFlag,
		}); err != nil {
			slog.Error("Gagal mengunci holdout vault", "err", err)
			os.Exit(1)
		}
		fmt.Printf("Holdout vault %q terkunci untuk %s..%s (max_opens=%d).\n", *nameFlag, *fromFlag, *toFlag, *maxOpensFlag)
	default:
		fmt.Fprintf(os.Stderr, "Unknown vault subcommand: %s\n", sub)
		os.Exit(1)
	}
}

func handleLedgerSetFloor(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "Usage: backtest ledger set-floor <N> [--note \"...\"] [--cache-dir ...]")
		os.Exit(1)
	}
	floor, err := strconv.Atoi(strings.TrimSpace(args[0]))
	if err != nil || floor < 0 {
		fmt.Fprintf(os.Stderr, "Invalid trial floor %q (must be integer >= 0)\n", args[0])
		os.Exit(1)
	}
	fs := flag.NewFlagSet("ledger set-floor", flag.ExitOnError)
	cacheDirFlag := fs.String("cache-dir", filepath.Join("data", "backtest", "cache"), "Cache directory")
	noteFlag := fs.String("note", "", "Reason/source for external trial floor")
	_ = fs.Parse(args[1:])

	dirs := data.ResolveBacktestDirs(*cacheDirFlag)
	store, err := data.OpenBacktestStore(dirs.DBPath)
	if err != nil {
		slog.Error("Gagal membuka backtest.db", "err", err)
		os.Exit(1)
	}
	defer func() { _ = store.Close() }()

	if err := store.SetExternalTrialFloor(context.Background(), floor, *noteFlag); err != nil {
		slog.Error("Gagal menyimpan external trial floor", "err", err)
		os.Exit(1)
	}
	fmt.Printf("External trial floor disimpan: %d (%s)\n", floor, *noteFlag)
}
