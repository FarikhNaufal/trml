package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/report"
	"trml/internal/backtest/validation"
)

func handleCompareCommand(args []string) {
	fs := flag.NewFlagSet("compare", flag.ExitOnError)
	blockDays := fs.Int("block-days", 10, "Block size in calendar days for paired Moving-Block Bootstrap")
	iters := fs.Int("iters", 5000, "Bootstrap iterations")
	seed := fs.Int64("seed", 42, "PRNG seed for paired bootstrap")
	clusterR := fs.Float64("cluster-r", -3.0, "Clustered bad-day R threshold (e.g. -3.0)")
	labelA := fs.String("label-a", "", "Display label for Run A")
	labelB := fs.String("label-b", "", "Display label for Run B")
	outMD := fs.String("out", "", "Optional output Markdown comparison report path")
	outJSON := fs.String("json-out", "", "Optional output JSON comparison report path")
	_ = fs.Parse(args)

	pos := fs.Args()
	if len(pos) != 2 {
		fmt.Fprintln(os.Stderr, "Usage: backtest compare [flags] <runA_dir_or_setups_or_json> <runB_dir_or_setups_or_json>")
		os.Exit(1)
	}

	tradesA, manA, inferredLabelA, err := loadCompareInput(pos[0])
	if err != nil {
		slog.Error("Gagal membaca Run A", "path", pos[0], "err", err)
		os.Exit(1)
	}
	tradesB, manB, inferredLabelB, err := loadCompareInput(pos[1])
	if err != nil {
		slog.Error("Gagal membaca Run B", "path", pos[1], "err", err)
		os.Exit(1)
	}

	lblA := strings.TrimSpace(*labelA)
	if lblA == "" {
		lblA = inferredLabelA
	}
	lblB := strings.TrimSpace(*labelB)
	if lblB == "" {
		lblB = inferredLabelB
	}

	res := validation.CompareBacktestRuns(validation.CompareConfig{
		LabelA:              lblA,
		LabelB:              lblB,
		TradesA:             tradesA,
		TradesB:             tradesB,
		ManifestA:           manA,
		ManifestB:           manB,
		BlockDays:           *blockDays,
		BootstrapIterations: *iters,
		Seed:                *seed,
		ClusterThresholdR:   *clusterR,
	})

	md := validation.FormatCompareMarkdown(res)
	fmt.Println(md)

	if *outMD != "" {
		if err := os.MkdirAll(filepath.Dir(*outMD), 0755); err != nil {
			slog.Error("Gagal membuat direktori output compare", "err", err)
			os.Exit(1)
		}
		if err := data.WriteFileAtomic(*outMD, []byte(md), 0644); err != nil {
			slog.Error("Gagal menulis compare markdown", "err", err)
			os.Exit(1)
		}
	}
	if *outJSON != "" {
		if err := os.MkdirAll(filepath.Dir(*outJSON), 0755); err != nil {
			slog.Error("Gagal membuat direktori output JSON compare", "err", err)
			os.Exit(1)
		}
		encoded, err := json.MarshalIndent(res, "", "  ")
		if err != nil {
			slog.Error("Gagal serialize compare JSON", "err", err)
			os.Exit(1)
		}
		if err := data.WriteFileAtomic(*outJSON, append(encoded, '\n'), 0644); err != nil {
			slog.Error("Gagal menulis compare JSON", "err", err)
			os.Exit(1)
		}
	}
}

func loadCompareInput(target string) ([]validation.CompareTrade, map[string]any, string, error) {
	info, err := os.Stat(target)
	if err != nil {
		return nil, nil, "", err
	}
	label := filepath.Base(filepath.Clean(target))
	if info.IsDir() {
		setupsPath := filepath.Join(target, "setups.csv")
		manPath := filepath.Join(target, "manifest.json")
		var manMap map[string]any
		if m, mErr := report.ReadManifestMap(manPath); mErr == nil {
			manMap = m
		}
		if _, sErr := os.Stat(setupsPath); sErr == nil {
			aggs, err := report.ReadSetupsCSV(setupsPath)
			if err != nil {
				return nil, nil, "", err
			}
			return validation.NormalizeCompareTrades(aggs), manMap, label, nil
		}
		jsonPath := filepath.Join(target, "report.json")
		if _, jErr := os.Stat(jsonPath); jErr == nil {
			return loadCompareJSON(jsonPath, manMap, label)
		}
		return nil, nil, "", fmt.Errorf("directory %s contains neither setups.csv nor report.json", target)
	}

	ext := strings.ToLower(filepath.Ext(target))
	switch ext {
	case ".csv":
		aggs, err := report.ReadSetupsCSV(target)
		if err != nil {
			return nil, nil, "", err
		}
		manMap := tryLoadSiblingManifest(target)
		return validation.NormalizeCompareTrades(aggs), manMap, strings.TrimSuffix(label, ext), nil
	case ".json":
		manMap := tryLoadSiblingManifest(target)
		return loadCompareJSON(target, manMap, strings.TrimSuffix(label, ext))
	default:
		return nil, nil, "", fmt.Errorf("unsupported compare input %s (use run directory, setups.csv, or report.json)", target)
	}
}

func tryLoadSiblingManifest(artifactPath string) map[string]any {
	dir := filepath.Dir(artifactPath)
	base := filepath.Base(artifactPath)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	stem = strings.TrimSuffix(stem, "_setups")
	candidates := []string{
		filepath.Join(dir, stem+"_manifest.json"),
		filepath.Join(dir, "manifest.json"),
	}
	for _, c := range candidates {
		if m, err := report.ReadManifestMap(c); err == nil {
			return m
		}
	}
	return nil
}

func loadCompareJSON(path string, manMap map[string]any, label string) ([]validation.CompareTrade, map[string]any, string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, "", err
	}
	var payload report.JSONReportPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, nil, "", err
	}
	aggs := payload.Summary.Trades
	if len(aggs) == 0 && len(payload.Trades) > 0 {
		sum := metrics.CalculateMetricsV2(payload.Trades, payload.EquityCurve, payload.Summary.InitialEquity, nil, nil)
		aggs = sum.Trades
	}
	if manMap == nil && payload.Manifest != nil {
		b, _ := json.Marshal(payload.Manifest)
		_ = json.Unmarshal(b, &manMap)
	}
	return validation.NormalizeCompareTrades(aggs), manMap, label, nil
}
