package web

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/storage"
)

type ScannerCoinDTO struct {
	Symbol        string   `json:"symbol"`
	Pod           string   `json:"pod,omitempty"`
	Pods          []string `json:"pods,omitempty"`
	Strategies    []string `json:"strategies,omitempty"`
	Timeframe     string   `json:"timeframe,omitempty"`
	MetricLabel   string   `json:"metric_label,omitempty"`
	MetricValue   string   `json:"metric_value,omitempty"`
	MetricTone    string   `json:"metric_tone,omitempty"`
	VolLabel      string   `json:"vol_label,omitempty"`
	MarkPrice     float64  `json:"mark_price"`
	SpreadPct     float64  `json:"spread_pct"`
	FundingRate   float64  `json:"funding_rate"`
	LastUpdateUTC string   `json:"last_update_utc"`
}

type ActivePodDTO struct {
	ID             string   `json:"id"`
	Label          string   `json:"label"`
	Timeframe      string   `json:"timeframe"`
	Side           string   `json:"side"`
	Strategies     []string `json:"strategies"`
	MaxSlots       int      `json:"max_slots"`
	UsedSlots      int      `json:"used_slots"`
	Universe       int      `json:"universe"`
	EntryOrderType string   `json:"entry_order_type,omitempty"`
	LimitTTL       string   `json:"limit_ttl,omitempty"`
	RiskPct        float64  `json:"risk_pct,omitempty"`
	NominalRiskPct float64  `json:"nominal_risk_pct,omitempty"`
}

type TelemetryDTO struct {
	MacroRegime           string         `json:"macro_regime"`
	MacroER               float64        `json:"macro_er"`
	MacroReturn24hPct     float64        `json:"macro_return_24h_pct"`
	StoplossGuardPaused   bool           `json:"stoploss_guard_paused"`
	StoplossGuardUntilUTC string         `json:"stoploss_guard_until_utc,omitempty"`
	Timeframe             string         `json:"timeframe"`
	ScannerInterval       string         `json:"scanner_interval"`
	AllowedSide           string         `json:"allowed_side"`
	SLV2Enabled           bool           `json:"slv2_enabled"`
	SLV2Count             int            `json:"slv2_count"`
	SLV3Enabled           bool           `json:"slv3_enabled"`
	SLV3Count             int            `json:"slv3_count"`
	SLV6Enabled           bool           `json:"slv6_enabled"`
	SLV6Count             int            `json:"slv6_count"`
	SLV7Enabled           bool           `json:"slv7_enabled"`
	SLV7Count             int            `json:"slv7_count"`
	ConfigHash            string         `json:"config_hash,omitempty"`
	ActivePods            []ActivePodDTO `json:"active_pods,omitempty"`
}

type ScanDiagnosticsDTO struct {
	TotalPerpUSDT  int    `json:"total_perp_usdt"`
	VolRejected    int    `json:"vol_rejected"`
	BookMissing    int    `json:"book_missing"`
	SpreadRejected int    `json:"spread_rejected"`
	AgeRejected    int    `json:"age_rejected"`
	SLV2Eligible   int    `json:"slv2_eligible"`
	SLV3Eligible   int    `json:"slv3_eligible"`
	SLV6Eligible   int    `json:"slv6_eligible"`
	SLV7Eligible   int    `json:"slv7_eligible"`
	SelectedCount  int    `json:"selected_count"`
	ScannedAtUTC   string `json:"scanned_at_utc"`
}

type ServerConfig struct {
	Port                 string
	BindHost             string
	BuildVersion         string
	Env                  string
	MaxSlots             int
	MaxDailyDrawdown     float64
	MaxWeeklyDrawdown    float64
	Reader               *WebReader
	Broker               broker.ExecutionBroker
	GetScannerCoinsFn    func() []ScannerCoinDTO
	GetTelemetryFn       func() *TelemetryDTO
	GetScanDiagnosticsFn func() *ScanDiagnosticsDTO
	IsCircuitBreaker     func() bool
	HealthCheckFn        func() (healthy bool, detail string)
	Repo                 storage.Repository
	DashboardPIN         string
	TrustProxyHeaders    bool
}

type Server struct {
	cfg         ServerConfig
	httpServer  *http.Server
	rateLimiter *IPRateLimiter
}

func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Port == "" {
		cfg.Port = "2020"
	}
	if !strings.HasPrefix(cfg.Port, ":") {
		cfg.Port = ":" + cfg.Port
	}
	listenAddr := cfg.Port
	if host := strings.TrimSpace(cfg.BindHost); host != "" && strings.HasPrefix(cfg.Port, ":") {
		listenAddr = net.JoinHostPort(host, strings.TrimPrefix(cfg.Port, ":"))
	}

	limiter := NewIPRateLimiter(10, 3)
	limiter.TrustProxyHeaders = cfg.TrustProxyHeaders
	s := &Server{
		cfg:         cfg,
		rateLimiter: limiter,
	}

	mux := http.NewServeMux()

	// 1. Auth & Status Endpoints
	mux.HandleFunc("/api/auth/status", s.handleAuthStatus)
	mux.HandleFunc("/api/auth/verify", s.handleVerifyPIN)

	// 2. Core Dashboard Endpoints (Protected by PIN if configured)
	mux.HandleFunc("/api/summary", s.requireAuth(s.handleSummary))
	mux.HandleFunc("/api/scanner", s.requireAuth(s.handleScanner))
	mux.HandleFunc("/api/trades", s.requireAuth(s.handleTrades))
	mux.HandleFunc("/api/signals", s.requireAuth(s.handleSignals))
	mux.HandleFunc("/health", s.handleHealth)

	// 3. Static File Server (Embedded PWA Assets)
	subFS, err := fs.Sub(StaticFS, "static")
	if err != nil {
		return nil, fmt.Errorf("failed to create sub filesystem for static: %w", err)
	}
	fileServer := http.FileServer(http.FS(subFS))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if strings.HasPrefix(path, "/vendor/") {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else if strings.HasSuffix(path, ".js") || strings.HasSuffix(path, ".css") || path == "/" || path == "/index.html" {
			w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
			w.Header().Set("Pragma", "no-cache")
			w.Header().Set("Expires", "0")
		}
		fileServer.ServeHTTP(w, r)
	})

	s.httpServer = &http.Server{
		Addr:         listenAddr,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	return s, nil
}

func (s *Server) Start() error {
	slog.Info("web dashboard listening", "addr", s.httpServer.Addr, "env", s.cfg.Env)
	if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	slog.Info("shutting down web dashboard server...")
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) handleSummary(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	var equityF, balanceF float64
	var ddPct, weeklyDdPct, ddPeakPct float64
	var activeSlots int
	var positions []broker.ActivePositionDTO

	if s.cfg.Broker != nil {
		eqDec := s.cfg.Broker.GetEffectiveTotalEquityUSDT()
		equityF, _ = eqDec.Float64()

		balDec := s.cfg.Broker.GetAvailableBalanceUSDT()
		balanceF, _ = balDec.Float64()

		ddPct = s.cfg.Broker.GetDailyTotalDrawdownPct()
		if wkReader, ok := s.cfg.Broker.(interface{ GetWeeklyTotalDrawdownPct() float64 }); ok {
			weeklyDdPct = wkReader.GetWeeklyTotalDrawdownPct()
		}
		ddPeakPct = s.cfg.Broker.GetDrawdownFromPeakPct()
		activeSlots = s.cfg.Broker.GetActiveSlotCount()
		positions = s.cfg.Broker.GetActivePositions()
	}

	var stats StatsItem
	var strategyStats []StrategyStatsItem
	var equityCurve []EquityCurvePoint
	var auditSummary SignalAuditSummary
	realizedEqF := equityF
	if s.cfg.Broker != nil {
		if pureReader, ok := s.cfg.Broker.(interface{ GetPureRealizedEquityClosedTradesUSDT() decimal.Decimal }); ok {
			realizedEqF, _ = pureReader.GetPureRealizedEquityClosedTradesUSDT().Float64()
		} else if len(positions) > 0 {
			unrealizedSum := 0.0
			for _, p := range positions {
				unrealizedSum += p.UnrealizedPnL
			}
			realizedEqF = equityF - unrealizedSum
		}
	}
	if s.cfg.Reader != nil {
		var err error
		if stats, err = s.cfg.Reader.GetOverallStats(ctx); err != nil {
			slog.Warn("web server: failed to load overall stats", "err", err)
		}
		if strategyStats, err = s.cfg.Reader.GetStrategyStats(ctx); err != nil {
			slog.Warn("web server: failed to load strategy stats", "err", err)
		}
		if equityCurve, err = s.cfg.Reader.GetEquityCurve(ctx, realizedEqF, 120); err != nil {
			slog.Warn("web server: failed to load equity curve", "err", err)
		}
		if auditSummary, err = s.cfg.Reader.GetSignalAuditSummary(ctx); err != nil {
			slog.Warn("web server: failed to load signal audit summary", "err", err)
		}
	}

	circuitBreaker := false
	if s.cfg.IsCircuitBreaker != nil {
		circuitBreaker = s.cfg.IsCircuitBreaker()
	}

	var telemetry *TelemetryDTO
	if s.cfg.GetTelemetryFn != nil {
		telemetry = s.cfg.GetTelemetryFn()
	}

	resp := map[string]any{
		"equity":                  equityF,
		"realized_equity":         realizedEqF,
		"balance":                 balanceF,
		"daily_drawdown_pct":      ddPct,
		"weekly_drawdown_pct":     weeklyDdPct,
		"drawdown_from_peak_pct":  ddPeakPct,
		"max_daily_drawdown_pct":  s.cfg.MaxDailyDrawdown,
		"max_weekly_drawdown_pct": s.cfg.MaxWeeklyDrawdown,
		"active_slots":            activeSlots,
		"max_slots":               s.cfg.MaxSlots,
		"env":                     s.cfg.Env,
		"circuit_breaker":         circuitBreaker,
		"positions":               positions,
		"stats":                   stats,
		"strategy_stats":          strategyStats,
		"equity_curve":            equityCurve,
		"audit_summary":           auditSummary,
		"telemetry":               telemetry,
	}

	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleScanner(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var coins []ScannerCoinDTO
	if s.cfg.GetScannerCoinsFn != nil {
		coins = s.cfg.GetScannerCoinsFn()
	}

	var diagnostics *ScanDiagnosticsDTO
	if s.cfg.GetScanDiagnosticsFn != nil {
		diagnostics = s.cfg.GetScanDiagnosticsFn()
	}

	scannedAtUTC := time.Now().UTC().Format(time.RFC3339)
	if diagnostics != nil && diagnostics.ScannedAtUTC != "" {
		scannedAtUTC = diagnostics.ScannedAtUTC
	}

	resp := map[string]any{
		"coins":          coins,
		"diagnostics":    diagnostics,
		"scanned_at_utc": scannedAtUTC,
	}

	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTrades(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.cfg.Reader == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "READER_UNAVAILABLE"})
		return
	}

	q := r.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	if page < 1 {
		page = 1
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit < 1 || limit > 100 {
		limit = 10
	}
	status := q.Get("status")
	strategyFilter := q.Get("strategy")

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	trades, total, err := s.cfg.Reader.GetTradesPaginated(ctx, page, limit, status, strategyFilter)
	if err != nil {
		slog.Error("web server: failed to get trades", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to query trades"})
		return
	}

	totalPages := 1
	if total > 0 {
		totalPages = (total + limit - 1) / limit
	}

	resp := map[string]any{
		"trades":      trades,
		"total":       total,
		"page":        page,
		"limit":       limit,
		"total_pages": totalPages,
	}

	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSignals(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.cfg.Reader == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "READER_UNAVAILABLE"})
		return
	}

	q := r.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	if page < 1 {
		page = 1
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit < 1 || limit > 100 {
		limit = 15
	}
	decision := q.Get("decision")
	symbol := q.Get("symbol")
	strategyFilter := q.Get("strategy")

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	signals, total, err := s.cfg.Reader.GetSignalsPaginated(ctx, page, limit, decision, symbol, strategyFilter)
	if err != nil {
		slog.Error("web server: failed to get signals", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to query signals"})
		return
	}

	totalPages := 1
	if total > 0 {
		totalPages = (total + limit - 1) / limit
	}

	resp := map[string]any{
		"signals":     signals,
		"total":       total,
		"page":        page,
		"limit":       limit,
		"total_pages": totalPages,
	}

	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if s.cfg.HealthCheckFn != nil {
		if healthy, detail := s.cfg.HealthCheckFn(); !healthy {
			resp := map[string]any{
				"status":    "degraded",
				"detail":    detail,
				"timestamp": time.Now().UTC().Format(time.RFC3339),
			}
			writeJSON(w, http.StatusServiceUnavailable, resp)
			return
		}
	}
	resp := map[string]any{
		"status":    "ok",
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	}
	if s.cfg.BuildVersion != "" {
		resp["version"] = s.cfg.BuildVersion
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleAuthStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"pin_required": s.isPINConfigured(),
	})
}

func (s *Server) handleVerifyPIN(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var ip string
	if s.rateLimiter != nil {
		ip = s.rateLimiter.getClientIP(r)
		if blocked, wait := s.rateLimiter.IsBlocked(ip); blocked {
			seconds := int(wait.Seconds())
			if seconds < 1 {
				seconds = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(seconds))
			writeJSON(w, http.StatusTooManyRequests, map[string]string{
				"error":   "TOO_MANY_FAILED_ATTEMPTS",
				"message": "Terlalu banyak percobaan PIN yang salah. Akses ditangguhkan selama 5 menit.",
			})
			return
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var req struct {
		PIN string `json:"pin"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error":   "BAD_REQUEST",
			"message": "Format request tidak valid.",
		})
		return
	}

	if !s.validatePIN(req.PIN) {
		if s.rateLimiter != nil {
			if isBlocked := s.rateLimiter.RecordFailedPIN(ip); isBlocked {
				w.Header().Set("Retry-After", "300")
				writeJSON(w, http.StatusTooManyRequests, map[string]string{
					"error":   "TOO_MANY_FAILED_ATTEMPTS",
					"message": "Terlalu banyak percobaan PIN yang salah. Akses ditangguhkan selama 5 menit.",
				})
				return
			}
		}
		writeJSON(w, http.StatusUnauthorized, map[string]string{
			"error":   "INVALID_PIN",
			"message": "PIN yang dimasukkan salah.",
		})
		return
	}

	if s.rateLimiter != nil {
		s.rateLimiter.ResetFailedPIN(ip)
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"message": "PIN berhasil diverifikasi.",
	})
}

func writeJSON(w http.ResponseWriter, statusCode int, data any) {
	payload, err := json.Marshal(data)
	if err != nil {
		slog.Error("web: failed to encode JSON response", "err", err)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"internal json encode error"}` + "\n"))
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	w.WriteHeader(statusCode)
	_, _ = w.Write(append(payload, '\n'))
}
