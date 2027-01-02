package model

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/shopspring/decimal"
)

type Side string

const (
	SideLong  Side = "LONG"
	SideShort Side = "SHORT"
)

func OppositeSide(s Side) Side {
	switch s {
	case SideLong:
		return SideShort
	case SideShort:
		return SideLong
	default:
		return ""
	}
}

type OrderLifecycleStatus string

const (
	StatusPendingNew      OrderLifecycleStatus = "PENDING_NEW"
	StatusNew             OrderLifecycleStatus = "NEW"
	StatusPartiallyFilled OrderLifecycleStatus = "PARTIALLY_FILLED"
	StatusFilled          OrderLifecycleStatus = "FILLED"
	StatusCanceled        OrderLifecycleStatus = "CANCELED"
	StatusRejected        OrderLifecycleStatus = "REJECTED"
	StatusExpired         OrderLifecycleStatus = "EXPIRED"
)

type ProtectionOrderStatus string

const (
	ProtectionPending ProtectionOrderStatus = "PENDING"
	ProtectionAcked   ProtectionOrderStatus = "ACKED"
	ProtectionFailed  ProtectionOrderStatus = "FAILED"
)

type OrderIntent struct {
	ClientOrderID    string
	Symbol           string
	Side             Side
	StrategyID       string
	EntryOrderType   string
	Qty              decimal.Decimal
	LimitPrice       decimal.Decimal
	SLPrice          decimal.Decimal
	TPPrice          decimal.Decimal
	TP1Price         decimal.Decimal
	ATRAtEntry       decimal.Decimal
	LimitTTL         time.Duration
	CreatedAt        time.Time
	SignalAuditID    int64
	SubReason        string
	EntryFundingRate float64
}

type LiveOrderRecord struct {
	ClientOrderID       string
	ExchangeOrderID     int64
	Symbol              string
	Side                Side
	StrategyID          string
	EntryOrderType      string
	LimitTTL            time.Duration
	IsEntry             bool
	IsAlgo              bool
	Status              OrderLifecycleStatus
	TargetQty           decimal.Decimal
	CumulativeFilledQty decimal.Decimal
	AppliedExitQty      decimal.Decimal
	CumulativeFeeQty    decimal.Decimal
	LimitPrice          decimal.Decimal
	RefPrice            decimal.Decimal
	RefSource           string
	AvgPrice            decimal.Decimal
	SLPrice             decimal.Decimal
	InitialSLPrice      decimal.Decimal
	TPPrice             decimal.Decimal
	TP1Price            decimal.Decimal
	ATRAtEntry          decimal.Decimal
	CreatedAt           time.Time
	PositionGeneration  uint64
	PositionSide        Side
	SignalAuditID       int64
	SlippageLogged      bool
}

// ExecutionSlippageRecord stores live fill execution quality vs causal reference price in bps.
// Positive SlippageBps always indicates adverse execution cost; negative indicates price improvement.
type ExecutionSlippageRecord struct {
	ID              int64
	Mode            string
	ClientOrderID   string
	ExchangeOrderID int64
	Symbol          string
	StrategyID      string
	Sleeve          string
	PositionSide    string
	ExecSide        string
	Kind            string
	ExitReason      string
	OrderType       string
	RefSource       string
	RefPrice        decimal.Decimal
	FillPrice       decimal.Decimal
	Qty             decimal.Decimal
	NotionalUSDT    decimal.Decimal
	SlippageBps     float64
	ExecutedAt      time.Time
}

// ComputeSlippageBps returns adverse execution slippage in basis points relative to refPrice.
// For BUY (long entry / short exit), paying above refPrice is positive (adverse).
// For SELL (short entry / long exit), selling below refPrice is positive (adverse).
func ComputeSlippageBps(execSide string, refPrice, fillPrice decimal.Decimal) (float64, bool) {
	if refPrice.LessThanOrEqual(decimal.Zero) || fillPrice.LessThanOrEqual(decimal.Zero) {
		return 0, false
	}
	var diff decimal.Decimal
	switch strings.ToUpper(strings.TrimSpace(execSide)) {
	case "BUY":
		diff = fillPrice.Sub(refPrice)
	case "SELL":
		diff = refPrice.Sub(fillPrice)
	default:
		return 0, false
	}
	bps, _ := diff.Div(refPrice).Mul(decimal.NewFromInt(10000)).Float64()
	return bps, true
}

// ExecutionOrderLifecycle records the end-to-end entry order fate (filled, partial, expired,
// canceled, or rejected) plus passive post-signal markouts for forward execution audits.
type ExecutionOrderLifecycle struct {
	ClientOrderID    string
	Mode             string
	Symbol           string
	Side             string
	StrategyID       string
	Sleeve           string
	OrderType        string
	SignalPrice      decimal.Decimal
	LimitPrice       decimal.Decimal
	SLPrice          decimal.Decimal
	TargetQty        decimal.Decimal
	FilledQty        decimal.Decimal
	AvgFillPrice     decimal.Decimal
	RepegCount       int
	Status           string
	TerminalReason   string
	SignalAuditID    int64
	SubmittedAt      time.Time
	FirstFillAt      time.Time
	TerminalAt       time.Time
	Markout1hBps     *float64
	Markout4hBps     *float64
	Markout24hBps    *float64
	MarkoutUpdatedAt time.Time
}

// ComputeDirectionalMarkoutBps computes signed return in bps from refPrice to futurePrice along side.
// Positive means price moved in the signal's intended direction (profit opportunity / favorable trend).
func ComputeDirectionalMarkoutBps(side string, refPrice, futurePrice decimal.Decimal) (float64, bool) {
	if refPrice.LessThanOrEqual(decimal.Zero) || futurePrice.LessThanOrEqual(decimal.Zero) {
		return 0, false
	}
	var diff decimal.Decimal
	switch strings.ToUpper(strings.TrimSpace(side)) {
	case string(SideLong), "BUY":
		diff = futurePrice.Sub(refPrice)
	case string(SideShort), "SELL":
		diff = refPrice.Sub(futurePrice)
	default:
		return 0, false
	}
	bps, _ := diff.Div(refPrice).Mul(decimal.NewFromInt(10000)).Float64()
	if math.IsNaN(bps) || math.IsInf(bps, 0) {
		return 0, false
	}
	return bps, true
}

// ExecSideForEntry returns Binance execution side ("BUY" or "SELL") for opening posSide.
func ExecSideForEntry(posSide Side) string {
	if posSide == SideShort {
		return "SELL"
	}
	if posSide == SideLong {
		return "BUY"
	}
	return ""
}

// ExecSideForExit returns Binance execution side ("SELL" or "BUY") for closing posSide.
func ExecSideForExit(posSide Side) string {
	if posSide == SideShort {
		return "BUY"
	}
	if posSide == SideLong {
		return "SELL"
	}
	return ""
}

// SleeveFromStrategyID maps canonical strategy IDs to concise sleeve tags.
func SleeveFromStrategyID(strategyID string) string {
	s := strings.ToUpper(strings.TrimSpace(strategyID))
	switch {
	case strings.HasPrefix(s, "SLV2"):
		return "SLV2"
	case strings.HasPrefix(s, "SLV3"):
		return "SLV3"
	case strings.HasPrefix(s, "SLV4"):
		return "SLV4"
	case strings.HasPrefix(s, "SLV5"):
		return "SLV5"
	case strings.HasPrefix(s, "SLV6"):
		return "SLV6"
	case strings.HasPrefix(s, "SLV7"):
		return "SLV7"
	default:
		return "UNKNOWN"
	}
}

type LivePositionProtection struct {
	Symbol           string
	Side             Side
	PlanGeneration   uint64
	ProtectedQty     decimal.Decimal
	InitialQty       decimal.Decimal
	SLOrderID        int64
	SLClientAlgoID   string
	SLStatus         ProtectionOrderStatus
	SLPrice          decimal.Decimal
	InitialSLPrice   decimal.Decimal
	TPOrderID        int64
	TPClientAlgoID   string
	TPStatus         ProtectionOrderStatus
	TPPrice          decimal.Decimal
	TP1Price         decimal.Decimal
	TP1OrderID       int64
	TP1ClientOrderID string
	IsTP1Hit         bool
	LastAttemptTime  time.Time
	LastError        string
	SLRetryCount     int
	TPRetryCount     int
	LastTPAttempt    time.Time
	SignalAuditID    int64
}

type ProtectionPlanAction struct {
	Symbol            string
	Generation        uint64
	CancelSLID        int64
	CancelTPID        int64
	CancelTP1ID       int64
	CancelTP1ClientID string
	NeedNewSL         bool
	NeedNewTP         bool
	NeedNewTP1Limit   bool
	ExitSide          Side
	TargetQty         decimal.Decimal
	SLPrice           decimal.Decimal
	TPPrice           decimal.Decimal
	TP1Price          decimal.Decimal
	TP1Qty            decimal.Decimal
	ClientSLAlgoID    string
	ClientTPAlgoID    string
	ClientTP1ID       string
}

type LivePosition struct {
	Symbol        string
	Side          Side
	Qty           decimal.Decimal
	EntryPrice    decimal.Decimal
	UnrealizedPnL decimal.Decimal
}

// OrderTradeUpdateEvent carries full parsed execution metadata from Binance ORDER_TRADE_UPDATE stream.
type OrderTradeUpdateEvent struct {
	ClientOrderID     string
	ExchangeOrderID   int64
	Symbol            string
	OrderSide         Side
	Status            OrderLifecycleStatus
	CumFilledQty      decimal.Decimal
	LastFilledQty     decimal.Decimal
	AvgPrice          decimal.Decimal
	RealizedProfit    decimal.Decimal
	Commission        decimal.Decimal
	CommissionAsset   string
	IsMaker           bool
	HasFillMeta       bool
	ExchangeEventTime time.Time // Authoritative exchange E/T timestamp for out-of-order WS guards
}

// AccountUpdateEvent distinguishes partial WebSocket ACCOUNT_UPDATE deltas from full REST snapshots.
type AccountUpdateEvent struct {
	WalletBalance     decimal.Decimal
	AvailableBalance  decimal.Decimal // Only authoritative when IsFullSnapshot == true
	CrossWallet       decimal.Decimal
	UnrealizedPnL     decimal.Decimal
	Positions         map[string]LivePosition
	EventTime         time.Time
	ExchangeEventTime time.Time // Authoritative exchange E/T timestamp for out-of-order WS guards
	IsFullSnapshot    bool
}

// AlgoOrderUpdateEvent carries Binance Futures User Data Stream ALGO_UPDATE conditional order transitions.
type AlgoOrderUpdateEvent struct {
	Symbol       string
	AlgoID       int64
	ClientAlgoID string
	OrderType    string
	AlgoStatus   string
	TriggerPrice decimal.Decimal
}

// LiveUserTrade carries a single authenticated futures execution fill from GET /fapi/v1/userTrades.
type LiveUserTrade struct {
	ID              int64
	OrderID         int64
	Symbol          string
	Side            string
	Price           decimal.Decimal
	Qty             decimal.Decimal
	RealizedPnL     decimal.Decimal
	Commission      decimal.Decimal
	CommissionAsset string
	Time            time.Time
	Buyer           bool
	Maker           bool
}

var clientOrderNonce uint64

const MaxBinanceClientOrderIDLen = 36

// SanitizeClientIDPart membersihkan string agar hanya berisi karakter ASCII yang diterima Binance ([A-Za-z0-9_-]).
func SanitizeClientIDPart(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		}
	}
	res := b.String()
	if res == "" {
		return "SYM"
	}
	return res
}

// FormatClientID membentuk clientOrderId / clientAlgoId unik yang selalu ASCII-safe dan <= 36 karakter.
func FormatClientID(prefix, symbol string, now time.Time) string {
	cleanPrefix := SanitizeClientIDPart(prefix)
	cleanSym := SanitizeClientIDPart(symbol)
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ts36 := strconv.FormatInt(now.UTC().UnixMilli(), 36)
	if ts36 == "" {
		ts36 = "0"
	}
	n := atomic.AddUint64(&clientOrderNonce, 1) % 1000
	suffix := fmt.Sprintf("%s_%03d", ts36, n)

	// Format utama: <prefix>_<sym>_<ts36>_<nonce3>
	overhead := len(cleanPrefix) + 1 + 1 + len(suffix)
	maxSymLen := MaxBinanceClientOrderIDLen - overhead
	var id string
	if maxSymLen >= 1 {
		if len(cleanSym) > maxSymLen {
			cleanSym = cleanSym[:maxSymLen]
		}
		id = fmt.Sprintf("%s_%s_%s", cleanPrefix, cleanSym, suffix)
	} else {
		id = fmt.Sprintf("%s_%s", cleanPrefix, suffix)
	}
	if len(id) > MaxBinanceClientOrderIDLen {
		id = id[:MaxBinanceClientOrderIDLen]
	}
	return id
}

func GenerateDeterministicClientOrderID(symbol string, side Side, candleCloseTime time.Time) string {
	n := atomic.AddUint64(&clientOrderNonce, 1) % 1000
	cleanSym := SanitizeClientIDPart(symbol)
	id := fmt.Sprintf("BOT_%s_%s_%d_%03d", cleanSym, side, candleCloseTime.UTC().Unix(), n)
	if len(id) > MaxBinanceClientOrderIDLen {
		s := "L"
		if side == SideShort {
			s = "S"
		}
		sym := cleanSym
		// Batasi panjang simbol agar total ClientOrderID maksimal 36 karakter (syarat Binance).
		// Format: B_<sym>_<s:1>_<unix:10>_<nonce:3> -> Total selain sym adalah 19 karakter.
		// Maka batas aman panjang sym adalah 36 - 19 = 17 karakter.
		if len(sym) > 17 {
			sym = sym[:17]
		}
		id = fmt.Sprintf("B_%s_%s_%d_%03d", sym, s, candleCloseTime.UTC().Unix(), n)
		if len(id) > MaxBinanceClientOrderIDLen {
			id = id[:MaxBinanceClientOrderIDLen]
		}
	}
	return id
}

// IsTRMLClientOrderID checks whether a clientOrderId/clientAlgoId was generated by TRML
// (matching deterministic entry IDs or FormatClientID prefixes) so boot recovery never
// cancels or adopts unrelated manual exchange orders.
func IsTRMLClientOrderID(clientOrderID string) bool {
	id := strings.TrimSpace(clientOrderID)
	if id == "" {
		return false
	}
	for _, prefix := range []string{
		"BOT_",
		"live_repeg_",
		"live_emg_",
		"live_sl_be_",
		"live_sl_",
		"ALGO_SL_",
		"ALGO_TP_",
		"ALGO_TP1_",
		"ALGOSL_R_",
		"ALGOTP_R_",
	} {
		if strings.HasPrefix(id, prefix) {
			return true
		}
	}
	// Compact deterministic entry format for long symbols: B_<SYM>_<L|S>_<unixSeconds>_<nonce3>
	if strings.HasPrefix(id, "B_") {
		parts := strings.Split(id, "_")
		if len(parts) == 5 && (parts[2] == "L" || parts[2] == "S") && len(parts[3]) > 0 && len(parts[4]) == 3 {
			if _, err := strconv.ParseInt(parts[3], 10, 64); err == nil {
				if _, errN := strconv.ParseInt(parts[4], 10, 64); errN == nil {
					return true
				}
			}
		}
	}
	return false
}
