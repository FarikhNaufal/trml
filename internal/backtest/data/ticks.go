package data

import (
	"encoding/binary"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
)

const (
	aggTradeBinMagic     = "TRMLAGG1"
	bookTickerBinMagic   = "TRMLBBO1"
	aggTradeRecordSize   = 40 // TimeMs(8) + AggTradeID(8) + Price(8) + Qty(8) + Flags(8)
	bookTickerRecordSize = 48 // TimeMs(8) + UpdateID(8) + BidPrice(8) + BidQty(8) + AskPrice(8) + AskQty(8)
)

// HistoricalAggTrade represents one aggregated trade print from Binance Vision aggTrades CSV.
type HistoricalAggTrade struct {
	Symbol       string
	AggTradeID   int64
	TimeMs       int64
	Price        float64
	Qty          float64
	IsBuyerMaker bool
}

// HistoricalBookTicker represents one top-of-book quote snapshot from Binance Vision bookTicker CSV.
type HistoricalBookTicker struct {
	Symbol   string
	UpdateID int64
	TimeMs   int64
	BidPrice float64
	BidQty   float64
	AskPrice float64
	AskQty   float64
}

// TickSlice bundles chronologically sorted aggTrades and bookTickers covering a bar window.
type TickSlice struct {
	AggTrades   []HistoricalAggTrade
	BookTickers []HistoricalBookTicker
}

// Empty reports whether both aggTrades and bookTickers are empty.
func (ts TickSlice) Empty() bool {
	return len(ts.AggTrades) == 0 && len(ts.BookTickers) == 0
}

func isFinitePositiveFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}

func isFiniteNonNegFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}

// ParseBinanceAggTradesCSV parses Binance Vision USD-M aggTrades CSV rows (header optional).
// Format: agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker
func ParseBinanceAggTradesCSV(r io.Reader, symbol string) ([]HistoricalAggTrade, error) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1

	var out []HistoricalAggTrade
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("aggTrades csv read error: %w", err)
		}
		if len(rec) < 7 {
			continue
		}
		id, err := strconv.ParseInt(strings.TrimSpace(rec[0]), 10, 64)
		if err != nil {
			continue // header or malformed row
		}
		price, err := strconv.ParseFloat(strings.TrimSpace(rec[1]), 64)
		if err != nil || !isFinitePositiveFloat(price) {
			continue
		}
		qty, err := strconv.ParseFloat(strings.TrimSpace(rec[2]), 64)
		if err != nil || !isFinitePositiveFloat(qty) {
			continue
		}
		tsMs, err := strconv.ParseInt(strings.TrimSpace(rec[5]), 10, 64)
		if err != nil || tsMs <= 0 {
			continue
		}
		isBuyerMaker := strings.EqualFold(strings.TrimSpace(rec[6]), "true")
		out = append(out, HistoricalAggTrade{
			Symbol:       sym,
			AggTradeID:   id,
			TimeMs:       tsMs,
			Price:        price,
			Qty:          qty,
			IsBuyerMaker: isBuyerMaker,
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].TimeMs != out[j].TimeMs {
			return out[i].TimeMs < out[j].TimeMs
		}
		return out[i].AggTradeID < out[j].AggTradeID
	})
	return out, nil
}

// ParseBinanceBookTickerCSV parses Binance Vision USD-M bookTicker CSV rows (header optional).
// Format: update_id,best_bid_price,best_bid_qty,best_ask_price,best_ask_qty,transaction_time,event_time
func ParseBinanceBookTickerCSV(r io.Reader, symbol string) ([]HistoricalBookTicker, error) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1

	var out []HistoricalBookTicker
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("bookTicker csv read error: %w", err)
		}
		if len(rec) < 6 {
			continue
		}
		updateID, err := strconv.ParseInt(strings.TrimSpace(rec[0]), 10, 64)
		if err != nil {
			continue // header or malformed row
		}
		bidP, err := strconv.ParseFloat(strings.TrimSpace(rec[1]), 64)
		if err != nil || !isFinitePositiveFloat(bidP) {
			continue
		}
		bidQ, err := strconv.ParseFloat(strings.TrimSpace(rec[2]), 64)
		if err != nil || !isFiniteNonNegFloat(bidQ) {
			continue
		}
		askP, err := strconv.ParseFloat(strings.TrimSpace(rec[3]), 64)
		if err != nil || !isFinitePositiveFloat(askP) {
			continue
		}
		askQ, err := strconv.ParseFloat(strings.TrimSpace(rec[4]), 64)
		if err != nil || !isFiniteNonNegFloat(askQ) {
			continue
		}
		if askP < bidP {
			continue
		}
		tsMs, _ := strconv.ParseInt(strings.TrimSpace(rec[5]), 10, 64)
		if tsMs <= 0 && len(rec) >= 7 {
			tsMs, _ = strconv.ParseInt(strings.TrimSpace(rec[6]), 10, 64)
		}
		if tsMs <= 0 {
			continue
		}
		out = append(out, HistoricalBookTicker{
			Symbol:   sym,
			UpdateID: updateID,
			TimeMs:   tsMs,
			BidPrice: bidP,
			BidQty:   bidQ,
			AskPrice: askP,
			AskQty:   askQ,
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].TimeMs != out[j].TimeMs {
			return out[i].TimeMs < out[j].TimeMs
		}
		return out[i].UpdateID < out[j].UpdateID
	})
	return out, nil
}

// WriteCompactAggTradesBin persists aggTrades into a compact CRC32-verified binary file (.tbin).
func WriteCompactAggTradesBin(path string, trades []HistoricalAggTrade) error {
	payload := make([]byte, len(trades)*aggTradeRecordSize)
	for i, tr := range trades {
		off := i * aggTradeRecordSize
		var flags uint64
		if tr.IsBuyerMaker {
			flags = 1
		}
		binary.LittleEndian.PutUint64(payload[off+0:], uint64(tr.TimeMs))
		binary.LittleEndian.PutUint64(payload[off+8:], uint64(tr.AggTradeID))
		binary.LittleEndian.PutUint64(payload[off+16:], math.Float64bits(tr.Price))
		binary.LittleEndian.PutUint64(payload[off+24:], math.Float64bits(tr.Qty))
		binary.LittleEndian.PutUint64(payload[off+32:], flags)
	}
	return writeBinaryWithHeader(path, aggTradeBinMagic, len(trades), payload)
}

// ReadCompactAggTradesBin loads aggTrades from a CRC32-verified .tbin file.
func ReadCompactAggTradesBin(path, symbol string) ([]HistoricalAggTrade, error) {
	count, payload, err := readBinaryWithHeader(path, aggTradeBinMagic, aggTradeRecordSize)
	if err != nil {
		return nil, err
	}
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	out := make([]HistoricalAggTrade, count)
	for i := 0; i < count; i++ {
		off := i * aggTradeRecordSize
		tsMs := int64(binary.LittleEndian.Uint64(payload[off+0:]))
		id := int64(binary.LittleEndian.Uint64(payload[off+8:]))
		price := math.Float64frombits(binary.LittleEndian.Uint64(payload[off+16:]))
		qty := math.Float64frombits(binary.LittleEndian.Uint64(payload[off+24:]))
		flags := binary.LittleEndian.Uint64(payload[off+32:])
		out[i] = HistoricalAggTrade{
			Symbol:       sym,
			AggTradeID:   id,
			TimeMs:       tsMs,
			Price:        price,
			Qty:          qty,
			IsBuyerMaker: flags&1 == 1,
		}
	}
	return out, nil
}

// WriteCompactBookTickerBin persists bookTicker snapshots into a compact CRC32-verified binary file (.bbin).
func WriteCompactBookTickerBin(path string, quotes []HistoricalBookTicker) error {
	payload := make([]byte, len(quotes)*bookTickerRecordSize)
	for i, q := range quotes {
		off := i * bookTickerRecordSize
		binary.LittleEndian.PutUint64(payload[off+0:], uint64(q.TimeMs))
		binary.LittleEndian.PutUint64(payload[off+8:], uint64(q.UpdateID))
		binary.LittleEndian.PutUint64(payload[off+16:], math.Float64bits(q.BidPrice))
		binary.LittleEndian.PutUint64(payload[off+24:], math.Float64bits(q.BidQty))
		binary.LittleEndian.PutUint64(payload[off+32:], math.Float64bits(q.AskPrice))
		binary.LittleEndian.PutUint64(payload[off+40:], math.Float64bits(q.AskQty))
	}
	return writeBinaryWithHeader(path, bookTickerBinMagic, len(quotes), payload)
}

// ReadCompactBookTickerBin loads bookTicker snapshots from a CRC32-verified .bbin file.
func ReadCompactBookTickerBin(path, symbol string) ([]HistoricalBookTicker, error) {
	count, payload, err := readBinaryWithHeader(path, bookTickerBinMagic, bookTickerRecordSize)
	if err != nil {
		return nil, err
	}
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	out := make([]HistoricalBookTicker, count)
	for i := 0; i < count; i++ {
		off := i * bookTickerRecordSize
		tsMs := int64(binary.LittleEndian.Uint64(payload[off+0:]))
		id := int64(binary.LittleEndian.Uint64(payload[off+8:]))
		bidP := math.Float64frombits(binary.LittleEndian.Uint64(payload[off+16:]))
		bidQ := math.Float64frombits(binary.LittleEndian.Uint64(payload[off+24:]))
		askP := math.Float64frombits(binary.LittleEndian.Uint64(payload[off+32:]))
		askQ := math.Float64frombits(binary.LittleEndian.Uint64(payload[off+40:]))
		out[i] = HistoricalBookTicker{
			Symbol:   sym,
			UpdateID: id,
			TimeMs:   tsMs,
			BidPrice: bidP,
			BidQty:   bidQ,
			AskPrice: askP,
			AskQty:   askQ,
		}
	}
	return out, nil
}
