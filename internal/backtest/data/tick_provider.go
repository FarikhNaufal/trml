package data

import (
	"container/list"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// TickProvider supplies chronologically sorted aggTrades and bookTickers within [fromMs, toMs].
type TickProvider interface {
	LoadWindow(symbol string, fromMs, toMs int64) (TickSlice, bool)
}

type tickDayKey struct {
	sym string
	day string
}

type tickDayEntry struct {
	key         tickDayKey
	aggTrades   []HistoricalAggTrade
	bookTickers []HistoricalBookTicker
	loaded      bool
}

// DiskTickProvider is a thread-safe LRU-cached loader over compact store_tick/ binary files.
type DiskTickProvider struct {
	storeDir string
	capacity int
	mu       sync.Mutex
	entries  map[tickDayKey]*list.Element
	lru      *list.List
}

// NewDiskTickProvider constructs an LRU TickProvider rooted at tickStoreDir (default capacity 16 symbol-days).
func NewDiskTickProvider(tickStoreDir string, capacity int) *DiskTickProvider {
	if capacity <= 0 {
		capacity = 16
	}
	return &DiskTickProvider{
		storeDir: tickStoreDir,
		capacity: capacity,
		entries:  make(map[tickDayKey]*list.Element, capacity),
		lru:      list.New(),
	}
}

func (p *DiskTickProvider) getDay(sym, day string) *tickDayEntry {
	key := tickDayKey{sym: sym, day: day}
	p.mu.Lock()
	if el, ok := p.entries[key]; ok {
		p.lru.MoveToFront(el)
		ent := el.Value.(*tickDayEntry)
		p.mu.Unlock()
		return ent
	}
	p.mu.Unlock()

	aggPath := filepath.Join(p.storeDir, sym, "aggTrades", day+".tbin")
	bookPath := filepath.Join(p.storeDir, sym, "bookTicker", day+".bbin")
	aggs, aggErr := ReadCompactAggTradesBin(aggPath, sym)
	books, bookErr := ReadCompactBookTickerBin(bookPath, sym)
	ent := &tickDayEntry{
		key:         key,
		aggTrades:   aggs,
		bookTickers: books,
		loaded:      aggErr == nil || bookErr == nil,
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if el, ok := p.entries[key]; ok {
		p.lru.MoveToFront(el)
		return el.Value.(*tickDayEntry)
	}
	el := p.lru.PushFront(ent)
	p.entries[key] = el
	for p.lru.Len() > p.capacity {
		oldest := p.lru.Back()
		if oldest == nil {
			break
		}
		p.lru.Remove(oldest)
		delete(p.entries, oldest.Value.(*tickDayEntry).key)
	}
	return ent
}

// LoadWindow loads all cached aggTrades and bookTickers for symbol within [fromMs, toMs] inclusive.
// Transparently handles windows spanning across UTC midnight boundaries.
func (p *DiskTickProvider) LoadWindow(symbol string, fromMs, toMs int64) (TickSlice, bool) {
	if p == nil || toMs < fromMs {
		return TickSlice{}, false
	}
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	startDay := time.UnixMilli(fromMs).UTC().Truncate(24 * time.Hour)
	endDay := time.UnixMilli(toMs).UTC().Truncate(24 * time.Hour)

	var out TickSlice
	foundAny := false
	for d := startDay; !d.After(endDay); d = d.Add(24 * time.Hour) {
		ent := p.getDay(sym, d.Format("2006-01-02"))
		if !ent.loaded {
			continue
		}
		foundAny = true
		if len(ent.aggTrades) > 0 {
			lo := sort.Search(len(ent.aggTrades), func(i int) bool { return ent.aggTrades[i].TimeMs >= fromMs })
			hi := sort.Search(len(ent.aggTrades), func(i int) bool { return ent.aggTrades[i].TimeMs > toMs })
			if lo < hi {
				out.AggTrades = append(out.AggTrades, ent.aggTrades[lo:hi]...)
			}
		}
		if len(ent.bookTickers) > 0 {
			lo := sort.Search(len(ent.bookTickers), func(i int) bool { return ent.bookTickers[i].TimeMs >= fromMs })
			hi := sort.Search(len(ent.bookTickers), func(i int) bool { return ent.bookTickers[i].TimeMs > toMs })
			if lo < hi {
				out.BookTickers = append(out.BookTickers, ent.bookTickers[lo:hi]...)
			}
		}
	}
	if !foundAny || out.Empty() {
		return TickSlice{}, false
	}
	return out, true
}

// MemoryTickProvider is an in-memory TickProvider for deterministic unit and integration tests.
type MemoryTickProvider struct {
	Data map[string]TickSlice
}

func (m *MemoryTickProvider) LoadWindow(symbol string, fromMs, toMs int64) (TickSlice, bool) {
	if m == nil || len(m.Data) == 0 || toMs < fromMs {
		return TickSlice{}, false
	}
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	src, ok := m.Data[sym]
	if !ok {
		return TickSlice{}, false
	}
	var out TickSlice
	if len(src.AggTrades) > 0 {
		lo := sort.Search(len(src.AggTrades), func(i int) bool { return src.AggTrades[i].TimeMs >= fromMs })
		hi := sort.Search(len(src.AggTrades), func(i int) bool { return src.AggTrades[i].TimeMs > toMs })
		if lo < hi {
			out.AggTrades = src.AggTrades[lo:hi]
		}
	}
	if len(src.BookTickers) > 0 {
		lo := sort.Search(len(src.BookTickers), func(i int) bool { return src.BookTickers[i].TimeMs >= fromMs })
		hi := sort.Search(len(src.BookTickers), func(i int) bool { return src.BookTickers[i].TimeMs > toMs })
		if lo < hi {
			out.BookTickers = src.BookTickers[lo:hi]
		}
	}
	if out.Empty() {
		return TickSlice{}, false
	}
	return out, true
}
