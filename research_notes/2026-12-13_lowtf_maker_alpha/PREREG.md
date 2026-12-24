# PREREG · Riset Alpha TF Kecil Berbasis LIMIT Maker (`15m` / `30m`), 13 Desember 2026

Dibekukan **sebelum** run simulasi pertama di atas kode lokal `f7a8a8b` (`main`). Parameter tidak boleh diubah setelah melihat hasil simulasi.

---

## 1. Hipotesis & Alasan Ekonomi

Pada riset sebelumnya (`research_notes/2026-12-13_alpha_tf`), 6 kandidat breakdown/reclaim TF 15m/30m/1h semuanya gugur pada modal US\$200. Dua penyebab strukturalnya:
1. Entry **MARKET** pada breakout/reclaim membayar sekitar `0,0835R` *dynamic slippage* (dari candle ber-range lebar) ditambah `5 bps` taker fee tepat saat volatilitas memuncak.
2. Level horizontal 24h-low terlalu sering memicu sinyal pada kondisi pasar sideways (*chop*).

Studi ini menguji **3 keluarga mekanisme berbeda berbasis `LIMIT` maker pasif (6 kandidat)** pada TF `30m` dan `15m` yang dirancang agar:
- Menghindari *slippage* MARKET breakout dan membayar fee **maker `2 bps`** alih-alih taker `5 bps`;
- Tetap menargetkan frekuensi transaksi ramai (~1–5 trade/hari);
- Tetap layak secara mekanik (`minQty` / `minNotional` / margin) di modal **US\$200** (`max 5` posisi, `0,5%` risiko/trade, `5×` leverage).

**Tiga sumber ekonomi yang diuji:**
1. **`RS30_S` / `RS30_L` (30m Relative Strength vs BTC — Laggard Short / Leader Long):** altcoin bereaksi dengan jeda terhadap impuls pasar/BTC, dan koin yang terus tertinggal lemah saat pasar melemah (`RS30_S`) atau paling kuat memimpin saat BTC tidak bearish (`RS30_L`) berpeluang melanjutkan gerak ketika dijemput pasif oleh `LIMIT` maker. Pihak lawan: pelaku pasar ritel yang telat mengejar/menjual di micro-rebound.
2. **`SQZ30_S` / `SQZ30_L` (30m Volatility Squeeze Expansion + Maker Retest):** ketika rentang volatilitas 30m menyempit ekstrem lalu ekspansi volume terjadi, order stop-loss pelaku range terkumpul di batas sempit; masuk pasif di level breakout (`LIMIT @ Close`) mengurangi kejar harga. Pihak lawan: penjual/pembeli *break-even* atau stop-out yang terlambat.
3. **`FADE15_S` / `FADE15_L` (15m Exhaustion Spike Fade Mean-Reversion + TP `EMA20`):** lonjakan vertikal ekstrem (`>= 2,8 × ATR14_15m`) dengan volume ekstrem dan sumbu penolakan (*wick exhaustion*) sering kehabisan likuiditas sesaat dan kembali menuju rata-rata jangka pendek (`EMA20_15m`). Pihak lawan: pembeli/penjual panik atau likuidasi paksa di ujung candle.

---

## 2. Status Data & Akuntansi Trial

| Item | Nilai |
|---|---|
| Rentang uji | `2024-01-01 .. 2026-11-30` (3 irisan kalender: 2024, 2025, 2026 Jan–Nov) |
| Status data | **TERPAKAI (burned)** — setiap kandidat lolos bersifat **eksploratif** untuk konfirmasi forward dry-run, **bukan** bukti proven edge |
| Modal & compounding | Mulai **US\$200** per irisan kalender, compounding di dalam irisan |
| Pemanasan | Histori `backtest.env` (`WarmupBars=200`), data sebelum `01-01` hanya pemanasan |
| Engine & friksi | Runner & `SimBroker` TRML (`--honest --universe=pit --deterministic`) pada **3 tingkat friksi: `1,0×`, `1,75×`, `2,5×`** |
| **Anggaran trial (N jujur)** | Baseline `389` (dari `2026-12-13_alpha_tf`) + **`6` kandidat baru = `N = 395`**, uji sensitivitas **`2N = 790`** |

---

## 3. Aturan Persis per Keluarga (Tanpa Grid Search)

### Aturan Portofolio & Universe Bersama
- **Universe PIT harian (00:00 UTC):** pilih maksimal **30** altcoin USDT perp (non-`BTCUSDT`), usia listing `>= 180 hari`, volume kuotasi 24 jam (`96` bar `15m` lengkap sebelumnya) `>= US\$25 juta`, data lookback kontinu tanpa lubang. Urutan tie: volume tertinggi, lalu simbol naik.
- **Sizing & batas slot (`SimBroker`):** `0,5%` ekuitas per entry (`RiskPerTradePct=0.005`, termasuk biaya sizing), leverage `5×`, max margin/slot `30%`, buffer saldo `90%`, maksimal `5` posisi aktif, maksimal `3` entry disetujui per siklus, `1` posisi/pending per simbol, cooldown `6 jam` per simbol pasca-close, breaker harian `-3%`, mingguan `-10%`, `EntryOrderType="LIMIT"`, `MaxEntryRepegAttempts=2`, `MaxEntryRepegDriftPct=0.0025`, settling akhir irisan pada `WINDOW_END_SETTLE`.
- **BTC 4h Regime:** `strategy.ClassifyBTC4hRegime` dari candle 4h BTCUSDT yang sudah tutup `<= at`.

### Keluarga 1 — `RS30_S` & `RS30_L` (30m Relative Strength vs BTC, LIMIT Maker)
- Evaluasi setiap tutup candle **30m** (`:00` / `:30` UTC), menggunakan minimal **120 bar 30m** selesai (dari bar 15m selesai `<= at`), ditambah `ATR14` dari 15 bar **1h** terakhir yang selesai (`hourATR`).
- Return relatif 4 jam (`8` bar 30m selesai):
  `relRet = (altClose / altClose[k-8] - 1) - (btcClose / btcClose[k-8] - 1)`
  `relZ = relRet / (atr1h / altClose)`
- **`RS30_S` (Short):** `relZ <= -1.5`, `ER20_30m >= 0.25`, `EMA12_30m < EMA36_30m < EMA100_30m`, `Close < EMA12_30m`, `Close < prevClose_30m`.
- **`RS30_L` (Long):** BTC 4h regime valid dan `!= BTCRegimeBear`, `relZ >= +1.5`, `ER20_30m >= 0.25`, `EMA12_30m > EMA36_30m > EMA100_30m`, `Close > EMA12_30m`, `Close > prevClose_30m`.
- **Order & Exit:** `LIMIT` @ `Close` (repeg pasif oleh `SimBroker` bila menyeberang open BBO), `LimitTTL = 2 jam`, `SL = 2.5 * ATR_1h` (min `0,8%`, max `8,0%`), `Chandelier` trailing `3.0 * ATR_1h` (aktif dari awal), `MaxHoldingDuration = 24 jam`, tanpa hard TP. Prioritas sinyal: `|relZ|` terbesar, tie-break simbol naik.

### Keluarga 2 — `SQZ30_S` & `SQZ30_L` (30m Volatility Compression → Expansion, LIMIT Maker)
- Evaluasi setiap tutup candle **30m** (`>= 120` bar 30m selesai).
- Kompresi dihitung **strict sebelum bar pemicu `k`** (berakhir di `k-1`):
  `squeezeRatio = mean(TR[k-6..k-1]) / mean(TR[k-48..k-1]) <= 0.72` (bebas look-ahead).
- Ekspansi di bar `k`: `RVOL20_30m = vol[k] / mean(vol[k-20..k-1]) >= 1.5`.
- **`SQZ30_S` (Short):** `Close[k] < min(Low[k-12..k-1])` dan `Close[k] < EMA100_30m[k]`.
- **`SQZ30_L` (Long):** BTC 4h regime valid & `!= BTCRegimeBear`, `Close[k] > max(High[k-12..k-1])` dan `Close[k] > EMA100_30m[k]`.
- **Order & Exit:** `LIMIT` @ `Close`, `LimitTTL = 2 jam`, `SL = 2.5 * ATR_1h` (min `0,8%`, max `8,0%`), `Chandelier` trailing `3.0 * ATR_1h`, `MaxHoldingDuration = 24 jam`, tanpa hard TP. Prioritas sinyal: `RVOL20_30m` terbesar, tie-break simbol naik.

### Keluarga 3 — `FADE15_S` & `FADE15_L` (15m Exhaustion Spike Fade, LIMIT Maker + Fixed TP `EMA20`)
- Evaluasi setiap tutup candle **15m** (`>= 120` bar 15m selesai), indikator `EMA20_15m`, `ATR14_15m`, `RVOL20_15m` (volume bar ke-`k` / rata-rata volume 20 bar sebelum `k`).
- **`FADE15_S` (Short):** `(Close - EMA20_15m) >= 2.8 * ATR14_15m`, `RVOL20_15m >= 2.0`, `High > Low`, upper-wick `(High - max(Open, Close)) / (High - Low) >= 0.25`, dan jika settled funding strictly `< at` (`maxAge=10h`) tersedia maka `fundingRate >= -0.0002` (hindari fade short squeeze berat).
  - `SL = max(2.0 * ATR14_15m, (High - Close) + 0.5 * ATR14_15m)` (min `1,0%`, max `8,0%`).
  - `TP = quantize(EMA20_15m)` (syarat `LimitPrice - TP >= 1.2 * slDist`).
- **`FADE15_L` (Long):** BTC 4h regime valid & `!= BTCRegimeBear`, `(EMA20_15m - Close) >= 2.8 * ATR14_15m`, `RVOL20_15m >= 2.0`, `High > Low`, lower-wick `(min(Open, Close) - Low) / (High - Low) >= 0.25`.
  - `SL = max(2.0 * ATR14_15m, (Close - Low) + 0.5 * ATR14_15m)` (min `1,0%`, max `8,0%`).
  - `TP = quantize(EMA20_15m)` (syarat `TP - LimitPrice >= 1.2 * slDist`).
- **Order & Exit:** `LIMIT` @ `Close`, `LimitTTL = 1 jam`, `TrailingEnabled = false`, `PartialTPEnabled = false`, `MaxHoldingDuration = 6 jam`. Prioritas: `|Close - EMA20_15m| / ATR14_15m` terbesar, tie-break simbol naik.
- **Sensitivitas TP-Haircut (kewajiban protokol §6):** Karena `SimBroker` mengisi `TAKE_PROFIT` tepat di harga TP tanpa slippage, laporan wajib menyajikan hasil **`FADE15_*` dengan potongan konservatif `5 bps × stress` (`5 bps`, `8,75 bps`, `12,5 bps`) pada setiap exit `TAKE_PROFIT`**.

---

## 4. Kriteria Lolos & Kriteria Gugur (Dievaluasi pada Stress `1,75×`, Modal US\$200)

Sebuah kandidat dianggap **LOLOS (eksperimental untuk forward dry-run)** hanya bila memenuhi **SEMUA** syarat berikut:
1. **Sampel memadai:** total fill gabungan 2024–2026 `>= 250` transaksi.
2. **Expectancy bersih & PF (`1,75×`):** rata-rata net `R/trade > +0,03R` dan `Net PF > 1,05` (untuk `FADE15_*`, wajib tetap lolos **setelah TP-haircut**).
3. **Bertahan di stress berat (`2,5×`):** net `R/trade > 0` pada `2,5×`.
4. **Konsistensi lintas tahun:** net PnL positif di `>= 2` dari 3 irisan kalender **dan** total net PnL tetap positif sesudah membuang irisan terbaik.
5. **Risiko terukur:** MTM Max Drawdown terburuk per irisan `<= 30%`.
6. **Layak US\$200:** rasio penolakan sizing (`MIN_NOTIONAL` / `MIN_QTY` / margin) `<= 15%` dari sinyal yang masuk evaluasi sizing.
7. **Pembanding & Diversifikasi (`E0` beku):** laporkan korelasi return harian vs `E0` (syarat pendamping `< 0,30`), serta uji bootstrap blok 7 hari (`5.000` iterasi, Bonferroni `0,05 / 12`) terhadap nol dan terhadap `E0` (`research_notes/2026-12-13_alpha_tf/evidence/daily.csv`).

Jika satu atau lebih syarat di atas gagal, kandidat dinyatakan **GUGUR** — dilarang mengutak-atik parameter untuk menguji ulang di data 2024–2026 yang sama.
