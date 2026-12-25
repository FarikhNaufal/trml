# PREREG · Uji Lepas Rem Frekuensi Entry (`E1`–`E4` vs `E0_CTRL`)

Tanggal pra-registrasi: **2026-12-25**  
Commit dasar: `5af8189` (`main`, tanpa modifikasi kode produksi `cmd/`, `internal/`, `config/strategy.env`, `.env`, maupun server `farikh`)  
`strategy_config_hash` kontrol (`E0_CTRL`): `5cecae7552e46426564e9b3ac813e7d10e744d7926a2c8ac7e20a058fac5a53d`  
Protokol acuan: [TRML Research Protocol](../../.agents/skills/research-protocol/SKILL.md)

---

## 1. Status Data, Model Biaya, & Akuntansi Trial

- **Rentang & mode data:** Binance USDⓈ-M Perpetual Futures PIT `2022-01-01 .. 2026-11-30` (59 bulan, 1.795 hari kalender, warmup 125 hari pra-slice agar `4h EMA200` dan `BTC 1d EMA50` konvergen penuh):
  1. **Mode Utama — Annual (5 Irisan Reset Tahunan):** `2022`, `2023`, `2024`, `2025`, `2026` (s/d 30 Nov) dengan reset modal **`$200`** di setiap awal tahun dan *compounding* di dalam irisan.
  2. **Mode Audit Ketahanan — Continuous (59 Bulan Penuh):** `2022-01-01 .. 2026-11-30` dari modal awal **`$200`** tanpa reset tahunan, dengan pagar keras Stage 4 termasuk kill-switch `-25%` peak drawdown (`PeakBreakerTripped` dicatat secara eksplisit beserta tanggal trade terakhir bila terpicu).
- **Status data historis:** Seluruh jendela futures **`2020-01 .. 2026-11`** berstatus **TERPAKAI (*BURNED*)**. Eksperimen ini semata-mata berfungsi sebagai **uji eliminatif & diagnostik pelepasan rem** — **BUKAN** bukti *Out-of-Sample* (OOS) sejati. Data Spot `2017–2019` tetap `LOCKED`. Satu-satunya bukti OOS bersih adalah *Forward Dry-Run / Live* `2026–2027+`.
- **Akuntansi trial (`N jujur`):**
  - Patokan terakhir per `2026-12-25` (`research_notes/2026-12-25_cek_klaim_neurobro/RESULTS.md`): **`N jujur = 463`**.
  - Anggaran eksperimen ini: **tepat 4 trial baru** (`E1_SL12`, `E2_REENTRY20`, `E3_SLOTS10_R07`, `E4_COMBO`; `E0_CTRL` adalah kontrol beku) → **`N jujur = 467`**, uji sensitivitas **`2×N = 934`**.
- **Model biaya & eksekusi:** `--honest --universe=pit --deterministic --offline`, modal `$200`, `ACCOUNT_LEVERAGE=5.0`, pita friksi **`1.00×`**, **`1.75×`** (acuan utama ketahanan hidup), dan **`2.50×`**.
- **Ekspektasi realistis live:** Seluruh angka Sharpe/CAGR backtest pada data *burned* wajib dipotong kira-kira **setengah (`~50%`)** sebagai ekspektasi realistis di pasar nyata.

---

## 2. Hipotesis & Alasan Ekonomi

Laporan diagnostik sebelumnya (`reports/Penyebab bot TRML sepi entry.md`) mengidentifikasi tiga "rem buatan" (*downstream bottlenecks*) yang membuang banyak sinyal valid TRML tanpa menambah proteksi berarti:

1. **Rem #1 (`E1` — `MAX_SL_DISTANCE_PCT = 8%`):** Dengan stop `2.8×ATR14` pada 4h, median jarak SL sinyal `SLV2` berada di ~8,3% sehingga >50% sinyal valid `SLV2` (dan 16–28% `SLV3`) ditolak oleh guard 8%. Padahal pada leverage `5×`, batas aman likuidasi kode adalah `16%`. Menaikkan cap ke `12%` tetap menjaga risiko per trade tetap sama (`1% = $2`) karena sizer otomatis mengecilkan notional, sekaligus menurunkan beban fee/slippage dalam satuan R.
2. **Rem #2 (`E2` — Trigger event 1-bar EMA cross):** `EMA12/36` cross hanya sah pada satu candle; bila tertolak/stop-out tipis, bot hanya menonton tren yang berlanjut berminggu-minggu. Mengaktifkan fitur bawaan `REENTRY_EXTREME_BARS=20` mengizinkan masuk ulang **hanya** bila tren aktif mencetak *new 20-bar high/low* (bukti momentum baru) setelah cooldown normal.
3. **Rem #3 (`E3` — Klasterisasi slot & cycle cap):** Lebih dari separuh sinyal `SLV3` datang ≥3 simbol sekaligus pada satu bar. Melonggarkan `MAX_SLOTS=10`, `MAX_DIRECTIONAL_SLOTS=8`, dan `MAX_ENTRIES_PER_CYCLE=5` **disertai penurunan risiko per trade menjadi `0,70%`** (`SLV6` menjadi `0,35%`) memungkinkan partisipasi lebih merata saat sinyal datang bergerombol di bawah plafon keras Stage 4 (`3%` dir heat / `4%` total heat / `4×` notional / `15` order/hari).

Pihak di sisi lain trade tetap sama seperti strategi dasar: trader *counter-trend* / *late leverage* saat tren besar berlanjut (momentum *right-tail CTA*).

---

## 3. Varian Tetap (Aturan Persis, 0 Parameter Tuning)

Seluruh varian mewarisi `config/strategy.env` (`SLV2=true` LIMIT 4h, `SLV3=true` LIMIT 4h, `SLV6=true` MARKET `RiskScale=0.50` `MaxOwnSlots=2` `ReserveCoreSlots=1`, `ACCOUNT_LEVERAGE=5.0`, Stage 4 hard ceilings utuh: `MAX_DIRECTIONAL_HEAT_PCT=0.03`, `MAX_TOTAL_HEAT_PCT=0.04`, `MAX_GROSS_NOTIONAL_EQUITY_MULT=4.0`, `MAX_SINGLE_ORDER_NOTIONAL_MULT=1.5`, `MAX_ORDERS_PER_DAY=15`, `MAX_PEAK_DRAWDOWN_PCT=-0.25`):

| ID Varian | Trial # | Perubahan Eksak vs `E0_CTRL` |
|---|---:|---|
| **`E0_CTRL`** | — *(kontrol)* | Konfigurasi beku `config/strategy.env` (`MAX_SL_DISTANCE_PCT=0.08`, `REENTRY_EXTREME_BARS=0`, `MAX_SLOTS=6`, `MAX_DIRECTIONAL_SLOTS=5`, `MAX_ENTRIES_PER_CYCLE=3`, `RISK_PER_TRADE_PCT=0.010`) |
| **`E1_SL12`** | `464` | `SLV2_MAX_SL_DISTANCE_PCT=0.12`, `SLV3_MAX_SL_DISTANCE_PCT=0.12` |
| **`E2_REENTRY20`** | `465` | `SLV2_REENTRY_EXTREME_BARS=20`, `SLV3_REENTRY_EXTREME_BARS=20` |
| **`E3_SLOTS10_R07`** | `466` | `MAX_SLOTS=10`, `MAX_DIRECTIONAL_SLOTS=8`, `MAX_ENTRIES_PER_CYCLE=5`, `RISK_PER_TRADE_PCT=0.007`, `MAX_EFFECTIVE_RISK_PER_TRADE_PCT=0.007` |
| **`E4_COMBO`** | `467` | **Aturan deterministik terkunci di muka:** gabungkan **hanya** komponen dari `{E1, E2, E3}` yang lolos *gate* kualitas trade tambahan individual pada Annual Pooled `1.75×` (`AddedMeanR >= +0.05R` AND `DeltaSharpe >= -0.05` AND `WorstYearDD <= E0 + 3.0 pp` AND `Net 2.50× > 0`). Bila `< 2` komponen lolos individual, jalankan `E1+E2+E3` semata-mata sebagai diagnostik interaksi (*eksploratif*). |

---

## 4. Kriteria Lolos & Kriteria Gugur (Ditetapkan Sebelum Run Pertama)

Evaluasi utama pada **Annual Pooled `1.75×` (`2022..2026-11`, modal `$200`/tahun)**, dilengkapi audit **Continuous `59 bulan`**:

1. **Kenaikan frekuensi bermakna:**
   - Individual (`E1`/`E2`/`E3`): `Trades/Day >= E0 × 1.20` (naik minimal +20%).
   - Kombinasi (`E4_COMBO`): `Trades/Day >= 1.50 trade/hari`.
   - Total sampel pooled: `>= 250` trade.
2. **Anti-dilusi trade tambahan (`1.75×` Annual Pooled):**
   - `AddedCount` (via diff `TradeKey` terhadap `E0_CTRL`) wajib memiliki **`AddedMeanR >= +0.05R`** dan net USDT positif.
   - Subset fitur langsung wajib diverifikasi terpisah: `sl_distance_pct > 0.08` untuk `E1`, dan `sub_reason` mengandung `REENTRY` untuk `E2`.
3. **Kualitas risiko & imbal hasil terjaga:**
   - Pooled Sharpe `>= E0 - 0.05`.
   - Worst Annual MTM Drawdown `<= E0 + 3.0 pp`.
   - `DD95 Slice-Normalized` `<= E0 + 3.0 pp`.
4. **Ketahanan biaya & stabilitas tahunan:**
   - Net PnL pada **`2.50×` > `$0`**.
   - Positif minimal **`4/5`** tahun kalender.
   - `drop-best-year` Net PnL **`> $0`**.
   - Penolakan `MIN_NOTIONAL` **`<= 3%`** dari order disubmit.
5. **Uji statistik berpasangan:**
   - *Paired Daily Moving-Block Bootstrap* (`blockDays=10`, `5.000` iterasi, seed `42`) dengan koreksi Bonferroni `k = 4` (`p < 0.0125`).
   - Selisih positif yang tidak mencapai `p < 0.0125` **wajib** diberi label **eksploratif**.

**Catatan:** Setelah run pertama dijalankan, file `PREREG.md` ini **tidak boleh diedit** (hanya boleh ditambah catatan adendum bertanggal di bagian paling bawah bila diperlukan).
