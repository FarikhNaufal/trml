# Pre-Registration Riset Putaran 7 — Penyelesaian Terarah Temuan Putaran 6 vs `CORE` (`SLV2 + SLV3`)

**Tanggal Pembekuan:** 2026-12-13  
**Commit Referensi:** `main` (`f7a8a8b`, tanpa modifikasi kode produksi)  
**Direktori Riset:** `research_notes/2026-12-13_r7_refined_companions/`  
**Tujuan:** Menguji empat perbaikan terarah atas temuan empiris Putaran 6 (`CS_LS_1D` menghasilkan `+$109,54 / +$79,16` lintas friksi dengan korelasi `+0,060` dan `+$75,26` pendapatan funding tetapi cacat oleh SL `6%`, ketiadaan trailing, & kelaparan slot `SLV3`; `VOL_SQZ_4H` sisi Short positif `4/5` tahun `PF 1,17`; serta `D1_TREND_L` `86,6%` pemicunya tertolak batas SL `8%`), dengan mempertahankan standar kelulusan PREREG yang sama ketatnya bersama `CORE` (`SLV2_CTA4H_L_100M` + `SLV3_TREND2H_S` aktif, `SLV4/5` nonaktif).

---

## 1. Status Data, Protokol Uji, & Akuntansi Trial

| Rentang | Status | Peran dalam Putaran 7 |
|---|---|---|
| `2022-01-01 .. 2026-11-30` (Binance USDT-M Futures PIT) | **TERPAKAI (*burned*)** | Uji eliminasi keras (*strict elimination test*) lintas `5` irisan tahunan (`2022..2026`, reset modal **US\$200** tiap 1 Januari dengan compounding dalam tahun, warmup `100` hari lewat `PrepareDataset`). **Bukan** bukti out-of-sample murni. |
| `2020-01-01 .. 2021-09-22` (Futures PIT) | **TERPAKAI (*burned*)** | Tidak dibuka. |
| `2017-08-01 .. 2019-12-31` (Binance Spot) | **TERKUNCI (`LOCKED`)** | Tidak disentuh tanpa izin eksplisit user. |
| Forward Dry-Run / Live (pasca-Desember 2026) | **Satu-satunya bukti OOS sejati tersisa** | Konfirmasi forward setelah kandidat lolos eliminasi historis. |

- **Anggaran trial (`N jujur`):** `417` (Putaran 1–6) + `4` konfigurasi baru Putaran 7 (`R7A..R7D`) = **`N = 421`**. Uji sensitivitas DSR = **`2N = 842`**.
- **Lingkungan Simulasi:** `--honest --universe=pit --deterministic`, `Compounding=true`, `SLGapFill=true`, `DeductPendingMargin=true`, `InitialEquity=US$200`, pita friksi **`1,0×`**, **`1,75×`**, dan **`2,5×`**.
- **Tanda `fund_paid`:** **`+` = membayar funding**, **`−` = menerima funding** (`net = gross - fees - fund_paid`).
- **Kontrol `CORE` (`SLV2 + SLV3`):** `1.375` fill, `Net 1,0× / 1,75× / 2,5× = +$313,04 / +$257,24 / +$196,28`, `2023 Net = -$50,22`, `Worst DD 1,0× / 1,75× / 2,5× = 29,05% / 31,88% / 35,57%`, `Sharpe 1,75× = 0,865`.

---

## 2. Invarian Bersama Portofolio & Prioritas `CORE`

1. **Prioritas Mutlak `CORE`:** `SLV2` dan `SLV3` selalu dievaluasi dan dikirim ke broker terlebih dahulu sebelum pendamping.
2. **Isolasi Simbol:** Pendamping dilarang masuk simbol yang sedang aktif (posisi terbuka atau pending order) milik `CORE` maupun dirinya sendiri.
3. **Cadangan Slot Diperketat (`CORE Reserve`):** Sebelum setiap entry pendamping (kecuali mode unconstrained), wajib berlaku:
   - `activeSlots <= MaxSlots - 2` (`<= 4` dari `6`), DAN
   - `activeDirectionalSlots(side) <= MaxDirectionalSlots - 2` (`<= 3` dari `5`),
   sehingga `CORE` selalu memiliki minimal `1` slot global DAN minimal `2` slot searah bebas.
4. **Proteksi Native Broker:** Daily breaker (`-3%`), weekly breaker (`-10%`), margin liquidation, `MaxEntriesPerCycle=3`, filter kuantisasi PIT aktual, dan settlement funding tetap identik.
5. **Exit Kausal Tanpa Sentuhan Optimistik (`TPPrice = 0`):** Semua exit sinyal/rezim/ranking/time-stop dijadwalkan pada penutupan bar dan dieksekusi pada **`Open` bar 15m berikutnya** dengan taker slippage jujur + kuantisasi `TickSize` + taker fee, selalu mengutamakan protective `STOP_LOSS` bila open melompati SL.

---

## 3. Spesifikasi Eksak Empat Kandidat Putaran 7 (`N = 4`)

### A. `R7A_CORE_CS_LEADER_1D` (`StrategyID = "CS_LEADER_1D"`, Top-Leader Lintas Sektor Harian Bergate Makro, Maks `1` Slot)
- **Hipotesis Ekonomi:** Di Putaran 6 (`CS_LS_1D`), kaki Long pada pemimpin momentum relatif mencetak `+$7,52 (2023)`, `+$104,95 (2024)`, `+$99,08 (2025)` ditambah pendapatan funding positif dari *short-squeeze*, namun kalah di bear market (`2022 -$49,25`, `2026 -$73,26`) serta ayunan `±20%` akibat ketiadaan trailing SL dan memakan `125` fill `SLV3` karena memegang `2` slot terus-menerus. `CS_LEADER_1D` mengisolasi kaki pemimpin dengan gate makro BTC, stop adaptif berbasis ATR harian, trailing SL harian, serta batas `1` slot.
- **Konstruksi `daily1dCandles`:** Sama seperti R6 (tepat `6` bar `4h` kontigu berakhir `00:00 UTC`, cap `120` hari).
- **Manajemen Harian (berjalan SETIAP hari pada `00:00 UTC` untuk posisi `OpenBarIndex < barIdx`):**
  1. Jika `BTCUSDT` `1d` valid (`>= 50` bar, tutup hari ini) dan `BTC_Close_1d <= EMA50(BTC_1d)` → jadwalkan `"CS_BTC_BEAR_EXIT"`.
  2. Selain itu hitung `atr14_1d`; naikkan trailing SL secara monotonik `candSL = cur1d.Close - 2,5 × atr14_1d` (dibulatkan ke bawah; bila sudah di atas/sama dengan harga masuk, tandai `ProtectionTier = 3` agar hit intraday tercatat `"TRAILING_STOP"`).
- **Rebalance Setiap 3 Hari UTC (`rebalanceDay % 3 == 0`):**
  - **Fase 1 (`00:00 UTC`):** Universe = non-BTC, `age >= 180 hari`, volume quote harian `>= US$30 juta`, `filter.MinNotional <= US$10`, `>= 15` bar harian kontigu, minimal `10` simbol valid. Skor = `Return_14d / max(RealizedVol_14d, 0,01)` menurun. Top-25% = `max(1, N/4)`. Bila posisi Long terbuka bukan lagi bagian Top-25%, jadwalkan `"CS_RANK_EXIT"`. Jika `BTC_Close_1d > EMA50(BTC_1d)`, bekukan daftar kandidat Top-25% (`sym`, `atr14_1d`).
  - **Fase 2 (`00:15 UTC` pada hari yang sama):** Bila `!isDailyBreached` dan belum ada slot `CS_LEADER_1D` aktif, coba kandidat teratas Top-25% hingga 1 terkirim: `MARKET` (`CreatedAt: simClose`), `Risk = 0,50%`, `atr = atr14_1d`, `SLMultiplier = 2,0`, `MinSLDistancePct = 0,04`, `MaxSLDistancePct = 0,12`, `DisableTakeProfit = true`, cooldown `24h`, maks `1` slot.
- **Backstop:** `21 hari` (`"TIME_STOP_21D"`). Nonaktifkan `168h` dan `PartialTP`/`Tier1`/`Tier2`/Chandelier intraday.

### B. `R7B_CORE_CS_LS_1D_V2` (`StrategyID = "CS_LS_1D_V2"`, Pair Lintas Sektor 1L+1S dengan Long Gate & Trailing ATR Harian)
- **Hipotesis Ekonomi:** Menggabungkan seluruh mekanisme `R7A` pada sisi Long sekaligus mempertahankan kaki Short *laggard* terbawah (`PF 1,12, +$20,50` di R6) di semua rezim, tetapi mengganti SL tetap `6%` menjadi `2,0 × ATR14_1d` (`[4%, 12%]`) dan menambah **trailing SL monotonik harian `2,5 × ATR14_1d` di KEDUA arah** agar pemenang tidak mengembalikan profit besar dalam 1 hari.
- **Manajemen Harian (`00:00 UTC` setiap hari):**
  - Posisi Long: bila `BTC_Close_1d <= EMA50(BTC_1d)` → `"CS_BTC_BEAR_EXIT"`; else raise trailing SL `cur1d.Close - 2,5 × atr14_1d`.
  - Posisi Short: lower trailing SL secara monotonik `candSL = cur1d.Close + 2,5 × atr14_1d` (dibulatkan ke atas; bila `<= EntryPrice`, tandai `ProtectionTier = 3`).
- **Rebalance Setiap 3 Hari UTC:**
  - **Fase 1 (`00:00 UTC`):** Universe & ranking identik dengan `R7A`. Long dipertahankan jika masuk Top-25% dan `BTC > EMA50_1d`, else `"CS_RANK_EXIT"`. Short dipertahankan jika masuk Bottom-25%, else `"CS_RANK_EXIT"`. Bekukan Top-25% (hanya jika `BTC > EMA50_1d`) dan Bottom-25% (selalu).
  - **Fase 2 (`00:15 UTC`):** Buka maks `1` Long (jika `BTC > EMA50_1d`) dan maks `1` Short (simbol berbeda), masing-masing `Risk = 0,50%`, `SL = 2,0 × ATR14_1d` (`[4%, 12%]`), `MARKET`, cooldown `24h`, mematuhi `activeSlots <= 4` dan `activeDirSlots <= 3`.
- **Backstop:** `21 hari` (`"TIME_STOP_21D"`). Nonaktifkan `168h` dan `PartialTP`/`Tier1`/`Tier2`/Chandelier intraday.

### C. `R7C_CORE_D1_TREND_V2` (`StrategyID = "D1_TREND_L_V2"`, Daily Slow Trend Long dengan Skala SL Harian, Maks `1` Slot)
- **Hipotesis Ekonomi:** Mengoreksi ketidakcocokan unit Putaran 6 di mana batas SL `8%` (milik timeframe `4h`) memblokir `86,6%` sinyal breakout harian (`2,5 × ATR14_1d > 8%`), supaya efektivitas tren harian lambat pada altcoin likuid (`>= US$50 juta/hari`, `MinNotional <= US$10`) terukur secara adil.
- **Aturan (`00:00 UTC` setelah `CORE`):**
  - Gate BTC: `BTC_Close_1d > EMA50(BTC_1d)`.
  - Universe: PIT Top-20 non-BTC berdasarkan volume quote harian selesai `>= US$50 juta`, `age >= 180 hari`, `filter.MinNotional <= US$10`, cooldown `48h`.
  - Entry: `len(sym1d) >= 51`, `21` bar harian terakhir kontigu, `EMA20_1d > EMA50_1d`, `cur1d.Close > max(High[t-20..t-1])`, `ATR14_1d > 0`. Ranking `(cur1d.Close / EMA50_1d - 1,0)` menurun.
  - Sizing & Slot: `MARKET`, `Risk = 0,75%`, `SL = 2,0 × ATR14_1d`, `MinSLDistancePct = 0,04`, `MaxSLDistancePct = 0,14` (tetap di bawah batas likuidasi 5× `16%`), `DisableTakeProfit = true`, maks **`1` slot**, `activeSlots <= 4` & `activeLongSlots <= 3`.
  - Manajemen Harian (`00:00 UTC`): `cur1d.Close < min(Low[t-10..t-1])` → `"D1_DONCH10_EXIT"`; else `cur1d.Close < EMA50_1d` → `"D1_EMA50_EXIT"`; else raise trailing SL `cur1d.Close - 3,0 × ATR14_1d`. Backstop: `60 hari` (`"TIME_STOP_60D"`).

### D. `R7D_CORE_VOL_SQZ_4H_S` (`StrategyID = "VOL_SQZ_4H_S"`, Short-Only 4h Volatility Squeeze Breakdown, Maks `1` Slot)
- **Hipotesis Ekonomi:** Di Putaran 6, kaki Short breakout pasca-kompresi `VOL_SQZ_4H` menghasilkan `PF 1,17 (+$14,01)` dan positif pada `4/5` tahun termasuk `2023 (+$1,48)`, sedangkan kaki Long rugi `5/5` tahun (`-$33,37`) dan `1.109` pemicu tertolak oleh batas SL ketat `6%` plus `ETH` tertolak `20%`. Versi Short-only dengan batas SL standar `8%` dan filter `MinNotional <= US$10` menguji apakah keluarga squeeze breakdown murni layak menjadi pendamping.
- **Aturan (`4h` close setelah `CORE`):**
  - Universe: PIT Top-50 non-BTC berdasarkan volume 24h bergulir `>= US$30 juta`, `age >= 180 hari`, `filter.MinNotional <= US$10`, cooldown `24h`.
  - Pemicu (`len(sym4h) >= 55`, minimal `25` bar `4h` terakhir kontigu): `4` bar sebelumnya (`k=1..4`) `2,0 × StdDev20(Close) < 1,5 × ATR20`, bar kini `RVOL20_4h >= 1,50`, `cur.Close < min(Low[last-20..last-1])`, DAN `cur.Close < EMA50_4h`. Ranking `RVOL20_4h` menurun.
  - Sizing & Exit: `MARKET`, `Risk = 0,50%`, `SL = 2,0 × ATR14_4h`, `MinSLDistancePct = 0,018`, `MaxSLDistancePct = 0,08`, `DisableTakeProfit = true`, maks **`1` slot**, `activeSlots <= 4` & `activeShortSlots <= 3`. Memakai **native `SimBroker` `StrategyExitProfile`** (`TrailingEnabled: true, ChandelierTrailing: true, TrailingActivateATR: 0.0, TrailingDistanceATR: 2.8, MaxHoldingDuration: 120h`, tanpa PartialTP/Tier1/Tier2).

---

## 4. Kriteria Kelulusan & Gugur (Identik & Dibekukan Sebelum Run Pertama)

Suatu kandidat dinyatakan **`PASS`** hanya jika **SELURUH** syarat berikut terpenuhi pada friksi **`1,75×`** (59 bulan, US\$200/tahun) sekaligus:

1. **Kualitas Mandiri Pendamping:**
   - `PF_comp > 1,05`, `AvgR_comp > +0,03R`
   - `Net_comp > US$0` pada **`1,75×`** DAN **`2,5×`**
   - `Ex-Top5 Net_comp > US$0`
   - Jumlah fill minimal: **`>= 100`** (`CS_LEADER_1D`, `CS_LS_1D_V2`, `D1_TREND_L_V2`) atau **`>= 200`** (`VOL_SQZ_4H_S`)
   - Tingkat penolakan `minQty/minNotional` pendamping **`<= 10%`**
2. **Diversifikasi Sejati:** `corr_all < 0,30` DAN `corr_active < 0,30` terhadap return harian `CORE`.
3. **Tanpa Kanibalisasi Inti (`SLV2 + SLV3`):**
   - Fill gabungan `SLV2 + SLV3` **`>= 1.306`** (`>= 95%` dari `1.375`), DAN
   - Net PnL gabungan `SLV2 + SLV3` **`>= +US$244,38`** (`>= 95%` dari `+US$257,24`).
4. **Superioritas Portofolio atas `CORE`:**
   - `Net Portofolio 1,75× > +US$257,24` dan `Net Portofolio 2,5× > +US$196,28`
   - `Worst Slice DD <= CORE` pada seluruh friksi (`1,0× <= 29,05%`, `1,75× <= 31,88%`, `2,5× <= 35,57%`)
   - `Sharpe 1,75× > 0,865`
   - `2023 Net > -US$50,22`
   - Delta positif pada **`>= 3/5` irisan tahunan** DAN **`Ex-Best-Year Delta > 0`**.
