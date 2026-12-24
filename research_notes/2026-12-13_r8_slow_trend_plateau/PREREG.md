# Pre-Registration Riset Putaran 8 — Uji Dataran (*Plateau*) & Perluasan Tren Lambat (`8h` / `1d`) vs `CORE` (`SLV2 + SLV3`)

**Tanggal Pembekuan:** 2026-12-13  
**Commit Referensi:** `main` (`f7a8a8b`, tanpa modifikasi kode produksi)  
**Direktori Riset:** `research_notes/2026-12-13_r8_slow_trend_plateau/`  
**Tujuan:** Menguji apakah temuan terkuat Putaran 7 (`D1_TREND_L_V2`: `PF 1,763`, `+0,5260R`, untung `4/5` tahun, `+$21,10` di `2023`, korelasi `−0,078`, fee total `$0,71`) dapat dibuka sampelnya (`>= 100` fill) sekaligus menurunkan drawdown chop `2023` (`<= 31,88%`) melalui empat rancangan tren lambat (`8h` dan `1d`) yang ketat dan bebas seleksi pasca-hasil, diuji bersama `CORE` (`SLV2 + SLV3` aktif, `SLV4/5` nonaktif).

---

## 1. Status Data, Protokol Uji, & Akuntansi Trial

| Rentang | Status | Peran dalam Putaran 8 |
|---|---|---|
| `2022-01-01 .. 2026-11-30` (Binance USDT-M Futures PIT) | **TERPAKAI (*burned*)** | Uji eliminasi keras (*strict elimination test*) lintas `5` irisan tahunan (`2022..2026`, modal **US\$200**/tahun compounding, warmup `100` hari). **Bukan** OOS murni. |
| `2020-01-01 .. 2021-09-22` (Futures PIT) | **TERPAKAI (*burned*)** | Tidak dibuka. |
| `2017-08-01 .. 2019-12-31` (Binance Spot) | **TERKUNCI (`LOCKED`)** | Tidak disentuh tanpa izin eksplisit user. |
| Forward Dry-Run / Live (pasca-Desember 2026) | **Satu-satunya bukti OOS sejati tersisa** | Konfirmasi forward setelah kandidat lolos eliminasi historis. |

- **Anggaran trial (`N jujur`):** `421` (Putaran 1–7) + `4` konfigurasi baru Putaran 8 (`R8A..R8D`) = **`N = 425`**. Uji sensitivitas DSR = **`2N = 850`**.
- **Lingkungan Simulasi:** `--honest --universe=pit --deterministic`, `Compounding=true`, `SLGapFill=true`, `DeductPendingMargin=true`, `InitialEquity=US$200`, pita friksi **`1,0×`**, **`1,75×`**, dan **`2,5×`**.
- **Ketahanan Modal US\$200:** Pada `Risk = 0,50%` dan `MaxSLDistancePct <= 12,0%`, bahkan saat drawdown `−30%` (ekuitas `US$140`), nilai posisi minimum berbasis risiko adalah `0,70 / 0,122 ≈ US$5,74 > US$5,00` (`MinNotional <= US$10`).
- **Tanda `fund_paid`:** **`+` = membayar funding**, **`−` = menerima funding**.
- **Kontrol `CORE` (`SLV2 + SLV3`):** `1.375` fill, `Net 1,0× / 1,75× / 2,5× = +$313,04 / +$257,24 / +$196,28`, `2023 Net = -$50,22`, `Worst DD 1,0× / 1,75× / 2,5× = 29,05% / 31,88% / 35,57%`, `Sharpe 1,75× = 0,865`.

---

## 2. Invarian Bersama Portofolio & Prioritas `CORE`

1. **Prioritas Mutlak `CORE`:** `SLV2` dan `SLV3` selalu dievaluasi dan dikirim ke broker terlebih dahulu sebelum pendamping.
2. **Isolasi Simbol:** Pendamping dilarang masuk simbol yang sedang aktif (posisi terbuka atau pending order) milik `CORE` maupun dirinya sendiri.
3. **Cadangan Slot Diperketat (`CORE Reserve`):** Sebelum setiap entry pendamping (kecuali unconstrained): `activeSlots <= MaxSlots - 2` (`<= 4`) DAN `activeDirectionalSlots(side) <= MaxDirectionalSlots - 2` (`<= 3`).
4. **Proteksi Native & Exit Kausal Tanpa Sentuhan Optimistik (`TPPrice = 0`):** Semua exit sinyal/time-stop dijadwalkan pada penutupan bar dan dieksekusi pada **`Open` bar 15m berikutnya** dengan taker slippage jujur (`effectiveSlippageRate(c, true)`), kuantisasi `TickSize`, dan taker fee, mendahulukan protective `STOP_LOSS`.

---

## 3. Spesifikasi Eksak Empat Kandidat Putaran 8 (`N = 4`)

### A. `R8A_CORE_D1_TREND_L_ER` (`StrategyID = "D1_TREND_L_ER"`, Daily Slow Trend Long + `ER20_1d >= 0,25`, Maks `2` Slot)
- **Hipotesis Ekonomi:** Mengatasi tiga kendala R7C: menambahkan filter efisiensi harian `ER20_1d >= 0,25` (konsisten dengan `SLV2/3`) untuk menyaring breakout palsu Feb–Agu 2023, memakai `SL = 1,5 × ATR14_1d` (`[3,5%, 12,0%]`) pada `Risk = 0,50%` agar sinyal ber-ATR hingga `8%/hari` lolos sizing sekaligus menekan drawdown per trade, serta memperluas ke Top-40 (`>= US$25 juta`, `MinNotional <= US$10`) dengan maks `2` slot.
- **Aturan (`00:00 UTC` setelah `CORE`):**
  - Gate BTC: `BTC_Close_1d > EMA50(BTC_1d)`.
  - Universe: PIT Top-40 non-BTC berdasarkan volume quote harian selesai `>= US$25 juta`, `age >= 180 hari`, `filter.MinNotional <= US$10`, cooldown `48h`.
  - Entry: `len(sym1d) >= 51`, `21` bar harian terakhir kontigu, `EMA20_1d > EMA50_1d`, `ER20_1d >= 0,25`, `cur1d.Close > max(High[t-20..t-1])`, `ATR14_1d > 0`. Ranking `(cur1d.Close / EMA50_1d - 1,0)` menurun.
  - Sizing & Slot: `MARKET` (`CreatedAt: simClose`), `Risk = 0,50%`, `SL = 1,5 × ATR14_1d`, `MinSLDistancePct = 0,035`, `MaxSLDistancePct = 0,12`, `DisableTakeProfit = true`, maks **`2`** slot.
  - Manajemen Harian (`00:00 UTC` setiap hari untuk posisi `OpenBarIndex < barIdx`): `cur1d.Close < min(Low[t-10..t-1])` → `"D1_DONCH10_EXIT"`; else `cur1d.Close < EMA50_1d` → `"D1_EMA50_EXIT"`; else naikkan trailing SL `cur1d.Close - 3,0 × ATR14_1d` (`ProtectionTier = 3` bila sudah `>= EntryPrice`). Backstop: `60 hari` (`"TIME_STOP_60D"`).

### B. `R8B_CORE_D1_TREND_LS` (`StrategyID = "D1_TREND_LS"`, Regime-Switched All-Weather Daily Slow Trend Long + Short, Maks `2` Slot)
- **Hipotesis Ekonomi:** Menggunakan mesin CTA harian yang persis sama dengan `R8A`, memperluasnya secara simetris ke sisi Short saat rezim makro BTC bear (`BTC_Close_1d < EMA50(BTC_1d)`) agar pendamping aktif produktif baik di pasar naik/sideways maupun bear serta menggandakan sampel.
- **Aturan (`00:00 UTC` setelah `CORE`):**
  - Universe: sama dengan `R8A` (Top-40 non-BTC, volume harian `>= US$25 juta`, `age >= 180 hari`, `MinNotional <= US$10`, cooldown `48h`).
  - Entry (`len(sym1d) >= 51`, `21` bar terakhir kontigu, `ER20_1d >= 0,25`, `ATR14_1d > 0`):
    - Jika `BTC_Close_1d > EMA50(BTC_1d)`: Long bila `EMA20_1d > EMA50_1d && cur1d.Close > max(High[t-20..t-1])`, skor `cur1d.Close / EMA50_1d - 1,0`.
    - Else jika `BTC_Close_1d < EMA50(BTC_1d)`: Short bila `EMA20_1d < EMA50_1d && cur1d.Close < min(Low[t-20..t-1])`, skor `1,0 - cur1d.Close / EMA50_1d`.
  - Sizing & Slot: `MARKET`, `Risk = 0,50%`, `SL = 1,5 × ATR14_1d` (`[3,5%, 12,0%]`), maks `2` slot, `activeSlots <= 4`, `activeDirSlots <= 3`.
  - Manajemen Harian (`00:00 UTC` setiap hari):
    - Long: `Close < min(Low[t-10..t-1])` → `"D1_DONCH10_EXIT"`; else `Close < EMA50_1d` → `"D1_EMA50_EXIT"`; else raise trailing SL `Close - 3,0 × ATR14_1d`.
    - Short: `Close > max(High[t-10..t-1])` → `"D1_DONCH10_EXIT"`; else `Close > EMA50_1d` → `"D1_EMA50_EXIT"`; else lower trailing SL `Close + 3,0 × ATR14_1d`.
  - Backstop: `60 hari` (`"TIME_STOP_60D"`).

### C. `R8C_CORE_H8_TREND_L` (`StrategyID = "H8_TREND_L"`, Multi-Day Trend Long Timeframe `8h` — Uji Dataran, Maks `2` Slot)
- **Hipotesis Ekonomi:** Menguji apakah alpha tren lambat membentuk dataran multi-timeframe lintas `8h`–`1d` (selaras siklus funding 8h `00, 08, 16 UTC`) sekaligus menggandakan jumlah sampel (`>= 200` fill) dengan stop ATR `8h` yang lebih rapat (`<= 10%`).
- **Konstruksi `h8Candles`:** Diagregasi ketat dari **2 bar `4h` kontigu** pada penutupan `00:00, 08:00, 16:00 UTC` (`cap = 200`).
- **Aturan (`00, 08, 16 UTC` setelah `CORE`):**
  - Gate BTC: `BTC_Close_1d > EMA50(BTC_1d)` memakai bar harian `BTCUSDT` terakhir yang sudah selesai secara kausal (`simClose.UTC().Truncate(24h).Add(-24h)`).
  - Universe: PIT Top-40 non-BTC berdasarkan volume 24h bergulir `>= US$25 juta`, `age >= 180 hari`, `MinNotional <= US$10`, cooldown `24h`.
  - Entry: `len(sym8h) >= 51`, `21` bar `8h` terakhir kontigu, `EMA20_8h > EMA50_8h`, `ER20_8h >= 0,25`, `cur8h.Close > max(High[t-20..t-1])`, `ATR14_8h > 0`. Ranking `(cur8h.Close / EMA50_8h - 1,0)` menurun.
  - Sizing & Slot: `MARKET`, `Risk = 0,50%`, `SL = 2,0 × ATR14_8h`, `MinSLDistancePct = 0,025`, `MaxSLDistancePct = 0,10`, maks `2` slot.
  - Manajemen `8h` (`00, 08, 16 UTC` untuk `OpenBarIndex < barIdx`): `cur8h.Close < min(Low[t-10..t-1])` → `"H8_DONCH10_EXIT"`; else `cur8h.Close < EMA50_8h` → `"H8_EMA50_EXIT"`; else raise trailing SL `cur8h.Close - 3,0 × ATR14_8h`. Backstop: `21 hari` (`"TIME_STOP_21D"`).

### D. `R8D_CORE_D1_FUND_TREND_L` (`StrategyID = "D1_FUND_TREND_L"`, Daily Trend + Pendapatan Funding Negatif Long, Maks `1` Slot)
- **Hipotesis Ekonomi:** Menggabungkan pendapatan funding negatif Putaran 6 (*short-squeeze tailwind*) dengan persistensi tren harian Putaran 7, tanpa whipsaw 4h (`SLV4`) maupun syarat histori 91 hari (`C2`).
- **Aturan (`00:00 UTC` setelah `CORE`):**
  - Universe: PIT Top-60 non-BTC berdasarkan volume quote harian selesai `>= US$25 juta`, `age >= 180 hari`, `MinNotional <= US$10`, cooldown `48h`.
  - Entry (`len(sym1d) >= 51`, `15` bar harian terakhir kontigu): `cur1d.Close > EMA50_1d`, `ER14_1d >= 0,20`, `cur1d.Close > max(High[t-10..t-1])`, `ATR14_1d > 0`, DAN settled funding terbaru `frFresh && fr <= 0,0` lewat `GetFundingRateStrictWithInterval(sym, simTime, 10h)`. Ranking `-fr` menurun (funding paling negatif teratas).
  - Sizing & Slot: `MARKET`, `Risk = 0,50%`, `SL = 1,5 × ATR14_1d` (`[3,5%, 12,0%]`), maks `1` slot.
  - Manajemen Harian (`00:00 UTC`): `cur1d.Close < min(Low[t-10..t-1])` → `"D1_DONCH10_EXIT"`; else `cur1d.Close < EMA50_1d` → `"D1_EMA50_EXIT"`; else raise trailing SL `cur1d.Close - 3,0 × ATR14_1d`. Backstop: `45 hari` (`"TIME_STOP_45D"`).

---

## 4. Kriteria Kelulusan & Gugur (Identik & Dibekukan Sebelum Run Pertama)

Suatu kandidat dinyatakan **`PASS`** hanya jika **SELURUH** syarat berikut terpenuhi pada friksi **`1,75×`** (59 bulan, US\$200/tahun) sekaligus:
1. `PF_comp > 1,05`, `AvgR_comp > +0,03R`, `Net_comp > US$0` di `1,75×` dan `2,5×`, `Ex-Top5 Net_comp > US$0`, minimal **`100` fill** (`1d`) atau **`200` fill** (`8h`), penolakan `minQty/minNotional <= 10%`.
2. Korelasi harian `corr_all < 0,30` DAN `corr_active < 0,30` terhadap `CORE`.
3. Tanpa kanibalisasi: `SLV2+SLV3` fills `>= 1.306` (`>= 95%`) DAN Net `SLV2+SLV3 >= +US$244,38` (`>= 95%`).
4. Superioritas portofolio atas `CORE`: `Net 1,75× > +$257,24`, `Net 2,5× > +$196,28`, `Worst DD <= CORE` di `1,0× / 1,75× / 2,5×`, `Sharpe 1,75× > 0,865`, `2023 Net > -$50,22`, delta positif `>= 3/5` irisan tahunan, DAN `Ex-Best-Year Delta > 0`.
