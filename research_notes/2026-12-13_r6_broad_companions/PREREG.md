# Pre-Registration Riset Putaran 6 — Pencarian Pendamping Ortogonal untuk `CORE` (`SLV2 + SLV3`)

**Tanggal Pembekuan:** 2026-12-13  
**Commit Referensi:** `main` (`f7a8a8b`, tanpa modifikasi kode produksi)  
**Direktori Riset:** `research_notes/2026-12-13_r6_broad_companions/`  
**Tujuan:** Mencari strategi **pendamping** (*companion*, bukan pengganti) yang beroperasi berdampingan dengan `CORE` terkunci (`SLV2_CTA4H_L_100M` + `SLV3_TREND2H_S` aktif, `SLV4/5` nonaktif), meningkatkan return portofolio setelah biaya pada friksi `1,75×` dan `2,5×`, menekan atau mempertahankan drawdown (terutama di rezim chop `2023`), tidak mengkanibalisasi `SLV2/SLV3`, serta tetap eksekusi-valid pada modal **US\$200**.

---

## 1. Status Data, Protokol Uji, & Akuntansi Trial

| Rentang | Status | Peran dalam Putaran 6 |
|---|---|---|
| `2022-01-01 .. 2026-11-30` (Binance USDT-M Futures PIT) | **TERPAKAI (*burned*)** | Uji eliminasi keras (*strict elimination test*) lintas `5` irisan tahunan (`2022..2026`, reset modal **US\$200** tiap 1 Januari dengan compounding dalam tahun, lookback warmup `100` hari pra-Januari lewat `PrepareDataset`). **Bukan** bukti out-of-sample murni. |
| `2020-01-01 .. 2021-09-22` (Futures PIT) | **TERPAKAI (*burned*)** | Arsip / tidak dibuka di putaran ini. |
| `2017-08-01 .. 2019-12-31` (Binance Spot) | **TERKUNCI (`LOCKED`)** | Tidak disentuh tanpa izin eksplisit user. |
| Forward Dry-Run / Live (pasca-Desember 2026) | **Satu-satunya bukti OOS sejati tersisa** | Konfirmasi forward setelah kandidat lolos eliminasi historis. |

- **Anggaran trial (`N jujur`):** `413` (Putaran 1–5) + `4` konfigurasi baru Putaran 6 (`R6A..R6D`) = **`N = 417`**. Uji sensitivitas DSR = **`2N = 834`**.
- **Lingkungan Simulasi:** `--honest --universe=pit --deterministic`, `Compounding=true`, `SLGapFill=true`, `DeductPendingMargin=true`, `InitialEquity=US$200`, pita friksi **`1,0×`**, **`1,75×`**, dan **`2,5×`** (`maker 2 bps`, `taker 5 bps`, `penetration >= 4 bps`, `vol_through >= 10×`, `dynSlip 0.05*range*mult`, `latency 1.5 bps*mult`).
- **Tanda `fund_paid`:** **`+` = membayar funding**, **`−` = menerima funding** (`net = gross - fees - fund_paid`).
- **Kontrol `CORE` (`SLV2 + SLV3`):** `1.375` fill, `Net 1,0× / 1,75× / 2,5× = +$313,04 / +$257,24 / +$196,28`, `2023 Net = -$50,22`, `Worst DD 1,0× / 1,75× / 2,5× = 29,05% / 31,88% / 35,57%`, `Sharpe 1,75× = 0,865`.

---

## 2. Invarian Bersama Portofolio & Prioritas `CORE`

Semua empat kandidat pendamping wajib mematuhi aturan bersama berikut pada setiap bar:

1. **Prioritas Mutlak `CORE`:** `SLV2` dan `SLV3` selalu dievaluasi dan dikirim ke broker terlebih dahulu sebelum pendamping.
2. **Isolasi Simbol:** Pendamping dilarang masuk simbol yang sedang aktif (open position atau pending order) milik `CORE` maupun dirinya sendiri.
3. **Cadangan Slot `CORE`:** Sebelum setiap entry pendamping (ketika bukan mode unconstrained), wajib berlaku:
   - `activeSlots <= MaxSlots - 2` (dengan `MaxSlots=6`, berarti `activeSlots <= 4`), DAN
   - `activeDirectionalSlots(side) <= MaxDirectionalSlots - 1` (dengan `MaxDirectionalSlots=5`, berarti `<= 4`), sehingga `CORE` selalu memiliki minimal 1 slot global dan 1 slot searah bebas.
4. **Proteksi Native Broker:** Daily drawdown breaker (`-3%`), weekly drawdown breaker (`-10%`), margin liquidation, batas `MaxEntriesPerCycle`, pembulatan `TickSize`/`StepSize`/`MinQty`/`MinNotional` aktual PIT, serta settlement funding 8h/4h/1h tetap berlaku identik.
5. **Exit Kausal Tanpa Sentuhan Optimistik (`TPPrice = 0`):** Keempat pendamping menonaktifkan TP sentuhan bar (`pos.TPPrice = decimal.Zero`). Seluruh sinyal exit (target EMA/Donchian/ranking/time-stop) dijadwalkan pada penutupan bar yang sudah selesai dan dieksekusi pada **`Open` bar 15m berikutnya** dengan taker slippage jujur (`effectiveSlippageRate(c, true)`), kuantisasi `TickSize`, dan taker fee — selalu mendahulukan `STOP_LOSS` jika harga open melompati SL.

---

## 3. Spesifikasi Eksak Empat Arsitektur Pendamping Ortogonal (`N = 4`)

### A. `R6A_CORE_D1_TREND` (`StrategyID = "D1_TREND_L"`, Trend-Following Harian Lambat pada Koin Likuid)
- **Hipotesis Ekonomi:** Tren bull multi-minggu (`2023`, `2024`, `2025`) menghasilkan *right-tail drift* panjang pada aset besar/likuid yang sering memicu whipsaw pada timeframe `2h`/`4h`. Menangkap breakout harian berdurasi minggu–bulan meminimalkan drag biaya transaksi saat bull lambat dan tetap flat saat pasar bear ketika `SLV3` mendominasi.
- **Konstruksi Candle Harian (`daily1dCandles`):** Dibentuk secara kausal pada penutupan `00:00 UTC` dari tepat **6 bar `4h` kontigu** (`00, 04, 08, 12, 16, 20 UTC`) untuk seluruh simbol termasuk `BTCUSDT` (cap `120` bar harian; warmup `100` hari menyediakan ~99 bar harian sebelum 1 Jan).
- **Gate Makro:** `BTCUSDT` punya `>= 50` bar harian dan `BTC_Close_1d > EMA50(BTC_1d)`.
- **Universe (`00:00 UTC` setelah `CORE`):** Top-15 non-BTC USDT perp berdasarkan volume quote harian selesai `>= US$100 juta`, umur listing `>= 180 hari`, `filter.MinNotional <= US$20` (menyingkirkan `BTCUSDT` dengan `MinNotional=$50`), cooldown simbol `48 jam`.
- **Entry:** `len(sym1d) >= 51`, `EMA20_1d > EMA50_1d`, `cur1d.Close > max(High[t-20..t-1])` (breakout Donchian-20 harian ketat sebelum bar kini), `ATR14_1d > 0`. Urutan ranking: `(cur1d.Close / EMA50_1d - 1.0)` menurun (tie-break volume harian menurun, simbol naik).
- **Sizing & Slot:** `MARKET` entry (`CreatedAt: simClose`), `Risk = 0,75%` ekuitas, `SL = 2,5 × ATR14_1d`, `MinSLDistancePct = 0,03`, `MaxSLDistancePct = 0,08`, `DisableTakeProfit = true`, maks **`2`** slot `D1_TREND_L`.
- **Exit (dievaluasi setiap `00:00 UTC` pada posisi terbuka `OpenBarIndex < barIndex`):**
  1. Jika `cur1d.Close < min(Low[t-10..t-1])` → jadwalkan `"D1_DONCH10_EXIT"`.
  2. Else jika `cur1d.Close < EMA50_1d` → jadwalkan `"D1_EMA50_EXIT"`.
  3. Else naikkan SL protektif secara monotonik: `candSL = cur1d.Close - 3,0 × ATR14_1d` (dibulatkan ke bawah ke `TickSize`), update `pos.CurrentSLPrice = candSL` hanya bila `candSL > pos.CurrentSLPrice && candSL < cur1d.Close`.
  4. Backstop time-stop: **`60 hari` (`1440h`, `"TIME_STOP_60D"`)**. Nonaktifkan timeout `168h` dan proteksi intraday (`PartialTP`, `Tier1BE`, `Tier2`, `Chandelier`) untuk `D1_TREND_L`.

### B. `R6B_CORE_CS_LS_1D` (`StrategyID = "CS_LS_1D"`, Cross-Sectional Market-Neutral 1-Long / 1-Short Pair)
- **Hipotesis Ekonomi:** Bahkan ketika indeks bergerak mendatar/chop (`2023`), dispersi relatif antara pemimpin tren yang stabil terhadap volatilitas dan pecundang kronis tetap muncul. Pasangan 2-kaki (`1 Long + 1 Short`) bernominal kecil pada koin `MinNotional <= US$10` menetralkan beta pasar dan menjaga tingkat penolakan sizing modal US\$200 mendekati nol.
- **Frekuensi Rebalance:** Setiap **3 hari UTC** (`rebalanceDay := simClose.UTC().Unix() / 86400`, aktif saat `rebalanceDay % 3 == 0`).
- **Universe:** Simbol non-BTC dengan `age >= 180 hari`, volume quote harian selesai `>= US$30 juta`, `filter.MinNotional <= US$10`, dan `>= 15` bar harian kontigu (`cur1d.OpenTime - sym1d[last-14].OpenTime == 14×24h`). Wajib tersedia `>= 10` simbol valid.
- **Skor Faktor:** `Return_14d / max(RealizedVol_14d, 0,01)`, dengan `Return_14d = Close[t]/Close[t-14] - 1` dan `RealizedVol_14d = sample StdDev dari ln(Close[k]/Close[k-1])` untuk `k = t-13..t`. Diurutkan menurun (tie-break volume harian menurun, simbol naik). Kuartil atas = `max(1, N/4)` pertama; kuartil bawah = `max(1, N/4)` terakhir.
- **Eksekusi Dua Fase Bebas Tabrakan Slot:**
  - **Fase 1 (`00:00 UTC` saat `rebalanceDay % 3 == 0`):** Posisi Long `CS_LS_1D` yang sudah terbuka dipertahankan jika masih masuk Kuartil Atas, selain itu dijadwalkan `"CS_RANK_EXIT"` (dieksekusi pada open `00:00` bar 15m berikutnya sehingga slot & margin bebas sebelum `00:15`). Posisi Short dipertahankan jika masih masuk Kuartil Bawah, selain itu dijadwalkan `"CS_RANK_EXIT"`. Daftar ranking dibekukan untuk `rebalanceDay`.
  - **Fase 2 (`00:15 UTC` pada `rebalanceDay` yang sama):** Setelah exit `00:00` dan kandidat `CORE` tuntas, jika `!isDailyBreached`: bila belum ada Long `CS_LS_1D`, buka kandidat Long teratas yang eligible (bebas posisi/pending, tidak dalam cooldown `24h`, memenuhi cadangan slot); bila belum ada Short `CS_LS_1D`, buka kandidat Short terbawah yang eligible (berbeda simbol dengan Long, bebas posisi/pending, tidak dalam cooldown `24h`, memenuhi cadangan slot).
- **Sizing & Exit:** `MARKET` entry (`CreatedAt: simClose`), `Risk = 0,50%` per kaki, fixed SL **`6,0%`** (`atr = cur15m.Close * 0,06`, `SLMultiplier = 1,0`, `MinSLDistancePct = 0,06`, `MaxSLDistancePct = 0,065`, `DisableTakeProfit = true`), maks `1` Long + `1` Short (`2` slot). SL intraday 6,0% aktif via `SimBroker`; backstop `"TIME_STOP_21D"` (`504h`); nonaktifkan `168h` dan `PartialTP`/`Tier1`/`Tier2`/`Chandelier`.

### C. `R6C_CORE_VOL_SQZ_4H` (`StrategyID = "VOL_SQZ_4H"`, Breakout Kompresi–Ekspansi Volatilitas `4h`, Long + Short)
- **Hipotesis Ekonomi:** Volatilitas berkelompok (*volatility clustering*) bergantian antara fase kompresi sempit dan ekspansi terarah. Masuk pada bar ekspansi pertama dengan konfirmasi lonjakan volume setelah kompresi `>= 16 jam` (BB di dalam Keltner) berpotensi menangkap awal pergerakan tren sebelum crossover `EMA12/36` dengan stop yang tetap ketat.
- **Universe (`4h` close setelah `CORE`):** Top-40 non-BTC berdasarkan volume 24h bergulir (`contiguous15m96Vol >= US$50 juta`), `age >= 180 hari`, cooldown `24h`, bebas posisi/pending.
- **Pemicu (`len(sym4h) >= 55`, minimal 25 bar `4h` terakhir kontigu):**
  - Kompresi pada **keempat bar sebelumnya** (`k = 1..4`, `idx = last - k`): `2,0 × StdDev20(Close[idx-19..idx]) < 1,5 × ATR20(sym4h[:idx+1])`.
  - Ekspansi pada bar tertutup `last`: `RVOL20_4h >= 1,50`.
  - **Long:** `cur.Close > max(High[last-20..last-1])` DAN `btcRegimeValid && btcRegime != BTCRegimeBear`.
  - **Short:** `cur.Close < min(Low[last-20..last-1])` DAN `cur.Close < EMA50_4h`.
  - Urutan ranking: `RVOL20_4h` menurun (tie-break volume 24h menurun, simbol naik).
- **Sizing & Exit:** `MARKET` entry (`CreatedAt: simClose`), `Risk = 0,50%`, `SL = 2,0 × ATR14_4h`, `MinSLDistancePct = 0,018`, `MaxSLDistancePct = 0,06`, `DisableTakeProfit = true`, maks **`1`** slot. Menggunakan **native `SimBroker` `StrategyExitProfile`**: `HasOverride: true, PartialTPEnabled: false, Tier1BEEnabled: false, Tier2ProfitLockEnabled: false, TrailingEnabled: true, ChandelierTrailing: true, TrailingActivateATR: 0.0, TrailingDistanceATR: 2.8, MaxHoldingDuration: 120h, StaleLossExitDuration: 0`.

### D. `R6D_CORE_PARA_FADE_S` (`StrategyID = "PARA_FADE_4H_S"`, Short Kelelahan Parabolik Ekstrem `4h`)
- **Hipotesis Ekonomi:** Putaran 4–5 membuktikan sisi Long momentum altcoin sangat negatif (`RS2H_L −US$107,45` gross di semua tahun) sementara sisi Short deviasi tinggi di R5 positif (`VWAP Short PF 1,065`). Menyortir **hanya** lonjakan parabolik ekstrem yang sudah menunjukkan bar penolakan merah dengan stop struktural tepat di atas puncak blow-off menghindari terjebak di tengah squeeze vertikal.
- **Universe (`4h` close setelah `CORE`):** Top-60 non-BTC berdasarkan volume 24h bergulir (`>= US$30 juta`), `age >= 180 hari`, cooldown `24h`, bebas posisi/pending.
- **Pemicu (`len(sym4h) >= 40`, minimal 10 bar `4h` terakhir kontigu):**
  - `ema20_4h` dan `atr14_4h` valid & positif.
  - `cur.Close >= 1,10 × ema20_4h` (`>= +10%` di atas EMA20 `4h`) DAN `cur.Close / sym4h[last-6].Close - 1,0 >= 0,12` (`>= +12%` dalam 24h).
  - Konfirmasi bar penolakan merah: `cur.Close < cur.Open`.
  - Stop struktural di atas puncak blow-off: `peakHigh = max(cur.High, sym4h[last-1].High)`, `rawSL = peakHigh + 0,5 × atr14_4h`, `slDist = rawSL - cur.Close`. Tolak bila `slDist <= 0` atau `slDist / cur.Close > 0,08`.
  - Urutan ranking: `(cur.Close / ema20_4h - 1,0)` menurun (tie-break volume 24h menurun, simbol naik).
- **Sizing & Exit:** `MARKET` entry (`CreatedAt: simClose`), `Risk = 0,50%`, `atr = slDist`, `SLMultiplier = 1,0`, `MinSLDistancePct = 0,025`, `MaxSLDistancePct = 0,08`, `DisableTakeProfit = true`, target reversion dibekukan ke `pos.TargetPrice = ema20_4h` (`pos.TPPrice = 0`), maks **`1`** slot.
- **Exit Kausal:** SL intraday native; bila akhir bar 15m `c.Close <= pos.TargetPrice`, jadwalkan `"PARA_EMA20_EXIT"` untuk open bar 15m berikutnya; time-stop `"TIME_STOP_72H"` (`72h`); nonaktifkan `168h` dan `PartialTP`/`Tier1`/`Tier2`/`Chandelier`.

---

## 4. Kriteria Kelulusan & Gugur (Dibekukan Sebelum Run Pertama)

Suatu kandidat dinyatakan **`PASS`** hanya jika **SELURUH** syarat berikut terpenuhi pada friksi **`1,75×`** (59 bulan, US\$200/tahun) sekaligus:

1. **Kualitas Mandiri Pendamping:**
   - `PF_comp > 1,05`, `AvgR_comp > +0,03R`
   - `Net_comp > US$0` pada **`1,75×`** DAN **`2,5×`**
   - `Ex-Top5 Net_comp > US$0` (tidak bergantung pada 5 trade outlier)
   - Jumlah fill minimal: **`>= 100`** (`D1_TREND_L`, `CS_LS_1D`) atau **`>= 200`** (`VOL_SQZ_4H`, `PARA_FADE_4H_S`)
   - Tingkat penolakan `minQty/minNotional` pendamping **`<= 10%`**
2. **Diversifikasi Sejati (`corr < 0,30`):**
   - Korelasi return harian MTM pendamping vs `CORE` **`< 0,30`** baik pada seluruh hari (`corr_all`) maupun hari aktif (`corr_active`).
3. **Tanpa Kanibalisasi Inti (`SLV2 + SLV3`):**
   - Fill gabungan `SLV2 + SLV3` minimal `95%` dari `CORE` (`>= 1.306` dari `1.375`), DAN
   - Net PnL gabungan `SLV2 + SLV3` minimal `95%` dari `CORE` (`>= +US$244,38` dari `+US$257,24`).
4. **Superioritas Portofolio atas `CORE`:**
   - `Net Portofolio 1,75× > +US$257,24` dan `Net Portofolio 2,5× > +US$196,28`
   - `Worst Slice DD 1,75× <= 31,88%` (dan tidak lebih buruk dari `CORE` di `1,0×` maupun `2,5×`)
   - `Sharpe 1,75× > 0,865`
   - Perbaikan tahun chop: **`2023 Net > -US$50,22`**
   - Konsistensi tahunan: delta portofolio positif pada **`>= 3/5` irisan tahunan** DAN **`Ex-Best-Year Delta > 0`**

Kandidat yang gagal di satu atau lebih syarat di atas otomatis dinyatakan **`FAIL`**; dilarang melakukan tuning parameter pasca-hasil pada data `2022–2026` di dalam putaran ini.
