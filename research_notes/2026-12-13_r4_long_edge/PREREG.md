# PREREG · Riset Putaran 4: Pencarian Edge Long & Kontrol Portofolio Inti (`2022–Nov 2026`), 13 Desember 2026

Dibekukan **sebelum** penulisan kode simulasi dan eksekusi run pertama di atas `f7a8a8b` (`main`). Tidak ada parameter strategi maupun aturan konfigurasi yang boleh diubah setelah hasil keluar.

---

## 1. Tujuan & Pelajaran Putaran 1–3 (`N = 405`)

- **Sisi Short sudah kuat lewat `SLV3`:** `+0,1106R` per trade, `PF 1,303`, `+\$241,15` (`1,75×`), positif `4/5` tahun (`2022–2026`). Menambah Short lain (`RS1H_S`) di akun bersama hanya mengkanibalisasi `SLV3` (`-16% s/d -23%` trade) dan menurunkan Sharpe.
- **Kelemahan portofolio `E0` saat ini ada di sisi Long & sleeve lemah:** `SLV2` hanya menghasilkan `244` entry (`PF 1,252`, `+\$48,16`), sementara `SLV4` (tanpa filter rezim BTC) rugi **`-\$52,00`** (`2022 -\$58,08`, `2025 -\$52,35`) dan `SLV5` impas negatif (`-\$2,88`).
- **Pelajaran Putaran 2 di sisi Long:** Long TF `1h` pada altcoin biasa (`P1H_L`, `EMA1H_L`) hancur (`-0,095R s/d -0,121R`) akibat biaya dan arah tren altcoin yang lemah. Maka Putaran 4 mencari **edge Long struktural (`2h–4h`)** yang fokus pada likuiditas besar/majors, *relative-strength leaders*, breakout terkonfirmasi, atau pullback terstruktur dengan filter `BTC != BEAR`, cap funding kausal, `LIMIT` maker, dan exit asimetris.

---

## 2. Status Data, Model Biaya, & Akuntansi Trial

| Item | Nilai |
|---|---|
| Rentang uji | `2022-01-01 .. 2026-11-30` (`59` bulan, `5` irisan kalender `2022–2026`) |
| Status data | **TERPAKAI (burned)** — seluruh periode `2022–2026` sudah dibuka; setiap pemenang tetap bersifat eksploratif & wajib validasi forward dry-run |
| Modal & compounding | **US\$200** per irisan kalender, compounding di dalam irisan; kurva 59-bulan *stitched* memakai return harian beruntun berbasis US\$200 |
| Engine & friksi | `ReplayEngine` + `SimBroker` (`--honest --universe=pit --deterministic`) pada **`1,0×`**, **`1,75×`**, **`2,5×`** |
| **Anggaran trial (N jujur)** | Baseline **`405`** (Putaran 1–3) + **`6`** konfigurasi baru (`L1–L6`) = **`N = 411`**, sensitivitas **`2N = 822`** |

---

## 3. Spesifikasi Persis 7 Konfigurasi (`backtest.env` SHA-256 `75fea03b...`)

Semua konfigurasi menggunakan `INITIAL_EQUITY=200.0`, `RISK_PER_TRADE_PCT=0.010`, `MAX_SLOTS=6`, `MAX_DIRECTIONAL_SLOTS=5`, `MAX_ENTRIES_PER_CYCLE=3`, `ENTRY_REPEG_MAX_ATTEMPTS=2`, `ENTRY_REPEG_MAX_DRIFT_PCT=0.005`, dan profil `SLV2/3/4 = 1,0×`, `SLV5 = 0,50×` saat aktif. Seluruh sleeve Long baru (`L3–L6`) dievaluasi di `:00` UTC **setelah** `SLV2–SLV3` selesai mengajukan ordernya dalam siklus yang sama, tanpa memblokir kuota base `SLV5`.

1. **`E0_BASE` (Kontrol beku):** `SLV2`, `SLV3`, `SLV4`, `SLV5` ON sesuai `backtest.env`.
2. **`L1_CORE_SLV23` (Kontrol higienis):** `SLV2` ON + `SLV3` ON; **`SLV4` OFF, `SLV5` OFF**.
3. **`L2_E0_SLV4_NB` (Perbaikan minimal `E0`):** `E0` utuh dengan **`SLV4.BlockBTC4hBear = true`**.
4. **`L3_CORE_PLUS_MAJORS_TREND` (`SLV2 + SLV3` + `MAJORS_4H_L`):**
   - Evaluasi pada penutupan `4h` (`:00` UTC kelipatan 4 jam).
   - Universe PIT: **Top 10** simbol USDT-perp berdasarkan volume 24 jam (`6` bar `4h`), **termasuk `BTCUSDT`**, `vol24 >= US\$100M`, `age >= 180` hari.
   - Syarat (`>= 205` bar `4h`): `btcRegimeValid && btcRegime != BTCRegimeBear`, `Close_4h > EMA200_4h`, `EMA50_4h > EMA200_4h`, `Close_4h > max(High[k-20..k-1])`.
   - Funding kausal (`GetFundingRateStrict(sym, simTime-1ms, 10h)`): `!has || fr <= +0,0005`.
   - Order & Proteksi: `LIMIT @ Close_4h`, `TTL = 4h`, `Risk = 0,75%`, `OwnSlots = 2`, `SL = 2,5 × ATR14_4h [1,5%, 8,0%]`, Chandelier `3,5 × ATR14_4h`, `StaleLoss = 48h`, `MaxHold = 336h`, cooldown `8h`, skor `log10(vol24) × max(0,01, ER20_4h)`.
5. **`L4_CORE_PLUS_RS2H_L` (`SLV2 + SLV3` + `RS2H_L`):**
   - Evaluasi pada penutupan `2h`.
   - Universe PIT: **Top 40** altcoin USDT-perp (**non-`BTCUSDT`**), `vol24 >= US\$50M` (`12` bar `2h`), `age >= 180` hari.
   - Watch `4h` (`>= 60` bar `4h`): `btcRegimeValid && btcRegime != BTCRegimeBear`, `EMA20_4h > EMA50_4h`, `Close_4h > EMA20_4h`.
   - Trigger `2h` (`>= 120` bar `2h` alt & `>= 10` bar `2h` BTC): return relatif 12 jam vs BTC `relZ = ((altClose/altClose[k-6] - 1) - (btcClose/btcClose[k-6] - 1)) / (ATR14_2h / altClose) >= +1,5`, `ER20_2h >= 0,25`, `EMA12_2h > EMA36_2h > EMA100_2h`, `Close_2h > EMA12_2h`, `Close_2h > prevClose_2h`.
   - Funding kausal: `!has || fr <= +0,0003`.
   - Order & Proteksi: `LIMIT @ Close_2h`, `TTL = 4h`, `Risk = 0,50%`, `OwnSlots = 2`, `SL = 2,5 × ATR14_2h [1,5%, 8,0%]`, Chandelier `3,0 × ATR14_2h`, `StaleLoss = 24h`, `MaxHold = 144h`, cooldown `8h`, skor `relZ`.
6. **`L5_CORE_PLUS_DONCH4H_L` (`SLV2 + SLV3` + `DONCH4H_L`):**
   - Evaluasi pada penutupan `4h`.
   - Universe PIT: **Top 50** simbol USDT-perp (**termasuk `BTCUSDT`**), `vol24 >= US\$50M` (`6` bar `4h`), `age >= 180` hari.
   - Syarat (`>= 205` bar `4h`): `btcRegimeValid && btcRegime != BTCRegimeBear`, `Close_4h > EMA200_4h`, `EMA20_4h > EMA50_4h`, `ER20_4h >= 0,20`, `RVOL20_4h >= 1,20`, `Close_4h > max(High[k-20..k-1])`.
   - Funding kausal: `!has || fr <= +0,0003`.
   - Order & Proteksi: `LIMIT @ Close_4h`, `TTL = 4h`, `Risk = 0,60%`, `OwnSlots = 2`, `SL = 2,5 × ATR14_4h [1,5%, 8,0%]`, Chandelier `3,0 × ATR14_4h`, `StaleLoss = 36h`, `MaxHold = 168h`, cooldown `8h`, skor `ER20_4h × RVOL20_4h`.
7. **`L6_CORE_PLUS_PB2H_L` (`SLV2 + SLV3` + `PB2H_L`):**
   - Evaluasi pada penutupan `2h`.
   - Universe PIT: **Top 30** simbol USDT-perp (**termasuk `BTCUSDT`**), `vol24 >= US\$100M` (`12` bar `2h`), `age >= 180` hari.
   - Watch `4h` (`>= 205` bar `4h`): `btcRegimeValid && btcRegime != BTCRegimeBear`, `EMA20_4h > EMA50_4h`, `Close_4h > EMA200_4h`, `ER20_4h >= 0,20`.
   - Trigger `2h` (`>= 60` bar `2h`): `EMA20_2h > EMA50_2h`; minimal `1` dari `3` bar `2h` sebelum trigger (`last-3..last-1`) menyentuh `Low <= 1,003 × EMA20_2h` dan ketiganya tidak close `< EMA50_2h`; bar trigger `Close_2h > High[k-1] && Close_2h > EMA20_2h && Close_2h > Open_2h`, `RVOL20_2h >= 1,0`.
   - Funding kausal: `!has || fr <= +0,0003`.
   - Order & Proteksi: `LIMIT @ Close_2h`, `TTL = 4h`, `Risk = 0,60%`, `OwnSlots = 2`, `SL = max(2,0 × ATR14_2h, (Close - minLo3) + 0,5 × ATR14_2h) [1,5%, 8,0%]`, Chandelier `3,0 × ATR14_2h`, `StaleLoss = 24h`, `MaxHold = 168h`, cooldown `8h`, skor `ER20_4h × RVOL20_2h`.

---

## 4. Kriteria Lolos (`1,75×`, 59 Bulan `2022–Nov 2026`)

Semua konfigurasi wajib mengalahkan `E0_BASE`:
1. Net PnL (`1,75×`) `>` `E0_BASE` (`+\$234,43`) dan Sharpe `>` `E0_BASE` (`0,733`), serta Net PnL tetap positif pada `2,5×`.
2. Worst slice MTM MaxDD `<= E0_BASE` (`35,26%`) dan stitched MaxDD `<= E0_BASE` (`37,70%`).
3. Displacement jumlah fill `SLV3` vs `E0_BASE` maksimal `-10%` (`>= -10%`).
4. Khusus **`L3–L6`** (syarat anti-hiasan untuk sleeve Long baru):
   - Sleeve Long baru menghasilkan `>= 100` fill, `AvgR > +0,03R`, `Net PF > 1,08` di `1,75×`, Net PnL positif di `2,5×`, dan penolakan sizing US\$200 (`MIN_NOTIONAL + MIN_QTY`) `<= 20%`.
   - Portofolio gabungannya **mengungguli `L1_CORE_SLV23`** (`Sharpe > L1`, atau `Net PnL > L1` dengan `stitched DD <= L1 + 1,0%`).
5. Dilaporkan `DSR` (`N = 411` & `2N = 822`), uji bootstrap blok 7 hari berpasangan vs `E0_BASE` dan vs `L1_CORE_SLV23` (`5.000` iterasi), korelasi harian, tanda `funding_paid` (`+` = membayar funding, `−` = menerima funding), dan pengingat bahwa live umumnya menghasilkan **sekitar separuh** Sharpe/CAGR backtest.
