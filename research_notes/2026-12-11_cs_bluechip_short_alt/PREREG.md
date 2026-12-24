# PREREG: CS_BC3_NOBTC_S8 (Disciplined Cross-Sectional Market-Neutral: Long Blue-Chips vs Short Weak Alts)

**Tanggal Pra-Registrasi:** 2026-12-11  
**Protokol:** `.agents/skills/research-protocol/SKILL.md`, `.agents/skills/backtest-review/SKILL.md`, `.agents/skills/data-scrub/SKILL.md`  
**Status:** FROZEN BEFORE LOCKED OOS UNLOCK — append-only after run; zero parameter edits allowed once 2020–2021 is opened.

---

## 1. Status Data & Akuntansi Trial

| Rentang | Status | Peran dalam Studi Ini |
|---|---|---|
| `2022-01-01 .. 2026-11-30` (`1,795` hari) | **TERPAKAI (burned)** | Eksplorasi sebelumnya (~50 variasi diuji) + verifikasi parity skrip evaluator beku ini **SAJA**. Warmup `2021-10-01 .. 2021-12-31`. **Bukan** bukti edge out-of-sample. |
| `2020-01-01 .. 2021-09-22` (`631` hari; warmup `2020-01-01 .. 2020-02-14`, evaluasi ketat `2020-02-15 .. 2021-09-22` = **`586` hari bersih tak tersentuh**) | **TERKUNCI (locked)** | **KONFIRMASI ONE-SHOT FINAL SAJA**, hanya boleh dibuka **SATU KALI** setelah izin eksplisit user (`BUKA 2020-2021`). Begitu dijalankan, status rentang ini wajib diubah permanen menjadi **TERPAKAI** di `SKILL.md`. |

- **Anggaran Trial di Data Terkunci `2020–2021`:** **1 Strategi Keputusan Utama (`CS_BC3_NOBTC_S8`)**, `0` grid search, `0` tuning pasca-hasil, `0` iterasi ulang jika gagal.
- **Referensi Pendamping Pra-Registrasi (hanya informasi / pembanding protokol — TIDAK BISA menyelamatkan strategi utama yang gugur):**
  1. `CS_BC4_S8` (varian untuk modal `$1,000+` dengan `BTCUSDT` di kaki Long).
  2. `E0` beku (`backtest.env` via `cmd/backtest` pada `2020-02-15 .. 2021-09-22` di friksi `1.0x` & `1.75x`) untuk pembanding MaxDD setara, uji korelasi harian, dan uji portofolio `50% E0 + 50% CS`.
  3. `DT6_NO_BTC_SL15` (hanya untuk informasi blend 3-mesin).
  4. Kontrol ilmiah: `CTRL_BC3_LONG_ONLY (0.5x)`, `CTRL_SHORT8_ONLY (0.5x)`, `BTC_BUY_HOLD (1.0x)`.
- **Akuntansi Trial Jujur:**
  - Dari eksplorasi di data terbakar `2022–2026`: `N_cs_exploratory = 50` (uji sensitivitas `2 × N = 100`).
  - Di data terkunci `2020–2021`: `N_oos = 1` trial konfirmasi bersih satu kali tembak (plus dilaporkan juga DSR konservatif menggunakan `N = 50` sebagai batas bawah ketat).

---

## 2. Hipotesis & Alasan Ekonomi

1. **Mekanisme Ekonomi:**
   - Di pasar kripto perpetual USDT-M, mayoritas altcoin berkinerja terburuk mengalami tekanan struktural berkelanjutan akibat dilusi tokenomics (unlock tim/VC), migrasi likuiditas keluar, dan matinya narasi. Sebaliknya, aset blue-chip L1 utama (`ETH`, `SOL`, `BNB`, `BTC`) menyerap arus likuiditas institusional dan efek jaringan jangka menengah.
   - Menggabungkan kaki **Long Blue-Chip** dan **Short Weak Alt** secara seimbang (`50%` vs `50%` eksposur gross ter-target volatilitasnya) bertujuan menetralkan arah makro BTC (`beta ≈ 0`), sehingga hasil bergantung pada *spread* kekuatan relatif antara blue-chip dan altcoin lemah, bukan arah naik/turun pasar kripto.
2. **Pihak di Sisi Lain Trade:**
   - Trader ritel *dip-buyer* / *bagholder* yang terus membeli altcoin yang melemah secara struktural dan mengejar rotasi narasi berumur pendek.
3. **Catatan Audit Forensik Sebelumnya (Burned `2022–2026`):**
   - Versi mentah (`Long All-Alt vs Short Weak-Alt`) ternyata sangat bergantung pada lotere funding negatif dari short-squeeze koin meme; tanpa koin squeeze, kaki Long All-Alt justru merugi berat (`-78%` harga). Mengunci kaki Long ke Blue-Chip (`ETH/SOL/BNB`), memasang filter anti-squeeze (`f3 >= -0.0010/hari`, `vol14 <= 0.10/hari`), hard stop-loss `20%`, dan Vol-Target `12%` menghilangkan ilusi funding tersebut pada `2022–2026`.
4. **Peringatan Rezim Adversarial Pra-Registrasi (`2020-02 .. 2021-09`):**
   - Jendela `2020-02-15 .. 2021-09-22` mencakup **Crash COVID Maret 2020**, **DeFi Summer 2020**, **Altseason ekstrem Q4 2020 – Q2 2021** (ketika banyak altcoin terlemah sekalipun melesat ratusan persen terhadap blue-chip), **Crash Mei 2021 (−55%)**, serta pemulihan Q3 2021.
   - Ini adalah **uji stres paling brutal dan paling jujur** yang mungkin ada untuk strategi yang melakukan short pada altcoin.

---

## 3. Aturan Eksak Strategi (100% Deterministik, Zero Look-Ahead)

Semua aturan di bawah dibekukan persis sebelum membuka `2020–2021`:

1. **Universe:**
   - Seluruh kontrak perpetual crypto USDT-M point-in-time (PIT) dari tabel `universe_symbols` di `backtest.db` dengan `is_blocklisted = 0`, mengecualikan himpunan eksak non-alt/stablecoin/index:
     `{"BTCDOMUSDT","DEFIUSDT","PAXGUSDT","USDCUSDT","XAUTUSDT","BUSDUSDT","TUSDUSDT","FDUSDUSDT","USDPUSDT","USDEUSDT","EURUSDT","BLUEBIRDUSDT","FOOTBALLUSDT"}`.
   - Seluruh kontrak yang kini **DELISTED** tetap disertakan secara point-in-time sesuai riwayat hidupnya.
2. **Kausalitas Eksekusi:**
   - Seluruh metrik ranking, volatilitas, volume, dan funding dihitung **HANYA** dari bar harian UTC yang sudah tutup penuh hingga `Close[d-1]`.
   - Rebalance dieksekusi pada harga `Open[d]` (`00:00 UTC` hari `d`).
3. **Jadwal Rebalance:**
   - Setiap `7` hari (`(d_idx - offset) % 7 == 0` untuk `d_idx >= offset`).
   - Keputusan utama menggunakan **`offset = 0`** yang dikunci di muka. Offset `1..6` dilaporkan khusus sebagai diagnostik invarian hari-dalam-minggu (Gate `G3`).
4. **Kaki Long (`CS_BC3_NOBTC_S8`):**
   - Daftar blue-chip tetap: `["ETHUSDT", "SOLUSDT", "BNBUSDT"]` (untuk `CS_BC4_S8`: `["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT"]`).
   - Masukkan setiap simbol dalam daftar yang aktif pada hari `d` (`CNT[d] > 0`, `O[d] > 0`), memiliki `age[d-1] >= 32` hari perdagangan, dan `vol20[d-1] > 0`. (Menangani listing `SOLUSDT` Sep 2020 secara kausal tanpa look-ahead).
   - Bobot dibagi proporsional *inverse-volatility*: `1 / max(0.01, vol20[d-1])`, dinormalisasi ke `g_scale * 0.5`.
5. **Kaki Short (`S8`):**
   - Kandidat: seluruh simbol PIT yang BUKAN bagian dari `{"BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT"}` dan memenuhi **SEMUA** filter kausal di `d-1`:
     - Aktif berdagang pada hari `d` (`CNT[d] > 0`, `O[d] > 0`).
     - Umur listing `age[d-1] >= 32` hari dan `C[d-31] > 0`, `C[d-1] > 0`, `vol20[d-1] > 0`.
     - Likuiditas 7 hari: rata-rata harian quote volume `qv7[d-1] >= $50,000,000`.
     - **Anti-Squeeze Guard:** rata-rata funding harian 3 hari `f3[d-1] >= -0.0010` (`-0.10%/hari`) **DAN** volatilitas realisasi harian 14 hari `vol14[d-1] <= 0.10` (`10%/hari`).
   - **Early-History / Thin-Market Safety Guard (kausal):** Jika kandidat Short yang lolos `< 3` koin **ATAU** kandidat Long Blue-Chip `== 0` pada hari rebalance `d`, maka `target_w = {}` (tutup posisi eksisting di `Open[d]` dan bertahan **100% cash** untuk minggu itu — dilarang memaksa trade di universe tipis atau posisi tidak terlindung).
   - Ranking naik (*ascending*) berdasarkan momentum 30-hari terukur risiko (*risk-adjusted*):
     `score = (C[d-1] / C[d-31] - 1.0) / max(0.01, vol20[d-1])`.
   - Pilih `K = min(8, len(eligible))` koin terbawah, diberi bobot *inverse-volatility* (`1 / max(0.01, vol20[d-1])`), dinormalisasi ke `-g_scale * 0.5`.
6. **Target Volatilitas Portofolio (`VolTarget = 12%`):**
   - Hitung volatilitas realisasi tahunan dari `20` return harian portofolio terakhir yang sudah terjadi (`v_20 = std(hist[-20:]) * sqrt(365)`).
   - `g_scale = min(1.00, max(0.20, 0.12 / v_20))` (default `1.00` selama `20` hari evaluasi pertama atau jika `v_20 <= 0.01`).
7. **Akuntansi Eksekusi Eksak (`Fixed-Qty`):**
   - Antara hari rebalance (`hari 1..6` dalam seminggu), **kuantitas (`qty`) dipertahankan tetap** (*buy-and-hold*, tidak ada rebalancing harian semu).
   - Pada hari rebalance `d`, selesaikan dahulu selisih gap semalam `Close[d-1] -> Open[d]` pada posisi lama, lalu eksekusi order selisih `|new_qty - old_qty|` di harga `Open[d]` beserta biayanya.
8. **Intraday Hard Stop-Loss (`20%`):**
   - Dijangkarkan pada harga `Open[d]` setiap rebalance mingguan:
     - Long SL: `stop_px = entry_px * 0.80`; terpicu jika `O[i] <= stop_px` (fill di `O[i]`, simulasi gap-through) atau `L[i] <= stop_px` (fill di `stop_px`).
     - Short SL: `stop_px = entry_px * 1.20`; terpicu jika `O[i] >= stop_px` (fill di `O[i]`, simulasi gap-through) atau `H[i] >= stop_px` (fill di `stop_px`).
   - Kaki yang kena stop keluar menjadi cash sampai rebalance mingguan berikutnya; pada hari kena stop berlaku akuntansi funding konservatif (hanya funding merugikan yang dibebankan, funding menguntungkan di-nol-kan).
9. **Penalti Delisting:** `-2.0%` dari nilai notional jika koin yang sedang dipegang berhenti berdagang di tengah periode.
10. **Matriks Friksi Asimetris 3 Tingkat:**
    - `1.0x`: rebalance normal `7 bps/sisi` (`14 bps RT`), exit SL `19 bps/sisi` (`4 bps fee + 15 bps SL slip`).
    - `1.75x` (**Tingkat Keputusan Bertahan Hidup**): rebalance normal `12 bps/sisi`, exit SL `32 bps/sisi`.
    - `2.5x` (Stres Ekstrem): rebalance normal `18 bps/sisi`, exit SL `49 bps/sisi`.
11. **Simulasi Diskrit Nyata `$500`:**
    - Pembulatan `qty` dengan `stepSize`, validasi `minQty` dan `minNotional` (minimum `$5.00`) dari tabel `exchange_filters_history` di `backtest.db` (fallback konservatif `step=0.01, min_qty=0.01, min_notional=$5.00` bagi koin historis yang sudah tidak ada di `exchange_filters_history`).

---

## 4. Gerbang Wajib Data Scrub Pra-Eksekusi (`.agents/skills/data-scrub/SKILL.md`)

Sebelum simulasi PnL `2020–2021` boleh dihitung, skrip evaluator **wajib** menjalankan audit data di seluruh berkas `.bin` 15m dan funding pada rentang `2020-01 .. 2021-09` dan mencetak tabel pemeriksaan:
1. Validitas header & checksum CRC32 (`TRMLBAR1` & `TRMLFND1`).
2. Integritas timestamp 15m: meningkat secara monoton, `0` duplikat, dan pelaporan jumlah gap (`> 900.000 ms`).
3. Integritas OHLC: `low <= open, close <= high`, `low <= high`, harga `> 0`, tidak ada `NaN`/`Inf`, dan volume `>= 0`.
4. Deteksi *stale bars* (`volume == 0` dan `O == H == L == C`).
5. Cakupan simbol aktif per kuartal (`2020-Q1 .. 2021-Q3`) yang memenuhi `qv7 >= $50M` dan cakupan file funding (`%` bar/hari ber-funding).

Jika ada kegagalan integritas dengan tingkat keparahan **`BLOCK`** (CRC rusak, duplikat timestamp, pelanggaran OHLC, `NaN`/harga non-positif), simulasi strategi **wajib dihentikan** sebelum menghitung PnL.

---

## 5. Kriteria Lolos & Kriteria Gugur (`G1–G6`, Terkunci Sebelum Run)

### Gerbang Utama `CS_BC3_NOBTC_S8` pada `2020-02-15 .. 2021-09-22`
1. **`G1` (Bertahan Hidup / MaxDD — WAJIB):** Pada friksi realistis `1.75x`, MaxDD `CS_BC3_NOBTC_S8` (`offset=0`, baik Ideal maupun diskrit `$500`) harus **`> -25.0%`** (drawdown lebih dangkal daripada −25%). Jika gagal → **KILLED**.
2. **`G2` (Edge Positif di Data Bersih — WAJIB):** Pada `offset=0`, `1.0x` Sharpe harus **`>= +0.25`** **DAN** `1.75x` Sharpe harus **`>= +0.10`** (net CAGR > `0%` setelah fee & funding). Jika gagal → **KILLED**.
3. **`G3` (Invarian Jadwal 7 Hari — WAJIB):** Rata-rata Sharpe di seluruh `7` offset hari rebalance (`0..6`) pada `1.75x` harus **`>= +0.05`**, dengan minimal **`5/7`** offset memiliki `SR >= 0`. Jika gagal → **KILLED**.
4. **`G4` (Netralitas Beta Sejati vs Kontrol):** Pada `1.75x`, Sharpe `CS_BC3_NOBTC_S8` > Sharpe `CTRL_SHORT8_ONLY (0.5x)` **DAN** `|MaxDD_CS| <= 0.70 * max(|MaxDD_BC3_LONG|, |MaxDD_SHORT8|)`.
5. **`G5` (Diversifikasi Portofolio terhadap `E0`):** Korelasi return harian terhadap `E0` beku (`backtest.env`) pada `2020–2021` harus **`< +0.30`**, DAN `50% E0(1%) + 50% CS_BC3_NOBTC_S8` pada `1.75x` harus menurunkan MaxDD dibanding `E0_ONLY(1%)` *(dievaluasi jika data daily CSV `E0` 2020–2021 turut dijalankan melalui `cmd/backtest`)*.
6. **`G6` (Kelayakan Eksekusi Modal `$500`):** Persentase penolakan order akibat filter Binance pada simulasi diskrit `$500` harus **`< 5.0%`** **DAN** degradasi `SR_ideal - SR_500 <= 0.25`.

### Aturan Vonis Akhir (Anti-Rationalization)
- **`G1`, `G2`, `G3`, `G4`, `G5`, `G6` semua LULUS** → **`PASS OOS CONFIRMATION`** *(layak masuk tahap desain modul rebalance/paper-trading; ekspektasi live tetap dipotong separuh dari backtest).*
- **Salah satu dari `G1`, `G2`, atau `G3` GAGAL** → **`KILLED ON CLEAN OOS (SCRAP)`** *(ide ditolak permanen; **DILARANG KERAS** mengubah parameter/filter/SL lalu menguji ulang di `2020–2021`).*
- **`G1–G3` LULUS, tetapi `G4`, `G5`, atau `G6` GAGAL** → **`CONDITIONAL / NO-GO FOR $500`** *(catat keterbatasan operasional/diversifikasi tanpa tuning ulang di data yang sama).*

---

## 6. Log Hasil Eksekusi (Append-Only — Diisi Setelah Izin User & Run Selesai)

**Tanggal Eksekusi:** 2026-12-11 (sesudah izin eksplisit user; *checksum* `PREREG.md` dan `run_oneshot_prereg.py` diverifikasi identik sebelum pembukaan)  
**SHA-256 Beku:** `PREREG.md = f11b23d9be55f041bad486b37b5c4f0a5ed3efd21b146922378c78748c1dc679`, `run_oneshot_prereg.py = 260f7f57e3a803bfd14adc18217e9d666751baa72b9f5a539c073678a240ebee`  
**Status Data `2020-01-01 .. 2021-09-22` Kini:** **TERPAKAI PERMANEN** (sudah dibuka satu kali; tidak ada lagi jendela historis bersih tersisa)  
**Vonis Resmi:** **`CONDITIONAL / NO-GO FOR $500`** *(Lulus `G1–G5` secara kuat di OOS bersih, namun GAGAL `G6` karena penolakan order filter Binance `$20 minNotional` di modal `$500` mencapai `5.84%` vs batas `< 5.0%`; pada modal `$1,000` dengan `CS_BC4_S8`, penolakan hanya `0.57%`)*

### 6.1 Audit Data Scrub Pra-Eksekusi (`2020-01 .. 2021-09`)

| Pemeriksaan | Hasil | Keparahan | Catatan |
|---|---|---|---|
| Binary Schema & CRC32 | `1.294` kline (`3.615.694` bar), `1.290` funding (`112.950` rec); `err=0` | OK | Bersih |
| Timestamp Monotonicity & Dupes | `non_mono=0`, `dupes=0`, `fund_dupes=0` | OK | Bersih |
| 15m Gap Continuity | `0` gap `> 15m` pada `108` simbol | OK | Tidak ada jeda |
| Bar OHLC & NaN/Inf/NegVol | `ohlc_err=0`, `nan_inf=0`, `nonpos=0`, `negvol=0` | OK | Bersih |
| Stale / Suspicious Bars | `stale=243`, `H=L(nzvol)=63` | WARN | Ditangani replay Open/Close |
| Outliers (`\|15m ret\| > 20%`) | `193` bar | WARN | Pergerakan kripto nyata + hard SL `20%` |
| PIT Universe & Funding | `99` simbol PIT aktif eval (`108` simbol di Go); cakupan funding `99.74%` | OK | Funding settled terpakai |

- **Verdict Data Scrub:** **`ready for backtest`**
- **Median Koin Short Eligible per Kuartal (`qv7 >= $50M`):** `2020-Q1: 5`, `2020-Q2: 2`, `2020-Q3: 6`, `2020-Q4: 8`, `2021-Q1: 39`, `2021-Q2: 65`, `2021-Q3: 60`. Akibat ketatnya pasar perp awal 2020, guard anti-pasar-tipis menahan posisi di **100% cash selama `17` minggu** (`CashWks=17` dari ~`84` minggu).

### 6.2 Hasil Utama `CS_BC3_NOBTC_S8` (`2020-02-15 .. 2021-09-22`, 586 Hari Bersih)

| Konfigurasi & Friksi | SR (Harga) | CAGR (Total) | MaxDD (Rentang) | Vol | Yr+ (`2020 / 2021`) | Attr (`Lpx/Spx/Lf/Sf/Fee`) | SL / CashWks / Rej | DSR (`N=1` / `N=50`) |
|---|---:|---:|---:|---:|---|---|---|---:|
| **`CS_BC3_NOBTC_S8` Ideal (`1.0x`)** | **+1.89** (+1.88) | +44.7% (+81.1%) | **−10.8%** (`2020-11-07→2020-12-06`) | 20.7% | `2/2` (`+22.5% / +47.8%`) | `+101% / −34% / −13% / +13% / −4%` | `165 / 17 / 0.00%` | 99.4% / 54.9% |
| **`CS_BC3_NOBTC_S8` Ideal (`1.75x`)** | **+1.80** (+1.78) | **+42.0%** (+75.5%) | **−10.9%** (`2020-11-07→2020-12-06`) | 20.7% | `2/2` (`+20.8% / +45.4%`) | `+101% / −34% / −13% / +13% / −7%` | `165 / 17 / 0.00%` | 99.1% / 49.9% |
| `CS_BC3_NOBTC_S8` Ideal (`2.5x`) | +1.68 (+1.67) | +38.6% (+68.9%) | −11.2% (`2021-06-10→2021-08-12`) | 20.8% | `2/2` (`+18.7% / +42.4%`) | `+101% / −34% / −13% / +13% / −11%` | `165 / 17 / 0.00%` | 98.6% / 43.8% |
| **`CS_BC3_NOBTC_S8` Diskrit `$500` (`1.0x`)** | +1.91 (+1.93) | +44.8% (+81.1%) | −11.4% (`2021-06-10→2021-07-28`) | 20.5% | `2/2` (`+20.3% / +50.6%`) | `+99% / −32% / −13% / +12% / −4%` | `154 / 17 / 5.84% (37S)` | 99.4% / 56.0% |
| **`CS_BC3_NOBTC_S8` Diskrit `$500` (`1.75x`)** | **+1.87** (+1.89) | **+43.6%** (+78.9%) | **−11.7%** (`2021-06-10→2021-07-28`) | 20.4% | `2/2` (`+20.6% / +48.3%`) | `+100% / −31% / −13% / +12% / −7%` | `153 / 17 / 5.84% (37S)` | 99.3% / 54.1% |
| `CS_BC3_NOBTC_S8` Diskrit `$500` (`2.5x`) | +1.84 (+1.85) | +42.7% (+76.9%) | −11.6% (`2021-06-10→2021-07-28`) | 20.5% | `2/2` (`+18.6% / +49.2%`) | `+99% / −28% / −13% / +12% / −10%` | `151 / 17 / 6.31% (40S)` | 99.2% / 52.1% |

- **Rezim `CS_BC3_NOBTC_S8` Ideal (`1.75x`):** `BULL(n=296): SR +2.00 (+38.2%)` | `SIDE(n=188): SR +2.52 (+27.4%)` | `BEAR(n=102): SR +0.07 (-0.3%)`. `cBTC = -0.15`, `MaxUW = 104d`, `W12m = +35.1%`.
- **Worst 5 Days (`1.75x` Ideal):** `2021-01-11 (−4.01%)`, `2020-02-27 (−3.89%)`, `2021-02-13 (−3.47%)`, `2021-01-10 (−3.44%)`, `2021-09-14 (−3.40%)`.
- **Invarian 7 Hari Rebalance (`offset 0..6`, Ideal):**
  - `1.0x`: `[+1.89, +2.29, +1.74, +1.60, +2.22, +1.70, +1.82]` → rata-rata **`+1.90`** (`min +1.60`, `max +2.29`)
  - `1.75x`: `[+1.80, +2.20, +1.65, +1.50, +2.13, +1.61, +1.74]` → rata-rata **`+1.80`** (`min +1.50`, `max +2.20`, **`7/7` positif**)

### 6.3 Referensi Pendamping, Kontrol Ilmiah, `E0`, & Blend Portofolio (`2020-02-15 .. 2021-09-22`)

| Model / Kontrol | `1.0x` (SR / CAGR / DD) | `1.75x` (SR / CAGR / DD) | Catatan |
|---|---|---|---|
| `CS_BC4_S8` Ideal (incl. BTC) | +1.92 / +44.6% / −10.4% | +1.82 / +41.8% / −10.5% | `2020: +42.2%`, `2021: +23.3%` |
| **`CS_BC4_S8` Diskrit `$1,000`** | **+1.92 / +44.2% / −9.8%** | **+1.84 / +41.8% / −9.9%** | `Rej: 1L+3S/701 (0.57%)`, End `\$1,752.3` |
| `DT6_NO_BTC_SL15` Ideal | +1.54 / +27.0% / −10.6% | +1.49 / +26.1% / −10.7% | `Rej: 0%` |
| `DT6_NO_BTC_SL15` Diskrit `$500` | +1.56 / +27.1% / −10.2% | +1.53 / +26.5% / −10.5% | `Rej: 0.00%`, End `\$729.2` |
| `CTRL_BC3_LONG_ONLY` (`0.5x`) | +2.29 / +198.0% / −34.6% | +2.29 / +197.4% / −34.7% | Kena crash Mar 2020 (−20.1%/hr) & Mei 2021 (−16.6%/hr) |
| `CTRL_SHORT8_ONLY` (`0.5x, SL 20%`) | −0.47 / −24.6% / −63.6% | −0.51 / −26.0% / −64.5% | Hancur selama Altseason 2021 (`−46.6%`) |
| `BTC_BUY_HOLD` (`1.0x`) | +1.52 / +144.5% / −54.0% | — | `2020: +179.5%`, `2021: +50.3%` |
| `E0` (`backtest.env` simbroker `$200`) | +0.41 / +5.0% / −18.71% MTM (`+$16.18`, −3.12R) | +0.24 / +2.5% / −20.82% MTM (`+$8.00`, −9.30R) | `SLV2/3 +26.29R` vs `SLV4/5 -29.41R` @ `1.0x` |
| `E0` daily unweighted-R (`daily.csv` `0.01*R`) | −0.11 / −3.4% / −25.5% | −0.33 / −7.0% / −28.5% | Seri pembanding Gate `G5` |
| **`50% E0 + 50% CS_BC3_NOBTC_S8`** | **+1.36 / +19.3% / −10.1%** | **+1.15 / +15.9% / −10.5%** | `cE0 = +0.019`, Boot `ΔSR +1.50 [+0.35,+2.74]`, `P = 98.7%` |
| **`40% E0 + 30% CS3 + 30% DT6`** | **+1.66 / +19.6% / −6.1%** | **+1.45 / +16.9% / −6.6%** | Boot `ΔSR +1.79 [+0.49,+3.24]`, `P = 98.9%` |

### 6.4 Evaluasi Resmi Gate `G1–G6`

| Gate | Syarat | Hasil Nyata | Status |
|---|---|---|---|
| `G1` (Survival MaxDD@1.75x) | `> -25.0%` (Ideal & `$500`) | Ideal `−10.9%`, `$500` `−11.7%` | **PASS** |
| `G2` (Positive Edge@0) | `1.0x SR >= +0.25`, `1.75x SR >= +0.10` | `1.0x SR +1.89`, `1.75x SR +1.80`, CAGR `+42.0%` | **PASS** |
| `G3` (7-Day Invariance@1.75x) | `Mean SR >= +0.05`, `>= 5/7` non-negatif | `Mean SR +1.80`, `7/7` positif (`min +1.50`) | **PASS** |
| `G4` (Neutrality vs Controls@1.75x) | `CS SR > ShortOnly` & `\|DD\| <= 0.70 * MaxCtrl` | `+1.80 > −0.51`; `10.9% <= 45.2%` | **PASS** |
| `G5` (Diversification vs `E0`) | `cE0 < +0.30` & Blend DD < `E0` DD | `cE0 = +0.019`; `−10.5%` vs `−28.5%` | **PASS** |
| `G6` (Discrete `$500` Feasibility) | `Rej < 5.0%` & `SR_ideal - SR_500 <= 0.25` | **`Rej = 5.84% (37S/634)`**, `dSR = -0.08` | **FAIL** |

- **Penjelasan Kegagalan `G6`:** Meskipun performa diskrit `$500` (`SR +1.87`, `DD −11.7%`) identik dengan versi ideal, koin ber-`minNotional = $20` di `exchange_filters_history` (`LINKUSDT`, `LTCUSDT`, `ETCUSDT`, `BCHUSDT`) tertolak saat alokasi `VolTarget 12%` mengecilkan bobot per posisi short di bawah `$20`. Pada modal `$1,000` (`CS_BC4_S8`), penolakan turun ke **`0.57%`**.

