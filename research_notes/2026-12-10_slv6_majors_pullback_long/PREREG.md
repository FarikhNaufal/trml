# PREREG: SLV6_PULLBACK4H_L (Majors 4h Uptrend Pullback LONG)

**Tanggal Pra-Registrasi:** 2026-12-10  
**Protokol:** `.agents/skills/research-protocol/SKILL.md` + `.agents/skills/backtest-review/SKILL.md`  
**Status:** FROZEN BEFORE FIRST RUN (tidak boleh diedit setelah run pertama dimulai; hasil dan vonis hanya ditambahkan di bagian bawah)

---

## 1. Status Data & Akuntansi Trial

| Rentang | Status | Peran dalam Studi Ini |
|---|---|---|
| `2022-01-01 .. 2026-11-30` | **TERPAKAI (burned)** | Uji falsifikasi Stage A & Stage B (`--honest --universe=pit`, 6 fold: `2022, 2023, 2024, 2025, 2026-H1, 2026-H2`). **Bukan** bukti edge out-of-sample. |
| `2020-01-01 .. 2021-09-22` | **TERKUNCI (locked)** | **DILARANG DIBUKA / DISENTUH** pada eksperimen ini. Hanya boleh dibuka satu kali di masa depan dengan izin eksplisit user jika seluruh gate Stage A & Stage B lolos. |

- **Base Honest Trial Count (`N_honest`):** `300` (per audit independen 2026-12-10).
- **Anggaran Studi Ini:** Maksimum `7` trial unik (`<= 8` batas protokol).
  - Run CLI wajib menyertakan `--dsr-trials=306` dan laporan wajib menyajikan uji sensitivitas DSR pada `N = 306` dan `2 × N = 612`.
  - Dilarang memakai `--no-save` pada run evaluasi utama agar seluruh trial tercatat di `experiment_ledger`.

---

## 2. Hipotesis & Alasan Ekonomi

1. **Masalah Portofolio Saat Ini (dari forensik 59 bulan E0):**
   - E0 sudah menghasilkan **+120,6R (71,7% dari seluruh profit 5 tahun)** di pasar sideways bervolatilitas rendah (`<35%`), sehingga mencari "Sideways Hunter" mean-reversion justru gagal 0/5–2/5 tahun karena biaya taker (~14 bps RT) mengalahkan gross reversal (~1–1,5 bps).
   - Sebaliknya, **4 dari 5 drawdown terdalam E0** (termasuk episode terberat `2023-01 -> 2024-04`: DD `-28,6%` di `1.0x` / `-37,8%` di `1.75x`, saat BTC naik `+211%`) terjadi pada reli bull kuat karena:
     - `SLV3` (2h Short) mendominasi ~69% varians portofolio dan tetap aktif di bull rally.
     - `SLV2` (4h EMA12/36 cross Long) hanya memiliki satu kesempatan entry saat cross; jika tertolak cap SL 8% atau whipsaw awal, `SLV2` tertinggal sepanjang sisa tren bull.
     - `SLV4` menuntut funding negatif, yang justru langka atau menjadi seleksi terbalik ke koin bermasalah saat bull.
2. **Hipotesis `SLV6_PULLBACK4H_L`:**
   - Pada koin paling likuid (`MinVolume24hUSDT >= $150M`) yang sudah berada dalam tren naik 4h mapan (`Close > EMA200`, `EMA20 > EMA50`) saat kondisi makro mendukung (`BTC 4h Close > BTC 4h EMA200`), pullback singkat ke `EMA20` diikuti pantulan penutupan bullish menandai lanjutan tren.
   - **Pihak yang merugi di sisi lain trade:** trader jangka pendek yang melakukan *profit-taking* prematur dan counter-trend shorter yang mencoba mem-fade reli sebelum struktur tren 4h patah.
   - **Pre-screen yang sudah dilakukan sebelumnya:** pada scan fisika pasar nol-tuning (738 simbol PIT, tanpa Chandelier/funding), `M7_MAJ_PULLBK_L` mencatat `n=1.743`, `+0,047R`, positif `4/5` tahun, `+0,191R` di 7 kuartal lemah E0, `+0,120R` di hari `E0 < 0`, korelasi harian `-0,04` terhadap E0. **Namun scan itu belum memodelkan biaya funding LONG, Chandelier trailing, konflik one-way/slot, dan friksi `1.75x`.**

---

## 3. Aturan Eksak Strategi `SLV6_PULLBACK4H_L` (Zero Look-Ahead)

Semua evaluasi hanya memakai **candle 4h yang sudah tutup penuh** (`ResampleCompleted4HourlyStrict`, 16 bar 15m lengkap). Entry `MARKET` diisi pada **harga open bar 15m berikutnya** ditambah slippage.

1. **Pre-Guards:** Identik dengan `evaluateDuoPreGuards` (tidak ada posisi/pending order aktif di simbol yang sama, bukan daily breaker/StoplossGuard pause, `listingAge >= 180d`, `cooldown >= 480 menit`, spread <= `0,15%`, freshness data valid).
2. **BTC Macro Gate (`SLV6_BLOCK_BTC_4H_BEAR=true`):**
   - `IsBTC4hAboveEMA200(btc4h)`: butuh minimal `201` bar 4h BTC yang tutup, menghitung `EMA200` kausal, mensyaratkan `BTC 4h Close > BTC 4h EMA200`.
3. **Filter Tren & Likuiditas Simbol (4h):**
   - `len(sym4h) >= max(EMATrend+2, EMASlow+3, 42)` (`202` bar 4h).
   - `RollingQuoteVolumeUSDT(sym4h, 6) >= MinVolume24hUSDT` (`TopN = 60` berdasarkan volume 24h).
   - `curr.Close > EMA200(sym4h)` dan `EMA20(sym4h) > EMA50(sym4h)` (`EMAFast=20`, `EMASlow=50`, `EMATrend=200`).
4. **Sinyal Pullback & Bounce (kausal `last-1` & `last`):**
   - `prev := sym4h[last-1]`, `curr := sym4h[last]`.
   - `prev.Low <= prevEMA20 * 1.005` (menyentuh atau memotong ke bawah zona `EMA20` pada bar sebelumnya).
   - `curr.Close > prev.High && curr.Close > curr.Open && curr.Close > currEMA20` (rejeksi bullish menembus high bar pullback dan tutup di atas `EMA20`).
5. **Funding & Skor:**
   - `isFiniteFloat(snap.FundingRate)` dan `snap.FundingRate <= 0.99` (`SLV6_LONG_MAX_FUNDING_RATE=0.99`).
   - `Score = math.Log10(math.Max(1.0, vol24)) * math.Max(1.0, rvol20)` (skala identik dengan `SLV2`/`SLV3`; bebas bug skor meledak `SLV4`).
6. **Risk, Entry & Exit Default:**
   - `EntryOrderType = MARKET`
   - `SLATRMultiplier = 2.5` (ATR14 4h), `MinSLDistancePct = 0.020`, `MaxSLDistancePct = 0.08` (guard likuidasi 80%/5x = 16%)
   - `RiskScale = 1.0`, `CooldownMinutes = 480`
   - `TrailingEnabled = true`, `ChandelierTrailing = true`, `TrailingDistanceATR = 2.8`, `MaxHoldingDuration = 168h`

---

## 4. Rencana Grid & Anggaran Trial (Maksimal 7 Trial)

Semua run memakai `--honest --universe=pit --offline --deterministic --dsr-trials=306`, modal awal `$200` reset per fold di 6 fold (`2022, 2023, 2024, 2025, 2026-H1, 2026-H2`).

### Stage A — Standalone Falsification (`SLV6` only, `SLV2/3/4/5=false`, `MAX_SLOTS=20`, `MAX_DIRECTIONAL_SLOTS=0`, `MAX_ENTRIES_PER_CYCLE=0`)
| Trial | Parameter Varied | Tujuan |
|---|---|---|
| `T1 / S6_A1_BASE_CHAND` | `MinVol=$150M`, `Chandelier=2.8*ATR`, `MaxHold=168h` | Baseline hipotesis utama (pusat dataran) |
| `T2 / S6_A2_VOL100M` | `MinVol=$100M`, `Chandelier=2.8*ATR`, `MaxHold=168h` | Uji dataran batas bawah likuiditas |
| `T3 / S6_A3_VOL250M` | `MinVol=$250M`, `Chandelier=2.8*ATR`, `MaxHold=168h` | Uji dataran batas atas likuiditas |
| `T4 / S6_A4_TS96` | `MinVol=$150M`, `Trailing=false`, `MaxHold=96h` | Ablasi fixed time-stop vs Chandelier |
| Stress Matrix | `stress --multipliers=1.0,1.75,2.5` (6 fold) pada pusat dataran | Mengukur sensitivitas friksi & funding |

### Stage B — Portfolio Test (HANYA DIJALANKAN JIKA SELURUH GATE `K1–K6` STAGE A LOLOS)
| Trial / Ref | Komposisi Sleeve & Slot | Tujuan |
|---|---|---|
| `REF_CORE23_6S` | `SLV2 + SLV3` (`6/5/3` slot, risk `1.0%`) | Pembanding inti 2-sleeve bersih |
| `REF_E0` | `backtest.env` (sudah tersedia) | Pembanding baseline 4-sleeve aktif |
| `T5 / S6_B1_CORE236_6S` | `SLV2 + SLV3 + SLV6(pusat)` (`6/5/3` slot, risk `1.0%`) | Efek aditif di arsitektur slot existing |
| `T6 / S6_B2_CORE236_432` | `SLV2 + SLV3 + SLV6(pusat)` (`4/3/2` slot, risk `1.0%`) | Efek dengan batas klaster searah ketat (`<= 3` searah) |
| `T7` (opsional) | Penyesuaian `RISK_PER_TRADE_PCT` di `simbroker` | Pembandingan pada **Max DD setara** (tanpa penskalaan linear) |

---

## 5. Kriteria Lolos & Kriteria Gugur (Terkunci Sebelum Run)

### Gate Stage A — Salah satu gagal = **GUGUR PERMANEN**, dilarang lanjut ke Stage B
1. **`K1` (Ukuran Sampel):** Total trade pooled `2022–2026` `< 250`.
2. **`K2` (Ekspektasi Net & Friksi):** Pada `1.0x`, `E[R] < +0.08R` atau cluster-robust `t_cl < 1.5`; ATAU pada `1.75x`, `E[R] <= +0.03R` atau `NetPF < 1.08`.
3. **`K3` (Stabilitas Lintas Tahun & Data Bersih):** Negatif total R pada `>= 3/5` tahun kalender (`2022..2026`), ATAU gabungan `2022–2023` negatif pada `1.0x`.
4. **`K4` (Anti-Peak / Plateau):** Hanya 1 dari `{100M, 150M, 250M}` yang positif di `1.0x` sementara kedua tetangganya negatif.
5. **`K5` (Fragilitas Ekor & Simbol):** Menghapus top-10 trade terbaik, ATAU top-5 simbol terbaik, ATAU 1 tahun terbaik membuat sisa R pooled jatuh di bawah `-15R`.
6. **`K6` (Diversifikasi Nyata):** Korelasi R harian terhadap `E0` (atau `Core23`) `>= 0.30`, ATAU korelasi hari aktif terhadap `SLV2` `>= 0.60`, ATAU `E[R]` pada hari-hari saat `E0 < 0` bernilai `<= 0`.

### Gate Stage B — Salah satu gagal = **TOLAK ADOPSI KE PORTOFOLIO**
1. **`B1` (Net Portfolio Gain):** Gagal memperbaiki Sharpe **atau** gagal menurunkan MTM MaxDD dibanding `REF_CORE23_6S` pada `1.0x` dan `1.75x` (dan gagal mengungguli `E0` pada MaxDD setara).
2. **`B2` (Paired Comparison):** `DeltaR` paired MBB terhadap `REF_CORE23_6S` negatif atau `CI95_lo < -25R`, atau displacement bersih merusak performa `SLV3`.
3. **`B3` (Tail Risk):** Jumlah hari `CB-R (<= -3R)` meningkat melebihi `1.25×` baseline.
4. **`B4` (Periode Terbersih):** Gagal memperbaiki hasil gabungan `2022–2023` pada friksi realistis `1.75x` dibanding `REF_CORE23_6S` / `E0`.

---

## 6. Log Hasil Eksekusi (Append-Only — Diisi Setelah Run Selesai)

**Tanggal Eksekusi:** 2026-12-10  
**Vonis Resmi:** **`KILLED AT STAGE A (SCRAP)` — Stage B TIDAK dijalankan.**  
**Status Data Terkunci (`2020-01-01..2021-09-22`):** 100% UTUH / TIDAK TERSENTUH (seluruh run dimulai dari `--from 2022-01-01`).

### 6.1 Ringkasan Hasil Stage A (`simbroker` `--honest --universe=pit --offline --deterministic --dsr-trials=306`)

| Trial (`config_hash`) | n | sumR | E[R] | t_cl | PF_R | GrossR | FeeR | FundR | 2022+23 R | Tahun + | CAGR MTM | MaxDD MTM | SR_MTM | DSR (306 / 612) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `s6_a1_base_chand` (`c5029379c4`) | 1.556 | -76,75R | -0,0493R | -1,00 | 0,89 | -32,03R | -29,04R | -15,68R | -42,43R | **0/5** | -20,0% | -74,7% | -0,39 | 0,0% / 0,0% |
| `s6_a2_vol100m` (`369ee03ece`) | 1.854 | -125,43R | -0,0677R | -1,40 | 0,85 | -72,46R | -34,22R | -18,75R | -49,34R | **0/5** | -29,1% | -85,6% | -0,54 | 0,0% / 0,0% |
| `s6_a3_vol250m` (`0ed14a8450`) | 1.059 | -53,51R | -0,0505R | -0,92 | 0,89 | -22,88R | -20,20R | -10,43R | -50,70R | 1/5 | -13,5% | -61,2% | -0,38 | 0,0% / 0,0% |
| `s6_a4_ts96` (`ca295d7721`) | 1.387 | +16,14R | +0,0116R | +0,14 | 1,02 | +62,39R | -26,33R | -19,91R | +27,16R | 2/5 | -9,2% | -74,4% | +0,03 | 0,2% / 0,1% |

### 6.2 Fragilitas, Diversifikasi & Stress Friksi (`1.0x / 1.8x(1.75x) / 2.5x`)

- **Fragilitas (`exTop10` / `exTop5Sym` / `exBestYr`):**
  - `s6_a1_base_chand`: `-129,37R` / `-105,12R` / `-71,01R`
  - `s6_a2_vol100m`: `-179,94R` / `-156,54R` / `-112,31R`
  - `s6_a3_vol250m`: `-106,19R` / `-79,36R` / `-55,15R`
  - `s6_a4_ts96`: `-97,16R` / `-114,56R` / `-16,78R`
- **Diversifikasi (`corr_E0` / `corr_SLV2 aktif` / `E[R | E0_exit < 0]`):**
  - `s6_a1_base_chand`: `+0,036` / `+0,382 (n=109)` / **`-0,1119R` (n=700)**
  - `s6_a2_vol100m`: `+0,072` / `+0,393 (n=110)` / **`-0,1599R` (n=837)**
  - `s6_a3_vol250m`: `+0,012` / `+0,393 (n=98)` / **`-0,0596R` (n=462)**
  - `s6_a4_ts96`: `+0,064` / `+0,561 (n=87)` / **`-0,1793R` (n=574)**
- **Total Net PnL Stress Matrix lintas 6 fold (`$200` reset/fold):**
  - `s6_a1_base_chand`: **`-$192,89`** (`1.0x`) | **`-$268,82`** (`1.8x/1.75x`) | **`-$324,20`** (`2.5x`)
  - `s6_a4_ts96`: **`-$66,16`** (`1.0x`) | **`-$143,94`** (`1.8x/1.75x`) | **`-$214,04`** (`2.5x`)

### 6.3 Checklist Gate K1–K6 Stage A

| Gate | Syarat PREREG | Hasil Terburuk / Terbaik | Status |
|---|---|---|---|
| `K1` | `n >= 250` | `1.059 – 1.854` | **PASS** |
| `K2` | `1.0x`: `E[R] >= +0,08R` & `t_cl >= 1,5`; `1.75x`: `E[R] > +0,03R` & `NetPF >= 1,08` | Terbaik `s6_a4`: `+0,0116R` (`t_cl=+0,14`), `1.8x` rugi `-$143,94` | **FAIL** |
| `K3` | Positif `>= 3/5` tahun & `2022–2023 >= 0` | `0/5` (`a1/a2`), `1/5` (`a3`), `2/5` (`a4`: 2023–2025 negatif semua); `a1–a3` rugi `-42R..-51R` di `2022–2023` | **FAIL** |
| `K4` | Plateau `{100M, 150M, 250M}` sehat | Ketiganya negatif (`-125,43R / -76,75R / -53,51R`) | **FAIL** |
| `K5` | `exTop10 / exTop5Sym / exBestYr >= -15R` | Semua jatuh ke `-16,78R .. -179,94R` | **FAIL** |
| `K6` | `corr_E0 < 0,30`, `corr_SLV2 < 0,60`, `E[R \| E0<0] > 0` | `E[R \| E0_exit<0]` **negatif di semua 4 trial** (`-0,060R` s/d `-0,179R`) | **FAIL** |

### 6.4 Akuntansi Ledger Eksperimen

- `experiment_ledger` di `data/backtest/backtest.db`: bertambah **24 baris** (`ID #111 – #134`, `4` konfigurasi unik `SLV6` × `6` fold).
- Total `N_honest` sistem kini menjadi **`~304`** (dari baseline `~300`).
- **Tindakan penutup:** Stage B tidak dijalankan, kode plumbing sementara `SLV6` dibersihkan dari working tree agar tidak mencemari konfigurasi/hash `E0`, dan keluarga `SLV6_PULLBACK4H_L` serta seluruh keluarga `Sideways MR` dinyatakan **SCRAP**.
