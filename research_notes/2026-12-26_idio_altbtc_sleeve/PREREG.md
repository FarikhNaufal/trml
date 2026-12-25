# PREREG · Sleeve Pendamping Karakter Individual Koin (`ALT/BTC` Ratio Decoupled Trend: `I1`–`I4` vs `E0_CTRL`)

Tanggal pra-registrasi: **2026-12-26**  
Commit dasar: `5af8189` (`main`, tanpa modifikasi kode produksi `cmd/`, `internal/`, `config/strategy.env`, `.env`, `AGENTS.md`, maupun server `farikh`)  
`strategy_config_hash` kontrol (`E0_CTRL`): `5cecae7552e46426564e9b3ac813e7d10e744d7926a2c8ac7e20a058fac5a53d`  
Protokol acuan: [TRML Research Protocol](../../.agents/skills/research-protocol/SKILL.md)

---

## 1. Status Data, Model Biaya, & Akuntansi Trial

- **Rentang & mode data:** Binance USDⓈ-M Perpetual Futures PIT `2022-01-01 .. 2026-11-30` (659 simbol, 59 bulan, 1.795 hari kalender, warmup `125` hari pra-slice agar `4h EMA200` dan `BTC 1d EMA50` konvergen penuh).
  - **Tahap 1 (Penyaringan Utama — Annual Pooled `1.75×`):** 5 irisan reset tahunan (`2022`, `2023`, `2024`, `2025`, `2026` s/d 30 Nov) dengan reset modal **`\$200`** setiap awal tahun dan *compounding* di dalam irisan.
  - **Tahap 2 (Stres & Ketahanan — HANYA untuk varian yang lolos SELURUH syarat Tahap 1):** `1.00×` & `2.50×` Annual Pooled + `1.00× / 1.75× / 2.50×` Continuous `59` bulan (`\$200` awal, kill-switch `-25%` peak DD aktif).
- **Status data historis:** Seluruh jendela futures **`2020-01 .. 2026-11`** berstatus **TERPAKAI (*BURNED*)**. Studi ini semata-mata merupakan **uji eliminasi & diagnostik** — **BUKAN** bukti *Out-of-Sample* (OOS) sejati. Data Binance Spot `2017–2019` tetap `LOCKED`. Satu-satunya bukti OOS bersih adalah *Forward Dry-Run / Live* `2026–2027+`.
- **Akuntansi trial (`N jujur`):**
  - Patokan terakhir per `2026-12-26` (`research_notes/2026-12-25_e1_e4_frequency/RESULTS.md`): **`N jujur = 467`**.
  - Anggaran eksperimen ini: **tepat 4 trial baru** (`I1_IDIO8H_L`, `I2_IDIO8H_S`, `I3_IDIO8H_LS`, `I4_IDIO4H_LS_LIM`; `E0_CTRL` adalah kontrol beku) → **`N jujur = 471`**, uji sensitivitas **`2×N = 942`**.
- **Model biaya & eksekusi:** `--honest --universe=pit --deterministic --offline`, modal `\$200`, `ACCOUNT_LEVERAGE=5.0`, seluruh pagar keras Stage 4 utuh (`MAX_DIRECTIONAL_HEAT_PCT=0.03`, `MAX_TOTAL_HEAT_PCT=0.04`, `MAX_GROSS_NOTIONAL_EQUITY_MULT=4.0`, `MAX_SINGLE_ORDER_NOTIONAL_MULT=1.5`, `MAX_ORDERS_PER_DAY=15`, `MAX_PEAK_DRAWDOWN_PCT=-0.25`).
- **Koreksi multiple testing:** Bonferroni `k = 4` (`p < 0.0125`). Selisih positif dengan `p >= 0.0125` wajib diberi label **eksploratif**.
- **Ekspektasi realistis live:** Potong kira-kira **setengah (`~50%`)** dari Sharpe/CAGR backtest pada data *burned*.

---

## 2. Hipotesis & Alasan Ekonomi

Ketiga sleeve existing (`SLV2`, `SLV3`, `SLV6`) seluruhnya mengukur tren harga **absolut `ALT/USDT`**. Akibatnya, saat BTC bergerak tajam, puluhan altcoin terseret bersama dan memicu entry massal; sebaliknya saat BTC *sideways/chop* (seperti 2023), bot mengalami `~59,4%` hari tanpa entry.

Untuk menangkap **karakter individual koin** di universe luas (bukan mengunci simbol tertentu), sleeve pendamping ini mengukur tren rasio **`ALT/BTC`**:

$$R_i(t) = \frac{\text{Close}_{\text{ALT},i}(t)}{\text{Close}_{\text{BTC}}(t)}$$

- Saat sebuah altcoin hanya menumpang gerak BTC (*beta herding*), rasio $R_i(t)$ cenderung datar sehingga `ER20_r` dan `Donchian` rasio tetap diam (tidak ikut entry massal).
- Saat ada katalis, permintaan institusional/ritel spesifik, atau distribusi/pelemahan struktural pada satu koin, rasio $R_i(t)$ menembus kisaran dengan efisiensi tinggi (`ER20_r >= 0,25`).
- **Pihak di sisi lain trade:** trader yang menganggap pergerakan ekstrem koin tertentu terhadap BTC sebagai "terlalu mahal/murah" lalu melakukan *mean-reversion* melawan aliran spesifik koin tersebut.
- **Konfirmasi USD (anti-pisau-jatuh):** Long hanya diizinkan bila `Close_USD > EMA20_USD` (mencegah membeli altcoin yang sebenarnya ikut turun lebih pelan saat crash BTC); Short hanya bila `Close_USD < EMA20_USD`.
- **Tanpa gate BTC bull/bear:** Tidak ada syarat `BTC > EMA50` atau `BTC != BEAR`, agar koin yang benar-benar terlepas (*decoupled*) tetap boleh masuk pada periode BTC chop (mis. 2023).

---

## 3. Spesifikasi Eksak 4 Varian (`0` Parameter Tuning)

Seluruh varian ditambahkan **di atas** `E0_CTRL` beku (`config/strategy.env`), dengan aturan integrasi portofolio identik:
- **`E0_CTRL` (`SLV2 + SLV3 + SLV6`) selalu dievaluasi & dikirim lebih dulu** pada setiap siklus.
- **Isolasi simbol:** pendamping dilarang masuk simbol yang sedang aktif (posisi terbuka atau pending order).
- **Cadangan `CORE`:** `activeSlots <= MaxSlots - 1` (`<= 5/6`) DAN `activeDirectionalSlots(side) <= MaxDirectionalSlots - 1` (`<= 4/5`).
- **Universe luas PIT:** non-`BTCUSDT`, `age >= 180` hari, volume 24h `>= \$25 juta`, PIT `Top 80` menurut volume 24h, `filter.MinNotional <= \$10` (agar sehat pada modal `\$200`).
- **Ranking kandidat pendamping:** `abs(Close_r / EMA50_r - 1.0) * ER20_r` menurun (kekuatan tren rasio individual × efisiensi tren — bukan volume/RVOL).
- **Risiko & slot:** `RiskScale = 0,50` (`0,50%` ekuitas efektif per trade; tunduk pada plafon keras Stage 4 `3%` dir heat / `4%` total heat). `MaxOwnSlots = 2`.
- **Alignment kausal rasio `ALT/BTC`:** pasangan bar dibangun ketat berdasarkan kesamaan `OpenTime` bar tertutup (`ALT` dan `BTC` harus sudah tutup pada timestamp yang sama; bar yang tidak berpasangan dilewati tanpa *forward-fill*).

| ID Varian | Trial # | TF & Arah | Syarat Entry Eksak | Eksekusi, SL & Exit Eksak |
|---|---:|---|---|---|
| **`E0_CTRL`** | — *(kontrol)* | `SLV2+3+6` | Konfigurasi beku `config/strategy.env` | Baseline (`1.343` fill, `+\$305,25`, `SR 1,134`, `DD 22,88%`, `DD95 40,81%` pada `1.75×` Annual) |
| **`I1_IDIO8H_L`** | `468` | `8h` Long saja | `EMA20_r > EMA50_r` · `Close_r > max(Close_r[t-20..t-1])` · `ER20_r >= 0,25` · `Close_USD > EMA20_USD` · `>= 51` bar `8h` rasio (`21` bar kontigu) | `MARKET` · `SL = 2,0×ATR14_8h` dijepit `[2,5%, 10,0%]` · `Cooldown = 24h` · `MaxOwnSlots = 2` · Manajemen kausal `8h`: keluar bila `Close_r < min(Close_r[t-10..t-1])` ATAU `Close_r < EMA50_r` ATAU `Close_USD < EMA50_USD`; else trailing monotonik `Close_USD - 3,0×ATR14_8h` · `MaxHold = 504h` |
| **`I2_IDIO8H_S`** | `469` | `8h` Short saja | `EMA20_r < EMA50_r` · `Close_r < min(Close_r[t-20..t-1])` · `ER20_r >= 0,25` · `Close_USD < EMA20_USD` · `FundingRate >= -0,0005` · `>= 51` bar `8h` rasio (`21` bar kontigu) | `MARKET` · `SL = 2,0×ATR14_8h` dijepit `[2,5%, 10,0%]` · `Cooldown = 24h` · `MaxOwnSlots = 2` · Manajemen kausal `8h`: keluar bila `Close_r > max(Close_r[t-10..t-1])` ATAU `Close_r > EMA50_r` ATAU `Close_USD > EMA50_USD`; else trailing monotonik `Close_USD + 3,0×ATR14_8h` · `MaxHold = 504h` |
| **`I3_IDIO8H_LS`** | `470` | `8h` Long + Short | Gabungan aturan `I1` dan `I2` | Sama seperti `I1`/`I2` · `MaxOwnSlots = 2` dengan batas **maks `1` Long + `1` Short** |
| **`I4_IDIO4H_LS_LIM`** | `471` | `4h` Long + Short *(plateau TF & maker)* | Logika `ALT/BTC` yang sama pada bar `4h`: `Donch30` (~5 hari), `EMA20/50`, `ER20_r >= 0,25`, `Close_USD` searah `EMA20_USD`, Short `FundingRate >= -0,0005` · `>= 51` bar `4h` rasio (`31` bar kontigu) | `LIMIT` post-only `TTL = 4h` · `SL = 2,5×ATR14_4h` dijepit `[2,0%, 8,0%]` · Native Chandelier trailing `2,8×ATR14_4h` · `MaxHold = 168h` · `Cooldown = 12h` · `MaxOwnSlots = 2` (maks `1` Long + `1` Short) |

---

## 4. Kriteria Lolos & Kriteria Gugur (Terkunci Sebelum Run Pertama)

### Tahap 1 — Annual Pooled `1.75×` (`\$200`/tahun, `2022..2026-11`)

Varian dinyatakan **`PASS STAGE 1`** hanya jika **SELURUH** syarat berikut terpenuhi sekaligus:

1. **Kualitas Mandiri Pendamping:**
   - `fills_comp >= 100`
   - `PF_comp > 1,08`
   - `MeanR_comp >= +0,05R`
   - `Net_comp > \$0`
   - Penolakan `MIN_NOTIONAL` pendamping `<= 5,0%` dari order pendamping yang lolos ke sizing
2. **Diversifikasi & Anti-Herding:**
   - Korelasi return harian pendamping vs `E0_CTRL` **`< 0,30`**
   - Dilaporkan secara deskriptif: `%` fill pendamping pada hari kosong `E0_CTRL`, dan rata-rata jumlah entry pendamping simultan per bar
3. **Tanpa Kanibalisasi `E0_CTRL` (`SLV2 + SLV3 + SLV6`):**
   - Fill gabungan `SLV2+3+6 >= 1.235` (`>= 92%` dari `1.343`)
   - Net PnL gabungan `SLV2+3+6 >= +\$280,83` (`>= 92%` dari `+\$305,25`)
4. **Mengalahkan Portofolio `E0_CTRL`:**
   - `Pooled Net 1.75× > +\$305,25` DAN `Pooled Sharpe 1.75× > 1,134`
   - `Worst Annual DD <= 23,88%` (`E0 + 1,0 pp`)
   - `DD95 Slice-Normalized <= 41,81%` (`E0 + 1,0 pp`)
   - `Pos Years >= 4/5`
   - DAN minimal salah satu: `Drop-Best-Year Net > +\$171,99` ATAU `2023 Net >= -\$30,60` (memangkas rugi `2023` minimal `+\$5,00`)

### Tahap 2 — Uji Ketahanan Penuh (HANYA bila lolos seluruh Tahap 1)

- Wajib juga memenuhi: `Annual Pooled Net 2.50× > +\$251,58` DAN `Net_comp 2.50× > \$0`.
- Audit Continuous `59` bulan (`1.00× / 1.75× / 2.50×`) dilaporkan penuh termasuk status `PeakBreakerTripped` dan `last_trade_utc`.
- *Paired Daily Moving-Block Bootstrap* (`blockDays=10`, `5.000` iterasi, seed `42`) dibandingkan terhadap Bonferroni `p < 0,0125`. Bila positif namun `p >= 0,0125`, diberi label **eksploratif**.

**Catatan:** Setelah run pertama dimulai, `PREREG.md` ini **tidak boleh diedit** (hanya boleh ditambah catatan adendum bertanggal di bagian paling bawah bila diperlukan).
