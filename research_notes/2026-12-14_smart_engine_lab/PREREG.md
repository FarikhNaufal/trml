# PREREG · Smart Engine v2 Iterative Research Lab

Tanggal pra-registrasi: **2026-12-14**  
Branch terisolasi: `feat/smart-engine` (base commit `9b57973`)  
Protokol acuan: [TRML Research Protocol](../../.agents/skills/research-protocol/SKILL.md)

---

## 1. Status Data & Akuntansi Trial

- **Rentang & status data:** PIT USD-M Perpetual Futures `2022-01-01 .. 2026-11-30` (`59` bulan, 5 irisan tahunan modal reset **`US$200`** per tahun dengan *compounding* dalam irisan, `125` hari *warmup* pra-window agar `SLV2 4h EMA200` + `SLV6 BTC 1d EMA50 120-bar` konvergen penuh).
- **Status historis:** Seluruh data futures `2020–Nov 2026` berstatus **TERPAKAI (*burned*)**. Uji pada rentang ini berfungsi ketat untuk **eliminasi, diagnosis struktural, dan bukti ketahanan historis**, BUKAN klaim OOS murni. Data spot `2017–2019` tetap `LOCKED`. Validasi OOS bersih hanya datang dari *Forward Dry-Run* setelah *freeze*.
- **Baseline trial kumulatif:** **`N jujur = 425`** (Putaran 1–8), sensitivitas **`2N = 850`**.
- **Model biaya & eksekusi:** `--honest --universe=pit --deterministic`, friksi **`1.0×`**, **`1.75×`**, **`2.5×`**; dilarang menaikkan risiko demi `minNotional`; `backtest.env` dan `data/backtest/backtest.db` tidak boleh diubah.
- **Kontrol utama:** **`CORE_SLV6`** (`SLV2 + SLV3 + SLV6` aktif, `SLV4/5` nonaktif, `SLV6_RISK_SCALE=0.50`, `MAX_SLOTS=6`, `MAX_DIRECTIONAL_SLOTS=5`).
- **Kontrol sekunder:** **`CORE`** (`SLV2 + SLV3` aktif, `SLV4/5/6` nonaktif).

---

## 2. Hipotesis & Anggaran Tahap Eksperimen

### Tahap 1 — Baseline & Passive Telemetry Diagnosis *(0 trial strategi baru)*
- **Hipotesis:** Menjalankan `CORE` dan `CORE_SLV6` dengan telemetry pasif (`Execution Markout`, `Opportunity Cost Tracker`, `Shadow Sizing`, `Capital Efficiency`, `Open Portfolio Heat`) tanpa mengubah keputusan order untuk mengukur persis:
  1. Seberapa sering *Portfolio Open Heat* melebihi batas harian (`-3%`),
  2. Berapa kandidat tertolak `PORTFOLIO` yang benar-benar lolos `ShadowSizingOK=true`,
  3. Berapa kandidat `SL_DISTANCE_CAP_EXCEEDED` per band (`8–10%`, `10–12%`, `>12%`) dan markout arahannya (`1h/4h/24h`),
  4. Berapa `%` siklus yang mengalami kompetisi ranking slot dan `%` waktu kosong/penuh,
  5. Kualitas fill & markout aktual (`15m/1h/4h/24h`) per sleeve.

### Tahap 2 — Portfolio Directional Heat Guard *(Anggaran maks. 4 varian, N → +4)*
- **Alasan ekonomi:** Mencegah eksposur serentak `3–5` altcoin searah melampaui anggaran kerugian portofolio terhadap SL + biaya penutupan, menekan tail drawdown dan mencegah daily breaker `-3%` memicu penguncian terhadap sleeve arah sebaliknya (`SLV3`).
- **Aturan:** Hitung `OpenRiskUSDT` real-time (posisi aktif + pending + kandidat + biaya tutup); varian uji tetap ditentukan setelah membaca distribusi *Peak Total/Dir Heat* Tahap 1 (maks. 4 varian: mis. Total `4%`/`5%`, Dir `3%`/`4%`, Hard Reject vs Risk Scale-Down tanpa menaikkan untuk `minNotional`).
- **Kriteria lolos:** Pada `1.75×`, menekan `Worst DD` dan `DD95` dibanding `CORE_SLV6`, menjaga `Net PnL` & `Sharpe` kompetitif (`Δ bps/hari` tidak jatuh signifikan negatif), positif di `>= 4/5` tahun, dan penolakan `US$200` tetap `< 2%`.
- **Kriteria gugur:** Penurunan DD `< 1` poin persen sambil memangkas `>15%` net profit `1.75×`, atau menyebabkan penolakan `MIN_NOTIONAL`/`MIN_QTY` meluas.

### Tahap 3 — Two-Stage Watchlist → Tactical Entry `1h` *(Anggaran maks. 4 varian, N → +4)*
- **Alasan ekonomi:** Kandidat tren induk yang valid (`SLV2 4h`, `SLV3 2h`, `SLV6 8h`) namun sesaat melewati batas SL (`8–12%`) atau tertahan slot penuh berpotensi masuk pada *pullback* 1h selama struktur belum invalidasi, mengunci `AnchorSLPrice` tetap dari bar induk agar persentase jarak SL mengecil secara mekanis.
- **Aturan:** Maksimal `1` TTL bar induk; invalidasi keras bila 1h `Low/High` menyentuh `AnchorSLPrice` atau close menembus `ParentEMASlow`; single-fire (nol martingale); dipisahkan antara sumber `SL_CAP` vs `SLOT_FULL` sebelum digabung.
- **Kriteria lolos (`1.75×` & `2.5×`):** Menambah *net profit* portofolio secara bersih di atas pemenang sebelumnya, `PF` trade Watchlist murni `> 1.10` (`1.75×`), tidak mengkanibal `CORE`, positif di mayoritas tahun (`>= 3/5`), dan `Worst DD` tetap terkendali (`<=` kontrol + 1 pp).
- **Kriteria gugur:** Trade Watchlist merugi (`PF < 1.05` di `1.75×`), atau mengkanibal `CORE` sehingga total Sharpe/Net turun.

### Tahap 4 — Hybrid Execution / Smart Ranking / Regime Allocator *(Bersyarat data Tahap 1, maks. 4 varian per keluarga yang terbukti relevan)*
- Hanya dijalankan **jika** telemetry Tahap 1–3 membuktikan sumber kebocoran material (mis. kompetisi slot `>= 10%` siklus atau *adverse selection* / slippage `> 10 bps`).

---

## 3. Peringatan Ekspektasi Realistis
- Ekspektasi performa live diproyeksikan sekitar **50%** dari Sharpe backtest.
- Pemenang akhir tetap **wajib** dibekukan dan diuji di *Forward Dry-Run* sebelum *Micro-Live* dengan *Kill Criteria* tertulis.

---

## 4. Hasil Diagnostik Tahap 1 & Pra-Registrasi Tahap 2

### Ringkasan Temuan Terverifikasi Tahap 1 *(0 trial baru, `N = 425`)*
- **`CORE` (`1.75×`):** `1.375` fills (`0.77/hari`), Net `+$257.24`, PF `1.246`, Worst Slice DD `31.88%`, Stitched DD `37.27%`, MC DD95 `44.82%`, Sharpe `0.865`, DSR(425) `12.35%`, Pos `4/5` tahun, Peak Total Heat `5.63%`, Peak Dir Heat `4.93%`, Avg Margin Util `5.82%`, waktu kosong `38.61%`.
- **`CORE_SLV6` (`1.75×`, Kontrol Utama):** `1.553` fills (`0.87/hari`), Net `+$341.53`, PF `1.290`, Worst Slice DD `32.74%`, Stitched DD `34.71%`, MC DD95 `38.65%`, Sharpe `1.128`, DSR(425) `29.56%`, Worst Day `-5.30%`, Pos `4/5` tahun (`2023: -$44.17`), Peak Total Heat `5.43%`, Peak Dir Heat `4.93%`, Avg Slots `2.109/6`, Avg Margin Util `6.44%`, waktu kosong `24.63%`, siklus kompetisi `4.71%`.
- **Ketidakefisienan & peluang yang terukur:**
  1. Peak directional heat mencapai `4.93%` (`> daily breaker 3%`) walau rata-rata margin hanya `6.44%`, memicu worst day `-5.30%` dan DD 2023 `32.74%`.
  2. **`3.765` sinyal `shadow_sizing_ok=true`** tertahan murni oleh batas slot (`SLV6 SLEEVE_MAX_OWN_SLOTS` `2.244`, `SLV3` total/dir/cycle cap `1.124` dengan markout `4h` `+22..+34 bps`, `SLV6 RESERVE` `312`).
  3. Penolakan SL cap di `SLV3` (`08-10%` `-49.4..-53.3 bps` @24h, `10-12%` `-92.4..-105.5 bps`) dan `SLV6` (`10-12%` `-64.5 bps`) mengonfirmasi batas SL sekarang **melindungi modal** pada entry langsung; hanya `SLV2 08-10%` (`161` sinyal, `+64.4 bps @4h`, `+54.7 bps @24h`) dan slot-full pullback yang layak diuji di Tahap 3.
  4. `SLV6` market entry mengalami slippage awal `+23.38 bps` vs close dan retrace `-35.37 bps` @15m / `-34.34 bps` @1h sebelum berbalik positif `+21.65 bps` @4h / `+32.91 bps` @24h (diperhatikan untuk Tahap 3/4).

### Pra-Registrasi Eksperimen Tahap 2 *(4 varian, trial 426..429, `N = 429`, `2N = 858`)*
1. **`S2A_HEAT_HARD_30_45`**: `CORE_SLV6` + slot beku (`6/5/3/2`) + hard heat cap `MaxDir=3.0%`, `MaxTotal=4.5%`, `AllowRiskScaleDown=false`.
2. **`S2B_HEAT_SCALE_25_40`**: `CORE_SLV6` + slot beku (`6/5/3/2`) + smooth heat scale-down `MaxDir=2.5%`, `MaxTotal=4.0%`, `AllowRiskScaleDown=true`, `MinEffectiveRiskPct=0.0025`.
3. **`S2C_DYN_CAP_30_45`**: `CORE_SLV6` + kapasitas berbasis anggaran heat (`MaxSlots=10`, `MaxDirSlots=8`, `MaxEntriesPerCycle=5`, `SLV6.MaxOwnSlots=4`, `ReserveCoreSlots=1` tetap) + smooth scale-down `MaxDir=3.0%`, `MaxTotal=4.5%`, `MinEffectiveRiskPct=0.0025`.
4. **`S2D_DYN_CAP_35_50`**: `CORE_SLV6` + kapasitas berbasis anggaran heat (`MaxSlots=10`, `MaxDirSlots=8`, `MaxEntriesPerCycle=5`, `SLV6.MaxOwnSlots=4`, `ReserveCoreSlots=1` tetap) + smooth scale-down `MaxDir=3.5%`, `MaxTotal=5.0%`, `MinEffectiveRiskPct=0.0025`.

---

## 5. Hasil Tahap 2 & Pra-Registrasi Tahap 3

### Ringkasan Hasil Tahap 2 *(trial 426..429, `N = 429`, seluruh 4 varian GUGUR vs `CORE_SLV6`)*
- **`S2A_HEAT_HARD_30_45` (`1.75×`):** `1.486` fills (`0.83/hari`), Net `+$274.75` (`-19.6%` vs `+$341.53`), PF `1.254`, Worst DD `29.28%`, DD95 `36.11%`, Sharpe `0.998`, DSR(429) `19.78%` — DD membaik `-3.46 pp`, namun memangkas `>15%` profit karena menolak `546` short `SLV3` (`+39.2 bps @24h`). **KILLED.**
- **`S2B_HEAT_SCALE_25_40` (`1.75×`):** `1.527` fills (`0.85/hari`), Net `+$260.89` (`-23.6%`), PF `1.252`, Worst DD `29.31%`, DD95 `35.25%`, Sharpe `1.010` — DD95 terbaik, namun memangkas `>15%` profit. **KILLED.**
- **`S2C_DYN_CAP_30_45` (`1.75×`):** `1.949` fills (`1.09/hari`), Net `+$283.00`, PF `1.208`, Worst DD `34.62%`, DD95 `47.61%`, Sharpe `0.905` — membuka `SLV6.MaxOwnSlots=4` & `MaxSlots=10` memangkas kerugian 2023 (`-$21.12`), namun menurunkan markout 24h `SLV6` dari `+32.91 bps` ke `-2.20 bps` dan memperburuk DD. **KILLED.**
- **`S2D_DYN_CAP_35_50` (`1.75×`):** `2.008` fills (`1.12/hari`), Net `+$242.71`, PF `1.174`, Worst DD `38.12%`, DD95 `52.02%`, Sharpe `0.771`, markout 24h `SLV6` `-20.90 bps`. **KILLED.**

### Pra-Registrasi Eksperimen Tahap 3 — Two-Stage Watchlist → Tactical Entry `1h` *(4 varian, trial 430..433, `N = 433`, `2N = 866`)*
Berbasis slot beku **`CORE_SLV6`** (`MaxSlots=6, MaxDir=5, MaxEntries=3, SLV6.MaxOwnSlots=2`, `AnchorSLPrice` tetap dari bar induk, `1` bar induk TTL otomatis, single-fire, sinyal induk segar selalu diprioritaskan di atas watchlist):
1. **`S3A_WL_SLOT`**: `CaptureSlotFull=true`, `CaptureSLCap=false`, `RequireReclaimBar=false`, `RiskScaleMult=1.0`.
2. **`S3B_WL_SLOT_RECLAIM`**: `CaptureSlotFull=true`, `CaptureSLCap=false`, `RequireReclaimBar=true`, `RiskScaleMult=1.0`.
3. **`S3C_WL_SLCAP10_RECLAIM`**: `CaptureSlotFull=false`, `CaptureSLCap=true` (`MaxAnchorSLDistPct=0.10`), `RequireReclaimBar=true`, `RiskScaleMult=1.0`.
4. **`S3D_WL_BOTH_RECLAIM`**: `CaptureSlotFull=true`, `CaptureSLCap=true` (`MaxAnchorSLDistPct=0.10`), `RequireReclaimBar=true`, `RiskScaleMult=1.0`.

---

## 6. Hasil Tahap 3 & Pra-Registrasi Tahap 4

### Ringkasan Hasil Tahap 3 *(trial 430..433, `N = 433`, seluruh 4 varian GUGUR vs `CORE_SLV6`)*
- **`S3A_WL_SLOT` (`1.75×`):** `1.589` fills (`0.89/hari`), Net `+$282.96`, PF `1.235`, Worst DD `31.61%`, Sharpe `1.001` (`WL_1H_SUBMITTED`: `SLV2=4, SLV3=55, SLV6=59`). **KILLED.**
- **`S3B_WL_SLOT_RECLAIM` (`1.75×`):** `1.576` fills (`0.88/hari`), Net `+$283.98`, PF `1.242`, Worst DD `31.43%`, Sharpe `0.989` (`SLV6` markout 24h jatuh dari `+32.91` ke `-18.66 bps`). **KILLED.**
- **`S3C_WL_SLCAP10_RECLAIM` (`1.75×`):** `1.567` fills (`0.87/hari`), Net `+$329.87`, PF `1.277`, Worst DD `34.22%`, Sharpe `1.084` (`SLV2` 18 fills ekstra memangkas `SLV2_net` `$30.09 -> $16.97`). **KILLED.**
- **`S3D_WL_BOTH_RECLAIM` (`1.75×`):** `1.589` fills (`0.89/hari`), Net `+$268.04`, PF `1.226`, Worst DD `31.89%`, Sharpe `0.934`. **KILLED.**

### Pra-Registrasi Eksperimen Tahap 4 — Execution Fidelity: Passive LIMIT & `M1` Maker-First Hybrid *(4 varian, trial 434..437, `N = 437`, `2N = 874`)*
Menyerang temuan markout Tahap 1 (`SLV6`: slippage `+23.38 bps`, retrace 15m `-35.37 bps`, 1h `-34.34 bps`; `SLV2`: slippage `+13.50 bps`, 4h `-19.87 bps`) di atas slot beku `CORE_SLV6`:
1. **`S4A_SLV6_LIMIT_4H`**: `SLV6` `LIMIT` pasif (`LimitTTL=4h`, tanpa fallback market).
2. **`S4B_SLV6_HYBRID_1H_MKT`**: `SLV6` `M1` Hybrid (`LIMIT` `LimitTTL=1h` → fallback kausal `MARKET` pada pembukaan bar berikutnya bila belum terisi & drift merugikan `<= 1.0%` & SL masih valid).
3. **`S4C_SLV26_LIMIT_4H`**: `SLV2` dan `SLV6` `LIMIT` pasif (`LimitTTL=4h`, tanpa fallback market).
4. **`S4D_SLV26_HYBRID_1H_MKT`**: `SLV2` dan `SLV6` `M1` Hybrid (`LIMIT` `LimitTTL=1h` → fallback kausal `MARKET` pada pembukaan bar berikutnya bila belum terisi & drift `<= 1.0%` & SL valid).


---

## 7. Hasil Tahap 4 & Pra-Registrasi Tahap 5

### Ringkasan Hasil Tahap 4 *(trial 434..437, `N = 437`, `S4C` & `S4D` PASS vs `CORE_SLV6`)*
- **`S4A_SLV6_LIMIT_4H` (`1.75×`):** Net `+$332.50`, PF `1.282`, Worst DD `36.70%`, Sharpe `1.080` (`SLV6` pasif sendiri memperburuk DD 2023). **KILLED.**
- **`S4B_SLV6_HYBRID_1H_MKT` (`1.75×`):** Net `+$338.71`, PF `1.288`, Worst DD `35.30%`, Sharpe `1.107`. **KILLED.**
- **`S4C_SLV26_LIMIT_4H` (`1.75×`):** `1.549` fills (`0.86/hari`), Net **`+$363.50`**, PF **`1.309`**, Worst DD `35.66%`, DD95 `38.76%`, Sharpe **`1.160`**, DSR(437) `31.92%`; `2.50×` Net **`+$301.44`**, Sharpe `0.976` (`SLV2` naik `+$30.09 -> +$53.60`). **PASS (eksekusi).**
- **`S4D_SLV26_HYBRID_1H_MKT` (`1.75×`):** `1.553` fills (`0.87/hari`), Net **`+$364.40`**, PF **`1.308`**, Worst DD `34.46%`, DD95 **`38.09%`**, Sharpe **`1.176`**, DSR(437) **`33.22%`**; `2.50×` Net **`+$305.17`**, Sharpe **`1.000`** (`SLV6` naik `+$80.69 -> +$87.67`, `FB_MKT=33`, `FB_ABRT=11`). **PASS (eksekusi).**

### Pra-Registrasi Eksperimen Tahap 5 — Execution Isolation, 2-Tier Soft DD Throttle & Risk Allocation *(4 varian, trial 438..441, `N = 441`, `2N = 882`)*
Menguji apakah mengisolasi `SLV2 LIMIT` (`SLV6` tetap `MARKET`) serta mengaktifkan `DD Throttle` bawaan + alokasi risiko berbobot kualitas memangkas `Worst DD` 2023 (`32–34% -> ~22–25%`) sambil menjaga net profit & tetap aman pada batas `minNotional` `$200`:
1. **`S5A_SLV2_LIM4H_SLV6_MKT`**: `SLV2` pasif `LIMIT 4h` + `SLV3 LIMIT 4h` + `SLV6 MARKET` (`RiskScale` default `1.0 / 1.0 / 0.50`, tanpa DD throttle).
2. **`S5B_S5A_DD_THROTTLE`**: `S5A` + 2-tier Soft DD Throttle (`DD >= 10% -> 0.75x`, `DD >= 18% -> 0.55x`).
3. **`S5C_S5A_DD_RP75`**: `S5A` + Soft DD Throttle (`10% -> 0.75x`, `18% -> 0.55x`) + Risk Allocation (`SLV2=0.75`, `SLV3=1.00`, `SLV6=0.75`).
4. **`S5D_S4D_DD_RP75`**: `S4D` (`SLV2` & `SLV6` `M1` Hybrid `1h`, drift `<= 1.0%`) + Soft DD Throttle (`10% -> 0.75x`, `18% -> 0.55x`) + Risk Allocation (`SLV2=0.75`, `SLV3=1.00`, `SLV6=0.75`).


### Verified Stage 5 Results (`2022-01-01..2026-11-30`, `$200`/yr reset + compounding, `--honest --universe=pit`, `N = 441`, `2N = 882`)

| Variant | Stress | Fills | Tr/Day | Net PnL | PF | Worst DD | Stitch DD | DD95 | Sharpe | DSR441 | Pos Yrs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `S5A_SLV2_LIM4H_SLV6_MKT` | `1.00×` | 1548 | 0.86 | **+$447.51** | 1.380 | **26.53%** | **24.83%** | **32.38%** | **1.432** | **56.95%** | 4/5 |
| `S5A_SLV2_LIM4H_SLV6_MKT` | `1.75×` | 1546 | 0.86 | **+$370.79** | **1.315** | **31.13%** | **32.11%** | **36.90%** | **1.211** | **36.19%** | 4/5 |
| `S5A_SLV2_LIM4H_SLV6_MKT` | `2.50×` | 1545 | 0.86 | **+$307.77** | **1.262** | **33.60%** | **33.89%** | **43.91%** | **1.027** | **21.71%** | 4/5 |
| `S5B_S5A_DD_THROTTLE` | `1.75×` | 1540 | 0.86 | +$313.08 | 1.304 | **24.37%** | **26.54%** | **34.95%** | 1.199 | 35.20% | 4/5 |
| `S5C_S5A_DD_RP75` | `1.75×` | 1538 | 0.86 | +$308.16 | 1.294 | 25.00% | 26.88% | 34.43% | 1.156 | 30.89% | 4/5 |
| `S5D_S4D_DD_RP75` | `1.75×` | 1564 | 0.87 | +$307.88 | 1.292 | 25.57% | 27.62% | 34.18% | 1.164 | 31.69% | 4/5 |

**Decisions from Stage 5:**
- `S5A_SLV2_LIM4H_SLV6_MKT` strictly dominates `CORE_SLV6` on every metric across `1.0× / 1.75× / 2.50×` -> **NEW PRIMARY CONTROL**. (`S5A` `1.75×` yearly: `2022 +$69.26 [DD 13.97%]`, `2023 -$41.13 [DD 31.13%]`, `2024 +$134.22 [DD 15.44%]`, `2025 +$145.44 [DD 12.33%]`, `2026 +$62.99 [DD 16.03%]`).
- `S5B_S5A_DD_THROTTLE` retained as optional defensive throttle preset (cuts Worst DD `-6.76 pp` and 2023 loss to `-$25.27`, zero `$200` `MIN_NOTIONAL` spike).
- `S5C`, `S5D` **KILLED**.

---

## Stage 6 Pre-Registration — All-Weather Orthogonal Companion Sleeves on `S5A` (`N: 441 -> 445`, `2N = 890`)

**Economic Motivation:** `S5A` makes `+$411.91` combined across `2022, 2024, 2025, 2026` (`12%–16%` DD), while **only `2023` (`-$41.13`, `DD 31.13%`)** bleeds because all 3 active sleeves require directional trend efficiency (`ER20 >= 0.20–0.25`) and leave `24.66%` of bars empty (`0.86 tr/day`, `6.46%` avg margin util). Stage 6 tests **4 independent, `$200`-feasible (`MinNotional <= $10`), passive maker `LIMIT`, `RiskScale=0.50`, `MaxOwnSlots=2`, `ReserveCoreSlots=1`** orthogonal companion sleeves layered individually onto `S5A`:

1. **`S6A_S5A_H8_SHORT` (`SLV7_H8TREND_S`):** Symmetric 8h slow-breakdown SHORT (`BTC 1d < EMA50`, `8h EMA20 < EMA50`, `ER20 >= 0.25`, `Close < Donch20Low`, `Vol24h >= $25M`, `TopN=100`, `MinNotional <= $10`, passive `LIMIT 4h`, `SL = 2.0*ATR` `[2.5%, 10%]`, 8h `Donch10High` / `EMA50` exit + `3.0*ATR` trail, `MaxHold 504h`, `Cooldown 24h`, `MinShortFunding >= -0.0005`).
2. **`S6B_S5A_CHOP_MR_4H` (`SLV8_CHOP_MR_4H`):** 4h sideways chop passive maker mean-reversion (`TopN=50`, `Vol24h >= $50M`, **`ER20(4h) < 0.22`** disjoint from trends, `MinNotional <= $10`, Long blocked in `BTC 4h BEAR`, Short blocked in `BTC 4h BULL`; Long `Close <= EMA20 - 1.8*ATR && RSI14 <= 32`, Short `Close >= EMA20 + 1.8*ATR && RSI14 >= 68`; passive `LIMIT 4h`, fixed `TP = EMA20`, `SL = 2.0*ATR` `[2.0%, 7.0%]`, `MaxHold 48h`, `Cooldown 12h`, `Funding +/-0.0005`).
3. **`S6C_S5A_FLUSH_MR_2H` (`SLV9_FLUSH_MR_2H`):** 2h high-frequency capitulation/exhaustion fade (`TopN=60`, `Vol24h >= $30M`, **`ER20(2h) < 0.22`**, **`RVOL20(2h) >= 1.5`**, `MinNotional <= $10`, BTC directional safety; Long `Close <= EMA20 - 2.0*ATR && Close < Open`, Short `Close >= EMA20 + 2.0*ATR && Close > Open`; passive `LIMIT 2h`, fixed `TP = EMA20`, `SL = 2.0*ATR` `[1.8%, 7.0%]`, `MaxHold 36h`, `Cooldown 8h`, `Funding +/-0.0005`).
4. **`S6D_S5A_PULLBACK_2H` (`SLV10_PULLBACK_2H`):** 2h trend-aligned passive maker pullback (`TopN=80`, `Vol24h >= $30M`, `4h ER20 >= 0.22`, `MinNotional <= $10`, BTC directional safety; Long `4h EMA20 > EMA50 & Close4h > EMA50` + `2h Low <= EMA20 && Close > EMA20 && Close > EMA50 && Close > Open`, mirror Short; passive `LIMIT 2h`, `SL = 2.2*ATR` `[1.8%, 7.5%]`, Chandelier `1.5/2.5*ATR`, `MaxHold 72h`, `Cooldown 12h`, `Funding +/-0.0005`).

**Stage 6 PASS Criteria (vs `S5A` control, honest `1.75×` and `2.50×`):**
- **PASS:** (a) standalone companion achieves `>= 100` fills, `PF > 1.08`, positive Net PnL & positive AvgR at `1.75×`; (b) lifts portfolio Net PnL (`> +$370.79`) OR cuts 2023 loss meaningfully (`> -$30.00` vs `-$41.13`) while keeping Sharpe `>= 1.20`, Worst DD `<= 31.5%`, and DD95 `<= 37.5%`; (c) companion remains net-positive at `2.50×` stress without cannibalizing `S5A`.
- **KILL:** Fails standalone `1.75×`/`2.50×` profitability, degrades portfolio Sharpe/DD, or cannibalizes `S5A`.


### Verified Stage 6A Results (`2022-01-01..2026-11-30`, `$200`/yr reset + compounding, `--honest --universe=pit`, `N = 445`, `2N = 890`)

| Variant | Stress | Fills | Tr/Day | Net PnL | PF | Worst DD | Stitch DD | DD95 | Sharpe | DSR445 | Comp Fills / Net / PF | Verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| `S6A_S5A_H8_SHORT` (`SLV7`) | `1.75×` | 1645 | 0.92 | +$365.98 | 1.301 | 30.07% | 31.94% | 34.43% | 1.199 | 35.02% | 161 / -$3.22 / 0.963 | **KILLED** |
| `S6B_S5A_CHOP_MR_4H` (`SLV8`) | `1.75×` | 1761 | 0.98 | +$307.41 | 1.240 | 34.74% | 38.30% | 42.62% | 1.019 | 21.02% | 215 / -$32.36 / 0.722 | **KILLED** |
| `S6C_S5A_FLUSH_MR_2H` (`SLV9`) | `1.75×` | 2361 | 1.32 | +$215.76 | 1.140 | 30.79% | 38.62% | 59.83% | 0.720 | 6.93% | 826 / -$90.24 / 0.789 | **KILLED** |
| `S6D_S5A_PULLBACK_2H` (`SLV10`) | `1.75×` | 3399 | 1.89 | +$265.07 | 1.138 | 43.05% | 42.21% | 50.39% | 0.819 | 10.19% | 2001 / -$1.71 / 0.998 | **KILLED** |

**Key Telemetry Findings from Stage 6A:**
- Passive knife-catching MR (`SLV8`, `SLV9`) and slow 8h Short (`SLV7`) had negative `24h` markouts (`-29` to `-47 bps`) across `2022–2026`.
- Only trend-aligned continuation (`SLV10`) showed positive `+23.23 bps @24h` (`+$27.65` at `1.00×`), failing `1.75×/2.50×` due to `2h` noise & cannibalizing `SLV6` (`+$85.13 -> -$3.32`).

---

## Stage 6B Pre-Registration — 4 Final Orthogonal Hypotheses on `S5A` (`N: 445 -> 449`, `2N = 898`)

Control: `S5A_SLV2_LIM4H_SLV6_MKT` (`1.75×` Net `+$370.79`, PF `1.315`, Worst DD `31.13%`, Stitch DD `32.11%`, DD95 `36.90%`, Sharpe `1.211`; `2.50×` Net `+$307.77`, Sharpe `1.027`).

1. **`S6B1_S5A_SLV4_LIM4H`:** Existing `SLV4_CARRY4H_L` switched from `MARKET` -> passive `LIMIT 4h` (matching `S5A`'s passive fix on `SLV2`), `RiskScale=0.50`, `MaxOwnSlots=1` (`MinNotional <= $10` if applicable or default SLV4 filter). Tests whether negative-carry squeeze breakouts turn net-positive without entry taker slippage/cost.
2. **`S6B2_S5A_CS_MOM_4H` (`SLV11_CS_MOM_4H`):** Cross-sectional 4h BTC-relative leader Long / laggard Short (`|altRet24h - btcRet24h| >= 6%`, `ER20 >= 0.25`, `Vol24h >= $30M`, `TopN=80`, `MinNotional <= $10`, passive `LIMIT 4h`, Chandelier `1.5/2.5*ATR`, `MaxHold 96h`, `RiskScale=0.50`, `MaxOwnSlots=1`, `ReserveCoreSlots=1`).
3. **`S6B3_S5A_VOLEXP_4H` (`SLV12_VOLEXP_4H`):** Volatility compression -> expansion breakout `4h` (`prior ATR7/ATR28 <= 0.85`, `RVOL20 >= 1.5`, `Donch12` breakout aligned with `EMA50` & BTC 4h regime, `Vol24h >= $30M`, `TopN=80`, `MinNotional <= $10`, passive `LIMIT 4h`, Chandelier `1.5/2.5*ATR`, `MaxHold 96h`, `RiskScale=0.50`, `MaxOwnSlots=2`, `ReserveCoreSlots=1`).
4. **`S6B4_S5A_SLV2_SL10`:** Evidence-backed widening of `SLV2` stop-distance cap from `8% -> 10%` on `S5A` (Stage 5 `SLCapBand` telemetry showed `SLV2 08-10%` passive signals had `+60.7 bps @4h` and `+45.8 bps @24h`, unlike `SLV3` `-53.3 bps @24h`).

**Stage 6B PASS Criteria (`1.75×` & `2.50×`):**
- **PASS:** Lifts portfolio Net PnL (`> +$370.79`) OR cuts 2023 loss meaningfully (`> -$30.00`) while maintaining/improving Sharpe (`>= 1.21`), Worst DD (`<= 31.5%`), and DD95 (`<= 37.5%`), with positive companion standalone `PF > 1.08` (for `S6B1..S6B3`) or positive net `SLV2` delta (for `S6B4`) across BOTH `1.75×` and `2.50×` stress without cannibalizing `S5A`.
- **KILL:** Otherwise.


### Verified Stage 6B Results (`2022-01-01..2026-11-30`, `$200`/yr reset + compounding, `--honest --universe=pit`, `N = 449`, `2N = 898`)

| Variant | Stress | Fills | Tr/Day | Net PnL | PF | Worst DD | Stitch DD | DD95 | Sharpe | DSR449 | Extra/Comp Outcome | Verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| `S6B1_S5A_SLV4_LIM4H` | `1.75×` | 1816 | 1.01 | +$292.25 | 1.228 | 27.52% | 32.52% | 43.70% | 1.020 | 20.94% | Comp `289 fills -$16.52 (PF 0.881)` | **KILLED** |
| `S6B2_S5A_CS_MOM_4H` (`SLV11`) | `1.75×` | 2259 | 1.26 | +$293.97 | 1.198 | 31.09% | 34.53% | 46.60% | 0.972 | 17.70% | Comp `746 fills -$19.52 (PF 0.946)` | **KILLED** |
| `S6B3_S5A_VOLEXP_4H` (`SLV12`) | `1.75×` | 2228 | 1.24 | +$267.12 | 1.181 | 40.73% | 43.62% | 49.34% | 0.825 | 10.21% | Comp `751 fills -$95.89 (PF 0.759)` | **KILLED** |
| `S6B4_S5A_SLV2_SL10` | `1.75×` | 1662 | 0.93 | +$289.32 | 1.226 | 32.68% | 32.26% | 45.37% | 0.975 | 18.18% | `SLV2 369 fills +$22.56` (halved vs +$52.83) | **KILLED** |

---

## Stage 7 — Capital Scalability (`$200` vs `$500`), Quarterly Stability, Correlation & Cleanup (`0` New Trials, `N = 449`, `2N = 898`)

### Verified `$200` (`1.75×`) Stage 7 Diagnostics (`evidence/eq200/`)
- **`CORE_SLV6`**: `1553` fills (`0.865/d`), Net `+$341.53`, PF `1.290`, Worst DD `32.74%`, Stitch DD `34.71%`, DD95 `38.65%`, Sharpe `1.128`, DSR449 `28.95%`, Pos Quarters `14/20` (`worstQ -$24.38`, `bestQ +$65.38`, `medQ +$15.28`), daily correlations `corr(SLV2,SLV3)=+0.015`, `corr(SLV2,SLV6)=+0.010`, `corr(SLV3,SLV6)=-0.032`, `MIN_NOTIONAL=1`, `MarginMinNot=0`.
- **`S5A_SLV2_LIM4H_SLV6_MKT`**: `1546` fills (`0.861/d`), Net **`+$370.79`**, PF **`1.315`**, Worst DD **`31.13%`**, Stitch DD **`32.11%`**, DD95 **`36.90%`**, Sharpe **`1.211`**, DSR449 **`35.97%`**, Pos Quarters **`15/20`** (`worstQ -$23.37`, `bestQ +$67.02`, `medQ +$15.78`), daily correlations `corr(SLV2,SLV3)=+0.012`, `corr(SLV2,SLV6)=+0.010`, `corr(SLV3,SLV6)=-0.031`, `MIN_NOTIONAL=1`, `MarginMinNot=0`.
- **`S5B_S5A_DD_THROTTLE`**: `1540` fills (`0.858/d`), Net `+$313.08`, PF `1.304`, **Worst DD `24.37%`**, **Stitch DD `26.54%`**, **DD95 `34.95%`**, Sharpe `1.199`, DSR449 `34.98%`, Pos Quarters `14/20` (`worstQ -$17.79`, `bestQ +$62.64`, `medQ +$11.60`), daily correlations `corr(SLV2,SLV3)=+0.013`, `corr(SLV2,SLV6)=+0.012`, `corr(SLV3,SLV6)=-0.029`, `MIN_NOTIONAL=42`, `MarginMinNot=0`.

### Verified `$500` Scalability (`evidence/eq500/`)
- **`CORE_SLV6`**: `1.00× +$1,055.95 (Sharpe 1.352)` · `1.75× +$859.80 (PF 1.289, Worst DD 33.36%, Sharpe 1.122, posQ 14/20, MIN_NOTIONAL=0)` · `2.50× +$691.43 (Sharpe 0.921)`.
- **`S5A_SLV2_LIM4H_SLV6_MKT`**: `1.00× +$1,119.94 (PF 1.376, Sharpe 1.419, DSR449 55.42%)` · `1.75× +$937.27 (PF 1.315, Worst DD 31.59%, Stitch DD 32.60%, DD95 37.22%, Sharpe 1.210, DSR449 35.84%, ExBestYr +$571.20, posQ 15/20 [worstQ -$59.03, bestQ +$169.15, medQ +$39.12], corr <= 0.013, MIN_NOTIONAL=0)` · `2.50× +$777.99 (PF 1.262, Worst DD 34.31%, Sharpe 1.025, DSR449 21.43%)`.
- **`S5B_S5A_DD_THROTTLE`**: `1.00× +$919.63 (Worst DD 22.00%, Sharpe 1.336)` · `1.75× +$772.97 (PF 1.297, Worst DD 24.73%, Stitch DD 29.61%, DD95 35.56%, Sharpe 1.167, posQ 15/20 [worstQ -$49.62], MIN_NOTIONAL=0)` · `2.50× +$670.80 (PF 1.256, Worst DD 26.69%, Sharpe 1.024)`.
