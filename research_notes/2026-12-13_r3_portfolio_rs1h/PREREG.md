# PREREG · Riset Putaran 3: Kompetisi Portofolio `RS1H_S` vs `E0` pada `SimBroker` Bersama (`2022–Nov 2026`), 13 Desember 2026

Dibekukan **sebelum** penulisan skrip simulasi dan eksekusi run pertama di atas `f7a8a8b` (`main`). Tidak ada parameter strategi maupun aturan konfigurasi yang boleh diubah setelah hasil keluar.

---

## 1. Tujuan & Latar Belakang dari Putaran 1 & 2

Putaran 1 & 2 telah menyaring 12 kandidat (`N = 401`) pada `2024–Nov 2026`:
- `15m` dan `30m` pada fee standard USDT-M terbukti kalah biaya bahkan dengan `LIMIT` maker dan exit asimetris `96h` (`RS30_4H_S`: `−0,0529R` pada `1,75×`).
- Long TF `1h` (`P1H_L`, `EMA1H_L`) merugi `−0,0950R` s/d `−0,1209R` pada `1,75×`.
- Satu-satunya kandidat TF `<= 1h` yang lolos friksi `1,0×`, `1,75×`, dan `2,5×` serta positif di seluruh 3 tahun (`2024/2025/2026`) adalah **`RS1H_S`** (`2.347` fill / `2,20`/hari, `+0,0410R`/trade, `PF 1,074` pada `1,75×`), namun gagal memenuhi batas drawdown PREREG Putaran 2 (`worst DD 37,5% > 30%`, korelasi harian `+0,573` dengan `E0`, melemah saat `BTC_BEAR` di `−0,022R`).

**Pertanyaan Putaran 3 (wajib dijawab di `SimBroker` bersama, bukan blend pengembalian harian):**
1. Apakah penambahan **`RS1H_S`** ke mesin `E0` (`SLV2–SLV5`) **sungguh menaikkan trade/day dan kualitas risk-adjusted portofolio** setelah berebut slot, margin, directional cap, dan modal US\$200 secara nyata?
2. Apakah **`RS1H_S` memakan jatah entry `SLV2/SLV3`** (kanibalisasi slot/margin), dan apakah pembatasan rezim non-bear (`BTC4h != BEAR`) serta swap `SLV4` memperbaiki DD dan Sharpe across full **59 bulan (`2022–Nov 2026`)**?
3. Bagaimana performa **`RS1H_S_NB`** berdiri sendiri (`P4`) melintasi rezim brutal 2022–2023 s/d 2026?

---

## 2. Status Data, Model Biaya, & Akuntansi Trial

| Item | Nilai |
|---|---|
| Rentang uji | `2022-01-01 .. 2026-11-30` (`59` bulan dalam `5` irisan kalender: 2022, 2023, 2024, 2025, 2026 Jan–Nov) |
| Status data | **TERPAKAI (burned)** — seluruh periode `2022–2026` sudah pernah dibuka; hasil tetap harus diperlakukan eksploratif & butuh konfirmasi forward dry-run |
| Modal & compounding | **US\$200** di awal setiap irisan kalender, compounding di dalam irisan; kurva gabungan 59 bulan dihitung dari return harian *stitched* (`base US$200`) |
| Engine & friksi | `ReplayEngine` + `SimBroker` (`--honest --universe=pit --deterministic`) pada **`1,0×`**, **`1,75×`**, **`2,5×`** |
| **Anggaran trial (N jujur)** | Baseline **`401`** (Putaran 1–2) + **`4`** varian konfigurasi baru (`P1–P4`) = **`N = 405`**, uji sensitivitas **`2N = 810`** |

---

## 3. Spesifikasi Persis `RS1H_S` & 5 Konfigurasi Kompetisi

### Aturan Persis `RS1H_S` (Identik Putaran 2, di dalam `ReplayEngine`)
- **Universe PIT & likuiditas (`:00` UTC setiap penutupan 1h):** altcoin USDT perp (non-`BTCUSDT`), usia listing `>= 180` hari (`IsSymbolMature`), quote volume 24h (`24` bar `1h` selesai) `>= US\$25 juta`, maksimal **Top 60** volume tertinggi per siklus 1h, dan filter spread/snapshot `BuildSymbolSnapshot` identik `E0`.
- **Watch 4h** (`>= 60` bar `4h` selesai `<= simClose`): `EMA20_4h < EMA50_4h && Close_4h < EMA20_4h`.
- **Filter rezim BTC opsional (`RS1HBlockBTCBear`):** bila aktif, wajib `btcRegimeValid && btcRegime != BTCRegimeBear`.
- **Filter funding kausal:** `GetFundingRateStrict(sym, simTime - 1ms, 10h)`; bila tersedia, wajib `fr >= -0,0002`.
- **Trigger 1h** (`>= 120` bar `1h` alt & `>= 10` bar `1h` BTC):
  - `relZ = ((altClose/altClose[k-6] - 1) - (btcClose/btcClose[k-6] - 1)) / (ATR14_1h / altClose) <= -1,5`
  - `ER20_1h >= 0,25`, `EMA12_1h < EMA36_1h < EMA100_1h`, `Close_1h < EMA12_1h`, `Close_1h < Close_1h[k-1]`.
- **Prioritas ranking:** `|relZ|` menurun, tie simbol naik (`a.Symbol < b.Symbol`).
- **Eksekusi & proteksi:**
  - `EntryOrderType = "LIMIT"` di `Close_1h`, `LimitTTL = 2h`, parameter repeg mengikuti `SimBrokerConfig` beku `E0`.
  - `SL = 2,5 × ATR14_1h` (dibulatkan & dijaga rentang `[1,0%, 8,0%]` oleh `BuildSafeDecimalOrderIntentWithReason`), `DisableTakeProfit = true`.
  - `StrategyExitProfile`: `TrailingEnabled = true`, `ChandelierTrailing = true`, `TrailingActivateATR = 0`, `TrailingDistanceATR = 3,0`, `StaleLossExitDuration = 18h`, `MaxHoldingDuration = 96h`.
  - Cooldown pasca-close simbol untuk `RS1H_S`: `6 jam`.
- **Urutan prioritas di dalam `ReplayEngine`:**
  - Pada setiap penutupan `1h` (`:00` UTC), `evaluateDuoAtBarClose` mengeksekusi **seluruh `SLV2/SLV3/SLV4/SLV5` lebih dulu** sesuai urutan resmi.
  - **`evaluateRS1HAfterBase` hanya dijalankan setelahnya** memakai sisa kuota `MaxEntriesPerCycle`, sisa `MaxSlots`, sisa `MaxDirectionalSlots`, sisa `availBal`, status simbol aktif, dan daily/weekly/peak breaker yang sama. `RS1H_S` tidak dihitung sebagai `baseSlots` untuk membungkam standby `SLV5`.

### 5 Konfigurasi yang Diuji (`backtest.env` `E0` SHA-256 `75fea03b03a0ed9312b5ad461ee1a92c85a66ebf4e79969ae08a5fd1733a10d7`)

| ID | Deskripsi | `SLV2/SLV3/SLV5` | `SLV4` | `RS1H_S` | Filter BTC `RS1H_S` | Risk/Trade `RS1H_S` | Own Cap `RS1H_S` |
|---|---|---|---|---|---|---|---|
| **`E0_BASE`** | Kontrol resmi `E0` | ON (`1,0×/1,0×/0,50×`) | ON (`1,0×`) | OFF | — | — | — |
| **`P1_E0_PLUS_RS1H`** | `E0` + `RS1H_S` penuh | ON | ON | **ON** | Tidak blok `BTC_BEAR` | **0,35%** (`0,35×` base `1,0%`) | 3 |
| **`P2_E0_PLUS_RS1H_NB`** | `E0` + `RS1H_S` Non-Bear | ON | ON | **ON** | **Blok `BTC_BEAR`** | **0,35%** (`0,35×` base `1,0%`) | 3 |
| **`P3_SWAP_SLV4_RS1H_NB`** | Swap `SLV4` → `RS1H_S` Non-Bear | ON | **OFF** | **ON** | **Blok `BTC_BEAR`** | **0,35%** (`0,35×` base `1,0%`) | 3 |
| **`P4_RS1H_NB_ONLY`** | Standalone `RS1H_S` Non-Bear | **OFF** | **OFF** | **ON** | **Blok `BTC_BEAR`** | **0,50%** (`0,50×` base `1,0%`) | 5 |

*(Catatan: `E0` memakai `INITIAL_EQUITY=200.0`, `RISK_PER_TRADE_PCT=0.010`, `MAX_SLOTS=6`, `MAX_DIRECTIONAL_SLOTS=5`, `MAX_ENTRIES_PER_CYCLE=3`, `ENTRY_REPEG_MAX_ATTEMPTS=2`, `ENTRY_REPEG_MAX_DRIFT_PCT=0.005`, `SLV2/3/4 = 1,0×`, `SLV5 = 0,50×` sesuai `backtest.env`.)*

---

## 4. Kriteria Lolos & Audit Wajib (`1,75×`, 59 Bulan `2022–Nov 2026`)

Kandidat integrasi portofolio (`P1`, `P2`, `P3`) dinyatakan **LOLOS (layak lanjut menuju uji dry-run bayangan / parity)** bila memenuhi **SEMUA** syarat:
1. **Frekuensi naik nyata:** Total fill & `trades/day` `>` `E0_BASE`, dengan kontribusi fill nyata dari `RS1H_S` (`>= 1.000` trade dalam 59 bulan).
2. **Keunggulan setelah friksi:** Pada `1,75×`, kurva 59-bulan *stitched* memiliki **Sharpe `>` `E0_BASE`** dan **total Net PnL (US\$200/tahun) `>` `E0_BASE`**, serta tetap menghasilkan Net PnL portofolio positif pada `2,5×`.
3. **Pengendalian drawdown:** Stitched MaxDD 59-bulan dan worst slice MTM MaxDD **`<= E0_BASE + 2,0%`** (dan target absolut `<= 35%`; untuk **`P4_RS1H_NB_ONLY`**, syarat standalone ketat: worst slice DD `<= 30%`, `Net PF > 1,08` di `1,75×`, positif di `>= 4` dari `5` tahun & saat tahun terbaik dibuang).
4. **Anti-kanibalisasi `SLV2/SLV3`:** Penurunan jumlah fill `SLV3` dibanding `E0_BASE` `<= 15%` **dan** kontribusi Net PnL tambahan dari `RS1H_S` lebih besar daripada Net PnL `SLV2/SLV3/SLV4/SLV5` yang hilang akibat rebutan slot (`displacement`).
5. **Kontrol statistik:** Dilaporkan uji bootstrap blok berpasangan 7 hari (`5.000` iterasi, ambang Bonferroni `alpha = 0,05 / 8 = 0,00625`), `DSR` pada **`N = 405`** dan **`2N = 810`**, serta pengingat bahwa performa live umumnya hanya **sekitar separuh** Sharpe/CAGR backtest.
