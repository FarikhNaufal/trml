# PREREG · Riset Putaran 2: Multi-TF Watch → `LIMIT` Maker Entry + Asymmetric Exit (`2024–2026`), 13 Desember 2026

Dibekukan **sebelum** pembuatan skrip dan eksekusi run simulasi pertama di atas `f7a8a8b` (`main`). Parameter tidak boleh diubah setelah melihat hasil.

---

## 1. Apa yang Dipelajari dari Putaran 1 (`2026-12-13_lowtf_maker_alpha`)

Putaran 1 menguji 6 kandidat TF kecil berbasis `LIMIT` maker (`RS30_*`, `SQZ30_*`, `FADE15_*`). Seluruhnya gugur, tetapi memberikan **4 temuan mekanis pasti**:
1. **`LIMIT` maker & kelayakan US\$200 bekerja baik:** fill rate `95,8%–96,9%`, penolakan `minNotional`/`minQty` hanya `1,31%–7,19%`, dan kerugian `RS30_S` menyusut **57%** dibanding `A30` MARKET (`−0,0644R → −0,0272R` di `1,75×`, laba kotor **`+US\$50,29` / `+0,0192R`** di `1,0×`).
2. **Batas waktu `MaxHold = 24h` memotong pemenang terlalu dini:** pada `RS30_S`, **`901` dari `3.098` transaksi (29%)** dipaksa keluar lewat `TIME_STOP_MAX_HOLDING` pada profit rata-rata cuma `+0,6887R` — tepat sebelum tren multi-hari berkembang.
3. **Tanpa filter funding, Short altcoin membayar carry mahal (`−US\$14,77` di `RS30_S`):** short koin dengan funding sangat negatif membebani biaya carry dan rawan short-squeeze.
4. **Melawan arah di 15m (`FADE15_*`) dan Long breakout 30m kena *adverse selection* (`GrossR −0,03R s/d −0,09R`):** gerak per trade di 15m/30m terlalu kecil dibanding biaya, sedangkan di portofolio `E0` justru sinyal berbasis struktur **4h → 1h** (`SLV5` `+0,050R` meski MARKET & terblokir standby) serta **1h/2h** (`SLV3` `+0,158R`) menghasilkan profit bersih positif.

**Hipotesis inti Putaran 2:** Mempertahankan entry pasif **`LIMIT` maker** + menggeser sinyal ke struktur **Multi-TF (`4h Watch → 1h/30m LIMIT` & `1h Trend Cross LIMIT`)** + menerapkan **exit asimetris (`StaleLoss = 18h/24h` memotong trade merugi lebih awal, `MaxHold = 96h/120h` + Chandelier membiarkan pemenang berjalan)** + filter funding kausal (`fr >= -0,0002` untuk Short, `fr <= +0,0005` untuk Long) akan menaikkan ekspektasi kotor cukup jauh di atas biaya sambil menghasilkan jauh lebih banyak transaksi daripada `E0` saat berdiri sendiri maupun sebagai pendamping.

---

## 2. Status Data, Biaya, & Akuntansi Trial

| Item | Nilai |
|---|---|
| Rentang uji | `2024-01-01 .. 2026-11-30` (3 irisan kalender: 2024, 2025, 2026 Jan–Nov) |
| Status data | **TERPAKAI (burned)** — setiap kandidat lolos bersifat **eksploratif** untuk uji portofolio slot-bersama & validasi forward dry-run |
| Modal & compounding | Mulai **US\$200** per irisan kalender, compounding di dalam irisan |
| Engine & friksi | Runner & `SimBroker` TRML (`--honest --universe=pit --deterministic`) pada **`1,0×`, `1,75×`, `2,5×`** |
| **Anggaran trial (N jujur)** | Baseline `395` (dari `2026-12-13_lowtf_maker_alpha`) + **`6` kandidat baru = `N = 401`**, uji sensitivitas **`2N = 802`** |

---

## 3. Aturan Persis 6 Kandidat (Tanpa Optimasi Pasca-Hasil)

### Universe & Aturan Portofolio Bersama
- **Universe PIT harian (00:00 UTC):** pilih maksimal **60** altcoin USDT perp (non-`BTCUSDT`), usia listing `>= 180 hari`, volume kuotasi 24 jam (`96` bar `15m` selesai sebelumnya) `>= US\$25 juta`. Tie: volume tertinggi, lalu simbol naik.
- **Sizing & batas slot (`SimBroker`):** `0,5%` ekuitas per entry (`RiskPerTradePct=0.005`), leverage `5×`, max margin/slot `30%`, buffer `90%`, max `5` posisi aktif, max `3` entry/siklus, `1` posisi per simbol, cooldown `6 jam` pasca-close, breaker harian `-3%`, mingguan `-10%`, `EntryOrderType="LIMIT"`, `MaxEntryRepegAttempts=2`, `MaxEntryRepegDriftPct=0.0025`, settle akhir irisan `WINDOW_END_SETTLE`.
- **Filter funding kausal:** gunakan `GetFundingRateStrict(sym, at - 1ms, 10h)`; bila sampel tersedia, **Short wajib `fr >= -0,0002`** dan **Long wajib `fr <= +0,0005`**.

### Kandidat 1 & 2 — `P1H_S` & `P1H_L` (4h Trend Watch → 1h Pullback LIMIT + Asymmetric Exit, tanpa Standby Lock)
- **Watch 4h** (`>= 60` bar 4h selesai `<= at`):
  - `P1H_S`: BTC 4h regime valid & `!= BTCRegimeBull`, `ER20_4h >= 0,22`, `EMA20_4h < EMA50_4h`, `Close_4h < EMA20_4h`.
  - `P1H_L`: BTC 4h regime valid & `!= BTCRegimeBear`, `ER20_4h >= 0,22`, `EMA20_4h > EMA50_4h`, `Close_4h > EMA20_4h`.
- **Trigger 1h** (pada penutupan `:00` UTC, `>= 60` bar 1h selesai `<= at`):
  - `EMA20_1h < EMA50_1h` (Short) atau `EMA20_1h > EMA50_1h` (Long), `NATR_1h = ATR14_1h / Close` di `[0,004 .. 0,055]`, `RVOL20_1h >= 1,0`.
  - Dalam 3 bar 1h sebelum bar pemicu (`last-3 .. last-1`): minimal 1 bar menyentuh `EMA20_1h` (Short: `High >= 0,998*EMA20`; Long: `Low <= 1,002*EMA20`) dan tidak ada bar yang tutup menembus `EMA50_1h` (Short: `Close <= EMA50`; Long: `Close >= EMA50`).
  - Bar pemicu `k`: Short `Close < Low[k-1] && Close < EMA20_1h && Close < Open`; Long `Close > High[k-1] && Close > EMA20_1h && Close > Open`.
- **Order & Exit:** `LIMIT @ Close`, `LimitTTL = 2h`, `SL = max(1,8*ATR1h, dist_maxHi3/minLo3 + 0,4*ATR1h)` (min `1,0%`, max `8,0%`), Chandelier `3,0*ATR1h`, **`StaleLoss = 18h`**, **`MaxHold = 96h`**. Prioritas: `ER20_4h * RVOL20_1h`.

### Kandidat 3 & 4 — `EMA1H_S` & `EMA1H_L` (1h EMA12/36 Cross Trend LIMIT + Asymmetric Exit)
- Pada penutupan `:00` UTC (`>= 210` bar 1h selesai `<= at`):
  - `EMA1H_S`: `ER20_1h >= 0,25`, `Close < EMA200_1h`, `EMA12_1h` cross ke bawah `EMA36_1h`.
  - `EMA1H_L`: BTC 4h regime valid & `!= BTCRegimeBear`, `ER20_1h >= 0,22`, `Close > EMA200_1h`, `EMA12_1h` cross ke atas `EMA36_1h`.
- **Order & Exit:** `LIMIT @ Close`, `LimitTTL = 3h`, `SL = 2,8*ATR1h` (min `1,0%`, max `8,0%`), Chandelier `2,8*ATR1h`, **`StaleLoss = 24h`**, **`MaxHold = 120h`**. Prioritas: `log10(vol24) * max(1, RVOL20_1h)`.

### Kandidat 5 — `RS1H_S` (4h Downtrend + 1h Relative Strength Laggard Short, LIMIT + Asymmetric Exit)
- **Watch 4h:** `EMA20_4h < EMA50_4h` dan `Close_4h < EMA20_4h`.
- **Trigger 1h** (`>= 120` bar 1h selesai `<= at`): return relatif 6 jam vs BTC (`(altClose/altClose[k-6]-1) - (btcClose/btcClose[k-6]-1)` dibagi `ATR14_1h / altClose`) `<= -1,5`, `ER20_1h >= 0,25`, `EMA12_1h < EMA36_1h < EMA100_1h`, `Close < EMA12_1h`, `Close < prevClose_1h`.
- **Order & Exit:** `LIMIT @ Close`, `LimitTTL = 2h`, `SL = 2,5*ATR1h` (min `1,0%`, max `8,0%`), Chandelier `3,0*ATR1h`, **`StaleLoss = 18h`**, **`MaxHold = 96h`**. Prioritas: `|relZ|`.

### Kandidat 6 — `RS30_4H_S` (4h Downtrend Watch → 30m Pullback Rejection Short, LIMIT + Asymmetric Exit)
- **Watch 4h:** BTC 4h regime valid & `!= BTCRegimeBull`, `ER20_4h >= 0,22`, `EMA20_4h < EMA50_4h`, `Close_4h < EMA20_4h`.
- **Trigger 30m** (pada `:00` / `:30` UTC, `>= 60` bar 30m selesai `<= at`): `EMA20_30m < EMA50_30m`, `RVOL20_30m >= 1,2`, 3 bar 30m sebelumnya menyentuh `>= 0,998*EMA20_30m` tanpa close `> EMA50_30m`, bar pemicu `Close < Low[k-1] && Close < EMA20_30m && Close < Open`.
- **Order & Exit:** `LIMIT @ Close`, `LimitTTL = 90m`, `SL = max(2,0*ATR1h, (maxHi3_30m - Close) + 0,5*ATR1h)` (min `1,0%`, max `8,0%`), Chandelier `3,0*ATR1h`, **`StaleLoss = 18h`**, **`MaxHold = 96h`**. Prioritas: `ER20_4h * RVOL20_30m`.

---

## 4. Kriteria Lolos & Gugur (`1,75×`, Modal US\$200, `--honest`)

Kandidat **LOLOS (eksploratif untuk uji portofolio & forward dry-run)** hanya bila memenuhi **SEMUA** syarat:
1. Total fill 2024–2026 `>= 250`.
2. Net `R/trade > +0,03R` dan `Net PF > 1,05` pada `1,75×`.
3. Net `R/trade > 0` pada `2,5×`.
4. Net PnL positif di `>= 2` dari 3 tahun **dan** tetap positif sesudah membuang tahun terbaik.
5. Worst slice MTM MaxDD `<= 30%`.
6. Penolakan sizing (`MIN_NOTIONAL` + `MIN_QTY`) `<= 15%`.
7. Dilaporkan pula korelasi harian vs `E0`, bootstrap blok 7 hari (`5.000` sampel, Bonferroni `0,05/12`), serta simulasi kombinasi return harian dengan `E0` bagi kandidat yang lolos.
