# PREREG — Audit Ekonomi Sinyal Ditolak & Uji Diagnostik SLV3 Delayed Confirmation (1-Bar)

- **Tanggal Pra-Registrasi:** `2026-12-12` (ditulis dan dikunci sebelum menjalankan simulasi offline pertama)
- **Aturan Protokol:** `.agents/skills/research-protocol/SKILL.md`
- **Lingkup Isolasi:** Seluruh skrip dan output berada di folder gitignored `research_notes/2026-12-12_rejected_signals_audit/`. File `.env`, `backtest.env`, `data/backtest/backtest.db` (`SaveToDB=false`), source code TRML, dan VPS `farikh` tidak disentuh.

---

## 1. Tujuan & Hipotesis yang Didaftarkan

1. **Mengatasi *selective labels problem* pada keputusan penolakan TRML (Proyek C):**
   - Mengukur outcome ekonomi nyata (`fill rate`, `48h MFE/MAE`, `Win Rate`, `Net Avg R`, `Total Net R`, `Profit Factor`) dari kandidat yang ditolak pada replay kanonik baseline Farikh (`ER20=0,25`, SL cap `8%`, `SLV4_RISK_SCALE=0,50`, `SLV5_RISK_SCALE=0,25`, modal `\$200`):
     - **`SL_DISTANCE_CAP_EXCEEDED`** dipecah per sleeve (`SLV2/3/4/5`) dan per pita jarak SL awal (`8–10%`, `10–15%`, `>15%`), termasuk seberapa sering tetap tidak bisa di-size karena batas leverage `5×` (`LEVERAGE_SAFE_SL_GUARD` `16%`) atau `MIN_NOTIONAL` Binance.
     - **`STANDBY_MAX_OWN_SLOTS_REACHED`** (antrian peluang SLV5 saat slot SLV5 sudah penuh).
     - **Penolakan slot/siklus portofolio lain** (`MAX_SLOTS_REACHED`, `MAX_DIRECTIONAL_SLOTS_REACHED`, `MAX_CYCLE_CAP_REACHED`, `SLEEVE_MAX_OWN_SLOTS_REACHED`).
2. **Satu hipotesis baru — `SLV3 Delayed Confirmation 1-Bar` (1 keluarga hipotesis):**
   - Definisi beku: pada bar 2h `t`, simbol lolos semua filter `SLV3` (`Vol24h >= \$25M`, `Age >= 180d`, bearish EMA12/36 cross di bawah EMA200, funding valid) tetapi ditolak **hanya** oleh `SLV3_LOW_ER20` (`ER20 < 0,25`). Pada bar 2h berikutnya `t+1` (tanpa gap): `ER20 >= 0,25`, `EMA12 < EMA36`, `Close < EMA200`, `Vol24h >= \$25M`, simbol tidak sedang aktif, dan SL `<= 8%` lolos sizing modal `\$200`.
   - Hipotesis: sebagian tren turun baru melewati `ER20 = 0,25` satu candle sesudah persilangan EMA, sehingga menunda konfirmasi 1 bar bisa menambah frekuensi SLV3 tanpa menurunkan ambang `ER20 = 0,25` ke wilayah chop.

---

## 2. Akuntansi Percobaan (`N`) & Status Data

- **Trial baru didaftarkan:** `1` keluarga hipotesis (`SLV3 Delayed Confirmation 1-Bar`), sementara pengukuran bucket penolakan lain bersifat audit diagnostik atas filter yang sudah ada.
- **Total percobaan historis:** `N = 381` (patokan sebelumnya `380 + 1`; sensitivitas konservatif `2×N = 762`).
- **Data & Pengirisan:** **6 irisan kalender PIT (`2022`, `2023`, `2024`, `2025`, `2026h1`, `2026h2`)**, total 59 bulan (`2022-01-01 .. 2026-11-30`), `15m`, `--honest`, `--universe=pit`, `DynamicUniverse=true`, `WarmupBars=200`, modal `\$200`/irisan.
- **Status Data:** **TERPAKAI (*BURNED*)**. Seluruh data futures `2020–2026` sudah pernah dipakai riset sebelumnya; hasil ini bersifat **diagnostik & penyaringan hipotesis**, bukan bukti OOS final. Data Binance spot `2017-08-01 .. 2019-12-31` tetap terkunci dan tidak disentuh.

---

## 3. Tingkat Friksi & Aturan Keputusan (Dikunci Sebelum Run)

Semua simulasi per-kandidat diukur pada friksi **`1,0×`**, **`1,75×` (patokan utama)**, dan **`2,5×`**:

1. **Bucket penolakan (`SL_DISTANCE_CAP_EXCEEDED`, `STANDBY_MAX_OWN_SLOTS_REACHED`, penolakan slot lain):**
   - Bila *standalone net expectancy* di friksi **`1,75×` `<= +0,00R`** → **KEEP FILTER** (terbukti secara empiris bahwa filter melindungi modal).
   - Bila positif bermakna (`> +0,03R` di `1,75×` dengan jumlah trade memadai) → catat sebagai kandidat investigasi portofolio penuh ber-PREREG (belum otomatis dipakai).
2. **`SLV3 Delayed Confirmation 1-Bar`:**
   - **LOLOS ke tahap uji portofolio penuh (--honest) HANYA JIKA seluruhnya terpenuhi:**
     1. *Standalone net expectancy* pada friksi **`1,75×`** jelas positif across `2022–2026h2` (dan masih positif di `2,5×`),
     2. Hasil gabungan **`2022–2023`** tidak negatif (`>= 0R`),
     3. Jumlah peluang saat portofolio baseline masih punya **slot bebas** cukup signifikan (bukan mayoritas terblok slot).
   - Bila salah satu gagal → **KILL**. Tidak mencari window `t+2`, `t+3`, atau variasi ambang lain di data yang sama.
