# PREREG · Uji Copot-Pasang Filter (*Filter Ablation*) `ER20` & `BTC Regime` vs `S5A`

Tanggal pra-registrasi: **2026-12-16**  
Commit dasar: `47cc784` (`main`, tanpa modifikasi kode produksi maupun `.env`)  
Protokol acuan: [TRML Research Protocol](../../.agents/skills/research-protocol/SKILL.md)

---

## 1. Status Data, Model Biaya, & Akuntansi Trial

- **Rentang & mode data:** Binance USD-M Perpetual Futures PIT `2022-01-01 .. 2026-11-30` (`59` bulan, warmup `125` hari pra-window agar `4h EMA200` dan `BTC 1d EMA50` konvergen penuh):
  1. **Mode Annual:** 5 irisan kalender terpisah (`2022`, `2023`, `2024`, `2025`, `2026` s/d Nov) dengan reset modal **`\$200`** per tahun dan *compounding* di dalam irisan.
  2. **Mode Continuous:** 1 simulasi kontinu 59 bulan (`2022-01-01 .. 2026-11-30`) dari modal awal **`\$200`** tanpa reset tahunan.
- **Status data historis:** Seluruh jendela futures **`2020-01 .. 2026-11`** berstatus **TERPAKAI (*BURNED*)**. Hasil eksperimen ini semata-mata berfungsi sebagai **uji eliminatif & parsimony (penyederhanaan struktur)** — **BUKAN** bukti Out-of-Sample (OOS) sejati. Data spot `2017–2019` tetap `LOCKED`. Satu-satunya bukti OOS bersih adalah *Forward Dry-Run*.
- **Anggaran & akuntansi trial (`N jujur`):**
  - Baseline sebelumnya (Smart Engine Lab 15 Des 2026): **`N = 449`** (`2N = 898`).
  - Eksperimen ini menambah **3 varian baru** (`A1`, `A2`, `A3`; sementara `A0` adalah kontrol beku `S5A` tanpa parameter baru) → **`N jujur = 452`**, sensitivitas **`2N = 904`**.
- **Model biaya & eksekusi:** `--honest --universe=pit --deterministic`, modal `\$200`, `RISK_PER_TRADE_PCT=0.010`, `ACCOUNT_LEVERAGE=5.0`, pita friksi **`1.0×`**, **`1.75×`** (acuan utama ketahanan hidup), dan **`2.5×`**.
- **Ekspektasi realistis live:** Seluruh angka Sharpe/CAGR backtest pada data *burned* harus dipotong kira-kira **setengah (`~50%`)** sebagai ekspektasi realistis di pasar nyata.

---

## 2. Hipotesis & Alasan Ekonomi

1. **Masalah penumpukan filter (*collinear stacking*):**
   Pada konfigurasi `S5A` (`SLV2 LIMIT 4h` + `SLV3 LIMIT 4h` + `SLV6 MARKET`), tiga sleeve aktif menumpuk beberapa filter tren yang saling berkorelasi tinggi:
   - `SLV2` (`4h Long`): `EMA12/36 cross` + `Close > EMA200` + `ER20 >= 0.20` + `BTC 4h ≠ BEAR` (`EMA50/200 + ER20 >= 0.25`).
   - `SLV3` (`2h Short`): `EMA12/36 cross` + `Close < EMA200` + `ER20 >= 0.25`.
   - `SLV6` (`8h Long`): `EMA20 > EMA50` + `Close > Donchian20 High` + `ER20 >= 0.25` + `BTC 1d > EMA50`.
2. **Kontradiksi matematis `EMA Cross` vs `ER20`:**
   `EMA12/36 cross` baru terjadi sesaat setelah periode konsolidasi atau pembalikan arah, padahal `Efficiency Ratio (ER20)` justru rendah ketika harga baru keluar dari konsolidasi. Memasang gerbang keras `ER20 >= 0.20/0.25` di atas `EMA cross` berpotensi membuang sinyal awal tren yang sah, sementara `BTC 4h BEAR` hanya aktif ~10–17% waktu (`CHOP` 62–69% waktu).
3. **Pertanyaan riset:**
   Tanpa mengubah angka parameter lain (*zero tuning*), apakah mencopot `ER20` dan/atau `BTC Regime` meruntuhkan performa (membuktikan filter tersebut memang memberi nilai nyata di `1.75×`) atau justru mempertahankan/memperbaiki performa (membuktikan filter tersebut redundan)?

---

## 3. Empat Skenario Tetap (Aturan Persis, 0 Parameter Tuning)

Seluruh varian mewarisi `backtest.env` dengan `SLV2=true` (`LIMIT 4h`), `SLV3=true` (`LIMIT 4h`), `SLV6=true` (`MARKET`, `RiskScale=0.50`, `MaxOwnSlots=2`, `ReserveCoreSlots=1`), `SLV4=false`, `SLV5=false`, tanpa `DD Throttle`, `MaxSlots=6`, `MaxDirectionalSlots=5`, `MaxEntriesPerCycle=3`:

| ID Varian | Trial # | `ER20` Gate (`SLV2 / SLV3 / SLV6`) | `BTC Regime` Gate (`SLV2 4h ≠ BEAR` & `SLV6 1d > EMA50`) | Peran |
|---|---:|---|---|---|
| **`A0_CTRL_S5A`** | — *(kontrol)* | Aktif (`0.20 / 0.25 / 0.25`) | Aktif (`true` / `true`) | Pembanding beku (`S5A`) |
| **`A1_NO_ER20`** | `450` | **Mati (`0 / 0 / 0`)** | Aktif (`true` / `true`) | Isolasi dampak `ER20` |
| **`A2_NO_BTC_REGIME`** | `451` | Aktif (`0.20 / 0.25 / 0.25`) | **Mati (`false` / `false`)** | Isolasi dampak `BTC Regime` |
| **`A3_NO_ER20_NO_BTC`** | `452` | **Mati (`0 / 0 / 0`)** | **Mati (`false` / `false`)** | Copot keduanya sekaligus |

*Catatan struktural:* `SLV3` tidak memakai filter BTC secara langsung, sehingga perubahan hasil `SLV3` pada `A2_NO_BTC_REGIME` mencerminkan efek pergeseran slot/kompetisi portofolio dari `SLV2`/`SLV6`. Hal ini wajib diaudit per sleeve di `RESULTS.md`.

---

## 4. Kriteria Eliminasi & Lolos (Ditetapkan Sebelum Run Pertama)

Evaluasi utama pada friksi **`1.75×`** (baik mode **Continuous** maupun **Annual**). Untuk 3 perbandingan berpasangan terhadap `A0_CTRL_S5A` (Bonferroni `k = 3`), selisih harian pada *paired circular block bootstrap* dianggap signifikan statistik hanya jika **`p < 0.0167`** (`0.05 / 3`); jika tidak, wajib dilabeli **eksploratif**.

### A. Kriteria "Filter Terbukti Berguna" (Ablasi **GUGUR** — Pertahankan Filter)
Filter yang dicopot dianggap **terbukti memberi perlindungan nyata** jika pencopotannya memenuhi salah satu kondisi gagal berikut pada `1.75×`:
1. Net PnL portofolio turun **`> 10%`** atau Sharpe turun **`> 0.08`** dibanding `A0_CTRL_S5A` (di mode Continuous atau Annual); **ATAU**
2. `Max MTM DD` atau `DD95 MTM` memburuk **`> +3.0` poin persen** dibanding `A0_CTRL_S5A`; **ATAU**
3. Kalah Net PnL dari `A0_CTRL_S5A` di **`>= 3 / 5`** irisan tahunan (`2022..2026`); **ATAU**
4. Jumlah hari rugi berat (`daily_return <= -3.0%`) melonjak **`>= +35%`** dibanding `A0_CTRL_S5A` tanpa kompensasi kenaikan return yang sepadan.

### B. Kriteria "Filter Diduga Redundan" (Ablasi **LOLOS Eliminasi** → Kandidat *Shadow Dry-Run*)
Suatu penyederhanaan dianggap layak masuk tahap **audit bayangan pasif (*Shadow Dry-Run*)** — **BUKAN** untuk mengubah `.env` live `farikh` secara langsung dari data *burned* — hanya jika seluruh syarat berikut terpenuhi pada `1.75×` (mode Continuous maupun Annual):
1. Net PnL dan Sharpe **`>= 95%`** dari `A0_CTRL_S5A` di `1.75×`, serta tetap menghasilkan Net PnL **positif** di `2.50×`;
2. `Max MTM DD` dan `DD95 MTM` tidak lebih buruk dari **`A0_CTRL_S5A + 2.0` poin persen**;
3. Subtotal Net PnL periode sulit **`2022–2023`** tidak lebih buruk **`> \$15`** dibanding `A0_CTRL_S5A`;
4. Penolakan `MIN_NOTIONAL` tetap **`<= 2%`** dari total order yang disubmit;
5. Wajib disertai audit **per sleeve** (`SLV2`, `SLV3`, `SLV6`) untuk memeriksa apakah filter membantu satu sleeve tetapi merugikan sleeve lain.

---

## 5. Aturan Kebersihan & Integritas
- Seluruh kompilasi dan eksekusi dilakukan di sandbox terisolasi `/tmp/trml-filter-ablation/` menggunakan salinan APFS CoW (`cp -c` / `cp -cR`), bukan hardlink/symlink ke `data/backtest/`.
- File terlacak Git di workspace utama, `backtest.env`, `.env`, `data/backtest/backtest.db`, dan server `farikh` **tidak boleh disentuh**.
- Setelah run pertama dimulai, Bagian 1–4 `PREREG.md` ini **tidak boleh diubah** (hanya boleh ditambah catatan tanggal di bagian akhir jika ada penemuan anomali teknis).
