# PREREG — Uji Portofolio `--honest` `SLV3_MIN_ER20` (`0,25` vs `0,22` vs `0,20`) & Diagnostik Volume Scanner vs Evaluator

- **Tanggal Pra-Registrasi:** `2026-12-12` (ditulis dan dikunci sebelum menjalankan backtest pertama)
- **Aturan Protokol:** Mengacu pada `.agents/skills/research-protocol/SKILL.md`.
- **Lingkup Isolasi:** Seluruh file eksperimen dan output ditaruh di folder gitignored `research_notes/2026-12-12_slv3_er20_scanner/`. File `.env`, `backtest.env`, source code TRML, dan VPS `farikh` **tidak disentuh**.

---

## 1. Hipotesis dan Alasan Ekonomi

- Diagnostik read-only funnel SLV3 (`2026-12-11`) menunjukkan `ER20 >= 0,25` menyaring **`86,0%`** cross bearish EMA12/36 pada H2 2026 dan **`77,3%`** pada 2023. Bucket **`ER20 0,20–0,25`** berisi `120` cross di H2 2026 dan `252` cross di 2023.
- **Hipotesis:** Menurunkan `SLV3_MIN_ER20` sedikit ke dataran `0,22` dan `0,20` (masih di atas noise berat `< 0,15`) menangkap tren turun awal yang baru mulai bersih dari fase konsolidasi sebelum `ER20` melewati `0,25`, sehingga meningkatkan frekuensi trade SLV3 tanpa merusak profitabilitas portofolio.
- **Pihak yang berisiko rugi (*failure mode*):** Pada pasar choppy (`ER20 0,20–0,25`), breakout EMA12/36 lebih sering berbalik (whipsaw), sehingga tambahan trade bisa ber-R negatif sekaligus **menggeser trade baseline yang lebih bagus karena keterbatasan slot (`6` slot / `5` searah)**.
- **Bagian Kedua (Read-Only):** Mengukur selisih definisi volume antara scanner (`ticker/24hr` bergulir `>= \$25M`) dan evaluator SLV3 (`12 × 2h` candle tutup `>= \$25M`) pada snapshot Binance saat ini, lalu menghitung berapa simbol di zona pinggir yang lolos logika strategi & sizing modal `\$200`.

---

## 2. Konfigurasi yang Dibandingkan (Anggaran = 2 Varian Baru)

Basis pembekuan mengikuti preset `backtest.env` ditambah profil risk Farikh yang aktif berjalan (`SLV4_RISK_SCALE=0.50`, `SLV5_RISK_SCALE=0.25`, modal `\$200`, `RISK_PER_TRADE_PCT=0.010`, `ACCOUNT_LEVERAGE=5.0`, `MAX_SLOTS=6`):

1. **`BASE_ER25`** (`base_er25.env`): `SLV3_MIN_ER20=0.25` *(kontrol / baseline Farikh)*
2. **`VAR_ER22`** (`var_er22.env`): `SLV3_MIN_ER20=0.22` *(titik tengah dataran)*
3. **`VAR_ER20`** (`var_er20.env`): `SLV3_MIN_ER20=0.20` *(kandidat utama)*

**Anggaran Trial & Akuntansi `N` Jujur:**
- Trial baru yang didaftarkan di PREREG ini: **`2` varian** (`VAR_ER22`, `VAR_ER20`) + `1` baseline kontrol (`BASE_ER25`).
- Mengikuti patokan repo (`N = 373` per `2026-12-11` + run/stress batch ini): gunakan **`--dsr-trials=380`** (dan laporkan sensitivitas `2×N = 760`).

---

## 3. Data dan Status Data

- **Rentang Backtest:** **`2022-01-01` s/d `2026-11-30`** (59 bulan penuh), `15m`, `--universe=pit --honest --offline --compounding --deterministic --unlock-holdout`.
- **Status Data:** **TERPAKAI (*BURNED*)**. Seluruh data futures `2020–2026` sudah pernah dibuka. Oleh karena itu, hasil replay ini bersifat **pengukuran mekanik portofolio & stress uji friksi**, **BUKAN bukti OOS bebas bias**. Jika lolos PREREG, konfirmasi akhir wajib lewat forward / shadow test.
- Data Binance spot `2017-08-01 .. 2019-12-31` yang masih terkunci **tidak disentuh**.

---

## 4. Tingkat Friksi & Pembanding

- Seluruh run dijalankan dengan mode `--honest` dan diuji pada 3 pita friksi lewat `stress --multipliers=1.0,1.75,2.5`:
  - **`1,0×`** dan **`1,25×`** untuk gambaran ekspektasi normal.
  - **`1,75×`** sebagai patokan ketahanan (*survival*) dan syarat kelulusan utama.
  - **`2,5×`** sebagai batas stres ekstrem.
- Perbandingan berpasangan (`cmd/backtest compare`) mengukur delta harian (MBB `block-days=10`), selisih trade, serta identifikasi trade SLV3 yang **bertambah** vs **tergeser slot**.

---

## 5. Kriteria Lolos dan Kriteria Gugur (Dikunci)

### Kriteria LOLOS ke Uji Shadow/Forward (`VAR_ER20` vs `BASE_ER25`)
Semua syarat wajib terpenuhi:
1. **Tambahan Frekuensi Nyata:** Jumlah trade SLV3 di `VAR_ER20` naik minimal **`+15%`** dibanding `BASE_ER25` (setelah memperhitungkan slot).
2. **Keunggulan di Friksi `1,75×`:** Di skenario stress **`1,75×`**, `VAR_ER20` mencatat **Net PnL DAN Sharpe lebih tinggi** daripada `BASE_ER25`, tanpa memperdalam Max MTM Drawdown lebih dari **`2,0` poin persentase**.
3. **Konsistensi Dataran (*Plateau*):** Titik tengah `VAR_ER22` bergerak **searah/monoton** di `1,75×` (tidak memburuk parah lalu mendadak bagus di `0,20`).
4. **Ketahanan Periode Buruk & Multi-Tahun:** Kinerja `2022–2023` tidak memburuk secara material, dan delta berpasangan (`VAR_ER20 - BASE_ER25`) positif di minimal **`3 dari 5` tahun kalender** (`2022..2026`). Jika `p-value` MBB `>= 0,025` (koreksi `0,05/2`), hasil tetap dilabeli **eksploratif**.

### Kriteria GUGUR (`KILL` — pertahankan `ER20 = 0,25`)
- Salah satu syarat 1–4 gagal (mis. pada `1,75×` Net PnL/Sharpe justru turun, DD melebar `> 2,0` pp, trade tambahan di bucket `0,20–0,25` rata-rata minus, atau menggeser trade baseline yang lebih kuat).
- Jika gugur, pertahankan `SLV3_MIN_ER20 = 0,25` tanpa mencari-cari angka lain di data `2022–2026`.

---

## Catatan Tambahan Eksekusi (`2026-12-12`)

- Eksekusi 1 kali jalan penuh 59 bulan (`2022-01-01..2026-11-30`) pada 659 simbol menyebabkan *GC thrashing* RAM ~9 GB tanpa selesai dalam ~20 menit. Mengikuti pola standar repo (`slv6_prereg_202612`), evaluasi dijalankan memakai **6 irisan kalender yang sama persis (`2022`, `2023`, `2024`, `2025`, `2026h1`, `2026h2`)** lewat engine kanonik `--honest --universe=pit` dengan modal awal segar `\$200` per irisan, lalu hasilnya digabungkan (*pooled*) dan dibandingkan berpasangan melintasi seluruh 59 bulan. Aturan, parameter, friksi, maupun kriteria lolos/gugur tidak diubah sedikit pun.
