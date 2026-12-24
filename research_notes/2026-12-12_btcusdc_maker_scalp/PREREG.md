# PREREG — Stage 1 Fast-Fail: `BTCUSDC` / `BTCUSD1` 0% Maker Sweep-Absorption Scalp

- **Tanggal Pra-Registrasi:** 2026-12-12 (sebelum unduh data & sebelum run pertama)
- **Status Riset:** **Stage 1 Exploratory Fast-Fail** (tick `aggTrades`, tanpa kedalaman antrean L2 FIFO; belum merupakan bukti final live).
- **Pemisahan dari TRML:** Dilakukan 100% di folder riset terpisah `research_notes/2026-12-12_btcusdc_maker_scalp/`. Kode bot TRML, `data/backtest/backtest.db`, `.env`, `backtest.env`, data spot `2017–2019` yang terkunci, dan VPS `farikh` **tidak disentuh**.

---

## 1. Hipotesis dan Alasan Ekonomi

Ketika terjadi *sweep* agresif sangat singkat (`5 detik`) searah dengan dominasi volume taker (`>= 75%` satu sisi) dan lonjakan volume `>= 3x` rata-rata `5 menit`, order book jangka sangat pendek terdorong melewati nilai wajar sementara (*micro-dislocation*).

Pihak yang menanggung biaya di sisi seberang adalah trader taker/likuidasi yang tidak sabar membayar *market impact*. Penyedia likuiditas pasif (**limit maker `0%` promo** di `BTCUSDC` / `BTCUSD1`) mencoba menangkap pantulan kecil (`10 / 15 / 20 bps`) sebelum harga menstabil.

Musuh utama hipotesis ini adalah ***adverse selection*** (saat harga memantul cepat order maker kalah antrean sehingga tidak terisi, sementara saat tren lanjut order maker hampir pasti terisi lalu terkena SL taker) dan **ketergantungan promo `0%`**.

---

## 2. Data yang Dipakai

- **Sumber:** Binance Vision publik `data/futures/um/daily/aggTrades/<SYMBOL>/`
- **Periode:** **`2026-12-01` s/d `2026-12-10`** (10 hari penuh)
- **Simbol:**
  - `BTCUSDC` (kandidat utama promo 0% maker, likuiditas tinggi)
  - `BTCUSD1` (pembanding promo 0% maker, likuiditas rendah)
  - `BTCUSDT` (kontrol non-promo, likuiditas tertinggi)
- **Catatan Protokol Data:** Rentang 2026-12 sudah termasuk era pasar terbaru dan berfungsi sebagai **saringan cepat (*fast-fail*)**. Jika Stage 1 lolos, konfirmasi final tetap wajib lewat rekaman L2 depth langsung (Tahap 2) + forward live.

---

## 3. Aturan Strategi Eksak (Dikunci Sebelum Run)

Pada aliran transaksi `aggTrades` kronologis (`is_buyer_maker == true` = taker jual agresif; `false` = taker beli agresif), dengan `tick = 0.1`:

1. **Baseline & Jendela Sinyal:**
   - Jendela pendek: `5 detik` terakhir (`high5s`, `low5s`, `totalQuote5s`, `sellQuote5s`, `buyQuote5s`).
   - Baseline volume adaptif: rata-rata volume per 5 detik selama `5 menit` (`300 detik`) terakhir (`baseline5sQuote = quote300s / 60`). Wajib minimal warmup `5 menit` dan minimal 20 trade di 5 menit terakhir sebelum sinyal boleh muncul.
2. **Pemicu Sinyal (parameter `X` bps):**
   - **Long Fade:** `(high5s - P_sig) / high5s * 10000 >= X`, `sellQuote5s / totalQuote5s >= 0.75`, dan `totalQuote5s >= 3.0 * baseline5sQuote`.
   - **Short Fade:** `(P_sig - low5s) / low5s * 10000 >= X`, `buyQuote5s / totalQuote5s >= 0.75`, dan `totalQuote5s >= 3.0 * baseline5sQuote`.
3. **Penalti Latensi (`200 ms`) & Harga Post-Only:**
   - Order dianggap baru tiba di buku pada `t_live = t_sig + 200ms`.
   - `P_last` = harga trade terakhir sebelum/tepat pada `t_live`.
   - Untuk **Long**: `P_entry = min(P_sig, P_last - 0.1)`. Jika harga pada `t_live` sudah memantul di atas `P_sig * (1 + 0.5*X/10000)`, batalkan setup (`MISSED_LATENCY`).
   - Untuk **Short**: `P_entry = max(P_sig, P_last + 0.1)`. Jika harga pada `t_live` sudah turun di bawah `P_sig * (1 - 0.5*X/10000)`, batalkan setup (`MISSED_LATENCY`).
4. **Model Fill Entry (Dalam `t_live < t <= t_live + 15s`):**
   - **Primary (`STRICT`, wajib untuk keputusan):** Limit BUY terisi hanya jika ada trade `price < P_entry` (tembus min. 1 tick); Limit SELL terisi hanya jika ada trade `price > P_entry`. Harga fill = `P_entry`.
   - **Diagnostik (`TOUCH`, hanya pembanding efek *adverse selection*):** `price <= P_entry` (BUY) / `price >= P_entry` (SELL).
5. **Exit Tetap:**
   - **TP (Maker):** `P_entry * (1 ± X/10000)` (dibulatkan ke tick `0.1`), di mode `STRICT` terisi hanya jika tembus (`price > TP` untuk Long, `price < TP` untuk Short); di mode `TOUCH` pada sentuhan pertama (`>= TP` / `<= TP`). Jika pada candle/tick yang sama memicu TP dan SL, **SL dievaluasi lebih dulu** (konservatif).
   - **SL (Taker):** `P_entry * (1 ∓ X/10000)`, terpicu pada sentuhan pertama (`<= SL` untuk Long, `>= SL` untuk Short), keluar pada `SL * (1 ∓ slipBps/10000)` (`slipBps = 2` basis, `5` stres).
   - **Time-Stop (`300 detik` sejak fill):** Jika belum kena TP/SL setelah `300s`, keluar paksa taker pada harga trade terakhir dengan penalti `slipBps`.
   - Maksimal 1 order pending atau 1 posisi aktif per simbol pada satu waktu; cooldown `30 detik` setelah posisi tertutup.

---

## 4. Anggaran Trial (Dataran 3 Titik — Maksimal 3 Trial)

Tanpa grid search. Hanya menguji 3 titik parameter simetris `(Sweep X bps, TP X bps, SL X bps)`:
1. **`T1_10bps`**: `X = 10 bps`
2. **`T2_15bps`**: `X = 15 bps` *(baseline utama)*
3. **`T3_20bps`**: `X = 20 bps`

---

## 5. Skenario Biaya & Slippage SL (Per Sisi Trade)

| Skenario | Maker Fee | Taker Fee | Slippage SL/TimeStop |
|---|---:|---:|---:|
| **`Promo+BNB (2bps slip)`** *(utama)* | `0.000%` | `0.036%` | `2.0 bps` |
| **`Promo+BNB (5bps stress)`** *(stress)* | `0.000%` | `0.036%` | `5.0 bps` |
| **`Promo no-BNB (2bps slip)`** | `0.000%` | `0.040%` | `2.0 bps` |
| **`No-Promo USDT-M std (2bps slip)`** | `0.020%` | `0.050%` | `2.0 bps` |

*(Ilustrasi nominal 30 hari dihitung linear untuk posisi tetap `\$100` sebagai pembanding kasar tabel pra-riset, bukan simulasi compounding penuh TRML `\$200`.)*

---

## 6. Kriteria Lolos dan Kriteria Gugur (Dikunci)

Dinilai pada **`BTCUSDC` mode `STRICT` (latensi 200ms)**:

### Kriteria LOLOS ke Tahap 2 (Rekam L2 Order Book Langsung)
Semua syarat di bawah wajib terpenuhi:
1. Frekuensi fill pada `T2_15bps` minimal **`3,0 fill/hari`** (`>= 30` trade terisi selama 10 hari).
2. Pada `T2_15bps` di skenario `Promo+BNB (2bps slip)`: ekspektansi bersih **`> +1,0 bps/trade` (`+0,010%`)** dan **Profit Factor `> 1,10`**, serta tetap **`>= 0,0 bps`** pada skenario `Promo+BNB (5bps stress)`.
3. Minimal **2 dari 3 titik dataran** (`T1_10bps`, `T2_15bps`, `T3_20bps`) mencatat net expectancy **positif** di `Promo+BNB (2bps slip)` (bukan kebetulan 1 titik).
4. Jika `No-Promo USDT-M std` negatif, wajib diberi tanda peringatan **ketergantungan promo**.

### Kriteria GUGUR (STOP Total)
- Salah satu syarat 1–3 di atas **gagal** (mis. expectancy `<= 0` di `STRICT`, atau fill `< 3/hari`, atau markout pasca-fill +5s/+15s/+30s negatif berat sehingga edge habis dimakan *adverse selection*).
- Jika gugur: **riset dihentikan**. Dilarang mengubah aturan/menambah indikator lalu mengulang di data `2026-12-01..10` yang sama.
