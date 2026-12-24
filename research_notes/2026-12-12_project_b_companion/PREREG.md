# PREREG — Proyek B: Riset Strategi Pendamping Modal `\$200` (Korelasi Rendah terhadap SLV3)

- **Tanggal Pra-Registrasi:** `2026-12-12` (siap dijalankan setelah validasi akhir `SLV3 Delayed Confirmation`)
- **Aturan Protokol:** `.agents/skills/research-protocol/SKILL.md`
- **Lingkup Isolasi:** Seluruh eksperimen berada di `research_notes/2026-12-12_project_b_companion/`. File `.env`, `backtest.env`, `data/backtest/backtest.db` (`SaveToDB=false`), dan VPS `farikh` tidak disentuh.

---

## 1. Masalah yang Diselesaikan

Portofolio `E0` saat ini bertumpu `~87,8%` total R pada **SLV3 (2h short altcoin)**, yang historis mengalami periode drawdown panjang pada `2023` (`−0,07R/trade`) dan `2026 H2` (`−0,05R/trade`). Eksperimen diversifikasi sebelumnya (`CS_BC3_NOBTC_S8`, 8 leg) memberi korelasi bagus (`+0,019`), tetapi **gagal kelayakan eksekusi Binance** pada modal `\$500` (`5,84%` penolakan `minNotional`), apalagi modal `\$200`.

**Tujuan Proyek B:** Menguji maksimal **2 kandidat berjumlah posisi kecil (`1–2` leg)** yang benar-benar bisa dieksekusi di modal `\$200` dengan filter Binance nyata, memiliki korelasi rendah terhadap `SLV3`, dan meningkatkan hasil portofolio gabungan (`E0 + B`) pada stres friksi `1,75×`.

---

## 2. Hard Gate 0 — Kelayakan Modal `\$200` (Wajib Lolos Dulu)

Sebelum mengejar Sharpe atau korelasi, kandidat wajib melewati simulasi diskrit Binance USDⓈ-M Futures dengan:
- Modal awal: **`\$200`** per irisan kalender (`2022–2026h2`), leverage `5,0×`,
- Aturan pembulatan asli (`TickSize`, `StepSize`, `MinQty`, `MinNotional`, cap margin per slot `30%`, total margin `90%`),
- **Syarat lolos Gate 0:** tingkat penolakan order akibat `MIN_NOTIONAL` / `MIN_QTY` / margin **harus `<= 1,0%`** pada modal `\$200`. (Kandidat dengan penolakan `> 1,0%` langsung **KILL**).

---

## 3. Dua Kandidat yang Didaftarkan (Anggaran = 2 Trial Baru)

Menggunakan data PIT `2022–2026h2` (`15m` `--honest` + model fill/fee/slippage nyata Binance, `N` jujur menjadi `383` atau `2N = 766`):

### Kandidat `B1` — Daily Multi-SMA Trend (`BTCUSDT` + `ETHUSDT`, Long Only / Bi-Directional Trend)
- **Mekanisme:** Evaluasi penutupan candle `1d` UTC pada **maksimal `2` simbol likuid utama** (`BTCUSDT`, `ETHUSDT`), sinyal trend-following sederhana (`Multi-SMA 30/50/100` atau `EMA` konfirmasi harian) dengan sizing berbasis ATR / volatility target dan hard SL (maks `15%` atau `2,8× ATR`), masuk via `MARKET` pada pembukaan hari berikutnya.
- **Alasan ekonomi & kesesuaian `\$200`:** `minNotional` BTC/ETH di Binance relatif kecil terhadap alokasi `1–2` slot modal `\$200` (`1` posisi dengan risiko `1%` dan margin cap `30%` = notional hingga `\$300`, jauh di atas `minNotional` ETH `\$20` / BTC `\$100` dengan penyesuaian SL/margin yang sah); berjalan murni saat tren bull/makro ketika `SLV3` (short altcoin) tidur atau rugi.

### Kandidat `B2` — 2-Leg Relative Strength Spread (`1 Long Terkuat vs 1 Short Terlemah`)
- **Mekanisme:** Dari universe Top-15 koin perpetual paling likuid (volume 24h tertinggi, umur `>= 180d`), pada batas harian `00:00 UTC` (atau 8h/12h), hitung momentum 7 hari ternormalisasi volatilitas (`return / ATR`), ambil **tepat `1` posisi LONG terkuat + `1` posisi SHORT terlemah** dengan eksposur seimbang (inverse-volatility / equal risk `\$1–\$2` per leg), hard SL per leg, tanpa keranjang `8` koin.
- **Alasan ekonomi & kesesuaian `\$200`:** Memangkas keranjang `8` leg menjadi **hanya `2` leg** agar anggaran margin `\$200` (`~ \$60–\$90/leg` margin pada `5×` = `\$300–\$450` notional) cukup jauh melampaui batas `minNotional` `\$5–\$20` koin likuid, sekaligus mempertahankan sifat market-neutral saat pasar sideways/rotasi.

---

## 4. Kriteria Kelulusan dan Pembatalan (Dikunci Sebelum Eksperimen Proyek B)

Setiap kandidat (`B1`, `B2`) diuji **standalone** dan **gabungan portofolio (`80% E0 + 20% B` atau berbagi pool slot modal `\$200`)** pada `1,0× / 1,75× / 2,5×`:

1. **Gate 0 (`\$200` Feasibility):** Order rejection akibat `MIN_NOTIONAL` / `MIN_QTY` **`<= 1,0%`**.
2. **Expectancy & Survival:** Standalone Net PF `> 1,10` dan Net PnL positif pada friksi **`1,75×`** (tetap positif di `2,5×`), tidak ambruk di tahun terburuk (`MaxDD <= 30%`).
3. **Korelasi Rendah terhadap `SLV3`:**
   - Korelasi return harian terhadap `SLV3` **`< 0,30`** (keseluruhan) DAN **`< 0,35`** khusus pada hari-hari saat `SLV3` mencatat return negatif.
4. **Kontribusi Portofolio Nyata (pada `1,75×`):**
   - Portofolio gabungan (`E0 + B` di `\$200`) menghasilkan **Sharpe lebih tinggi** daripada `E0` saja DAN **Stitched MaxDD lebih rendah** (atau tidak lebih buruk) daripada `E0` saja, serta **positif di `>= 3 dari 5` tahun kalender** (`2022–2026`).
   - Wajib memiliki minimal `>= 100` (ideal `>= 250`) trade relevan atau durasi uji penuh 59 bulan untuk trend harian berfrekuensi rendah, plus pengakuan jujur bahwa data `2022–2026` berstatus **TERPAKAI (*BURNED*)** sehingga kelulusan berarti **siap diuji forward/shadow**, bukan bukti OOS final.

- Jika kedua kandidat gagal memenuhi syarat (1)–(4) → **KILL** keduanya, hentikan pencarian parameter di data `2022–2026`, dan alihkan fokus penuh pada forward validation `SLV3`.

---

## 5. Addendum Spesifikasi Mekanik Persis (Dikunci Sebelum Simulasi)

- **Data & Akuntansi `N`:** 6 irisan kalender PIT (`2022`, `2023`, `2024`, `2025`, `2026h1`, `2026h2`, total 59 bulan), eksekusi & SL intrabar `15m`, filter Binance asli (`TickSize`, `StepSize`, `MinQty`, `MinNotional`), funding historis asli (`ds.FundingMgr`), dan friksi jujur `SimBroker` (`taker 0,05%`, `slippage 0,02% × mult`, `dynamic range slippage 0,05 × mult`, `latency 1,5 bps × mult`) pada `mult ∈ {1,0×, 1,75×, 2,5×}`. `N = 383` (`381 + 2`), `2N = 766`.
- **Warmup Harian tanpa Menggeser `E0`:** `E0` tetap memakai `WarmupBars = 200` (`15m`). Untuk strategi harian `B1` (`SMA100`) & `B2` (`25` bar harian), histori harian sebelum awal irisan di-bootstrap dari cache `15m` lokal agar indikator harian valid sejak hari ke-1 tiap irisan tanpa menukar universe/timing `E0`.

### `B1` — Daily Multi-SMA(30/50/100) Long-Only Trend (`BTCUSDT` + `ETHUSDT`)
- Bar harian di-resample ketat dari candle `15m` yang sudah tutup pada `00:00 UTC`.
- Bobot sinyal per simbol `w ∈ {0, 1/3, 2/3, 1}` = fraksi dari `{SMA30, SMA50, SMA100}` di mana `Close_daily > SMA_k` (setelah `>= 100` bar harian valid).
- Target notional per simbol = `0,50 × w × Equity` (maks `0,50×` ekuitas per koin, maks `1,0×` gross BTC+ETH) pada modal `\$200`, leverage `5,0×`, hard SL `15%` diuji intrabar 15m (gap fill aktif). Rebalance delta hanya saat target bobot `w` berubah (atau buka ulang saat `00:00 UTC` berikutnya sesudah SL jika `w > 0`).
- Terapkan pembulatan Binance asli `QuantizeQtyFloor(qty, StepSize)`, `qty >= MinQty`, dan `notional >= MinNotional`; catat penolakan Gate 0 terpisah untuk `BTCUSDT` dan `ETHUSDT`.

### `B2` — 2-Leg Relative Strength Spread (`1` Long Terkuat + `1` Short Terlemah)
- Evaluasi mingguan setiap Senin `00:00 UTC` pada universe PIT dengan umur listing `>= 180` hari (`ds.ListingTimes`), minimal `25` bar harian tertutup, dan rata-rata volume quote 7 hari `>= \$50M`, diambil Top-15 berdasarkan volume quote 7 hari.
- Skor momentum ternormalisasi volatilitas: `(Close_t / Close_{t-7} - 1) / max(ATR14_daily / Close_t, 0,01)`.
- Pilih `1` Long (skor tertinggi) + `1` Short (skor terlemah); pembobotan *inverse-volatility* (`w_i ∝ 1 / ATR14_pct`, dijepit `[0,35, 0,65]`, total `1,0×` ekuitas gross = `\$200` total eksposur pada modal `\$200`, `~20%` margin pada `5×` leverage).
- Hard SL `12%` per leg dievaluasi intrabar 15m (gap fill aktif); rebalance setiap Senin `00:00 UTC`. Terapkan pembulatan Binance asli & catat semua penolakan Gate 0.
