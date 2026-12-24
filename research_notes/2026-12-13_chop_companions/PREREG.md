# PREREG · Riset Putaran 5: Dua Pendamping Anti-Chop (`VWAP Rotation` & `Crowded Funding Exhaustion Short`) vs `CORE` (`2022–Nov 2026`), 13 Desember 2026

Dibekukan **sebelum** penulisan kode simulasi dan eksekusi run pertama di atas `f7a8a8b` (`main`) berdasarkan [PROPOSAL.md](PROPOSAL.md). Tidak ada parameter strategi maupun aturan konfigurasi yang boleh diubah setelah melihat hasil simulasi.

---

## 1. Status Data, Kontrol OOS, & Akuntansi Trial

| Item | Nilai |
|---|---|
| Kontrol beku (`CORE`) | `L1_CORE_SLV23` (`SLV2_CTA4H_L_100M` + `SLV3_TREND2H_S` ON, `SLV4/5` OFF; `backtest.env` SHA-256 `75fea03b...`) |
| Rentang uji | `2022-01-01 .. 2026-11-30` (`59` bulan dalam `5` irisan kalender `2022–2026`) |
| Status data & OOS | **Seluruh data `2022–2026` sudah *TERPAKAI (burned)*** — hasil diperlakukan sebagai uji eliminasi ketat, bukan OOS murni. Data spot `2017–2019` tetap **TERKUNCI (`LOCKED`)**. **OOS sejati wajib melalui *forward dry-run* pasca-Desember 2026.** |
| Modal & compounding | Reset **US\$200** tiap awal Januari, compounding dalam irisan |
| Engine & friksi | `ReplayEngine` + `SimBroker` (`--honest --universe=pit --deterministic`, maker `2 bps`, taker `5 bps`, penetrasi `>= 4 bps`, volume-through `>= 10×`) pada **`1,0×`, `1,75×`, `2,5×`** |
| **Anggaran trial (`N jujur`)** | Baseline **`411`** (Putaran 1–4) + **`2`** konfigurasi pendamping baru (`C1`, `C2`) = **`N = 413`**, sensitivitas **`2N = 826`** |

---

## 2. Aturan Persis `CORE`, `C1_CORE_VWAP`, dan `C2_CORE_FUND`

### Aturan Bersama Pendamping (`4h` Close `t`, `:00` UTC kelipatan 4 jam)
1. **Universe PIT tiap `t`:** altcoin USDT perpetual (kecuali `BTCUSDT`), usia listing `>= 180` hari (`IsSymbolMature`), volume kuotasi 96 bar `15m` selesai tepat sebelum `t` `>= US\$100 juta`. Ambil **20 terbesar** (tie: simbol naik). Abaikan simbol dengan histori bar tidak lengkap atau posisi/order aktif dari kandidat entry (pertahankan dalam median VWAP bila 42 bar 4h lengkap).
2. **Prioritas Inti & Batas Slot:**
   - `SLV2` + `SLV3` selalu dievaluasi lebih dulu. Bila ada kandidat inti lolos filter strategi sebelum alokasi, batalkan seluruh order pending pendamping sebelum eksekusi inti dan jangan buka entry pendamping pada siklus itu.
   - Maksimal **1 slot** total untuk seluruh pendamping (termasuk pending). Setelah order pendamping masuk, sisa slot global wajib `>= 1` (`activeSlots <= 4`) dan sisa slot searah wajib `>= 1` (`activeSideSlots <= 3`). Hormati max `3` entry/siklus, 1 posisi/pending per simbol, breaker harian/mingguan, dan cooldown **24 jam** pasca-exit pendamping per simbol.
3. **Order Post-Only & Eksekusi:**
   - Limit Post-Only sekali (`TTL = 4h`), tanpa repricing / konversi ke market. Pada bar `15m` pembuka berikutnya, bila open sudah menyeberangi limit (atau saat crossing maker book), batalkan order (jangan isi agresif). Penuhi penetrasi `>= 4 bps` dan volume-through `>= 10×` di `--honest`.
   - SL **`STOP_MARKET` reduce-only `4%`** dari harga rata-rata fill dibulatkan mendekati entry sesuai tick (`1,5%–8%`). Gap & slippage penuh pada SL berlaku.
   - Target / time-stop / early exit diperiksa pada **close bar `15m`**, eksekusi market reduce-only pada **open bar `15m` berikutnya**. Batas waktu **48 jam** sejak fill (eksekusi pada open `15m` pertama `>= fillTime + 48h`).
4. **Sizing & Filter Biaya Maks 50 bps:**
   - Hitung `q` = persentil ke-90 dari `(High-Low)/Open` atas `96` bar `15m` tertutup (`index 86` dari 96 nilai terurut naik). Estimasi stres `7 + 2,5 × (2 + 1,5 + 0,05 × q × 10000)` dalam bps; **lewati bila `> 50 bps`**.
   - Plafon notional `min(0,005 × E / (d + 0,005), 5 × 0,30 × E, 5 × 0,90 × M)` dan filter `BuildSafeDecimalOrderIntentWithReason` (stepSize, minQty, MIN_NOTIONAL, tickSize). Lewati bila gagal tanpa membesarkan ukuran.

### Konfigurasi `C1_CORE_VWAP` — Weekly VWAP Range Rotation (`VWAP_ROT_4H`)
- Hitung **`V`** = `sum(quoteVol) / sum(baseVol)` atas **42 bar `4h`** selesai tepat sebelum bar sinyal `t` (`t` tidak masuk dalam 42 bar). Nilai `V` dibekukan sampai exit.
- Wajib minimal **`4` pergantian tanda** `Close - V` sepanjang 42 bar tersebut dari lama ke baru (abaikan nilai nol).
- **Veto pasar serentak:** hitung `C/V - 1` untuk seluruh Top-20 yang memiliki `V` valid (minimal `10` simbol valid); lewati siklus jika `|median| >= 2%`.
- Sinyal: Long `C <= 0,96 × V`, Short `C >= 1,04 × V`. Urutkan berdasarkan volume 24h (`96` bar `15m`) terbesar lalu simbol naik, ambil kandidat layak pertama.
- Limit Post-Only: Long `C - 0,25 × ATR14_4h` (floor tick), Short `C + 0,25 × ATR14_4h` (ceil tick).
- Exit: TP close `15m >= V` (Long) atau `<= V` (Short) -> eksekusi open `15m` berikutnya; SL `4%`; `TimeStop = 48h`.

### Konfigurasi `C2_CORE_FUND` — Crowded Funding Exhaustion Short (`FUND_EXH_4H_S`)
- **`F24`**: jumlah rate settlement terpublikasi dalam `[t - 24h, t)` vs 90 jendela 24 jam sebelumnya yang tidak tumpang tindih (`[t - 91*24h, t - 24h)`), **tanpa mengisi nol** jika ada celah jadwal settlement. **`P90`** = nilai ke-81 dari 90 jendela terurut naik (`sorted[80]`).
- Syarat: **`F24 >= 0,001`** (`+0,10%`), **`F24 > P90`**, dan **`0 <= C / C[t-6] - 1 <= 0,01`**. Short saja.
- Urutkan berdasarkan `F24 - P90` terbesar lalu simbol naik, ambil kandidat layak pertama.
- Limit Post-Only di **`C` ceil tick** (tanpa offset 0,25 ATR), `TTL = 4h`. Batalkan pending bila ada settlement baru `<= 0` sebelum fill.
- Exit: TP close `15m <= 0,94 × fillPrice` atau ada settlement baru `<= 0` pada bar `15m` pasca-fill -> eksekusi open `15m` berikutnya; SL `4%`; `TimeStop = 48h`.

---

## 3. Kriteria Kelulusan PREREG (`1,75×`, 59 Bulan `2022–Nov 2026`)

Kandidat (`C1`, `C2`) dinyatakan **LOLOS (`PASS`)** hanya bila memenuhi **SEMUA** syarat:
1. Pendamping: **`PF > 1,05`**, **`AvgR > +0,03R`**, jumlah fill **`>= 250`**, dan korelasi R harian pendamping vs `CORE` **`< 0,30`** (dilaporkan dengan hari nol maupun hari aktif terpisah).
2. Portofolio gabungan pada `1,75×`: **Net `2023` lebih baik dari `CORE` (`−US\$50,22`)**, agregat hari `BTC daily ER20 <= 0,25` naik, untung bersih naik di minimal **`3/5`** irisan kalender, sisa delta agregat tetap positif setelah membuang irisan terbaik.
3. Kinerja keseluruhan: Net PnL gabungan **`>` `CORE` (`+US\$257,24`)** pada `1,75×` dan **`>` `CORE` (`+US\$196,28`)** pada `2,5×`, serta **`WorstDD`** tidak lebih buruk dari `CORE` di setiap tingkat friksi (`1,0× / 1,75× / 2,5×`).
4. Bootstrap blok 7 hari berpasangan `(gabungan − CORE)` pada `1,75×` (`5.000` sampel, satu-sisi `alpha = 0,025`) **dan** pelaporan `DSR` (`N = 413 / 826`), `WorstDay`, `DD95`, efek membuang 5 transaksi terbaik, serta tingkat reject `minQty/minNotional` (khususnya `ETHUSDT`).
