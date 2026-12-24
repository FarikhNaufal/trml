---
name: research-protocol
description: TRML anti-selection-bias research rules. Use BEFORE starting any new backtest research, testing a new sleeve/parameter/filter, comparing configs (E0 vs T3 etc.), changing the cost/slippage model, choosing risk-per-trade, computing DSR, opening a historical data window, or writing a backtest result summary/report. Also use when the user asks "apakah ini overfit", "riset strategi baru", "uji sleeve", "bandingkan config".
---

# TRML Research Protocol (Anti Selection-Bias)

Tujuan: mencegah *backtest overfitting* / *selection bias*, yaitu memilih konfigurasi yang kebetulan beruntung di data yang sudah berkali-kali dilihat.

Aturan ini berlaku untuk **semua agent** (Claude, Antigravity, dll). Jika ada instruksi lain yang bertentangan, tanyakan ke user sebelum melanggar aturan ini.

Pengguna bukan trader profesional. Jelaskan hasil dalam **bahasa Indonesia sederhana**, dan sertakan analogi bila membantu.

---

## 1. Status Data (per 2026-12-24)

| Rentang | Status | Boleh dipakai untuk |
|---|---|---|
| `2024-01-01 .. 2026-06-30` | **TERPAKAI (burned)**. Ratusan konfigurasi (termasuk Putaran 1–8, Smart Engine Lab, `2026-12-16_filter_ablation`, dan `2026-12-24_hari_satu_trade`) sudah diuji di sini. | Eksplorasi dan debugging saja. **Tidak** boleh menjadi bukti keunggulan. |
| `2026-07-01 .. 2026-11-30` | **TERPAKAI (burned)**. Holdout sudah dibuka, T3, Putaran 1–8, Smart Engine Lab, `2026-12-16_filter_ablation`, dan `2026-12-24_hari_satu_trade` sudah berjalan di sini. Gate CLI `--unlock-holdout` kini hanya formalitas. | Sama seperti baris di atas. |
| `2022-01-01 .. 2023-12-31` | **TERPAKAI (burned)**. Uji one-shot E0/T3, sizing, Putaran 1–8, Smart Engine Lab, `2026-12-16_filter_ablation`, dan `2026-12-24_hari_satu_trade` (`N = 456`) telah memakai rentang ini. | Regresi atau uji ketahanan konfigurasi yang **sudah dibekukan**. Bukan untuk memilih variasi baru atau klaim OOS. |
| `2020-01-01 .. 2021-09-22` | **TERPAKAI (burned)**. Dibuka one-shot pada `2026-12-11` untuk konfirmasi PREREG `CS_BC3_NOBTC_S8` + benchmark `E0` beku (`run_oneshot_prereg.py`). **Tidak ada lagi jendela historis futures bersih tersisa.** | Regresi atau arsip saja. Dilarang memilih variasi baru di sini. |
| Binance **spot** `2017-08-01 .. 2019-12-31` | **TERKUNCI (belum dipakai)** per 2026-12-24. Rencana uji satu kali dibekukan di `research_notes/2026-12-11_strategy-search/PREREG.md` bagian 8. **Catatan relevansi struktur pasar:** data ini *spot-only* (tanpa perpetual funding/likuidasi & tidak bisa co-test dengan `SLV3` short perp), universe `USDT` 2017–2018 sangat kecil, dan didominasi dinamika ritel 2017. | **Hanya** sebagai uji *falsification / sanity test* kasar berbasis harga (cek tidak hancur di era lama), **BUKAN** bukti profitabilitas perp `2026–2027`. **Wajib izin eksplisit user.** Jangan diunduh atau dilihat sebelum diizinkan. |
| Forward Dry-Run / Live (Binance USDT-M Perps) | **Satu-satunya bukti OOS bersih tersisa** yang sesuai struktur pasar aktual (snapshot `2026-12-24_refleksi_dryrun`: 24 trade, parity 6/6 sejak 16 Des) | Validasi eksekusi, parity, slippage nyata, dan edge nyata di pasar 2026–2027+. Lihat bagian 7. |

Perbarui tabel ini setiap kali status berubah, beserta tanggalnya.

## 2. Konfigurasi Beku

- **CORE (`E0` = `SLV2_CTA4H_L_100M` + `SLV3_TREND2H_S` aktif, `SLV4/5` nonaktif)** dibekukan. Jangan pindah ke T3 atau mengubah parameter CORE berdasarkan data `2020–2026` yang sudah *burned*.
- **Pendamping Beku (`SLV6_H8TREND_L` / `H8_TREND_L`):** dibekukan dari riset Putaran 8 (`research_notes/2026-12-13_r8_slow_trend_plateau/`), default `SLV6_ENABLED=false` di kode sampai siap diuji *forward dry-run* bersama CORE. Aturan sinyal/SL/exit-nya tidak boleh diutak-atik lagi di data `2022–2026`.
- Yang **boleh** diubah tanpa riset sinyal baru hanya sizing portofolio konservatif (`RISK_PER_TRADE_PCT` dan `MAX_EFFECTIVE_RISK_PER_TRADE_PCT`), tetap melalui verifikasi SimBroker modal aktual.
- Perubahan sinyal, filter, slot, sleeve, SL/TP, atau trailing dihitung sebagai **ide baru** dan wajib menjalani seluruh protokol ini.
- `.env` dan `backtest.env` **tidak boleh diubah oleh agent** tanpa perintah eksplisit user.

## 3. Pra-Registrasi (WAJIB sebelum run pertama)

Buat `research_notes/<YYYY-MM-DD>_<nama-ide>/PREREG.md` **sebelum** backtest pertama dijalankan, berisi:

1. **Hipotesis dan alasan ekonomi.** Mengapa edge ini seharusnya ada? Siapa pihak yang rugi di sisi lain trade?
2. **Aturan yang persis**: entry, exit, SL, filter, dan timeframe.
3. **Grid parameter maksimum** beserta **anggaran trial**. Default: ≤ 8 trial per ide.
4. **Data yang dipakai**, merujuk tabel di bagian 1.
5. **Kriteria lolos dan kriteria gugur**, berupa angka yang ditulis sebelum melihat hasil.
6. **Pembanding**: E0 pada drawdown yang setara (bagian 5).

Setelah run pertama, PREREG.md **tidak boleh diedit**. Hanya boleh ditambah di bagian akhir, dengan tanggal dan alasannya. Jika kriteria gugur terpenuhi, ide dinyatakan gugur. Jangan "dibetulkan" lalu diuji lagi di data yang sama.

## 3B. Anti-Overfitting & Praktik Terbaik Quant Profesional (Larangan Keras vs Uji Sah)

### DILARANG — "Pseudo-OOS" pada Data yang Sudah Burned
1. **Random Split / K-Fold acak pada data `2020–2026` = FAIL / DILARANG.** Mengacak ulang data yang sudah dilihat di 425+ trial **tidak** menciptakan informasi baru; serial correlation antar-hari dan *selection bias* tetap bocor penuh.
2. **Random Split koin/aset di rentang waktu yang sama = BUKAN OOS bersih.** Hampir semua altcoin punya beta tinggi terhadap gelombang BTC; memisahkan setengah koin sebagai "test" di bulan yang sama tetap memakan rezim makro yang sama.
3. **CPCV / PBO retroaktif = TIDAK SAH untuk "memutihkan" data burned.** CPCV/PBO hanya sah jika dijalankan **sebelum** strategi dipilih, bukan setelah ratusan eksperimen dilihat.

### Uji Ketahanan Historis yang Sah (Untuk Eliminasi Sebelum *Freeze*, BUKAN Pengganti OOS)
1. **Dataran Parameter & Timeframe (*Plateau*):** Parameter terpilih wajib dikelilingi tetangga parameter/timeframe terdekat yang sama-sama positif di `1.75x`. Puncak tunggal terisolasi dianggap kebetulan.
2. **Monte Carlo / Block Bootstrap:** Uji sensitivitas urutan trade (`DD95`, worst streak) dan paired block bootstrap vs `CORE`.
3. **Stress Friksi & Perturbasi Eksekusi:** Wajib uji `1.0x / 1.75x / 2.5x`, termasuk sensitivitas slippage entry/exit.
4. **Stabilitas Lintas Tahun & Rezim (*Drop-Best-Year*):** Laporkan per tahun dan per rezim BTC. Bedakan *mean-reversion* vs *CTA right-tail trend-following* (di CTA, pemenang ekor kanan wajar mendorong profit; nilai ketahanannya lewat *drop-best-year*, sebaran kemenangan lintas simbol, dan dataran parameter — bukan sekadar memaksa `ex-Top5 > 0`).
5. **Co-Simulasi Portofolio Penuh ($200):** Wajib diuji bersama `CORE` di SimBroker aktual (memakai rounding `minNotional`/`stepSize` nyata — dilarang penskalaan linear), membuktikan uplift bersih tanpa kanibalisasi `CORE` serta korelasi R harian `< 0.30`.
6. **Parsimony (Minimalis Aturan):** Sekecil mungkin jumlah aturan yang punya alasan ekonomi jelas. Setiap filter tambahan wajib memberi manfaat nyata pada `1.75x`.

## 4. Akuntansi Trial dan DSR yang Jujur

- **Setiap run dihitung sebagai trial**, termasuk yang gagal, run debug yang hasilnya dilihat, dan variasi kecil.
- `experiment_ledger` di `data/backtest/backtest.db` **kurang menghitung**: ledger hanya mencatat run tertentu, sedangkan scratch & riset putaran memakai ratusan konfigurasi. Gunakan **N jujur = jumlah akumulatif semua konfigurasi berbeda yang pernah diuji di jalur riset tersebut**.
- **Patokan terkini per 2026-12-24:** **`N jujur = 456`** (dan wajib uji sensitivitas **`2×N = 912`**): `425` Putaran 1–8 + `24` Smart Engine Lab + `3` Filter Ablation (`2026-12-16_filter_ablation`) + `4` Hari Satu Trade / D1 (`2026-12-24_hari_satu_trade`). Jangan kembali memakai angka usang `24`, `300`, `425`, atau `452` dalam laporan baru; tambahkan setiap ide/trial baru di atas `456`.
- Engine pernah mengambil N otomatis dari ledger sehingga menghasilkan `dsr_trials=1` (PSR tersamar). Selalu tulis `--dsr-trials=<N jujur>` secara eksplisit, dan **jangan menulis N kecil secara hardcoded di script analisis**.
- Kunci env yang tidak ada di `internal/config/config.go` (seperti `OVERFLOW_RISK_*`) diabaikan diam-diam; verifikasi setiap key ke `knownDirectEnvKeys` / `knownSleeveEnvSuffixes`.
- Jangan memakai `--no-save` saat riset PREREG resmi agar ledger tetap terjaga (pakai `--no-save` hanya untuk uji regresi kode non-riset agar DB riset tidak terkontaminasi).
- Jika ada k perbandingan, sebuah selisih dianggap signifikan hanya jika p < 0,05/k. Jika tidak memenuhi, labeli sebagai **eksploratif**.

## 5. Aturan Seleksi dan Perbandingan

- **Pilih dataran, bukan puncak.** Parameter yang dipilih harus dikelilingi tetangga yang juga bagus. Satu titik bagus yang dikelilingi titik jelek dianggap kebetulan.
- **Bandingkan pada risiko yang setara.** Menambah slot atau risk sama dengan menambah leverage, dan itu bukan edge. Skalakan risk agar Max DD setara, lalu bandingkan return. Laporkan juga ekspektasi **R per trade**.
- Gunakan `go run ./cmd/backtest compare` (paired block bootstrap) untuk selisih antar-run. Hasil per-fold harus positif di mayoritas fold.
- Minimal sekitar 250 trade pooled sebelum menyimpulkan apa pun. Jangan melonggarkan filter hanya demi menambah jumlah trade.
- Uji sleeve baru **di dalam portofolio**, bukan hanya berdiri sendiri. Mode one-way menolak entry kedua di simbol yang sama (`SYMBOL_ALREADY_ACTIVE`, `internal/strategy/cta_4h.go:370`), jadi uji standalone akan melebih-lebihkan hasilnya.
- Sleeve diversifikasi wajib menunjukkan **korelasi R harian dengan E0 < 0,3**. Jika tidak, alasan keberadaannya gugur.

## 6. Model Biaya (Slippage dan Fee)

- Jalankan selalu dengan `--honest --universe=pit`, dan uji tiga pita friksi lewat `stress --multipliers=1.0,1.75,2.5`.
- **Keputusan bertahan hidup** (risk per trade, kill-switch) memakai **1.75x**. **Ekspektasi profit** memakai **1.0x–1.25x**.
- **Model biaya hanya boleh diubah berdasarkan pengukuran fill live** (minimal sekitar 30 fill per jenis: entry market dan exit SL), dan harus didokumentasikan. **Dilarang** menggeser asumsi biaya setelah melihat hasil strategi. Itu sama saja dengan selection bias.
- Catatan model: slippage entry dihitung dari 5% × range candle 15m, sehingga kemungkinan terlalu berat untuk entry di harga open. Slippage exit SL di saat volatil wajar mendekati 1.75x. TP terisi tepat di harga TP tanpa slippage (`simbroker/broker.go:641`), sehingga optimistis untuk strategi berbasis TP seperti mean-reversion.

## 7. Pipeline Promosi Quant: Riset -> Freeze -> Forward Dry-Run -> Micro-Live -> Scale

Seluruh perubahan strategi/sleeve mengikuti 5 tahap berurutan yang tidak boleh dilompati:

1. **Tahap 1 — Riset & Eliminasi:** Tulis `PREREG.md` sebelum run pertama, patuhi anggaran trial (default `<= 8`), pakai PIT + `--honest` + stress `1.0x / 1.75x / 2.5x`, pilih *plateau* (bukan puncak), dan hitung DSR dengan `N jujur` & `2×N`.
2. **Tahap 2 — Freeze & Implementasi Parity:** Bekukan seluruh parameter sinyal/SL/exit. Implementasikan satu sumber kebenaran kode (`Single Source of Truth`) di Live, DryRun, dan Replay beserta test parity. **Dilarang mengutak-atik parameter setelah freeze.**
3. **Tahap 3 — Forward Dry-Run (Paper Trading, minimal 1–3 bulan):** Ini **OOS bersih #1** dengan feed perp USDT-M aktual. **NOL ubah parameter di tengah jalan.** Target evaluasi utama (PF 0.9–1.2 masih noise statistik pada jangka pendek, jadi jangan terburu-buru menyimpulkan profit):
   - **Parity:** `go run ./cmd/backtest audit-parity --live-db data/trml.db --setups <run>/setups.csv --mode DRY_RUN --from .. --to ..`. Sinyal & trade dry-run harus konsisten dengan replay pada periode yang sama.
   - **Realisme Biaya & Eksekusi:** Pantau frekuensi fill, pembulatan `minNotional`/`stepSize` pada modal $200, dan interaksi slot aktual dengan `CORE`.
   - **Keandalan Teknis:** Zero insiden proteksi (SL tidak terpasang, posisi yatim, time-stop gagal, reconnect gagal).
4. **Tahap 4 — Micro-Live + Kill Criteria Pra-Registrasi:** Mulai dengan modal kecil / risk konservatif (`0.25%–0.50%` per trade). **Wajib menulis *Kill Criteria* (aturan berhenti/pause) SEBELUM go-live**, minimal mencakup:
   - Selisih parity sinyal/eksekusi dengan replay yang tidak disebabkan gangguan jaringan.
   - Rata-rata slippage nyata (`execution_slippage_log`) > **18–20 bps** secara konsisten setelah `>= 30` fill per jenis order (entry market vs exit SL).
   - Insiden teknis kritis apa pun (SL gagal terpasang, kill-switch tidak menahan order, error recovery/sync berulang).
   - Drawdown live menembus batas terukur pra-registrasi (atau melebihi ekspektasi pasca-*haircut* ~50% Sharpe secara ekstrem sesuai batas pause yang ditetapkan di awal).
5. **Tahap 5 — Scale-Up Berbasis Bukti:** Menambah modal atau risk hanya boleh berdasarkan kelulusan Tahap 3 & 4 serta aturan yang sudah ditulis sebelum mulai — **bukan** karena tebakan rezim pasar atau euforia streak menang pendek.

## 8. Bahasa Laporan

**Dilarang** menulis klaim berikut tanpa bukti dari data bersih (forward atau data terkunci):
- "tanpa overfit", "zero curve-fitting", "kelas CTA profesional", "terbukti"
- menyebut data yang sudah terpakai sebagai "holdout" atau "out-of-sample"
- "aman" jika jarak ke kill-switch < 5 poin persen. Drawdown live biasanya lebih dalam dari backtest.
- angka sizing hasil **penskalaan linear** yang disajikan seolah hasil backtest. Pada modal $200, pembulatan stepSize dan minNotional membuat skala linear tidak valid, jadi wajib jalankan ulang simbroker.

**Wajib** dicantumkan di setiap ringkasan hasil:
- rentang data yang dipakai beserta statusnya (bagian 1)
- N jujur dan DSR
- tingkat friksi (1.0x / 1.75x / 2.5x)
- ekspektasi live ≈ **setengah** dari Sharpe/CAGR backtest, sebagai koreksi untuk riset intensif

## 9. Butuh Izin Eksplisit User

- Membuka rentang data yang TERKUNCI.
- Mengubah `.env` atau `backtest.env`.
- SSH, deploy, atau eksekusi remote (lihat `AGENTS.md`).
- Melebihi anggaran trial di PREREG.md.
