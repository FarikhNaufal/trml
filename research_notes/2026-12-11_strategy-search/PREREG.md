# PREREG — Pencarian Strategi Lintas-Keluarga (Claude, 2026-12-11)

**Status:** BEKU sejak 2026-12-11, sebelum run pertama F2/F2b/F3/F6. Setelah ini hanya boleh ditambah di bagian 6 (append-only).
**Protokol:** `.agents/skills/research-protocol/SKILL.md`.
**Prinsip:** TRML/E0 hanya pembanding, bukan acuan. Kandidat diambil dari literatur dengan aturan yang ditulis pihak lain sebelum data kita ada. Tidak ada tuning parameter.

## 1. Status data dan konsekuensinya

| Rentang | Status (per protokol 2026-12-11) | Peran di studi ini |
|---|---|---|
| 2020-01-01 .. 2021-09-22 | TERPAKAI. Dibuka one-shot oleh agent lain untuk CS_BC3 + E0. | Laporan saja. Untuk kandidat **baru** di studi ini, rentang ini belum pernah dipakai memilih aturannya, tetapi statusnya tetap TERPAKAI, sehingga **tidak dihitung sebagai bukti bersih**. |
| 2021-09-23 .. 2021-12-31 | Tidak tercatat; dipakai sebagai warmup oleh agent lain. | Warmup saja. |
| 2022-01-01 .. 2026-11-30 | TERPAKAI. | Laporan saja. |
| Forward (dry-run/live) | Bukti utama. | Tahap akhir. |
| Binance **spot** 2017-08 .. 2019-12 | **Belum pernah dipakai di proyek ini.** | Kandidat jendela uji bersih satu kali untuk strategi berbasis harga. **Wajib izin eksplisit user sebelum diunduh atau dilihat.** Belum disentuh. |

Konsekuensinya: semua angka dari 2020–2026 bersifat **eksploratif**. Keputusan akhir bergantung pada (a) uji one-shot di jendela bersih, kalau user mengizinkan, dan (b) forward test.

## 2. Akuntansi trial (jujur)

- Garis riset E0/TRML: N ≈ 300 (audit 2026-12-10).
- Garis CS (agent lain): N ≈ 50 di 2022–26, plus 1 one-shot di 2020–21.
- Studi ini, **sebelum PREREG dibekukan** (semua di data TERPAKAI, eksploratif):
  1. Diagnostik trend BTC/ETH 2022–26 (1 trial, sudah dilihat).
  2. Statistik scalping 15m (deskriptif, bukan trial).
  3. Dip-buy 1h: 12 kombinasi (semua dilihat).
  4. Reproduksi independen CS_BC3 (bukan trial baru, karena konfigurasinya beku).
  5. Diagnostik hindsight CS_BC3: PIT3, noSOL, noBNB, ETH1, BTCETH (5 trial, sudah dilihat).
- DSR dilaporkan pada N studi ini **dan** pada N gabungan (studi ini + 50 + 300).

## 3. Kandidat (DIBEKUKAN 2026-12-11 sebelum run pertama F2, F2b, F3, F6)

Kode: `src/strategies.py` (`CANDIDATES`). Spesifikasi literatur diverifikasi dari sumber asli (lihat bagian 7).

| ID | Keluarga | Status data | Aturan persis |
|---|---|---|---|
| F1_trend_majors | Trend ensemble BTC/ETH | 2022–26 **sudah dilihat** | Harian. Per aset (BTC, ETH) bobot = 0,5 × rata-rata sinyal lookback {20, 50, 100, 200}. Sinyal = 1 jika Close[d−1] > max ATAU > rata-rata dari L close sebelumnya. Lookback tanpa histori lengkap dilewati. Long/flat. No-trade band relatif 20%. |
| F2_zarattini_top20 | Trend Donchian Combo (Zarattini, Pagani & Barbon 2025) | **Baru** | Universe dibentuk tiap tanggal 1 dari data s.d. akhir bulan: umur ≥ 365 hari, bukan stablecoin/indeks, median quote volume 30 hari ≥ $2 juta, top-20 menurut median itu, modal 1/20 per koin. Dikeluarkan harian jika median volume 30 hari < $1 juta atau median \|return harian\| 30 hari < 0,5%. Per lookback n ∈ {5, 10, 20, 30, 60, 90, 150, 250, 360}: masuk saat Close = close tertinggi n hari (hari ini ikut); trailing stop mulai dari mid Donchian di hari masuk, hanya naik mengikuti mid; keluar saat Close ≤ stop. Bobot koin = (1/20) × min(0,25/σ90, 2,0) × rata-rata posisi 9 lookback. Long-only. Band relatif 20%. **Deviasi dari paper:** eksekusi di Open hari berikutnya (paper: di close sinyal); band 20% berlaku juga untuk perubahan sinyal; data perpetual + funding nyata (paper: spot agregat CoinMarketCap). |
| F2b_zarattini_btc | Sama, BTC saja | **Baru** | Aturan F2 dengan B = 1, universe = BTCUSDT (syarat umur 365 hari), tanpa aturan pengeluaran volume. |
| F3_xsmom_cmom | Momentum lintas-koin (konstruksi CMOM Liu–Tsyvinski–Wu) | **Baru**; prior lemah (Han–Kang–Ryu 2026; Fieberg dkk. 2025) | Mingguan. Universe PIT: umur ≥ 32 hari, bukan stablecoin, rata-rata quote volume 7 hari ≥ $50 juta. Urutkan return 21 hari s.d. Close[d−1]. Long 30% teratas, short 30% terbawah, bobot sama (deviasi: paper value-weighted), gross 0,5/0,5. Kurang dari 10 koin → flat. Tanpa stop. |
| F5_cs_btceth | Majors vs altcoin lemah | 2020–26 **sudah dilihat** (diagnostik hindsight) | Aturan CS_BC3_NOBTC_S8 persis (PREREG agent lain, bagian 3), kecuali kaki long = {BTC, ETH}. |
| F6_volman_btc | Volatility-managed BTC (Moreira–Muir) | **Baru**; prior lemah (Cederburg dkk. 2020) | Bulanan (tanggal 1). Bobot = min(1,5; 0,5² / RV), RV = varians realisasi 22 return harian terakhir × 365. σ target 50% ditetapkan a priori, bukan dari sampel. Long-only. |

**Pembanding (bukan kandidat):** E0 (TRML), BTC 1x perpetual rebalance mingguan, CS_BC3 asli (hindsight).

**Tidak dimasukkan:**
- **Sortir funding lintas-koin:** tidak ditemukan paper teruji.
- **Cash-and-carry spot–perp:** butuh data spot. Dilaporkan terpisah sebagai referensi imbal hasil funding.

**Anggaran trial:** 4 kandidat baru (F2, F2b, F3, F6) × 1 run. Tidak ada varian tambahan. N studi = 18 (sudah dilihat) + 4 = **22**. N gabungan = 22 + 51 + 300 = **373**.

## 4. Model biaya, eksekusi, sizing

- Bar harian UTC dari cache 15m/5m. Sinyal memakai data sampai Close[d-1]; eksekusi di Open[d].
- Funding nyata per hari dari cache (long membayar funding positif).
- Friksi per sisi: 1.0x = 7 bps, 1.75x = 12 bps, 2.5x = 18 bps (rebalance); exit stop = 19/32/49 bps. Sama dengan studi CS agar setara.
- Delisting saat memegang posisi: ditutup di close terakhir, penalti 2% notional.
- Uji kelayakan modal: simulasi diskrit $500 dengan stepSize/minNotional dari `exchange_filters_history` (filter saat ini, bukan PIT; keterbatasan dicatat).

## 5. Kriteria (ditulis sebelum melihat hasil kandidat baru)

Dievaluasi pada friksi 1.75x, periode 2020-02-15 .. 2026-11-30, dengan sub-periode A = 2020-02-15..2021-09-22, B = 2022-01-01..2023-12-31, C = 2024-01-01..2026-11-30.

- **K1 bertahan:** MaxDD setelah return diskalakan ke volatilitas 20%/tahun > −30%. Skala hanya untuk perbandingan, karena MaxDD mentah bergantung pada ukuran posisi.
- **K2 edge:** Sharpe periode penuh ≥ 0,50 **dan** Sharpe > 0 di minimal 2 dari 3 sub-periode.
- **K3 bukan keberuntungan:** batas bawah 5% bootstrap blok (20 hari) Sharpe > 0.
- **K4 modal kecil:** di simulasi $500, penolakan order < 10% dan penurunan Sharpe ≤ 0,25.
- **K5 diversifikasi:** korelasi harian dengan E0 < 0,3 (informasi; bukan syarat gugur).
- Kandidat yang gagal K1, K2, atau K3 dinyatakan **GUGUR** untuk studi ini. Tidak ada perbaikan lalu uji ulang.
- PBO (CSCV, S=16) dihitung atas seluruh kandidat studi ini. Kalau PBO > 0,5, pemilihan "yang terbaik" dianggap tidak bermakna, dan yang dilaporkan hanya himpunan yang lolos.
- **Portofolio gabungan (aturan dikunci sekarang):** semua kandidat yang lolos K1–K3 digabung dengan bobot inverse-volatility (vol 90 hari sebelumnya, rebalance bulanan). Tidak ada optimasi bobot.

## 6. Log hasil (append-only)

### 6.1 Run utama — 2026-12-11 (setelah PREREG dibekukan; hash di `out/frozen_sha256.txt`; output `out/run_all_main.txt`)

Friksi 1.75x, 2020-02-15..2026-11-30. Semua data TERPAKAI, jadi hasil ini **eksploratif**.

| Kandidat | SR | CAGR | MaxDD mentah | MaxDD@20%vol | SR A/B/C | Boot p05 | DSR N=22 / 373 | $500 | Vonis |
|---|---|---|---|---|---|---|---|---|---|
| F1_trend_majors | 0,84 | 30,5% | −50,5% | −26,6% | 1,57 / 0,32 / 0,59 | +0,23 | 0,60 / 0,22 | SR 0,85; tolak 59% (dihitung ulang tiap hari, lihat catatan) | LOLOS K1–K3, gagal K4 secara harfiah |
| F2_zarattini_top20 | 0,43 | 2,6% | −13,7% | −37,5% | 0,78 / 0,74 / 0,19 | −0,27 | 0,20 / 0,03 | tolak 98% | GUGUR |
| F2b_zarattini_btc | 0,37 | 4,2% | −23,6% | −33,8% | 0,38 / 0,55 / 0,37 | −0,29 | 0,17 / 0,02 | — | GUGUR |
| F3_xsmom_cmom | 0,54 | 14,6% | −52,1% | −29,4% | 0,38 / −0,10 / 0,81 | −0,17 | 0,30 / 0,06 | — | GUGUR |
| F5_cs_btceth | 0,88 | 15,3% | −21,2% | −23,3% | 1,16 / 1,09 / 0,59 | +0,32 | 0,65 / 0,26 | SR 0,88; tolak 1% | LOLOS K1–K5 |
| F6_volman_btc | 0,46 | 9,6% | −74,0% | −34,2% | 0,95 / 0,32 / 0,30 | −0,10 | 0,22 / 0,04 | — | GUGUR |

- **PBO** (CSCV S=16, 6 kandidat): **0,46**. Mendekati 0,5, jadi pemilihan "yang terbaik" hanya sedikit lebih baik dari acak. Karena itu yang dilaporkan adalah himpunan lolos, bukan pemenang tunggal.
- **Korelasi F1 vs F5:** −0,00. Korelasi masing-masing dengan E0: −0,12 dan 0,20.
- **Catatan K4 F1:** penolakan dihitung ulang setiap hari selama posisi BTC belum memenuhi lot minimum, sehingga angkanya menggelembung. Kinerja di $500 tetap sama (SR 0,85). Menurut huruf kriteria, F1 tetap dicatat **gagal K4**.

### 6.2 Gabungan menurut aturan bagian 5 (inverse-vol 90 hari, bulanan) — `src/blend.py`

| | SR | CAGR | MaxDD | SR A/B/C | Boot p05 | DSR N=22 / 373 |
|---|---|---|---|---|---|---|
| F1 + F5 | **1,17** | 21,4% | −16,6% | 1,47 / 1,11 / 1,09 | +0,64 | 0,88 / 0,56 |
| E0 (hari yang sama) | 0,48 | 10,8% | −53,4% | −0,33 / −0,61 / +1,30 | −0,16 | 0,25 / 0,05 |
| 50% E0 + 50% (F1+F5) | 0,98 | 17,9% | −19,4% | 1,04 / −0,02 / 1,53 | +0,42 | 0,77 / 0,39 |

Seri E0 2020–21 berupa R terealisasi (bukan MTM), sedangkan 2022–26 berupa MTM. Ini keterbatasan perbandingan.

### 6.3 Diagnostik (laporan saja, tidak ada seleksi) — `src/robust.py`, `src/stopfill15m.py`

- **Bias hindsight CS_BC3:** kaki long ETH/SOL/BNB → PIT top-3 volume: SR 2020–21 turun dari 1,75 ke 0,23. Long ETH saja 1,18; BTC+ETH 1,16.
- **Kebocoran hindsight F5** (SOL/BNB dikecualikan dari short): kalau hanya BTC/ETH yang dikecualikan, SR turun dari 0,88 ke 0,81.
- **Dataran parameter F5:** K 6/10, qv 30M/100M, momentum 20/45 hari, SL 15/25%, VT 8/16% → SR 0,62–1,04. Tanpa SL 0,35 (SL adalah penopang utama). Tanpa VT 0,65. Lag +1 hari 0,94.
- **Dataran F1:** lookback ×0,75 / ×1,5 → 0,88 / 0,86. Band 10% 0,86. Lag +1 hari 0,81. Donchian-saja 0,49. Aturan "OR" setara dengan SMA-saja.
- **Stres biaya:**
  - F5, slippage stop 100/200/300 bps → SR 0,72 / 0,50 / 0,28. **Slippage stop live harus diukur.**
  - F1, biaya 25/40 bps per sisi → 0,78 / 0,71.
- **Re-pricing stop dengan 15m:** tidak informatif, karena bar 15m bersambung sehingga gap di dalam hari tidak terlihat.
- **Modal diskrit:**
  - F5 $100 → SR 0,25 (tidak layak); $200 → 0,89 (tolak 11%); $250 → 1,01; $500 → 0,88.
  - F1 layak dari $100 dalam kinerja, tetapi kaki BTC sering tidak terisi.
- **Funding:** F1 membayar funding ≈ 31% dari keuntungan kotor harga. Funding BTC 2020/2021 = 17% / 31% per tahun.
- **Literatur yang gagal direplikasi di perpetual:** Zarattini top-20 (paper SR 1,57 di spot) hanya SR 0,43 di sini, dengan perpetual, funding nyata, dan eksekusi di open berikutnya.
- **Perubahan kode setelah pembekuan:** hook opsional `stop_fill_fn` ditambahkan ke `engine.py` (default None). Hasil run utama tidak berubah, dan sudah diverifikasi ulang.

### 6.4 Keterbatasan yang tidak bisa dihapus

- Tidak ada data historis bersih yang dipakai di studi ini.
- F1 dan F5 sudah pernah terlihat sebelum PREREG ini, sehingga lolosnya mereka sebagian adalah seleksi.
- Filter bursa yang dipakai adalah filter saat ini, bukan PIT.
- Slippage stop saat squeeze tidak termodelkan.

## 8. Rencana uji bersih (DIBEKUKAN 2026-12-11, belum dijalankan, menunggu izin user)

- **Data:** Binance **spot**, klines harian (1d), 2017-08-01 .. 2019-12-31, dari data.binance.vision. Semua pair USDT, termasuk yang sudah delisting. Data belum pernah diunduh atau dilihat.
- **Kandidat beku, tanpa perubahan apa pun:**
  - F1_trend_majors: BTC, ETH.
  - F5_cs_btceth: kaki short dihitung secara hipotetis di harga spot, funding = 0, dan filter funding otomatis lolos.
  - Gabungan F1+F5 menurut aturan bagian 5.
- **Biaya 1.75x.** Evaluasi 2018-01-01 .. 2019-12-31; sebelum itu warmup.
- **Kriteria lolos (ditulis sebelum melihat data):**
  - **Gabungan:** SR > 0,30 **dan** MaxDD@20%vol > −35%.
  - **Per kandidat:** SR > 0. Kalau universe short F5 terlalu tipis (cash > 50% waktu), F5 dinyatakan **TIDAK DAPAT DIUJI**, bukan lolos.
- **Satu kali tembak.** Kalau gagal, ide dinyatakan gugur untuk modal sungguhan, dan tidak ada perbaikan lalu uji ulang di data ini.
- **Langkah berikutnya, apa pun hasilnya:** forward/dry-run minimal 3 bulan untuk mengukur slippage stop dan parity.

## 7. Sumber spesifikasi (diverifikasi subagent dari dokumen asli, 2026-12-11)

- Zarattini, Pagani & Barbon, "Catching Crypto Trends", versi 9 Apr 2025: https://papers.ssrn.com/sol3/papers.cfm?abstract_id=5209907
- Liu, Tsyvinski & Wu, "Common Risk Factors in Cryptocurrency" (WP 2019): https://cowles.yale.edu/sites/default/files/2022-10/LiuTsyvinskiWu2019%20COMMON%20RISK%20FACTORS.pdf
- Han, Kang & Ryu (RAPS 2026), abstrak saja: https://academic.oup.com/raps/advance-article-abstract/doi/10.1093/rapstu/raag011/8914819
- Fieberg dkk. (JFQA 2025): https://www.cambridge.org/core/services/aop-cambridge-core/content/view/S0022109024000747
- Moreira & Muir (JF 2017): https://amoreira2.github.io/alan-moreira.github.io/VolPortfolios_published.pdf
- Cederburg dkk. (JFE 2020): https://ideas.repec.org/a/eee/jfinec/v138y2020i1p95-117.html
- Christin, Routledge, Soska & Zetlin-Jones, "The Crypto Carry Trade": https://www.andrew.cmu.edu/user/azj/files/CarryTrade.v1.0.pdf
