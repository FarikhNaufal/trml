# PREREG - Mengecek klaim Neurobro (25 Des 2026, ditulis sebelum angka dilihat)

Jenis: diagnosis trade lama, tanpa backtest baru, tanpa perubahan bot. Data BURNED: `2026-12-16_filter_ablation` A0_CTRL_S5A continuous 1,75x, 2022-01..2026-11, dan `2026-12-11_strategy-search/data/daily_bars.csv`.

K1 "laba short itu regim (bear 2022), bukan edge". Dianggap BENAR bila salah satu terpenuhi:
  a. 2022 menyumbang >= 50% total R SLV3; atau
  b. arus turun koin itu sendiri menjelaskan >= 50% rata-rata hasil harga kotor trade SLV3. Arus = rata-rata return log harian koin yang sama, 45 hari sebelum entry + 45 hari sesudah exit (hari trade tidak ikut), dikali lama pegang. Memakai masa depan, jadi hanya diagnosis.
  Bootstrap blok mingguan 10.000 ulangan untuk (hasil kotor - arus).
K2 t-stat 4,9 dan kebutuhan sampel ~500: hitung sd R asli, t biasa, t per minggu, kebutuhan sampel power 80%.
K3 contoh tanggal: harga XRP 10-14 Nov 2024 dan hasil bot; chop 2023 (15 Mar-15 Okt); Q2-Q3 2024; total funding.
K4 aturan stop "300 trade, EV <= 0 berhenti": peluang salah berhenti bila edge penuh/separuh, dan peluang lolos bila edge nol.
N jujur 462 -> 463 (K1b).
