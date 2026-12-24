# PREREG - Apakah trade sendirian lebih sering rugi? (24 Des 2026, ditulis sebelum angka dilihat)

Asal ide: pengamatan user pada dry-run ("sepi, dan sering rugi kalau satu trade per hari").
Jenis: diagnosis pada trade yang sudah ada. Tidak ada backtest baru dan tidak ada parameter yang dicari.
Data: `2026-12-16_filter_ablation` A0_CTRL_S5A continuous 1,75x, 2022-01..2026-11, status BURNED. Dry-run farikh 3-24 Des 2026 hanya untuk melihat arah.

Tiga ukuran keramaian (dihitung 3 trial, N 452 -> 455):
- H1 jumlah entry pada hari UTC yang sama. TIDAK kausal: saat trade pertama masuk, jumlah hari itu belum diketahui. Hanya menjawab pengamatan user.
- H2 jumlah entry pada bar sinyal yang sama. Kausal.
- H3 jumlah entry dalam 24 jam sebelum sinyal, termasuk bar yang sama. Kausal.

Bandingkan rata-rata R "sendirian" (hitungan = 1) dengan "ramai" (>= 2). Bootstrap per hari, 10.000 ulangan.

Dinyatakan nyata hanya bila SEMUA terpenuhi pada H2 atau H3:
1. selisih ramai - sendirian > 0 dengan p < 0,0167 (0,05/3);
2. selisih positif di >= 4 dari 5 tahun;
3. trade sendirian rata-rata <= 0R (kalau masih positif, membuangnya mengurangi laba).
Kalau gagal: ide menyaring trade sendirian gugur dan tidak diutak-atik lagi.

## Tambahan 24 Des 2026 (setelah H1-H3 gugur, sebelum angka berikut dilihat)
Diagnosis D1: bandingkan gabungan beku F1+F5 (`2026-12-11_strategy-search`) dengan setelan yang jalan sekarang (A0_CTRL_S5A continuous 1,75x), hari yang sama, 2022-2026, data BURNED. Dihitung 1 trial (N 456).
Dilaporkan: korelasi harian, Sharpe 2022-23 dan 2024-26, serta campuran 50/50 pada volatilitas setara. Tidak ada bobot yang dicari.
Aturan baca: kandidat layak dicatat sebagai bayangan (tanpa uang) hanya bila korelasi < 0,30 DAN Sharpe campuran >= Sharpe setelan sekarang di KEDUA periode. Hasil ini tidak pernah menjadi alasan memakai uang asli.
