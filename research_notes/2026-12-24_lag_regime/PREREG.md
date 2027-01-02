# PREREG - Apakah detektor regime terlalu lambat? (24 Des 2026, ditulis sebelum angka dilihat)

Asal: pertanyaan user. Jenis: diagnosis dari trade yang sudah ada. Tidak ada backtest baru, tidak ada perubahan bot.
Data: BTC 2022-01..2026-11 dan `2026-12-16_filter_ablation` continuous 1,75x, status BURNED.
Detektor: (a) SLV6 hanya masuk bila close harian BTC > EMA50 harian; (b) SLV2 ditahan bila BTC 4h BEAR (close & EMA50 < EMA200, ER20 >= 0,25). SLV3 tidak memakai detektor.

L1, ukuran lambat (hanya harga BTC, bukan trial): ayunan zigzag 20% pada close harian. Hari dari dasar sampai gerbang (a) buka, hari dari puncak sampai tutup, porsi ayunan yang sudah lewat, jumlah bolak-balik (< 5 hari).
L2, batas atas biaya lambat (2 trial): R trade SLV6 varian A2 (tanpa gerbang) di jendela "dasar sampai gerbang buka", dan R trade SLV6 varian A0 di jendela "puncak sampai gerbang tutup". Memakai puncak/dasar yang baru diketahui belakangan, jadi hasilnya melebih-lebihkan manfaat detektor cepat.
L3, detektor lebih cepat/lambat (3 trial): saring trade SLV6 A2 dengan EMA 20, 30, 100; pembanding EMA50. Pendekatan: efek rebutan slot diabaikan.

"Terlalu lambat" hanya dinyatakan bila EMA20 DAN EMA30 mengalahkan EMA50 pada total R dan rata-rata R, menang di >= 4 dari 5 tahun, dan selisih total R per bulan p < 0,0167 (bootstrap blok 3 bulan).
Kalau tidak terpenuhi: gerbang dibiarkan, tidak dicari angka lain. Sinyal tetap beku apa pun hasilnya.
Pemeriksaan alat: trade SLV6 A0 harus 100% saat gerbang buka, trade SLV2 A0 harus 0% saat BEAR.
N jujur 457 -> 462.
