# TRML Emergency Runbook

Panduan operasional darurat satu halaman untuk operator TRML (Binance USDⓈ-M Futures).

## 1. Manual Mobile Kill-Switch (Prioritas Utama Saat Insiden)

Jika bot tidak responsif, alert `TRML protection incident` muncul berulang, atau pasar mengalami anomali ekstrem:

1. **Hentikan bot** di server (jika dapat diakses):
   ```bash
   docker compose stop trml-bot
   ```
2. **Buka aplikasi Binance Mobile → Futures (USDⓈ-M)**:
   - Tutup seluruh posisi terbuka secara manual (**Close All** / Market Close per simbol).
   - Batalkan seluruh **Open Orders** (tab *Open Orders* → *Cancel All*).
   - Periksa tab **Conditional / Algo Orders** dan pastikan tidak ada `STOP_MARKET` yatim tersisa.
3. **Cabut/Nonaktifkan API Key** sementara di Binance API Management (jika mencurigai bug loop order atau kompromi kredensial).
4. Periksa kondisi saldo dan histori fill sebelum mengaktifkan kembali bot.

## 2. Recovery `-25%` Peak Drawdown Kill-Switch

Bot akan mengunci entry baru secara permanen (*fail-closed*) apabila drawdown dari `peakEquity` mencapai `MAX_PEAK_DRAWDOWN_PCT` (default `-25%`).

- **Jangan reset sebelum akar masalah dan ukuran risiko dievaluasi.**
- Setelah audit selesai dan Anda secara sadar menyetujui mulai ulang baseline peak equity:
  1. Jalankan bot sekali dengan `RESET_PEAK_EQUITY_ON_BOOT=true` di `.env`.
  2. Pastikan log menampilkan konfirmasi reset peak state dan bot kembali sehat via `/health`.
  3. Segera ubah kembali `RESET_PEAK_EQUITY_ON_BOOT=false` di `.env`.

## 3. Catatan Trigger `STOP_MARKET`: Mark Price vs Trade Price

- TRML memasang `STOP_MARKET` berbasis kuantitas (`reduceOnly=true`, tidak pernah `closePosition=true`).
- Binance mengevaluasi pemicu stop menggunakan `workingType` (`MARK_PRICE` atau `CONTRACT_PRICE`/last trade price).
- Saat flash-wick lokal terjadi, **trade price** dapat menyentuh level stop lebih dulu daripada **mark price**, atau sebaliknya terdapat selisih basis beberapa bps.
- Di simulator lokal (`SimExchangeAdapter`), trigger stop mengikuti mark price (atau trade price bila mark tidak tersedia) dan menerapkan slippage exit sesuai `SLIPPAGE_RATE`.
- Jika request penggantian stop menerima error `-2021` (*Order would immediately trigger*), TRML menjalankan fallback `MarketClose` (`SL_IMMEDIATE_TRIGGER_FALLBACK`). Jika penempatan stop gagal 3× berturut-turut, TRML mengirim alert kritis dan memicu `SL_PLACEMENT_FAILED_3X`.

## 4. Prosedur Restore Backup SQLite Harian

TRML menjalankan `VACUUM INTO` otomatis setiap hari pukul **00:05 UTC** ke direktori `backups/` dengan retensi 7 hari.

1. Hentikan container bot:
   ```bash
   docker compose stop trml-bot
   ```
2. Simpan salinan DB saat ini sebagai bukti investigasi:
   ```bash
   cp data/trml.db data/trml.db.corrupt.$(date -u +%Y%m%dT%H%M%SZ)
   rm -f data/trml.db-wal data/trml.db-shm
   ```
3. Pilih snapshot backup terbaru dan salin ke lokasi DB aktif:
   ```bash
   ls -lt backups/
   cp backups/trml_<YYYYMMDD>.db data/trml.db
   ```
4. Jalankan uji integritas sebelum menyalakan bot:
   ```bash
   sqlite3 data/trml.db "PRAGMA integrity_check;"
   ```
5. Nyalakan bot dan verifikasi endpoint health lokal:
   ```bash
   docker compose start trml-bot
   curl -s http://127.0.0.1:2020/health
   ```
   Pastikan `BootReconcile` berhasil tanpa latch `recoveryFailed` sebelum menganggap bot siap beroperasi.
