# Workspace Agent Rules

## Security & Server Access Policy
- **SSH / Remote Server Access Policy:**
  - **Pengecualian Read-Only ke Host `farikh`:** Koneksi SSH ke alias `farikh` **diizinkan secara langsung tanpa menunggu perintah/persetujuan eksplisit** **KHUSUS untuk inspeksi read-only** (misalnya: `docker ps`, `docker logs`, `curl http://127.0.0.1:2020/health`, query DB SQLite secara `readonly`/read-only, `git status`/`git rev-parse`, atau membaca `.env` non-secret dengan secret tetap disensor).
  - **Larangan Write / Mutasi / Deployment:** JANGAN PERNAH menjalankan perintah yang mengubah state di `farikh` atau server VPS mana pun (mengedit file, mengubah `.env`, `git pull`/`reset`, build/restart/deploy container, atau mengubah database) secara mandiri/otomatis tanpa perintah eksplisit dan persetujuan langsung dari USER, serta JANGAN mengakses server selain `farikh` tanpa izin eksplisit.
  - Jika ada perubahan kode, batasi eksekusi hanya pada repository lokal dan GitHub, lalu berikan instruksi baris perintah bagi USER untuk menjalankannya sendiri di server, KECUALI jika USER secara eksplisit meminta: "tolong ssh/deploy-kan ke server".

## Code Style & Engineering Standards
- **Single Source of Truth (Zero Duplicate Functions/Logic):** JANGAN menduplikasi perhitungan domain (risk, sizing, status SL/BE/trailing, protection tier, maupun resampling/indikator) di `live`, `dryrun`, `posactor`, `simbroker`, atau `web`. Ekstrak fungsi murni bersama ke paket domain kanonik (`internal/broker/protection`, `internal/strategy`, `internal/model`) lalu import dari semua pemanggil.
- **Modularity & Clean Structure:** Jaga fungsi tetap ringkas dan berfokus pada satu tanggung jawab; pisahkan fitur baru ke file kohesif alih-alih mempergemuk file monolitik; hapus helper mati/usang segera setelah tidak terpakai.
- **Live / DryRun / Replay Parity:** Setiap perubahan semantik proteksi, sizing, atau strategi wajib diselaraskan lintas `posactor`, `live`/`dryrun`, dan `simbroker` agar tidak ada jalur eksekusi yang menyimpang.
- **Mandatory Regression Tests & CI Gate:** Setiap perbaikan bug wajib disertai regression test yang mereproduksi kasus gagalnya secara persis. Selalu verifikasi dengan `gofmt`, `go vet ./cmd/... ./internal/...`, dan `go test -race ./cmd/... ./internal/...`.
- **Minimal Clean Diffs:** Batasi perubahan hanya pada ruang lingkup tugas; jangan meninggalkan file scratch, log debug, atau modifikasi yang tidak relevan.
