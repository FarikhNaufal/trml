# PREREG — Uji Portofolio Penuh `--honest` `SLV3 Delayed Confirmation 1-Bar` & Koreksi SLV5 Rejected-Signal Audit

- **Tanggal Pra-Registrasi:** `2026-12-12` (ditulis dan dikunci sebelum menjalankan backtest portofolio pertama)
- **Aturan Protokol:** `.agents/skills/research-protocol/SKILL.md`
- **Lingkup Isolasi:** Seluruh skrip dan output berada di folder gitignored `research_notes/2026-12-12_slv3_delayed_confirm/` (plus addendum koreksi ke `research_notes/2026-12-12_rejected_signals_audit/RESULTS.md`). File `.env`, `backtest.env`, `data/backtest/backtest.db` (`SaveToDB=false`), dan VPS `farikh` tidak disentuh.

---

## 1. Definisi Eksperimen (1 Trial Portofolio Baru)

Basis pembekuan identik profil Farikh (`base_er25.env`, modal `\$200`/irisan, `SLV4_RISK_SCALE=0,50`, `SLV5_RISK_SCALE=0,25`, `SLV3_MIN_ER20=0,25`, SL cap `8%`, `--honest --universe=pit`, 6 irisan kalender `2022..2026h2`):

1. **`BASE_ER25`** *(kontrol)*: `SLV3.DelayedConfirmBars = 0` (perilaku produksi saat ini).
2. **`VAR_DELAYED1`** *(1 trial baru)*: `SLV3.DelayedConfirmBars = 1`.
   - Definisi *stateless* persis: pada bar `t`, bila bukan cross segar, simbol hanya lolos bila:
     - `ER20(t) >= 0,25`, `EMA12(t) < EMA36(t)`, `Close(t) < EMA200(t)`, `Vol24h(t) >= \$25M`,
     - bar `t-1` tepat `-2h` sebelumnya (tanpa gap), memiliki `Vol24h(t-1) >= \$25M`, gagal di `ER20(t-1) < 0,25`, DAN mengalami persilangan bearish `EMA12(t-1) < EMA36(t-1)` dari `EMA12(t-2) >= EMA36(t-2)` dengan `Close(t-1) < EMA200(t-1)`.
   - Seluruh filter funding, batas SL `8%`, sizing `\$200`, `LIMIT@Close` TTL `4h`, cooldown, dan batas slot portofolio tetap sama persis.

**Akuntansi `N`:** `N = 381` (patokan jujur dengan 1 hipotesis *delayed confirmation* baru), sensitivitas `2×N = 762`.

---

## 2. Status Data

- **TERPAKAI (*BURNED*):** seluruh jendela futures `2022–2026` sudah pernah dipakai untuk riset sebelumnya. Uji portofolio ini mengukur kontribusi bersih setelah rebutan slot, displacement `SLV2/3/4/5`, drawdown, dan stress biaya `1,0× / 1,75× / 2,5×`, **BUKAN** bukti OOS bebas bias. Data spot terkunci `2017-08-01..2019-12-31` tidak disentuh.

---

## 3. Kriteria Kelulusan dan Pembatalan (Dikunci)

Pada stress biaya utama **`1,75×`**:

- **LOLOS (layak dipertimbangkan ke uji shadow/forward dengan catatan data terpakai):** SEMUA syarat terpenuhi:
  1. Pooled Net PnL (sum 6 irisan) DAN Sharpe portofolio `VAR_DELAYED1` **lebih tinggi** dari `BASE_ER25` di `1,75×`.
  2. Stitched MTM MaxDD **tidak memburuk lebih dari `2,0` poin persentase** dibanding `BASE_ER25`.
  3. Kinerja gabungan **`2022–2023`** tidak memburuk secara material (`NetPnL_22_23 >= BASE_22_23 - \$5,00`).
  4. Uji berpasangan (`CompareBacktestRuns` MBB `block-days=10`): rata-rata delta harian positif di minimal **`3 dari 5` tahun kalender** (`2022..2026`) — bila `p >= 0,05` hasil dilabeli **eksploratif / belum signifikan statistik**.
  5. Keunggulan portofolio (`Net PnL` & `Sharpe`) tetap bertahan pada stress **`2,5×`**.
- **GUGUR (`KILL`):** Salah satu dari syarat (1), (2), (3), atau (5) gagal → kode opt-in sementara di `internal/strategy` **di-revert bersih** dan tetap memakai `DelayedConfirmBars = 0`.

---

## 4. Bagian Kedua — Koreksi P0 Audit Rejected Signals `SLV5`

- Memakai `CandidateEvent.Candidate` yang sekarang meneruskan `SLATRMultiplierOverride` secara penuh, hitung ulang seluruh event `SLV5_SLOT_FULL` (`STANDBY_MAX_OWN_SLOTS_REACHED`) dan `SL_CAP_SLV5` across `2022–2026h2` pada `1,0× / 1,75× / 2,5×`, lalu perbarui `research_notes/2026-12-12_rejected_signals_audit/RESULTS.md` dengan addendum koreksi bertanggal.
