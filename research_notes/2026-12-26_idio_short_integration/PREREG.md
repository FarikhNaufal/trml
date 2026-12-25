# PREREG · Integrasi Anti-Bentrok, Uji Plateau & Stress Altseason `IDIO_S` (`C1`–`C5` vs `E0_CTRL`)

Tanggal pra-registrasi: **2026-12-26**  
Commit dasar: `5af8189` (`main`, tanpa modifikasi kode produksi `cmd/`, `internal/`, `config/strategy.env`, `.env`, `AGENTS.md`, maupun server `farikh`)  
`strategy_config_hash` kontrol (`E0_CTRL`): `5cecae7552e46426564e9b3ac813e7d10e744d7926a2c8ac7e20a058fac5a53d`  
Protokol acuan: [TRML Research Protocol](../../.agents/skills/research-protocol/SKILL.md)

---

## 1. Status Data, Model Biaya, & Akuntansi Trial

- **Rentang & mode data:**
  1. **Evaluasi Utama (`2022-01-01 .. 2026-11-30` PIT, 659 simbol, 59 bulan, 1.795 hari):** 5 irisan Annual reset **`\$200`/tahun** + audit Continuous `59` bulan (`\$200` awal, kill-switch `-25%` peak DD aktif). Warmup `125` hari pra-slice.
  2. **Uji Ketahanan *Altseason* (`2020-05-01 .. 2021-12-31` PIT, 20 bulan, warmup `120` hari dari `2020-01-01`):** reset **`\$200`**, untuk memeriksa ketahanan posisi Short `ALT/BTC` pada periode *bull run / altseason* ekstrem.
- **Status data historis:** Seluruh jendela futures **`2020-01 .. 2026-11`** berstatus **TERPAKAI (*BURNED*)**. Studi ini adalah **uji eliminasi, integrasi, & ketahanan** — **BUKAN** bukti *Out-of-Sample* (OOS) sejati. Data Binance Spot `2017–2019` tetap `LOCKED`. Satu-satunya bukti OOS bersih adalah *Forward Dry-Run / Live* `2026–2027+`.
- **Akuntansi trial (`N jujur`):**
  - Patokan terakhir per `2026-12-26` (`research_notes/2026-12-26_idio_altbtc_sleeve/RESULTS.md`): **`N jujur = 471`**.
  - Anggaran eksperimen ini: **tepat 4 trial baru** (`C2..C5`; `E0_CTRL` kontrol, `C1_I2_FROZEN` = pengulangan beku trial `469` tanpa trial baru) → **`N jujur = 475`**, uji sensitivitas **`2×N = 950`**.
- **Model biaya & pagar keras Stage 4:** `--honest --universe=pit --deterministic --offline`, modal `\$200`, `ACCOUNT_LEVERAGE=5.0`, seluruh plafon keras Stage 4 utuh (`MAX_DIRECTIONAL_HEAT_PCT=0.03`, `MAX_TOTAL_HEAT_PCT=0.04`, `MAX_GROSS_NOTIONAL_EQUITY_MULT=4.0`, `MAX_SINGLE_ORDER_NOTIONAL_MULT=1.5`, `MAX_ORDERS_PER_DAY=15`, `MAX_PEAK_DRAWDOWN_PCT=-0.25`).
- **Koreksi multiple testing:** Bonferroni `k = 4` (`p < 0,0125`). Selisih positif dengan `p >= 0,0125` wajib diberi label **eksploratif**.
- **Ekspektasi realistis live:** Potong kira-kira **setengah (`~50%`)** dari Sharpe/CAGR backtest pada data *burned*.

---

## 2. Masalah yang Ditargetkan (0 Tuning Indikator)

Pada uji sebelumnya ([RESULTS.md](file:///Users/naufal/Projects/trml/research_notes/2026-12-26_idio_altbtc_sleeve/RESULTS.md)), `I2_IDIO8H_S` lolos **`13/14` kriteria Stage 1** (`+\$366,73` vs `+\$305,25`, Sharpe `1,296`, `DD95 34,16%`, `PF_comp 1,595`, `Ex-Top-10 +\$43,77`, korelasi `+0,062`, untung di 3/3 rezim BTC terutama chop `+\$66,97`). Satu-satunya syarat yang meleset tipis adalah **`coreNet = 88,56%`** (vs ambang `92%`) akibat kompetisi slot di `MaxSlots=6` (`SLV6 GLOBAL_RESERVE` naik `148 → 565`, `SLV3` fills `893 → 773`).

Eksperimen ini **tidak** mengubah indikator sinyal `I2_IDIO8H_S` (`ALT/BTC` `EMA20/50`, `Donch20`, `ER20_r >= 0,25`, `Close_USD < EMA20_USD`, `Funding >= -0,0005`). Yang diuji murni **arsitektur slot anti-bentrok**, **plateau `4h` Short-only**, dan **tipe eksekusi pasif `LIMIT 4h`**:

| ID Varian | Trial # | Perubahan Eksak (Seluruh Pagar Stage 4 & Sinyal `E0_CTRL` Utuh) |
|---|---:|---|
| **`E0_CTRL`** | — *(kontrol)* | `config/strategy.env` beku (`MaxSlots=6`, `MaxDir=5`, `SLV6 Reserve=1`) |
| **`C1_I2_FROZEN`** | `469` *(0 baru)* | `I2_IDIO8H_S` beku persis (`8h` Short `ALT/BTC`, `MARKET`, `MaxOwn=2`, `Reserve=1`, `MaxSlots=6`, `MaxDir=5`, `RiskScale=0,50`) |
| **`C2_I2_SLOT1`** | `472` | Sama dengan `C1`, isolasi diperketat: `MaxOwnSlots=1`, `ReserveCoreSlots=2` (`MaxSlots=6`, `MaxDir=5`) |
| **`C3_I2_SLOTS8`** | `473` | Sama dengan `C1`, tambah ruang slot khusus pendamping tanpa menaikkan heat cap: `MaxSlots=8`, `MaxDirSlots=6`, `SLV6.ReserveCoreSlots=2`, `IDIO8H_S MaxOwnSlots=2`, `ReserveCoreSlots=2` (`MARKET`) |
| **`C4_IDIO4H_S_LIM`** | `474` | Plateau `4h` Short-only + maker `LIMIT`: `4h` `ALT/BTC` (`Donch30`, `EMA20/50`, `ER20_r >= 0,25`, `Close_USD < EMA20_USD`, `Funding >= -0,0005`), `LIMIT TTL 4h`, `SL = 2,5×ATR14_4h [2%, 8%]`, native Chandelier `2,8×ATR14_4h`, `MaxHold=168h`, `Cooldown=12h`, `MaxSlots=8`, `MaxDir=6`, `SLV6.Reserve=2`, `MaxOwn=2`, `Reserve=2`, `RiskScale=0,50` |
| **`C5_I2_LIM4H`** | `475` | Sama persis dengan `C3_I2_SLOTS8` (`8h` Short `ALT/BTC`, `MaxSlots=8`, `MaxDir=6`, `Reserve=2`), ubah tipe entry dari `MARKET` → **`LIMIT` post-only `TTL 4h`** (jangkar `BestAsk` untuk Short) |

Seluruh varian menjaga: `E0_CTRL` (`SLV2 + SLV3 + SLV6`) selalu diprioritaskan lebih dulu, isolasi simbol penuh (tidak pernah membuka simbol yang sedang aktif), universe PIT `Top 80`, `Vol24h >= \$25 juta`, `Age >= 180 hari`, `MinNotional <= \$10`, dan ranking `|Close_r/EMA50_r - 1| × ER20_r`.

---

## 3. Kriteria Lolos & Gugur (Terkunci Sebelum Run Pertama)

### Tahap 1 — `1.75×` Annual `2022..2026` + `1.75×` Altseason `2020-05..2021-12`

Varian `C2..C5` dinyatakan **`PASS PHASE 1`** hanya jika **SELURUH** syarat berikut terpenuhi:

1. **Anti-Bentrok / Tanpa Kanibalisasi (`2022..2026`):** `core_fills >= 1.276` (`>= 95%` dari `1.343`) DAN `core_net >= +\$289,99` (`>= 95%` dari `+\$305,25`).
2. **Kuantitas & Anti-Herding:** `Trades/Day >= 0,898` (`>= E0 × 1,20`), `comp_fills >= 150`, `comp_min_notional <= 3,0%`, `corr_vs_e0 < 0,30`, `pct_on_e0_zero_days >= 40%`.
3. **Kualitas & Keunggulan Portofolio:**
   - Pendamping: `comp_pf >= 1,20`, `comp_mean_r >= +0,08R`, `comp_ex_top5_net > \$0`, `comp_pos_years >= 3/5`.
   - Portofolio: `Pooled Net > +\$335,25` (`E0 + \$30`), `PF > 1,303`, `Sharpe > 1,214` (`E0 + 0,08`), `Worst Annual DD <= 23,88%`, `DD95 <= 40,81%`, `Pos Years >= 4/5`, `Drop-Best-Year Net > +\$171,99`.
4. **Ketahanan *Altseason* (`2020-05..2021-12`, `1.75×`, `\$200`):** `Net_2020_21 >= E0_2020_21 - \$25,00` DAN `DD_2020_21 <= E0_DD_2020_21 + 5,0 pp`.

### Tahap 2 — Stres Penuh Otomatis (`1.00× / 2.50×` Annual + `1.00× / 1.75× / 2.50×` Continuous `2022..2026` + `1.00× / 2.50×` Altseason `2020..2021`)

- Dijalankan otomatis untuk **`E0_CTRL`**, **`C1_I2_FROZEN`**, dan setiap varian `C2..C5` yang lolos Phase 1 (atau bila `0` lolos ketat `95%`, satu varian `C2..C5` ber-Sharpe tertinggi semata-mata sebagai diagnostik stres).
- Syarat lulus stres penuh: `Annual Net 2.50× > +\$251,58`, `comp_net 2.50× > \$0`, dan `comp_pf 2.50× > 1,05`.
- *Paired Daily MBB* (`blockDays=10`, `5.000` iterasi, seed `42`) dibandingkan terhadap Bonferroni `p < 0,0125`.

**Catatan:** Setelah run pertama dimulai, `PREREG.md` ini **tidak boleh diedit**.
