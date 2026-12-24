# PREREG — TRML Clean Engineering Program (Stages 0–8)

- **Date:** 2026-12-24
- **Base Commit / Archive Tag:** `58ba784` (`archive/pre-clean-engineering-2026-12-24`)
- **Working Branch:** `feat/clean-engineering`
- **Deployment Option:** **6A** — Leave `farikh` running its existing forward test untouched throughout Stages 0–5. Do not mutate or deploy `farikh` until Stages 3–5 and Stage 6 Binance demo checks pass.
- **Honest Cumulative Trial Count:** `N = 456` (`2N = 912`) — zero new strategy/parameter trials added by this engineering program.

## 1. Scope & Staging Policy

1. **Stage 0–2 (Safety Net, Governance, Remaining Live Guards):**
   - Archive tag at `58ba784` before any deletions.
   - Deterministic offline Golden Replay baseline (S5A: SLV2 LIMIT + SLV3 LIMIT + SLV6 MARKET, `2026-01-01..2026-06-30`, 660 PIT symbols, 149 trades: SLV2=31, SLV3=96, SLV6=22).
   - Track `research_notes/*/PREREG.md` and `.agents/skills/research-protocol/SKILL.md` in git.
   - Add GitHub Actions CI (`gofmt`, `go vet`, `go test -race`, Linux amd64 build).
   - Align Go toolchain version (`go.mod` `1.25.1`, `Dockerfile` `golang:1.25-alpine`, CI from `go.mod`).
   - Upgrade `modernc.org/sqlite` past SQLite 3.46 WAL corruption range (`sqlite_version() >= 3.51.3`).
   - Fix `B9`: enrich live closed-trade `NetPnL` with Binance signed `FUNDING_FEE` income (`/fapi/v1/income`, no `page` param).
   - Live startup safety preflight: verify one-way position mode (`dualSidePosition == false`) for all live runs and strict API key restrictions (`/sapi/v1/account/apiRestrictions`) for mainnet.

2. **Stage 3 (Dead-Code Pruning & Sleeve Loop Cleanup — NO Forward-Test Reset):**
   - Delete `cmd/smartlab` and `internal/analytics` (preserved at `archive/pre-clean-engineering-2026-12-24`; migrate useful MTM Monte Carlo helper first).
   - Delete AI Copilot / Gemini code (preserving `IPRateLimiter` used by dashboard PIN lockout).
   - Delete `SLV4` and `SLV5` strategy code and dead env keys (preserving DB historical text readability).
   - Delete dead `TP1` branches in the live broker.
   - Delete unreachable deadcode functions and obsolete storage wrappers.
   - Convert per-sleeve loops to iterate `AllSleeveSpecs()`.
   - **Acceptance Gate:** All tests pass and Golden Replay CSV hashes remain **bit-for-bit identical** to baseline.

3. **Stage 4 (Portfolio Risk Rules & Single Config Source — Resets Forward Test):**
   - Portfolio heat cap: **3% directional / 4% total** open risk (including pending orders + fees/slippage reserve).
   - Peak drawdown kill-switch: **`MAX_PEAK_DRAWDOWN_PCT = -0.25`** enforced in both live and dry-run, persisted across restarts.
   - Single-door hard caps: max **15 orders/day**, max **4× equity gross notional** (including pending orders), immutable code ceilings (env may only tighten).
   - Single unified strategy/risk config file in git shared by server and backtest (secrets remain separate on server), plus SHA-256 config fingerprint recorded on each trade.

4. **Stage 5 (Position Owner Actor & Explicit State Machine — Combined with Stage 4 for 1× Reset):**
   - Single goroutine/actor owning position state with explicit states (`Idle -> Submitting -> Open-unprotected -> Protected -> Closing -> Closed`).
   - Thin exchange adapters for live (Binance) and dry-run (simulated exchange) so live execution bugs surface in dry-run.
   - Acceptance gate: shadow compare against legacy broker, all legacy broker tests pass, randomized event-order invariants hold, crash recovery at every step restores valid protection.

5. **Order Execution Policy (A1 Residual Risk):**
   - Retain **`GTX` post-only** LIMIT orders for `SLV2` and `SLV3` to preserve the S5A cost profile.
   - Accept the bounded residual risk of a power outage during a LIMIT fill, mitigated by synchronous `live_entry_intents` persistence and immediate boot-time protection repair.

## 2. Stage 7 — Frozen Forward-Test Pass / Fail / Pause Criteria

Written **before** the new forward test starts. Must NOT be changed mid-test.

- **Pass (technical readiness only; PnL is NOT a pass criterion):**
  - `>= 30` filled entries
  - `>= 30` exits via stop loss / trailing stop
  - `>= 90%` decision parity with replay
  - `0` unprotected-position incidents
  - `SLV2` or `SLV6` entered at least once
- **Immediate Fail:**
  - Any single unprotected-position incident.
- **Pause & Review:**
  - Drawdown `<= -13R` within 30 days, OR
  - Drawdown `<= -20R` within 90 days, OR
  - Mean stop slippage `> 18 bps` after 30 stop fills.

## 3. Stage 8 — Micro-Live Budget

- Dedicated Binance sub-account holding only bot capital, API key restricted to VPS IPv4 with read + futures only (no withdrawal/transfer).
- Micro-live risk per trade: **`RISK_PER_TRADE_PCT = 0.005`** (0.5%).
- Exact USDT tuition cap ("uang sekolah" — amount willing to lose 100%): **`[KONFIRMASI USER SEBELUM LIVE]`**.
- Permanent stop if tuition cap is exhausted. Capital only scales via pre-registered sequential test, never from short-term winning streaks.
