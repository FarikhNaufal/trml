'use strict';

// =========================================================================
// TRML_DESK — WebTUI Fixed-Viewport Controller (Pure Vanilla JS)
// =========================================================================

const POLL_SUMMARY_IDLE_MS = 5000;
const POLL_SUMMARY_ACTIVE_MS = 3000;
const POLL_SCANNER_MS = 5000;
const THEMES = ['obsidian', 'catppuccin-mocha', 'nord', 'gruvbox-dark-hard'];

const state = {
  pinRequired: false,
  pinVerified: false,
  storedPin: '',
  pinSubmitting: false,

  activeTab: 'desk', // 'desk' | 'signals' | 'ledger' | 'copilot'
  activeSlotsCount: 0,
  maxSlots: 6,
  selectedPosSymbol: '',
  posLastTickMap: new Map(),
  posFlashTimer: null,

  lastSummaryData: null,
  lastScannerCoins: [],
  lastScanDiagnostics: null,
  scannerFilter: '',
  scannerPodFilter: 'ALL',

  signalsPage: 1,
  signalsLimit: 25,
  signalsTotal: 0,
  signalsTotalPages: 1,
  signalsDecision: 'ALL',
  signalsStrategy: 'ALL',
  signalsSymbol: '',
  signalRecordsById: new Map(),

  tradesPage: 1,
  tradesLimit: 25,
  tradesTotal: 0,
  tradesTotalPages: 1,
  tradesStatus: 'ALL',
  tradesStrategy: 'ALL',
  tradesByClientId: new Map(),

  summaryTimer: null,
  scannerTimer: null,
  pollingGen: 0,
  summaryInFlight: false,
  scannerInFlight: false,
  signalsReqSeq: 0,
  tradesReqSeq: 0,
  autopsyRequestSeq: 0,
  consecutiveErrors: 0,

  aiRequestSeq: 0,
  aiRawMarkdown: ''
};

// -------------------------------------------------------------------------
// Security & Formatting Helpers
// -------------------------------------------------------------------------
function escapeHtml(val) {
  if (val === null || val === undefined) return '';
  return String(val)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function showToast(level, title, msg = '') {
  const host = document.getElementById('tui-toasts');
  if (!host) return;
  const el = document.createElement('div');
  el.className = `tui-toast${level === 'error' ? ' is-error' : level === 'warn' ? ' is-warn' : ''}`;
  el.innerHTML = `<div class="c-cyan"><strong>${escapeHtml(title)}</strong></div>${msg ? `<div class="tui-muted">${escapeHtml(msg)}</div>` : ''}`;
  host.appendChild(el);
  setTimeout(() => {
    el.remove();
  }, 4200);
}

function fmtMoney(val, showSign = false) {
  const n = Number(val || 0);
  if (!Number.isFinite(n)) return '$0.00';
  const abs = Math.abs(n).toLocaleString('en-US', {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2
  });
  if (n < 0) return `-$${abs}`;
  if (showSign && n > 0) return `+$${abs}`;
  return `$${abs}`;
}

function fmtPrice(val) {
  const n = Number(val || 0);
  if (!Number.isFinite(n) || n === 0) return '0';
  const abs = Math.abs(n);
  if (abs >= 1000) return n.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  if (abs >= 10) return n.toFixed(3);
  if (abs >= 0.1) return n.toFixed(4);
  return n.toFixed(5);
}

function fmtPct(val, decimals = 2, showSign = false) {
  const n = Number(val || 0);
  if (!Number.isFinite(n)) return '0.00%';
  const prefix = showSign && n > 0 ? '+' : '';
  return `${prefix}${n.toFixed(decimals)}%`;
}

function fmtFunding(val) {
  const pct = Number(val || 0) * 100;
  if (!Number.isFinite(pct)) return '0.0000%';
  return `${pct > 0 ? '+' : ''}${pct.toFixed(4)}%`;
}

function fmtDuration(sec) {
  const s = Math.max(0, Math.floor(Number(sec || 0)));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function fmtUTC(iso) {
  if (!iso) return '--:--:--';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return escapeHtml(iso);
  const pad = (x) => String(x).padStart(2, '0');
  return `${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())}`;
}

function fmtShortTimeUTC(iso) {
  if (!iso) return '--:--:--';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '--:--:--';
  const pad = (x) => String(x).padStart(2, '0');
  return `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())}`;
}

const STRATEGY_META = {
  SLV2_CTA4H_L_100M: { short: 'SLV2_L', name: 'SLV2 CTA 4h Trend Following LONG ($100M+)',        pod: 'SLV2', tf: '4h', tagCls: 'tag-strat-core' },
  SLV3_TREND2H_S:    { short: 'SLV3_S', name: 'SLV3 2h Trend Following SHORT ($25M+)',            pod: 'SLV3', tf: '2h', tagCls: 'tag-pod-cta' },
  SLV4_CARRY4H_L:    { short: 'SLV4_L', name: 'SLV4 4h Negative-Carry Squeeze LONG ($25M+)',      pod: 'SLV4', tf: '4h', tagCls: 'tag-strat-core' },
  SLV5_PULLBACK1H_S: { short: 'SLV5_S', name: 'SLV5 1h EMA20 Pullback Rejection SHORT (Standby)', pod: 'SLV5', tf: '1h', tagCls: 'tag-pod-maj' },
  SLV6_H8TREND_L:    { short: 'SLV6_L', name: 'SLV6 8h Slow Trend Breakout LONG (Companion)',     pod: 'SLV6', tf: '8h', tagCls: 'tag-strat-bo' }
};

function getStrategyMeta(raw) {
  const key = String(raw || 'UNKNOWN').trim().toUpperCase();
  if (STRATEGY_META[key]) return { id: key, ...STRATEGY_META[key] };
  return { id: key, short: key.slice(0, 10), name: key, pod: 'DUO', tf: '4h', tagCls: 'tag-muted' };
}

function fmtStrategyShort(raw) {
  return getStrategyMeta(raw).short;
}

function renderStrategyTag(raw, showTF = false) {
  const m = getStrategyMeta(raw);
  const label = showTF ? `${m.short} ${m.tf}` : m.short;
  return `<span class="tui-tag ${m.tagCls}" title="${escapeHtml(`${m.name} (${m.tf})`)}">${escapeHtml(label)}</span>`;
}

function fmtPriceOrDash(val) {
  const n = Number(val || 0);
  if (!Number.isFinite(n) || n <= 0) return '<span class="tui-muted">--</span>';
  return fmtPrice(n);
}

function fmtTierLabel(pos) {
  const tier = Number(pos.protection_tier || 0);
  if (tier >= 3) return pos.is_break_even ? '[TRAIL+]' : '[TRAIL]';
  if (tier === 2) return '[LOCK]';
  if (tier === 1 || pos.is_break_even) return '[BE]';
  return '';
}

function fmtTierClass(pos) {
  const tier = Number(pos.protection_tier || 0);
  if (tier >= 3) return pos.is_break_even ? 'c-green' : 'c-amber';
  if (tier === 2) return 'c-green';
  if (tier === 1 || pos.is_break_even) return 'c-cyan';
  return 'c-amber';
}

function fmtQty(val) {
  const s = String(val ?? '').trim();
  if (!s) return '0';
  const n = Number(s);
  if (!Number.isFinite(n)) return escapeHtml(s);
  return escapeHtml(s.includes('.') ? s.replace(/\.?0+$/, '') : s);
}

function isDecisionApproved(raw) {
  const up = String(raw || '').toUpperCase().trim();
  return up.startsWith('APPROV') || up === 'EXECUTED';
}

function fmtExitReasonTag(raw, netPnl = 0) {
  const key = String(raw || '--').trim().toUpperCase();
  const pnl = Number(netPnl || 0);
  if (
    key === 'TRAILING_STOP' ||
    key === 'TIME_STOP_MAX_HOLDING' ||
    key === 'TIME_STOP_STALE_LOSS' ||
    key === 'H8_DONCH10_EXIT' ||
    key === 'H8_EMA50_EXIT' ||
    key === 'OFFLINE_CLOSED' ||
    key === 'STALE_LOSS_EXIT' ||
    key === 'MANUAL_CLOSE' ||
    key === 'EXCHANGE_CLOSED' ||
    key === 'EMERGENCY_CLOSE_SL_PLACEMENT_FAIL' ||
    key === 'EMERGENCY_CLOSE_SL_REPAIR_FAIL' ||
    key === 'EMERGENCY_CLOSE_SL_BREACHED' ||
    key === 'ORPHAN_EMERGENCY_CLOSE'
  ) {
    const labelMap = {
      TRAILING_STOP: 'TRAIL',
      TIME_STOP_MAX_HOLDING: 'TIME_STOP',
      TIME_STOP_STALE_LOSS: 'STALE_EXIT',
      H8_DONCH10_EXIT: 'DONCH10',
      H8_EMA50_EXIT: 'EMA50_8H',
      STALE_LOSS_EXIT: 'STALE_EXIT',
      OFFLINE_CLOSED: 'OFFLINE',
      MANUAL_CLOSE: 'MANUAL',
      EXCHANGE_CLOSED: 'EXCHANGE',
      EMERGENCY_CLOSE_SL_PLACEMENT_FAIL: 'EMERG_SL',
      EMERGENCY_CLOSE_SL_REPAIR_FAIL: 'EMERG_RPR',
      EMERGENCY_CLOSE_SL_BREACHED: 'EMERG_SL',
      ORPHAN_EMERGENCY_CLOSE: 'ORPHAN'
    };
    const cls = pnl > 0 ? 'tag-win' : pnl < 0 ? 'tag-loss' : 'tag-muted';
    return { label: labelMap[key] || key.slice(0, 14), cls };
  }
  const map = {
    TAKE_PROFIT: { label: 'TP', cls: 'tag-win' },
    PARTIAL_TAKE_PROFIT: { label: 'TP1', cls: 'tag-win' },
    PARTIAL_TP1: { label: 'TP1', cls: 'tag-win' },
    PROFIT_LOCK: { label: 'LOCK', cls: 'tag-win' },
    STOP_LOSS: { label: 'SL', cls: 'tag-loss' },
    BREAK_EVEN: { label: 'BE', cls: 'tag-be' }
  };
  return map[key] || { label: key.slice(0, 14), cls: 'tag-muted' };
}

function sanitizeMarkdown(md) {
  if (!md) return '';
  const escaped = escapeHtml(md);
  const blocks = [];
  const withPlaceholders = escaped.replace(/```([\s\S]*?)```/g, (_, code) => {
    const idx = blocks.length;
    blocks.push(`<pre><code>${code.trim()}</code></pre>`);
    return `\n@@CODEBLOCK_${idx}@@\n`;
  });

  const lines = withPlaceholders.split('\n');
  const out = [];
  let listTag = '';
  const closeList = () => {
    if (listTag) {
      out.push(`</${listTag}>`);
      listTag = '';
    }
  };

  const formatInline = (text) =>
    text
      .replace(/`([^`]+)`/g, '<code>$1</code>')
      .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
      .replace(/\*([^*]+)\*/g, '<em>$1</em>');

  for (const rawLine of lines) {
    const line = rawLine.trim();
    const cbMatch = line.match(/^@@CODEBLOCK_(\d+)@@$/);
    if (cbMatch) {
      closeList();
      out.push(blocks[Number(cbMatch[1])]);
      continue;
    }
    if (!line) {
      closeList();
      continue;
    }
    const olMatch = line.match(/^\d+\.\s+(.*)$/);
    if (line.startsWith('### ')) {
      closeList();
      out.push(`<h3>${formatInline(line.slice(4))}</h3>`);
    } else if (line.startsWith('## ')) {
      closeList();
      out.push(`<h2>${formatInline(line.slice(3))}</h2>`);
    } else if (line.startsWith('# ')) {
      closeList();
      out.push(`<h1>${formatInline(line.slice(2))}</h1>`);
    } else if (line.startsWith('- ') || line.startsWith('* ')) {
      if (listTag !== 'ul') {
        closeList();
        out.push('<ul>');
        listTag = 'ul';
      }
      out.push(`<li>${formatInline(line.slice(2))}</li>`);
    } else if (olMatch) {
      if (listTag !== 'ol') {
        closeList();
        out.push('<ol>');
        listTag = 'ol';
      }
      out.push(`<li>${formatInline(olMatch[1])}</li>`);
    } else {
      closeList();
      out.push(`<p>${formatInline(line)}</p>`);
    }
  }
  closeList();
  return out.join('');
}

// -------------------------------------------------------------------------
// Theme Management
// -------------------------------------------------------------------------
function applyTheme(theme) {
  const chosen = THEMES.includes(theme) ? theme : 'obsidian';
  document.documentElement.setAttribute('data-webtui-theme', chosen);
  const sel = document.getElementById('theme-select');
  if (sel && sel.value !== chosen) sel.value = chosen;
  try {
    localStorage.setItem('trml_theme', chosen);
  } catch (_) {}
}

function cycleTheme() {
  const cur = document.documentElement.getAttribute('data-webtui-theme') || 'obsidian';
  const idx = THEMES.indexOf(cur);
  const next = THEMES[(idx + 1) % THEMES.length];
  applyTheme(next);
  showToast('info', `THEME: ${next.toUpperCase()}`);
}

// -------------------------------------------------------------------------
// Network & PIN Auth
// -------------------------------------------------------------------------
async function apiFetch(url, options = {}) {
  const headers = new Headers(options.headers || {});
  if (state.storedPin) {
    headers.set('X-TRML-PIN', state.storedPin);
  }
  const res = await fetch(url, {
    ...options,
    headers,
    credentials: 'same-origin'
  });

  if (res.status === 401 && !url.startsWith('/api/auth/')) {
    state.pinRequired = true;
    handleUnauthorized();
    const err = new Error('UNAUTHORIZED');
    err.status = 401;
    throw err;
  }

  let data = null;
  const text = await res.text();
  if (text) {
    try {
      data = JSON.parse(text);
    } catch (_) {
      data = { error: text };
    }
  }

  if (!res.ok) {
    const err = new Error((data && (data.message || data.error)) || `HTTP ${res.status}`);
    err.status = res.status;
    err.payload = data;
    throw err;
  }
  return data;
}

function getSavedPin() {
  try {
    const lsPin = localStorage.getItem('trml_pin') || '';
    if (lsPin) return lsPin;
    const ssPin = sessionStorage.getItem('trml_pin') || '';
    if (ssPin) {
      localStorage.setItem('trml_pin', ssPin);
      return ssPin;
    }
  } catch (_) {}
  return '';
}

function savePin(pin) {
  try {
    localStorage.setItem('trml_pin', pin);
  } catch (_) {}
  try {
    sessionStorage.setItem('trml_pin', pin);
  } catch (_) {}
}

function clearSavedPin() {
  try {
    localStorage.removeItem('trml_pin');
  } catch (_) {}
  try {
    sessionStorage.removeItem('trml_pin');
  } catch (_) {}
}

function handleUnauthorized() {
  state.pinVerified = false;
  state.storedPin = '';
  clearSavedPin();
  stopPolling();
  showPinOverlay('Session locked or PIN invalid.');
}

function showPinOverlay(errMsg = '') {
  const ov = document.getElementById('pin-overlay');
  const errEl = document.getElementById('pin-error');
  const inp = document.getElementById('pin-input');
  if (ov) ov.classList.remove('hidden');
  if (errEl) {
    if (errMsg) {
      errEl.textContent = errMsg;
      errEl.classList.remove('hidden');
    } else {
      errEl.classList.add('hidden');
    }
  }
  if (inp) {
    inp.value = '';
    setTimeout(() => inp.focus(), 40);
  }
}

function hidePinOverlay() {
  const ov = document.getElementById('pin-overlay');
  if (ov) ov.classList.add('hidden');
}

async function initAuth() {
  let statusKnown = false;
  try {
    const status = await apiFetch('/api/auth/status');
    state.pinRequired = Boolean(status && status.pin_required);
    statusKnown = true;
  } catch (_) {
    statusKnown = false;
  }

  const lockBtn = document.getElementById('btn-lock');
  if (lockBtn) lockBtn.classList.toggle('hidden', !state.pinRequired);

  if (statusKnown && !state.pinRequired) {
    state.pinVerified = true;
    hidePinOverlay();
    return true;
  }

  const cached = getSavedPin();
  if (cached || !statusKnown) {
    if (cached) state.storedPin = cached;
    try {
      await apiFetch('/api/summary');
      state.pinVerified = true;
      hidePinOverlay();
      return true;
    } catch (err) {
      if (err && err.status === 401) {
        state.pinRequired = true;
        state.storedPin = '';
        clearSavedPin();
        state.pinVerified = false;
        showPinOverlay('');
        return false;
      }
      if (err && err.status === 429) {
        state.pinRequired = true;
        state.pinVerified = false;
        showPinOverlay(err.message || 'Too many failed attempts. Please wait and retry.');
        return false;
      }
      if (!statusKnown) {
        state.pinVerified = false;
        showPinOverlay('Dashboard server unreachable. Retry or enter PIN.');
        return false;
      }
      state.pinVerified = true;
      hidePinOverlay();
      return true;
    }
  }

  state.pinVerified = false;
  showPinOverlay('');
  return false;
}

// -------------------------------------------------------------------------
// Render: Header, Ticker, Overview Panels (DESK Tab)
// -------------------------------------------------------------------------
function updateConnectionState(ok, errMsg = '') {
  const sysPill = document.getElementById('pill-sys');
  const footerState = document.getElementById('footer-sync-state');

  if (ok) {
    state.consecutiveErrors = 0;
    if (footerState) {
      footerState.textContent = 'LIVE SYNC';
      footerState.className = 'c-green';
    }
  } else {
    state.consecutiveErrors += 1;
    if (footerState) {
      footerState.textContent = errMsg ? `ERR: ${errMsg.slice(0, 28)}` : 'SYNC RETRYING';
      footerState.className = 'c-red';
    }
    if (sysPill && state.consecutiveErrors >= 3) {
      sysPill.textContent = 'SYS: ERR';
      sysPill.className = 'tui-pill pill-red';
    }
  }
}

function renderSummary(data) {
  if (!data) return;
  state.lastSummaryData = data;
  state.activeSlotsCount = Number(data.active_slots || 0);
  state.maxSlots = Math.max(1, Number(data.max_slots || 6));

  const equity = Number(data.equity || 0);
  const avail = Number(data.balance || 0);
  const ddPct = Number(data.daily_drawdown_pct || 0) * 100;
  const maxDdPct = Number(data.max_daily_drawdown_pct || -0.03) * 100;
  const weeklyDdPct = Number(data.weekly_drawdown_pct || 0) * 100;
  const maxWeeklyDdPct = Number(data.max_weekly_drawdown_pct || 0) * 100;
  const peakDdPct = Number(data.drawdown_from_peak_pct || 0) * 100;
  const stats = data.stats || {};
  const netPnL = Number(stats.total_net_pnl_usdt || 0);
  const telem = data.telemetry || {};

  // Header Pills
  const modePill = document.getElementById('pill-mode');
  if (modePill) {
    const env = String(data.env || 'DRY-RUN').toUpperCase();
    modePill.textContent = `MODE: ${env}`;
    modePill.className = `tui-pill ${env === 'LIVE' ? 'pill-amber' : 'pill-cyan'}`;
  }
  const sysPill = document.getElementById('pill-sys');
  if (sysPill) {
    if (data.circuit_breaker) {
      sysPill.textContent = 'SYS: BREAKER';
      sysPill.className = 'tui-pill pill-red';
    } else {
      sysPill.textContent = 'SYS: OK';
      sysPill.className = 'tui-pill pill-green';
    }
  }
  const sidePill = document.getElementById('pill-side');
  if (sidePill) {
    const slv2On = Boolean(telem.slv2_enabled);
    const slv3On = Boolean(telem.slv3_enabled);
    const slv4On = Boolean(telem.slv4_enabled);
    const slv5On = Boolean(telem.slv5_enabled);
    const slv6On = Boolean(telem.slv6_enabled);
    const hasLong = slv2On || slv4On || slv6On;
    const hasShort = slv3On || slv5On;
    const activeCount = Number(slv2On) + Number(slv3On) + Number(slv4On) + Number(slv5On) + Number(slv6On);
    if (hasLong && hasShort) {
      sidePill.textContent = `SIDE: S+L (${activeCount}-SLEEVE)`;
      sidePill.className = 'tui-pill pill-cyan';
    } else if (hasShort) {
      const shortIds = [slv3On ? 'SLV3' : '', slv5On ? 'SLV5' : ''].filter(Boolean);
      sidePill.textContent = `SIDE: SHORT (${shortIds.join('+')})`;
      sidePill.className = 'tui-pill pill-red';
    } else if (hasLong) {
      const longIds = [slv2On ? 'SLV2' : '', slv4On ? 'SLV4' : '', slv6On ? 'SLV6' : ''].filter(Boolean);
      sidePill.textContent = `SIDE: LONG (${longIds.join('+')})`;
      sidePill.className = 'tui-pill pill-green';
    } else {
      const side = String(telem.allowed_side || 'D1_DUO_PURE').toUpperCase();
      sidePill.textContent = `SIDE: ${side}`;
      sidePill.className = 'tui-pill pill-muted';
    }
  }

  // DESK Panel 1: Account & Performance
  const activePods = Array.isArray(telem.active_pods) ? telem.active_pods : [];
  const totalTrades = Number(stats.total_trades || 0);
  const winsCnt = Number(stats.wins_count || 0);
  const beCnt = Number(stats.break_even_count || 0);
  const lossesCnt = Number(stats.losses_count || 0);
  setText('perf-trades-badge', `${totalTrades} TRADES`);
  setText('perf-tally', `${winsCnt}W·${beCnt}B·${lossesCnt}L`);

  setText('perf-equity', fmtMoney(equity));
  const marginUsedPct = equity > 0 ? Math.min(100, Math.max(0, Math.round(((equity - avail) / equity) * 100))) : 0;
  setText('perf-avail-sub', `FREE ${fmtMoney(avail)} · ${marginUsedPct}% USED`);

  const realizedEq = Number(data.realized_equity != null ? data.realized_equity : equity);
  const baselineEq = realizedEq - netPnL;
  const roiPct = baselineEq > 0 ? (netPnL / baselineEq) * 100 : 0;
  const perfNetEl = document.getElementById('perf-net-pnl');
  if (perfNetEl) {
    perfNetEl.textContent = fmtMoney(netPnL, true);
    perfNetEl.className = `perf-delta ${netPnL >= 0 ? 'c-green' : 'c-red'}`;
  }
  const perfRoiEl = document.getElementById('perf-roi-pct');
  if (perfRoiEl) {
    perfRoiEl.textContent = `${fmtPct(roiPct, 2, true)} ROI`;
    perfRoiEl.className = `perf-roi-pct ${netPnL >= 0 ? 'c-green' : 'c-red'}`;
  }
  const peakDdEl = document.getElementById('perf-peak-dd');
  if (peakDdEl) {
    const signedPeakDd = peakDdPct > 0 ? -peakDdPct : peakDdPct;
    const isDd = signedPeakDd < -0.005;
    peakDdEl.textContent = `PEAK DD ${isDd ? fmtPct(signedPeakDd, 2, true) : '0.00%'}`;
    peakDdEl.className = `perf-dd-pill ${isDd ? 'dd-warn' : ''}`.trim();
  }

  const wrVal = Number(stats.win_rate_pct || 0);
  const wrEl = document.getElementById('perf-winrate');
  if (wrEl) {
    wrEl.textContent = fmtPct(wrVal, 1);
    wrEl.className = `kpi-v ${totalTrades > 0 ? (wrVal >= 50 ? 'c-green' : 'c-red') : ''}`.trim();
  }
  const pfVal = Number(stats.profit_factor || 0);
  const pfEl = document.getElementById('perf-pf');
  if (pfEl) {
    pfEl.textContent = pfVal.toFixed(2);
    pfEl.className = `kpi-v ${pfVal >= 1.2 ? 'c-green' : pfVal > 0 && pfVal < 1 ? 'c-red' : 'c-cyan'}`;
  }
  setText('perf-rr', Number(stats.realized_rr || 0).toFixed(2));
  const avgWlEl = document.getElementById('perf-avg-wl');
  if (avgWlEl) {
    const avgW = escapeHtml(fmtMoney(stats.avg_win_usdt || 0));
    const avgL = escapeHtml(fmtMoney(Math.abs(stats.avg_loss_usdt || 0)));
    avgWlEl.innerHTML = `<span class="c-green">${avgW}</span><span class="tui-muted">/</span><span class="c-red">${avgL}</span>`;
  }

  let slv2Used = 0;
  let slv3Used = 0;
  let slv4Used = 0;
  let slv5Used = 0;
  let slv6Used = 0;
  activePods.forEach((p) => {
    const id = String(p.id || '').toUpperCase();
    const u = Math.max(0, Number(p.used_slots || 0));
    if (id === 'SLV2') slv2Used += u;
    else if (id === 'SLV3') slv3Used += u;
    else if (id === 'SLV4') slv4Used += u;
    else if (id === 'SLV5') slv5Used += u;
    else if (id === 'SLV6') slv6Used += u;
  });

  setText('val-slots', `${state.activeSlotsCount} / ${state.maxSlots}`);
  const tipParts = [];
  if (telem.slv2_enabled || slv2Used > 0) tipParts.push(`S2:${slv2Used}`);
  if (telem.slv3_enabled || slv3Used > 0) tipParts.push(`S3:${slv3Used}`);
  if (telem.slv4_enabled || slv4Used > 0) tipParts.push(`S4:${slv4Used}`);
  if (telem.slv5_enabled || slv5Used > 0) tipParts.push(`S5:${slv5Used}`);
  if (telem.slv6_enabled || slv6Used > 0) tipParts.push(`S6:${slv6Used}`);
  if (tipParts.length === 0) tipParts.push(`S2:${slv2Used}`, `S3:${slv3Used}`, `S6:${slv6Used}`);
  const slotMeterEl = document.getElementById('slot-seg-meter');
  if (slotMeterEl) {
    const totalPool = Math.max(1, state.maxSlots);
    const usedClasses = [];
    for (let i = 0; i < slv2Used; i++) usedClasses.push('is-used seg-core');
    for (let i = 0; i < slv4Used; i++) usedClasses.push('is-used seg-core');
    for (let i = 0; i < slv6Used; i++) usedClasses.push('is-used seg-bo');
    for (let i = 0; i < slv3Used; i++) usedClasses.push('is-used seg-cta');
    for (let i = 0; i < slv5Used; i++) usedClasses.push('is-used seg-maj');
    while (usedClasses.length < state.activeSlotsCount) usedClasses.push('is-used seg-core');

    let segHtml = `<div class="slot-seg-group" style="flex:${totalPool}" title="${escapeHtml(`SHARED POOL: ${state.activeSlotsCount}/${totalPool} (${tipParts.join(' · ')})`)}">`;
    for (let i = 0; i < totalPool; i++) {
      segHtml += `<span class="slot-seg ${usedClasses[i] || ''}"></span>`;
    }
    segHtml += '</div>';
    slotMeterEl.innerHTML = segHtml;
  }
  setText('val-slots-pods', `${tipParts.join(' · ')} / ${state.maxSlots} MAX`);

  renderDrawdownGauge('val-dd', 'bar-dd', 'val-dd-limit', ddPct, maxDdPct, true);
  renderDrawdownGauge('val-weekly-dd', 'bar-weekly-dd', 'val-weekly-dd-limit', weeklyDdPct, maxWeeklyDdPct, false);

  setBar('bar-margin', marginUsedPct, marginUsedPct >= 75 ? 'fill-red' : marginUsedPct >= 40 ? 'fill-amber' : 'fill-cyan');
  const valMarginPctEl = document.getElementById('val-margin-pct');
  if (valMarginPctEl) {
    valMarginPctEl.textContent = `${marginUsedPct}%`;
    valMarginPctEl.className = `gauge-v ${marginUsedPct >= 75 ? 'c-red' : marginUsedPct >= 40 ? 'c-amber' : ''}`.trim();
  }
  setText('val-margin', `${fmtMoney(avail)} FREE`);

  // DESK Panel 2: Equity Curve
  renderEquityCurve(Array.isArray(data.equity_curve) ? data.equity_curve : [], realizedEq);

  // DESK Panel 3: Macro & Universe Diagnostics
  const regBadge = document.getElementById('macro-regime-badge');
  const regime = String(telem.macro_regime || 'UNKNOWN').toUpperCase();
  if (regBadge) {
    regBadge.textContent = regime;
    regBadge.className = `tui-pill ${
      regime === 'BULL' ? 'pill-green' :
      regime === 'BEAR' ? 'pill-red' :
      regime === 'CHOP' ? 'pill-lavender' : 'pill-muted'
    }`;
  }
  const erVal = Number(telem.macro_er || 0);
  setText('macro-er-vol', `${erVal.toFixed(2)} ER`);

  const ret24 = Number(telem.macro_return_24h_pct || 0);
  const retEl = document.getElementById('macro-ret24');
  if (retEl) {
    retEl.textContent = fmtPct(ret24, 2, true);
    retEl.className = `mono-val ${ret24 >= 0 ? 'c-green' : 'c-red'}`;
  }

  const regimePct = regime === 'BULL' ? 100 : regime === 'CHOP' ? 50 : regime === 'BEAR' ? 15 : 0;
  setBar('bar-breadth', regimePct, regime === 'BULL' ? 'fill-green' : regime === 'BEAR' ? 'fill-red' : 'fill-amber');
  setText('val-breadth', regime);

  const guardEl = document.getElementById('macro-cluster');
  if (guardEl) {
    if (telem.stoploss_guard_paused) {
      guardEl.textContent = `PAUSED ${telem.stoploss_guard_until_utc ? fmtShortTimeUTC(telem.stoploss_guard_until_utc) : ''}`;
      guardEl.className = 'mono-val c-red';
    } else {
      guardEl.textContent = 'CLEAR';
      guardEl.className = 'mono-val c-green';
    }
  }

  const podsEl = document.getElementById('macro-pods');
  if (podsEl) {
    if (activePods.length > 0) {
      podsEl.textContent = `${activePods.length} SLEEVES · ${state.maxSlots} SLOTS`;
      podsEl.className = 'mono-val c-cyan';
    } else {
      const podParts = [];
      if (telem.slv2_enabled || Number(telem.slv2_count || 0) > 0) podParts.push(`S2(${Number(telem.slv2_count || 0)}c)`);
      if (telem.slv3_enabled || Number(telem.slv3_count || 0) > 0) podParts.push(`S3(${Number(telem.slv3_count || 0)}c)`);
      if (telem.slv4_enabled || Number(telem.slv4_count || 0) > 0) podParts.push(`S4(${Number(telem.slv4_count || 0)}c)`);
      if (telem.slv5_enabled || Number(telem.slv5_count || 0) > 0) podParts.push(`S5(${Number(telem.slv5_count || 0)}c)`);
      if (telem.slv6_enabled || Number(telem.slv6_count || 0) > 0) podParts.push(`S6(${Number(telem.slv6_count || 0)}c)`);
      podsEl.textContent = podParts.length > 0 ? `${podParts.join(' · ')} · ${state.maxSlots}S` : `3-SLEEVE · ${state.maxSlots}S`;
      podsEl.className = 'mono-val c-cyan';
    }
  }

  const podsListEl = document.getElementById('macro-pods-list');
  if (podsListEl) {
    if (activePods.length > 0) {
      podsListEl.innerHTML = activePods.map((pod) => {
        const pid = String(pod.id || 'DUO').toUpperCase();
        const badgeCls = pid === 'SLV5' ? 'tag-pod-maj' : pid === 'SLV3' ? 'tag-pod-cta' : pid === 'SLV6' ? 'tag-strat-bo' : 'tag-strat-core';
        const strats = Array.isArray(pod.strategies) ? pod.strategies : [];
        const stratHtml = strats.map((s) => renderStrategyTag(s, false)).join('');
        const used = Number(pod.used_slots || 0);
        const maxS = Number(pod.max_slots || state.maxSlots);
        const univ = Number(pod.universe || 0);
        const orderType = String(pod.entry_order_type || '').toUpperCase();
        const orderShort = orderType === 'LIMIT' ? `LMT${pod.limit_ttl ? ` ${pod.limit_ttl}` : ''}` : (orderType === 'MARKET' ? 'MKT' : '');
        const riskNum = Number(pod.risk_pct || 0);
        const nomRiskNum = Number(pod.nominal_risk_pct || 0);
        const riskStr = riskNum > 0 ? `${Number(riskNum.toFixed(2))}%R` : '';
        const nomRiskNote = nomRiskNum > 0 && Math.abs(nomRiskNum - riskNum) > 0.005 ? ` (nom ${Number(nomRiskNum.toFixed(2))}%)` : '';
        const execMeta = [orderShort, riskStr].filter(Boolean).join(' · ');
        const execHtml = execMeta ? `<span class="tui-muted-xs">${escapeHtml(execMeta)}</span>` : '';
        const rowTip = [pod.label || pid, orderType === 'LIMIT' ? `LIMIT${pod.limit_ttl ? ` (${pod.limit_ttl})` : ''}` : orderType, riskNum > 0 ? `Risk ${riskNum}%${nomRiskNote}` : ''].filter(Boolean).join(' · ');
        return `<div class="macro-pod-row" title="${escapeHtml(rowTip)}">
          <div class="macro-pod-head">
            <span class="tui-tag ${badgeCls}">${escapeHtml(pid)}</span>
            <span class="tui-muted-xs">${escapeHtml(pod.timeframe || '--')} ${escapeHtml(pod.side || '--')}</span>
            <span class="tui-muted-xs">${used}/${maxS} · ${univ}c</span>
          </div>
          <div class="macro-pod-strats">${execHtml}${stratHtml}</div>
        </div>`;
      }).join('');
    } else {
      podsListEl.innerHTML = '';
    }
  }

  // Re-sync diagnostics & watchlist badges/buttons with current telemetry
  if (state.lastScanDiagnostics) {
    renderScanDiagnostics(state.lastScanDiagnostics);
  }
  renderWatchlistTable();

  // Active Positions Table & Copilot Selector
  const positions = Array.isArray(data.positions) ? data.positions : [];
  renderActivePositions(positions, telem.scanner_interval || '15m');
  syncCopilotPositionSelector(positions);

  // Copilot Model Pill
  const modelPill = document.getElementById('copilot-model-pill');
  if (modelPill && data.gemini_model) {
    modelPill.textContent = `MODEL: ${String(data.gemini_model).toUpperCase()}`;
  }

  // Ledger Strip KPIs & Strategy Breakdown
  renderLedgerStrip(stats, Array.isArray(data.strategy_stats) ? data.strategy_stats : []);

  // Signals Audit Summary Strip
  if (data.audit_summary) {
    renderSignalsSummaryStrip(data.audit_summary);
  }

  const clockEl = document.getElementById('footer-clock');
  if (clockEl) {
    clockEl.textContent = `${fmtShortTimeUTC(new Date().toISOString())} UTC`;
  }
}

function renderDrawdownGauge(valId, barId, limId, ddPct, maxDdPct, showLimitWhenProfit) {
  const absMax = Math.abs(maxDdPct);
  const ddAbs = Math.abs(ddPct);
  const isProfit = ddPct > 0.005;
  const hasLimit = maxDdPct < -0.0001;
  const barPct = hasLimit && absMax > 0 && ddAbs >= 0.005
    ? Math.min(100, Math.max(1, Number(((ddAbs / absMax) * 100).toFixed(1))))
    : (isProfit && ddAbs >= 0.005 ? 25 : 0);
  const isTripped = hasLimit && ddPct <= maxDdPct;
  const barCls = isProfit ? 'fill-green' : (hasLimit && barPct >= 75) ? 'fill-red' : 'fill-amber';
  setBar(barId, barPct, barCls);

  const valEl = document.getElementById(valId);
  if (valEl) {
    valEl.textContent = ddAbs >= 0.005 ? fmtPct(ddPct, 2, true) : '0.00%';
    const isDanger = hasLimit && ddPct <= maxDdPct * 0.7;
    valEl.className = `gauge-v ${isDanger ? 'c-red' : ddPct < -0.005 ? 'c-amber' : 'c-green'}`;
  }

  const limEl = document.getElementById(limId);
  if (limEl) {
    if (!hasLimit) {
      limEl.textContent = 'LIM OFF';
      limEl.className = 'gauge-foot';
    } else if (isTripped) {
      limEl.textContent = `TRIPPED (${fmtPct(maxDdPct, 1)})`;
      limEl.className = 'gauge-foot c-red';
    } else {
      limEl.textContent = `LIM ${showLimitWhenProfit && isProfit ? fmtPct(absMax, 1, true) : fmtPct(maxDdPct, 1)}`;
      limEl.className = 'gauge-foot';
    }
  }
}

function setText(id, text) {
  const el = document.getElementById(id);
  if (el) el.textContent = text;
}

function setBar(id, pct, colorClass) {
  const el = document.getElementById(id);
  if (!el) return;
  el.style.width = `${Math.max(0, Math.min(100, pct))}%`;
  el.className = `bar-fill ${colorClass}`;
}

function renderEquityCurve(points, fallbackEq) {
  const wrap = document.getElementById('equity-curve-wrap');
  const metaEl = document.getElementById('curve-meta');
  if (!wrap) return;

  if (!points || points.length < 2) {
    if (metaEl) {
      metaEl.textContent = 'NO CLOSED TRADES';
      metaEl.className = 'tui-panel-meta';
    }
    wrap.innerHTML = `<div class="tui-empty-center">Baseline ${escapeHtml(fmtMoney(fallbackEq))} · Equity curve activates after first closed trade.</div>`;
    return;
  }

  const equities = points.map((p) => Number(p.equity || 0));
  let minEq = Math.min(...equities);
  let maxEq = Math.max(...equities);
  if (maxEq - minEq < 0.01) {
    minEq -= 1;
    maxEq += 1;
  } else {
    const pad = (maxEq - minEq) * 0.08;
    minEq -= pad;
    maxEq += pad;
  }

  const firstEq = equities[0];
  const lastEq = equities[equities.length - 1];
  const isGain = lastEq >= firstEq;
  const curveStroke = isGain ? 'var(--accent)' : 'var(--red)';
  const roiPct = firstEq > 0 ? ((lastEq - firstEq) / firstEq) * 100 : 0;
  if (metaEl) {
    const lastTrades = points[points.length - 1].trade_count || (points.length - 1);
    metaEl.textContent = `${lastTrades} TRADES · ${fmtPct(roiPct, 1, true)}`;
    metaEl.className = `tui-panel-meta ${isGain ? 'c-green' : 'c-red'}`;
  }

  const W = 420;
  const H = 132;
  const padL = 6;
  const padR = 54;
  const padT = 8;
  const padB = 14;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  const mapX = (i) => padL + (i / (points.length - 1)) * plotW;
  const mapY = (v) => padT + ((maxEq - v) / (maxEq - minEq)) * plotH;

  const coords = points.map((p, i) => [mapX(i), mapY(Number(p.equity || 0))]);
  const linePath = coords.map(([x, y], i) => `${i === 0 ? 'M' : 'L'}${x.toFixed(1)},${y.toFixed(1)}`).join(' ');
  const areaPath = `${linePath} L${coords[coords.length - 1][0].toFixed(1)},${(padT + plotH).toFixed(1)} L${coords[0][0].toFixed(1)},${(padT + plotH).toFixed(1)} Z`;

  const gridLines = [0, 0.5, 1].map((t) => {
    const y = padT + t * plotH;
    const val = maxEq - t * (maxEq - minEq);
    return `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${(padL + plotW).toFixed(1)}" y2="${y.toFixed(1)}" stroke="var(--border-color)" stroke-width="1" stroke-dasharray="2 3" />
      <text x="${W - 4}" y="${(y + 3).toFixed(1)}" text-anchor="end" fill="var(--foreground2)" font-size="9">${escapeHtml(fmtMoney(val))}</text>`;
  }).join('');

  const baseY = mapY(firstEq);
  const baselineLine = `<line x1="${padL}" y1="${baseY.toFixed(1)}" x2="${(padL + plotW).toFixed(1)}" y2="${baseY.toFixed(1)}" stroke="var(--border-bright)" stroke-width="1" stroke-dasharray="3 3" />`;

  const [lx, ly] = coords[coords.length - 1];
  wrap.innerHTML = `
    <svg class="curve-svg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="Equity Curve">
      <defs>
        <linearGradient id="eqGrad" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="${curveStroke}" stop-opacity="0.28" />
          <stop offset="100%" stop-color="${curveStroke}" stop-opacity="0.02" />
        </linearGradient>
      </defs>
      ${gridLines}
      ${baselineLine}
      <path d="${areaPath}" fill="url(#eqGrad)" />
      <path d="${linePath}" fill="none" stroke="${curveStroke}" stroke-width="1.8" />
      <circle cx="${lx.toFixed(1)}" cy="${ly.toFixed(1)}" r="2.8" fill="${curveStroke}" />
    </svg>
  `;
}

function renderActivePositions(positions, scanInterval) {
  const tbody = document.getElementById('positions-tbody');
  const badge = document.getElementById('pos-count-badge');
  const meta = document.getElementById('pos-meta-note');

  if (badge) badge.textContent = `[${positions.length}/${state.maxSlots}]`;
  if (meta) {
    const usedTotal = Math.max(positions.length, state.activeSlotsCount);
    const rem = Math.max(0, state.maxSlots - usedTotal);
    meta.textContent = `${rem} SLOTS FREE · SCAN ${String(scanInterval).toUpperCase()}`;
  }
  if (!tbody) return;

  if (positions.length === 0) {
    state.selectedPosSymbol = '';
    state.posLastTickMap.clear();
    if (state.posFlashTimer) {
      clearTimeout(state.posFlashTimer);
      state.posFlashTimer = null;
    }
    tbody.innerHTML = '<tr><td colspan="12" class="tui-empty-cell">No open positions. Capital standing by.</td></tr>';
    return;
  }

  if (!positions.some((p) => p.symbol === state.selectedPosSymbol)) {
    state.selectedPosSymbol = positions[0].symbol;
  }

  const activeSyms = new Set(positions.map((p) => p.symbol));
  for (const prevSym of state.posLastTickMap.keys()) {
    if (!activeSyms.has(prevSym)) state.posLastTickMap.delete(prevSym);
  }
  let hasTickPulse = false;

  tbody.innerHTML = positions.map((pos) => {
    const sym = escapeHtml(pos.symbol);
    const side = String(pos.side || '').toUpperCase();
    const isSelected = pos.symbol === state.selectedPosSymbol;
    const markPx = Number(pos.mark_price || 0);
    const pnl = Number(pos.unrealized_pnl || 0);
    const roe = Number(pos.unrealized_roe_pct || 0);

    const baseTintCls = pnl > 0.0001 ? 'pos-pnl-pos' : pnl < -0.0001 ? 'pos-pnl-neg' : '';
    let tickPulseCls = '';
    const prevTick = state.posLastTickMap.get(pos.symbol);
    if (prevTick && (Math.abs(pnl - prevTick.pnl) >= 0.005 || (markPx !== prevTick.mark && pnl !== prevTick.pnl))) {
      tickPulseCls = pnl > prevTick.pnl ? 'pos-tick-up' : 'pos-tick-down';
      hasTickPulse = true;
    }
    state.posLastTickMap.set(pos.symbol, { mark: markPx, pnl });

    const tier = fmtTierLabel(pos);
    const trailTrig = Number(pos.trail_activate_price || 0);
    const peakPx = Number(pos.peak_price || 0);
    let slMetaHtml = '';
    if (tier) {
      slMetaHtml = ` <span class="${fmtTierClass(pos)}">${escapeHtml(tier)}</span>`;
    } else if (trailTrig > 0) {
      slMetaHtml = ` <span class="sl-trl-hint">TRL@${fmtPrice(trailTrig)}</span>`;
    }
    const slTipParts = [];
    if (trailTrig > 0) slTipParts.push(`Trail trigger: ${fmtPrice(trailTrig)}`);
    if (peakPx > 0) slTipParts.push(`Peak: ${fmtPrice(peakPx)}`);
    const slTip = slTipParts.length ? ` title="${escapeHtml(slTipParts.join(' · '))}"` : '';
    const pnlCls = pnl > 0 ? 'c-green' : pnl < 0 ? 'c-red' : 'tui-muted';
    const sideTagCls = side === 'LONG' ? 'tag-long' : side === 'SHORT' ? 'tag-short' : 'tag-muted';
    const isSLV6 = String(pos.strategy_id || '').toUpperCase() === 'SLV6_H8TREND_L';
    const tpHtml = Number(pos.tp_price || 0) <= 0
      ? (isSLV6
        ? '<span class="tui-muted" title="8h bar-close exit (Donch10 / EMA50 / 3x ATR trail)">8H BAR</span>'
        : '<span class="tui-muted">TRAIL</span>')
      : fmtPrice(pos.tp_price);

    return `<tr data-pos-symbol="${sym}" class="${isSelected ? 'is-selected' : ''} ${baseTintCls} ${tickPulseCls}">
      <td class="cell-symbol">${sym}</td>
      <td><span class="tui-tag ${sideTagCls}">${escapeHtml(side)}</span></td>
      <td>${renderStrategyTag(pos.strategy_id, false)}</td>
      <td class="num">${fmtQty(pos.qty)}</td>
      <td class="num">${fmtPrice(pos.entry_price)}</td>
      <td class="num">${fmtPrice(pos.mark_price)}</td>
      <td${slTip}>${fmtPrice(pos.sl_price)}${slMetaHtml}</td>
      <td class="num">${tpHtml}</td>
      <td class="num ${pnlCls}">${fmtMoney(pnl, true)}</td>
      <td class="num ${pnlCls}">${fmtPct(roe, 1, true)}</td>
      <td class="num tui-muted">${fmtDuration(pos.duration_sec)}</td>
      <td class="act"><button type="button" class="tui-btn tui-btn-ghost" data-ai-health="${sym}">AI HEALTH</button></td>
    </tr>`;
  }).join('');

  if (state.posFlashTimer) {
    clearTimeout(state.posFlashTimer);
    state.posFlashTimer = null;
  }
  if (hasTickPulse) {
    state.posFlashTimer = setTimeout(() => {
      state.posFlashTimer = null;
      tbody.querySelectorAll('tr.pos-tick-up, tr.pos-tick-down').forEach((row) => {
        row.classList.remove('pos-tick-up', 'pos-tick-down');
      });
    }, 650);
  }
}

function syncCopilotPositionSelector(positions) {
  const sel = document.getElementById('copilot-pos-select');
  if (!sel) return;
  if (!positions || positions.length === 0) {
    sel.innerHTML = '<option value="">NO OPEN POS</option>';
    return;
  }
  const prev = sel.value || state.selectedPosSymbol;
  sel.innerHTML = positions.map((p) => {
    const s = escapeHtml(p.symbol);
    return `<option value="${s}">${s} (${escapeHtml(String(p.side || '').toUpperCase())})</option>`;
  }).join('');
  if (positions.some((p) => p.symbol === prev)) {
    sel.value = prev;
  }
}

// -------------------------------------------------------------------------
// Render: Scanner & Diagnostics (DESK Tab)
// -------------------------------------------------------------------------
function renderScanner(data) {
  const coins = Array.isArray(data && data.coins) ? data.coins : [];
  state.lastScannerCoins = coins;
  state.lastScanDiagnostics = (data && data.diagnostics) || null;

  renderScanDiagnostics(state.lastScanDiagnostics, data && data.scanned_at_utc);
  renderWatchlistTable();
}

function renderScanDiagnostics(diag, fallbackAt) {
  const timeEl = document.getElementById('scan-diag-time');

  if (!diag) {
    if (timeEl) timeEl.textContent = fallbackAt ? `${fmtShortTimeUTC(fallbackAt)} UTC` : '--:--:-- UTC';
    ['diag-pre', 'diag-natr', 'diag-side', 'diag-vwap', 'diag-err', 'diag-sel'].forEach((id) => setText(id, '--'));
    return;
  }

  if (timeEl) timeEl.textContent = `${fmtShortTimeUTC(diag.scanned_at_utc || fallbackAt)} UTC`;
  const telem = (state.lastSummaryData && state.lastSummaryData.telemetry) || {};
  const slv2Cnt = Number(diag.slv2_eligible || 0);
  const slv3Cnt = Number(diag.slv3_eligible || 0);
  const slv4Cnt = Number(diag.slv4_eligible || 0);
  const slv5Cnt = Number(diag.slv5_eligible || 0);
  const slv6Cnt = Number(diag.slv6_eligible || 0);
  const bookMissing = Number(diag.book_missing || 0);
  const gridEl = document.getElementById('scan-diag-grid');
  if (gridEl) {
    gridEl.title = bookMissing > 0 ? `BookMissing: ${bookMissing} symbols without valid BBO` : '';
  }

  setText('diag-pre', String(Number(diag.total_perp_usdt || 0)));
  setText('diag-natr', String(Number(diag.age_rejected || 0)));
  setText('diag-side', String(Number(diag.vol_rejected || 0)));
  setText('diag-vwap', String(Number(diag.spread_rejected || 0)));

  const longSleeves = [];
  if (slv2Cnt > 0 || Boolean(telem.slv2_enabled) || !state.lastSummaryData) longSleeves.push({ key: 'S2', label: 'SLV2', cnt: slv2Cnt });
  if (slv4Cnt > 0 || Boolean(telem.slv4_enabled)) longSleeves.push({ key: 'S4', label: 'SLV4', cnt: slv4Cnt });
  if (slv6Cnt > 0 || Boolean(telem.slv6_enabled) || !state.lastSummaryData) longSleeves.push({ key: 'S6', label: 'SLV6', cnt: slv6Cnt });
  if (longSleeves.length === 0) longSleeves.push({ key: 'S2', label: 'SLV2', cnt: slv2Cnt });

  const longTotal = longSleeves.reduce((sum, s) => sum + s.cnt, 0);
  const kLong = document.getElementById('diag-k-long');
  if (kLong) kLong.textContent = longSleeves.length === 1 ? longSleeves[0].label : longSleeves.map((s) => s.key).join('/');
  const errEl = document.getElementById('diag-err');
  if (errEl) {
    errEl.textContent = longSleeves.map((s) => String(s.cnt)).join('/');
    errEl.className = `metric-v ${longTotal > 0 ? 'c-green' : 'tui-muted'}`;
    errEl.title = `Eligible LONG: ${longSleeves.map((s) => `${s.label}=${s.cnt}`).join(', ')}`;
  }

  const shortSleeves = [];
  if (slv3Cnt > 0 || Boolean(telem.slv3_enabled) || !state.lastSummaryData) shortSleeves.push({ key: 'S3', label: 'SLV3', cnt: slv3Cnt });
  if (slv5Cnt > 0 || Boolean(telem.slv5_enabled)) shortSleeves.push({ key: 'S5', label: 'SLV5', cnt: slv5Cnt });
  if (shortSleeves.length === 0) shortSleeves.push({ key: 'S3', label: 'SLV3', cnt: slv3Cnt });

  const shortTotal = shortSleeves.reduce((sum, s) => sum + s.cnt, 0);
  const kShort = document.getElementById('diag-k-short');
  if (kShort) kShort.textContent = shortSleeves.length === 1 ? shortSleeves[0].label : shortSleeves.map((s) => s.key).join('/');
  const selEl = document.getElementById('diag-sel');
  if (selEl) {
    selEl.textContent = shortSleeves.map((s) => String(s.cnt)).join('/');
    selEl.className = `metric-v ${shortTotal > 0 ? 'c-cyan' : 'tui-muted'}`;
    selEl.title = `Eligible SHORT: ${shortSleeves.map((s) => `${s.label}=${s.cnt}`).join(', ')}`;
  }
}

function syncWatchlistPodButtons(telem, counts) {
  const hasSummary = Boolean(state.lastSummaryData);
  const visibleMap = {
    SLV2: hasSummary ? (Boolean(telem.slv2_enabled) || counts.SLV2 > 0) : true,
    SLV3: hasSummary ? (Boolean(telem.slv3_enabled) || counts.SLV3 > 0) : true,
    SLV4: hasSummary ? (Boolean(telem.slv4_enabled) || counts.SLV4 > 0) : counts.SLV4 > 0,
    SLV5: hasSummary ? (Boolean(telem.slv5_enabled) || counts.SLV5 > 0) : counts.SLV5 > 0,
    SLV6: hasSummary ? (Boolean(telem.slv6_enabled) || counts.SLV6 > 0) : true
  };
  let activeHidden = false;
  document.querySelectorAll('[data-scan-pod]').forEach((btn) => {
    const pod = String(btn.dataset.scanPod || 'ALL').toUpperCase();
    if (pod === 'ALL') return;
    const show = visibleMap[pod] !== false;
    btn.classList.toggle('hidden', !show);
    if (!show && state.scannerPodFilter === pod) {
      activeHidden = true;
    }
  });
  if (activeHidden) {
    state.scannerPodFilter = 'ALL';
    document.querySelectorAll('[data-scan-pod]').forEach((b) => {
      b.classList.toggle('is-active', String(b.dataset.scanPod || '').toUpperCase() === 'ALL');
    });
  }
}

function renderWatchlistTable() {
  const tbody = document.getElementById('scanner-tbody');
  const badge = document.getElementById('scan-count-badge');
  const filter = state.scannerFilter.trim().toUpperCase();
  let podFilter = String(state.scannerPodFilter || 'ALL').toUpperCase();

  let slv2Count = 0;
  let slv3Count = 0;
  let slv4Count = 0;
  let slv5Count = 0;
  let slv6Count = 0;
  for (const c of state.lastScannerCoins) {
    const pods = Array.isArray(c.pods) && c.pods.length > 0 ? c.pods.map((p) => String(p).toUpperCase()) : [String(c.pod || '').toUpperCase()];
    if (pods.includes('SLV2')) slv2Count += 1;
    if (pods.includes('SLV3')) slv3Count += 1;
    if (pods.includes('SLV4')) slv4Count += 1;
    if (pods.includes('SLV5')) slv5Count += 1;
    if (pods.includes('SLV6')) slv6Count += 1;
  }

  const telem = (state.lastSummaryData && state.lastSummaryData.telemetry) || {};
  syncWatchlistPodButtons(telem, { SLV2: slv2Count, SLV3: slv3Count, SLV4: slv4Count, SLV5: slv5Count, SLV6: slv6Count });
  podFilter = String(state.scannerPodFilter || 'ALL').toUpperCase();

  const list = state.lastScannerCoins.filter((c) => {
    const primaryPod = String(c.pod || 'DUO').toUpperCase();
    const pods = Array.isArray(c.pods) && c.pods.length > 0 ? c.pods.map((p) => String(p).toUpperCase()) : [primaryPod];
    if (podFilter !== 'ALL' && !pods.includes(podFilter)) {
      return false;
    }
    if (!filter) return true;
    const sym = String(c.symbol || '').toUpperCase();
    const strats = Array.isArray(c.strategies) ? c.strategies.join(' ').toUpperCase() : '';
    return sym.includes(filter) || pods.join(' ').includes(filter) || strats.includes(filter);
  });

  if (badge) {
    const parts = [];
    if (slv2Count > 0 || telem.slv2_enabled || !state.lastSummaryData) parts.push(`S2:${slv2Count}`);
    if (slv3Count > 0 || telem.slv3_enabled || !state.lastSummaryData) parts.push(`S3:${slv3Count}`);
    if (slv4Count > 0 || telem.slv4_enabled) parts.push(`S4:${slv4Count}`);
    if (slv5Count > 0 || telem.slv5_enabled) parts.push(`S5:${slv5Count}`);
    if (slv6Count > 0 || telem.slv6_enabled || !state.lastSummaryData) parts.push(`S6:${slv6Count}`);
    badge.textContent = `[${state.lastScannerCoins.length}${parts.length ? ` · ${parts.join(' ')}` : ''}]`;
  }
  if (!tbody) return;

  if (list.length === 0) {
    const emptyMsg = filter || podFilter !== 'ALL'
      ? `No watched coins matching ${podFilter !== 'ALL' ? `sleeve=${escapeHtml(podFilter)}` : ''}${filter ? ` "${escapeHtml(filter)}"` : ''}.`
      : 'No watched coins on current scan.';
    tbody.innerHTML = `<tr><td colspan="7" class="tui-empty-cell">${emptyMsg}</td></tr>`;
    return;
  }

  tbody.innerHTML = list.map((c) => {
    const fund = Number(c.funding_rate || 0);
    const pod = String(c.pod || 'SLV2').toUpperCase();

    const defaultStrat = pod === 'SLV6' ? 'SLV6_H8TREND_L' : pod === 'SLV5' ? 'SLV5_PULLBACK1H_S' : pod === 'SLV4' ? 'SLV4_CARRY4H_L' : pod === 'SLV3' ? 'SLV3_TREND2H_S' : 'SLV2_CTA4H_L_100M';
    const strats = Array.isArray(c.strategies) && c.strategies.length > 0
      ? c.strategies
      : [defaultStrat];
    const defaultTf = pod === 'SLV6' ? '8h' : pod === 'SLV5' ? '1h' : pod === 'SLV3' ? '2h' : '4h';
    const tf = escapeHtml(c.timeframe || defaultTf);
    const tfTip = escapeHtml(`Signal timeframe (${tf})`);
    const stratHtml = `<div class="strat-chip-group">${strats.map((s) => renderStrategyTag(s, false)).join('')}<span class="strat-tf" title="${tfTip}">${tf}</span></div>`;

    let metricHtml = '<span class="tui-muted">--</span>';
    if (c.metric_value) {
      const toneCls = c.metric_tone === 'neg' ? 'c-red' : c.metric_tone === 'pos' ? 'c-green' : 'tui-muted';
      metricHtml = `<span class="metric-k-inline">${escapeHtml(c.metric_label || '')}</span> <span class="${toneCls}">${escapeHtml(c.metric_value)}</span>`;
    }

    let volHtml = '<span class="tui-muted">--</span>';
    if (c.vol_label && c.vol_label !== '--') {
      const cls = c.vol_label.includes('--') ? 'tui-muted' : 'c-green';
      volHtml = `<span class="${cls}">${escapeHtml(c.vol_label)}</span>`;
    }

    return `<tr>
      <td class="cell-symbol">${escapeHtml(c.symbol)}</td>
      <td>${stratHtml}</td>
      <td class="num">${fmtPrice(c.mark_price)}</td>
      <td class="num">${metricHtml}</td>
      <td class="num">${volHtml}</td>
      <td class="num tui-muted">${fmtPct(c.spread_pct || 0, 3)}</td>
      <td class="num ${fund > 0 ? 'c-red' : 'c-green'}">${fmtFunding(fund)}</td>
    </tr>`;
  }).join('');
}

// -------------------------------------------------------------------------
// Render: Signals (DESK Stream + Full SIGNALS Tab)
// -------------------------------------------------------------------------
function renderSignalsSummaryStrip(summary) {
  if (!summary) return;
  setText('sig-sum-total', String(Number(summary.total_evaluated || 0)));
  setText('sig-sum-appr', String(Number(summary.total_approved || 0)));
  setText('sig-sum-rej', String(Number(summary.total_rejected || 0)));
  setText('sig-sum-rate', fmtPct(summary.rejection_rate_pct || 0, 1));

  const tagsEl = document.getElementById('sig-top-rejects');
  if (!tagsEl) return;
  const tops = Array.isArray(summary.top_rejections) ? summary.top_rejections.slice(0, 3) : [];
  tagsEl.innerHTML = tops.map((t) =>
    `<span class="tui-pill pill-muted">${escapeHtml(t.reason_code)} (${Number(t.count || 0)} · ${Number(t.pct || 0).toFixed(0)}%)</span>`
  ).join('');
}

function renderDeskSignalStream(signals) {
  const el = document.getElementById('desk-signal-stream');
  if (!el) return;
  if (!signals || signals.length === 0) {
    el.innerHTML = '<div class="tui-empty-center">Awaiting closed candle evaluations...</div>';
    return;
  }
  const latest = signals.slice(0, 12);
  el.innerHTML = latest.map((s) => {
    state.signalRecordsById.set(String(s.id), s);
    const isAppr = isDecisionApproved(s.decision);
    const tag = isAppr ? '[APPR]' : '[REJ ]';
    const cls = isAppr ? 'c-green' : 'c-red';
    const reason = s.reject_reason_code || (isAppr ? 'SIGNAL_APPROVED' : '--');
    const evIso = s.created_at_utc || s.candle_open_time_utc;
    const openIso = s.candle_open_time_utc || s.created_at_utc;
    const timeTip = escapeHtml(`Evaluated: ${fmtUTC(evIso)} | Bar open: ${fmtUTC(openIso)}`);
    return `<div class="log-line" data-signal-id="${escapeHtml(s.id)}">
      <span class="tui-muted" title="${timeTip}">${fmtShortTimeUTC(evIso)}</span>
      <span class="${cls}">${tag}</span>
      <strong>${escapeHtml(s.symbol)}</strong>
      <span class="log-strat">${renderStrategyTag(s.strategy_id, false)}</span>
      <span class="log-reason">${escapeHtml(reason)}</span>
    </div>`;
  }).join('');
}

function renderSignalsTable(data) {
  const tbody = document.getElementById('signals-tbody');
  const pageEl = document.getElementById('sig-page-info');
  const signals = Array.isArray(data && data.signals) ? data.signals : [];
  state.signalsTotal = Number((data && data.total) || 0);
  state.signalsTotalPages = Math.max(1, Number((data && data.total_pages) || 1));

  if (pageEl) {
    pageEl.textContent = `PAGE ${state.signalsPage} / ${state.signalsTotalPages} (${state.signalsTotal} ROWS)`;
  }
  const prevBtn = document.getElementById('sig-prev');
  const nextBtn = document.getElementById('sig-next');
  if (prevBtn) prevBtn.disabled = state.signalsPage <= 1;
  if (nextBtn) nextBtn.disabled = state.signalsPage >= state.signalsTotalPages;

  if (!tbody) return;
  if (signals.length === 0) {
    tbody.innerHTML = '<tr><td colspan="12" class="tui-empty-cell">No signal records matching current filters.</td></tr>';
    return;
  }

  tbody.innerHTML = signals.map((s) => {
    state.signalRecordsById.set(String(s.id), s);
    const isAppr = isDecisionApproved(s.decision);
    const decTagCls = isAppr ? 'tag-appr' : 'tag-rej';
    const decLabel = String(s.decision || '').toUpperCase() === 'EXECUTED' ? 'EXECUTED' : isAppr ? 'APPROVE' : 'REJECT';
    const side = String(s.side || '').toUpperCase() || '--';
    const sideTagCls = side === 'LONG' ? 'tag-long' : side === 'SHORT' ? 'tag-short' : 'tag-muted';
    const reason = s.reject_reason_code ? `${s.reject_reason_code}${s.reject_sub_reason ? ` (${s.reject_sub_reason})` : ''}` : 'SIGNAL_APPROVED';
    const meta = getStrategyMeta(s.strategy_id);
    const trendVal = Number(s.ema200 || 0);
    const refVal = Number(s.session_vwap || 0);
    const erVal = Number(s.bar_delta_zscore || 0);
    const volVal = Number(s.rvol || 0);
    const scoreVal = Number(s.impulse_atr_mult || 0);

    const trendPrefix = meta.id === 'SLV6_H8TREND_L' ? 'E50<sub>1D</sub>' : (meta.id === 'SLV4_CARRY4H_L' || meta.id === 'SLV5_PULLBACK1H_S' ? 'E50<sub>4H</sub>' : 'E200');
    const trendCell = trendVal > 0 ? `<span class="metric-k-inline">${trendPrefix}</span> ${fmtPrice(trendVal)}` : '<span class="tui-muted">--</span>';
    const refPrefix = meta.id === 'SLV5_PULLBACK1H_S' || meta.id === 'SLV6_H8TREND_L' ? 'E50' : 'E36';
    const refCell = refVal > 0 ? `<span class="metric-k-inline">${refPrefix}</span> ${fmtPrice(refVal)}` : '<span class="tui-muted">--</span>';
    const sigParts = [];
    if (erVal > 0) sigParts.push(`<span class="metric-k-inline">${meta.id === 'SLV5_PULLBACK1H_S' ? 'ER4' : 'ER'}</span> ${erVal.toFixed(2)}`);
    if (scoreVal !== 0) sigParts.push(`<span class="metric-k-inline">SC</span> ${scoreVal.toFixed(2)}`);
    const sigCell = sigParts.length > 0 ? sigParts.join(' <span class="tui-muted">·</span> ') : '<span class="tui-muted">--</span>';
    const actCell = volVal > 0 ? `<span class="metric-k-inline">$${volVal.toFixed(0)}M</span>` : '<span class="tui-muted">--</span>';

    return `<tr data-signal-id="${escapeHtml(s.id)}">
      <td class="cell-time">${fmtUTC(s.candle_open_time_utc || s.created_at_utc)}</td>
      <td class="cell-symbol">${escapeHtml(s.symbol)}</td>
      <td><span class="tui-tag ${sideTagCls}">${escapeHtml(side)}</span></td>
      <td>${renderStrategyTag(s.strategy_id, true)}</td>
      <td class="num">${fmtPriceOrDash(s.close_price)}</td>
      <td class="num tui-muted">${trendCell}</td>
      <td class="num tui-muted">${refCell}</td>
      <td class="num">${sigCell}</td>
      <td class="num">${actCell}</td>
      <td class="num tui-muted">${fmtPct(s.spread_pct || 0, 3)}</td>
      <td><span class="tui-tag ${decTagCls}">${decLabel}</span></td>
      <td class="cell-reason" title="${escapeHtml(reason)}">${escapeHtml(reason)}</td>
    </tr>`;
  }).join('');
}

// -------------------------------------------------------------------------
// Render: Ledger Tab
// -------------------------------------------------------------------------
function renderLedgerStrip(stats, stratStats) {
  setText('led-total', String(Number(stats.total_trades || 0)));
  const netPnL = Number(stats.total_net_pnl_usdt || 0);
  const pnlEl = document.getElementById('led-pnl');
  if (pnlEl) {
    pnlEl.textContent = fmtMoney(netPnL, true);
    pnlEl.className = netPnL >= 0 ? 'c-green' : 'c-red';
  }
  setText('led-wr', fmtPct(stats.win_rate_pct || 0, 1));
  setText('led-pf', Number(stats.profit_factor || 0).toFixed(2));
  setText('led-rr', Number(stats.realized_rr || 0).toFixed(2));

  const chipsEl = document.getElementById('led-strategy-chips');
  if (!chipsEl) return;
  chipsEl.innerHTML = (stratStats || []).map((st) => {
    const p = Number(st.total_net_pnl_usdt || 0);
    const cls = p >= 0 ? 'pill-green' : 'pill-red';
    return `<span class="tui-pill ${cls}">${escapeHtml(fmtStrategyShort(st.strategy_id))} ${Number(st.total_trades || 0)}T · ${fmtMoney(p, true)} · PF ${Number(st.profit_factor || 0).toFixed(2)}</span>`;
  }).join('');
}

function renderLedgerTable(data) {
  const tbody = document.getElementById('ledger-tbody');
  const pageEl = document.getElementById('led-page-info');
  const trades = Array.isArray(data && data.trades) ? data.trades : [];
  state.tradesTotal = Number((data && data.total) || 0);
  state.tradesTotalPages = Math.max(1, Number((data && data.total_pages) || 1));

  if (pageEl) {
    pageEl.textContent = `PAGE ${state.tradesPage} / ${state.tradesTotalPages} (${state.tradesTotal} TRADES)`;
  }
  const prevBtn = document.getElementById('led-prev');
  const nextBtn = document.getElementById('led-next');
  if (prevBtn) prevBtn.disabled = state.tradesPage <= 1;
  if (nextBtn) nextBtn.disabled = state.tradesPage >= state.tradesTotalPages;

  if (!tbody) return;
  if (trades.length === 0) {
    tbody.innerHTML = '<tr><td colspan="13" class="tui-empty-cell">No executed trades matching current filters.</td></tr>';
    return;
  }

  tbody.innerHTML = trades.map((t) => {
    state.tradesByClientId.set(t.client_order_id, t);
    const pnl = Number(t.net_pnl_usdt || 0);
    const roe = Number(t.roe_pct || 0);
    const pnlCls = pnl > 0 ? 'c-green' : pnl < 0 ? 'c-red' : 'tui-muted';
    const side = String(t.side || '').toUpperCase();
    const sideTagCls = side === 'LONG' ? 'tag-long' : side === 'SHORT' ? 'tag-short' : 'tag-muted';
    const exitTag = fmtExitReasonTag(t.exit_reason, pnl);
    const cidEsc = escapeHtml(t.client_order_id);

    return `<tr data-trade-cid="${cidEsc}">
      <td class="cell-time">${fmtUTC(t.closed_at_utc)}</td>
      <td class="cell-symbol">${escapeHtml(t.symbol)}</td>
      <td><span class="tui-tag ${sideTagCls}">${escapeHtml(side)}</span></td>
      <td>${renderStrategyTag(t.strategy_id, false)}</td>
      <td class="num">${fmtQty(t.qty)}</td>
      <td class="num">${fmtPrice(t.entry_price)}</td>
      <td class="num">${fmtPrice(t.exit_price)}</td>
      <td class="num ${pnlCls}"><strong>${fmtMoney(pnl, true)}</strong></td>
      <td class="num ${pnlCls}">${fmtPct(roe, 1, true)}</td>
      <td class="num tui-muted">-${Number(t.mae_pct || 0).toFixed(2)}% / +${Number(t.mfe_pct || 0).toFixed(2)}%</td>
      <td title="${escapeHtml(t.exit_reason)}"><span class="tui-tag ${exitTag.cls}">${escapeHtml(exitTag.label)}</span></td>
      <td class="num tui-muted">${fmtDuration(t.duration_sec)}</td>
      <td class="act"><button type="button" class="tui-btn tui-btn-ghost" data-autopsy-cid="${cidEsc}">AUTOPSY</button></td>
    </tr>`;
  }).join('');
}

// -------------------------------------------------------------------------
// Modal Inspectors (Signal Detail & AI Trade Autopsy)
// -------------------------------------------------------------------------
function openSignalDialog(signalId) {
  const sig = state.signalRecordsById.get(String(signalId));
  if (!sig) return;
  const dlg = document.getElementById('detail-dialog');
  const titleEl = document.getElementById('dialog-title');
  const bodyEl = document.getElementById('dialog-body');
  const refreshBtn = document.getElementById('dialog-refresh-btn');
  if (!dlg || !bodyEl) return;

  if (refreshBtn) refreshBtn.classList.add('hidden');
  if (titleEl) titleEl.textContent = `SIGNAL_AUDIT // ${sig.symbol} (${sig.decision})`;

  const isAppr = isDecisionApproved(sig.decision);
  const meta = getStrategyMeta(sig.strategy_id);
  const displayTF = meta.tf || '4h';
  const closeVal = Number(sig.close_price || 0);
  const atrVal = Number(sig.atr14 || 0);
  const atrPctStr = closeVal > 0 && atrVal > 0 ? ` (${((atrVal / closeVal) * 100).toFixed(2)}%)` : '';
  const tfUpper = escapeHtml(displayTF.toUpperCase());

  const trendLabel = meta.id === 'SLV6_H8TREND_L' ? 'EMA50 (1D BTC)' : (meta.id === 'SLV4_CARRY4H_L' || meta.id === 'SLV5_PULLBACK1H_S' ? 'EMA50 (4H)' : `EMA200 (${tfUpper})`);
  const slowLabel = meta.id === 'SLV5_PULLBACK1H_S' ? 'EMA50 (1H)' : meta.id === 'SLV6_H8TREND_L' ? 'EMA50 (8H)' : meta.id === 'SLV4_CARRY4H_L' ? 'SLOW REF (4H)' : `EMA36 (${tfUpper})`;
  const sigMetricLabel = meta.id === 'SLV5_PULLBACK1H_S' ? 'ER20 (4H) / SCORE' : meta.id === 'SLV6_H8TREND_L' ? 'ER20 (8H) / SCORE' : meta.id === 'SLV4_CARRY4H_L' ? 'CARRY SCORE' : 'ER20 / SCORE';
  const sigMetricVal = meta.id === 'SLV4_CARRY4H_L'
    ? Number(sig.impulse_atr_mult || 0).toFixed(2)
    : `${Number(sig.bar_delta_zscore || 0).toFixed(3)} / ${Number(sig.impulse_atr_mult || 0).toFixed(2)}`;

  const stratRows = `
      <div class="detail-kv"><span class="k">${trendLabel}</span><span class="v">${fmtPriceOrDash(sig.ema200)}</span></div>
      <div class="detail-kv"><span class="k">${slowLabel}</span><span class="v">${fmtPriceOrDash(sig.session_vwap)}</span></div>
      <div class="detail-kv"><span class="k">ATR14 (${tfUpper})</span><span class="v">${fmtPriceOrDash(atrVal)}${escapeHtml(atrPctStr)}</span></div>
      <div class="detail-kv"><span class="k">${sigMetricLabel}</span><span class="v">${sigMetricVal}</span></div>
      <div class="detail-kv"><span class="k">VOL24H</span><span class="v">$${Number(sig.rvol || 0).toFixed(1)}M</span></div>`;

  bodyEl.innerHTML = `
    <div class="detail-kv-grid">
      <div class="detail-kv"><span class="k">CANDLE OPEN UTC</span><span class="v">${fmtUTC(sig.candle_open_time_utc || sig.created_at_utc)}</span></div>
      <div class="detail-kv"><span class="k">SLEEVE / STRATEGY</span><span class="v">${escapeHtml(`${meta.pod} · ${displayTF} · ${meta.id}`)}</span></div>
      <div class="detail-kv"><span class="k">DECISION</span><span class="v ${isAppr ? 'c-green' : 'c-red'}">${escapeHtml(sig.decision)}</span></div>
      <div class="detail-kv"><span class="k">REASON</span><span class="v">${escapeHtml(sig.reject_reason_code || 'SIGNAL_APPROVED')}</span></div>
      <div class="detail-kv"><span class="k">CLOSE</span><span class="v">${fmtPriceOrDash(sig.close_price)}</span></div>
      ${stratRows}
      <div class="detail-kv"><span class="k">SPREAD / FUNDING</span><span class="v">${fmtPct(sig.spread_pct || 0, 3)} / ${fmtFunding(sig.funding_rate)}</span></div>
    </div>
    ${sig.reject_sub_reason ? `<div class="scan-diag-box"><div class="tui-muted-xs">SUB-REASON DETAIL</div><div>${escapeHtml(sig.reject_sub_reason)}</div></div>` : ''}
  `;
  if (!dlg.open) dlg.showModal();
}

async function openTradeAutopsyDialog(cid, forceRefresh = false) {
  const trade = state.tradesByClientId.get(cid);
  const dlg = document.getElementById('detail-dialog');
  const titleEl = document.getElementById('dialog-title');
  const bodyEl = document.getElementById('dialog-body');
  const refreshBtn = document.getElementById('dialog-refresh-btn');
  if (!dlg || !bodyEl) return;

  if (titleEl) titleEl.textContent = `TRADE_AUTOPSY // ${trade ? trade.symbol : cid}`;
  if (refreshBtn) {
    refreshBtn.classList.remove('hidden');
    refreshBtn.dataset.cid = cid;
    refreshBtn.disabled = true;
  }

  const pnl = trade ? Number(trade.net_pnl_usdt || 0) : 0;
  const summaryHtml = trade ? `
    <div class="detail-kv-grid">
      <div class="detail-kv"><span class="k">SYMBOL / SIDE</span><span class="v">${escapeHtml(trade.symbol)} · ${escapeHtml(trade.side)}</span></div>
      <div class="detail-kv"><span class="k">STRATEGY</span><span class="v">${escapeHtml(trade.strategy_id)}</span></div>
      <div class="detail-kv"><span class="k">NET PNL / ROE</span><span class="v ${pnl >= 0 ? 'c-green' : 'c-red'}">${fmtMoney(pnl, true)} (${fmtPct(trade.roe_pct || 0, 1, true)})</span></div>
      <div class="detail-kv"><span class="k">ENTRY → EXIT</span><span class="v">${fmtPrice(trade.entry_price)} → ${fmtPrice(trade.exit_price)}</span></div>
      <div class="detail-kv"><span class="k">MAE / MFE</span><span class="v">-${Number(trade.mae_pct || 0).toFixed(2)}% / +${Number(trade.mfe_pct || 0).toFixed(2)}%</span></div>
      <div class="detail-kv"><span class="k">EXIT REASON</span><span class="v">${escapeHtml(trade.exit_reason)} (${fmtDuration(trade.duration_sec)})</span></div>
    </div>
  ` : '';

  bodyEl.innerHTML = `${summaryHtml}<div class="tui-copilot-scroll" id="autopsy-markdown"><p class="c-cyan">$ analyzing trade ${escapeHtml(cid)}...</p></div>`;
  if (!dlg.open) dlg.showModal();

  const autopsySeq = ++state.autopsyRequestSeq;
  try {
    const url = `/api/ai/trade-autopsy?client_order_id=${encodeURIComponent(cid)}${forceRefresh ? '&refresh=true' : ''}`;
    const res = await apiFetch(url);
    if (autopsySeq !== state.autopsyRequestSeq) return;
    const mdEl = document.getElementById('autopsy-markdown');
    if (mdEl) {
      if (res && res.text) {
        mdEl.innerHTML = `<div class="tui-muted-xs">SOURCE: ${escapeHtml(String(res.source || 'gemini').toUpperCase())}</div>${sanitizeMarkdown(res.text)}`;
      } else {
        mdEl.innerHTML = `<p class="c-red">${escapeHtml((res && res.error) || 'No AI autopsy output returned.')}</p>`;
      }
    }
  } catch (err) {
    if (autopsySeq !== state.autopsyRequestSeq) return;
    const mdEl = document.getElementById('autopsy-markdown');
    if (mdEl) mdEl.innerHTML = `<p class="c-red">AUTOPSY ERROR: ${escapeHtml(err.message)}</p>`;
  } finally {
    if (autopsySeq === state.autopsyRequestSeq && refreshBtn) {
      refreshBtn.disabled = false;
    }
  }
}

// -------------------------------------------------------------------------
// AI Copilot Console (TAB 4)
// -------------------------------------------------------------------------
async function runCopilotCommand(label, url) {
  switchTab('copilot');
  const seq = ++state.aiRequestSeq;
  const titleEl = document.getElementById('copilot-pane-title');
  const tsEl = document.getElementById('copilot-pane-ts');
  const srcPill = document.getElementById('copilot-source-pill');
  const outEl = document.getElementById('copilot-output');

  if (titleEl) titleEl.textContent = `COPILOT_OUTPUT // ${label}`;
  if (srcPill) {
    srcPill.textContent = 'RUNNING';
    srcPill.className = 'tui-pill pill-amber';
  }
  if (outEl) {
    outEl.innerHTML = `<p class="c-cyan">$ trml ${escapeHtml(label)} ...</p><p class="tui-muted">Querying Gemini analysis engine (timeout 30s)...</p>`;
  }

  try {
    const res = await apiFetch(url);
    if (seq !== state.aiRequestSeq) return;
    if (res && res.text) {
      state.aiRawMarkdown = res.text;
      if (outEl) outEl.innerHTML = sanitizeMarkdown(res.text);
      if (srcPill) {
        srcPill.textContent = String(res.source || 'GEMINI').toUpperCase();
        srcPill.className = 'tui-pill pill-green';
      }
      if (tsEl) tsEl.textContent = `${fmtShortTimeUTC(new Date().toISOString())} UTC`;
    } else {
      const msg = (res && (res.error || res.message)) || 'Empty AI response';
      if (outEl) outEl.innerHTML = `<p class="c-red">AI ERROR: ${escapeHtml(msg)}</p>`;
      if (srcPill) {
        srcPill.textContent = 'ERROR';
        srcPill.className = 'tui-pill pill-red';
      }
    }
  } catch (err) {
    if (seq !== state.aiRequestSeq) return;
    if (outEl) outEl.innerHTML = `<p class="c-red">REQUEST FAILED: ${escapeHtml(err.message)}</p>`;
    if (srcPill) {
      srcPill.textContent = err.status === 429 ? 'RATE_LIMIT' : 'FAILED';
      srcPill.className = 'tui-pill pill-red';
    }
    showToast('error', 'COPILOT ERROR', err.message);
  }
}

// -------------------------------------------------------------------------
// Data Fetching & Adaptive Polling
// -------------------------------------------------------------------------
async function fetchSummary() {
  if (!state.pinVerified || state.summaryInFlight) return;
  state.summaryInFlight = true;
  try {
    const data = await apiFetch('/api/summary');
    renderSummary(data);
    updateConnectionState(true);
  } catch (err) {
    if (err.status !== 401) updateConnectionState(false, err.message);
  } finally {
    state.summaryInFlight = false;
  }
}

async function fetchScanner() {
  if (!state.pinVerified || state.scannerInFlight) return;
  state.scannerInFlight = true;
  try {
    const data = await apiFetch('/api/scanner');
    renderScanner(data);
  } catch (_) {
  } finally {
    state.scannerInFlight = false;
  }
}

async function fetchSignals(forDeskStream = false) {
  if (!state.pinVerified) return;
  const reqSeq = ++state.signalsReqSeq;
  try {
    const params = new URLSearchParams();
    if (forDeskStream) {
      params.set('page', '1');
      params.set('limit', '12');
    } else {
      params.set('page', String(state.signalsPage));
      params.set('limit', String(state.signalsLimit));
      if (state.signalsDecision && state.signalsDecision !== 'ALL') {
        params.set('decision', state.signalsDecision);
      }
      if (state.signalsStrategy && state.signalsStrategy !== 'ALL') {
        params.set('strategy', state.signalsStrategy);
      }
      if (state.signalsSymbol.trim()) {
        params.set('symbol', state.signalsSymbol.trim().toUpperCase());
      }
    }
    const data = await apiFetch(`/api/signals?${params.toString()}`);
    if (reqSeq !== state.signalsReqSeq) return;
    if (forDeskStream) {
      renderDeskSignalStream((data && data.signals) || []);
    } else {
      renderSignalsTable(data);
      if (state.signalsPage === 1 && state.signalsDecision === 'ALL' && state.signalsStrategy === 'ALL' && !state.signalsSymbol) {
        renderDeskSignalStream((data && data.signals) || []);
      }
    }
  } catch (err) {
    if (reqSeq === state.signalsReqSeq && !forDeskStream && err.status !== 401) {
      showToast('error', 'SIGNALS LOAD FAILED', err.message);
    }
  }
}

async function fetchTrades() {
  if (!state.pinVerified) return;
  const reqSeq = ++state.tradesReqSeq;
  try {
    const params = new URLSearchParams({
      page: String(state.tradesPage),
      limit: String(state.tradesLimit)
    });
    if (state.tradesStatus && state.tradesStatus !== 'ALL') {
      params.set('status', state.tradesStatus);
    }
    if (state.tradesStrategy && state.tradesStrategy !== 'ALL') {
      params.set('strategy', state.tradesStrategy);
    }
    const data = await apiFetch(`/api/trades?${params.toString()}`);
    if (reqSeq !== state.tradesReqSeq) return;
    renderLedgerTable(data);
  } catch (err) {
    if (reqSeq === state.tradesReqSeq && err.status !== 401) showToast('error', 'LEDGER LOAD FAILED', err.message);
  }
}

function schedulePolling() {
  stopPolling();
  const gen = state.pollingGen;
  const runSummaryTick = async () => {
    if (!state.pinVerified || gen !== state.pollingGen) return;
    if (!document.hidden) {
      await fetchSummary();
      if (gen !== state.pollingGen || !state.pinVerified) return;
      if (state.activeTab === 'desk') {
        await fetchSignals(true);
      }
    }
    if (!state.pinVerified || gen !== state.pollingGen) return;
    const delay = state.activeSlotsCount > 0 ? POLL_SUMMARY_ACTIVE_MS : POLL_SUMMARY_IDLE_MS;
    state.summaryTimer = setTimeout(runSummaryTick, delay);
  };
  const runScannerTick = async () => {
    if (!state.pinVerified || gen !== state.pollingGen) return;
    if (!document.hidden && state.activeTab === 'desk') {
      await fetchScanner();
    }
    if (!state.pinVerified || gen !== state.pollingGen) return;
    state.scannerTimer = setTimeout(runScannerTick, POLL_SCANNER_MS);
  };
  state.summaryTimer = setTimeout(runSummaryTick, state.activeSlotsCount > 0 ? POLL_SUMMARY_ACTIVE_MS : POLL_SUMMARY_IDLE_MS);
  state.scannerTimer = setTimeout(runScannerTick, POLL_SCANNER_MS);
}

function stopPolling() {
  state.pollingGen += 1;
  if (state.summaryTimer) clearTimeout(state.summaryTimer);
  if (state.scannerTimer) clearTimeout(state.scannerTimer);
  state.summaryTimer = null;
  state.scannerTimer = null;
}

async function refreshActiveView() {
  await fetchSummary();
  if (state.activeTab === 'desk') {
    await Promise.all([fetchScanner(), fetchSignals(true)]);
  } else if (state.activeTab === 'signals') {
    await fetchSignals(false);
  } else if (state.activeTab === 'ledger') {
    await fetchTrades();
  }
}

// -------------------------------------------------------------------------
// Tabs & Event Wiring
// -------------------------------------------------------------------------
function switchTab(tabName) {
  if (!['desk', 'signals', 'ledger', 'copilot'].includes(tabName)) return;
  state.activeTab = tabName;

  document.querySelectorAll('.tui-tab').forEach((btn) => {
    const active = btn.dataset.tab === tabName;
    btn.classList.toggle('is-active', active);
    btn.setAttribute('aria-selected', active ? 'true' : 'false');
  });

  document.querySelectorAll('.tui-view').forEach((view) => {
    view.classList.toggle('is-active', view.id === `view-${tabName}`);
  });

  if (tabName === 'signals') fetchSignals(false);
  if (tabName === 'ledger') fetchTrades();
  if (tabName === 'desk') {
    fetchScanner();
    fetchSignals(true);
  }
}

function wireEvents() {
  // Theme Switcher
  const themeSel = document.getElementById('theme-select');
  if (themeSel) {
    themeSel.addEventListener('change', (e) => applyTheme(e.target.value));
  }

  // Tabs
  document.querySelectorAll('.tui-tab').forEach((btn) => {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  });

  // Topbar Refresh & Lock
  const btnRefresh = document.getElementById('btn-refresh');
  if (btnRefresh) btnRefresh.addEventListener('click', () => refreshActiveView());

  const btnLock = document.getElementById('btn-lock');
  if (btnLock) {
    btnLock.addEventListener('click', () => {
      handleUnauthorized();
    });
  }

  // PIN Form Submit
  const pinForm = document.getElementById('pin-form');
  if (pinForm) {
    pinForm.addEventListener('submit', async (e) => {
      e.preventDefault();
      if (state.pinSubmitting) return;
      const inp = document.getElementById('pin-input');
      const pin = inp ? inp.value.trim() : '';
      if (!pin) return;

      state.pinSubmitting = true;
      try {
        const res = await fetch('/api/auth/verify', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ pin }),
          credentials: 'same-origin'
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) {
          showPinOverlay(data.message || data.error || 'Invalid PIN.');
          return;
        }
        state.storedPin = pin;
        state.pinVerified = true;
        savePin(pin);
        hidePinOverlay();
        await refreshActiveView();
        schedulePolling();
      } catch (err) {
        showPinOverlay(err.message || 'Authentication failed.');
      } finally {
        state.pinSubmitting = false;
      }
    });
  }

  // Active Positions Row Selection + Inline AI Health
  const posTbody = document.getElementById('positions-tbody');
  if (posTbody) {
    posTbody.addEventListener('click', (e) => {
      const healthBtn = e.target.closest('[data-ai-health]');
      if (healthBtn) {
        e.stopPropagation();
        const sym = healthBtn.dataset.aiHealth;
        if (sym) {
          state.selectedPosSymbol = sym;
          runCopilotCommand(`position-health ${sym}`, `/api/ai/position-health?symbol=${encodeURIComponent(sym)}`);
        }
        return;
      }
      const row = e.target.closest('tr[data-pos-symbol]');
      if (row) {
        state.selectedPosSymbol = row.dataset.posSymbol;
        posTbody.querySelectorAll('tr').forEach((tr) => tr.classList.toggle('is-selected', tr === row));
        const sel = document.getElementById('copilot-pos-select');
        if (sel) sel.value = state.selectedPosSymbol;
      }
    });
  }

  // Scanner inline filter & Pod filter
  document.querySelectorAll('[data-scan-pod]').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-scan-pod]').forEach((b) => b.classList.toggle('is-active', b === btn));
      state.scannerPodFilter = btn.dataset.scanPod || 'ALL';
      renderWatchlistTable();
    });
  });

  const scanFilter = document.getElementById('scanner-filter');
  if (scanFilter) {
    scanFilter.addEventListener('input', (e) => {
      state.scannerFilter = e.target.value || '';
      renderWatchlistTable();
    });
  }

  // DESK Signal Stream Click -> Modal
  const deskStream = document.getElementById('desk-signal-stream');
  if (deskStream) {
    deskStream.addEventListener('click', (e) => {
      const item = e.target.closest('[data-signal-id]');
      if (item) openSignalDialog(item.dataset.signalId);
    });
  }

  // DESK Quick Copilot Buttons
  const qcExec = document.getElementById('btn-qc-exec');
  if (qcExec) qcExec.addEventListener('click', () => runCopilotCommand('executive-summary', '/api/ai/executive-summary'));

  const qcHealth = document.getElementById('btn-qc-health');
  if (qcHealth) {
    qcHealth.addEventListener('click', () => {
      const sym = state.selectedPosSymbol || (document.getElementById('copilot-pos-select')?.value || '');
      if (!sym) {
        showToast('warn', 'NO ACTIVE POSITION', 'Open a position first or switch to Copilot.');
        return;
      }
      runCopilotCommand(`position-health ${sym}`, `/api/ai/position-health?symbol=${encodeURIComponent(sym)}`);
    });
  }

  const qcPattern = document.getElementById('btn-qc-pattern');
  if (qcPattern) qcPattern.addEventListener('click', () => runCopilotCommand('pattern-miner', '/api/ai/pattern-miner'));

  // Signals Tab Filters, Click & Pagination
  document.querySelectorAll('[data-sig-dec]').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-sig-dec]').forEach((b) => b.classList.toggle('is-active', b === btn));
      state.signalsDecision = btn.dataset.sigDec || 'ALL';
      state.signalsPage = 1;
      fetchSignals(false);
    });
  });

  const sigStrat = document.getElementById('sig-strategy-filter');
  if (sigStrat) {
    sigStrat.addEventListener('change', (e) => {
      state.signalsStrategy = e.target.value || 'ALL';
      state.signalsPage = 1;
      fetchSignals(false);
    });
  }

  let sigSearchTimer = null;
  const sigSym = document.getElementById('sig-symbol-filter');
  if (sigSym) {
    sigSym.addEventListener('input', (e) => {
      state.signalsSymbol = e.target.value || '';
      state.signalsPage = 1;
      clearTimeout(sigSearchTimer);
      sigSearchTimer = setTimeout(() => fetchSignals(false), 240);
    });
  }

  const sigTbody = document.getElementById('signals-tbody');
  if (sigTbody) {
    sigTbody.addEventListener('click', (e) => {
      const row = e.target.closest('tr[data-signal-id]');
      if (row) openSignalDialog(row.dataset.signalId);
    });
  }

  document.getElementById('sig-prev')?.addEventListener('click', () => {
    if (state.signalsPage > 1) {
      state.signalsPage -= 1;
      fetchSignals(false);
    }
  });
  document.getElementById('sig-next')?.addEventListener('click', () => {
    if (state.signalsPage < state.signalsTotalPages) {
      state.signalsPage += 1;
      fetchSignals(false);
    }
  });

  // Ledger Tab Filters, Click & Pagination
  document.querySelectorAll('[data-led-status]').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-led-status]').forEach((b) => b.classList.toggle('is-active', b === btn));
      state.tradesStatus = btn.dataset.ledStatus || 'ALL';
      state.tradesPage = 1;
      fetchTrades();
    });
  });

  const ledStrat = document.getElementById('led-strategy-filter');
  if (ledStrat) {
    ledStrat.addEventListener('change', (e) => {
      state.tradesStrategy = e.target.value || 'ALL';
      state.tradesPage = 1;
      fetchTrades();
    });
  }

  const ledTbody = document.getElementById('ledger-tbody');
  if (ledTbody) {
    ledTbody.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-autopsy-cid]');
      if (btn) {
        e.stopPropagation();
        openTradeAutopsyDialog(btn.dataset.autopsyCid, false);
        return;
      }
      const row = e.target.closest('tr[data-trade-cid]');
      if (row) openTradeAutopsyDialog(row.dataset.tradeCid, false);
    });
  }

  document.getElementById('led-prev')?.addEventListener('click', () => {
    if (state.tradesPage > 1) {
      state.tradesPage -= 1;
      fetchTrades();
    }
  });
  document.getElementById('led-next')?.addEventListener('click', () => {
    if (state.tradesPage < state.tradesTotalPages) {
      state.tradesPage += 1;
      fetchTrades();
    }
  });

  // Copilot Tab Buttons
  document.getElementById('cmd-exec-summary')?.addEventListener('click', () =>
    runCopilotCommand('executive-summary', '/api/ai/executive-summary')
  );
  document.getElementById('cmd-pos-health')?.addEventListener('click', () => {
    const sym = document.getElementById('copilot-pos-select')?.value || state.selectedPosSymbol;
    if (!sym) {
      showToast('warn', 'NO ACTIVE POSITION', 'Select an open position to analyze.');
      return;
    }
    runCopilotCommand(`position-health ${sym}`, `/api/ai/position-health?symbol=${encodeURIComponent(sym)}`);
  });
  document.getElementById('cmd-pattern-miner')?.addEventListener('click', () =>
    runCopilotCommand('pattern-miner', '/api/ai/pattern-miner')
  );
  document.getElementById('cmd-copy-ai')?.addEventListener('click', async () => {
    if (!state.aiRawMarkdown) return;
    try {
      await navigator.clipboard.writeText(state.aiRawMarkdown);
      showToast('info', 'COPIED', 'Copilot output copied to clipboard.');
    } catch (_) {
      showToast('warn', 'COPY FAILED', 'Clipboard permission unavailable.');
    }
  });

  // Dialog Modal Controls
  const dlg = document.getElementById('detail-dialog');
  document.getElementById('dialog-close-btn')?.addEventListener('click', () => dlg?.close());
  document.getElementById('dialog-refresh-btn')?.addEventListener('click', (e) => {
    const cid = e.target.dataset.cid;
    if (cid) openTradeAutopsyDialog(cid, true);
  });
  dlg?.addEventListener('click', (e) => {
    if (e.target === dlg) dlg.close();
  });

  // Global Keyboard Shortcuts
  document.addEventListener('keydown', (e) => {
    if (e.metaKey || e.ctrlKey || e.altKey) return;
    const tag = (e.target && e.target.tagName) || '';
    const isTyping = tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT';

    if (e.key === 'Escape') {
      if (dlg && dlg.open) {
        dlg.close();
      } else if (isTyping && e.target.blur) {
        e.target.blur();
      }
      return;
    }
    if (isTyping || !state.pinVerified) return;

    if (e.key === '1') switchTab('desk');
    else if (e.key === '2') switchTab('signals');
    else if (e.key === '3') switchTab('ledger');
    else if (e.key === '4') switchTab('copilot');
    else if (e.key === 'r' || e.key === 'R') refreshActiveView();
    else if (e.key === 't' || e.key === 'T') cycleTheme();
    else if (e.key === '/') {
      e.preventDefault();
      if (state.activeTab === 'desk') document.getElementById('scanner-filter')?.focus();
      else if (state.activeTab === 'signals') document.getElementById('sig-symbol-filter')?.focus();
    }
  });

  // Visibility Pause/Resume
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden && state.pinVerified) {
      refreshActiveView();
    }
  });
}

// -------------------------------------------------------------------------
// Bootstrap
// -------------------------------------------------------------------------
async function bootstrap() {
  try {
    const savedTheme = localStorage.getItem('trml_theme') || 'obsidian';
    applyTheme(savedTheme);
  } catch (_) {
    applyTheme('obsidian');
  }

  if ('serviceWorker' in navigator) {
    navigator.serviceWorker.register('/sw.js').catch(() => {});
  }

  wireEvents();
  const ok = await initAuth();
  if (ok) {
    await refreshActiveView();
    schedulePolling();
  }
}

document.addEventListener('DOMContentLoaded', bootstrap);
