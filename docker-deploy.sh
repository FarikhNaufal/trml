#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# TRML BOT - AUTO DEPLOYMENT SCRIPT (DOCKER)
# ==============================================================================

APP_NAME="trml-bot"
IMAGE_NAME="trml-bot:latest"
DEFAULT_PORT="2020"

SYNC_ENV=0
FRESH_DB=0
NO_PULL=0
PREP_ONLY=0

legacy_alias_for_key() {
  case "$1" in
    MAX_SLOTS) printf '%s' "MAX_CONCURRENT_SLOTS" ;;
    MAX_MARGIN_AVAILABLE_FRACTION) printf '%s' "MAX_MARGIN_AVAIL_FRAC" ;;
    SL_GAP_FILL_ENABLED) printf '%s' "FLAG_SL_GAP_FILL" ;;
    DEDUCT_PENDING_MARGIN) printf '%s' "FLAG_DEDUCT_PENDING_MARGIN" ;;
    *) return 1 ;;
  esac
}

canonical_key_for_alias() {
  case "$1" in
    MAX_CONCURRENT_SLOTS) printf '%s' "MAX_SLOTS" ;;
    MAX_MARGIN_AVAIL_FRAC) printf '%s' "MAX_MARGIN_AVAILABLE_FRACTION" ;;
    FLAG_SL_GAP_FILL) printf '%s' "SL_GAP_FILL_ENABLED" ;;
    FLAG_DEDUCT_PENDING_MARGIN) printf '%s' "DEDUCT_PENDING_MARGIN" ;;
    *) return 1 ;;
  esac
}

is_known_preservable_trml_key() {
  case "$1" in
    ACCOUNT_LEVERAGE|ALERT_WEBHOOK_URL|BINANCE_API_KEY|BINANCE_ENV|BINANCE_SECRET_KEY|\
    CHANDELIER_TRAILING|DASHBOARD_PIN|DD_THROTTLE_RISK_MULT|DD_THROTTLE_THRESHOLD_PCT|\
    DD_THROTTLE_TIER2_RISK_MULT|DD_THROTTLE_TIER2_THRESHOLD_PCT|DEDUCT_PENDING_MARGIN|\
    DRY_RUN_MODE|ENTRY_ORDER_TYPE|ENTRY_REPEG_MAX_ATTEMPTS|ENTRY_REPEG_MAX_DRIFT_PCT|\
    EQUITY_MODE_COMPOUNDING|HEARTBEAT_PING_URL|HTTP_PORT|\
    INITIAL_EQUITY|LIMIT_ORDER_TIMEOUT|LOG_LEVEL|MAKER_FEE_RATE|MAX_ACCOUNT_STALENESS|\
    MAX_BOOK_STALENESS|MAX_DAILY_DRAWDOWN_PCT|MAX_DATA_STALENESS|MAX_DIRECTIONAL_HEAT_PCT|\
    MAX_DIRECTIONAL_SLOTS|MAX_EFFECTIVE_RISK_PER_TRADE_PCT|MAX_ENTRIES_PER_CYCLE|\
    MAX_GROSS_NOTIONAL_EQUITY_MULT|MAX_HOLDING_DURATION|MAX_MARGIN_AVAILABLE_FRACTION|\
    MAX_MARK_STALENESS|MAX_ORDERS_PER_DAY|MAX_PEAK_DRAWDOWN_PCT|MAX_SINGLE_ORDER_NOTIONAL_MULT|\
    MAX_SLOTS|MAX_SLOT_MARGIN_FRACTION|MAX_SL_DISTANCE_PCT|MAX_SPREAD_PCT|MAX_TOTAL_HEAT_PCT|\
    MAX_WEEKLY_DRAWDOWN_PCT|MIN_LISTING_AGE_DAYS|MIN_SL_DISTANCE_PCT|MIN_VOLUME_24H_USDT|\
    ORPHAN_POSITION_POLICY|POSITION_ENGINE|RECV_WINDOW_MS|RISK_PER_TRADE_PCT|SCANNER_INTERVAL|SLIPPAGE_RATE|\
    SL_ATR_MULTIPLIER|SL_GAP_FILL_ENABLED|SQLITE_DB_PATH|STALE_LOSS_EXIT_DURATION|\
    STOPLOSS_GUARD_LOOKBACK|STOPLOSS_GUARD_STOP_DURATION|STOPLOSS_GUARD_TRADE_LIMIT|\
    STRATEGY_CONFIG_PATH|TAKER_FEE_RATE|TIMEFRAME|TP_ATR_MULTIPLIER|TRAILING_ACTIVATE_ATR|\
    TRAILING_DISTANCE_ATR|TRAILING_ENABLED|TRUST_PROXY_HEADERS|WEB_BIND_HOST)
      return 0
      ;;
    SLV[2367]_*)
      local suffix="${1#SLV?_}"
      case "$suffix" in
        BLOCK_BTC_4H_BEAR|CHANDELIER_TRAILING|COOLDOWN_MINUTES|EMA_FAST|EMA_SLOW|EMA_TREND|\
        ENABLED|ENTRY_ORDER_TYPE|EXIT_LOOKBACK|HIGH_LOOKBACK|LIMIT_TTL|LONG_MAX_FUNDING_RATE|\
        MAX_HOLDING_DURATION|MAX_MIN_NOTIONAL_USDT|MAX_OWN_SLOTS|MAX_SL_DISTANCE_PCT|\
        MIN_ER20|MIN_RVOL20|MIN_SL_DISTANCE_PCT|MIN_VOLUME_24H_USDT|REENTRY_EXTREME_BARS|\
        RESERVE_CORE_SLOTS|RISK_SCALE|SHORT_MIN_FUNDING_RATE|SL_ATR_MULTIPLIER|\
        TOP_N|TRAILING_ACTIVATE_ATR|TRAILING_DISTANCE_ATR|TRAILING_ENABLED)
          return 0
          ;;
      esac
      ;;
  esac
  return 1
}

usage() {
  cat <<'EOF'
Usage: ./docker-deploy.sh [OPTIONS]

Options:
  --sync-env          Rebuild .env from .env.example (backs up old .env and
                      preserves credentials & deployment settings)
  --fresh, --fresh-db Stop running container, back up SQLite DB, and remove
                      DB/WAL/SHM files for a clean fresh start
  --no-pull           Skip git fetch/reset against origin/main
  --prep-only         Run --sync-env / --fresh preparation and exit before
                      Docker build/run
  -h, --help          Show this help message
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --sync-env)
      SYNC_ENV=1
      ;;
    --fresh|--fresh-db)
      FRESH_DB=1
      ;;
    --no-pull)
      NO_PULL=1
      ;;
    --prep-only)
      PREP_ONLY=1
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "❌ Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
  shift
done

# Read last exact KEY=VALUE from an env file safely without eval/expansion.
# Outputs raw value and returns 0 if key is present; returns 1 if absent.
get_env_val() {
  local file="$1"
  local key="$2"
  local found=1
  local val=""
  local line trimmed

  if [ ! -f "$file" ]; then
    return 1
  fi

  while IFS= read -r line || [ -n "$line" ]; do
    line="${line%$'\r'}"
    trimmed="${line#"${line%%[![:space:]]*}"}"
    case "$trimmed" in
      ""|\#*)
        continue
        ;;
      "${key}="*)
        val="${trimmed#*=}"
        found=0
        ;;
    esac
  done < "$file"

  if [ "$found" -eq 0 ]; then
    printf '%s' "$val"
    return 0
  fi
  return 1
}

strip_quotes_and_cr() {
  local v="$1"
  v="${v%$'\r'}"
  v="${v#"${v%%[![:space:]]*}"}"
  v="${v%"${v##*[![:space:]]}"}"
  case "$v" in
    \"*\")
      v="${v#\"}"
      v="${v%\"}"
      ;;
    \'*\')
      v="${v#\'}"
      v="${v%\'}"
      ;;
  esac
  printf '%s' "$v"
}

sync_env_file() {
  if [ ! -f .env.example ]; then
    echo "❌ Error: .env.example not found!" >&2
    exit 1
  fi

  local old_umask ts backup_file tmp_file line val preserved_count emitted_keys
  old_umask="$(umask)"
  umask 077
  ts="$(date +%Y%m%d_%H%M%S)"
  tmp_file="$(mktemp .env.tmp.XXXXXX)"
  trap 'rm -f "$tmp_file"; umask "'"$old_umask"'"' EXIT

  if [ -f .env ]; then
    backup_file=".env.bak.${ts}"
    cp .env "$backup_file"
    chmod 600 "$backup_file"
    echo "📦 Backed up existing .env -> ${backup_file}"

    : > "$tmp_file"
    chmod 600 "$tmp_file"
    preserved_count=0
    emitted_keys=" "

    # Preserve EVERY key that exists in backup .env across the entire .env.example template
    # so operational, leverage, margin, guard, and proxy overrides are never silently overwritten.
    while IFS= read -r line || [ -n "$line" ]; do
      line="${line%$'\r'}"
      case "$line" in
        ""|\#*)
          printf '%s\n' "$line" >> "$tmp_file"
          continue
          ;;
      esac

      local line_key="${line%%=*}"
      if [ "$line_key" = "$line" ]; then
        printf '%s\n' "$line" >> "$tmp_file"
        continue
      fi
      local clean_key
      clean_key="${line_key#"${line_key%%[![:space:]]*}"}"
      clean_key="${clean_key%"${clean_key##*[![:space:]]}"}"
      emitted_keys="${emitted_keys}${clean_key} "

      if val="$(get_env_val "$backup_file" "$clean_key")"; then
        printf '%s=%s\n' "$clean_key" "$val" >> "$tmp_file"
        preserved_count=$((preserved_count + 1))
      else
        local alias_key=""
        if alias_key="$(legacy_alias_for_key "$clean_key")" && val="$(get_env_val "$backup_file" "$alias_key")"; then
          printf '%s=%s\n' "$clean_key" "$val" >> "$tmp_file"
          preserved_count=$((preserved_count + 1))
          echo "ℹ️  Migrated legacy alias ${alias_key} -> ${clean_key}"
        else
          case "$clean_key" in
            SLV*_ENABLED)
              local tmpl_val
              tmpl_val="$(printf '%s' "${line#*=}" | tr '[:upper:]' '[:lower:]')"
              if [ "$tmpl_val" = "true" ]; then
                printf '%s=false\n' "$clean_key" >> "$tmp_file"
                echo "⚠️  New sleeve ${clean_key} defaulted to false during existing .env migration (was unset in backup)."
              else
                printf '%s\n' "$line" >> "$tmp_file"
              fi
              ;;
            *)
              printf '%s\n' "$line" >> "$tmp_file"
              ;;
          esac
        fi
      fi
    done < .env.example

    # Preserve every remaining valid TRML override from backup (e.g. SLV2_RISK_SCALE) even if omitted from .env.example,
    # while skipping foreign keys and one-shot RESET_PEAK_EQUITY_ON_BOOT.
    local delegated_count=0
    local appended_header=0 raw_backup_line trimmed_bk bk_key
    while IFS= read -r raw_backup_line || [ -n "$raw_backup_line" ]; do
      raw_backup_line="${raw_backup_line%$'\r'}"
      trimmed_bk="${raw_backup_line#"${raw_backup_line%%[![:space:]]*}"}"
      case "$trimmed_bk" in
        ""|\#*|*=*)
          ;;
        *)
          continue
          ;;
      esac
      case "$trimmed_bk" in
        ""|\#*)
          continue
          ;;
      esac
      bk_key="${trimmed_bk%%=*}"
      bk_key="${bk_key#"${bk_key%%[![:space:]]*}"}"
      bk_key="${bk_key%"${bk_key##*[![:space:]]}"}"
      if [ -z "$bk_key" ]; then
        continue
      fi
      if [ "$bk_key" = "RESET_PEAK_EQUITY_ON_BOOT" ]; then
        case "$emitted_keys" in
          *" RESET_PEAK_EQUITY_ON_BOOT "*)
            ;;
          *)
            emitted_keys="${emitted_keys}RESET_PEAK_EQUITY_ON_BOOT "
            echo "ℹ️  Skipped one-shot RESET_PEAK_EQUITY_ON_BOOT during .env migration."
            ;;
        esac
        continue
      fi
      local target_key="$bk_key"
      if canon="$(canonical_key_for_alias "$bk_key")"; then
        target_key="$canon"
      fi
      case "$emitted_keys" in
        *" ${target_key} "*)
          continue
          ;;
      esac
      if is_known_preservable_trml_key "$target_key" && val="$(get_env_val "$backup_file" "$bk_key")"; then
        # When config/strategy.env exists, delegate unmodified identical strategy keys to strategy.env
        # so future git strategy updates are never permanently shadowed by stale .env copies.
        if [ -f config/strategy.env ] && strat_val="$(get_env_val config/strategy.env "$target_key")"; then
          local norm_val norm_strat
          norm_val="$(strip_quotes_and_cr "$val")"
          norm_strat="$(strip_quotes_and_cr "$strat_val")"
          if [ "$norm_val" = "$norm_strat" ]; then
            emitted_keys="${emitted_keys}${target_key} "
            delegated_count=$((delegated_count + 1))
            continue
          fi
        fi
        if [ "$appended_header" -eq 0 ]; then
          printf '\n# Preserved Custom Overrides\n' >> "$tmp_file"
          appended_header=1
        fi
        printf '%s=%s\n' "$target_key" "$val" >> "$tmp_file"
        emitted_keys="${emitted_keys}${target_key} "
        preserved_count=$((preserved_count + 1))
        if [ "$target_key" != "$bk_key" ]; then
          echo "ℹ️  Migrated legacy alias ${bk_key} -> ${target_key}"
        fi
      fi
    done < "$backup_file"

    # Fail-closed verification: refuse to overwrite .env if any known/aliased risk or operational setting changed unexpectedly.
    local strat_arg="/dev/null"
    if [ -f config/strategy.env ]; then
      strat_arg="config/strategy.env"
    fi
    if [ "$delegated_count" -gt 0 ]; then
      echo "ℹ️  Delegated ${delegated_count} unmodified strategy keys to config/strategy.env"
    fi
    if ! awk -F= -v has_strat="$( [ -f config/strategy.env ] && echo 1 || echo 0 )" -v sfile="$strat_arg" -v bfile="$backup_file" '
      function canon(k) {
        if (k == "MAX_CONCURRENT_SLOTS") return "MAX_SLOTS"
        if (k == "MAX_MARGIN_AVAIL_FRAC") return "MAX_MARGIN_AVAILABLE_FRACTION"
        if (k == "FLAG_SL_GAP_FILL") return "SL_GAP_FILL_ENABLED"
        if (k == "FLAG_DEDUCT_PENDING_MARGIN") return "DEDUCT_PENDING_MARGIN"
        return k
      }
      function is_known(k) {
        if (k ~ /^(ACCOUNT_LEVERAGE|ALERT_WEBHOOK_URL|BINANCE_API_KEY|BINANCE_ENV|BINANCE_SECRET_KEY|CHANDELIER_TRAILING|DASHBOARD_PIN|DD_THROTTLE_RISK_MULT|DD_THROTTLE_THRESHOLD_PCT|DD_THROTTLE_TIER2_RISK_MULT|DD_THROTTLE_TIER2_THRESHOLD_PCT|DEDUCT_PENDING_MARGIN|DRY_RUN_MODE|ENTRY_ORDER_TYPE|ENTRY_REPEG_MAX_ATTEMPTS|ENTRY_REPEG_MAX_DRIFT_PCT|EQUITY_MODE_COMPOUNDING|HEARTBEAT_PING_URL|HTTP_PORT|INITIAL_EQUITY|LIMIT_ORDER_TIMEOUT|LOG_LEVEL|MAKER_FEE_RATE|MAX_ACCOUNT_STALENESS|MAX_BOOK_STALENESS|MAX_DAILY_DRAWDOWN_PCT|MAX_DATA_STALENESS|MAX_DIRECTIONAL_HEAT_PCT|MAX_DIRECTIONAL_SLOTS|MAX_EFFECTIVE_RISK_PER_TRADE_PCT|MAX_ENTRIES_PER_CYCLE|MAX_GROSS_NOTIONAL_EQUITY_MULT|MAX_HOLDING_DURATION|MAX_MARGIN_AVAILABLE_FRACTION|MAX_MARK_STALENESS|MAX_ORDERS_PER_DAY|MAX_PEAK_DRAWDOWN_PCT|MAX_SINGLE_ORDER_NOTIONAL_MULT|MAX_SLOTS|MAX_SLOT_MARGIN_FRACTION|MAX_SL_DISTANCE_PCT|MAX_SPREAD_PCT|MAX_TOTAL_HEAT_PCT|MAX_WEEKLY_DRAWDOWN_PCT|MIN_LISTING_AGE_DAYS|MIN_SL_DISTANCE_PCT|MIN_VOLUME_24H_USDT|ORPHAN_POSITION_POLICY|POSITION_ENGINE|RECV_WINDOW_MS|RISK_PER_TRADE_PCT|SCANNER_INTERVAL|SLIPPAGE_RATE|SL_ATR_MULTIPLIER|SL_GAP_FILL_ENABLED|SQLITE_DB_PATH|STALE_LOSS_EXIT_DURATION|STOPLOSS_GUARD_LOOKBACK|STOPLOSS_GUARD_STOP_DURATION|STOPLOSS_GUARD_TRADE_LIMIT|STRATEGY_CONFIG_PATH|TAKER_FEE_RATE|TIMEFRAME|TP_ATR_MULTIPLIER|TRAILING_ACTIVATE_ATR|TRAILING_DISTANCE_ATR|TRAILING_ENABLED|TRUST_PROXY_HEADERS|WEB_BIND_HOST)$/) return 1
        if (k ~ /^SLV[2367]_(BLOCK_BTC_4H_BEAR|CHANDELIER_TRAILING|COOLDOWN_MINUTES|EMA_FAST|EMA_SLOW|EMA_TREND|ENABLED|ENTRY_ORDER_TYPE|EXIT_LOOKBACK|HIGH_LOOKBACK|LIMIT_TTL|LONG_MAX_FUNDING_RATE|MAX_HOLDING_DURATION|MAX_MIN_NOTIONAL_USDT|MAX_OWN_SLOTS|MAX_SL_DISTANCE_PCT|MIN_ER20|MIN_RVOL20|MIN_SL_DISTANCE_PCT|MIN_VOLUME_24H_USDT|REENTRY_EXTREME_BARS|RESERVE_CORE_SLOTS|RISK_SCALE|SHORT_MIN_FUNDING_RATE|SL_ATR_MULTIPLIER|TOP_N|TRAILING_ACTIVATE_ATR|TRAILING_DISTANCE_ATR|TRAILING_ENABLED)$/) return 1
        return 0
      }
      function normv(v,    s) {
        s = v
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", s)
        if ((substr(s, 1, 1) == "\"" && substr(s, length(s), 1) == "\"") || (substr(s, 1, 1) == "\x27" && substr(s, length(s), 1) == "\x27")) {
          s = substr(s, 2, length(s) - 2)
        }
        return s
      }
      FILENAME == sfile {
        gsub(/\r$/, "")
        if ($0 ~ /^[[:space:]]*#/ || $0 !~ /=/) next
        sk = $1; gsub(/^[[:space:]]+|[[:space:]]+$/, "", sk)
        strat[sk] = normv(substr($0, length($1) + 2))
        next
      }
      FILENAME == bfile {
        gsub(/\r$/, "")
        if ($0 ~ /^[[:space:]]*#/ || $0 !~ /=/) next
        rawk = $1; gsub(/^[[:space:]]+|[[:space:]]+$/, "", rawk)
        v = substr($0, length($1) + 2)
        ck = canon(rawk)
        if (ck == "RESET_PEAK_EQUITY_ON_BOOT") next
        if (!is_known(ck)) next
        if (rawk == ck) {
          direct[ck] = v
        } else if (!(ck in direct)) {
          aliasv[ck] = v
        }
        next
      }
      {
        gsub(/\r$/, "")
        if ($0 ~ /^[[:space:]]*#/ || $0 !~ /=/) next
        k = $1; gsub(/^[[:space:]]+|[[:space:]]+$/, "", k)
        v = substr($0, length($1) + 2)
        newv[k] = v
      }
      END {
        for (k in direct) {
          if (!(k in newv)) {
            if (has_strat == 1 && (k in strat) && normv(direct[k]) == strat[k]) continue
            print "❌ sync-env verification failed: preserved key missing for " k > "/dev/stderr"
            exit 1
          }
          if (newv[k] != direct[k]) {
            print "❌ sync-env verification failed: preserved key mismatch for " k > "/dev/stderr"
            exit 1
          }
        }
        for (k in aliasv) {
          if (!(k in direct)) {
            if (!(k in newv)) {
              if (has_strat == 1 && (k in strat) && normv(aliasv[k]) == strat[k]) continue
              print "❌ sync-env verification failed: migrated alias missing for " k > "/dev/stderr"
              exit 1
            }
            if (newv[k] != aliasv[k]) {
              print "❌ sync-env verification failed: migrated alias mismatch for " k > "/dev/stderr"
              exit 1
            }
          }
        }
        for (k in newv) {
          if (k ~ /^SLV[0-9]+_ENABLED$/ && !(k in direct) && !(k in aliasv) && tolower(newv[k]) == "true") {
            print "❌ sync-env verification failed: newly added sleeve enabled without approval: " k > "/dev/stderr"
            exit 1
          }
        }
      }
    ' "$strat_arg" "$backup_file" "$tmp_file"; then
      echo "❌ Aborting --sync-env without modifying .env (original .env remains intact; backup at ${backup_file})." >&2
      exit 1
    fi

    # Default-deny redaction: only explicitly allowlisted non-secret operational keys print values.
    local diff_summary
    diff_summary="$(awk -F= '
      function is_safe_display_key(k) {
        return (k ~ /^(DRY_RUN_MODE|BINANCE_ENV|POSITION_ENGINE|HTTP_PORT|WEB_BIND_HOST|INITIAL_EQUITY|ACCOUNT_LEVERAGE|RISK_PER_TRADE_PCT|MAX_EFFECTIVE_RISK_PER_TRADE_PCT|MAX_SLOTS|MAX_CONCURRENT_SLOTS|MAX_DIRECTIONAL_SLOTS|MAX_ENTRIES_PER_CYCLE|MAX_DAILY_DRAWDOWN_PCT|MAX_WEEKLY_DRAWDOWN_PCT|MAX_PEAK_DRAWDOWN_PCT|MAX_DIRECTIONAL_HEAT_PCT|MAX_TOTAL_HEAT_PCT|MAX_GROSS_NOTIONAL_EQUITY_MULT|MAX_SINGLE_ORDER_NOTIONAL_MULT|MAX_ORDERS_PER_DAY|MAX_MARGIN_AVAILABLE_FRACTION|MAX_MARGIN_AVAIL_FRAC|MAX_SLOT_MARGIN_FRACTION|MAX_HOLDING_DURATION|MAX_SL_DISTANCE_PCT|MIN_SL_DISTANCE_PCT|MIN_LISTING_AGE_DAYS|MIN_VOLUME_24H_USDT|MAX_SPREAD_PCT|MAX_DATA_STALENESS|MAX_ACCOUNT_STALENESS|MAX_BOOK_STALENESS|MAX_MARK_STALENESS|DD_THROTTLE_THRESHOLD_PCT|DD_THROTTLE_RISK_MULT|DD_THROTTLE_TIER2_THRESHOLD_PCT|DD_THROTTLE_TIER2_RISK_MULT|STOPLOSS_GUARD_TRADE_LIMIT|STOPLOSS_GUARD_LOOKBACK|STOPLOSS_GUARD_STOP_DURATION|STRATEGY_CONFIG_PATH|ORPHAN_POSITION_POLICY|TRUST_PROXY_HEADERS|RESET_PEAK_EQUITY_ON_BOOT|TIMEFRAME|SCANNER_INTERVAL|ENTRY_ORDER_TYPE|LIMIT_ORDER_TIMEOUT|ENTRY_REPEG_MAX_ATTEMPTS|ENTRY_REPEG_MAX_DRIFT_PCT|LOG_LEVEL|EQUITY_MODE_COMPOUNDING|TRAILING_ENABLED|TRAILING_ACTIVATE_ATR|TRAILING_DISTANCE_ATR|CHANDELIER_TRAILING|SL_ATR_MULTIPLIER|SL_GAP_FILL_ENABLED|FLAG_SL_GAP_FILL|TP_ATR_MULTIPLIER|MAKER_FEE_RATE|TAKER_FEE_RATE|SLIPPAGE_RATE|DEDUCT_PENDING_MARGIN|FLAG_DEDUCT_PENDING_MARGIN|STALE_LOSS_EXIT_DURATION|RECV_WINDOW_MS|SQLITE_DB_PATH|SLV[0-9]+_[A-Z0-9_]+)$/)
      }
      function fmt_val(k, v) {
        return (is_safe_display_key(k) ? v : "<REDACTED>")
      }
      FNR == NR {
        gsub(/\r$/, "")
        if ($0 ~ /^[[:space:]]*#/ || $0 !~ /=/) next
        k = $1; gsub(/^[[:space:]]+|[[:space:]]+$/, "", k)
        v = substr($0, length($1) + 2)
        old[k] = v
        next
      }
      {
        gsub(/\r$/, "")
        if ($0 ~ /^[[:space:]]*#/ || $0 !~ /=/) next
        k = $1; gsub(/^[[:space:]]+|[[:space:]]+$/, "", k)
        v = substr($0, length($1) + 2)
        newk[k] = v
        if (!(k in old)) {
          print "  + " k "=" fmt_val(k, v)
        } else if (old[k] != v) {
          print "  ~ " k ": " fmt_val(k, old[k]) " -> " fmt_val(k, v)
        }
      }
      END {
        for (k in old) {
          if (!(k in newk)) {
            print "  - " k "=" fmt_val(k, old[k])
          }
        }
      }
    ' "$backup_file" "$tmp_file")"
    if [ -n "$diff_summary" ]; then
      echo "📝 .env changes applied vs backup:"
      printf '%s\n' "$diff_summary"
    fi

    mv "$tmp_file" .env
    chmod 600 .env
    umask "$old_umask"
    trap - EXIT
    echo "✅ Synced .env from .env.example (preserved ${preserved_count} existing configuration keys)"
  else
    cp .env.example "$tmp_file"
    chmod 600 "$tmp_file"
    mv "$tmp_file" .env
    umask "$old_umask"
    trap - EXIT
    echo "✅ Created fresh .env from .env.example"
  fi
}

check_env_drift() {
  if [ ! -f .env ]; then
    return 0
  fi

  local has_legacy=0
  if grep -qE '^[[:space:]]*(VWAP_STRATEGY_ENABLED|MAJOR_POD_ENABLED|CTA_POD_ENABLED|SLV4_[A-Z0-9_]+|SLV5_[A-Z0-9_]+|GEMINI_[A-Z0-9_]+|AI_RATE_LIMIT_[A-Z0-9_]+|OVERFLOW_RISK_[A-Z0-9_]+)=' .env 2>/dev/null; then
    has_legacy=1
  fi
  if [ "$has_legacy" -eq 1 ]; then
    echo "⚠️  WARNING: .env contains deprecated/removed keys (e.g. SLV4_*/SLV5_*/GEMINI_*). Run ./docker-deploy.sh --sync-env to prevent startup failure."
    echo "⚠️  Strategy & risk defaults now live in config/strategy.env."
    return 0
  fi

  # When config/strategy.env is present, .env is expected to hold secrets/runtime overrides only.
  if [ -f config/strategy.env ]; then
    return 0
  fi

  local has_slv2=0
  local has_slv6=0
  local has_weekly=0
  local has_dir_slots=0
  local has_cycle_cap=0

  if grep -qE '^[[:space:]]*SLV2_ENABLED=' .env 2>/dev/null; then
    has_slv2=1
  fi
  if grep -qE '^[[:space:]]*SLV6_ENABLED=' .env 2>/dev/null; then
    has_slv6=1
  fi
  if grep -qE '^[[:space:]]*MAX_WEEKLY_DRAWDOWN_PCT=' .env 2>/dev/null; then
    has_weekly=1
  fi
  if grep -qE '^[[:space:]]*MAX_DIRECTIONAL_SLOTS=' .env 2>/dev/null; then
    has_dir_slots=1
  fi
  if grep -qE '^[[:space:]]*MAX_ENTRIES_PER_CYCLE=' .env 2>/dev/null; then
    has_cycle_cap=1
  fi

  if [ "$has_slv2" -eq 0 ] || [ "$has_slv6" -eq 0 ] || [ "$has_weekly" -eq 0 ] || [ "$has_dir_slots" -eq 0 ] || [ "$has_cycle_cap" -eq 0 ]; then
    echo "⚠️  WARNING: .env appears stale or missing multi-sleeve/portfolio protection keys!"
    echo "⚠️  Check SLV2_*, SLV3_*, SLV6_*, MAX_WEEKLY_DRAWDOWN_PCT, MAX_DIRECTIONAL_SLOTS, MAX_ENTRIES_PER_CYCLE against config/strategy.env."
  fi
}

resolve_host_db_path() {
  local raw_path="./data/trml.db"
  local env_val
  if env_val="$(get_env_val .env SQLITE_DB_PATH)"; then
    env_val="$(strip_quotes_and_cr "$env_val")"
    if [ -n "$env_val" ]; then
      raw_path="$env_val"
    fi
  fi

  case "$raw_path" in
    /app/data/*)
      raw_path="./data/${raw_path#/app/data/}"
      ;;
    data/*)
      raw_path="./${raw_path}"
      ;;
  esac

  case "$raw_path" in
    ./data/*.db)
      ;;
    *)
      echo "❌ Refusing DB reset: resolved path '${raw_path}' must stay inside ./data/ and end with .db" >&2
      exit 1
      ;;
  esac

  case "$raw_path" in
    *..*|./data/backtest/*)
      echo "❌ Refusing DB reset: unsafe path '${raw_path}'" >&2
      exit 1
      ;;
  esac

  printf '%s' "$raw_path"
}

reset_fresh_db() {
  local host_db db_base ts backup_dir any_removed
  host_db="$(resolve_host_db_path)"
  db_base="$(basename "$host_db")"
  ts="$(date +%Y%m%d_%H%M%S)"
  backup_dir="./data/backups"
  any_removed=0

  if [ -f "$host_db" ] || [ -f "${host_db}-wal" ] || [ -f "${host_db}-shm" ]; then
    mkdir -p "$backup_dir"
    if [ -f "$host_db" ]; then
      cp "$host_db" "${backup_dir}/${db_base}.${ts}.bak"
      echo "📦 Backed up DB -> ${backup_dir}/${db_base}.${ts}.bak"
    fi
    if [ -s "${host_db}-wal" ]; then
      cp "${host_db}-wal" "${backup_dir}/${db_base}-wal.${ts}.bak"
    fi
    if [ -s "${host_db}-shm" ]; then
      cp "${host_db}-shm" "${backup_dir}/${db_base}-shm.${ts}.bak"
    fi
    rm -f "$host_db" "${host_db}-wal" "${host_db}-shm"
    any_removed=1
  fi

  if [ "$any_removed" -eq 1 ]; then
    echo "🧹 Removed SQLite files (${host_db}*, WAL/SHM) for a fresh DB boot."
  else
    echo "ℹ️  No existing DB found at ${host_db}; ready for fresh DB boot."
  fi
}

print_safe_config_summary() {
  local summary_keys=(
    BINANCE_ENV
    DRY_RUN_MODE
    POSITION_ENGINE
    STRATEGY_CONFIG_PATH
    INITIAL_EQUITY
    RISK_PER_TRADE_PCT
    MAX_EFFECTIVE_RISK_PER_TRADE_PCT
    MAX_SLOTS
    MAX_DIRECTIONAL_SLOTS
    MAX_ENTRIES_PER_CYCLE
    MAX_DAILY_DRAWDOWN_PCT
    MAX_WEEKLY_DRAWDOWN_PCT
    MAX_PEAK_DRAWDOWN_PCT
    MAX_DIRECTIONAL_HEAT_PCT
    MAX_TOTAL_HEAT_PCT
    MAX_GROSS_NOTIONAL_EQUITY_MULT
    MAX_ORDERS_PER_DAY
    SLV2_ENABLED
    SLV2_ENTRY_ORDER_TYPE
    SLV2_LIMIT_TTL
    SLV3_ENABLED
    SLV3_ENTRY_ORDER_TYPE
    SLV6_ENABLED
    SLV6_RISK_SCALE
    SLV6_MAX_OWN_SLOTS
    SLV6_RESERVE_CORE_SLOTS
    SLV7_ENABLED
    SLV7_ENTRY_ORDER_TYPE
    SLV7_RISK_SCALE
    SLV7_MAX_OWN_SLOTS
    SLV7_RESERVE_CORE_SLOTS
    SQLITE_DB_PATH
    HTTP_PORT
  )
  local key val src
  echo "------------------------------------------"
  echo "⚙️  Active Deployment Config (non-secret):"
  for key in "${summary_keys[@]}"; do
    if val="$(get_env_val .env "$key")"; then
      val="$(strip_quotes_and_cr "$val")"
      src=".env"
    elif [ -f config/strategy.env ] && val="$(get_env_val config/strategy.env "$key")"; then
      val="$(strip_quotes_and_cr "$val")"
      src="strategy.env"
    else
      val="<unset>"
      src=""
    fi
    if [ -n "$src" ]; then
      printf '  %-34s = %s (%s)\n' "$key" "$val" "$src"
    else
      printf '  %-34s = %s\n' "$key" "$val"
    fi
  done
  echo "------------------------------------------"
}

echo "=========================================="
echo "🚀 Deploying $APP_NAME..."
echo "=========================================="

# 1. Pull latest code from GitHub main branch
if [ "$NO_PULL" -eq 0 ]; then
  echo "📥 Pulling latest changes from git main..."
  git fetch origin main
  git reset --hard origin/main
else
  echo "⏭️  Skipping git pull (--no-pull)."
fi

# 2. Ensure .env exists or sync it from .env.example
if [ "$SYNC_ENV" -eq 1 ]; then
  sync_env_file
elif [ ! -f .env ]; then
  if [ -f .env.example ]; then
    echo "⚠️  .env file not found! Copying from .env.example..."
    cp .env.example .env
    chmod 600 .env
    echo "⚠️  Please configure your .env file before running in production!"
  else
    echo "❌ Error: Neither .env nor .env.example found!" >&2
    exit 1
  fi
else
  check_env_drift
fi

# Read HTTP_PORT from .env if defined, fallback to 2020
PORT="$DEFAULT_PORT"
if ENV_PORT="$(get_env_val .env HTTP_PORT)"; then
  ENV_PORT="$(strip_quotes_and_cr "$ENV_PORT")"
  if [ -n "$ENV_PORT" ]; then
    PORT="$ENV_PORT"
  fi
fi

# 3. Ensure persistent data directory exists on host
mkdir -p ./data

# Resolve Docker host bind interface (ALWAYS default 127.0.0.1 for safety unless WEB_BIND_HOST explicitly set).
BIND_HOST="${WEB_BIND_HOST:-}"
if [ -z "$BIND_HOST" ]; then
  if ENV_BIND="$(get_env_val .env WEB_BIND_HOST)"; then
    BIND_HOST="$(strip_quotes_and_cr "$ENV_BIND")"
  fi
fi
if [ -z "$BIND_HOST" ]; then
  BIND_HOST="127.0.0.1"
  echo "🔒 WEB_BIND_HOST unset; binding WebTUI strictly to 127.0.0.1:${PORT} (access via SSH tunnel/Tailscale/reverse proxy)."
fi

print_safe_config_summary

if [ "$PREP_ONLY" -eq 1 ]; then
  echo "✅ Preparation complete (--prep-only). Docker build/run skipped."
  exit 0
fi

# 4. Build new Docker image BEFORE stopping running bot (minimizes downtime & preserves running bot if build fails)
if docker image inspect "$IMAGE_NAME" >/dev/null 2>&1; then
  docker tag "$IMAGE_NAME" "${APP_NAME}:prev" >/dev/null 2>&1 || true
fi
BUILD_COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo dev)"
echo "🔨 Building Docker image ($IMAGE_NAME, commit=${BUILD_COMMIT})..."
docker build --build-arg BUILD_COMMIT="$BUILD_COMMIT" -t "$IMAGE_NAME" .

# 5. Gracefully stop existing container before DB reset / replacement
if docker ps -q --filter "name=^/${APP_NAME}$" | grep -q .; then
  echo "🛑 Gracefully stopping previous container ($APP_NAME, timeout 120s)..."
  docker stop --time 120 "$APP_NAME" >/dev/null 2>&1 || true
fi
echo "🧹 Removing previous container (if any)..."
docker rm -f "$APP_NAME" 2>/dev/null || true

# 6. Reset SQLite DB if --fresh requested
if [ "$FRESH_DB" -eq 1 ]; then
  reset_fresh_db
fi

# 7. Run new container with persistent volume and env file
echo "▶️  Starting new container on ${BIND_HOST}:${PORT}..."
docker run -d \
  --name "$APP_NAME" \
  --restart unless-stopped \
  -p "${BIND_HOST}:${PORT}:${PORT}" \
  --env-file .env \
  -e WEB_BIND_HOST=0.0.0.0 \
  -v "$(pwd)/data:/app/data" \
  --stop-timeout 120 \
  "$IMAGE_NAME"

# 8. Verification & Automatic Rollback
DEPLOY_HEALTHY=0
echo "🩺 Waiting up to 60s for ${APP_NAME} health verification..."
for _i in $(seq 1 30); do
  RUNNING_STATE="$(docker inspect -f '{{.State.Running}}' "$APP_NAME" 2>/dev/null || echo "false")"
  if [ "$RUNNING_STATE" != "true" ]; then
    echo "❌ Container ${APP_NAME} exited unexpectedly during startup." >&2
    break
  fi
  HEALTH_STATUS="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$APP_NAME" 2>/dev/null || echo "none")"
  if [ "$HEALTH_STATUS" = "healthy" ]; then
    DEPLOY_HEALTHY=1
    break
  fi
  if command -v curl >/dev/null 2>&1 && curl -fsS --max-time 3 "http://127.0.0.1:${PORT}/health" >/dev/null 2>&1; then
    DEPLOY_HEALTHY=1
    break
  fi
  sleep 2
done

if [ "$DEPLOY_HEALTHY" -ne 1 ]; then
  echo "❌ Deployment health check failed!" >&2
  echo "📜 Failed container logs:" >&2
  docker logs --tail 40 "$APP_NAME" >&2 || true
  docker stop --time 30 "$APP_NAME" >/dev/null 2>&1 || true
  docker rm -f "$APP_NAME" >/dev/null 2>&1 || true
  if docker image inspect "${APP_NAME}:prev" >/dev/null 2>&1; then
    echo "↩️  Rolling back to ${APP_NAME}:prev..." >&2
    docker run -d \
      --name "$APP_NAME" \
      --restart unless-stopped \
      -p "${BIND_HOST}:${PORT}:${PORT}" \
      --env-file .env \
      -e WEB_BIND_HOST=0.0.0.0 \
      -v "$(pwd)/data:/app/data" \
      --stop-timeout 120 \
      "${APP_NAME}:prev" >/dev/null
    sleep 2
    docker ps --filter "name=$APP_NAME" >&2 || true
  fi
  exit 1
fi

echo "=========================================="
echo "✅ $APP_NAME successfully deployed and healthy!"
echo "=========================================="
if command -v curl >/dev/null 2>&1; then
  echo "🩺 /health: $(curl -fsS --max-time 3 "http://127.0.0.1:${PORT}/health" 2>/dev/null || echo unavailable)"
fi
docker ps --filter "name=$APP_NAME"

echo ""
echo "📜 Recent logs:"
docker logs --tail 15 "$APP_NAME"
