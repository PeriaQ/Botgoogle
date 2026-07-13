#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PY="${PYTHON:-$ROOT_DIR/venv/bin/python}"
if [ ! -x "$PY" ]; then
  PY="python3"
fi

BOT_SCRIPT="trading_bot_v9_amr.py"
DASH_SCRIPT="Webui.py"
WATCHDOG_SCRIPT="production_watchdog.py"
RUST_BIN="$ROOT_DIR/rust_exec_service/target/release/rust_exec_service"

usage() {
  cat <<'EOF'
Usage: ops/amr_runtime.sh <command>

Commands:
  status          Show bot/dashboard/watchdog/rust pids and production health.
  start           Start rust sidecar, bot, dashboard, and watchdog if missing.
  start-bot       Start only the AMR bot if missing.
  start-dashboard Start only the dashboard if missing.
  start-watchdog  Start only production watchdog if missing.
  start-rust      Start only Rust shadow sidecar if missing.
  stop-watchdog   Stop production watchdog.
  stop-dashboard  Stop dashboard.
  stop-rust       Stop Rust shadow sidecar.
  stop-bot-safe   Stop bot only when there are no local positions.
  preflight       Run AWS/local production preflight.
EOF
}

pids_for_script() {
  local script="$1"
  for proc in /proc/[0-9]*; do
    [ -r "$proc/cmdline" ] || continue
    local pid arg base cwd
    pid="${proc##*/}"
    cwd="$(readlink -f "$proc/cwd" 2>/dev/null || true)"
    [ "$cwd" = "$ROOT_DIR" ] || continue
    while IFS= read -r -d '' arg; do
      base="${arg##*/}"
      if [ "$base" = "$script" ]; then
        echo "$pid"
        break
      fi
    done < "$proc/cmdline"
  done | sort -n | uniq
}

pids_for_rust() {
  for proc in /proc/[0-9]*; do
    [ -r "$proc/exe" ] || continue
    local pid exe
    pid="${proc##*/}"
    exe="$(readlink -f "$proc/exe" 2>/dev/null || true)"
    [ "$exe" = "$RUST_BIN" ] && echo "$pid"
  done | sort -n | uniq
}

load_dotenv_exports() {
  if [ -f "$ROOT_DIR/.env" ]; then
    set -a
    # shellcheck disable=SC1091
    source "$ROOT_DIR/.env"
    set +a
  fi
}

start_python_once() {
  local script="$1"
  local log_file="$2"
  local pid_file="$3"
  mapfile -t pids < <(pids_for_script "$script")
  if [ "${#pids[@]}" -gt 0 ]; then
    echo "$script already running: ${pids[*]}"
    return
  fi
  load_dotenv_exports
  if command -v setsid >/dev/null 2>&1; then
    setsid nohup "$PY" -u "$script" >> "$log_file" 2>&1 < /dev/null &
  else
    nohup "$PY" -u "$script" >> "$log_file" 2>&1 < /dev/null &
  fi
  echo $! > "$pid_file"
  echo "started $script pid=$!"
}

start_rust_once() {
  mapfile -t pids < <(pids_for_rust)
  if [ "${#pids[@]}" -gt 0 ]; then
    echo "rust_exec_service already running: ${pids[*]}"
    return
  fi
  ./start_rust_exec.sh
}

wait_health_noncritical() {
  local deadline
  deadline=$((SECONDS + 150))
  while [ "$SECONDS" -lt "$deadline" ]; do
    "$PY" production_health.py >/tmp/amr_runtime_health.json 2>/tmp/amr_runtime_health.err || rc=$?
    rc="${rc:-0}"
    if [ "$rc" -lt 2 ]; then
      echo "health is non-critical"
      return 0
    fi
    echo "waiting for non-critical health..."
    sleep 5
    rc=0
  done
  echo "health is still critical after wait"
  cat /tmp/amr_runtime_health.json 2>/dev/null || true
  return 2
}

stop_pids() {
  local label="$1"
  shift
  local pids=("$@")
  if [ "${#pids[@]}" -eq 0 ]; then
    echo "$label not running"
    return
  fi
  echo "stopping $label: ${pids[*]}"
  kill "${pids[@]}" 2>/dev/null || true
}

local_position_count() {
  "$PY" - <<'PY'
import json
try:
    data=json.load(open("positions_state.json", encoding="utf-8"))
except Exception:
    print(0)
else:
    print(sum(1 for p in data.values() if isinstance(p, dict) and p.get("side") and not p.get("_closing")))
PY
}

status() {
  echo "root=$ROOT_DIR"
  echo "python=$PY"
  echo "--- pids ---"
  echo "bot:       $(pids_for_script "$BOT_SCRIPT" | tr '\n' ' ')"
  echo "dashboard: $(pids_for_script "$DASH_SCRIPT" | tr '\n' ' ')"
  echo "watchdog:  $(pids_for_script "$WATCHDOG_SCRIPT" | tr '\n' ' ')"
  echo "rust:      $(pids_for_rust | tr '\n' ' ')"
  echo "--- health ---"
  "$PY" production_health.py || true
}

cmd="${1:-}"
case "$cmd" in
  status)
    status
    ;;
  start)
    start_rust_once
    start_python_once "$BOT_SCRIPT" bot.log bot.pid
    start_python_once "$DASH_SCRIPT" webui.log dashboard.pid
    wait_health_noncritical || true
    start_python_once "$WATCHDOG_SCRIPT" production_watchdog.log production_watchdog.pid
    status
    ;;
  start-bot)
    start_python_once "$BOT_SCRIPT" bot.log bot.pid
    ;;
  start-dashboard)
    start_python_once "$DASH_SCRIPT" webui.log dashboard.pid
    ;;
  start-watchdog)
    start_python_once "$WATCHDOG_SCRIPT" production_watchdog.log production_watchdog.pid
    ;;
  start-rust)
    start_rust_once
    ;;
  stop-watchdog)
    mapfile -t pids < <(pids_for_script "$WATCHDOG_SCRIPT")
    stop_pids watchdog "${pids[@]}"
    ;;
  stop-dashboard)
    mapfile -t pids < <(pids_for_script "$DASH_SCRIPT")
    stop_pids dashboard "${pids[@]}"
    ;;
  stop-rust)
    mapfile -t pids < <(pids_for_rust)
    stop_pids rust "${pids[@]}"
    ;;
  stop-bot-safe)
    count="$(local_position_count)"
    if [ "$count" != "0" ]; then
      echo "Refusing to stop bot: local open positions=$count. Close/handoff positions first."
      exit 2
    fi
    mapfile -t pids < <(pids_for_script "$BOT_SCRIPT")
    stop_pids bot "${pids[@]}"
    ;;
  preflight)
    "$PY" ops/aws_preflight.py
    ;;
  ""|-h|--help|help)
    usage
    ;;
  *)
    echo "Unknown command: $cmd" >&2
    usage >&2
    exit 2
    ;;
esac
