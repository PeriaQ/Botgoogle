#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET="${BOT_RUNTIME_DIR:-${1:-$ROOT_DIR/runtime/binance_amr}}"

HOT_FILES=(
  bot.log
  webui.log
  dashboard.log
  production_watchdog.log
  production_watchdog.jsonl
  amr_shadow_signals.jsonl
  near_signals.jsonl
  equity_curve.jsonl
  amr_state_audit.jsonl
  amr_universe_audit.jsonl
  amr_reconciliation_audit.jsonl
  training_dataset.jsonl
  webui_history.jsonl
)

HOT_DIRS=(
  state_backups
)

mkdir -p "$TARGET"
cd "$ROOT_DIR"

move_or_link_file() {
  local name="$1"
  local dest="$TARGET/$name"
  if [ -L "$name" ]; then
    local current
    current="$(readlink "$name" || true)"
    if [ "$current" = "$dest" ]; then
      return
    fi
    if [ -e "$name" ]; then
      mkdir -p "$(dirname "$dest")"
      cp -aL "$name" "$dest" 2>/dev/null || true
    fi
    rm -f "$name"
  elif [ -e "$name" ]; then
    if [ ! -e "$dest" ]; then
      mv "$name" "$dest"
    else
      local stamp
      stamp="$(date +%Y%m%d_%H%M%S)"
      mv "$name" "$TARGET/${name}.local_before_link_${stamp}"
    fi
  else
    : > "$dest"
  fi
  ln -s "$dest" "$name"
}

move_or_link_dir() {
  local name="$1"
  local dest="$TARGET/$name"
  if [ -L "$name" ]; then
    local current
    current="$(readlink "$name" || true)"
    if [ "$current" = "$dest" ]; then
      return
    fi
    rm -f "$name"
  elif [ -d "$name" ]; then
    if [ ! -d "$dest" ]; then
      mv "$name" "$dest"
    else
      local stamp
      stamp="$(date +%Y%m%d_%H%M%S)"
      mv "$name" "$TARGET/${name}.local_before_link_${stamp}"
    fi
  fi
  mkdir -p "$dest"
  ln -s "$dest" "$name"
}

for file in "${HOT_FILES[@]}"; do
  move_or_link_file "$file"
done

for dir in "${HOT_DIRS[@]}"; do
  move_or_link_dir "$dir"
done

echo "Runtime storage prepared: $TARGET"
for file in "${HOT_FILES[@]}"; do
  printf '%-34s -> %s\n' "$file" "$(readlink "$file")"
done
for dir in "${HOT_DIRS[@]}"; do
  printf '%-34s -> %s\n' "$dir" "$(readlink "$dir")"
done

