#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

INCLUDE_ENV=false
for arg in "$@"; do
  case "$arg" in
    --include-env) INCLUDE_ENV=true ;;
    -h|--help)
      cat <<'EOF'
Usage: ops/make_aws_bundle.sh [--include-env]

Creates /tmp/amr_bot_YYYYmmdd_HHMMSS.tar.gz.
By default .env is excluded. Use --include-env only when transferring securely.
EOF
      exit 0
      ;;
  esac
done

stamp="$(date +%Y%m%d_%H%M%S)"
out="/tmp/amr_bot_${stamp}.tar.gz"
exclude_env=(--exclude='./.env' --exclude='./.env.bak*')
if [ "$INCLUDE_ENV" = true ]; then
  exclude_env=()
fi

tar \
  --exclude='./.git' \
  --exclude='./venv' \
  --exclude='./__pycache__' \
  --exclude='./.codex_tmp' \
  --exclude='./rust_exec_service/target' \
  --exclude='./runtime' \
  --exclude='./*.pid' \
  --exclude='./*.lock' \
  --exclude='./*.log' \
  --exclude='./*.jsonl' \
  --exclude='./state_backups' \
  "${exclude_env[@]}" \
  -czf "$out" .

echo "$out"
echo "Created AWS bundle. include_env=$INCLUDE_ENV"

