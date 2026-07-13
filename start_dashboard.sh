#!/bin/bash
# start_dashboard.sh — Market Scanner Dashboard on port 8081
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

PID_FILE=".dashboard.pid"
LOG_FILE="market_dashboard.log"

# Знайти python
if [ -x "$SCRIPT_DIR/venv/bin/python" ]; then
    PYTHON="$SCRIPT_DIR/venv/bin/python"
elif [ -x "$SCRIPT_DIR/.venv/bin/python3" ]; then
    PYTHON="$SCRIPT_DIR/.venv/bin/python3"
else
    PYTHON="python3"
fi

# Зупинити стару копію якщо є
if [ -f "$PID_FILE" ]; then
    OLD_PID=$(cat "$PID_FILE" 2>/dev/null)
    if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
        echo "Stopping old dashboard (PID $OLD_PID)..."
        kill "$OLD_PID" 2>/dev/null || true
        sleep 1
    fi
fi

# Перевірити порт
if ss -tlnp 2>/dev/null | grep -q ':8081 '; then
    echo "WARNING: Port 8081 is already in use!"
    ss -tlnp | grep ':8081'
    exit 1
fi

echo "Starting Market Scanner Dashboard on port 8081..."
nohup "$PYTHON" market_dashboard.py >> "$LOG_FILE" 2>&1 &
DASH_PID=$!
echo "$DASH_PID" > "$PID_FILE"
sleep 1
if kill -0 "$DASH_PID" 2>/dev/null; then
    echo "Dashboard running: PID=$DASH_PID"
    echo "URL: http://$(hostname -I | awk '{print $1}'):8081"
else
    echo "ERROR: Dashboard failed to start! Check $LOG_FILE"
    cat "$LOG_FILE" | tail -20
    exit 1
fi
