#!/bin/bash
PID_FILE="$(dirname "${BASH_SOURCE[0]}")/.dashboard.pid"
if [ -f "$PID_FILE" ]; then
    PID=$(cat "$PID_FILE")
    if kill -0 "$PID" 2>/dev/null; then
        kill "$PID"
        echo "Dashboard stopped (PID $PID)"
    else
        echo "Dashboard was not running"
    fi
    rm -f "$PID_FILE"
else
    # Fallback: шукаємо процес
    pkill -f "market_dashboard.py" && echo "Dashboard stopped" || echo "Dashboard not found"
fi
