#!/bin/bash
# start_scanner.sh — запуск DEX/CEX Spread Scanner в фоновом режиме

SCANNER_SCRIPT="dex_cex_scanner.py"
SCANNER_LOG="scanner.log"
SCANNER_PID_FILE=".scanner.pid"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

if [ -x "$SCRIPT_DIR/venv/bin/python" ]; then
    PYTHON_BIN="$SCRIPT_DIR/venv/bin/python"
else
    PYTHON_BIN="python3"
fi

is_pid_alive() {
    local pid="$1"
    [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null
}

if [ -f "$SCANNER_PID_FILE" ]; then
    PID=$(cat "$SCANNER_PID_FILE" 2>/dev/null || true)
    if [ -n "$PID" ] && is_pid_alive "$PID"; then
        echo -e "\033[1;33m[WARNING]\033[0m Сканер уже запущен (PID $PID)"
        exit 0
    fi
fi

# Проверка, не запущен ли процесс сканера отдельно
EXISTING_PID=$(pgrep -f "python(3)? .*[^_]${SCANNER_SCRIPT}" 2>/dev/null || true)
if [ -n "$EXISTING_PID" ]; then
    echo -e "\033[1;33m[WARNING]\033[0m Обнаружен запущенный сканер (PID $EXISTING_PID), записываем его PID"
    echo "$EXISTING_PID" > "$SCANNER_PID_FILE"
    exit 0
fi

echo -e "\033[0;32m[INFO]\033[0m Запускаем сканер спредов..."
nohup "$PYTHON_BIN" -u "$SCANNER_SCRIPT" >> "$SCANNER_LOG" 2>&1 &
echo $! > "$SCANNER_PID_FILE"
echo -e "\033[0;32m[INFO]\033[0m Сканер запущен (PID $!), лог: $SCANNER_LOG"
