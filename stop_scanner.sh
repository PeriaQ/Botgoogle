#!/bin/bash
# stop_scanner.sh — остановка DEX/CEX Spread Scanner

SCANNER_SCRIPT="dex_cex_scanner.py"
SCANNER_PID_FILE=".scanner.pid"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

is_pid_alive() {
    local pid="$1"
    [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null
}

PID=""
if [ -f "$SCANNER_PID_FILE" ]; then
    PID=$(cat "$SCANNER_PID_FILE" 2>/dev/null || true)
fi

# Если PID файла нет или процесс неактивен, ищем pgrep-ом
if [ -z "$PID" ] || ! is_pid_alive "$PID"; then
    PID=$(pgrep -f "python(3)? .*[^_]${SCANNER_SCRIPT}" 2>/dev/null || true)
fi

if [ -z "$PID" ]; then
    echo -e "\033[1;33m[WARNING]\033[0m Сканер не запущен"
    rm -f "$SCANNER_PID_FILE"
    exit 0
fi

echo -e "\033[0;32m[INFO]\033[0m Останавливаем сканер спредов (PID $PID)..."
kill -TERM "$PID" 2>/dev/null || true

# Ожидание остановки
for _ in $(seq 1 10); do
    if ! is_pid_alive "$PID"; then
        break
    fi
    sleep 0.5
done

# Если все еще активен, убиваем жестко
if is_pid_alive "$PID"; then
    echo -e "\033[1;33m[WARNING]\033[0m Сканер не ответил на сигнал завершения. Убиваем принудительно..."
    kill -KILL "$PID" 2>/dev/null || true
fi

rm -f "$SCANNER_PID_FILE"
echo -e "\033[0;32m[INFO]\033[0m Сканер успешно остановлен"
