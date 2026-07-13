#!/bin/bash
# start.sh — запуск бота и дашборда
# Использование:
#   ./start.sh          — запустить всё
#   ./start.sh bot      — только бот
#   ./start.sh ui       — только дашборд
#   ./start.sh stop     — остановить всё

set -e

BOT_SCRIPT="trading_bot_v9_amr.py"
WEBUI_SCRIPT="Webui.py"
BOT_LOG="bot.log"
UI_LOG="webui.log"
BOT_PID_FILE="bot.pid"
UI_PID_FILE=".webui.pid"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
if [ -x "$SCRIPT_DIR/venv/bin/python" ]; then
    PYTHON_BIN="$SCRIPT_DIR/venv/bin/python"
    PIP_BIN="$SCRIPT_DIR/venv/bin/pip"
else
    PYTHON_BIN="python3"
    PIP_BIN="pip"
fi

# Цвета
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

log() { echo -e "${GREEN}[$(date '+%H:%M:%S')]${NC} $1"; }
warn() { echo -e "${YELLOW}[$(date '+%H:%M:%S')]${NC} $1"; }
err() { echo -e "${RED}[$(date '+%H:%M:%S')]${NC} $1"; }

get_ui_port() {
    if [ -f ".env" ]; then
        local env_port
        env_port=$(grep -E '^WEBUI_PORT=' .env 2>/dev/null | tail -n 1 | cut -d= -f2-)
        if [ -n "$env_port" ]; then
            echo "$env_port"
            return
        fi
    fi
    echo "8080"
}

is_pid_alive() {
    local pid="$1"
    [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null
}

find_ui_pids() {
    pgrep -f "python(3)? .*${WEBUI_SCRIPT}" 2>/dev/null || true
}

is_ui_port_listening() {
    local port="$1"
    ss -ltn "( sport = :$port )" 2>/dev/null | grep -q ":$port"
}

stop_ui_processes() {
    local pids=()
    local pid

    if [ -f "$UI_PID_FILE" ]; then
        pid=$(cat "$UI_PID_FILE" 2>/dev/null || true)
        if [ -n "$pid" ]; then
            pids+=("$pid")
        fi
    fi

    while IFS= read -r pid; do
        [ -n "$pid" ] && pids+=("$pid")
    done < <(find_ui_pids)

    if [ ${#pids[@]} -eq 0 ]; then
        rm -f "$UI_PID_FILE"
        return 0
    fi

    mapfile -t pids < <(printf '%s\n' "${pids[@]}" | awk 'NF && !seen[$0]++')

    for pid in "${pids[@]}"; do
        if is_pid_alive "$pid"; then
            kill -TERM "$pid" 2>/dev/null || true
        fi
    done

    for _ in $(seq 1 20); do
        local alive=0
        for pid in "${pids[@]}"; do
            if is_pid_alive "$pid"; then
                alive=1
                break
            fi
        done
        [ "$alive" -eq 0 ] && break
        sleep 0.5
    done

    for pid in "${pids[@]}"; do
        if is_pid_alive "$pid"; then
            kill -KILL "$pid" 2>/dev/null || true
        fi
    done

    rm -f "$UI_PID_FILE"
}

check_python() {
    if ! command -v "$PYTHON_BIN" &> /dev/null; then
        err "Python не найден: $PYTHON_BIN"
        exit 1
    fi
    log "Python: $($PYTHON_BIN --version) ($PYTHON_BIN)"
}

check_env() {
    if [ ! -f ".env" ]; then
        err ".env файл не найден!"
        err "Скопируй .env.example → .env и заполни API ключи"
        exit 1
    fi
    # Проверяем API ключи
    set -a
    source .env 2>/dev/null || true
    set +a
    if [ -z "$API_KEY" ] || [ "$API_KEY" = "your_binance_api_key_here" ]; then
        warn "⚠️  API_KEY не заполнен — бот запустится в демо-режиме"
    fi
}

install_deps() {
    log "Проверяем зависимости..."
    "$PIP_BIN" install -q -r requirements.txt 2>/dev/null || \
    "$PYTHON_BIN" -m pip install -q -r requirements.txt 2>/dev/null || true
}

start_bot() {
    # Убиваем ЛЮБОЙ запущенный бот (trading_bot_*.py) — только один бот одновременно
    local any_bot_pids
    any_bot_pids=$(pgrep -f "python(3)? .*trading_bot_" 2>/dev/null || true)
    if [ -n "$any_bot_pids" ]; then
        warn "Найден запущенный бот (PID: $any_bot_pids) — останавливаем..."
        echo "$any_bot_pids" | xargs kill -TERM 2>/dev/null || true
        sleep 2
        # Принудительно добиваем если не остановился
        any_bot_pids=$(pgrep -f "python(3)? .*trading_bot_" 2>/dev/null || true)
        [ -n "$any_bot_pids" ] && echo "$any_bot_pids" | xargs kill -KILL 2>/dev/null || true
        sleep 1
        warn "Предыдущий бот остановлен"
    fi
    rm -f "$BOT_PID_FILE"
    log "Запускаем бот: $BOT_SCRIPT"
    LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2 nohup "$PYTHON_BIN" -u "$BOT_SCRIPT" >> "$BOT_LOG" 2>&1 &
    echo $! > "$BOT_PID_FILE"
    log "Бот запущен (PID $!), лог: $BOT_LOG"
}

start_ui() {
    local port
    local existing_pids
    port=$(get_ui_port)
    existing_pids=$(find_ui_pids)

    if [ -f "$UI_PID_FILE" ] && is_pid_alive "$(cat "$UI_PID_FILE" 2>/dev/null || true)" && [ -n "$existing_pids" ] && is_ui_port_listening "$port"; then
        warn "Дашборд уже запущен (PID $(cat "$UI_PID_FILE")) → http://localhost:$port"
        return
    fi

    if [ -f "$UI_PID_FILE" ] || [ -n "$existing_pids" ] || is_ui_port_listening "$port"; then
        warn "Найдены старые процессы дашборда или stale PID. Выполняем очистку..."
        stop_ui_processes
        sleep 1
    fi

    log "Запускаем дашборд: $WEBUI_SCRIPT"
    nohup "$PYTHON_BIN" "$WEBUI_SCRIPT" >> "$UI_LOG" 2>&1 < /dev/null &
    local ui_pid=$!
    echo "$ui_pid" > "$UI_PID_FILE"

    for _ in $(seq 1 30); do
        if is_pid_alive "$ui_pid" && is_ui_port_listening "$port"; then
            log "Дашборд запущен (PID $ui_pid) → http://localhost:$port"
            return
        fi
        sleep 1
    done

    err "Дашборд не смог стартовать на порту $port"
    tail -n 20 "$UI_LOG" || true
    return 1
}

stop_ui() {
    local had_ui=0
    if [ -f "$UI_PID_FILE" ] || [ -n "$(find_ui_pids)" ]; then
        had_ui=1
        stop_ui_processes
        log "Дашборд остановлен"
    fi
    if [ "$had_ui" -eq 0 ]; then
        warn "Дашборд не запущен"
    fi
}

stop_all() {
    # Убиваем все процессы бота (не только из PID-файла)
    local bot_pids
    bot_pids=$(pgrep -f "python(3)? .*${BOT_SCRIPT}" 2>/dev/null || true)
    if [ -n "$bot_pids" ]; then
        echo "$bot_pids" | xargs kill -TERM 2>/dev/null || true
        sleep 1
        # Принудительно добиваем оставшихся
        bot_pids=$(pgrep -f "python(3)? .*${BOT_SCRIPT}" 2>/dev/null || true)
        [ -n "$bot_pids" ] && echo "$bot_pids" | xargs kill -KILL 2>/dev/null || true
        log "Бот остановлен (PID: $(echo $bot_pids | tr '\n' ' '))"
    else
        warn "Бот не запущен"
    fi
    rm -f "$BOT_PID_FILE"
    stop_ui
}

status() {
    echo ""
    echo "=== Статус ==="
    if [ -f "$BOT_PID_FILE" ] && kill -0 $(cat "$BOT_PID_FILE") 2>/dev/null; then
        echo -e "Бот:      ${GREEN}ЗАПУЩЕН${NC} (PID $(cat $BOT_PID_FILE))"
    else
        echo -e "Бот:      ${RED}ОСТАНОВЛЕН${NC}"
    fi
    local ui_pid
    local ui_port
    ui_port=$(get_ui_port)
    ui_pid=$(cat "$UI_PID_FILE" 2>/dev/null || true)
    if [ -n "$ui_pid" ] && is_pid_alive "$ui_pid"; then
        echo -e "Дашборд:  ${GREEN}ЗАПУЩЕН${NC} (PID $ui_pid) → http://localhost:${ui_port}"
    elif [ -n "$(find_ui_pids)" ]; then
        echo -e "Дашборд:  ${YELLOW}НАЙДЕН ВНЕ PID-ФАЙЛА${NC} (PID $(find_ui_pids | head -n 1)) → http://localhost:${ui_port}"
    else
        echo -e "Дашборд:  ${RED}ОСТАНОВЛЕН${NC}"
    fi
    echo ""
}

# ── Main ──
case "${1:-all}" in
    all)
        check_python
        check_env
        start_bot
        sleep 1
        start_ui
        status
        ;;
    bot)
        check_python
        check_env
        start_bot
        ;;
    ui)
        check_python
        start_ui
        ;;
    stop)
        stop_all
        ;;
    status)
        status
        ;;
    restart)
        stop_all
        sleep 2
        check_python
        check_env
        start_bot
        sleep 1
        start_ui
        status
        ;;
    logs)
        tail -f "$BOT_LOG"
        ;;
    *)
        echo "Использование: ./start.sh [all|bot|ui|stop|status|restart|logs]"
        ;;
esac
