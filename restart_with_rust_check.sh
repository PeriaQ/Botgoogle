#!/bin/bash
# Fix: ensure stubs are always in bot dir before start
cp /home/ubuntu/bot/rust_exec_service/python_gen/execution_pb2.py /home/ubuntu/bot/ 2>/dev/null
cp /home/ubuntu/bot/rust_exec_service/python_gen/execution_pb2_grpc.py /home/ubuntu/bot/ 2>/dev/null

cd /home/ubuntu/bot

# Stop existing bot
BOT_PID=$(cat bot.pid 2>/dev/null)
if [ -n "$BOT_PID" ]; then
    kill "$BOT_PID" 2>/dev/null
    echo "Stopped old bot PID=$BOT_PID"
fi
pkill -f trading_bot_v9_amr.py 2>/dev/null
sleep 2

# Find log path
LOG_PATH="bot.log"
if [ -L "bot.log" ]; then
    LOG_PATH=$(readlink -f bot.log)
fi

# Start bot
source venv/bin/activate
nohup python -u trading_bot_v9_amr.py >> "$LOG_PATH" 2>&1 &
NEW_PID=$!
echo $NEW_PID > bot.pid
echo "Bot started PID=$NEW_PID"

sleep 6
echo "=== Settings loaded ==="
grep -E "AMR_RSI_HTF|AMR_TREND_ADX|Min score|RVOL" "$LOG_PATH" | tail -10
echo "=== Rust status ==="
grep -i "rust\|shadow\|grpc" "$LOG_PATH" | grep -v "08:50\|11:11\|12:14\|12:40\|12:50" | tail -5
echo "=== Bot alive ==="
ps -p $NEW_PID -o pid,stat,comm 2>/dev/null || echo "DEAD"
