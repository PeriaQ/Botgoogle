#!/bin/bash
# Останавливаем ЛЮБОЙ запущенный бот перед рестартом
pkill -f "trading_bot_" 2>/dev/null
sleep 2
cd /home/ubuntu/bot
nohup ./venv/bin/python -u trading_bot_v9_amr.py >> bot.log 2>&1 &
echo $! > .bot.pid
sleep 5
echo "=== Bot PID: $(cat .bot.pid) ==="
echo "=== Last log lines ==="
tail -10 bot.log
