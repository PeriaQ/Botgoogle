#!/bin/bash
pkill -f trading_bot_v9_amr.py
pkill -f webui_dashboard.py
sleep 1
cd /home/ubuntu/bot
nohup /home/ubuntu/bot/venv/bin/python3 /home/ubuntu/bot/trading_bot_v9_amr.py > /home/ubuntu/bot/bot.log 2>&1 &
echo $! > /home/ubuntu/bot/bot.pid
nohup /home/ubuntu/bot/venv/bin/python3 /home/ubuntu/bot/webui_dashboard.py > /home/ubuntu/bot/dashboard.log 2>&1 &
