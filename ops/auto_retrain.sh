#!/bin/bash
cd /home/ubuntu/bot
echo "=== [$(date)] Starting Auto-Retrain ==="

# Backup current model
cp signal_model.pkl signal_model.pkl.bak_$(date +%Y%m%d_%H%M%S)

# Run training
/home/ubuntu/bot/venv/bin/python train_ml.py

# Restart bot safely
echo "Killing old bot instance..."
pkill -f trading_bot_v9_amr.py
sleep 3
echo "Starting bot..."
./ops/amr_runtime.sh start-bot

echo "=== [$(date)] Auto-Retrain Finished ==="
