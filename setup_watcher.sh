#!/bin/bash
BOT_DIR="/home/ubuntu/bot"
cd $BOT_DIR

# Backup strict env
cp .env .env.strict

# Loosen settings
sed -i 's/^AMR_BLOCK_TREND_VWAP_CHASE=.*/AMR_BLOCK_TREND_VWAP_CHASE=false/' .env
sed -i 's/^AMR_BLOCK_SHORT_VWAP_RECLAIM=.*/AMR_BLOCK_SHORT_VWAP_RECLAIM=false/' .env
sed -i 's/^AMR_BLOCK_SHORT_MICRO_BULL=.*/AMR_BLOCK_SHORT_MICRO_BULL=false/' .env
sed -i 's/^AMR_BLOCK_FADED_LONG_MOMENTUM=.*/AMR_BLOCK_FADED_LONG_MOMENTUM=false/' .env
sed -i 's/^AMR_BLOCK_BEARISH_STRUCTURE_LONG=.*/AMR_BLOCK_BEARISH_STRUCTURE_LONG=false/' .env

echo "Settings loosened."

# Restart bot
./Start.sh restart

# Start watcher in background
nohup bash -c '
    tail -n 0 -F /home/ubuntu/bot/bot.log | while read line; do
        if echo "$line" | grep -q -E "Successfully opened trade|Order placed"; then
            echo "TRADE DETECTED! Restoring settings..." >> /home/ubuntu/bot/watcher.log
            cp /home/ubuntu/bot/.env.strict /home/ubuntu/bot/.env
            cd /home/ubuntu/bot && ./Start.sh restart
            echo "Settings restored and bot restarted." >> /home/ubuntu/bot/watcher.log
            break
        fi
    done
' > /home/ubuntu/bot/watcher.log 2>&1 &

echo "Watcher started in background. It will automatically revert .env and restart bot on first trade."
