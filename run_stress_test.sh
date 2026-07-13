#!/bin/bash
cd /home/vpiro/bot

# Backup original .env
cp .env .env.prod.bak

# Create stress test .env
cp .env .env.stress
sed -i 's/^AMR_FORCE_PAPER=.*/AMR_FORCE_PAPER=true/' .env.stress
sed -i 's/^AMR_LOSS_PAUSE_MIN=.*/AMR_LOSS_PAUSE_MIN=0/' .env.stress
sed -i 's/^AMR_POST_WIN_COOLDOWN_MIN=.*/AMR_POST_WIN_COOLDOWN_MIN=0/' .env.stress
sed -i 's/^AMR_ENTRY_COOLDOWN_MIN=.*/AMR_ENTRY_COOLDOWN_MIN=0/' .env.stress
sed -i 's/^AMR_MIN_SCORE=.*/AMR_MIN_SCORE=0/' .env.stress
sed -i 's/^AMR_RVOL_MIN=.*/AMR_RVOL_MIN=0.0/' .env.stress
sed -i 's/^RSI_LONG=.*/RSI_LONG=100/' .env.stress
sed -i 's/^RSI_SHORT=.*/RSI_SHORT=0/' .env.stress
sed -i 's/^AMR_ALLOW_NEUTRAL_TEST=.*/AMR_ALLOW_NEUTRAL_TEST=true/' .env.stress
sed -i 's/^AMR_BLOCK_COUNTER_TREND=.*/AMR_BLOCK_COUNTER_TREND=false/' .env.stress
sed -i 's/^AMR_TICK_DELTA_CONTRA_BLOCK=.*/AMR_TICK_DELTA_CONTRA_BLOCK=false/' .env.stress
sed -i 's/^AMR_BLOCK_SHORT_MICRO_BULL=.*/AMR_BLOCK_SHORT_MICRO_BULL=false/' .env.stress
sed -i 's/^AMR_WAITING_RETEST_ENABLED=.*/AMR_WAITING_RETEST_ENABLED=false/' .env.stress
sed -i 's/^ENTRY_DETECTOR_MIN_SCORE=.*/ENTRY_DETECTOR_MIN_SCORE=0/' .env.stress
sed -i 's/^DAILY_LOSS_LIMIT=.*/DAILY_LOSS_LIMIT=1000.0/' .env.stress

# In case they weren't matched because they are missing or formatted differently, let's append them:
echo "AMR_FORCE_PAPER=true" >> .env.stress
echo "AMR_LOSS_PAUSE_MIN=0" >> .env.stress
echo "AMR_POST_WIN_COOLDOWN_MIN=0" >> .env.stress
echo "AMR_ENTRY_COOLDOWN_MIN=0" >> .env.stress
echo "AMR_MIN_SCORE=0" >> .env.stress
echo "AMR_RVOL_MIN=0.0" >> .env.stress
echo "RSI_LONG=100" >> .env.stress
echo "RSI_SHORT=0" >> .env.stress
echo "AMR_ALLOW_NEUTRAL_TEST=true" >> .env.stress
echo "AMR_BLOCK_COUNTER_TREND=false" >> .env.stress
echo "AMR_TICK_DELTA_CONTRA_BLOCK=false" >> .env.stress
echo "AMR_BLOCK_SHORT_MICRO_BULL=false" >> .env.stress
echo "AMR_WAITING_RETEST_ENABLED=false" >> .env.stress
echo "ENTRY_DETECTOR_MIN_SCORE=0" >> .env.stress

# Swap in the stress config
cp .env.stress .env

# Run the bot in the background
source .venv/bin/activate
python3 trading_bot_v9_amr.py > stress_test.log 2>&1 &
echo $! > .stress_bot.pid
echo "Stress test started with PID $(cat .stress_bot.pid)"
