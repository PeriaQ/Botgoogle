#!/bin/bash
echo "=== TOP REJECT REASONS (last 200 scans) ==="
grep "AMR SCAN" /home/ubuntu/bot/bot.log | tail -200 | grep -oP 'rejects=\K[^|]+' | tr ',' '\n' | sort | uniq -c | sort -rn | head -20

echo ""
echo "=== FILTER THRESHOLDS IN CODE ==="
grep -n "rsi_htf\|tick_delta\|entry_not_valid\|waiting_retest\|score_too_low\|vwap.*chase\|VWAP.*chase\|trend_adx" /home/ubuntu/bot/trading_bot_v9_amr.py | grep -v "^.*#.*$" | head -50

echo ""
echo "=== CURRENT AMR SCAN REJECT COUNTS ==="
grep "AMR SCAN" /home/ubuntu/bot/bot.log | tail -50 | grep -oP 'rejects=\K.*' | tr ' ' '\n' | grep -v '^$' | sort | uniq -c | sort -rn | head -15

echo ""
echo "=== ENTRY_NOT_VALID details ==="
grep "entry_not_valid\|not_valid\|BOS.*BULL\|BOS.*BEAR" /home/ubuntu/bot/bot.log | tail -20
