#!/bin/bash

echo "===== CURRENT CONFIG ====="
cat /home/ubuntu/bot/.env | grep -E "AMR_MIN_SCORE|AMR_TREND_ADX_MIN|AMR_RSI_HTF|AMR_TRAILING|ATR_SL_MULT|RVOL_MIN|AMR_RISK|AMR_MAX_LOSS|AMR_USE_TRAILING|AMR_DYNAMIC_SL|LEVERAGE"

echo ""
echo "===== DATASET ANALYSIS (48h) ====="
python3 << 'EOF'
import json, time
from collections import defaultdict

DATASET_PATH = "/home/ubuntu/bot_runtime/binance_amr/training_dataset.jsonl"
two_days_ago = time.time() - (48 * 3600)

trades = []
with open(DATASET_PATH, "r") as f:
    for line in f:
        try:
            d = json.loads(line.strip())
            if float(d.get("ts", 0)) >= two_days_ago:
                trades.append(d)
        except:
            pass

print(f"\nTotal trades 48h: {len(trades)}")
if not trades:
    exit()

wins = sum(1 for t in trades if float(t.get("pnl", 0)) > 0)
losses = sum(1 for t in trades if float(t.get("pnl", 0)) <= 0)
total_pnl = sum(float(t.get("pnl", 0)) for t in trades)
avg_win = sum(float(t.get("pnl", 0)) for t in trades if float(t.get("pnl", 0)) > 0) / max(wins, 1)
avg_loss = sum(float(t.get("pnl", 0)) for t in trades if float(t.get("pnl", 0)) <= 0) / max(losses, 1)

print(f"WR: {wins}/{len(trades)} ({wins/len(trades)*100:.1f}%)")
print(f"Total PnL: {total_pnl:.2f}$")
print(f"Avg win: {avg_win:.2f}$ | Avg loss: {avg_loss:.2f}$")
print(f"Profit Factor (gross): {abs(avg_win * wins) / max(abs(avg_loss * losses), 0.0001):.2f}")

def stats(title, grouped):
    print(f"\n--- {title} ---")
    for k, v in sorted(grouped.items(), key=lambda x: x[1]['pnl']):
        tot = v['w'] + v['l']
        wr = v['w'] / tot * 100 if tot else 0
        print(f"  {str(k):20}: {tot:3} trades  WR:{wr:5.1f}%  PnL:{v['pnl']:7.3f}$")

by_side = defaultdict(lambda: {'w':0,'l':0,'pnl':0.0})
by_regime = defaultdict(lambda: {'w':0,'l':0,'pnl':0.0})
by_exit = defaultdict(lambda: {'w':0,'l':0,'pnl':0.0})
by_score = defaultdict(lambda: {'w':0,'l':0,'pnl':0.0})
by_adx = defaultdict(lambda: {'w':0,'l':0,'pnl':0.0})
by_hold = defaultdict(lambda: {'w':0,'l':0,'pnl':0.0})
by_entry = defaultdict(lambda: {'w':0,'l':0,'pnl':0.0})

for t in trades:
    pnl = float(t.get("pnl", 0))
    f = t.get("features", {})
    is_win = pnl > 0
    key = 'w' if is_win else 'l'

    side = t.get("side", "?")
    regime = t.get("regime", f.get("regime", "?"))
    exit_r = t.get("exit_reason", "?")
    score = int(f.get("amr_score", 0) // 10) * 10
    adx = int(f.get("amr_adx", 0) // 5) * 5
    hold = int(float(t.get("hold_minutes", 0)) // 20) * 20
    entry_type = f.get("amr_entry_type", "?")

    for d, k in [(by_side, side), (by_regime, regime), (by_exit, exit_r),
                 (by_score, f"{score}+"), (by_adx, f"{adx}-{adx+4}"),
                 (by_hold, f"{hold}-{hold+19}min"), (by_entry, entry_type)]:
        d[k][key] += 1
        d[k]['pnl'] += pnl

stats("By SIDE", by_side)
stats("By REGIME", by_regime)
stats("By EXIT REASON", by_exit)
stats("By SCORE", by_score)
stats("By ADX", by_adx)
stats("By HOLD TIME (min)", by_hold)
stats("By ENTRY TYPE", by_entry)

# Extra: avg hold time for wins vs losses
win_holds = [float(t.get("hold_minutes", 0)) for t in trades if float(t.get("pnl", 0)) > 0]
loss_holds = [float(t.get("hold_minutes", 0)) for t in trades if float(t.get("pnl", 0)) <= 0]
print(f"\n--- HOLD TIME ---")
print(f"  Avg hold wins: {sum(win_holds)/max(len(win_holds),1):.0f} min")
print(f"  Avg hold losses: {sum(loss_holds)/max(len(loss_holds),1):.0f} min")

# pnl_r analysis
win_r = [float(t.get("pnl_r", 0)) for t in trades if float(t.get("pnl", 0)) > 0]
loss_r = [float(t.get("pnl_r", 0)) for t in trades if float(t.get("pnl", 0)) <= 0]
print(f"\n--- RISK/REWARD (R) ---")
print(f"  Avg R win: {sum(win_r)/max(len(win_r),1):.2f}R")
print(f"  Avg R loss: {sum(loss_r)/max(len(loss_r),1):.2f}R")
EOF
