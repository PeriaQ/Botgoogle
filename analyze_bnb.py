#!/usr/bin/env python3
import json
import sys
from pathlib import Path

# Read BNB trades
dataset_file = Path(__file__).parent / "training_dataset.jsonl"
bnb_trades = []

with open(dataset_file, 'r') as f:
    for line in f:
        try:
            trade = json.loads(line.strip())
            if 'BNB' in trade.get('symbol', ''):
                bnb_trades.append(trade)
        except:
            pass

if not bnb_trades:
    print("No BNB trades found")
    sys.exit(0)

print(f"Total BNB trades: {len(bnb_trades)}")
print("=" * 80)

wins = [t for t in bnb_trades if t.get('outcome') == 'WIN']
losses = [t for t in bnb_trades if t.get('outcome') == 'LOSS']

wr = len(wins) * 100 / len(bnb_trades) if bnb_trades else 0
avg_win = sum([t.get('pnl', 0) for t in wins]) / len(wins) if wins else 0
avg_loss = sum([t.get('pnl', 0) for t in losses]) / len(losses) if losses else 0
total_pnl = sum([t.get('pnl', 0) for t in bnb_trades])

print(f"Winrate: {wr:.1f}% ({len(wins)}W / {len(losses)}L)")
print(f"Avg WIN: {avg_win:+.4f}")
print(f"Avg LOSS: {avg_loss:+.4f}")
print(f"Risk/Reward: {abs(avg_loss/avg_win):.2f}:1" if avg_win != 0 else "Risk/Reward: N/A")
print(f"Total PnL: {total_pnl:+.4f}")
print()

# Last 15 trades analysis
print("LAST 15 BNB TRADES:")
print("-" * 80)
print(f"{'#':<2} {'Outcome':<6} {'Side':<6} {'Entry':<10} {'Exit':<10} {'PnL':<8} {'Reason':<20}")
print("-" * 80)

for i, t in enumerate(bnb_trades[-15:], 1):
    outcome = t.get('outcome', 'N/A')
    side = t.get('side', 'N/A')
    entry = t.get('entry_price', 'N/A')
    exit_p = t.get('exit_price', 'N/A')
    pnl = t.get('pnl', 0)
    reason = t.get('exit_reason', t.get('close_reason', 'N/A'))[:18]
    
    if isinstance(entry, (int, float)):
        entry = f"{entry:.2f}"
    if isinstance(exit_p, (int, float)):
        exit_p = f"{exit_p:.2f}"
    
    print(f"{i:<2} {outcome:<6} {side:<6} {str(entry):<10} {str(exit_p):<10} {pnl:+7.4f} {reason:<20}")

print()
print("PROBLEM ANALYSIS:")
print("-" * 80)

# Analyze problems
if wr < 45:
    print(f"❌ WINRATE TOO LOW: {wr:.1f}% (should be ≥45%)")
    print("   → Entry signal validation needs improvement")
    print()

if abs(avg_loss) > abs(avg_win):
    print(f"❌ LOSSES LARGER THAN WINS: {avg_loss:.4f} vs {avg_win:.4f}")
    print("   → Stop loss is too wide or take profit too tight")
    print("   → Risk/Reward ratio is bad")
    print()

if total_pnl < 0:
    print(f"❌ NEGATIVE TOTAL PNL: {total_pnl:.4f}")
    print("   → Strategy is unprofitable on BNB")
    print()

# Check for patterns in losses
recent_outcomes = [t.get('outcome') for t in bnb_trades[-10:]]
consecutive_losses = 0
max_consecutive = 0
for outcome in recent_outcomes:
    if outcome == 'LOSS':
        consecutive_losses += 1
        max_consecutive = max(max_consecutive, consecutive_losses)
    else:
        consecutive_losses = 0

if max_consecutive >= 3:
    print(f"⚠️  HIGH CONSECUTIVE LOSSES: {max_consecutive} losses in a row")
    print("   → Recent trades are struggling, check market conditions")
    print()
