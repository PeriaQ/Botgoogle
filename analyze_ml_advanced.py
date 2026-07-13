import json
from collections import defaultdict

filename = 'training_dataset.jsonl'
trades = []

try:
    with open(filename, 'r', encoding='utf-8') as f:
        for line in f:
            if not line.strip():
                continue
            try:
                trades.append(json.loads(line))
            except:
                pass
except Exception as e:
    exit(1)

valid_trades = [t for t in trades if 'net_pnl' in t or 'pnl' in t]

by_score = defaultdict(lambda: {'wins': 0, 'losses': 0, 'pnl': 0.0})
by_regime = defaultdict(lambda: {'wins': 0, 'losses': 0, 'pnl': 0.0})

for t in valid_trades:
    net = float(t.get('net_pnl', t.get('pnl', 0)))
    score = t.get('score_bucket', 'unknown')
    regime = t.get('regime', 'unknown')
    
    if net > 0:
        by_score[score]['wins'] += 1
        by_regime[regime]['wins'] += 1
    else:
        by_score[score]['losses'] += 1
        by_regime[regime]['losses'] += 1
        
    by_score[score]['pnl'] += net
    by_regime[regime]['pnl'] += net

print("--- Performance by Score ---")
for s in sorted(by_score.keys()):
    w = by_score[s]['wins']
    l = by_score[s]['losses']
    pnl = by_score[s]['pnl']
    wr = w / (w+l) * 100 if w+l > 0 else 0
    print(f"Score {s}: {w+l} trades, WR={wr:.1f}%, PnL=${pnl:.4f}")

print("\n--- Performance by Regime ---")
for r in sorted(by_regime.keys()):
    w = by_regime[r]['wins']
    l = by_regime[r]['losses']
    pnl = by_regime[r]['pnl']
    wr = w / (w+l) * 100 if w+l > 0 else 0
    print(f"Regime {r}: {w+l} trades, WR={wr:.1f}%, PnL=${pnl:.4f}")
