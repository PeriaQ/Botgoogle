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
                data = json.loads(line)
                trades.append(data)
            except:
                pass
except Exception as e:
    print(f"Error: {e}")
    exit(1)

print(f"Total rows in dataset: {len(trades)}")

if not trades:
    print("Dataset is empty.")
    exit(0)

# The dataset rows have: symbol, net_pnl, gross_pnl, fee_open, fee_close, side, etc.
# Some might just be ML features, let's see what keys are in the first row
first_row = trades[-1] if trades else {}
print("Sample keys:", list(first_row.keys()))

valid_trades = [t for t in trades if 'net_pnl' in t or 'pnl' in t or 'gross_pnl' in t]
print(f"Total executed trades with PnL: {len(valid_trades)}")

if valid_trades:
    wins = 0
    losses = 0
    total_net = 0.0
    total_gross = 0.0
    reasons = defaultdict(int)
    
    for t in valid_trades:
        net = float(t.get('net_pnl', t.get('pnl', 0)))
        gross = float(t.get('gross_pnl', net))
        
        if net > 0:
            wins += 1
        else:
            losses += 1
            
        total_net += net
        total_gross += gross
        
        reason = t.get('exit_reason', t.get('reason', 'unknown'))
        reasons[reason] += 1

    win_rate = wins / len(valid_trades) * 100
    print(f"Win Rate: {win_rate:.1f}% ({wins}W / {losses}L)")
    print(f"Total Net PnL: ${total_net:.4f}")
    print(f"Total Gross PnL: ${total_gross:.4f}")
    
    print("Exit reasons:")
    for r, count in reasons.items():
        print(f"  {r}: {count}")

