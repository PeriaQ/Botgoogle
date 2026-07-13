import csv

trades = []
with open('testnet_journal.csv', 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    for row in reader:
        try:
            net_pnl = float(row.get('net_pnl', 0) or 0)
            gross_pnl = float(row.get('gross_pnl', 0) or 0)
            fee_open = float(row.get('fee_open', 0) or 0)
            fee_close = float(row.get('fee_close', 0) or 0)
            reason = row.get('reason', 'unknown')
            symbol = row.get('symbol', 'unknown')
            trades.append({
                'net_pnl': net_pnl,
                'gross_pnl': gross_pnl,
                'fee_open': fee_open,
                'fee_close': fee_close,
                'reason': reason,
                'symbol': symbol
            })
        except:
            pass

print(f"Total valid trades: {len(trades)}")
wins = [t for t in trades if t['net_pnl'] > 0]
print(f"Win Rate: {len(wins) / len(trades) * 100:.1f}%")
total_net = sum(t['net_pnl'] for t in trades)
total_gross = sum(t['gross_pnl'] for t in trades)
total_fees = sum(t['fee_open'] + t['fee_close'] for t in trades)
print(f"Total Net PnL: ${total_net:.4f}")
print(f"Total Gross PnL: ${total_gross:.4f}")
print(f"Total Fees: ${total_fees:.4f}")

reasons = {}
for t in trades:
    r = t['reason']
    if r not in reasons:
        reasons[r] = {'count': 0, 'pnl': 0.0}
    reasons[r]['count'] += 1
    reasons[r]['pnl'] += t['net_pnl']

print("\n--- PnL by Reason ---")
for r, data in reasons.items():
    print(f"{r}: {data['count']} trades, Net PnL: ${data['pnl']:.4f}")

symbols = {}
for t in trades:
    s = t['symbol']
    if s not in symbols:
        symbols[s] = {'count': 0, 'pnl': 0.0}
    symbols[s]['count'] += 1
    symbols[s]['pnl'] += t['net_pnl']

print("\n--- Top 10 Worst Symbols ---")
worst = sorted(symbols.items(), key=lambda x: x[1]['pnl'])[:10]
for s, data in worst:
    print(f"{s}: {data['count']} trades, Net PnL: ${data['pnl']:.4f}")
