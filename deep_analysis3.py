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

reasons = {}
for t in trades:
    r = t['reason']
    if r not in reasons:
        reasons[r] = {'count': 0, 'net': 0.0, 'gross': 0.0, 'fees': 0.0}
    reasons[r]['count'] += 1
    reasons[r]['net'] += t['net_pnl']
    reasons[r]['gross'] += t['gross_pnl']
    reasons[r]['fees'] += (t['fee_open'] + t['fee_close'])

print("--- PnL by Reason ---")
for r, data in reasons.items():
    print(f"{r}: {data['count']} trades | Net: ${data['net']:.4f} | Gross: ${data['gross']:.4f} | Fees: ${data['fees']:.4f} | Avg Net: ${data['net']/data['count']:.4f}")
