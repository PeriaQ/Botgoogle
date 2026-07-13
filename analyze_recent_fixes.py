import csv
from datetime import datetime, timezone

trades = []
cutoff = datetime(2026, 7, 1, 5, 58, 0, tzinfo=timezone.utc)

with open('testnet_journal.csv', 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    for row in reader:
        try:
            ts_str = row.get('timestamp')
            if not ts_str:
                continue
            ts_str = ts_str.split('+')[0]
            if '.' in ts_str:
                parts = ts_str.split('.')
                ts_str = parts[0] + '.' + parts[1][:6]
            ts = datetime.fromisoformat(ts_str).replace(tzinfo=timezone.utc)
            
            if ts >= cutoff:
                net_pnl = float(row.get('net_pnl', 0) or 0)
                gross_pnl = float(row.get('gross_pnl', 0) or 0)
                fee_open = float(row.get('fee_open', 0) or 0)
                fee_close = float(row.get('fee_close', 0) or 0)
                reason = row.get('reason', 'unknown')
                symbol = row.get('symbol', 'unknown')
                trades.append({
                    'timestamp': ts_str,
                    'net_pnl': net_pnl,
                    'gross_pnl': gross_pnl,
                    'fee_open': fee_open,
                    'fee_close': fee_close,
                    'reason': reason,
                    'symbol': symbol
                })
        except:
            pass

print(f"Total trades since 05:58 (after fix): {len(trades)}")
if not trades:
    exit(0)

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
        reasons[r] = {'count': 0, 'net': 0.0, 'gross': 0.0, 'fees': 0.0}
    reasons[r]['count'] += 1
    reasons[r]['net'] += t['net_pnl']
    reasons[r]['gross'] += t['gross_pnl']
    reasons[r]['fees'] += (t['fee_open'] + t['fee_close'])

print("\n--- PnL by Reason ---")
for r, data in reasons.items():
    print(f"{r}: {data['count']} trades | Net: ${data['net']:.4f} | Gross: ${data['gross']:.4f} | Fees: ${data['fees']:.4f}")

print("\n--- All recent trades ---")
for t in trades:
    print(f"{t['timestamp']} | {t['symbol']} | {t['reason']} | Net: ${t['net_pnl']:.4f} | Gross: ${t['gross_pnl']:.4f}")
