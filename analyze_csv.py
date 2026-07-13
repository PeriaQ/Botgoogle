import csv
from datetime import datetime, timedelta

now = datetime.utcnow()
cutoff = now - timedelta(hours=12)

trades = []
total_trades = 0

with open('testnet_journal.csv', 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    for row in reader:
        try:
            ts_str = row.get('timestamp')
            if not ts_str:
                continue
            # Parse timestamp like "2026-06-29T04:51:27.014216+00:00"
            ts_str = ts_str.split('+')[0] # remove timezone offset
            # limit fractional seconds to 6 digits
            if '.' in ts_str:
                parts = ts_str.split('.')
                ts_str = parts[0] + '.' + parts[1][:6]
            ts = datetime.fromisoformat(ts_str)
            if ts >= cutoff:
                trades.append(row)
            total_trades += 1
        except Exception as e:
            pass

print(f"Total rows in csv (parsed): {total_trades}")
print(f"Trades in last 12 hours: {len(trades)}")

if trades:
    wins = [t for t in trades if float(t.get('net_pnl', 0)) > 0]
    print(f"Win Rate: {len(wins) / len(trades) * 100:.1f}%")
    
    total_net = sum(float(t.get('net_pnl', 0)) for t in trades)
    print(f"Total Net PnL: ${total_net:.4f}")
    
    reasons = {}
    for t in trades:
        r = t.get('reason', 'unknown')
        if r not in reasons:
            reasons[r] = {'count': 0, 'pnl': 0.0}
        reasons[r]['count'] += 1
        reasons[r]['pnl'] += float(t.get('net_pnl', 0))
    
    print("Reasons:")
    for r, data in reasons.items():
        count = data['count']
        avg_pnl = data['pnl'] / count
        print(f"  {r}: {count} (avg net PnL: ${avg_pnl:.4f})")

    print("Last 5 trades:")
    for t in trades[-5:]:
        print(f"  {t['timestamp']} | {t['symbol']} | {t['side']} | {t['reason']} | Net: ${float(t.get('net_pnl', 0)):.4f}")

    print("\nTop Symbols:")
    syms = {}
    for t in trades:
        s = t['symbol']
        syms[s] = syms.get(s, 0) + 1
    for s, c in sorted(syms.items(), key=lambda x: x[1], reverse=True)[:10]:
        print(f"  {s}: {c}")
