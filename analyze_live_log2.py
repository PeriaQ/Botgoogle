import re
from collections import defaultdict

log_lines = open('bot.log', 'r', encoding='utf-8').readlines()

filtered = []
start_parsing = False
for line in log_lines:
    if "2026-07-01 05:58:25" in line:
        start_parsing = True
    if start_parsing:
        filtered.append(line)

trades = []

# To find SL hit:
# 2026-07-01 16:28:42,524 INFO: [DEX] ✅ РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ PUMPUSDT (причина=sl_hit), order_id=4777898221
# Wait, for SL hit, what is the gross PnL?
# We don't have the PnL printed in that line! 
# But we know SL is 1.0% movement, so gross PnL is exactly -1.0% * Leverage * Margin = -5% of margin.
# Margin = $5, so Gross PnL = -$0.25.

for line in filtered:
    if "TRAILING TP" in line:
        m = re.search(r'TRAILING TP (\w+): peak=\$([-\d.]+) now=\$([-\d.]+)', line)
        if m:
            sym, peak, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'trailing_tp', 'pnl': float(pnl)})
            
    elif "ТАЙМАУТ УБЫТОК" in line:
        m = re.search(r'ТАЙМАУТ УБЫТОК (\w+), PnL=\$([-\d.]+)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'timeout_loss', 'pnl': float(pnl)})
            
    elif "ТАЙМАУТ ПРОФИТ" in line:
        m = re.search(r'ТАЙМАУТ ПРОФИТ (\w+), PnL=\$([-\d.]+)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'timeout_profit', 'pnl': float(pnl)})
            
    elif "Спред сошёлся" in line:
        m = re.search(r'Спред сошёлся (\w+): .* \(profit=\$([-\d.]+)\)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'spread_closed', 'pnl': float(pnl)})
            
    elif "РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ" in line and "sl_hit" in line:
        m = re.search(r'РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ (\w+)', line)
        if m:
            sym = m.group(1)
            trades.append({'symbol': sym, 'reason': 'sl_hit', 'pnl': -0.25}) # 1% SL on $25 notional = $0.25

wins = [t for t in trades if t['pnl'] > 0]
losses = [t for t in trades if t['pnl'] <= 0]
win_rate = len(wins) / len(trades) * 100 if trades else 0

total_gross = sum(t['pnl'] for t in trades)
total_fees = len(trades) * 0.025 # $25 notional * 0.1% fee = $0.025
total_net = total_gross - total_fees

print(f"Trades found: {len(trades)}")
print(f"Win Rate: {win_rate:.1f}% ({len(wins)}W / {len(losses)}L)")
print(f"Total Gross PnL: ${total_gross:.4f}")
print(f"Total Net PnL (estimated with fees): ${total_net:.4f}")

reasons = defaultdict(lambda: {'count': 0, 'pnl': 0.0})
for t in trades:
    r = t['reason']
    reasons[r]['count'] += 1
    reasons[r]['pnl'] += t['pnl']

for r, data in reasons.items():
    print(f"{r}: {data['count']} trades, Gross PnL: ${data['pnl']:.4f}")
