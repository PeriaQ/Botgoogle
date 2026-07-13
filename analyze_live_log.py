import re
from collections import defaultdict

# Format:
# 2026-07-01 11:28:37,554 INFO: [DEX] Закрыто в трекере WETUSDT причина=trailing_tp
# But to get PnL, we need to find the lines just before it.
# Usually:
# 2026-07-01 11:28:37,554 INFO: [DEX] ✅ РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ WETUSDT (причина=trailing_tp), order_id=123
# Or we can look for "ТАЙМАУТ ПРОФИТ", "ТАЙМАУТ УБЫТОК", "Спред сошёлся", "TRAILING TP".

log_lines = open('bot.log', 'r', encoding='utf-8').readlines()

# Filter lines since 05:58
filtered = []
start_parsing = False
for line in log_lines:
    if "2026-07-01 05:58:25" in line:
        start_parsing = True
    if start_parsing:
        filtered.append(line)

trades = []
current_trade = {}

for line in filtered:
    # Match trailing TP
    # [DEX] 📈 TRAILING TP WETUSDT: peak=$0.1044 now=$0.0308 (callback 50%) за 81s
    if "TRAILING TP" in line:
        m = re.search(r'TRAILING TP (\w+): peak=\$([-\d.]+) now=\$([-\d.]+)', line)
        if m:
            sym, peak, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'trailing_tp', 'pnl': float(pnl)})
            
    # Match timeout loss
    # [DEX] ⏰ ТАЙМАУТ УБЫТОК MELANIAUSDT, PnL=$-0.1234, закрываем
    elif "ТАЙМАУТ УБЫТОК" in line:
        m = re.search(r'ТАЙМАУТ УБЫТОК (\w+), PnL=\$([-\d.]+)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'timeout_loss', 'pnl': float(pnl)})
            
    # Match timeout profit
    elif "ТАЙМАУТ ПРОФИТ" in line:
        m = re.search(r'ТАЙМАУТ ПРОФИТ (\w+), PnL=\$([-\d.]+)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'timeout_profit', 'pnl': float(pnl)})
            
    # Match spread closed
    # [DEX] Спред сошёлся WIFUSDT: -0.0001 (profit=$0.0512)
    elif "Спред сошёлся" in line:
        m = re.search(r'Спред сошёлся (\w+): .* \(profit=\$([-\d.]+)\)', line)
        if m:
            sym, pnl = m.groups()
            trades.append({'symbol': sym, 'reason': 'spread_closed', 'pnl': float(pnl)})

print(f"Trades found: {len(trades)}")
wins = [t for t in trades if t['pnl'] > 0]
losses = [t for t in trades if t['pnl'] <= 0]
win_rate = len(wins) / len(trades) * 100 if trades else 0

total_pnl = sum(t['pnl'] for t in trades)
print(f"Win Rate: {win_rate:.1f}% ({len(wins)}W / {len(losses)}L)")
print(f"Total Gross PnL: ${total_pnl:.4f}")

reasons = defaultdict(lambda: {'count': 0, 'pnl': 0.0})
for t in trades:
    r = t['reason']
    reasons[r]['count'] += 1
    reasons[r]['pnl'] += t['pnl']

for r, data in reasons.items():
    print(f"{r}: {data['count']} trades, Gross PnL: ${data['pnl']:.4f}")
