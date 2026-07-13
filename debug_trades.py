import re

log_lines = []
try:
    with open('bot.log', 'r', encoding='utf-8') as f:
        log_lines = f.readlines()
except Exception as e:
    pass

filtered = []
start_parsing = False
for line in log_lines:
    if "2026-07-01 17:41" in line:
        start_parsing = True
    if start_parsing:
        filtered.append(line)

trades = []
for line in filtered:
    if "РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ" in line:
        trades.append(line.strip())
    elif "ТАЙМАУТ УБЫТОК" in line:
        trades.append(line.strip())
    elif "TRAILING TP" in line:
        trades.append(line.strip())

print(f"Total lines in filtered: {len(filtered)}")
print(f"Total trades found: {len(trades)}")
for t in trades[:30]:
    print(t)
