import re
with open('/home/vpiro/bot/trading_bot_v9_amr.py', 'r', encoding='utf-8') as f:
    text = f.read()

# Remove any lines containing "global _ctx."
text = re.sub(r' *global _ctx\.[^\n]*\n', '', text)

with open('/home/vpiro/bot/trading_bot_v9_amr.py', 'w', encoding='utf-8') as f:
    f.write(text)
