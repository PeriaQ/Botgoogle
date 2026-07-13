import json
import time

with open('/home/ubuntu/bot/positions_state.json') as f:
    d = json.load(f)
pos = d.get('SOL/USDT:USDT', {})
print("Status:", pos.get("_status"))
print("Expires at:", pos.get("expires_at"))
print("Time:", time.time())
print("Expired:", time.time() > pos.get("expires_at", float('inf')))
