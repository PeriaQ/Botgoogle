import json
import os

try:
    with open('/home/ubuntu/bot/positions_state.json', 'r') as f:
        data = json.load(f)
        
    print(json.dumps(data.get('BSB/USDT:USDT', {}), indent=2))
except Exception as e:
    print(f"Error: {e}")
