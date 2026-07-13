ms = {'swing_highs': [[0, 50.1]], 'swing_lows': [[0, 49.9]]}
price = 50.0
zones = [50.1, 49.9]
print(any(z > 0 and abs(price - z) / price < 0.004 for z in zones))
