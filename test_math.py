def check(price):
    base = round(price / 100) * 100
    zones = [base + m * 100 for m in range(-3, 4)]
    return any(z > 0 and abs(price - z) / price < 0.004 for z in zones)

for p in [0.5, 1.2, 5.0, 10.0, 50.0, 99.8, 100.1]:
    print(f'{p}: {check(p)}')
