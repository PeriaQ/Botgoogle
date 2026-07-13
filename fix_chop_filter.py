path = '/home/vpiro/bot/trading_bot_v8_3.py'
with open(path, 'r') as f:
    content = f.read()

old = '        await open_trade(symbol, side, conf, regime_mult, entry_score, _local_regime=local_regime, _adaptive_threshold=int(adaptive_threshold))'
new = (
    '        if local_regime == "CHOP" and d.get("rvol", 0) < 0.6:\n'
    '            logger.info("CHOP_RVOL_SKIP %s rvol=%.2f<0.6", symbol, d.get("rvol", 0))\n'
    '            continue\n'
    '        await open_trade(symbol, side, conf, regime_mult, entry_score, _local_regime=local_regime, _adaptive_threshold=int(adaptive_threshold))'
)

count = content.count(old)
print(f'Occurrences of target: {count}')
if count == 1:
    content = content.replace(old, new, 1)
    with open(path, 'w') as f:
        f.write(content)
    print('Done')
else:
    print('ERROR: unexpected occurrence count, not modified')
