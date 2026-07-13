import asyncio, sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "claude"))
from dotenv import load_dotenv; load_dotenv()
from claude_integration import ClaudeSignalValidator

async def test():
    v = ClaudeSignalValidator(enable_ai=True)

    # Плохой сигнал: CHOP + низкий rvol + слабый ml + экстремальная агрессия
    r1 = await v.validate_signal("ETH/USDT", {
        "side": "LONG", "rsi": 76, "htf_rsi": 64,
        "delta": 0.86, "rvol": 0.7, "aggression": 0.93,
        "confidence": 0.41, "score": 11, "ml_prob": 0.51,
        "trend": "SIDEWAYS", "local_regime": "CHOP",
        "market_structure": "mixed", "entry_price": 1850.0,
        "atr_ratio": 1.6, "distance_from_vwap": 0.019,
    })
    print(f"Bad  signal => valid={r1[0]}  verdict='{r1[1]}'")

    # Хороший сигнал: нормальный RSI, хороший объём, сильный ML
    r2 = await v.validate_signal("BTC/USDT", {
        "side": "LONG", "rsi": 46, "htf_rsi": 42,
        "delta": 0.48, "rvol": 1.4, "aggression": 0.62,
        "confidence": 0.56, "score": 22, "ml_prob": 0.71,
        "trend": "BULLISH", "local_regime": "NORMAL",
        "market_structure": "higher_highs", "entry_price": 85000.0,
        "atr_ratio": 1.1, "distance_from_vwap": 0.005,
    })
    print(f"Good signal => valid={r2[0]}  verdict='{r2[1]}'")

    print("Stats:", v.get_stats())

asyncio.run(test())
