#!/usr/bin/env python3
"""Quick test — проверяет что ANTHROPIC_API_KEY работает."""
import os, sys
sys.path.insert(0, os.path.dirname(__file__))

from dotenv import load_dotenv
load_dotenv()

key = os.getenv("ANTHROPIC_API_KEY", "")
if not key:
    print("❌ ANTHROPIC_API_KEY не найден в .env")
    sys.exit(1)

MODELS_TO_TRY = [
    "claude-opus-4-5",
    "claude-sonnet-4-5",
    "claude-3-7-sonnet-20250219",
    "claude-3-5-sonnet-20241022",
    "claude-3-haiku-20240307",
]

try:
    import warnings
    from anthropic import Anthropic
    client = Anthropic(api_key=key)

    for model in MODELS_TO_TRY:
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                r = client.messages.create(
                    model=model,
                    max_tokens=30,
                    messages=[{"role": "user", "content": "Reply: OK"}],
                )
            print(f"✅ Работает! Модель: {model}")
            print(f"   Ответ: {r.content[0].text.strip()}")
            print(f"   Токены: {r.usage.input_tokens} in / {r.usage.output_tokens} out")
            break
        except Exception as e:
            print(f"   ✗ {model}: {e}")
    else:
        print("❌ Ни одна модель не ответила")
        sys.exit(1)

except ImportError:
    print("❌ anthropic не установлен.")
    sys.exit(1)
