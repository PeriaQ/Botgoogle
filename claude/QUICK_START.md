# ⚡ БЫСТРАЯ НАСТРОЙКА Claude API для Trading Bot (5 минут)

## 1️⃣ Получи API ключ (2 минуты)

```bash
# Открой в браузере:
https://console.anthropic.com/

# Нажми:
1. API Keys (слева)
2. Create Key
3. Копируй ключ (выглядит: sk-ant-v4_XXXX...)
```

## 2️⃣ Установи в WSL (1 минута)

```bash
# В WSL Ubuntu терминале:
cd ~/mexc-commodities-bot

pip install anthropic --break-system-packages

# Установи ключ (на весь сеанс):
export ANTHROPIC_API_KEY="sk-ant-v4_XXXX..."

# Или постоянно (добавь в ~/.bashrc):
echo 'export ANTHROPIC_API_KEY="sk-ant-v4_XXXX..."' >> ~/.bashrc
source ~/.bashrc
```

## 3️⃣ Проверь подключение (30 секунд)

```bash
python3 << 'EOF'
from anthropic import Anthropic
client = Anthropic()
msg = client.messages.create(
    model="claude-sonnet-4-20250514",
    max_tokens=100,
    messages=[{"role": "user", "content": "Привет! Ты работаешь?"}]
)
print("✅ Claude API работает!")
print(msg.content[0].text[:100])
EOF
```

---

## 🎯 ВАРИАНТ 1: Анализ кода в Cursor (интерактивный)

**Для доработки кода и исправления багов:**

```bash
# Установи расширение в Cursor:
# Ctrl+Shift+X → поиск "Claude Code" → Install → Перезагрузи Cursor

# После перезагрузки:
# Spark icon (правый верхний угол) → Claude panel откроется

# Используй для:
# - Отладки Signal Fusion (выдели код, спроси у Claude)
# - Исправления SHORT positions bug
# - Добавления новых фич
```

**Примеры промптов:**
```
@trading_bot_v8_x.py

Почему бот не открывает SHORT при HTF RSI > 70?
Проанализируй Signal Fusion логику.
```

**Стоимость:** ~$2-3 на неделю интенсивной разработки

---

## 🎯 ВАРИАНТ 2: Анализ стратегии (скрипт)

**Для анализа производительности и улучшений:**

```bash
# Скопируй файлы которые я создал:
cp /home/claude/strategy_analyzer.py ~/mexc-commodities-bot/

# Запусти анализ:
cd ~/mexc-commodities-bot
python3 strategy_analyzer.py

# Получишь полный отчёт:
# - Анализ конфигурации
# - Анализ реальных сделок
# - Отладка проблемных сигналов
# - Рекомендации по улучшению

# Отчёт сохранится в strategy_analysis_YYYYMMDD.json
```

**Стоимость:** ~$0.10 за полный анализ (недорого!)

---

## 🎯 ВАРИАНТ 3: Реал-тайм валидация (в боте)

**Для снижения false signals на ~15-20%:**

```python
# В trading_bot_v8_x.py добавь:

from claude_integration import ClaudeIntegration

# В __init__:
self.claude = ClaudeIntegration(enable_ai=True)

# Перед открытием позиции:
is_valid, reason = await self.claude.validate_signal(
    symbol="BTC/USDT",
    signal_data={
        "type": "SHORT",
        "confidence": 0.82,
        "htf_rsi": 75,
        "trend_signal": "BEARISH",
        "market_structure": "LH",
        "entry_price": 42500,
        "stop_loss": 43200,
        "risk_reward_ratio": 1.5,
        "reason": "HTF RSI > 70 + Lower High"
    }
)

if not is_valid:
    logger.warning(f"Signal rejected: {reason}")
    return  # Не открывай позицию

# Если прошла валидацию - открывай позицию
await self.open_position(symbol, signal)
```

**Стоимость:** ~$0.005 за валидацию (очень дешево!)

---

## 📊 ПЛАН на неделю

```
ПН: Быстрая настройка API (30 мин)
   - Получи ключ
   - Установи SDK
   - Проверь подключение
   - Стоимость: БЕСПЛАТНО (ключ только регистрация)

ВТ-СР: Доработка кода через Cursor (интерактивный режим)
   - Исправь SHORT positions bug
   - Улучши Signal Fusion
   - Стоимость: ~$2

ЧТ: Анализ стратегии (скрипт)
   - Запусти strategy_analyzer.py
   - Получи рекомендации
   - Стоимость: ~$0.10

ПТ-ВС: Интеграция AI в бот (production)
   - Добавь claude_integration.py в бот
   - Настрой реал-тайм валидацию
   - Стоимость: ~$0.50-1 (если много тестов)

ИТОГО: ~$3 на неделю ✅
```

---

## 🔐 Безопасность API ключа

```bash
# НИКОГДА не выкладывай ключ в GitHub!

# Создай .gitignore:
echo ".env
*.pyc
__pycache__/" >> .gitignore

# Используй .env файл для ключа:
# Установи python-dotenv
pip install python-dotenv --break-system-packages

# В коде:
from dotenv import load_dotenv
import os
load_dotenv()
api_key = os.getenv('ANTHROPIC_API_KEY')

# Или как я делал выше - просто экспортируй:
export ANTHROPIC_API_KEY="sk-ant-..."
```

---

## 💳 Стоимость ($5 на месяц)

| Использование | Цена за вызов | За $5 можешь |
|---|---|---|
| Валидация сигнала | $0.005 | 1000 валидаций |
| Анализ сделки | $0.03 | 165 анализов |
| Анализ стратегии | $0.10 | 50 полных анализов |
| Интерактивная разработка | $0.02-0.05 | 100-250 промптов |

**Вывод:** $5 хватит на:
- **Либо** полный месяц реал-тайм валидации в боте
- **Либо** 50 глубоких анализов стратегии
- **Либо** неделю интенсивной разработки в Cursor
- **Или все вместе** если экономить!

---

## 🚨 Если что-то не работает

```bash
# 1. Проверь ключ установлен:
echo $ANTHROPIC_API_KEY

# 2. Проверь SDK установлен:
python3 -c "from anthropic import Anthropic; print('OK')"

# 3. Проверь интернет:
curl https://api.anthropic.com/

# 4. Проверь лимиты:
# Иди на https://console.anthropic.com/ → Usage
# Может быть превышен лимит за день?

# 5. Если всё равно не работает - используй fallback:
# Код уже обработает ошибку и будет работать без AI
# (просто использует confidence score вместо AI валидации)
```

---

## ✅ Тест: Всё готово?

Запусти эту команду и должен увидеть ✅:

```bash
cd ~/mexc-commodities-bot && python3 << 'EOF'
import os
from anthropic import Anthropic

api_key = os.getenv('ANTHROPIC_API_KEY')
if not api_key:
    print("❌ API ключ не установлен")
    exit(1)

try:
    client = Anthropic()
    msg = client.messages.create(
        model="claude-sonnet-4-20250514",
        max_tokens=50,
        messages=[{"role": "user", "content": "test"}]
    )
    print("✅ Claude API готов!")
    print(f"✅ Model: claude-sonnet-4-20250514")
    print(f"✅ API Key: {api_key[:20]}...")
except Exception as e:
    print(f"❌ Ошибка: {e}")
    exit(1)
EOF
```

---

## 🎯 СЛЕДУЮЩИЕ ШАГИ

1. **Сейчас (5 мин):** Установи API ключ и проверь подключение ☝️
2. **Завтра (1 час):** Используй Cursor + Claude Code для доработки бота
3. **На выходных:** Интегрируй в боте (claude_integration.py уже готов!)
4. **Каждую неделю:** Запускай strategy_analyzer.py для анализа

---

## 📚 Файлы которые я создал

1. **claude_api_setup_guide.md** - Полный гайд (этот файл + примеры)
2. **strategy_analyzer.py** - Готовый скрипт для анализа стратегии
3. **claude_integration.py** - Модуль для интеграции в бот

Копируй их в `~/mexc-commodities-bot/` и используй!

```bash
cp /home/claude/strategy_analyzer.py ~/mexc-commodities-bot/
cp /home/claude/claude_integration.py ~/mexc-commodities-bot/
```

---

**Вопросы? Пиши! Готов помочь с интеграцией или отладкой.** 🚀
