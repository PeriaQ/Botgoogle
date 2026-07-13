# Claude API Setup Guide для Trading Bot (Cursor + WSL)

## 📋 Быстрая настройка (5 минут)

### Шаг 1: Получи API ключ
1. Перейди на https://console.anthropic.com/
2. Нажми "API Keys" → "Create Key"
3. Скопируй ключ (выглядит как: `sk-ant-...`)

### Шаг 2: Установи SDK в WSL
```bash
# В твоём WSL терминале
cd ~/mexc-commodities-bot
pip install anthropic --break-system-packages
```

### Шаг 3: Конфигурация в Cursor
```bash
# Установи Claude Code расширение (для UI анализа)
# Ctrl+Shift+X → поиск "Claude Code" → Install

# Или для CLI использования в терминале Cursor:
export ANTHROPIC_API_KEY="sk-ant-YOUR_KEY_HERE"

# Проверь подключение
python3 -c "from anthropic import Anthropic; print('✅ API работает')"
```

---

## 🔧 Три сценария использования для твоего бота

### Сценарий 1: Анализ кода и исправление багов (в Cursor)

**Как работает:**
1. Открой файл `trading_bot_v8_x.py` в Cursor
2. Выдели проблемный код
3. Открой Claude Code (Spark icon или Cmd+Shift+P → "Claude Code")
4. Описи проблему:
```
@trading_bot_v8_x.py

Почему бот не открывает SHORT позиции при падении цены?
Проанализируй Signal Fusion логику и HTF RSI фильтр.
Что может блокировать SHORT сигналы?
```

**Что получишь:**
- Полный анализ кода
- Выявленные баги
- Готовые исправления (Claude применит их автоматически)
- История всех изменений

**Стоимость:** ~$0.02-0.05 за анализ файла (200-500 строк)

---

### Сценарий 2: Анализ торговой стратегии (программно из Python)

Создай файл `strategy_analyzer.py`:

```python
from anthropic import Anthropic
import json

client = Anthropic()

def analyze_strategy(strategy_config, recent_trades, performance_metrics):
    """
    Анализирует торговую стратегию с помощью Claude
    
    Args:
        strategy_config: dict с параметрами стратегии
        recent_trades: list последних 50 сделок
        performance_metrics: dict метрик производительности
    """
    
    prompt = f"""
    Анализируй мою торговую стратегию на основе этих данных:
    
    КОНФИГУРАЦИЯ СТРАТЕГИИ:
    {json.dumps(strategy_config, indent=2)}
    
    ПОСЛЕДНИЕ СДЕЛКИ (последние 50):
    {json.dumps(recent_trades[-50:], indent=2)}
    
    МЕТРИКИ ПРОИЗВОДИТЕЛЬНОСТИ:
    {json.dumps(performance_metrics, indent=2)}
    
    Дай анализ по пунктам:
    1. Сильные стороны стратегии
    2. Основные проблемы и их причины
    3. Баги, которые я мог пропустить
    4. Конкретные рекомендации по улучшению
    5. Параметры, которые нужно переtuning
    """
    
    # Создаём multi-turn разговор для глубокого анализа
    response = client.messages.create(
        model="claude-opus-4-20250514",  # Лучший для анализа
        max_tokens=2000,
        messages=[
            {"role": "user", "content": prompt}
        ]
    )
    
    return response.content[0].text

def debug_strategy_issues(error_log, code_snippet):
    """Помогает отладить специфичные проблемы в стратегии"""
    
    prompt = f"""
    Вот код стратегии с ошибкой:
    
    ```python
    {code_snippet}
    ```
    
    Лог ошибок:
    {error_log}
    
    Помоги найти и исправить баг. Дай:
    1. Что вызывает ошибку
    2. Где точно в коде проблема
    3. Как исправить (с кодом)
    4. Как предотвратить это в будущем
    """
    
    response = client.messages.create(
        model="claude-sonnet-4-20250514",  # Быстрее для кодовых багов
        max_tokens=1500,
        messages=[
            {"role": "user", "content": prompt}
        ]
    )
    
    return response.content[0].text

# Пример использования
if __name__ == "__main__":
    # Твоя конфигурация стратегии
    strategy = {
        "name": "mexc-commodities-bot-v8.2",
        "pair": "BTC/USDT",
        "timeframe": "1h",
        "entry_rules": ["HTF RSI < 30 for LONG", "Trend signal confirmation"],
        "exit_rules": ["ATR-based stops", "Profit targets at resistance"],
        "risk_per_trade": 0.02,
    }
    
    # Загрузи свои данные
    recent_trades = [
        {"symbol": "BTC/USDT", "side": "LONG", "entry": 45000, "exit": 45500, "pnl": 500},
        # ... ещё 49 сделок
    ]
    
    metrics = {
        "win_rate": 0.58,
        "avg_win": 520,
        "avg_loss": 300,
        "sharpe_ratio": 1.2,
        "total_trades": 42,
        "failed_entry_attempts": 15,
    }
    
    # Анализируй стратегию
    analysis = analyze_strategy(strategy, recent_trades, metrics)
    print(analysis)
```

**Стоимость:** ~$0.05-0.10 на глубокий анализ (в зависимости от размера данных)

---

### Сценарий 3: Реал-тайм интеграция в торговый бот

Добавь это в `trading_bot_v8_x.py` для Signal Fusion:

```python
from anthropic import Anthropic
import asyncio

class StrategyAIAgent:
    def __init__(self):
        self.client = Anthropic()
        self.conversation_history = []
    
    async def validate_signal_with_ai(self, symbol, signal_data):
        """
        Валидирует торговый сигнал через Claude перед входом
        """
        
        message = f"""
        Валидируй этот торговый сигнал для {symbol}:
        
        Данные сигнала:
        - Тип: {signal_data['type']}  (LONG/SHORT)
        - Confidence: {signal_data['confidence']}
        - Причины:
          * HTF RSI: {signal_data['htf_rsi']}
          * Trend Signal: {signal_data['trend_signal']}
          * Market Structure: {signal_data['market_structure']}
        
        Цена входа: {signal_data['entry_price']}
        Stop Loss: {signal_data['stop_loss']}
        Risk/Reward: {signal_data['rr_ratio']}
        
        Ответь ТОЛЬКО "ACCEPT" или "REJECT" с одной строкой объяснения.
        """
        
        self.conversation_history.append({
            "role": "user",
            "content": message
        })
        
        response = self.client.messages.create(
            model="claude-sonnet-4-20250514",  # Быстрый для реал-тайм
            max_tokens=100,
            messages=self.conversation_history
        )
        
        ai_decision = response.content[0].text
        self.conversation_history.append({
            "role": "assistant",
            "content": ai_decision
        })
        
        # Парсим ответ
        is_valid = "ACCEPT" in ai_decision.upper()
        return is_valid, ai_decision
    
    async def analyze_failed_trade(self, trade_data):
        """
        Анализирует почему сделка завершилась с убытком
        """
        
        message = f"""
        Анализируй эту проигранную сделку:
        
        {json.dumps(trade_data, indent=2)}
        
        Найди:
        1. Что пошло не так
        2. Was signal valid или это был false alarm?
        3. Должен ли Stop Loss быть больше?
        4. Как избежать подобного в будущем?
        """
        
        self.conversation_history.append({
            "role": "user",
            "content": message
        })
        
        response = self.client.messages.create(
            model="claude-opus-4-20250514",  # Лучше для анализа
            max_tokens=500,
            messages=self.conversation_history
        )
        
        analysis = response.content[0].text
        self.conversation_history.append({
            "role": "assistant",
            "content": analysis
        })
        
        return analysis

# Использование в основном боте
async def main():
    ai_agent = StrategyAIAgent()
    
    # Пример: валидируй сигнал перед входом
    signal = {
        "type": "SHORT",
        "confidence": 0.82,
        "htf_rsi": 28,  # Oversold
        "trend_signal": "BEARISH",
        "market_structure": "Lower High (LH)",
        "entry_price": 42500,
        "stop_loss": 43200,
        "rr_ratio": 1.5,
    }
    
    is_valid, decision = await ai_agent.validate_signal_with_ai("BTC/USDT", signal)
    print(f"AI Decision: {is_valid}")
    print(f"Explanation: {decision}")
    
    # Если валидно - открывай позицию
    if is_valid:
        # await bot.open_position(signal)
        pass

asyncio.run(main())
```

**Стоимость:** ~$0.005-0.01 за сигнал (очень дешево для реал-тайм)

---

## 📊 Оценка стоимости для твоего бота

| Задача | Частота | Стоимость за вызов | За 1000 вызовов |
|--------|---------|-------------------|-----------------|
| Анализ сигнала (валидация) | Каждый вход | $0.005 | $5 |
| Анализ проигранной сделки | 5-10/день | $0.03 | $30 |
| Полный анализ стратегии | 1/неделю | $0.08 | $80 |
| Интерактивная доработка в Cursor | По необходимости | $0.02-0.05 | $20-50 |

**$5 на месяц покроет:**
- ~100 валидаций сигналов ИЛИ
- ~50 анализов проигранных сделок ИЛИ
- Много интерактивной разработки в Cursor

---

## 🚀 Рекомендуемая стратегия

### Фаза 1: Разработка (сейчас)
```bash
# Используй Claude Code в Cursor для:
# - Отладки Signal Fusion
# - Исправления HTF RSI фильтра
# - Добавления новых индикаторов

# Стоимость: $2-3 на интенсивную неделю разработки
```

### Фаза 2: Тестирование стратегии
```python
# Запусти strategy_analyzer.py еженедельно
# для глубокого анализа производительности

# Стоимость: $0.50-1/неделю
```

### Фаза 3: Production (реал-тайм)
```python
# Добавь AI валидацию сигналов в основной бот
# Очень дешево, но помогает фильтровать false signals

# Стоимость: зависит от количества сделок (обычно $1-2/месяц)
```

---

## ⚠️ Важные замечания для твоего WSL setup

```bash
# Установи дополнительно
pip install --break-system-packages python-dotenv

# Создай .env файл
echo 'ANTHROPIC_API_KEY=sk-ant-YOUR_KEY' > ~/.env

# В Python коде:
from dotenv import load_dotenv
import os

load_dotenv()
api_key = os.getenv('ANTHROPIC_API_KEY')
```

### Для Cursor + WSL интеграции:
```bash
# Убедись что Cursor может видеть WSL переменные
export ANTHROPIC_API_KEY="sk-ant-YOUR_KEY"

# Или в settings.json Cursor:
# "terminal.integrated.env.linux": {
#   "ANTHROPIC_API_KEY": "sk-ant-YOUR_KEY"
# }
```

---

## 📝 Примеры промптов для твоего бота

### Промпт 1: Анализ Signal Fusion
```
Мой Signal Fusion выдаёт confidence score, но часто ошибается.
Вот логи последних 20 сигналов с результатами:

[логи здесь]

Почему confidence не совпадает с реальной точностью?
Как улучшить алгоритм?
```

### Промпт 2: Отладка SHORT позиций
```
@trading_bot_v8_x.py

Бот не открывает SHORT позиции при HTF RSI < 30.
Вот логи за последние 3 часа когда было такое условие:

[логи здесь]

Почему это не срабатывает? В чём баг?
```

### Промпт 3: Анализ стратегии на недель
```
Проанализируй мою стратегию по этим метрикам:
- Win rate: 58%
- Avg trade duration: 2.5 часа
- Sharpe ratio: 1.2
- Max drawdown: 12%

Что хорошо? Что плохо? Как улучшить?
Какие параметры переtuning?
```

---

## 🎯 Итоговый план на неделю

```
Пн-Вт: Разработка + баги в Cursor
  - Потратить $2-3
  - Зафиксировать SHORT positions issue
  - Улучшить Signal Fusion

Ср-Чт: Анализ стратегии программно
  - Потратить $0.30
  - Запустить strategy_analyzer.py
  - Собрать метрики последних 50 сделок

Пт-Вс: Production готовность
  - Потратить $0.50
  - Добавить AI валидацию сигналов
  - Тестировать в live (с минимумом)

ИТОГО за неделю: ~$3 ✅
```

Хочешь, я создам готовые Python скрипты для стратегического анализа?
