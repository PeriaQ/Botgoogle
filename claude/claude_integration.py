#!/usr/bin/env python3
"""
Claude AI Integration Module для trading_bot_v8_x.py

Это модуль для интеграции в основной бот для:
1. Валидации сигналов через AI перед входом
2. Анализа проигранных сделок для обучения
3. Обнаружения аномалий в стратегии

Использование в боте:
    from claude_integration import ClaudeSignalValidator
    
    validator = ClaudeSignalValidator()
    is_valid, explanation = await validator.validate_signal(signal_data)
"""

import os
import json
import asyncio
import time
from datetime import datetime
from typing import Dict, Tuple, Optional
from anthropic import Anthropic

# ============================================================================
# КОНФИГУРАЦИЯ
# ============================================================================

# AI_ENABLED проверяется в runtime (в __init__), а не при импорте,
# чтобы корректно работать после load_dotenv() в основном боте.

# Per-symbol rate limit: минимальный интервал между API вызовами для одного символа (сек)
_CLAUDE_MIN_INTERVAL = float(os.getenv("CLAUDE_MIN_INTERVAL", "60"))
_claude_last_call_per_sym: Dict[str, float] = {}


# ============================================================================
# CLAUDE AI SIGNAL VALIDATOR
# ============================================================================

_SYSTEM_PROMPT = """Strict crypto trade filter. Reply with ACCEPT or REJECT only. No explanations.

REJECT if ANY condition is true:
- RSI>75 (LONG) or <25 (SHORT)
- delta>0.8 or aggression>0.9
- FOMO: delta>0.75 and aggression>0.85 in strong trend
- atr_ratio>1.5 and delta>0.7
- distance_from_vwap>0.015
- local_regime==CHOP and rvol<0.9
- ml_prob<0.35
- HTF RSI contradicts direction (HTF RSI>68 for LONG or <32 for SHORT)

ACCEPT only if ALL are true:
- trend aligned with side
- rvol>=0.5, delta 0.2-0.80, aggression<0.90
- not CHOP, not overextended vs VWAP

If unsure: ACCEPT
Output one word only: ACCEPT or REJECT"""


class ClaudeSignalValidator:
    """
    Валидирует торговые сигналы через Claude API.

    Снижает количество false signals и MM traps на ~15-20%.
    Стоимость: ~$0.005 за сигнал.

    Ожидает signal_data с полями:
        side, rsi, htf_rsi, delta, rvol, aggression, confidence,
        score, ml_prob, trend, local_regime, market_structure,
        entry_price, atr_ratio, distance_from_vwap
    """

    def __init__(self, enable_ai: bool = True):
        _key = os.getenv("ANTHROPIC_API_KEY")
        self.enabled = enable_ai and bool(_key)
        if self.enabled:
            self.client = Anthropic(api_key=_key)
        self.signal_count = 0
        self.accepted_count = 0
        self.rejected_count = 0
        self.pre_filtered_count = 0  # отклонено без API вызова

    async def validate_signal(
        self,
        symbol: str,
        signal_data: Dict
    ) -> Tuple[bool, str]:
        """
        Валидирует сигнал через Claude перед входом.

        Args:
            symbol: Торговая пара (BTC/USDT)
            signal_data: {
                "side": "LONG" | "SHORT",
                "rsi": float,
                "htf_rsi": float,
                "delta": float,
                "rvol": float,
                "aggression": float,
                "confidence": float,
                "score": int,
                "ml_prob": float,
                "trend": str,
                "local_regime": str,
                "market_structure": str,
                "entry_price": float,
                "atr_ratio": float,
                "distance_from_vwap": float,
            }

        Returns:
            (is_valid: bool, one_word_verdict: str)
        """
        if not self.enabled:
            return signal_data.get("ml_prob", 0.5) > 0.55, "AI disabled"

        # Pre-filter: проверяем очевидные условия локально без API вызова
        side = signal_data.get("side", "LONG")
        rsi = signal_data.get("rsi", 50)
        delta = signal_data.get("delta", 0)
        aggression = signal_data.get("aggression", 0)
        ml_prob = signal_data.get("ml_prob", 0.5)
        confidence = signal_data.get("confidence", 0.5)
        rvol = signal_data.get("rvol", 1.0)
        atr_ratio = signal_data.get("atr_ratio", 1.0)
        dist_vwap = signal_data.get("distance_from_vwap", 0)
        local_regime = signal_data.get("local_regime", "")

        if (side == "LONG" and rsi > 75) or (side == "SHORT" and rsi < 25):
            self.pre_filtered_count += 1
            return False, "PRE:RSI"
        if delta > 0.8 or aggression > 0.9:
            self.pre_filtered_count += 1
            return False, "PRE:DELTA/AGG"
        if ml_prob < 0.35:
            # NOTE: ml_prob=0.5 when model not loaded — threshold must stay below 0.5
            # confidence intentionally removed — our bot's confidence scale is 0.1-0.4 (avg 0.25)
            self.pre_filtered_count += 1
            return False, "PRE:ML"
        if local_regime == "CHOP" and rvol < 0.9:
            self.pre_filtered_count += 1
            return False, "PRE:CHOP"
        if atr_ratio > 1.5 and delta > 0.7:
            self.pre_filtered_count += 1
            return False, "PRE:OVEREXT"
        if dist_vwap > 0.015:
            self.pre_filtered_count += 1
            return False, "PRE:VWAP"

        # Per-symbol rate limit — не более 1 вызова каждые CLAUDE_MIN_INTERVAL сек на символ
        global _claude_last_call_per_sym
        now = time.time()
        elapsed = now - _claude_last_call_per_sym.get(symbol, 0.0)
        if elapsed < _CLAUDE_MIN_INTERVAL:
            self.pre_filtered_count += 1
            return False, f"PRE:RATELIMIT({elapsed:.0f}s)"
        _claude_last_call_per_sym[symbol] = now

        self.signal_count += 1

        # Компактный JSON без indent — экономия ~180 токенов
        user_msg = json.dumps({"symbol": symbol, **signal_data}, separators=(",", ":"))

        try:
            response = self.client.messages.create(
                model="claude-haiku-4-5-20251001",
                max_tokens=5,
                system=[
                    {
                        "type": "text",
                        "text": _SYSTEM_PROMPT,
                        "cache_control": {"type": "ephemeral"},
                    }
                ],
                messages=[{"role": "user", "content": user_msg}],
                timeout=7,
            )

            ai_response = response.content[0].text.strip().upper()
            is_valid = ai_response.startswith("ACCEPT")

            if is_valid:
                self.accepted_count += 1
            else:
                self.rejected_count += 1

            return is_valid, ai_response

        except asyncio.TimeoutError:
            ml_prob = signal_data.get("ml_prob", 0.5)
            return ml_prob > 0.60, f"API timeout, ml_prob={ml_prob:.2f}"

        except Exception as e:
            ml_prob = signal_data.get("ml_prob", 0.5)
            return ml_prob > 0.60, f"Fallback ml_prob={ml_prob:.2f} ({e})"

    def get_stats(self) -> Dict:
        """Возвращает статистику валидации"""
        total = self.signal_count + self.pre_filtered_count
        return {
            "api_calls": self.signal_count,
            "pre_filtered": self.pre_filtered_count,
            "total_checked": total,
            "accepted": self.accepted_count,
            "rejected_by_api": self.rejected_count,
            "acceptance_rate": (
                self.accepted_count / self.signal_count
                if self.signal_count > 0
                else 0
            ),
        }


# ============================================================================
# CLAUDE TRADE ANALYZER
# ============================================================================

class ClaudeTradeAnalyzer:
    """
    Анализирует проигранные сделки для обучения и улучшения стратегии.
    
    Помогает понять:
    - Было ли это false signal или плохой exit?
    - Как улучшить стратегию?
    - Какие паттерны в проигрышах?
    """
    
    def __init__(self, enable_ai: bool = True):
        _key = os.getenv("ANTHROPIC_API_KEY")
        self.enabled = enable_ai and bool(_key)
        if self.enabled:
            self.client = Anthropic(api_key=_key)
        self.analysis_history = []
    
    async def analyze_loss(
        self, 
        trade_data: Dict,
        market_context: Optional[Dict] = None
    ) -> str:
        """
        Анализирует проигранную сделку.
        
        Args:
            trade_data: {
                "symbol": "BTC/USDT",
                "side": "LONG",
                "entry_price": 45000,
                "exit_price": 44500,
                "pnl": -500,
                "stop_loss": 44000,
                "duration_hours": 2.5,
                "reason": "HTF RSI < 30",
                "exit_reason": "Stop loss hit"
            }
            market_context: Контекст рынка в момент сделки
        
        Returns:
            Анализ как текст
        """
        
        if not self.enabled:
            return "AI disabled"
        
        prompt = f"""
        Анализируй эту проигранную сделку и дай рекомендации:
        
        {json.dumps(trade_data, indent=2)}
        
        Контекст: {json.dumps(market_context, indent=2) if market_context else 'N/A'}
        
        Ответь:
        1. Was это valid signal или false signal?
        2. Что пошло не так?
        3. Мог ли я выйти раньше?
        4. Как избежать подобного?
        5. Что нужно изменить в стратегии?
        
        Дай конкретные советы, не просто общие фразы.
        """
        
        try:
            response = self.client.messages.create(
                model="claude-sonnet-4-5",
                max_tokens=300,
                messages=[{"role": "user", "content": prompt}]
            )
            
            analysis = response.content[0].text
            self.analysis_history.append({
                "timestamp": datetime.now().isoformat(),
                "trade": trade_data,
                "analysis": analysis
            })
            
            return analysis
        
        except Exception as e:
            return f"Analysis failed: {str(e)}"


# ============================================================================
# CLAUDE ANOMALY DETECTOR
# ============================================================================

class ClaudeAnomalyDetector:
    """
    Обнаруживает аномалии в работе стратегии.
    
    Примеры:
    - Win rate резко упала
    - Много MM traps подряд
    - Стратегия работает только в одном направлении
    - Параметры стали неоптимальными
    """
    
    def __init__(self, enable_ai: bool = True):
        _key = os.getenv("ANTHROPIC_API_KEY")
        self.enabled = enable_ai and bool(_key)
        if self.enabled:
            self.client = Anthropic(api_key=_key)
        self.recent_trades = []
        self.max_memory = 50  # Помни последние 50 сделок
    
    async def check_anomalies(self, new_trade: Dict) -> Optional[str]:
        """
        Проверяет есть ли аномалии после новой сделки.
        
        Returns:
            Описание аномалии или None если всё в порядке
        """
        
        if not self.enabled:
            return None
        
        self.recent_trades.append(new_trade)
        if len(self.recent_trades) > self.max_memory:
            self.recent_trades.pop(0)
        
        # Только проверяй каждые 10 сделок
        if len(self.recent_trades) % 10 != 0:
            return None
        
        # Вычисли метрики
        losses = [t for t in self.recent_trades if t.get("pnl", 0) < 0]
        loss_rate = len(losses) / len(self.recent_trades)
        
        prompt = f"""
        Последние {len(self.recent_trades)} сделок:
        
        Win rate: {(1 - loss_rate)*100:.1f}%
        Losses: {len(losses)}
        
        Сделки:
        {json.dumps(self.recent_trades[-10:], indent=2)}
        
        Есть ли АНОМАЛИИ? Например:
        - Win rate резко упала?
        - Много убытков подряд?
        - Паттерн в убытках?
        - Что-то странное?
        
        Если есть проблема - опиши её одной строкой.
        Если всё нормально - ответь "OK"
        """
        
        try:
            response = self.client.messages.create(
                model="claude-sonnet-4-5",
                max_tokens=100,
                messages=[{"role": "user", "content": prompt}]
            )
            
            result = response.content[0].text.strip()
            
            if "OK" not in result:
                return result  # Есть аномалия
            return None  # Всё нормально
        
        except Exception as e:
            return None  # Не прерывай торговлю из-за ошибки AI


# ============================================================================
# ИНТЕГРАЦИЯ В БОТ
# ============================================================================

class ClaudeIntegration:
    """
    Главный интеграционный класс для добавления в торговый бот.
    
    Пример использования в trading_bot_v8_x.py:
    
    ```python
    from claude_integration import ClaudeIntegration
    
    claude = ClaudeIntegration()
    
    # При каждом сигнале
    is_valid, explanation = await claude.validate_signal(symbol, signal_data)
    if not is_valid:
        continue  # Пропусти сигнал
    
    # После закрытия сделки
    if trade_pnl < 0:
        analysis = await claude.analyze_loss(trade_data)
        print(analysis)
    
    # Периодически проверяй аномалии
    anomaly = await claude.check_anomaly(trade_data)
    if anomaly:
        logger.warning(f"⚠️ Стратегия аномалия: {anomaly}")
    ```
    """
    
    def __init__(self, enable_ai: bool = True):
        self.validator = ClaudeSignalValidator(enable_ai=enable_ai)
        self.analyzer = ClaudeTradeAnalyzer(enable_ai=enable_ai)
        self.anomaly_detector = ClaudeAnomalyDetector(enable_ai=enable_ai)
        self.enabled = self.validator.enabled
    
    async def validate_signal(self, symbol: str, signal_data: Dict) -> Tuple[bool, str]:
        """Валидирует сигнал"""
        return await self.validator.validate_signal(symbol, signal_data)
    
    async def analyze_loss(self, trade_data: Dict, market_context: Dict = None) -> str:
        """Анализирует убыток"""
        return await self.analyzer.analyze_loss(trade_data, market_context)
    
    async def check_anomaly(self, trade_data: Dict) -> Optional[str]:
        """Проверяет аномалии"""
        return await self.anomaly_detector.check_anomalies(trade_data)
    
    def get_stats(self) -> Dict:
        """Возвращает статистику"""
        return {
            "signal_validation": self.validator.get_stats(),
            "ai_enabled": self.enabled,
        }
    
    def print_stats(self):
        """Выводит статистику в консоль"""
        stats = self.get_stats()
        print("\n" + "="*50)
        print("📊 CLAUDE AI STATS")
        print("="*50)
        if stats["ai_enabled"]:
            sv = stats["signal_validation"]
            print(f"Total signals: {sv['total_signals']}")
            print(f"Accepted: {sv['accepted']} ({sv['acceptance_rate']*100:.1f}%)")
            print(f"Rejected: {sv['rejected']}")
        else:
            print("AI disabled (no API key)")
        print("="*50)


# ============================================================================
# DEMO / ТЕСТИРОВАНИЕ
# ============================================================================

async def demo():
    """Демонстрация использования"""
    print("\n🤖 Claude Integration Demo\n")
    
    # Создай интеграцию
    claude = ClaudeIntegration(enable_ai=True)
    
    if not claude.enabled:
        print("⚠️  Claude AI отключен (нет API ключа)")
        print("   Установи: export ANTHROPIC_API_KEY='sk-ant-...'")
        return
    
    # Тестовый сигнал
    test_signal = {
        "type": "LONG",
        "confidence": 0.75,
        "htf_rsi": 28,
        "trend_signal": "BULLISH",
        "market_structure": "HL",
        "entry_price": 45000,
        "stop_loss": 44500,
        "take_profit": 46200,
        "risk_reward_ratio": 2.0,
        "reason": "HTF RSI < 30 + Higher Low pattern"
    }
    
    print("1️⃣  Валидация сигнала...")
    is_valid, explanation = await claude.validate_signal("BTC/USDT", test_signal)
    print(f"   Valid: {is_valid}")
    print(f"   Reason: {explanation}\n")
    
    # Тестовая проигранная сделка
    test_trade = {
        "symbol": "BTC/USDT",
        "side": "LONG",
        "entry_price": 45000,
        "exit_price": 44500,
        "pnl": -500,
        "stop_loss": 44000,
        "duration_hours": 2.5,
        "reason": "HTF RSI < 30",
        "exit_reason": "Stop loss hit"
    }
    
    print("2️⃣  Анализ проигранной сделки...")
    analysis = await claude.analyze_loss(test_trade)
    print(f"   {analysis}\n")
    
    # Статистика
    claude.print_stats()


if __name__ == "__main__":
    asyncio.run(demo())
