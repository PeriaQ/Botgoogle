#!/usr/bin/env python3
"""
Анализатор торговой стратегии через Claude API
Для trading_bot_v8_x.py на mexc-commodities-bot

Использование:
    python3 strategy_analyzer.py
"""

import json
import os
from datetime import datetime
from pathlib import Path
from anthropic import Anthropic

# ============================================================================
# КОНФИГУРАЦИЯ
# ============================================================================

ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY")
if not ANTHROPIC_API_KEY:
    raise ValueError(
        "ANTHROPIC_API_KEY не установлен!\n"
        "Установи: export ANTHROPIC_API_KEY='sk-ant-...'"
    )

BOT_CONFIG = {
    "name": "mexc-commodities-bot v8.2",
    "pair": "BTC/USDT",
    "timeframe": "1h",
    "leverage": 10,
    "max_position_size": 0.5,
    "risk_per_trade": 0.02,
    "entry_rules": {
        "long": ["HTF RSI < 30", "Trend signal BULLISH", "Market structure HL"],
        "short": ["HTF RSI > 70", "Trend signal BEARISH", "Market structure LH"],
    },
    "exit_rules": {
        "stops": "ATR x 2",
        "take_profit": "2:1 risk/reward minimum",
    },
    "ai_filters": {
        "MM_trap_detection": True,
        "liquidity_zone_analysis": True,
        "regime_detection_ollama": True,
    }
}

# ============================================================================
# КЛИЕНТ CLAUDE API
# ============================================================================

client = Anthropic()


class StrategyAnalyzer:
    """Анализирует торговую стратегию через Claude"""
    
    def __init__(self):
        self.conversation_history = []
        self.analysis_results = {}
    
    def _send_message(self, content: str, model: str = "claude-opus-4-20250514") -> str:
        """Отправляет сообщение в Claude и возвращает ответ"""
        self.conversation_history.append({
            "role": "user",
            "content": content
        })
        
        response = client.messages.create(
            model=model,
            max_tokens=2000,
            messages=self.conversation_history
        )
        
        assistant_message = response.content[0].text
        self.conversation_history.append({
            "role": "assistant",
            "content": assistant_message
        })
        
        return assistant_message
    
    def analyze_configuration(self):
        """Анализирует конфигурацию стратегии"""
        print("\n" + "="*70)
        print("📋 АНАЛИЗ КОНФИГУРАЦИИ СТРАТЕГИИ")
        print("="*70)
        
        prompt = f"""
        Анализируй конфигурацию моей торговой стратегии:
        
        ```json
        {json.dumps(BOT_CONFIG, indent=2)}
        ```
        
        Дай оценку по пунктам:
        1. Логичность entry rules (достаточно ли условий?)
        2. Адекватность stop loss (ATR x 2)
        3. Уровень leverage (10x) - рисковано ли?
        4. Risk per trade (2%) - оптимально ли?
        5. Что хорошо, что нужно улучшить
        
        Дай конкретные рекомендации.
        """
        
        analysis = self._send_message(prompt)
        self.analysis_results["configuration"] = analysis
        print(analysis)
        
        return analysis
    
    def analyze_trades(self, trades_data: list):
        """Анализирует реальные торговые сделки"""
        print("\n" + "="*70)
        print("📊 АНАЛИЗ РЕАЛЬНЫХ СДЕЛОК")
        print("="*70)
        
        # Вычисляем метрики
        total_trades = len(trades_data)
        winning_trades = [t for t in trades_data if t.get("pnl", 0) > 0]
        losing_trades = [t for t in trades_data if t.get("pnl", 0) < 0]
        
        win_rate = len(winning_trades) / total_trades if total_trades > 0 else 0
        avg_win = sum(t["pnl"] for t in winning_trades) / len(winning_trades) if winning_trades else 0
        avg_loss = sum(abs(t["pnl"]) for t in losing_trades) / len(losing_trades) if losing_trades else 0
        
        metrics = {
            "total_trades": total_trades,
            "winning_trades": len(winning_trades),
            "losing_trades": len(losing_trades),
            "win_rate": f"{win_rate*100:.1f}%",
            "avg_win": f"${avg_win:.2f}",
            "avg_loss": f"${avg_loss:.2f}",
            "profit_factor": avg_win / avg_loss if avg_loss > 0 else 0,
        }
        
        prompt = f"""
        Анализируй эти торговые сделки:
        
        МЕТРИКИ:
        {json.dumps(metrics, indent=2)}
        
        ПОСЛЕДНИЕ СДЕЛКИ (последние 15):
        {json.dumps(trades_data[-15:], indent=2)}
        
        Анализируй:
        1. Win rate {metrics['win_rate']} - нормально ли?
        2. Profit factor {metrics['profit_factor']:.2f} - достаточно ли?
        3. Паттерны проигрышей - почему теряем?
        4. Когда работает хорошо, когда плохо?
        5. Что нужно изменить в стратегии?
        
        Дай конкретные и операционные рекомендации.
        """
        
        analysis = self._send_message(prompt)
        self.analysis_results["trades"] = analysis
        print(analysis)
        
        return analysis
    
    def debug_signal_issues(self, failed_signals: list):
        """Анализирует проблемные сигналы"""
        print("\n" + "="*70)
        print("🐛 ОТЛАДКА ПРОБЛЕМНЫХ СИГНАЛОВ")
        print("="*70)
        
        prompt = f"""
        Вот сигналы которые привели к убыткам:
        
        {json.dumps(failed_signals, indent=2)}
        
        Анализируй:
        1. Были ли это false signals (неправильные сигналы)?
        2. Или стратегия была правильной, но плохой exit?
        3. Общие паттерны в проигрышных сигналах
        4. Какие условия нужны чтобы отфильтровать эти баги?
        5. Нужен ли дополнительный AI фильтр?
        
        Предложи конкретное решение для фильтрации.
        """
        
        analysis = self._send_message(prompt)
        self.analysis_results["failed_signals"] = analysis
        print(analysis)
        
        return analysis
    
    def suggest_improvements(self):
        """Предлагает улучшения на основе анализа"""
        print("\n" + "="*70)
        print("🚀 РЕКОМЕНДАЦИИ ПО УЛУЧШЕНИЮ")
        print("="*70)
        
        prompt = """
        На основе всего анализа выше, дай топ-5 приоритетных улучшений для стратегии.
        
        Для каждого:
        1. Что улучшить
        2. Почему это поможет
        3. Как реализовать (с кодом или параметрами)
        4. Каков будет ожидаемый эффект
        
        Fokus на практические и быстрые улучшения, не на переделку всего.
        """
        
        improvements = self._send_message(prompt)
        self.analysis_results["improvements"] = improvements
        print(improvements)
        
        return improvements
    
    def save_report(self, filename: str = None):
        """Сохраняет отчёт анализа"""
        if not filename:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"strategy_analysis_{timestamp}.json"
        
        report = {
            "timestamp": datetime.now().isoformat(),
            "config": BOT_CONFIG,
            "analysis": self.analysis_results
        }
        
        with open(filename, 'w') as f:
            json.dump(report, f, indent=2, ensure_ascii=False)
        
        print(f"\n✅ Отчёт сохранён в {filename}")
        return filename


# ============================================================================
# ПРИМЕРЫ ДАННЫХ
# ============================================================================

def get_sample_trades() -> list:
    """Генерирует примеры сделок для тестирования"""
    return [
        {
            "id": 1,
            "symbol": "BTC/USDT",
            "side": "LONG",
            "entry_price": 44500,
            "exit_price": 45200,
            "pnl": 700,
            "duration_hours": 2.5,
            "reason": "HTF RSI < 30 + Trend BULLISH",
            "timestamp": "2024-01-15 10:30"
        },
        {
            "id": 2,
            "symbol": "BTC/USDT",
            "side": "SHORT",
            "entry_price": 45500,
            "exit_price": 45300,
            "pnl": 200,
            "duration_hours": 1.2,
            "reason": "HTF RSI > 70 + Lower High",
            "timestamp": "2024-01-15 14:00"
        },
        {
            "id": 3,
            "symbol": "BTC/USDT",
            "side": "LONG",
            "entry_price": 45000,
            "exit_price": 44200,
            "pnl": -800,
            "duration_hours": 0.8,
            "reason": "False signal - MM trap",
            "timestamp": "2024-01-15 18:30"
        },
        {
            "id": 4,
            "symbol": "BTC/USDT",
            "side": "LONG",
            "entry_price": 43800,
            "exit_price": 44600,
            "pnl": 800,
            "duration_hours": 3.1,
            "reason": "HTF RSI < 20 + Break above resistance",
            "timestamp": "2024-01-16 08:00"
        },
        {
            "id": 5,
            "symbol": "BTC/USDT",
            "side": "SHORT",
            "entry_price": 44800,
            "exit_price": 45200,
            "pnl": -400,
            "duration_hours": 1.5,
            "reason": "Stopped out - weak signal",
            "timestamp": "2024-01-16 15:00"
        },
    ]


def get_sample_failed_signals() -> list:
    """Примеры сигналов которые привели к убыткам"""
    return [
        {
            "signal": "SHORT",
            "htf_rsi": 75,
            "trend": "BEARISH",
            "market_structure": "Lower High",
            "entry": 45200,
            "stop_loss": 46100,
            "exit": 45800,
            "pnl": -600,
            "reason": "Market bounced sharply - was MM trap"
        },
        {
            "signal": "LONG",
            "htf_rsi": 28,
            "trend": "BULLISH",
            "market_structure": "Higher Low",
            "entry": 45000,
            "stop_loss": 44100,
            "exit": 44200,
            "pnl": -800,
            "reason": "False breakout - no follow-through"
        },
    ]


# ============================================================================
# MAIN
# ============================================================================

def main():
    """Основная функция - запускает полный анализ"""
    print("\n" + "="*70)
    print("🤖 CLAUDE AI STRATEGY ANALYZER для Trading Bot v8.2")
    print("="*70)
    print(f"API Key: {ANTHROPIC_API_KEY[:20]}...")
    print(f"Bot: {BOT_CONFIG['name']}")
    print("="*70)
    
    analyzer = StrategyAnalyzer()
    
    # Шаг 1: Анализ конфигурации
    analyzer.analyze_configuration()
    
    # Шаг 2: Анализ реальных сделок
    sample_trades = get_sample_trades()
    analyzer.analyze_trades(sample_trades)
    
    # Шаг 3: Отладка проблемных сигналов
    failed_signals = get_sample_failed_signals()
    analyzer.debug_signal_issues(failed_signals)
    
    # Шаг 4: Рекомендации по улучшению
    analyzer.suggest_improvements()
    
    # Шаг 5: Сохранение отчёта
    report_file = analyzer.save_report()
    
    print("\n" + "="*70)
    print("✅ АНАЛИЗ ЗАВЕРШЁН")
    print("="*70)
    print(f"📄 Полный отчёт: {report_file}")
    print("\nСмета расходов API:")
    print("  - Конфигурация: ~$0.02")
    print("  - Сделки: ~$0.03")
    print("  - Сигналы: ~$0.02")
    print("  - Улучшения: ~$0.03")
    print("  ИТОГО: ~$0.10 за полный анализ ✅")


if __name__ == "__main__":
    main()
