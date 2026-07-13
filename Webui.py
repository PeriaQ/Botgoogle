#!/usr/bin/env python3
"""
Bot Dashboard — webui.py
Flask + SocketIO real-time dashboard for trading_bot_v8_3
"""

# eventlet monkey-patch MUST happen before any other imports
# Without this, eventlet can't manage I/O properly and the dashboard crashes
import eventlet
eventlet.monkey_patch()

import os
import json
import time
import subprocess
import signal
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from collections import deque

import hmac
from flask import Flask, render_template_string, jsonify, request
from flask_socketio import SocketIO

from backtest_api import read_backtest_equity_log, read_backtest_trades


app = Flask(__name__)
app.config["SECRET_KEY"] = "botdashboard2024"
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="eventlet")

# ==================== SETTINGS SCHEMA ====================

SETTINGS_SCHEMA = [
    {
        "group": "Торговля",
        "fields": [
            {"key": "TRAINING_MODE",      "type": "select", "options": ["0", "1"], "default": "0",  "desc": "Режим обучения (0=live, 1=training)"},
            {"key": "TRADE_USD_MIN",      "type": "number", "default": "10",  "desc": "Мин. размер сделки (USDT)"},
            {"key": "TRADE_USD_MAX",      "type": "number", "default": "50",  "desc": "Макс. размер сделки (USDT)"},
            {"key": "BTC_TRADE_USD",      "type": "number", "default": "50",  "desc": "Размер BTC сделки (USDT)"},
            {"key": "BTC_LEVERAGE",       "type": "number", "default": "5",   "desc": "Плечо для BTC"},
            {"key": "MAX_OPEN_POSITIONS", "type": "number", "default": "6",   "desc": "Макс. открытых позиций"},
            {"key": "MAX_POSITION_HOURS", "type": "number", "default": "8",   "desc": "Макс. время позиции (часы)"},
            {"key": "TIMEFRAME",          "type": "select", "options": ["1m","3m","5m","15m","30m","1h","4h"], "default": "5m", "desc": "Основной таймфрейм"},
            {"key": "TIMEFRAME_HTF",      "type": "select", "options": ["5m","15m","30m","1h","4h"], "default": "15m", "desc": "Старший таймфрейм"},
        ],
    },
    {
        "group": "Сигнал / ML",
        "fields": [
            {"key": "SIGNAL_THRESHOLD",   "type": "number", "default": "0.20", "desc": "Порог сигнала"},
            {"key": "RSI_SHORT",          "type": "number", "default": "52",   "desc": "RSI порог (шорт)"},
            {"key": "ML_MIN_SCORE",       "type": "number", "default": "0.55", "desc": "Мин. ML score"},
            {"key": "ML_UPDATE_INTERVAL", "type": "number", "default": "30",   "desc": "Интервал обновления ML (мин)"},
            {"key": "RVOL_MIN",           "type": "number", "default": "0.5",  "desc": "Мин. RVOL"},
            {"key": "KELLY_FRACTION",     "type": "number", "default": "0.15", "desc": "Kelly fraction"},
            {"key": "COOLDOWN_SECONDS",   "type": "number", "default": "300",  "desc": "Кулдаун между сделками (сек)"},
            {"key": "HYBRID_RULE_WEIGHT", "type": "number", "default": "0.80", "desc": "Вес правил в hybrid scoring (0-1)"},
        ],
    },
    {
        "group": "Risk Management",
        "fields": [
            {"key": "ATR_SL_MULT",        "type": "number", "default": "1.8",  "desc": "ATR множитель для SL"},
            {"key": "ATR_TP_MULT",        "type": "number", "default": "4.0",  "desc": "ATR множитель для TP"},
            {"key": "ATR_TRAIL_TRIGGER",  "type": "number", "default": "1.5",  "desc": "ATR трейлинг триггер"},
            {"key": "ATR_BREAKEVEN_TRIGGER", "type": "number", "default": "1.25", "desc": "ATR break-even триггер"},
            {"key": "PARTIAL_CLOSE_PCT",  "type": "number", "default": "50",   "desc": "Частичное закрытие (%)"},
            {"key": "MAX_DRAWDOWN_PCT",   "type": "number", "default": "20",   "desc": "Макс. просадка (%)"},
            {"key": "MAX_SAME_DIRECTION", "type": "number", "default": "4",    "desc": "Макс. позиций в одну сторону"},
        ],
    },
    {
        "group": "Фильтры входа",
        "fields": [
            {"key": "SYMBOL_BLACKLIST",   "type": "text",   "default": "IOTA,ARB,ENA,XLM,KAVA,TRX,TON", "desc": "Черный список символов (через запятую)"},
            {"key": "SYMBOL_WHITELIST",   "type": "text",   "default": "DYDX,APT,SUI,CHZ,DOT,AVAX,TAO", "desc": "Приоритетные символы (через запятую)"},
            {"key": "WHITELIST_SIZE_BOOST", "type": "number", "default": "0.15", "desc": "Буст размера для whitelist (+%)"},
            {"key": "BLOCKED_HOURS_UTC",  "type": "text",   "default": "2,5,9,22", "desc": "Заблокированные часы UTC"},
            {"key": "LONG_RSI_MIN",       "type": "number", "default": "40",   "desc": "Мин. RSI для LONG (ниже = блок)"},
            {"key": "SHORT_RSI_BIAS_THRESHOLD_MULT", "type": "number", "default": "0.85", "desc": "Множитель порога SHORT при RSI 50-70"},
            {"key": "SIDEWAYS_MIN_ML_CONF", "type": "number", "default": "0.5", "desc": "Мин. ML conf в SIDEWAYS"},
            {"key": "SIDEWAYS_RVOL_MIN",  "type": "number", "default": "0.5",  "desc": "Мин. RVOL в SIDEWAYS"},
            {"key": "SIDEWAYS_RVOL_MAX",  "type": "number", "default": "1.0",  "desc": "Макс. RVOL в SIDEWAYS"},
            {"key": "LONG_SIZE_MULT",     "type": "number", "default": "0.75", "desc": "Множитель размера LONG"},
            {"key": "SHORT_SIZE_MULT",    "type": "number", "default": "1.25", "desc": "Множитель размера SHORT"},
        ],
    },
    {
        "group": "Макро Новости",
        "fields": [
            {"key": "NEWS_FILTER_ENABLED", "type": "select", "options": ["true", "false"], "default": "true", "desc": "Блокировать торговлю перед макроновостями?"},
            {"key": "NEWS_BLOCK_BEFORE_MIN", "type": "number", "default": "18", "desc": "Блокировка ДО новости (минуты)"},
            {"key": "NEWS_BLOCK_AFTER_MIN", "type": "number", "default": "18", "desc": "Блокировка ПОСЛЕ новости (минуты)"},
        ],
    },
    {
        "group": "Биржа / API",
        "fields": [
            {"key": "EXCHANGE",    "type": "select", "options": ["binance","bybit","okx"], "default": "binance", "desc": "Биржа"},
            {"key": "API_KEY",     "type": "text",   "default": "", "desc": "API ключ"},
            {"key": "API_SECRET",  "type": "text",   "default": "", "desc": "API секрет"},
            {"key": "TESTNET",     "type": "select", "options": ["0","1"], "default": "0", "desc": "Тестнет (0=нет, 1=да)"},
        ],
    },
    {
        "group": "AI / Ollama",
        "fields": [
            {"key": "OLLAMA_MODEL",       "type": "text",   "default": "llama3.2:3b", "desc": "Модель Ollama"},
            {"key": "OLLAMA_URL",         "type": "text",   "default": "http://localhost:11434/api/chat", "desc": "URL Ollama API"},
            {"key": "AI_REGIME_INTERVAL", "type": "number", "default": "15", "desc": "Интервал AI анализа (мин)"},
        ],
    },
    {
        "group": "Gemini AI",
        "fields": [
            {"key": "GEMINI_ENABLED",          "type": "select", "options": ["true", "false"], "default": "true",  "desc": "Включить/выключить Gemini"},
            {"key": "GEMINI_API_KEY",          "type": "text",   "default": "", "desc": "API ключ Gemini"},
            {"key": "GEMINI_MODEL",            "type": "select", "options": ["gemini-2.0-flash","gemini-1.5-pro","gemini-1.5-flash"], "default": "gemini-2.0-flash", "desc": "Модель Gemini"},
            {"key": "GEMINI_REGIME_INTERVAL",  "type": "number", "default": "300", "desc": "Интервал анализа режима (сек)"},
            {"key": "GEMINI_EXIT_INTERVAL",    "type": "number", "default": "300", "desc": "Интервал анализа выходов (сек)"},
        ],
    },
    {
        "group": "Claude AI",
        "fields": [
            {"key": "CLAUDE_SIGNAL_VALIDATION", "type": "select", "options": ["true", "false"], "default": "true",  "desc": "Включить/выключить валидацию сигналов Claude"},
            {"key": "ANTHROPIC_API_KEY",        "type": "text",   "default": "", "desc": "API ключ Anthropic (Claude)"},
        ],
    },
]

SETTINGS_FILE = Path(__file__).parent / "bot_settings.json"
ENV_FILE = Path(__file__).parent / ".env"
_settings_lock = threading.Lock()
MASKED_SECRET_VALUE = "********"
SECRET_SETTING_KEYS = {
    "API_KEY",
    "API_SECRET",
    "BINANCE_API_KEY",
    "BINANCE_API_SECRET",
    "GEMINI_API_KEY",
    "ANTHROPIC_API_KEY",
    "TELEGRAM_TOKEN",
    "TELEGRAM_CHAT_ID",
    "WEBUI_PASSWORD",
}

PERIOD_SECONDS = {"1h": 3600, "4h": 14400, "24h": 86400, "7d": 604800, "all": None}

REGIME_RE = re.compile(r"(?:regime=|[|]\s*|AI\s+Regime\s*→\s*)(BULLISH|BEARISH|SIDEWAYS|CHOP|NEUTRAL|TREND_BULL|TREND_BEAR)\b", re.IGNORECASE)


def detect_market_regime_from_log() -> str:
    """Best-effort regime detection from latest bot.log lines."""
    log_path = Path(__file__).parent / "bot.log"
    if not log_path.exists():
        return "N/A"
    try:
        with open(log_path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            read_size = min(size, 64 * 1024)
            f.seek(-read_size, 2)
            chunk = f.read().decode("utf-8", errors="ignore")
        for line in reversed(chunk.splitlines()):
            m = REGIME_RE.search(line)
            if m:
                return m.group(1)
    except Exception:
        pass
    return "N/A"


def measure_binance_ping_ms() -> int:
    """Simple HTTP ping to Binance public API in milliseconds."""
    url = "https://fapi.binance.com/fapi/v1/time"
    req = urllib.request.Request(url, headers={"User-Agent": "bot-webui/1.0"})
    started = time.perf_counter()
    with urllib.request.urlopen(req, timeout=5) as resp:
        resp.read(1)
    return int((time.perf_counter() - started) * 1000)


def _get_defaults():
    defaults = {}
    for group in SETTINGS_SCHEMA:
        for f in group["fields"]:
            defaults[f["key"]] = f["default"]
    return defaults


def _schema_keys():
    keys = set()
    for group in SETTINGS_SCHEMA:
        for f in group["fields"]:
            keys.add(f["key"])
    return keys


def _is_secret_setting(key: str) -> bool:
    upper = key.upper()
    return (
        key in SECRET_SETTING_KEYS
        or upper.endswith("_SECRET")
        or upper.endswith("_TOKEN")
        or upper.endswith("_PASSWORD")
        or upper.endswith("_API_KEY")
    )


def _read_env_values():
    values = {}
    if not ENV_FILE.exists():
        return values
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def _write_env_values(updates):
    if not updates:
        return
    env_lines = ENV_FILE.read_text(encoding="utf-8").splitlines() if ENV_FILE.exists() else []
    applied = set()
    new_lines = []
    for eline in env_lines:
        stripped = eline.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key = stripped.split("=", 1)[0].strip()
            if key in updates:
                new_lines.append(f"{key}={updates[key]}")
                applied.add(key)
                continue
        new_lines.append(eline)
    for key, value in updates.items():
        if key not in applied:
            new_lines.append(f"{key}={value}")
    tmp_file = ENV_FILE.with_name(".env.tmp")
    tmp_file.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
    tmp_file.replace(ENV_FILE)


def _load_settings_unlocked():
    values = _get_defaults()
    env_values = _read_env_values()
    for key in _schema_keys():
        if key in env_values:
            values[key] = env_values[key]
    return values


def _redact_settings(values):
    public = {}
    for key, value in values.items():
        if _is_secret_setting(key):
            public[key] = MASKED_SECRET_VALUE if str(value or "") else ""
        else:
            public[key] = value
    return public


def _write_settings_cache(values):
    env_values = _read_env_values()
    cache = {
        "_meta": {
            "source": ".env",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "secrets_excluded": True,
            "note": "Runtime settings are read from .env. This file is a UI cache only.",
        }
    }
    for key in sorted(set(env_values) | _schema_keys()):
        if _is_secret_setting(key):
            continue
        value = env_values.get(key, values.get(key))
        if value is not None:
            cache[key] = str(value)
    tmp_file = SETTINGS_FILE.with_name("bot_settings.json.tmp")
    tmp_file.write_text(json.dumps(cache, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp_file.replace(SETTINGS_FILE)


def load_settings():
    with _settings_lock:
        return _load_settings_unlocked()


def save_settings(new_values):
    with _settings_lock:
        allowed_keys = _schema_keys()
        updates = {}
        for key, value in new_values.items():
            if key not in allowed_keys:
                continue
            value = str(value)
            if _is_secret_setting(key) and value in ("", MASKED_SECRET_VALUE):
                continue
            updates[key] = value
        _write_env_values(updates)
        for key, value in updates.items():
            os.environ[key] = str(value)
        saved = _load_settings_unlocked()
        _write_settings_cache(saved)
        return _redact_settings(saved)


HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>AMR V9.1 Dashboard</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Orbitron:wght@400;500;600;700;800;900&family=Share+Tech+Mono&family=Outfit:wght@400;500;600;700;800&family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
<script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.7.4/socket.io.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.2/dist/chart.umd.min.js"></script>
<style>
    :root {
        --bg: #020306;
        --card: rgba(4, 7, 15, 0.85);
        --card2: rgba(8, 14, 28, 0.75);
        --border: rgba(0, 243, 255, 0.15);
        --border-hover: rgba(0, 243, 255, 0.4);
        --green: #39ff14;
        --red: #ff005f;
        --yellow: #ffd700;
        --blue: #00f3ff;
        --purple: #b900ff;
        --text: #e0e6ed;
        --muted: #596b82;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
        background-color: var(--bg);
        background-image: 
            radial-gradient(circle at 50% 0%, rgba(0, 176, 255, 0.15) 0%, transparent 60%),
            linear-gradient(rgba(255, 255, 255, 0.005) 1px, transparent 1px),
            linear-gradient(90deg, rgba(255, 255, 255, 0.005) 1px, transparent 1px);
        background-size: 100% 100%, 24px 24px, 24px 24px;
        color: var(--text);
        font-family: 'Inter', system-ui, sans-serif;
        font-size: 13px;
        min-height: 100vh;
        letter-spacing: -0.1px;
    }

    /* ── Header ── */
    .header {
        background: var(--card);
        backdrop-filter: blur(20px);
        -webkit-backdrop-filter: blur(20px);
        border-bottom: 2px solid var(--border);
        padding: 14px 24px;
        display: flex;
        align-items: center;
        gap: 18px;
        position: sticky;
        top: 0;
        z-index: 100;
        box-shadow: 0 4px 30px rgba(0, 0, 0, 0.5), 0 0 20px rgba(0, 176, 255, 0.1);
    }
    .header h1 {
        font-family: 'Outfit', sans-serif;
        font-size: 18px;
        color: var(--blue);
        font-weight: 800;
        letter-spacing: 0.5px;
        text-shadow: 0 0 12px rgba(0, 210, 255, 0.4);
    }
    .brand { display: flex; align-items: center; gap: 12px; min-width: 135px; }
    .btc-logo {
        width: 30px;
        height: 30px;
        border-radius: 50%;
        flex: 0 0 30px;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        background: radial-gradient(circle at 35% 28%, #fff1a6 0%, #f4c542 38%, #d18a00 72%, #8f5b00 100%);
        border: 1px solid rgba(255, 211, 88, .9);
        color: #211300;
        font-family: 'Outfit', sans-serif;
        font-size: 19px;
        font-weight: 900;
        line-height: 1;
        box-shadow: 0 0 20px rgba(210, 153, 34, .45);
    }
    .brand-title {
        margin: 0;
        color: #f0f6fc;
        font-family: 'Outfit', sans-serif;
        font-size: 17px;
        font-weight: 800;
        letter-spacing: .3px;
        white-space: nowrap;
        text-shadow: 0 0 8px rgba(255, 255, 255, 0.1);
    }
    .brand-title .brand-version { color: var(--yellow); text-shadow: 0 0 10px rgba(255, 214, 0, 0.4); }
    .status-dot { width: 10px; height: 10px; border-radius: 50%; background: var(--red); flex-shrink: 0; }
    .status-dot.running {
        background: var(--green);
        box-shadow: 0 0 12px var(--green);
        animation: pulse 2s infinite;
    }
    @keyframes pulse {
        0%, 100% { opacity: 1; box-shadow: 0 0 0 0 rgba(0, 255, 135, 0.6); }
        50% { opacity: .6; box-shadow: 0 0 0 10px rgba(0, 255, 135, 0); }
    }
    .pid-badge {
        background: rgba(0, 176, 255, 0.05);
        border: 1px solid var(--border);
        border-radius: 6px;
        padding: 6px 14px;
        color: var(--blue);
        font-family: 'Outfit', sans-serif;
        font-size: 11px;
        font-weight: 700;
        line-height: 1.15;
        letter-spacing: .3px;
        text-transform: uppercase;
        box-shadow: 0 0 8px rgba(0, 176, 255, 0.1);
    }
    .btn {
        padding: 7px 18px;
        border: 1px solid var(--border);
        border-radius: 6px;
        cursor: pointer;
        font-size: 12px;
        font-family: inherit;
        font-weight: 700;
        letter-spacing: 0.2px;
        transition: all 0.25s cubic-bezier(0.4, 0, 0.2, 1);
        text-transform: uppercase;
    }
    .btn:hover { opacity: 1; transform: translateY(-1px); }
    .btn-green {
        background: var(--green);
        border-color: var(--green);
        color: #020306;
        box-shadow: 0 0 12px rgba(0, 255, 135, 0.25);
    }
    .btn-green:hover { box-shadow: 0 0 20px rgba(0, 255, 135, 0.6); }
    .btn-red {
        background: var(--red);
        border-color: var(--red);
        color: #ffffff;
        box-shadow: 0 0 12px rgba(255, 0, 85, 0.3);
    }
    .btn-red:hover { box-shadow: 0 0 20px rgba(255, 0, 85, 0.6); }
    .btn-ghost {
        background: rgba(255, 255, 255, 0.01);
        border-color: var(--border);
        color: var(--text);
    }
    .btn-ghost:hover {
        border-color: var(--blue);
        color: var(--blue);
        box-shadow: 0 0 14px rgba(0, 210, 255, 0.25);
    }
    .btn:disabled { opacity: 0.2; cursor: not-allowed; transform: none !important; box-shadow: none !important; }

    /* ── Tab nav ── */
    .tab-nav {
        background: var(--card);
        backdrop-filter: blur(10px);
        -webkit-backdrop-filter: blur(10px);
        border-bottom: 1px solid var(--border);
        display: flex;
        gap: 6px;
        padding: 0 24px;
    }
    .tab-btn {
        padding: 15px 22px;
        cursor: pointer;
        font-size: 13px;
        font-family: 'Outfit', sans-serif;
        font-weight: 700;
        background: none;
        border: none;
        color: var(--muted);
        border-bottom: 2px solid transparent;
        transition: all 0.25s ease;
        white-space: nowrap;
        letter-spacing: 0.3px;
    }
    .tab-btn:hover { color: var(--text); }
    .tab-btn.active {
        color: var(--blue);
        border-bottom-color: var(--blue);
        font-weight: 800;
        text-shadow: 0 0 10px rgba(0, 210, 255, 0.4);
    }
    .tab-pane { display: none; animation: fadeIn 0.25s cubic-bezier(0.4, 0, 0.2, 1); }
    .tab-pane.active { display: block; }
    @keyframes fadeIn {
        from { opacity: 0; transform: translateY(8px); }
        to { opacity: 1; transform: translateY(0); }
    }

    /* ── Layout helpers ── */
    .page-pad { padding: 22px 24px; }
    .grid-4 { display: grid; grid-template-columns: repeat(4, 1fr); gap: 16px; margin-bottom: 20px; }
    .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
    .grid-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 16px; }
    @media(max-width:960px){ .grid-4{grid-template-columns:1fr 1fr;} .grid-3{grid-template-columns:1fr 1fr;} }
    @media(max-width:600px){ .grid-4{grid-template-columns:1fr;} .grid-2{grid-template-columns:1fr;} .grid-3{grid-template-columns:1fr;} }

    /* ── Card ── */
    .card {
        background: var(--card);
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border: 1px solid var(--border);
        border-radius: 10px;
        padding: 18px;
        box-shadow: 0 0 25px rgba(0, 176, 255, 0.04), inset 0 0 10px rgba(0, 176, 255, 0.04);
        position: relative;
    }
    .card-title {
        font-family: 'Outfit', sans-serif;
        font-size: 11px;
        color: var(--muted);
        text-transform: uppercase;
        letter-spacing: 1.8px;
        margin-bottom: 14px;
        font-weight: 700;
        display: flex;
        align-items: center;
        gap: 6px;
    }
    .card-title::before {
        content: '';
        display: inline-block;
        width: 3px;
        height: 11px;
        background: var(--blue);
        box-shadow: 0 0 6px var(--blue);
    }

    /* ── KPI card ── */
    .kpi-card {
        background: var(--card);
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border: 1px solid var(--border);
        border-radius: 10px;
        padding: 16px 20px;
        box-shadow: 0 0 25px rgba(0, 176, 255, 0.04), inset 0 0 10px rgba(0, 176, 255, 0.04);
        transition: all 0.25s ease;
    }
    .kpi-card:hover {
        transform: translateY(-2px);
        border-color: var(--border-hover);
        box-shadow: 0 0 20px rgba(0, 210, 255, 0.15), inset 0 0 12px rgba(0, 210, 255, 0.05);
    }
    .kpi-label {
        font-family: 'Outfit', sans-serif;
        font-size: 10px;
        color: var(--muted);
        text-transform: uppercase;
        letter-spacing: 1.4px;
        margin-bottom: 8px;
        font-weight: 600;
    }
    .kpi-value {
        font-family: 'Orbitron', sans-serif;
        font-size: 30px;
        font-weight: 900;
        line-height: 1;
        letter-spacing: -0.5px;
        color: var(--text);
        text-shadow: 0 0 12px rgba(0, 243, 255, 0.35);
    }
    .kpi-sub { font-size: 11px; color: var(--muted); margin-top: 6px; }

    /* ── Stat rows ── */
    .stat-row { display: flex; justify-content: space-between; align-items: center; padding: 7px 0; border-bottom: 1px solid rgba(255,255,255,0.02); }
    .stat-row:last-child { border-bottom: none; }
    .stat-label { color: var(--muted); font-size: 12px; }

    /* ── Colors ── */
    .val-green  { color: var(--green); text-shadow: 0 0 12px rgba(0, 255, 135, 0.35); font-weight: 700; }
    .val-red    { color: var(--red); text-shadow: 0 0 12px rgba(255, 0, 85, 0.35); font-weight: 700; }
    .val-blue   { color: var(--blue); text-shadow: 0 0 12px rgba(0, 210, 255, 0.35); font-weight: 700; }
    .val-yellow { color: var(--yellow); text-shadow: 0 0 12px rgba(255, 214, 0, 0.35); font-weight: 700; }
    .val-purple { color: var(--purple); text-shadow: 0 0 12px rgba(204, 0, 255, 0.35); font-weight: 700; }
    .text-muted { color: var(--muted); }

    /* ── Position cards ── */
    .pos-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(320px, 1fr)); gap: 16px; }
    .pos-card {
        background: var(--card2);
        backdrop-filter: blur(8px);
        -webkit-backdrop-filter: blur(8px);
        border: 1px solid var(--border);
        border-radius: 10px;
        padding: 18px;
        box-shadow: 0 6px 20px rgba(0,0,0,0.3);
        transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
        position: relative;
        overflow: hidden;
    }
    .pos-card:hover {
        transform: translateY(-4px);
        border-color: var(--border-hover);
        box-shadow: 0 0 25px rgba(0, 210, 255, 0.25), inset 0 0 12px rgba(0, 210, 255, 0.05);
    }
    .pos-card.long-card  { border-left: 3px solid var(--green); }
    .pos-card.long-card:hover { border-color: rgba(0, 255, 135, 0.5); box-shadow: 0 0 25px rgba(0, 255, 135, 0.25); }
    .pos-card.short-card { border-left: 3px solid var(--red); }
    .pos-card.short-card:hover { border-color: rgba(255, 0, 85, 0.5); box-shadow: 0 0 25px rgba(255, 0, 85, 0.25); }
    
    .pos-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 14px; }
    .pos-sym { font-family: 'Outfit', sans-serif; font-size: 18px; font-weight: 800; color: var(--text); }
    .pos-badge { padding: 4px 14px; border-radius: 4px; font-size: 11px; font-weight: 800; letter-spacing: 0.5px; text-transform: uppercase; }
    .pos-badge.long  { background: rgba(0,255,135,.08); color: var(--green); border: 1px solid rgba(0,255,135,.25); box-shadow: 0 0 8px rgba(0,255,135,0.1); }
    .pos-badge.short { background: rgba(255,0,85,.08); color: var(--red);   border: 1px solid rgba(255,0,85,.25); box-shadow: 0 0 8px rgba(255,0,85,0.1); }
    .pos-fields { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; }
    .pos-field { background: rgba(2, 4, 8, 0.55); border: 1px solid rgba(255,255,255,0.01); border-radius: 6px; padding: 8px 10px; }
    .pos-field-label { font-size: 9px; color: var(--muted); text-transform: uppercase; letter-spacing: 1px; margin-bottom: 4px; font-weight: 700; }
    .pos-field-value { font-size: 13px; font-weight: 600; }
    .pos-footer { margin-top: 14px; display: flex; justify-content: space-between; font-size: 11px; color: var(--muted); }
    .pnl-bar { height: 4px; border-radius: 2px; margin-top: 10px; background: rgba(255,255,255,0.03); overflow: hidden; }
    .pnl-bar-fill { height: 100%; border-radius: 2px; transition: width .4s cubic-bezier(0.4, 0, 0.2, 1); }

    /* ── Position Chart ── */
    .pos-chart-wrap { margin-top: 14px; border-radius: 8px; overflow: hidden; border: 1px solid rgba(0,176,255,0.12); background: #0a0e1a; }
    .pos-chart-header { display: flex; justify-content: space-between; align-items: center; padding: 6px 10px; border-bottom: 1px solid rgba(0,176,255,0.08); }
    .pos-chart-label { font-size: 9px; font-weight: 700; color: var(--muted); text-transform: uppercase; letter-spacing: 1px; }
    .pos-chart-tfs { display: flex; gap: 2px; }
    .chart-tf-btn { padding: 2px 7px; border-radius: 3px; border: 1px solid rgba(0,176,255,0.15); background: transparent; color: var(--muted); font-size: 9px; font-weight: 700; cursor: pointer; transition: all 0.2s; font-family: inherit; }
    .chart-tf-btn:hover { color: var(--text); border-color: rgba(0,176,255,0.4); }
    .chart-tf-btn.active { background: rgba(0,176,255,0.15); color: var(--blue); border-color: rgba(0,176,255,0.5); }
    .pos-chart-iframe { display: block; width: 100%; height: 160px; border: none; }

    /* ── Log Terminal ── */
    .log-wrap { display: flex; flex-direction: column; height: calc(100vh - 120px); min-height: 300px; }
    .log-toolbar { display: flex; gap: 10px; align-items: center; padding-bottom: 12px; flex-wrap: wrap; }
    .log-box {
        flex: 1;
        background: rgba(2, 4, 8, 0.96);
        border: 1px solid var(--border);
        border-radius: 8px;
        padding: 14px 18px;
        overflow-y: auto;
        font-size: 11.5px;
        line-height: 1.8;
        font-family: 'Share Tech Mono', monospace;
        box-shadow: inset 0 2px 15px rgba(0, 0, 0, 0.8), 0 0 10px rgba(0, 176, 255, 0.02);
    }
    /* Custom Scrollbar for Logs */
    .log-box::-webkit-scrollbar { width: 8px; }
    .log-box::-webkit-scrollbar-track { background: transparent; }
    .log-box::-webkit-scrollbar-thumb { background: rgba(0, 210, 255, 0.15); border-radius: 4px; }
    .log-box::-webkit-scrollbar-thumb:hover { background: rgba(0, 210, 255, 0.3); }

    .log-box .l-info  { color: #cfd8dc; }
    .log-box .l-warn  { color: var(--yellow); text-shadow: 0 0 4px rgba(255, 214, 0, 0.1); }
    .log-box .l-error { color: var(--red); font-weight: 700; text-shadow: 0 0 6px rgba(255, 0, 85, 0.2); }
    .log-box .l-open  { color: var(--green); text-shadow: 0 0 8px rgba(0, 255, 135, 0.3); }
    .log-box .l-close { color: #82b1ff; text-shadow: 0 0 6px rgba(130, 177, 255, 0.2); }
    .log-box .l-block { color: var(--muted); }
    .log-box .l-score { color: var(--purple); text-shadow: 0 0 6px rgba(204, 0, 255, 0.2); }
    
    .log-filter-btn {
        padding: 4px 12px;
        border-radius: 4px;
        border: 1px solid var(--border);
        background: rgba(255,255,255,0.01);
        color: var(--muted);
        font-size: 11px;
        cursor: pointer;
        font-family: inherit;
        font-weight: 600;
        transition: all 0.25s;
    }
    .log-filter-btn:hover { border-color: var(--muted); color: var(--text); }
    .log-filter-btn.active {
        background: var(--blue);
        color: #020306;
        border-color: var(--blue);
        font-weight: 800;
        box-shadow: 0 0 14px rgba(0, 210, 255, 0.45);
    }
    .log-count { margin-left: auto; color: var(--muted); font-size: 11px; font-family: 'Outfit', sans-serif; font-weight: 600; }

    /* ── Table ── */
    table { width: 100%; border-collapse: collapse; font-size: 12px; }
    th {
        color: var(--muted);
        text-align: left;
        padding: 10px 14px;
        border-bottom: 2px solid var(--border);
        font-family: 'Outfit', sans-serif;
        font-weight: 700;
        font-size: 11px;
        text-transform: uppercase;
        letter-spacing: 1.2px;
    }
    td { padding: 10px 14px; border-bottom: 1px solid rgba(255,255,255,0.01); }
    tr:last-child td { border-bottom: none; }
    tr:hover td { background: rgba(0, 176, 255, 0.03); }

    /* ── Chart ── */
    .chart-wrap { position: relative; height: 280px; }
    .chart-wrap canvas { width: 100% !important; }

    /* ── Profile switcher ── */
    .profile-switcher { display: flex; gap: 10px; align-items: center; margin-bottom: 20px; flex-wrap: wrap; }
    .profile-btn {
        padding: 8px 18px;
        border: 1px solid var(--border);
        border-radius: 4px;
        background: rgba(255, 255, 255, 0.01);
        color: var(--text);
        cursor: pointer;
        font-size: 12px;
        font-family: inherit;
        font-weight: 700;
        transition: all .25s ease;
    }
    .profile-btn:hover { border-color: var(--blue); color: var(--blue); }
    .profile-btn.active {
        background: var(--blue);
        color: #020306;
        border-color: var(--blue);
        box-shadow: 0 0 14px rgba(0, 210, 255, 0.4);
    }
    .profile-btn.safe.active {
        background: var(--green);
        border-color: var(--green);
        box-shadow: 0 0 14px rgba(0, 255, 135, 0.4);
    }
    .profile-btn.balanced.active {
        background: var(--blue);
        border-color: var(--blue);
    }
    .profile-btn.aggressive.active {
        background: var(--yellow);
        border-color: var(--yellow);
        box-shadow: 0 0 14px rgba(255, 214, 0, 0.4);
    }
    .profile-label { font-size: 11px; color: var(--muted); margin-right: 4px; font-weight: 700; text-transform: uppercase; }
    .profile-status { font-size: 11px; margin-left: 8px; }

    /* ── Settings (editable) ── */
    .settings-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(320px, 1fr)); gap: 16px; }
    .setting-group {
        background: var(--card);
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border: 1px solid var(--border);
        border-radius: 8px;
        padding: 16px;
        box-shadow: 0 0 25px rgba(0, 176, 255, 0.04), inset 0 0 10px rgba(0, 176, 255, 0.04);
    }
    .setting-group-title {
        font-family: 'Outfit', sans-serif;
        font-size: 12px;
        color: var(--blue);
        text-transform: uppercase;
        letter-spacing: 1.5px;
        font-weight: 800;
        margin-bottom: 14px;
        display: flex;
        align-items: center;
        gap: 6px;
    }
    .setting-group-title::before {
        content: '';
        display: inline-block;
        width: 3px;
        height: 12px;
        background: var(--blue);
        box-shadow: 0 0 6px var(--blue);
    }
    
    .setting-item { display: flex; justify-content: space-between; align-items: center; padding: 7px 0; border-bottom: 1px solid rgba(255,255,255,0.02); gap: 8px; }
    .setting-item:last-child { border-bottom: none; }
    .setting-key { color: var(--muted); font-size: 11px; min-width: 120px; }
    .setting-desc { font-size: 9px; color: var(--muted); opacity: .7; }
    .setting-input {
        background: rgba(2, 4, 8, 0.7);
        border: 1px solid var(--border);
        border-radius: 4px;
        color: var(--text);
        padding: 5px 10px;
        font-size: 12px;
        font-family: 'Fira Code', 'Courier New', monospace;
        width: 140px;
        text-align: right;
        transition: all 0.25s;
    }
    .setting-input:focus { outline: none; border-color: var(--blue); box-shadow: 0 0 8px rgba(0, 210, 255, 0.2); }
    .setting-input.dirty { border-color: var(--yellow); background: rgba(255, 214, 0, 0.04); }
    .setting-select {
        background: rgba(2, 4, 8, 0.7);
        border: 1px solid var(--border);
        border-radius: 4px;
        color: var(--text);
        padding: 5px 10px;
        font-size: 12px;
        font-family: 'Fira Code', 'Courier New', monospace;
        width: 140px;
        text-align: right;
        transition: all 0.25s;
    }
    .setting-select:focus { outline: none; border-color: var(--blue); box-shadow: 0 0 8px rgba(0, 210, 255, 0.2); }
    .setting-select.dirty { border-color: var(--yellow); background: rgba(255, 214, 0, 0.04); }
    .settings-actions {
        position: sticky;
        bottom: 0;
        background: rgba(3, 5, 9, 0.95);
        backdrop-filter: blur(8px);
        border-top: 1px solid var(--border);
        padding: 14px 24px;
        display: flex;
        align-items: center;
        gap: 12px;
        z-index: 50;
    }
    .settings-status { font-size: 12px; color: var(--muted); margin-left: auto; }

    /* ── Period switcher ── */
    .period-switch { display: inline-flex; gap: 0; border: 1px solid var(--border); border-radius: 4px; overflow: hidden; }
    .period-btn {
        padding: 6px 14px;
        border: none;
        background: rgba(255, 255, 255, 0.01);
        color: var(--muted);
        font-size: 11px;
        font-family: inherit;
        font-weight: 700;
        cursor: pointer;
        border-right: 1px solid var(--border);
        transition: all .2s;
    }
    .period-btn:last-child { border-right: none; }
    .period-btn:hover { color: var(--text); }
    .period-btn.active { background: var(--blue); color: #020306; }

    /* ── Toast ── */
    .toast-container { position: fixed; top: 20px; right: 20px; z-index: 9999; display: flex; flex-direction: column; gap: 10px; }
    .toast {
        background: rgba(8, 12, 24, 0.92);
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border: 1px solid var(--border);
        border-radius: 6px;
        padding: 12px 20px;
        font-size: 12px;
        color: var(--text);
        box-shadow: 0 10px 30px rgba(0,0,0,.6);
        animation: toastIn 0.3s cubic-bezier(0.4, 0, 0.2, 1);
        min-width: 240px;
    }
    .toast.success { border-color: var(--green); box-shadow: 0 0 15px rgba(0, 255, 135, 0.2); }
    .toast.error { border-color: var(--red); box-shadow: 0 0 15px rgba(255, 0, 85, 0.2); }
    @keyframes toastIn { from{opacity:0;transform:translateX(50px)} to{opacity:1;transform:none} }

    /* ── Misc ── */
    .empty-state { text-align: center; padding: 40px; color: var(--muted); }
    .empty-state .icon { font-size: 40px; margin-bottom: 12px; }
    .badge { display: inline-block; padding: 2px 10px; border-radius: 4px; font-size: 10px; font-weight: 700; letter-spacing: 0.5px; }
    .divider { border: none; border-top: 1px solid var(--border); margin: 16px 0; }
    .section-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; }
    .section-title { font-family: 'Outfit', sans-serif; font-size: 15px; font-weight: 800; color: var(--text); }

    /* ── Cyber Flash Highlights ── */
    @keyframes flashUp {
        0% { text-shadow: 0 0 15px #39ff14; color: #39ff14; font-weight: 800; }
        100% { text-shadow: none; }
    }
    @keyframes flashDown {
        0% { text-shadow: 0 0 15px #ff005f; color: #ff005f; font-weight: 800; }
        100% { text-shadow: none; }
    }
    .flash-up {
        animation: flashUp 0.8s ease;
    }
    .flash-down {
        animation: flashDown 0.8s ease;
    }
</style>

</head>
<body>

<!-- ══════════════════ TOAST CONTAINER ══════════════════ -->
<div class="toast-container" id="toastContainer"></div>

<!-- ══════════════════ HEADER ══════════════════ -->
<div class="header">
    <div class="status-dot" id="statusDot"></div>
    <div class="brand" aria-label="AMR V9.1">
        <span class="btc-logo">₿</span>
        <h1 class="brand-title">AMR <span class="brand-version">V9.1</span></h1>
    </div>
    <span class="pid-badge" id="pidLabel">Остановлен</span>
    <span class="pid-badge" id="regimeLabel">Режим: N/A</span>
    <span class="pid-badge" id="pingLabel">Ping Binance: --</span>
    <div style="margin-left:auto;display:flex;gap:8px;align-items:center;">
        <span id="uptime-badge" style="font-size:12px;color:#d7dee8;font-weight:650;line-height:1.15;letter-spacing:.15px;"></span>
        <button class="btn btn-green" id="btnStart" onclick="startBot()">▶ Пуск</button>
        <button class="btn btn-red"   id="btnStop"  onclick="stopBot()" disabled>⏹ Стоп</button>
        <button class="btn btn-ghost" style="border-color:#d29922;color:#d29922;" onclick="restartBot()">🔄 Рестарт</button>
        <button class="btn btn-ghost" onclick="refreshAll()">↺ Обновить</button>
    </div>
</div>

<!-- ══════════════════ TAB NAV ══════════════════ -->
<div class="tab-nav">
    <button class="tab-btn active" onclick="switchTab('dashboard', this)">🏠 Dashboard</button>
    <button class="tab-btn" onclick="switchTab('positions', this)">📋 Позиции <span id="pos-count-badge" style="margin-left:4px;background:var(--border);border-radius:20px;padding:1px 7px;font-size:10px;">0</span></button>
    <button class="tab-btn" onclick="switchTab('stats', this)">📊 Статистика</button>
    <button class="tab-btn" onclick="switchTab('recon', this)">Audit</button>
    <button class="tab-btn" onclick="switchTab('log', this)">📟 Лог <span id="log-new-badge" style="margin-left:4px;background:var(--red);border-radius:20px;padding:1px 6px;font-size:10px;display:none;">●</span></button>
    <button class="tab-btn" onclick="switchTab('settings', this)">⚙️ Настройки</button>
</div>

<!-- ══════════════════ DASHBOARD ══════════════════ -->
<div class="tab-pane active" id="tab-dashboard">
<div class="page-pad">

    <!-- Period switcher -->
    <div style="margin-bottom:12px;display:flex;align-items:center;gap:12px;">
        <span style="font-size:11px;color:var(--muted);">Период:</span>
        <div class="period-switch" id="dash-period-switch">
            <button class="period-btn" onclick="setDashPeriod('1h',this)">1ч</button>
            <button class="period-btn" onclick="setDashPeriod('4h',this)">4ч</button>
            <button class="period-btn" onclick="setDashPeriod('24h',this)">24ч</button>
            <button class="period-btn" onclick="setDashPeriod('7d',this)">7д</button>
            <button class="period-btn active" onclick="setDashPeriod('all',this)">Всё</button>
        </div>
        <span id="dash-period-label" style="font-size:11px;color:var(--muted);"></span>
    </div>

    <!-- KPI row -->
    <div class="grid-4">
        <div class="kpi-card">
            <div class="kpi-label">Всего сделок</div>
            <div class="kpi-value val-blue" id="kpi-total">—</div>
            <div class="kpi-sub" id="kpi-wl">— W / — L</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-label">Winrate</div>
            <div class="kpi-value" id="kpi-wr">—</div>
            <div class="kpi-sub">Порог прибыли: 50%</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-label">Total PnL (USDT)</div>
            <div class="kpi-value" id="kpi-pnl">—</div>
            <div class="kpi-sub" id="kpi-rr">R:R —</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-label">Открытых позиций</div>
            <div class="kpi-value val-purple" id="kpi-pos">—</div>
            <div class="kpi-sub" id="kpi-pos-syms" style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;"></div>
        </div>
    </div>

    <!-- Equity chart -->
    <div class="card">
        <div class="section-header">
            <span class="section-title">📈 Equity Curve</span>
            <div style="display:flex;gap:8px;">
                <button class="btn btn-ghost" style="font-size:11px;" onclick="loadEquityChart(100)">1ч</button>
                <button class="btn btn-ghost" style="font-size:11px;" onclick="loadEquityChart(500)">6ч</button>
                <button class="btn btn-ghost" style="font-size:11px;" onclick="loadEquityChart(1500)">24ч</button>
                <button class="btn btn-ghost" style="font-size:11px;" onclick="loadEquityChart(0)">Все</button>
            </div>
        </div>
        <div class="chart-wrap">
            <canvas id="equityChart"></canvas>
        </div>
    </div>

</div>
</div>

<!-- ══════════════════ POSITIONS ══════════════════ -->
<div class="tab-pane" id="tab-positions">
<div class="page-pad">
    <div class="section-header">
        <span class="section-title">Открытые позиции</span>
        <button class="btn btn-ghost" style="font-size:11px;" onclick="fetch('/api/positions').then(r=>r.json()).then(renderPositionsTab)">↺ Обновить</button>
    </div>
    <div id="pos-tab-content">
        <div class="empty-state"><div class="icon">📭</div>Нет открытых позиций</div>
    </div>
</div>
</div>

<!-- ══════════════════ STATISTICS ══════════════════ -->
<div class="tab-pane" id="tab-stats">
<div class="page-pad">

    <!-- Period switcher -->
    <div style="margin-bottom:14px;display:flex;align-items:center;gap:12px;">
        <span style="font-size:11px;color:var(--muted);">Период:</span>
        <div class="period-switch" id="stats-period-switch">
            <button class="period-btn" onclick="setStatsPeriod('1h',this)">1ч</button>
            <button class="period-btn" onclick="setStatsPeriod('4h',this)">4ч</button>
            <button class="period-btn" onclick="setStatsPeriod('24h',this)">24ч</button>
            <button class="period-btn" onclick="setStatsPeriod('7d',this)">7д</button>
            <button class="period-btn active" onclick="setStatsPeriod('all',this)">Всё</button>
        </div>
        <span id="stats-period-label" style="font-size:11px;color:var(--muted);"></span>
    </div>

    <div class="grid-2" style="margin-bottom:14px;">
        <!-- Основные метрики -->
        <div class="card">
            <div class="card-title">Основные метрики</div>
            <div class="stat-row"><span class="stat-label">Всего сделок</span><span id="st-total" class="val-blue">—</span></div>
            <div class="stat-row"><span class="stat-label">WIN / LOSS</span><span id="st-wl">—</span></div>
            <div class="stat-row"><span class="stat-label">Winrate</span><span id="st-wr">—</span></div>
            <div class="stat-row"><span class="stat-label">Risk/Reward</span><span id="st-rr">—</span></div>
            <div class="stat-row"><span class="stat-label">Avg WIN</span><span id="st-avgw" class="val-green">—</span></div>
            <div class="stat-row"><span class="stat-label">Avg LOSS</span><span id="st-avgl" class="val-red">—</span></div>
            <div class="stat-row"><span class="stat-label">Total PnL</span><span id="st-pnl">—</span></div>
        </div>

        <!-- Mini equity sparkline -->
        <div class="card">
            <div class="card-title">Equity (последние 20 сделок)</div>
            <div class="chart-wrap" style="height:160px;margin-bottom:12px;">
                <canvas id="sparkChart"></canvas>
            </div>
            <hr class="divider">
            <div class="card-title">Распределение WIN/LOSS</div>
            <div style="display:flex;align-items:center;gap:8px;margin-top:4px;">
                <div style="flex:1;">
                    <div style="height:8px;border-radius:4px;background:var(--border);overflow:hidden;">
                        <div id="wr-bar" style="height:100%;background:var(--green);border-radius:4px;width:0%;transition:width .5s;"></div>
                    </div>
                </div>
                <span id="wr-bar-label" style="font-size:11px;color:var(--muted);white-space:nowrap;">0% / 0%</span>
            </div>
        </div>
    </div>

    <!-- Period comparison table -->
    <div class="card" style="margin-bottom:14px;">
        <div class="card-title">📊 Сравнение периодов</div>
        <table>
            <thead><tr><th>Период</th><th>Сделок</th><th>Win</th><th>Loss</th><th>WR%</th><th>Avg Win</th><th>Avg Loss</th><th>PnL</th></tr></thead>
            <tbody id="period-compare-table"></tbody>
        </table>
    </div>

    <!-- Symbol table -->
    <div class="card">
        <div class="card-title">🏆 Статистика по символам (топ 10)</div>
        <table>
            <thead><tr><th>#</th><th>Symbol</th><th>Trades</th><th>WR%</th><th>Avg WIN</th><th>Avg LOSS</th><th>PnL</th></tr></thead>
            <tbody id="sym-table"></tbody>
        </table>
    </div>

</div>
</div>

<!-- RECONCILIATION -->
<div class="tab-pane" id="tab-recon">
<div class="page-pad">
    <div class="section-header">
        <span class="section-title">Audit / Reconciliation</span>
        <button class="btn btn-ghost" style="font-size:11px;" onclick="loadRecon()">Refresh</button>
    </div>
    <div class="grid-3" style="margin-bottom:14px;">
        <div class="card">
            <div class="card-title">State</div>
            <div class="stat-row"><span class="stat-label">Local positions</span><span id="recon-local" class="val-blue">-</span></div>
            <div class="stat-row"><span class="stat-label">Protected</span><span id="recon-protected" class="val-green">-</span></div>
            <div class="stat-row"><span class="stat-label">Mismatches</span><span id="recon-mismatch" class="val-yellow">-</span></div>
        </div>
        <div class="card">
            <div class="card-title">Dataset</div>
            <div class="stat-row"><span class="stat-label">Executed total</span><span id="recon-exec" class="val-blue">-</span></div>
            <div class="stat-row"><span class="stat-label">Executed today</span><span id="recon-today" class="val-blue">-</span></div>
            <div class="stat-row"><span class="stat-label">Recovered today</span><span id="recon-recovered" class="val-yellow">-</span></div>
        </div>
        <div class="card">
            <div class="card-title">Backups</div>
            <div class="stat-row"><span class="stat-label">Files</span><span id="recon-backups" class="val-blue">-</span></div>
            <div class="stat-row"><span class="stat-label">Last event</span><span id="recon-event" class="text-muted">-</span></div>
        </div>
    </div>
    <div class="grid-2" style="margin-bottom:14px;">
        <div class="card">
            <div class="card-title">Current Position Sync</div>
            <div id="recon-sync" class="text-muted">Loading...</div>
        </div>
        <div class="card">
            <div class="card-title">Universe Last Refresh</div>
            <div id="recon-universe" class="text-muted">Loading...</div>
        </div>
    </div>
    <div class="card">
        <div class="card-title">Recent Repaired Trades</div>
        <table>
            <thead><tr><th>Time</th><th>Symbol</th><th>Side</th><th>PnL</th><th>Exit order</th></tr></thead>
            <tbody id="recon-repairs"></tbody>
        </table>
    </div>
</div>
</div>

<!-- ══════════════════ LOG ══════════════════ -->
<div class="tab-pane" id="tab-log">
<div class="page-pad log-wrap">
    <div class="log-toolbar">
        <button class="log-filter-btn active" onclick="setLogFilter('all', this)">Все</button>
        <button class="log-filter-btn" onclick="setLogFilter('open', this)">🟢 OPEN</button>
        <button class="log-filter-btn" onclick="setLogFilter('close', this)">🔴 CLOSE</button>
        <button class="log-filter-btn" onclick="setLogFilter('error', this)">❌ ERROR</button>
        <button class="log-filter-btn" onclick="setLogFilter('warn', this)">⚠️ WARN</button>
        <button class="log-filter-btn" onclick="setLogFilter('score', this)">🧠 ML</button>
        <button class="log-filter-btn" onclick="setLogFilter('block', this)">🚫 BLOCK</button>
        <label style="color:var(--muted);font-size:11px;display:flex;align-items:center;gap:5px;cursor:pointer;">
            <input type="checkbox" id="autoScroll" checked> Авто-скролл
        </label>
        <span class="log-count" id="logCount">0 строк</span>
        <button class="btn btn-ghost" style="font-size:11px;" onclick="clearLog()">🗑 Очистить</button>
    </div>
    <div class="log-box" id="logBox"></div>
</div>
</div>

<!-- ══════════════════ SETTINGS ══════════════════ -->
<div class="tab-pane" id="tab-settings">
<div class="page-pad" style="padding-bottom:60px;">
    <!-- Profile switcher -->
    <div class="section-header">
        <span class="section-title">🎛️ Режим торговли</span>
        <span class="profile-status" id="profileStatus"></span>
    </div>
    <div class="profile-switcher" id="profileSwitcher">
        <span class="profile-label">Профиль:</span>
        <button class="profile-btn safe" onclick="applyProfile('safe')" title="Мин. риск, мало сделок, высокое качество. Плечо 5x.">🛡️ Safe</button>
        <button class="profile-btn balanced" onclick="applyProfile('balanced')" title="Баланс входов и защиты. Плечо 10x.">⚖️ Balanced</button>
        <button class="profile-btn aggressive" onclick="applyProfile('aggressive')" title="Макс. входов, больше сделок. Плечо 10x.">🔥 Aggressive</button>
    </div>

    <div class="section-header">
        <span class="section-title">Конфигурация бота</span>
        <span class="settings-status" id="settingsStatus"></span>
    </div>
    <div class="settings-grid" id="settingsGrid">
        <div class="empty-state"><div class="icon">⚙️</div>Загрузка...</div>
    </div>
</div>
<div class="settings-actions" id="settingsActions" style="display:none;">
    <button class="btn btn-green" onclick="saveSettings()">💾 Сохранить</button>
    <button class="btn btn-ghost" onclick="revertSettings()">↺ Отменить</button>
    <button class="btn btn-red" style="font-size:11px;" onclick="resetSettings()">🔄 Сброс к defaults</button>
    <span class="settings-status" id="settingsStatusBar"></span>
</div>
</div>

<!-- ══════════════════ SCRIPTS ══════════════════ -->
<script>
const socket = io(location.origin, { transports: ["websocket", "polling"] });
let running = false;
let startTime = null;
let equityChartInst = null;
let sparkChartInst  = null;
let logFilter = 'all';
let logLineCount = 0;
let logNewCount  = 0;
let activeTab = 'dashboard';

let dashPeriod = 'all';
let statsPeriod = 'all';
let settingsSchema = [];
let settingsSaved = {};   // last saved snapshot
let settingsCurrent = {}; // current form values

const PERIOD_LABELS = {'1h':'1 час','4h':'4 часа','24h':'24 часа','7d':'7 дней','all':'Всё время'};

// ── Toast ──
function showToast(msg, type) {
    const c = document.getElementById('toastContainer');
    const t = document.createElement('div');
    t.className = 'toast ' + (type||'');
    t.textContent = msg;
    c.appendChild(t);
    setTimeout(()=>{ t.style.opacity='0'; t.style.transition='opacity .3s'; setTimeout(()=>t.remove(),300); }, 3000);
}

// ── Tab switching ──
function switchTab(name, btn) {
    document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));
    document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
    document.getElementById('tab-' + name).classList.add('active');
    btn.classList.add('active');
    activeTab = name;
    if (name === 'log') {
        logNewCount = 0;
        document.getElementById('log-new-badge').style.display = 'none';
        if (document.getElementById('autoScroll').checked) {
            const box = document.getElementById('logBox');
            box.scrollTop = box.scrollHeight;
        }
    }
    if (name === 'settings') loadSettings();
    if (name === 'positions') fetch('/api/positions').then(r=>r.json()).then(renderPositionsTab);
    if (name === 'stats') { loadStatsForPeriod(statsPeriod); loadPeriodComparison(); }
    if (name === 'recon') loadRecon();
}

// ── Period switchers ──
function setDashPeriod(p, btn) {
    dashPeriod = p;
    btn.parentElement.querySelectorAll('.period-btn').forEach(b=>b.classList.remove('active'));
    btn.classList.add('active');
    fetch('/api/stats?period='+p).then(r=>r.json()).then(updateDashKPI);
}
function setStatsPeriod(p, btn) {
    statsPeriod = p;
    btn.parentElement.querySelectorAll('.period-btn').forEach(b=>b.classList.remove('active'));
    btn.classList.add('active');
    loadStatsForPeriod(p);
}
function loadStatsForPeriod(p) {
    fetch('/api/stats?period='+p).then(r=>r.json()).then(s => {
        updateStatsTab(s);
        document.getElementById('stats-period-label').textContent = s.total+' сделок · '+PERIOD_LABELS[p];
    });
}
function loadPeriodComparison() {
    fetch('/api/stats_all_periods').then(r=>r.json()).then(rows => {
        const tb = document.getElementById('period-compare-table');
        tb.innerHTML = '';
        rows.forEach(r => {
            const tr = document.createElement('tr');
            const pnl_c = r.total_pnl >= 0 ? 'val-green' : 'val-red';
            const wr_c  = r.winrate >= 50 ? 'val-green' : r.winrate >= 40 ? 'val-yellow' : 'val-red';
            tr.innerHTML = '<td><b>'+r.label+'</b></td><td>'+r.total+'</td>'
                +'<td class="val-green">'+r.wins+'</td><td class="val-red">'+r.losses+'</td>'
                +'<td class="'+wr_c+'">'+r.winrate+'%</td>'
                +'<td class="val-green">'+(r.avg_win>=0?'+':'')+r.avg_win+'</td>'
                +'<td class="val-red">'+r.avg_loss+'</td>'
                +'<td class="'+pnl_c+'">'+(r.total_pnl>=0?'+':'')+r.total_pnl+'</td>';
            tb.appendChild(tr);
        });
    });
}

function loadRecon() {
    fetch('/api/reconciliation').then(r=>r.json()).then(d => {
        const state = d.state_audit || {};
        const ds = d.dataset || {};
        const rec = d.reconciliation || {};
        const backups = d.backups || {};
        document.getElementById('recon-local').textContent = (d.local_positions || []).length;
        document.getElementById('recon-protected').textContent = state.protected ?? '-';
        const mismatchCount = ((state.mismatches || []).length + (state.unprotected || []).length);
        const mm = document.getElementById('recon-mismatch');
        mm.textContent = mismatchCount;
        mm.className = mismatchCount ? 'val-red' : 'val-green';
        document.getElementById('recon-exec').textContent = ds.executed_total ?? '-';
        document.getElementById('recon-today').textContent = ds.executed_today ?? '-';
        document.getElementById('recon-recovered').textContent = ds.recovered_today ?? '-';
        document.getElementById('recon-backups').textContent = backups.count ?? 0;
        document.getElementById('recon-event').textContent = (rec.last_event && rec.last_event.event) ? rec.last_event.event : '-';

        const lva = d.local_vs_audit || {};
        const syncBits = [];
        syncBits.push('<div class="stat-row"><span class="stat-label">Match</span><span class="val-green">' + (lva.match || []).join(', ') + '</span></div>');
        syncBits.push('<div class="stat-row"><span class="stat-label">Only local</span><span class="' + ((lva.only_local || []).length ? 'val-red' : 'text-muted') + '">' + ((lva.only_local || []).join(', ') || 'none') + '</span></div>');
        syncBits.push('<div class="stat-row"><span class="stat-label">Only audit</span><span class="' + ((lva.only_audit || []).length ? 'val-red' : 'text-muted') + '">' + ((lva.only_audit || []).join(', ') || 'none') + '</span></div>');
        document.getElementById('recon-sync').innerHTML = syncBits.join('');

        const uni = d.universe || {};
        const reasons = (uni.added_reason || []).slice(0, 10);
        document.getElementById('recon-universe').innerHTML =
            '<div class="stat-row"><span class="stat-label">Symbols</span><span class="val-blue">' + (uni.symbols || '-') + '</span></div>' +
            '<div class="stat-row"><span class="stat-label">Event</span><span class="text-muted">' + (uni.event || '-') + '</span></div>' +
            '<div style="margin-top:8px;font-size:11px;line-height:1.7;">' +
            reasons.map(x => '<span class="text-muted">' + x.rank + '.</span> <b>' + x.symbol + '</b> <span class="text-muted">' + x.source + ' vol=' + Math.round((x.quote_vol||0)/1000000) + 'M atr=' + ((x.atr_pct||0)*100).toFixed(2) + '%</span>').join('<br>') +
            '</div>';

        const tb = document.getElementById('recon-repairs');
        tb.innerHTML = '';
        const repairs = rec.recent_repairs || [];
        if (!repairs.length) {
            tb.innerHTML = '<tr><td colspan="5" class="text-muted">No repaired trades yet</td></tr>';
        } else {
            repairs.slice().reverse().forEach(x => {
                const pnl = parseFloat(x.pnl || 0);
                const tr = document.createElement('tr');
                tr.innerHTML = '<td class="text-muted">' + (x.dt || '-') + '</td><td><b>' + (x.symbol || '-') + '</b></td><td>' + (x.side || '-') + '</td><td class="' + (pnl >= 0 ? 'val-green' : 'val-red') + '">' + (pnl >= 0 ? '+' : '') + pnl.toFixed(4) + '</td><td class="text-muted">' + (x.exit_order_id || '-') + '</td>';
                tb.appendChild(tr);
            });
        }
    }).catch(() => showToast('Reconciliation API error', 'error'));
}

// ── WebSocket ──
socket.on('log_line', (data) => {
    appendLog(data.line);
    if (activeTab !== 'log') {
        logNewCount++;
        const badge = document.getElementById('log-new-badge');
        badge.style.display = 'inline';
    }
});
socket.on('bot_status', (data) => {
    setRunning(data.running, data.pid);
});

// ── Log ──
function getLogClass(line) {
    if (line.includes('ERROR') || line.includes('❌') || line.includes('FATAL')) return 'l-error';
    if (line.includes('🚫') || line.includes('BLOCK')) return 'l-block';
    if (line.includes('WARNING') || line.includes('⚠️')) return 'l-warn';
    if (line.includes('OPEN') || line.includes('🟢') || line.includes('LONG') || line.includes('SHORT')) return 'l-open';
    if (line.includes('CLOSED') || line.includes('🔴') || line.includes('CLOSE')) return 'l-close';
    if (line.includes('SCORE') || line.includes('conf=') || line.includes('ml=') || line.includes('HYBRID')) return 'l-score';
    return 'l-info';
}

function matchesFilter(cls) {
    if (logFilter === 'all') return true;
    return cls === 'l-' + logFilter;
}

function appendLog(line) {
    const box = document.getElementById('logBox');
    const cls = getLogClass(line);
    const div = document.createElement('div');
    div.className = cls;
    div.textContent = line;
    div.dataset.cls = cls;
    div.style.display = matchesFilter(cls) ? '' : 'none';
    box.appendChild(div);
    logLineCount++;
    document.getElementById('logCount').textContent = logLineCount + ' строк';
    if (document.getElementById('autoScroll').checked && activeTab === 'log') {
        box.scrollTop = box.scrollHeight;
    }
    while (box.children.length > 800) box.removeChild(box.firstChild);
}

function clearLog() {
    document.getElementById('logBox').innerHTML = '';
    logLineCount = 0;
    document.getElementById('logCount').textContent = '0 строк';
}

function setLogFilter(f, btn) {
    logFilter = f;
    document.querySelectorAll('.log-filter-btn').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    const box = document.getElementById('logBox');
    Array.from(box.children).forEach(div => {
        div.style.display = matchesFilter(div.dataset.cls) ? '' : 'none';
    });
}

// ── Bot control ──
function startBot() {
    fetch('/api/start', {method:'POST'}).then(r=>r.json()).then(d=>{
        setRunning(d.running, d.pid);
        if (d.running) startTime = Date.now();
        refreshAll();
    });
}

function stopBot() {
    if (!confirm('Остановить бота?')) return;
    fetch('/api/stop', {method:'POST'}).then(r=>r.json()).then(d=>{
        setRunning(d.running, 0);
        startTime = null;
    });
}

function restartBot() {
    if (!confirm('Перезапустить бота? Все копии будут остановлены.')) return;
    document.getElementById('btnStart').disabled = true;
    document.getElementById('btnStop').disabled = true;
    fetch('/api/restart', {method:'POST'}).then(r=>r.json()).then(d=>{
        setRunning(d.running, d.pid);
        if (d.running) startTime = Date.now();
        showToast('Бот перезапущен (PID ' + d.pid + ')', 'success');
        refreshAll();
    }).catch(()=>showToast('Ошибка рестарта', 'error'));
}

function setRunning(isRunning, pid) {
    running = isRunning;
    document.getElementById('statusDot').className = 'status-dot' + (isRunning ? ' running' : '');
    document.getElementById('pidLabel').textContent = isRunning ? 'PID ' + pid : 'Остановлен';
    document.getElementById('btnStart').disabled = isRunning;
    document.getElementById('btnStop').disabled  = !isRunning;
    if (isRunning && !startTime) startTime = Date.now();
    if (!isRunning) startTime = null;
}

function updateMarketHealth() {
    fetch('/api/market_health').then(r=>r.json()).then(d => {
        const regime = d.regime || 'N/A';
        const ping = (typeof d.ping_ms === 'number' && d.ping_ms >= 0) ? (d.ping_ms + ' ms') : 'n/a';
        document.getElementById('regimeLabel').textContent = 'Режим: ' + regime;
        document.getElementById('pingLabel').textContent = 'Ping Binance: ' + ping;
    }).catch(() => {
        document.getElementById('regimeLabel').textContent = 'Режим: N/A';
        document.getElementById('pingLabel').textContent = 'Ping Binance: n/a';
    });
}

// ── Uptime ticker ──
setInterval(() => {
    const el = document.getElementById('uptime-badge');
    if (startTime && running) {
        const s = Math.floor((Date.now() - startTime) / 1000);
        const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), ss = s % 60;
        el.textContent = 'Uptime ' + String(h).padStart(2,'0') + ':' + String(m).padStart(2,'0') + ':' + String(ss).padStart(2,'0');
    } else {
        el.textContent = '';
    }
}, 1000);

// ── Data refresh ──
function refreshAll() {
    fetch('/api/stats?period='+dashPeriod).then(r=>r.json()).then(updateDashKPI);
    fetch('/api/positions').then(r=>r.json()).then(updatePositionsMini);
    fetch('/api/status').then(r=>r.json()).then(d => setRunning(d.running, d.pid));
    loadEquityChart(500);
    if (activeTab === 'stats') { loadStatsForPeriod(statsPeriod); loadPeriodComparison(); }
    if (activeTab === 'recon') loadRecon();
}

// ── Stats — Dashboard KPI update ──
function updateDashKPI(s) {
    document.getElementById('kpi-total').textContent = s.total;
    document.getElementById('kpi-wl').textContent = s.wins + ' W / ' + s.losses + ' L';
    const wrEl = document.getElementById('kpi-wr');
    wrEl.textContent = s.winrate + '%';
    wrEl.className = 'kpi-value ' + (s.winrate >= 50 ? 'val-green' : s.winrate >= 40 ? 'val-yellow' : 'val-red');
    const pnlEl = document.getElementById('kpi-pnl');
    pnlEl.textContent = (s.total_pnl >= 0 ? '+' : '') + s.total_pnl;
    pnlEl.className = 'kpi-value ' + (s.total_pnl >= 0 ? 'val-green' : 'val-red');
    document.getElementById('kpi-rr').textContent = 'R:R = ' + s.rr + ':1';
    document.getElementById('dash-period-label').textContent = s.wins+'W / '+s.losses+'L · '+PERIOD_LABELS[dashPeriod];
}

// ── Stats tab update ──
function updateStatsTab(s) {
    document.getElementById('st-total').textContent = s.total;
    document.getElementById('st-wl').innerHTML =
        '<span class="val-green">' + s.wins + 'W</span> / <span class="val-red">' + s.losses + 'L</span>';
    const stWr = document.getElementById('st-wr');
    stWr.textContent = s.winrate + '%';
    stWr.className = s.winrate >= 50 ? 'val-green' : s.winrate >= 40 ? 'val-yellow' : 'val-red';
    const stRr = document.getElementById('st-rr');
    stRr.textContent = s.rr + ':1';
    stRr.className = s.rr >= 2 ? 'val-green' : s.rr >= 1.5 ? 'val-yellow' : 'val-red';
    document.getElementById('st-avgw').textContent = '+' + s.avg_win;
    document.getElementById('st-avgl').textContent = s.avg_loss;
    const stPnl = document.getElementById('st-pnl');
    stPnl.textContent = (s.total_pnl >= 0 ? '+' : '') + s.total_pnl;
    stPnl.className = s.total_pnl >= 0 ? 'val-green' : 'val-red';

    document.getElementById('wr-bar').style.width = Math.min(100, s.winrate) + '%';
    document.getElementById('wr-bar-label').textContent = s.winrate + '% W / ' + (100 - s.winrate) + '% L';

    const curve = s.equity_curve || [];
    renderSparkChart(curve);

    const tbody = document.getElementById('sym-table');
    tbody.innerHTML = '';
    (s.sym_table || []).forEach((r, i) => {
        const tr = document.createElement('tr');
        const wr_c = r.wr >= 50 ? 'val-green' : r.wr >= 40 ? 'val-yellow' : 'val-red';
        const pnl_c = r.pnl >= 0 ? 'val-green' : 'val-red';
        tr.innerHTML = '<td class="text-muted">' + (i+1) + '</td><td><b>' + r.symbol + '</b></td><td>' + r.trades + '</td>'
            + '<td class="' + wr_c + '">' + r.wr + '%</td>'
            + '<td class="val-green">+' + (r.avg_win||0).toFixed(4) + '</td>'
            + '<td class="val-red">'  + (r.avg_loss||0).toFixed(4) + '</td>'
            + '<td class="' + pnl_c + '">' + (r.pnl >= 0 ? '+' : '') + r.pnl + '</td>';
        tbody.appendChild(tr);
    });
}

// ── Equity chart (full) ──
function loadEquityChart(limit) {
    const apiLimit = limit > 0 ? limit : 0;
    fetch('/api/equity?limit=' + apiLimit).then(r=>r.json()).then(rows => {
        const data = rows;
        const labels = data.map((r, i) => {
            if (r.ts) {
                const d = typeof r.ts === 'number' ? new Date(r.ts * 1000) : new Date(r.ts);
                if (!isNaN(d)) return d.getMonth()+1 + '/' + d.getDate() + ' ' + String(d.getHours()).padStart(2,'0') + ':' + String(d.getMinutes()).padStart(2,'0');
            }
            return '#' + (i + 1);
        });
        const values = data.map(r => parseFloat(r.equity || r.value || r.pnl || 0));
        if (!equityChartInst) {
            const ctx = document.getElementById('equityChart').getContext('2d');
            equityChartInst = new Chart(ctx, buildLineChartConfig(labels, values, 'Equity USDT'));
        } else {
            equityChartInst.data.labels = labels;
            equityChartInst.data.datasets[0].data = values;
            equityChartInst.update('none');
        }
    });
}

// ── Spark chart (last 20 trades PnL cumulative) ──
function renderSparkChart(curve) {
    if (!sparkChartInst) {
        const ctx = document.getElementById('sparkChart').getContext('2d');
        sparkChartInst = new Chart(ctx, buildLineChartConfig(
            curve.map((_, i) => '#' + (i + 1)), curve, 'PnL', true
        ));
    } else {
        sparkChartInst.data.labels = curve.map((_, i) => '#' + (i + 1));
        sparkChartInst.data.datasets[0].data = curve;
        sparkChartInst.update('none');
    }
}

function buildLineChartConfig(labels, values, label, mini) {
    const last = values[values.length - 1] || 0;
    const color = last >= 0 ? '#3fb950' : '#f85149';
    return {
        type: 'line',
        data: {
            labels,
            datasets: [{
                label,
                data: values,
                borderColor: color,
                backgroundColor: color + '18',
                borderWidth: 2,
                pointRadius: mini ? 0 : 2,
                pointHoverRadius: 4,
                fill: true,
                tension: 0.3,
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            plugins: {
                legend: { display: false },
                tooltip: {
                    mode: 'index', intersect: false,
                    backgroundColor: '#161b22',
                    borderColor: '#30363d', borderWidth: 1,
                    titleColor: '#8b949e', bodyColor: '#c9d1d9',
                    callbacks: {
                        label: ctx => ' ' + (ctx.parsed.y >= 0 ? '+' : '') + ctx.parsed.y.toFixed(4) + ' USDT'
                    }
                }
            },
            scales: {
                x: {
                    display: !mini,
                    ticks: { color: '#8b949e', maxTicksLimit: 8, font: { size: 10 } },
                    grid: { color: '#1e2530' }
                },
                y: {
                    display: !mini,
                    ticks: { color: '#8b949e', font: { size: 10 } },
                    grid: { color: '#1e2530' }
                }
            }
        }
    };
}

// ── Positions mini (dashboard KPI) ──
function updatePositionsMini(positions) {
    const keys = Object.keys(positions);
    document.getElementById('kpi-pos').textContent = keys.length;
    document.getElementById('kpi-pos-syms').textContent = keys.map(k => k.split('/')[0]).join(', ') || 'Нет позиций';
    document.getElementById('pos-count-badge').textContent = keys.length;
    // Use lightweight in-place update — never rebuild the DOM during live polling
    if (activeTab === 'positions') updatePositionsData(positions);
}

// ── Positions detailed tab ──

// Track which symbols currently have a rendered card (sym → true)
const _renderedPosSym = new Set();

// Build and append a single position card. Called by both full render and incremental add.
function _buildPosCard(grid, sym, p) {
    const isLong = p.side === 'LONG';
    const heldSec = p.open_time ? Math.floor(Date.now()/1000 - p.open_time) : 0;
    const heldStr = heldSec >= 3600
        ? Math.floor(heldSec/3600) + 'h ' + Math.floor((heldSec%3600)/60) + 'm'
        : Math.floor(heldSec/60) + 'm ' + (heldSec%60) + 's';
    const entry  = parseFloat(p.entry_price || 0);
    const sl     = parseFloat(p.sl   || 0);
    const tp     = parseFloat(p.tp   || 0);
    const conf   = parseFloat(p.confidence || 0);
    const lev    = p.leverage || '?';
    const size   = parseFloat(p.size_usd || p.amount || 0);
    const regime = p.regime || '—';
    const score  = parseFloat(p.score || 0);
    const livePrice = parseFloat(p.live_price || entry || 0);
    const pnlUsd = parseFloat(p.pnl_usd || 0);
    const pnlPct = parseFloat(p.pnl_pct || 0);
    const pnlClass = pnlUsd >= 0 ? 'val-green' : 'val-red';
    const pnlSign  = pnlUsd >= 0 ? '+' : '';
    const distSL = entry > 0 ? Math.abs((sl - entry) / entry * 100).toFixed(2) : '—';
    const distTP = entry > 0 ? Math.abs((tp - entry) / entry * 100).toFixed(2) : '—';
    const openDt = p.open_time ? new Date(p.open_time * 1000).toLocaleString('ru') : '—';
    const safeId = sym.replace(/[^a-zA-Z0-9]/g, '_');

    const card = document.createElement('div');
    card.id = 'poscard-' + safeId;
    card.className = 'pos-card ' + (isLong ? 'long-card' : 'short-card');
    card.innerHTML = `
        <div class="pos-header">
            <span class="pos-sym">${sym.split('/')[0]}<span style="font-size:11px;color:var(--muted);font-weight:400;">/USDT</span></span>
            <span class="pos-badge ${isLong ? 'long' : 'short'}">${isLong ? '▲ LONG' : '▼ SHORT'}</span>
        </div>
        <div class="pos-fields">
            <div class="pos-field">
                <div class="pos-field-label">Entry</div>
                <div class="pos-field-value" style="color:var(--text)">${entry.toFixed(4)}</div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">Leverage</div>
                <div class="pos-field-value val-yellow">${lev}×</div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">Stop Loss</div>
                <div class="pos-field-value val-red" id="pos-sl-${safeId}">${sl.toFixed(4)} <span style="font-size:10px;font-weight:400;color:var(--muted)">−${distSL}%</span></div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">Take Profit</div>
                <div class="pos-field-value val-green" id="pos-tp-${safeId}">${tp.toFixed(4)} <span style="font-size:10px;font-weight:400;color:var(--muted)">+${distTP}%</span></div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">Live Price</div>
                <div class="pos-field-value val-blue" id="pos-live-${safeId}">${livePrice.toFixed(4)}</div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">Floating PnL</div>
                <div class="pos-field-value ${pnlClass}" id="pos-pnl-${safeId}" style="font-weight:700;">${pnlSign}$${pnlUsd.toFixed(2)} (${pnlSign}${pnlPct.toFixed(2)}%)</div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">Confidence</div>
                <div class="pos-field-value val-blue">${conf.toFixed(3)}</div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">ML Score</div>
                <div class="pos-field-value val-purple">${score.toFixed(3)}</div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">Размер (USD)</div>
                <div class="pos-field-value" style="color:var(--text)">$${size.toFixed(2)}</div>
            </div>
            <div class="pos-field">
                <div class="pos-field-label">Режим рынка</div>
                <div class="pos-field-value" style="color:var(--purple)">${regime}</div>
            </div>
        </div>`;
    // TradingView symbol — declare before the chart template so ${tvSym}/${tvUrl} are in scope
    const tvSym = 'BINANCE:' + sym.split('/')[0] + 'USDT';
    const tvUrl = _tvUrl(tvSym, '5');
    card.innerHTML += `
        <div class="pos-chart-wrap">
            <div class="pos-chart-header">
                <span class="pos-chart-label">📈 График</span>
                <div class="pos-chart-tfs" id="tfs-${safeId}">
                    <button class="chart-tf-btn" onclick="setChartTf('iframe-${safeId}','${tvSym}','1',this)">1m</button>
                    <button class="chart-tf-btn active" onclick="setChartTf('iframe-${safeId}','${tvSym}','5',this)">5m</button>
                    <button class="chart-tf-btn" onclick="setChartTf('iframe-${safeId}','${tvSym}','15',this)">15m</button>
                    <button class="chart-tf-btn" onclick="setChartTf('iframe-${safeId}','${tvSym}','60',this)">1h</button>
                </div>
            </div>
            <iframe id="iframe-${safeId}"
                    class="pos-chart-iframe"
                    src="${tvUrl}"
                    frameborder="0"
                    allowtransparency="true"
                    scrolling="no"></iframe>
        </div>
        <div class="pos-footer">
            <span id="pos-held-${safeId}">⏱ ${heldStr}</span>
            <span>Открыта: ${openDt}</span>
        </div>`;
    grid.appendChild(card);
    _renderedPosSym.add(sym);
}

// Build TradingView embed URL for a symbol + interval
function _tvUrl(tvSym, interval) {
    return `https://www.tradingview.com/widgetembed/?symbol=${encodeURIComponent(tvSym)}&interval=${interval}&theme=dark&style=1&locale=en&hide_top_toolbar=1&hide_legend=1&allow_symbol_change=0&save_image=0&timezone=Etc%2FUTC`;
}

// Switch chart timeframe by swapping iframe src only (no data fetch, no flicker)
function setChartTf(iframeId, tvSym, interval, btn) {
    const tfContainer = btn.closest('.pos-chart-tfs');
    if (tfContainer) tfContainer.querySelectorAll('.chart-tf-btn').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    const iframe = document.getElementById(iframeId);
    if (iframe) iframe.src = _tvUrl(tvSym, interval);
}

// Full render — called only on tab-switch (first visit)
// Subsequent visits use updatePositionsData to avoid full DOM rebuild
function renderPositionsTab(positions) {
    // If already rendered, just patch in-place
    if (_renderedPosSym.size > 0) { updatePositionsData(positions); return; }
    const el = document.getElementById('pos-tab-content');
    const keys = Object.keys(positions);
    _renderedPosSym.clear();
    if (keys.length === 0) {
        el.innerHTML = '<div class="empty-state"><div class="icon">📭</div>Нет открытых позиций</div>';
        return;
    }
    el.innerHTML = '<div class="pos-grid" id="posGrid"></div>';
    const grid = document.getElementById('posGrid');
    keys.forEach(sym => _buildPosCard(grid, sym, positions[sym]));
}

// Lightweight in-place update — called every 1.5 s by the polling loop.
// Only updates numeric text fields. Never touches chart containers.
function updatePositionsData(positions) {
    const el = document.getElementById('pos-tab-content');
    const keys = Object.keys(positions);

    if (keys.length === 0) {
        if (_renderedPosSym.size > 0) {
            _renderedPosSym.forEach(sym => {
                const sid = sym.replace(/[^a-zA-Z0-9]/g, '_');
                const iframe = document.getElementById('iframe-' + sid);
                if (iframe) iframe.src = 'about:blank';
            });
            _renderedPosSym.clear();
            el.innerHTML = '<div class="empty-state"><div class="icon">📭</div>Нет открытых позиций</div>';
        }
        return;
    }

    // Ensure grid container exists (first call after tab-switch may race)
    let grid = document.getElementById('posGrid');
    if (!grid) {
        el.innerHTML = '<div class="pos-grid" id="posGrid"></div>';
        grid = document.getElementById('posGrid');
    }

    // Remove cards for positions that closed
    _renderedPosSym.forEach(sym => {
        if (!positions[sym]) {
            const sid = sym.replace(/[^a-zA-Z0-9]/g, '_');
            const card = document.getElementById('poscard-' + sid);
            if (card) card.remove();
            _renderedPosSym.delete(sym);
        }
    });

    keys.forEach(sym => {
        const p = positions[sym];
        const safeId = sym.replace(/[^a-zA-Z0-9]/g, '_');

        if (!_renderedPosSym.has(sym)) {
            // Brand-new position — build full card
            _buildPosCard(grid, sym, p);
            return;
        }

        // Existing card — patch fields in-place only
        const entry    = parseFloat(p.entry_price || 0);
        const sl       = parseFloat(p.sl || 0);
        const tp       = parseFloat(p.tp || 0);
        const live     = parseFloat(p.live_price || entry || 0);
        const pnlUsd   = parseFloat(p.pnl_usd || 0);
        const pnlPct   = parseFloat(p.pnl_pct || 0);
        const pnlSign  = pnlUsd >= 0 ? '+' : '';
        const pnlClass = pnlUsd >= 0 ? 'val-green' : 'val-red';
        const distSL   = entry > 0 ? Math.abs((sl - entry) / entry * 100).toFixed(2) : '—';
        const distTP   = entry > 0 ? Math.abs((tp - entry) / entry * 100).toFixed(2) : '—';
        const heldSec  = p.open_time ? Math.floor(Date.now()/1000 - p.open_time) : 0;
        const heldStr  = heldSec >= 3600
            ? Math.floor(heldSec/3600) + 'h ' + Math.floor((heldSec%3600)/60) + 'm'
            : Math.floor(heldSec/60) + 'm ' + (heldSec%60) + 's';

        const elLive = document.getElementById('pos-live-' + safeId);
        if (elLive) {
            const oldLive = parseFloat(elLive.textContent) || 0;
            elLive.textContent = live.toFixed(4);
            
            if (oldLive > 0 && Math.abs(live - oldLive) / oldLive > 0.0001) {
                const flashClass = live > oldLive ? 'flash-up' : 'flash-down';
                elLive.classList.remove('flash-up', 'flash-down');
                void elLive.offsetWidth;
                elLive.classList.add(flashClass);
                
                const elPnl = document.getElementById('pos-pnl-' + safeId);
                if (elPnl) {
                    elPnl.classList.remove('flash-up', 'flash-down');
                    void elPnl.offsetWidth;
                    elPnl.classList.add(flashClass);
                    setTimeout(() => { elPnl.classList.remove(flashClass); }, 800);
                }
                setTimeout(() => { elLive.classList.remove(flashClass); }, 800);
            }
        }

        const elPnl = document.getElementById('pos-pnl-' + safeId);
        if (elPnl) {
            elPnl.textContent = pnlSign + '$' + pnlUsd.toFixed(2) + ' (' + pnlSign + pnlPct.toFixed(2) + '%)';
            elPnl.className = 'pos-field-value ' + pnlClass;
            elPnl.style.fontWeight = '700';
        }

        const elSl = document.getElementById('pos-sl-' + safeId);
        if (elSl) elSl.innerHTML = sl.toFixed(4) + ' <span style="font-size:10px;font-weight:400;color:var(--muted)">\u2212' + distSL + '%</span>';

        const elTp = document.getElementById('pos-tp-' + safeId);
        if (elTp) elTp.innerHTML = tp.toFixed(4) + ' <span style="font-size:10px;font-weight:400;color:var(--muted)">+' + distTP + '%</span>';

        const elHeld = document.getElementById('pos-held-' + safeId);
        if (elHeld) elHeld.textContent = '⏱ ' + heldStr;
    });
}

// ── Profile switcher ──
let currentProfile = null;

function loadProfiles() {
    fetch('/api/profiles').then(r=>r.json()).then(data => {
        currentProfile = data.active;
        updateProfileButtons();
    }).catch(()=>{});
}

function updateProfileButtons() {
    document.querySelectorAll('.profile-btn').forEach(btn => {
        const p = btn.onclick.toString().match(/applyProfile\('(\w+)'\)/)?.[1];
        btn.classList.toggle('active', p === currentProfile);
    });
    const st = document.getElementById('profileStatus');
    if (currentProfile) {
        const names = {safe:'🛡️ Safe', balanced:'⚖️ Balanced', aggressive:'🔥 Aggressive'};
        st.innerHTML = '<span style="color:var(--green);">Активен: ' + (names[currentProfile]||currentProfile) + '</span>';
    } else {
        st.innerHTML = '<span style="color:var(--muted);">Кастомный</span>';
    }
}

function applyProfile(name) {
    const names = {safe:'Safe (мин. риск)', balanced:'Balanced (баланс)', aggressive:'Aggressive (макс. входов)'};
    if (!confirm('Применить профиль ' + (names[name]||name) + ' и перезапустить бота?')) return;
    const st = document.getElementById('profileStatus');
    st.innerHTML = '<span style="color:var(--yellow);">Применяю...</span>';
    fetch('/api/profiles/apply', {
        method: 'POST',
        headers: {'Content-Type':'application/json'},
        body: JSON.stringify({profile: name, restart: true})
    }).then(r=>r.json()).then(d => {
        if (d.ok) {
            currentProfile = name;
            updateProfileButtons();
            showToast('Профиль ' + name + ' применён, бот перезапущен (PID ' + (d.pid||'?') + ')', 'success');
            loadSettings();
            setTimeout(refreshAll, 3000);
        } else {
            st.innerHTML = '<span style="color:var(--red);">Ошибка: ' + (d.error||'unknown') + '</span>';
            showToast('Ошибка: ' + (d.error||''), 'error');
        }
    }).catch(e => {
        st.innerHTML = '<span style="color:var(--red);">Ошибка сети</span>';
        showToast('Ошибка сети', 'error');
    });
}

// ── Settings (editable) ──
function loadSettings() {
    fetch('/api/settings').then(r=>r.json()).then(data => {
        settingsSchema = data.schema;
        settingsSaved = JSON.parse(JSON.stringify(data.values));
        settingsCurrent = JSON.parse(JSON.stringify(data.values));
        renderSettingsForm();
        updateSettingsDirtyState();
    });
}

function renderSettingsForm() {
    const grid = document.getElementById('settingsGrid');
    grid.innerHTML = '';
    settingsSchema.forEach(group => {
        const g = document.createElement('div');
        g.className = 'setting-group';
        let html = '<div class="setting-group-title">' + group.group + '</div>';
        group.fields.forEach(f => {
            const val = settingsCurrent[f.key] !== undefined ? settingsCurrent[f.key] : f.default;
            html += '<div class="setting-item">';
            html += '<div><span class="setting-key">' + f.key + '</span><br><span class="setting-desc">' + (f.desc||'') + '</span></div>';
            if (f.type === 'select') {
                html += '<select class="setting-select" data-key="' + f.key + '" onchange="onSettingChange(this)">';
                (f.options||[]).forEach(o => {
                    html += '<option value="'+o+'"'+(val===o?' selected':'')+'>'+o+'</option>';
                });
                html += '</select>';
            } else {
                html += '<input class="setting-input" type="text" data-key="' + f.key + '" value="' + val + '" onchange="onSettingChange(this)" oninput="onSettingChange(this)">';
            }
            html += '</div>';
        });
        g.innerHTML = html;
        grid.appendChild(g);
    });
    document.getElementById('settingsActions').style.display = 'flex';
}

function onSettingChange(el) {
    const key = el.dataset.key;
    settingsCurrent[key] = el.value;
    const isDirty = el.value !== (settingsSaved[key]||'');
    el.classList.toggle('dirty', isDirty);
    updateSettingsDirtyState();
}

function updateSettingsDirtyState() {
    let dirtyCount = 0;
    for (const k in settingsCurrent) {
        if (settingsCurrent[k] !== (settingsSaved[k]||'')) dirtyCount++;
    }
    const statusEl = document.getElementById('settingsStatusBar');
    if (dirtyCount > 0) {
        statusEl.innerHTML = '<span style="color:var(--yellow);">Изменено: ' + dirtyCount + ' · не сохранено</span>';
    } else {
        statusEl.innerHTML = '<span style="color:var(--green);">✓ Сохранено</span>';
    }
}

function saveSettings() {
    fetch('/api/settings', {
        method: 'POST',
        headers: {'Content-Type':'application/json'},
        body: JSON.stringify(settingsCurrent)
    }).then(r=>r.json()).then(d => {
        if (d.ok) {
            settingsSaved = JSON.parse(JSON.stringify(d.values));
            settingsCurrent = JSON.parse(JSON.stringify(d.values));
            document.querySelectorAll('.setting-input,.setting-select').forEach(el=>el.classList.remove('dirty'));
            updateSettingsDirtyState();
            showToast('Настройки сохранены', 'success');
        } else {
            showToast('Ошибка сохранения', 'error');
        }
    }).catch(()=>showToast('Ошибка сети', 'error'));
}

function revertSettings() {
    settingsCurrent = JSON.parse(JSON.stringify(settingsSaved));
    document.querySelectorAll('[data-key]').forEach(el => {
        const key = el.dataset.key;
        if (settingsCurrent[key] !== undefined) el.value = settingsCurrent[key];
        el.classList.remove('dirty');
    });
    updateSettingsDirtyState();
    showToast('Изменения отменены', '');
}

function resetSettings() {
    if (!confirm('Сбросить все настройки к значениям по умолчанию?')) return;
    fetch('/api/settings/reset', {method:'POST'}).then(r=>r.json()).then(d => {
        if (d.ok) {
            settingsSaved = JSON.parse(JSON.stringify(d.values));
            settingsCurrent = JSON.parse(JSON.stringify(d.values));
            renderSettingsForm();
            updateSettingsDirtyState();
            showToast('Настройки сброшены к defaults', 'success');
        }
    }).catch(()=>showToast('Ошибка сброса', 'error'));
}

// ── Auto-refresh every 15s ──
setInterval(refreshAll, 15000);

// Real-time positions polling (every 1.5s) when viewing the Positions tab
setInterval(() => {
    if (activeTab === 'positions') {
        fetch('/api/positions').then(r=>r.json()).then(updatePositionsMini);
    }
}, 1500);

// ── Market health refresh every 2 minutes ──
setInterval(updateMarketHealth, 120000);

// ── Init ──
loadProfiles();
updateMarketHealth();
refreshAll();
fetch('/api/log').then(r=>r.json()).then(d => {
    d.lines.forEach(appendLog);
    const box = document.getElementById('logBox');
    box.scrollTop = box.scrollHeight;
});
</script>
</body>
</html>
"""


# ==================== API ROUTES ====================

@app.route("/")
def index():
    return render_template_string(HTML)

POSITIONS_FILE   = str(Path(__file__).parent / "positions_state.json")
DATASET_FILE     = str(Path(__file__).parent / "training_dataset.jsonl")
EQUITY_LOG_FILE  = str(Path(__file__).parent / "equity_curve.jsonl")
RECON_AUDIT_FILE = str(Path(__file__).parent / "amr_reconciliation_audit.jsonl")
STATE_AUDIT_FILE = str(Path(__file__).parent / "amr_state_audit.jsonl")
UNIVERSE_AUDIT_FILE = str(Path(__file__).parent / "amr_universe_audit.jsonl")
STATE_BACKUP_DIR = str(Path(__file__).parent / "state_backups")
BOT_SCRIPT       = "trading_bot_v9_amr.py"

def env_value(name: str, default: str) -> str:
    if os.getenv(name):
        return os.getenv(name, default)
    env_path = Path(__file__).parent / ".env"
    try:
        for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            if key.strip() == name:
                return value.strip().strip('"').strip("'")
    except OSError:
        pass
    return default

PORT             = int(env_value("WEBUI_PORT", "8080"))
HOST             = env_value("WEBUI_HOST", "127.0.0.1")
LOG_LINES        = 200

bot_process = None
log_buffer = deque(maxlen=LOG_LINES)
log_lock = threading.Lock()

def read_positions():
    try:
        if Path(POSITIONS_FILE).exists():
            with open(POSITIONS_FILE, encoding="utf-8") as f:
                return json.load(f)
    except Exception:
        pass
    return {}


def _trade_timestamp(trade):
    """Extract unix timestamp (seconds) from a trade record."""
    for field in ("close_time", "closed_at", "timestamp", "ts", "time", "open_time"):
        val = trade.get(field)
        if val is None:
            continue
        if isinstance(val, (int, float)):
            # if in milliseconds (>year 2100 in seconds), convert
            return val / 1000.0 if val > 4_000_000_000 else float(val)
        if isinstance(val, str):
            try:
                return float(val)
            except ValueError:
                pass
            # ISO string
            try:
                dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
                return dt.timestamp()
            except Exception:
                pass
    return 0.0


def _filter_by_period(trades, period):
    """Filter trades list by period key."""
    if period == "all" or period not in PERIOD_SECONDS or PERIOD_SECONDS[period] is None:
        return trades
    cutoff = time.time() - PERIOD_SECONDS[period]
    return [t for t in trades if _trade_timestamp(t) >= cutoff]


def _read_all_trades():
    """Read all trades from dataset file."""
    trades = []
    try:
        if Path(DATASET_FILE).exists():
            with open(DATASET_FILE, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        trades.append(json.loads(line))
                    except Exception:
                        pass
    except Exception:
        pass
    return trades


def _read_jsonl_tail(path, limit=200):
    p = Path(path)
    if not p.exists():
        return []
    try:
        with open(p, encoding="utf-8", errors="ignore") as f:
            lines = f.readlines()[-limit:]
    except Exception:
        return []
    rows = []
    for line in lines:
        try:
            rows.append(json.loads(line.strip()))
        except Exception:
            pass
    return rows


def _latest_jsonl(path):
    rows = _read_jsonl_tail(path, 50)
    return rows[-1] if rows else {}


def _dataset_reconciliation_summary():
    rows = _read_all_trades()
    executed = [
        r for r in rows
        if r.get("outcome") in ("WIN", "LOSS")
        and (r.get("type") in ("executed", None, "") or "type" not in r)
    ]
    recovered = [
        r for r in executed
        if isinstance(r.get("recovery"), dict)
        or str(r.get("exit_reason", "")).startswith(("auto_reconciled", "manual_or_external_close_recovered"))
    ]
    today = datetime.now(timezone.utc).date().isoformat()
    today_rows = [r for r in executed if str(r.get("dt", "")).startswith(today)]
    return {
        "executed_total": len(executed),
        "executed_today": len(today_rows),
        "recovered_total": len(recovered),
        "recovered_today": len([r for r in recovered if str(r.get("dt", "")).startswith(today)]),
        "last_recovered": recovered[-10:],
    }


def _backup_summary():
    p = Path(STATE_BACKUP_DIR)
    if not p.exists():
        return {"count": 0, "latest": []}
    files = []
    try:
        for item in p.iterdir():
            if not item.is_file():
                continue
            files.append({
                "name": item.name,
                "size": item.stat().st_size,
                "mtime": datetime.fromtimestamp(item.stat().st_mtime, timezone.utc).isoformat(),
            })
    except Exception:
        return {"count": 0, "latest": []}
    files.sort(key=lambda x: x["mtime"], reverse=True)
    return {"count": len(files), "latest": files[:12]}


def compute_stats(trades):
    """Compute stats dict from a list of trade records."""
    # Only count executed trades with explicit WIN/LOSS outcomes
    trades = [
        t for t in trades
        if t.get("outcome") in ("WIN", "LOSS")
        and (t.get("type") in ("executed", None, "") or "type" not in t)
    ]
    wins_pnl, losses_pnl = [], []
    total_pnl = 0.0
    for r in trades:
        pnl = float(r.get("pnl") or 0)
        total_pnl += pnl
        if r.get("outcome") == "WIN":
            wins_pnl.append(pnl)
        else:
            losses_pnl.append(pnl)

    total = len(trades)
    winrate = round(len(wins_pnl) / total * 100, 1) if total > 0 else 0
    avg_win  = round(sum(wins_pnl) / len(wins_pnl), 4) if wins_pnl else 0
    avg_loss = round(sum(losses_pnl) / len(losses_pnl), 4) if losses_pnl else 0
    rr = round(abs(avg_win / avg_loss), 2) if avg_loss else 0

    equity_curve = []
    running_pnl = 0.0
    for t in trades:
        running_pnl += float(t.get("pnl") or 0)
        equity_curve.append(round(running_pnl, 3))

    sym_stats = {}
    for t in trades:
        sym = t.get("symbol", "?").split("/")[0]
        sym_stats.setdefault(sym, {"w": 0, "l": 0, "pnl": 0.0, "wins_pnl": [], "losses_pnl": []})
        pnl_t = float(t.get("pnl") or 0)
        sym_stats[sym]["pnl"] += pnl_t
        if t.get("outcome") == "WIN":
            sym_stats[sym]["w"] += 1
            sym_stats[sym]["wins_pnl"].append(pnl_t)
        else:
            sym_stats[sym]["l"] += 1
            sym_stats[sym]["losses_pnl"].append(pnl_t)

    sym_table = []
    for sym, s in sorted(sym_stats.items(), key=lambda x: x[1]["w"] + x[1]["l"], reverse=True)[:10]:
        tot = s["w"] + s["l"]
        aw = round(sum(s["wins_pnl"]) / len(s["wins_pnl"]), 4) if s["wins_pnl"] else 0
        al = round(sum(s["losses_pnl"]) / len(s["losses_pnl"]), 4) if s["losses_pnl"] else 0
        sym_table.append({
            "symbol": sym,
            "trades": tot,
            "wr": round(s["w"] / tot * 100, 1) if tot else 0,
            "pnl": round(s["pnl"], 3),
            "avg_win": aw,
            "avg_loss": al,
        })

    return {
        "total": total,
        "wins": len(wins_pnl),
        "losses": len(losses_pnl),
        "winrate": winrate,
        "total_pnl": round(total_pnl, 4),
        "avg_win": avg_win,
        "avg_loss": avg_loss,
        "rr": rr,
        "equity_curve": equity_curve,
        "sym_table": sym_table,
    }


def read_equity_log(limit: int = 200) -> list:
    rows = []
    try:
        if Path(EQUITY_LOG_FILE).exists():
            with open(EQUITY_LOG_FILE, encoding="utf-8") as f:
                lines = f.readlines()
            all_rows = []
            for line in lines:
                try:
                    all_rows.append(json.loads(line.strip()))
                except Exception:
                    pass
            if limit > 0 and len(all_rows) > limit:
                # Downsample: keep every Nth row + always keep last
                step = max(1, len(all_rows) // limit)
                rows = all_rows[::step]
                if rows[-1] != all_rows[-1]:
                    rows.append(all_rows[-1])
            else:
                rows = all_rows
    except Exception:
        pass
    return rows

def bot_is_running() -> bool:
    global bot_process
    # 1) Check subprocess started by dashboard
    if bot_process is not None and bot_process.poll() is None:
        return True
    # 2) Check PID file (bot started externally via shell)
    pid_path = Path(__file__).parent / ".bot.lock"
    if pid_path.exists():
        try:
            pid = int(pid_path.read_text().strip())
            os.kill(pid, 0)  # signal 0 = check existence
            return True
        except (ValueError, OSError):
            pass
    return False

def get_bot_pid() -> int:
    if bot_process and bot_process.poll() is None:
        return bot_process.pid
    pid_path = Path(__file__).parent / ".bot.lock"
    if pid_path.exists():
        try:
            pid = int(pid_path.read_text().strip())
            os.kill(pid, 0)
            return pid
        except (ValueError, OSError):
            pass
    return 0

def stream_logs():
    """Tail bot.log file and push lines to socketio."""
    bot_dir = Path(__file__).parent
    log_path = bot_dir / "bot.log"

    # Wait for file to appear
    while not log_path.exists():
        time.sleep(1)

    with open(log_path, "r", encoding="utf-8", errors="replace") as f:
        # Pre-load last LOG_LINES lines into buffer
        try:
            f.seek(0, 2)  # end of file
            file_size = f.tell()
            f.seek(max(0, file_size - 50 * 1024))
            pre = f.readlines()
            for line in pre[-LOG_LINES:]:
                text = line.rstrip()
                if text:
                    with log_lock:
                        log_buffer.append(text)
        except Exception:
            f.seek(0, 2)

        # Main tail loop
        while True:
            line = f.readline()
            if not line:
                time.sleep(0.2)
                try:
                    current_size = log_path.stat().st_size
                    # Prevent infinite seek(0) loops caused by f.tell() mismatch
                    if current_size < f.tell() - 100:
                        f.seek(0)
                except Exception:
                    pass
            else:
                text = line.rstrip()
                if text:
                    with log_lock:
                        log_buffer.append(text)
                    socketio.emit("log_line", {"line": text})

log_thread = threading.Thread(target=stream_logs, daemon=True)
log_thread.start()

@app.route("/api/status")
def api_status():
    return jsonify({"running": bot_is_running(), "pid": get_bot_pid()})


@app.route("/api/market_health")
def api_market_health():
    regime = detect_market_regime_from_log()
    ping_ms = None
    try:
        ping_ms = measure_binance_ping_ms()
    except Exception:
        ping_ms = None
    return jsonify({"regime": regime, "ping_ms": ping_ms})

@app.route("/api/start", methods=["POST"])
def api_start():
    global bot_process
    if bot_is_running():
        return jsonify({"running": True, "pid": get_bot_pid()})
    try:
        bot_dir = Path(__file__).parent
        # Clean stale lock file from previous run
        lock_file = bot_dir / ".bot.lock"
        lock_file.unlink(missing_ok=True)
        # Pass saved settings as environment variables
        env = os.environ.copy()
        env.update({k: str(v) for k, v in load_settings().items()})
        log_file = open(bot_dir / "bot.log", "a", encoding="utf-8")
        bot_process = subprocess.Popen(
            [sys.executable, "-u", BOT_SCRIPT],
            stdout=log_file,
            stderr=subprocess.STDOUT,
            bufsize=0,
            cwd=str(bot_dir),
            env=env,
        )
        # Write PID file so external tools and bot_is_running() can find it
        (bot_dir / ".bot.lock").write_text(str(bot_process.pid))
        socketio.emit("bot_status", {"running": True, "pid": bot_process.pid})
        return jsonify({"running": True, "pid": bot_process.pid})
    except Exception as e:
        return jsonify({"running": False, "error": str(e)}), 500

@app.route("/api/stop", methods=["POST"])
def api_stop():
    global bot_process
    pid_path = Path(__file__).parent / ".bot.lock"
    if bot_process and bot_process.poll() is None:
        bot_process.send_signal(signal.SIGTERM)
        try:
            bot_process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            bot_process.kill()
        bot_process = None
    else:
        # Kill externally started bot via PID file
        pid = get_bot_pid()
        if pid:
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass
    # Clean up PID file and lock file
    try:
        pid_path.unlink(missing_ok=True)
        (Path(__file__).parent / ".bot.lock").unlink(missing_ok=True)
    except Exception:
        pass
    socketio.emit("bot_status", {"running": False, "pid": 0})
    return jsonify({"running": False})

@app.route("/api/restart", methods=["POST"])
def api_restart():
    """Kill ALL bot copies, clean locks, start one fresh instance."""
    global bot_process
    bot_dir = Path(__file__).parent
    # 1) Kill subprocess if managed by dashboard
    if bot_process and bot_process.poll() is None:
        bot_process.send_signal(signal.SIGTERM)
        try:
            bot_process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            bot_process.kill()
        bot_process = None
    # 2) Kill ALL trading_bot processes (covers externally started copies)
    try:
        import subprocess as sp
        sp.run(["pkill", "-f", "python3.*" + BOT_SCRIPT], timeout=5)
    except Exception:
        pass
    time.sleep(2)
    # 3) Force kill any survivors
    try:
        import subprocess as sp
        sp.run(["pkill", "-9", "-f", "python3.*" + BOT_SCRIPT], timeout=3)
    except Exception:
        pass
    time.sleep(1)
    # 4) Clean lock and PID files
    for f in [".bot.lock", "bot.pid"]:
        try:
            (bot_dir / f).unlink(missing_ok=True)
        except Exception:
            pass
    # 5) Start fresh instance
    try:
        env = os.environ.copy()
        env.update({k: str(v) for k, v in load_settings().items()})
        log_file = open(bot_dir / "bot.log", "a", encoding="utf-8")
        bot_process = subprocess.Popen(
            [sys.executable, "-u", BOT_SCRIPT],
            stdout=log_file,
            stderr=subprocess.STDOUT,
            bufsize=0,
            cwd=str(bot_dir),
            env=env,
        )
        (bot_dir / "bot.pid").write_text(str(bot_process.pid))
        socketio.emit("bot_status", {"running": True, "pid": bot_process.pid})
        return jsonify({"running": True, "pid": bot_process.pid})
    except Exception as e:
        return jsonify({"running": False, "error": str(e)}), 500

@app.route("/api/stats")
def api_stats():
    period = request.args.get("period", "all")
    all_trades = _read_all_trades()
    filtered = _filter_by_period(all_trades, period)
    return jsonify(compute_stats(filtered))

@app.route("/api/stats_all_periods")
def api_stats_all_periods():
    all_trades = _read_all_trades()
    labels = {"1h": "1 час", "4h": "4 часа", "24h": "24 часа", "7d": "7 дней", "all": "Всё время"}
    result = []
    for period in ["1h", "4h", "24h", "7d", "all"]:
        filtered = _filter_by_period(all_trades, period)
        s = compute_stats(filtered)
        result.append({
            "period": period,
            "label": labels[period],
            "total": s["total"],
            "wins": s["wins"],
            "losses": s["losses"],
            "winrate": s["winrate"],
            "avg_win": s["avg_win"],
            "avg_loss": s["avg_loss"],
            "total_pnl": s["total_pnl"],
        })
    return jsonify(result)

@app.route("/api/positions")
def api_positions():
    return jsonify(read_positions())


@app.route("/api/klines/<path:symbol>")
def api_klines(symbol):
    """Proxy Binance Futures klines for a given symbol to avoid CORS.
    Symbol can be 'BTC/USDT:USDT' (positions format) or plain 'BTCUSDT'.
    """
    # Normalise: "ZEC/USDT:USDT" → "ZECUSDT", "PIPPIN/USDT:USDT" → "PIPINUSDT"
    base = symbol.split('/')[0].strip().upper()
    if not base.endswith('USDT'):
        base = base + 'USDT'
    interval = request.args.get('interval', '5m')
    limit    = min(int(request.args.get('limit', '120')), 500)
    url = (f"https://fapi.binance.com/fapi/v1/klines"
           f"?symbol={base}&interval={interval}&limit={limit}")
    try:
        req = urllib.request.Request(url, headers={'User-Agent': 'AMR-Dashboard/1.0'})
        with urllib.request.urlopen(req, timeout=8) as resp:
            raw = json.loads(resp.read())
        candles = [
            {
                "time":  int(c[0]) // 1000,
                "open":  float(c[1]),
                "high":  float(c[2]),
                "low":   float(c[3]),
                "close": float(c[4]),
            }
            for c in raw
        ]
        return jsonify(candles)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500

@app.route("/api/reconciliation")
def api_reconciliation():
    positions = read_positions()
    state_audit = _latest_jsonl(STATE_AUDIT_FILE)
    recon_rows = _read_jsonl_tail(RECON_AUDIT_FILE, 80)
    universe = _latest_jsonl(UNIVERSE_AUDIT_FILE)
    repairs = []
    for row in recon_rows:
        for item in row.get("repaired", []) or []:
            item = dict(item)
            item["dt"] = row.get("dt")
            repairs.append(item)
    local_symbols = set(positions.keys())
    audit_symbols = set(state_audit.get("local_positions") or [])
    exchange_symbols = set(state_audit.get("exchange_positions") or [])
    return jsonify({
        "local_positions": sorted(local_symbols),
        "state_audit": state_audit,
        "local_vs_audit": {
            "only_local": sorted(local_symbols - audit_symbols),
            "only_audit": sorted(audit_symbols - local_symbols),
            "match": sorted(local_symbols & audit_symbols),
        },
        "local_vs_exchange": {
            "only_local": sorted(local_symbols - exchange_symbols) if exchange_symbols else [],
            "only_exchange": sorted(exchange_symbols - local_symbols) if exchange_symbols else [],
            "match": sorted(local_symbols & exchange_symbols) if exchange_symbols else [],
            "exchange_count": len(exchange_symbols),
        },
        "dataset": _dataset_reconciliation_summary(),
        "reconciliation": {
            "last_event": recon_rows[-1] if recon_rows else {},
            "recent_repairs": repairs[-12:],
            "events": recon_rows[-12:],
        },
        "universe": universe,
        "backups": _backup_summary(),
    })

@app.route("/api/log")
def api_log():
    with log_lock:
        lines = list(log_buffer)
    if not lines:
        log_path = Path(__file__).parent / "bot.log"
        if log_path.exists():
            try:
                with open(log_path, encoding="utf-8") as f:
                    file_lines = f.readlines()[-LOG_LINES:]
                lines = [l.rstrip() for l in file_lines]
            except Exception:
                pass
    return jsonify({"lines": lines})

@app.route("/api/equity")
def api_equity():
    limit = request.args.get("limit", 200, type=int)
    return jsonify(read_equity_log(limit))

@app.route("/api/settings", methods=["GET", "POST"])
def api_settings():
    if request.method == "POST":
        new_values = request.get_json(force=True)
        if not isinstance(new_values, dict):
            return jsonify({"ok": False, "error": "invalid payload"}), 400
        # Only allow keys present in schema
        allowed_keys = set()
        for group in SETTINGS_SCHEMA:
            for f in group["fields"]:
                allowed_keys.add(f["key"])
        sanitized = {k: str(v) for k, v in new_values.items() if k in allowed_keys}
        saved = save_settings(sanitized)
        return jsonify({"ok": True, "values": saved})
    # GET
    values = _redact_settings(load_settings())
    return jsonify({
        "schema": SETTINGS_SCHEMA,
        "values": values,
        "source": ".env",
        "cache_file": "bot_settings.json",
    })

# ── Profile management ──
PROFILE_DIR = Path(__file__).parent / "env_profiles"
ACTIVE_PROFILE_FILE = Path(__file__).parent / ".active_profile"

PROFILE_META = {
    "safe":       {"label": "🛡️ Safe",       "desc": "Мин. риск, мало сделок, плечо 5x"},
    "balanced":   {"label": "⚖️ Balanced",   "desc": "Баланс входов и защиты, плечо 10x"},
    "aggressive": {"label": "🔥 Aggressive", "desc": "Макс. входов, больше сделок, плечо 10x"},
}

def _list_profiles():
    profiles = []
    for name, meta in PROFILE_META.items():
        pf = PROFILE_DIR / f"live_{name}.env"
        if pf.exists():
            profiles.append({"name": name, "label": meta["label"], "desc": meta["desc"], "file": str(pf.name)})
    return profiles

def _get_active_profile():
    if ACTIVE_PROFILE_FILE.exists():
        return ACTIVE_PROFILE_FILE.read_text().strip()
    return None

def _apply_profile_to_env(profile_name):
    pf = PROFILE_DIR / f"live_{profile_name}.env"
    if not pf.exists():
        return False, f"Profile file not found: {pf}"
    env_file = Path(__file__).parent / ".env"
    if not env_file.exists():
        return False, ".env not found"
    # Read profile key=value pairs
    overrides = {}
    for line in pf.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" in line:
            k, v = line.split("=", 1)
            overrides[k.strip()] = v.strip()
    # Apply to .env
    env_lines = env_file.read_text(encoding="utf-8").splitlines()
    applied = set()
    new_lines = []
    for eline in env_lines:
        stripped = eline.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            ek = stripped.split("=", 1)[0].strip()
            if ek in overrides:
                new_lines.append(f"{ek}={overrides[ek]}")
                applied.add(ek)
                continue
        new_lines.append(eline)
    # Add keys not yet in .env
    for k, v in overrides.items():
        if k not in applied:
            new_lines.append(f"{k}={v}")
    env_file.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
    ACTIVE_PROFILE_FILE.write_text(profile_name)
    return True, "ok"

@app.route("/api/profiles")
def api_profiles():
    return jsonify({
        "profiles": _list_profiles(),
        "active": _get_active_profile(),
    })

@app.route("/api/profiles/apply", methods=["POST"])
def api_profiles_apply():
    global bot_process
    data = request.get_json(force=True)
    name = data.get("profile", "")
    if name not in PROFILE_META:
        return jsonify({"ok": False, "error": f"Unknown profile: {name}"}), 400
    ok, msg = _apply_profile_to_env(name)
    if not ok:
        return jsonify({"ok": False, "error": msg}), 500
    with _settings_lock:
        values = _load_settings_unlocked()
        _write_settings_cache(values)
        for k, v in values.items():
            os.environ[k] = str(v)
    bot_dir = Path(__file__).parent
    pid = None
    if data.get("restart"):
        # Restart bot with new .env
        try:
            # Kill existing bot
            if bot_process and bot_process.poll() is None:
                bot_process.send_signal(signal.SIGTERM)
                try:
                    bot_process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    bot_process.kill()
                bot_process = None
            try:
                subprocess.run(["pkill", "-f", "python3.*" + BOT_SCRIPT], timeout=5)
            except Exception:
                pass
            time.sleep(2)
            try:
                subprocess.run(["pkill", "-9", "-f", "python3.*" + BOT_SCRIPT], timeout=3)
            except Exception:
                pass
            time.sleep(1)
            for f in [".bot.lock", "bot.pid"]:
                try:
                    (bot_dir / f).unlink(missing_ok=True)
                except Exception:
                    pass
            # Start fresh
            env = os.environ.copy()
            log_file = open(bot_dir / "bot.log", "a", encoding="utf-8")
            bot_process = subprocess.Popen(
                [sys.executable, "-u", BOT_SCRIPT],
                stdout=log_file, stderr=subprocess.STDOUT,
                bufsize=0, cwd=str(bot_dir), env=env,
            )
            (bot_dir / "bot.pid").write_text(str(bot_process.pid))
            pid = bot_process.pid
            socketio.emit("bot_status", {"running": True, "pid": pid})
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)}), 500
    return jsonify({"ok": True, "profile": name, "pid": pid})

@app.route("/api/settings/reset", methods=["POST"])
def api_settings_reset():
    with _settings_lock:
        defaults = _get_defaults()
        updates = {k: v for k, v in defaults.items() if not _is_secret_setting(k)}
        _write_env_values(updates)
        for k, v in updates.items():
            os.environ[k] = str(v)
        values = _load_settings_unlocked()
        _write_settings_cache(values)
    return jsonify({"ok": True, "values": _redact_settings(values)})


def status_ping():
    while True:
        socketio.emit("bot_status", {"running": bot_is_running(), "pid": get_bot_pid()})
        time.sleep(5)


def write_dashboard_pid_files():
    pid = str(os.getpid())
    for name in (".webui.pid", "dashboard.pid", ".dashboard.pid"):
        try:
            (Path(__file__).parent / name).write_text(pid + "\n", encoding="utf-8")
        except Exception:
            pass


threading.Thread(target=status_ping, daemon=True).start()

if __name__ == "__main__":
    write_dashboard_pid_files()
    socketio.run(app, host=HOST, port=PORT)
