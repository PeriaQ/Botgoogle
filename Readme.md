\# 🤖 AI Crypto Trading Bot v8.3



\## Структура папки



```

bot/

├── trading\_bot\_v8\_3.py     # Основной бот

├── webui.py                # Веб-дашборд

├── .env                    # Настройки (заполни перед запуском)

├── requirements.txt        # Зависимости Python

├── start.sh                # Скрипт запуска

│

├── training\_dataset.jsonl  # Создаётся автоматически

├── positions\_state.json    # Создаётся автоматически

├── equity\_curve.jsonl      # Создаётся автоматически

├── ml\_scores.json          # Создаётся автоматически

└── bot.log                 # Лог бота (при запуске через start.sh)

```



\---



\## Быстрый старт



\### 1. Установи зависимости



```bash

\# TA-Lib (нужна системная библиотека)

sudo apt install -y libta-lib-dev

pip install TA-Lib



\# Остальные пакеты

pip install -r requirements.txt

```



\### 2. Заполни .env



```bash

nano .env

```



Минимально нужно:

\- `API\_KEY` и `API\_SECRET` — ключи Binance Futures

\- `USE\_TESTNET=true` для начала (demo-режим)

\- `TRAINING\_MODE=true` для сбора данных



\### 3. Запуск



```bash

chmod +x start.sh



\# Запустить бот + дашборд

./start.sh



\# Только бот (без дашборда)

./start.sh bot



\# Только дашборд

./start.sh ui



\# Остановить всё

./start.sh stop



\# Посмотреть логи

./start.sh logs

```



\### 4. Открой дашборд



```

http://localhost:5000

```



\---



\## Режимы работы



| Переменная | Значение | Описание |

|---|---|---|

| `USE\_TESTNET=true` | Demo | Торгует на демо-счёте Binance |

| `USE\_TESTNET=false` | Live | Реальные деньги |

| `TRAINING\_MODE=true` | Сбор данных | Нет блокировки по drawdown |

| `TRAINING\_MODE=false` | Боевой | Полные фильтры риска |

| `MIRROR\_MODE=true` | Зеркало | LONG→SHORT, SHORT→LONG |



\---



\## Ollama (опционально)



Бот использует локальную AI для определения рыночного режима:



```bash

\# Установка

curl -fsSL https://ollama.ai/install.sh | sh



\# Скачать модель

ollama pull llama3.2:3b



\# Проверить

ollama run llama3.2:3b "Reply ONLY: SIDEWAYS"

```



Если Ollama не запущена — бот работает с fallback на индикаторный режим.



\---



\## Binance API ключи



1\. Зайди на \[binance.com](https://www.binance.com) → API Management

2\. Создай ключ с правами: \*\*Futures Trading\*\* (Enable Futures)

3\. Ограничь по IP если нужно

4\. Скопируй в `.env`



> ⚠️ Никогда не включай \*\*Enable Withdrawals\*\* для торгового ключа



\---



\## Файлы данных



| Файл | Описание |

|---|---|

| `training\_dataset.jsonl` | История сделок для ML (растёт автоматически) |

| `positions\_state.json` | Текущие открытые позиции |

| `equity\_curve.jsonl` | Кривая equity по времени |

| `signal\_model.pkl` | ML модель (создаётся после обучения) |



\---



\## Остановка



```bash

./start.sh stop



\# или через Ctrl+C если запущен в терминале

```



При остановке бот сохраняет позиции и ML данные автоматически.

