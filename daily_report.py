import requests
import time
import json
import datetime

TELEGRAM_TOKEN = '8600198472:AAEyfzanA1hbYbJN2fZsILTHFa1oFrnvF6c'
CHANNEL_ID = '@cryptonewsini'

LOG_FILE_PATH = '/home/ubuntu/bot/bot.log'

# Функция для отправки отчета в Telegram

def send_to_telegram(report):
    url = f'https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage'
    payload = {'chat_id': CHANNEL_ID, 'text': report, 'parse_mode': 'HTML'}
    requests.post(url, data=payload)

# Функция для генерации отчета

def generate_report():
    with open(LOG_FILE_PATH, 'r') as log_file:
        log_entries = log_file.readlines()

    report = f'<b>Ежечасный отчет {datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")}</b>\n\n'
    total_trades = 0
    profitable_trades = 0
    total_pnl = 0.0

    for entry in log_entries:
        if "TRADES" in entry:
            total_trades += 1
            if "WIN" in entry:
                profitable_trades += 1
                total_pnl += float(entry.split()[6])  # Извлечение PnL из лога

    win_rate = (profitable_trades / total_trades) * 100 if total_trades > 0 else 0
    import os
    try:
        load1, load5, load15 = os.getloadavg()
        cpu_load = f"{load1:.2f}, {load5:.2f}, {load15:.2f}"
    except Exception:
        cpu_load = "N/A"
        
    try:
        with open('/proc/meminfo', 'r') as f:
            lines = f.readlines()
        mem_total = int(lines[0].split()[1]) / 1024
        mem_avail = int(lines[2].split()[1]) / 1024
        mem_used = mem_total - mem_avail
        ram_usage = f"{mem_used:.0f}MB / {mem_total:.0f}MB"
    except Exception:
        ram_usage = "N/A"

    report += f'Количество сделок: {total_trades}\n'
    report += f'Количество выгодных сделок: {profitable_trades}\n'
    report += f'Общий PnL: {total_pnl:.2f} USD\n'
    report += f'Винрейт: {win_rate:.2f}%\n\n'
    report += f'🖥 <b>Сервер:</b>\n'
    report += f'Load Average (1/5/15m): {cpu_load}\n'
    report += f'RAM Использовано: {ram_usage}\n'

    return report

# Основной цикл для отправки отчета каждый час
while True:
    report = generate_report()
    send_to_telegram(report)
    print('Отправлен отчет:', report)
    time.sleep(3600)  # Пауза на 1 час