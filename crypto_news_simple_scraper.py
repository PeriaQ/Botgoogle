import requests
import time
import re

# Настройки
TELEGRAM_TOKEN = '8600198472:AAEyfzanA1hbYbJN2fZsILTHFa1oFrnvF6c'
CHANNEL_ID = '@cryptonewsini'

# Функция для отправки сообщения в канал
def send_to_telegram(message):
    url = f'https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage'
    payload = {'chat_id': CHANNEL_ID, 'text': message}
    requests.post(url, data=payload)

# Функция для получения новостей с CoinDesk

def fetch_crypto_news():
    url = 'https://www.coindesk.com/'
    response = requests.get(url)
    page_content = response.text
    # Пример поиска заголовков новостей с помощью простого регулярного выражения
    news_items = re.findall(r'<h4.*?>(.*?)</h4>', page_content)
    return [item for sublist in news_items for item in sublist]  # Разворачиваем списки

# Основной цикл
while True:
    news = fetch_crypto_news()  # Получение новостей
    for item in news:
        send_to_telegram(item)  # Отправка в Телеграм
    time.sleep(1200)  # Пауза на 20 минут