import requests
import time
from bs4 import BeautifulSoup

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
    soup = BeautifulSoup(response.text, 'html.parser')

    news_items = soup.find_all('h3')  # Изменяем на правильный тег для заголовков новостей
    news = [item.get_text() for item in news_items]  # Извлекаем текст
    return news

# Основной цикл
while True:
    news = fetch_crypto_news()  # Получение новостей
    for item in news:
        send_to_telegram(item)  # Отправка в Телеграм
    time.sleep(1200)  # Пауза на 20 минут