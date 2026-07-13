import requests
import time
from googletrans import Translator

# Настройки
TELEGRAM_TOKEN = 'YOUR_TELEGRAM_BOT_TOKEN'
CHANNEL_ID = '@YOUR_CHANNEL_ID'

# Создание объекта Translator
translator = Translator()

# Функция для получения свежих новостей с Twitter
def fetch_twitter_news():
    # Здесь следует внедрить логику получения новостей с Твиттера
    return ["Криптовалюта ABC выросла на 5%", "Новая альтернатива для BTC"]

# Функция для отправки сообщения в канал
def send_to_telegram(message):
    url = f'https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage'
    payload = {'chat_id': CHANNEL_ID, 'text': message}
    requests.post(url, data=payload)

# Основной цикл
while True:
    news = fetch_twitter_news()  # Получение новостей
    for item in news:
        translated_message = translator.translate(item, dest='ru').text  # Перевод на русский
        send_to_telegram(translated_message)  # Отправка в Телеграм
    time.sleep(1200)  # Пауза на 20 минут