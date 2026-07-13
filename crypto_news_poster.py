import requests
import time
from googletrans import Translator

# Настройки
TELEGRAM_TOKEN = '8600198472:AAEyfzanA1hbYbJN2fZsILTHFa1oFrnvF6c'
CHANNEL_ID = '@cryptonewsini'

# Создание объекта Translator
translator = Translator()

# Функция для получения свежих новостей о криптовалюте

def fetch_crypto_news():
    # Здесь должна быть логика получения новостей с X или другого источника
    return ["Bitcoin достигает нового рекорда", "Ethereum запускает обновление"]

# Функция для отправки сообщения в канал
def send_to_telegram(message):
    url = f'https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage'
    payload = {'chat_id': CHANNEL_ID, 'text': message}
    requests.post(url, data=payload)

# Основной цикл
while True:
    news = fetch_crypto_news()  # Получение новостей
    for item in news:
        translated_message = translator.translate(item, dest='ru').text  # Перевод на русский
        send_to_telegram(translated_message)  # Отправка в Телеграм
    time.sleep(1200)  # Пауза на 20 минут