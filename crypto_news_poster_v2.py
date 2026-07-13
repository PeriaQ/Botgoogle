#!/root/bot/.venv/bin/python3
import requests
import time
import re
from bs4 import BeautifulSoup

# Настройки
TELEGRAM_TOKEN = '8600198472:AAEyfzanA1hbYbJN2fZsILTHFa1oFrnvF6c'
CHANNEL_ID = '@cryptonewsini'

sent_titles = set()

def send_to_telegram(message):
    url = f'https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage'
    payload = {'chat_id': CHANNEL_ID, 'text': message, 'parse_mode': 'HTML'}
    r = requests.post(url, data=payload)
    print(f"Sent: {r.status_code} | {message[:60]}")

def translate_with_google(text):
    """Простой перевод через бесплатный Google Translate без API"""
    try:
        url = "https://translate.googleapis.com/translate_a/single"
        params = {
            "client": "gtx",
            "sl": "en",
            "tl": "ru",
            "dt": "t",
            "q": text
        }
        r = requests.get(url, params=params, timeout=10)
        result = r.json()
        translated = ''.join([part[0] for part in result[0] if part[0]])
        return translated
    except Exception as e:
        print(f"Translation error: {e}")
        return text

def fetch_coindesk_news():
    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
    try:
        r = requests.get('https://www.coindesk.com/', headers=headers, timeout=15)
        soup = BeautifulSoup(r.text, 'html.parser')
        articles = []
        for tag in soup.find_all(['h2', 'h3', 'h4']):
            text = tag.get_text(strip=True)
            if len(text) > 20 and text not in sent_titles:
                articles.append(text)
        return articles[:5]  # Берём топ 5 новостей
    except Exception as e:
        print(f"Error fetching news: {e}")
        return []

def fetch_cointelegraph_news():
    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
    try:
        r = requests.get('https://cointelegraph.com/', headers=headers, timeout=15)
        soup = BeautifulSoup(r.text, 'html.parser')
        articles = []
        for tag in soup.find_all(['h2', 'h3']):
            text = tag.get_text(strip=True)
            if len(text) > 20 and text not in sent_titles:
                articles.append(text)
        return articles[:5]
    except Exception as e:
        print(f"Error fetching cointelegraph: {e}")
        return []

print("🚀 Crypto News Bot started!")

while True:
    print("Fetching news...")
    news = fetch_coindesk_news() + fetch_cointelegraph_news()
    
    new_count = 0
    for item in news:
        if item not in sent_titles:
            translated = translate_with_google(item)
            message = f"📰 <b>{translated}</b>"
            send_to_telegram(message)
            sent_titles.add(item)
            new_count += 1
            time.sleep(2)  # небольшая пауза между сообщениями
    
    print(f"Sent {new_count} new articles. Sleeping 20 min...")
    time.sleep(1200)
