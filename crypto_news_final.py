#!/root/bot/.venv/bin/python3
import requests
import time
import re
from bs4 import BeautifulSoup

TELEGRAM_TOKEN = '8600198472:AAEyfzanA1hbYbJN2fZsILTHFa1oFrnvF6c'
CHANNEL_ID = '@Periaqbot'

sent_titles = set()

def send_to_telegram(message):
    url = f'https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage'
    payload = {'chat_id': CHANNEL_ID, 'text': message, 'parse_mode': 'HTML'}
    r = requests.post(url, data=payload)
    print(f"Sent [{r.status_code}]: {message[:80]}")

def translate_ru(text):
    try:
        url = "https://translate.googleapis.com/translate_a/single"
        params = {"client": "gtx", "sl": "en", "tl": "ru", "dt": "t", "q": text}
        r = requests.get(url, params=params, timeout=10)
        result = r.json()
        return ''.join([part[0] for part in result[0] if part[0]])
    except:
        return text

def clean_html(text):
    """Убираем HTML теги из описания"""
    clean = re.sub(r'<[^>]+>', '', text)
    clean = re.sub(r'\s+', ' ', clean).strip()
    return clean[:600]  # Максимум 600 символов

def fetch_news_rss(rss_url, source_name):
    headers = {'User-Agent': 'Mozilla/5.0'}
    try:
        r = requests.get(rss_url, headers=headers, timeout=15)
        soup = BeautifulSoup(r.text, 'lxml-xml')
        items = soup.find_all('item')
        results = []
        for item in items[:5]:
            title = item.find('title')
            description = item.find('description') or item.find('summary')
            if title:
                t = title.get_text(strip=True)
                d = clean_html(description.get_text(strip=True)) if description else ''
                if t and t not in sent_titles:
                    results.append((t, d, source_name))
        return results
    except Exception as e:
        print(f"RSS error {source_name}: {e}")
        return []

print("🚀 Crypto News Bot v2 started!")
send_to_telegram("🚀 <b>Крипто-новостной бот запущен!</b>\nПубликую новости каждые 20 минут с 6 источников.")

while True:
    print("Fetching news...")
    news = []
    news += fetch_news_rss('https://www.coindesk.com/arc/outboundfeeds/rss/', 'CoinDesk')
    news += fetch_news_rss('https://cointelegraph.com/rss', 'CoinTelegraph')
    news += fetch_news_rss('https://cryptonews.com/news/feed/', 'CryptoNews')
    news += fetch_news_rss('https://bitcoinmagazine.com/.rss/full/', 'Bitcoin Magazine')
    news += fetch_news_rss('https://decrypt.co/feed', 'Decrypt')
    news += fetch_news_rss('https://www.theblock.co/rss.xml', 'The Block')

    new_count = 0
    for title, description, source in news:
        if title not in sent_titles:
            translated_title = translate_ru(title)
            translated_desc = translate_ru(description) if description else ''

            if translated_desc:
                message = f"📰 <b>{translated_title}</b>\n\n{translated_desc}\n\n📡 <i>{source}</i>"
            else:
                message = f"📰 <b>{translated_title}</b>\n\n📡 <i>{source}</i>"

            send_to_telegram(message)
            sent_titles.add(title)
            new_count += 1
            time.sleep(3)

    print(f"✅ Sent {new_count} new articles. Sleeping 20 min...")
    time.sleep(1800)
