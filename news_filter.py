import os
import json
import time
import logging
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)

CACHE_FILE = Path(__file__).parent / ".news_cache.json"
CACHE_EXPIRY_SEC = 6 * 3600  # 6 hours
URL = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"

def _fetch_news_events():
    """Fetch events from ForexFactory and save to cache."""
    try:
        req = urllib.request.Request(URL, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=10) as response:
            data = json.loads(response.read().decode("utf-8"))
            
            # Save to cache with timestamp
            cache_data = {
                "timestamp": time.time(),
                "events": data
            }
            with open(CACHE_FILE, "w", encoding="utf-8") as f:
                json.dump(cache_data, f)
            return data
    except Exception as e:
        logger.error(f"[NEWS] Failed to fetch news: {e}")
        return None

def _get_events():
    """Get events from cache if valid, else fetch."""
    if CACHE_FILE.exists():
        try:
            with open(CACHE_FILE, "r", encoding="utf-8") as f:
                cache_data = json.load(f)
            if time.time() - cache_data.get("timestamp", 0) < CACHE_EXPIRY_SEC:
                return cache_data.get("events", [])
        except Exception:
            pass
    return _fetch_news_events() or []

def is_trading_allowed() -> tuple[bool, str]:
    """
    Checks if trading is allowed based on macro news.
    Returns (allowed: bool, reason: str).
    
    Filters:
    - Only blocks on "High" impact events
    - Only from specified countries (NEWS_BLOCK_COUNTRIES)
    - Blocks NEWS_BLOCK_BEFORE_MIN before and NEWS_BLOCK_AFTER_MIN after event
    """
    enabled = os.getenv("NEWS_FILTER_ENABLED", "true").lower() == "true"
    if not enabled:
        return True, ""
        
    before_min = int(os.getenv("NEWS_BLOCK_BEFORE_MIN", "18"))
    after_min = int(os.getenv("NEWS_BLOCK_AFTER_MIN", "18"))
    
    # Only block High impact events from these countries (comma-separated, e.g. "USD,EUR,GBP")
    block_countries = os.getenv("NEWS_BLOCK_COUNTRIES", "USD").split(",")
    block_countries = [c.strip().upper() for c in block_countries if c.strip()]
    
    events = _get_events()
    if not events:
        return True, ""
        
    now = datetime.now(timezone.utc)
    
    for ev in events:
        impact = ev.get("impact", "")
        country = ev.get("country", "").upper()
        
        # Only check High impact events from specified countries
        if impact == "High" and country in block_countries:
            date_str = ev.get("date", "")
            if not date_str:
                continue
            try:
                # Example: "2026-05-19T02:00:00-04:00" -> aware datetime
                ev_time = datetime.fromisoformat(date_str)
                # Convert to UTC
                ev_time = ev_time.astimezone(timezone.utc)
                
                # Check if current time is within the blocked window
                diff = (now - ev_time).total_seconds() / 60.0
                
                if -before_min <= diff <= after_min:
                    title = f"{country} {ev.get('title', '')}"
                    return False, title
                    
            except Exception as e:
                continue
                
    return True, ""
