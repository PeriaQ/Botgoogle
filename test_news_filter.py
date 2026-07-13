#!/usr/bin/env python3
"""
Test news filter with new settings
"""
import os
import sys
from pathlib import Path

# Load .env
try:
    from dotenv import load_dotenv
    load_dotenv(override=True)
except:
    pass

sys.path.insert(0, str(Path(__file__).parent))

from news_filter import is_trading_allowed
import json

# Show current settings
print("\n" + "="*60)
print("📰 NEWS FILTER CONFIGURATION")
print("="*60)
print(f"NEWS_FILTER_ENABLED: {os.getenv('NEWS_FILTER_ENABLED', 'true')}")
print(f"NEWS_BLOCK_BEFORE_MIN: {os.getenv('NEWS_BLOCK_BEFORE_MIN', '18')}")
print(f"NEWS_BLOCK_AFTER_MIN: {os.getenv('NEWS_BLOCK_AFTER_MIN', '18')}")
print(f"NEWS_BLOCK_COUNTRIES: {os.getenv('NEWS_BLOCK_COUNTRIES', 'USD')}")

# Test the filter
print("\n" + "="*60)
print("🧪 TESTING FILTER")
print("="*60)

allowed, reason = is_trading_allowed()

if allowed:
    print("✅ Trading ALLOWED")
    print("   (No High Impact US news in the next 18 minutes)")
else:
    print("🛑 Trading BLOCKED")
    print(f"   Reason: {reason}")

print("="*60 + "\n")

# Show active news events
from news_filter import _get_events
from datetime import datetime, timezone
from dateutil import parser as date_parser

events = _get_events()
if events:
    print("📊 UPCOMING HIGH IMPACT EVENTS (ALL COUNTRIES):")
    print("-" * 60)
    
    high_impact = [e for e in events if e.get('impact') == 'High']
    
    if not high_impact:
        print("   None in this week")
    else:
        for ev in high_impact[:10]:
            country = ev.get('country', '')
            title = ev.get('title', '')
            date_str = ev.get('date', '')
            
            try:
                ev_time = date_parser.isoparse(date_str).astimezone(timezone.utc)
                time_str = ev_time.strftime("%H:%M UTC")
            except:
                time_str = "?"
            
            status = "🔴 BLOCKING" if country == "USD" else "⚪ ignored"
            print(f"   {status} | {country:4} | {time_str} | {title}")
    
    print("-" * 60 + "\n")
