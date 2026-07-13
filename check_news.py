#!/usr/bin/env python3
"""
Check current Forex Factory news events
"""
import json
import urllib.request
from datetime import datetime, timezone
from dateutil import parser as date_parser

URL = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"

def get_current_news():
    try:
        req = urllib.request.Request(URL, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=10) as response:
            events = json.loads(response.read().decode("utf-8"))
        
        now = datetime.now(timezone.utc)
        
        print("\n" + "="*80)
        print("📰 FOREX FACTORY CALENDAR - CURRENT & UPCOMING")
        print("="*80 + "\n")
        
        # Sort by time
        events_sorted = []
        for ev in events:
            try:
                ev_time = date_parser.isoparse(ev.get("date", ""))
                ev_time = ev_time.astimezone(timezone.utc)
                events_sorted.append((ev_time, ev))
            except:
                continue
        
        events_sorted.sort(key=lambda x: x[0])
        
        impact_colors = {
            "High": "🔴",
            "Medium": "🟡", 
            "Low": "🟢"
        }
        
        for ev_time, ev in events_sorted[-20:]:  # Last 20 events
            impact = ev.get("impact", "")
            country = ev.get("country", "")
            title = ev.get("title", "")
            forecast = ev.get("forecast", "—")
            previous = ev.get("previous", "—")
            
            icon = impact_colors.get(impact, "⚪")
            
            time_diff = (ev_time - now).total_seconds() / 60
            
            if -30 <= time_diff <= 30:
                status = "⚡ ACTIVE NOW!" if -18 <= time_diff <= 18 else "📍 NEARBY"
            elif time_diff > 0:
                status = "⏱️  COMING UP" if time_diff < 120 else ""
            else:
                status = "✓ PASSED"
            
            time_str = ev_time.strftime("%H:%M UTC")
            mins_str = f"({time_diff:+.0f}min)" if abs(time_diff) < 1000 else ""
            
            print(f"{icon} {impact:6} | {country:4} | {time_str} {mins_str} | {status}")
            print(f"   📌 {title}")
            if forecast != "—":
                print(f"   📊 Forecast: {forecast} | Previous: {previous}")
            print()
        
        print("="*80)
        print("Legend: 🔴 High Impact | 🟡 Medium | 🟢 Low")
        print("="*80 + "\n")
        
    except Exception as e:
        print(f"[ERROR] {e}")

if __name__ == "__main__":
    get_current_news()
