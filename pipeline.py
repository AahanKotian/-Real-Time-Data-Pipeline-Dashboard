"""
Real-Time Data Pipeline
========================
Collects live data from multiple sources, processes it,
stores in SQLite, and streams to connected WebSocket clients.

Sources:
  - Crypto prices (CoinGecko public API - no key needed)
  - Weather (Open-Meteo - no key needed)
  - Sports scores (ESPN public feed)
  - News headlines (HackerNews public API)
"""

import asyncio
import sqlite3
import json
import time
import logging
import aiohttp
from datetime import datetime, timezone
from collections import deque
from typing import Any

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("pipeline")

DB_PATH = "data/pipeline.db"

# ── In-memory ring buffers (acts like a mini stream topic per source) ──────────
STREAM_BUFFERS: dict[str, deque] = {
    "crypto":  deque(maxlen=200),
    "weather": deque(maxlen=60),
    "sports":  deque(maxlen=100),
    "news":    deque(maxlen=100),
}

# Registered WebSocket broadcast callbacks (set by the server)
_broadcast_callbacks: list = []

def register_broadcast(cb):
    _broadcast_callbacks.append(cb)

async def _emit(source: str, record: dict):
    """Push a processed record into the buffer and broadcast to WS clients."""
    record["source"] = source
    record["ts"] = datetime.now(timezone.utc).isoformat()
    STREAM_BUFFERS[source].appendleft(record)
    _db_insert(source, record)
    msg = json.dumps({"type": "update", "source": source, "data": record})
    for cb in _broadcast_callbacks:
        try:
            await cb(msg)
        except Exception:
            pass

# ── SQLite Storage ─────────────────────────────────────────────────────────────
def init_db():
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS events (
            id      INTEGER PRIMARY KEY AUTOINCREMENT,
            source  TEXT NOT NULL,
            ts      TEXT NOT NULL,
            payload TEXT NOT NULL
        )
    """)
    # Keep only last 5000 rows to avoid unbounded growth
    cur.execute("""
        CREATE TRIGGER IF NOT EXISTS trim_events
        AFTER INSERT ON events
        BEGIN
          DELETE FROM events WHERE id <= (SELECT MAX(id) - 5000 FROM events);
        END
    """)
    con.commit()
    con.close()
    log.info("SQLite DB ready at %s", DB_PATH)

def _db_insert(source: str, record: dict):
    try:
        con = sqlite3.connect(DB_PATH)
        con.execute(
            "INSERT INTO events (source, ts, payload) VALUES (?, ?, ?)",
            (source, record["ts"], json.dumps(record))
        )
        con.commit()
        con.close()
    except Exception as e:
        log.warning("DB insert error: %s", e)

def db_recent(source: str, limit: int = 50) -> list[dict]:
    try:
        con = sqlite3.connect(DB_PATH)
        rows = con.execute(
            "SELECT payload FROM events WHERE source=? ORDER BY id DESC LIMIT ?",
            (source, limit)
        ).fetchall()
        con.close()
        return [json.loads(r[0]) for r in rows]
    except Exception:
        return []

def db_stats() -> dict:
    try:
        con = sqlite3.connect(DB_PATH)
        rows = con.execute(
            "SELECT source, COUNT(*) FROM events GROUP BY source"
        ).fetchall()
        total = con.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        con.close()
        return {"total": total, "by_source": dict(rows)}
    except Exception:
        return {"total": 0, "by_source": {}}

# ── Collectors ─────────────────────────────────────────────────────────────────

async def collect_crypto(session: aiohttp.ClientSession):
    """Poll CoinGecko every 15 s for top-10 crypto prices."""
    url = (
        "https://api.coingecko.com/api/v3/coins/markets"
        "?vs_currency=usd&order=market_cap_desc&per_page=10&page=1"
        "&sparkline=false&price_change_percentage=1h,24h"
    )
    while True:
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    coins = await resp.json()
                    for coin in coins:
                        record = {
                            "id":       coin["id"],
                            "symbol":   coin["symbol"].upper(),
                            "name":     coin["name"],
                            "price":    coin["current_price"],
                            "change1h": coin.get("price_change_percentage_1h_in_currency"),
                            "change24h":coin.get("price_change_percentage_24h"),
                            "volume":   coin.get("total_volume"),
                            "market_cap": coin.get("market_cap"),
                        }
                        await _emit("crypto", record)
                    log.info("Crypto: fetched %d coins", len(coins))
                elif resp.status == 429:
                    log.warning("Crypto: rate-limited, backing off 60s")
                    await asyncio.sleep(60)
                    continue
        except Exception as e:
            log.warning("Crypto collector error: %s", e)
        await asyncio.sleep(15)


async def collect_weather(session: aiohttp.ClientSession):
    """Poll Open-Meteo every 60 s for weather in major cities."""
    cities = [
        {"name": "New York",    "lat": 40.71,  "lon": -74.01},
        {"name": "London",      "lat": 51.51,  "lon": -0.13},
        {"name": "Tokyo",       "lat": 35.68,  "lon": 139.69},
        {"name": "Sydney",      "lat": -33.87, "lon": 151.21},
        {"name": "Toronto",     "lat": 43.65,  "lon": -79.38},
        {"name": "Dubai",       "lat": 25.20,  "lon": 55.27},
    ]
    wmo_codes = {
        0:"Clear", 1:"Mainly clear", 2:"Partly cloudy", 3:"Overcast",
        45:"Foggy", 48:"Icy fog", 51:"Light drizzle", 53:"Drizzle",
        61:"Light rain", 63:"Rain", 71:"Light snow", 73:"Snow",
        80:"Showers", 81:"Heavy showers", 95:"Thunderstorm",
    }
    while True:
        for city in cities:
            try:
                url = (
                    f"https://api.open-meteo.com/v1/forecast"
                    f"?latitude={city['lat']}&longitude={city['lon']}"
                    f"&current=temperature_2m,relative_humidity_2m,"
                    f"wind_speed_10m,weather_code,apparent_temperature"
                    f"&temperature_unit=celsius&wind_speed_unit=kmh"
                )
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        cur = data.get("current", {})
                        code = cur.get("weather_code", 0)
                        record = {
                            "city":        city["name"],
                            "temp_c":      cur.get("temperature_2m"),
                            "feels_like":  cur.get("apparent_temperature"),
                            "humidity":    cur.get("relative_humidity_2m"),
                            "wind_kmh":    cur.get("wind_speed_10m"),
                            "condition":   wmo_codes.get(code, "Unknown"),
                            "weather_code": code,
                        }
                        await _emit("weather", record)
            except Exception as e:
                log.warning("Weather collector error (%s): %s", city["name"], e)
            await asyncio.sleep(1)  # stagger requests
        log.info("Weather: refreshed %d cities", len(cities))
        await asyncio.sleep(60)


async def collect_news(session: aiohttp.ClientSession):
    """Poll HackerNews top stories every 90 s."""
    while True:
        try:
            async with session.get(
                "https://hacker-news.firebaseio.com/v0/topstories.json",
                timeout=aiohttp.ClientTimeout(total=10)
            ) as resp:
                if resp.status == 200:
                    ids = (await resp.json())[:10]
                    for story_id in ids:
                        try:
                            async with session.get(
                                f"https://hacker-news.firebaseio.com/v0/item/{story_id}.json",
                                timeout=aiohttp.ClientTimeout(total=8)
                            ) as sr:
                                if sr.status == 200:
                                    item = await sr.json()
                                    if item and item.get("type") == "story":
                                        record = {
                                            "id":      item.get("id"),
                                            "title":   item.get("title", ""),
                                            "url":     item.get("url", "#"),
                                            "score":   item.get("score", 0),
                                            "by":      item.get("by", "anon"),
                                            "comments":item.get("descendants", 0),
                                        }
                                        await _emit("news", record)
                            await asyncio.sleep(0.3)
                        except Exception:
                            pass
                    log.info("News: fetched %d stories", len(ids))
        except Exception as e:
            log.warning("News collector error: %s", e)
        await asyncio.sleep(90)


async def collect_sports(session: aiohttp.ClientSession):
    """Poll ESPN public scoreboard APIs every 30 s."""
    endpoints = [
        {"league": "NBA", "url": "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"},
        {"league": "NFL", "url": "https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard"},
        {"league": "NHL", "url": "https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard"},
        {"league": "MLB", "url": "https://site.api.espn.com/apis/site/v2/sports/baseball/mlb/scoreboard"},
    ]
    while True:
        for ep in endpoints:
            try:
                async with session.get(ep["url"], timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        events = data.get("events", [])
                        for event in events[:6]:  # top 6 games
                            comps = event.get("competitions", [{}])[0]
                            competitors = comps.get("competitors", [])
                            if len(competitors) < 2:
                                continue
                            home = next((c for c in competitors if c.get("homeAway") == "home"), competitors[0])
                            away = next((c for c in competitors if c.get("homeAway") == "away"), competitors[1])
                            status = event.get("status", {}).get("type", {})
                            record = {
                                "league":      ep["league"],
                                "event_id":    event.get("id"),
                                "home_team":   home.get("team", {}).get("abbreviation", "?"),
                                "away_team":   away.get("team", {}).get("abbreviation", "?"),
                                "home_score":  home.get("score", "0"),
                                "away_score":  away.get("score", "0"),
                                "status":      status.get("description", "Scheduled"),
                                "period":      event.get("status", {}).get("period", 0),
                                "clock":       event.get("status", {}).get("displayClock", ""),
                                "name":        event.get("shortName", ""),
                            }
                            await _emit("sports", record)
                        if events:
                            log.info("Sports %s: %d games", ep["league"], len(events))
            except Exception as e:
                log.warning("Sports collector error (%s): %s", ep["league"], e)
            await asyncio.sleep(1)
        await asyncio.sleep(30)


# ── Pipeline entrypoint ────────────────────────────────────────────────────────

async def run_pipeline():
    init_db()
    log.info("Pipeline starting — connecting to data sources...")
    connector = aiohttp.TCPConnector(limit=20)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(
            collect_crypto(session),
            collect_weather(session),
            collect_news(session),
            collect_sports(session),
        )
