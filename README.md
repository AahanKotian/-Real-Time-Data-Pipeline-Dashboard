# 🔴 Real-Time Data Pipeline + Dashboard

A production-style data engineering project that collects live data from
multiple public APIs, processes it through a streaming pipeline, persists it
to SQLite, and streams updates to a web dashboard over WebSockets.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                             │
│  CoinGecko API   Open-Meteo API   ESPN API   HackerNews API     │
└────────┬───────────────┬────────────┬──────────────┬────────────┘
         │               │            │              │
         ▼               ▼            ▼              ▼
┌─────────────────────────────────────────────────────────────────┐
│                   ASYNC COLLECTORS (asyncio)                    │
│   collect_crypto()  collect_weather()  collect_sports()  ...    │
│         every 15s        every 60s        every 30s            │
└────────────────────────┬────────────────────────────────────────┘
                         │  _emit(source, record)
         ┌───────────────┼───────────────────┐
         ▼               ▼                   ▼
┌─────────────┐  ┌──────────────┐  ┌──────────────────────────┐
│ RING BUFFERS│  │  SQLite DB   │  │  WebSocket Broadcaster   │
│ (in-memory) │  │  (on-disk)   │  │  (to all clients)        │
│ deque(200)  │  │  events tbl  │  │  manager.broadcast()     │
└─────────────┘  └──────────────┘  └──────────────────────────┘
                                              │
                                   ┌──────────▼──────────┐
                                   │   BROWSER CLIENTS   │
                                   │   (WebSocket + JS)  │
                                   │   Live Dashboard    │
                                   └─────────────────────┘
```

### Key Components

| File | Role |
|------|------|
| `pipeline.py` | Async data collectors + ring buffers + SQLite storage |
| `server.py`   | FastAPI app, WebSocket manager, REST endpoints |
| `static/index.html` | Live dashboard (vanilla JS + SVG sparklines) |

### Data Flow

1. **Collectors** run as concurrent asyncio tasks, each polling a public API
   on its own interval
2. Each record is passed to `_emit()` which:
   - Pushes to the in-memory `deque` (ring buffer)
   - Writes to SQLite for persistence
   - Broadcasts to all connected WebSocket clients
3. New browser clients receive a full **snapshot** of all buffers immediately
   on connect, then receive live updates as they come in

---

## Setup & Run

```bash
# Install dependencies
pip install -r requirements.txt

# Run the server (from the pipeline/ directory)
python server.py
```

Then open **http://localhost:8765** in your browser.

---

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /` | Live dashboard |
| `WS /ws` | WebSocket stream |
| `GET /api/stats` | Event counts by source |
| `GET /api/history/{source}` | Last N events from SQLite |

### Example queries

```bash
# How many events have been collected?
curl http://localhost:8765/api/stats

# Last 20 crypto events from DB
curl http://localhost:8765/api/history/crypto?limit=20

# Sources: crypto | weather | sports | news
```

---

## Data Sources (all free, no API keys required)

| Source | API | Interval | Data |
|--------|-----|----------|------|
| Crypto | CoinGecko public | 15s | Top-10 prices, volume, % changes |
| Weather | Open-Meteo | 60s | 6 global cities, temp/humidity/wind |
| Sports | ESPN public feeds | 30s | NBA/NFL/NHL/MLB live scores |
| News | HackerNews Firebase | 90s | Top-10 stories, scores, comments |

---

## Resume-Worthy Concepts Demonstrated

- **Async pipeline architecture** — concurrent producers with `asyncio.gather()`
- **Stream processing pattern** — ring buffers as in-memory "topics" (like Kafka topics, simplified)
- **Event-driven architecture** — `_emit()` fan-out to multiple consumers
- **WebSocket real-time push** — server-initiated updates, not polling
- **Persistent storage** — SQLite with auto-trimming trigger
- **REST + WebSocket hybrid API** — snapshot on connect + incremental updates
- **Backpressure handling** — `maxlen` on deques, DB trim trigger
- **Error isolation** — each collector fails independently, others keep running

---

## Extending This Project

```
Next-level upgrades:
├── Replace ring buffers with Redis Streams or Kafka topics
├── Add PostgreSQL + TimescaleDB for time-series queries
├── Add a processing layer (anomaly detection, moving averages)
├── Containerize with Docker Compose (app + redis + postgres)
├── Add Prometheus metrics + Grafana dashboard
└── Deploy to a VPS and add HTTPS + nginx reverse proxy
```
