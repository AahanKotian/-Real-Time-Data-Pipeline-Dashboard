"""
FastAPI WebSocket Server
========================
Serves the dashboard HTML and streams live pipeline data
to all connected WebSocket clients.
"""

import asyncio
import json
import logging
from pathlib import Path
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import uvicorn

import pipeline as pl

log = logging.getLogger("server")

app = FastAPI(title="Live Data Pipeline Dashboard")

# ── WebSocket connection manager ───────────────────────────────────────────────
class ConnectionManager:
    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)
        log.info("WS client connected — total: %d", len(self.active))

    def disconnect(self, ws: WebSocket):
        if ws in self.active:
            self.active.remove(ws)
        log.info("WS client disconnected — total: %d", len(self.active))

    async def broadcast(self, msg: str):
        dead = []
        for ws in self.active:
            try:
                await ws.send_text(msg)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)

manager = ConnectionManager()
pl.register_broadcast(manager.broadcast)


# ── Routes ─────────────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    html_path = Path(__file__).parent / "static" / "index.html"
    return HTMLResponse(html_path.read_text())


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    # Send snapshot of buffered data immediately on connect
    snapshot = {
        source: list(buf)
        for source, buf in pl.STREAM_BUFFERS.items()
    }
    await ws.send_text(json.dumps({"type": "snapshot", "data": snapshot}))
    try:
        while True:
            await ws.receive_text()  # keep-alive ping from client
    except WebSocketDisconnect:
        manager.disconnect(ws)


@app.get("/api/stats")
async def stats():
    return pl.db_stats()


@app.get("/api/history/{source}")
async def history(source: str, limit: int = 50):
    if source not in pl.STREAM_BUFFERS:
        return {"error": "unknown source"}
    return pl.db_recent(source, limit)


# ── Startup ────────────────────────────────────────────────────────────────────

@app.on_event("startup")
async def startup():
    asyncio.create_task(pl.run_pipeline())
    log.info("Pipeline task launched")


def main():
    uvicorn.run(
        "server:app",
        host="0.0.0.0",
        port=8765,
        reload=False,
        log_level="info",
    )


if __name__ == "__main__":
    main()
