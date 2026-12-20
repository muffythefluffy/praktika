import asyncio
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel

BASE_DIR = Path(__file__).resolve().parent
DB_NAME = os.getenv("DB_PATH", "").strip()
if not DB_NAME:
    root_db = BASE_DIR / "monitoring.db"
    data_db = BASE_DIR / "data" / "monitoring.db"
    if data_db.exists():
        DB_NAME = str(data_db)
    elif root_db.exists():
        DB_NAME = str(root_db)
    else:
        (BASE_DIR / "data").mkdir(parents=True, exist_ok=True)
        DB_NAME = str(data_db)
Path(DB_NAME).parent.mkdir(parents=True, exist_ok=True)

load_dotenv(BASE_DIR / ".env")

# Логгирование
logging.basicConfig(
    filename=str(BASE_DIR / "errors.log"),
    level=logging.ERROR,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
TG_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()


def get_db():
    conn = sqlite3.connect(DB_NAME)
    conn.row_factory = sqlite3.Row
    return conn


DEFAULT_SOURCE_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=57.1522&longitude=65.5272&current=temperature_2m&timezone=Asia%2FYekaterinburg"
)


def init_db():
    with get_db() as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS sources (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                url TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_id INTEGER,
                name TEXT NOT NULL,
                unit TEXT,
                FOREIGN KEY (source_id) REFERENCES sources(id)
            );
            CREATE TABLE IF NOT EXISTS measurements (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                metric_id INTEGER,
                value REAL NOT NULL,
                recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (metric_id) REFERENCES metrics(id)
            );
            CREATE TABLE IF NOT EXISTS thresholds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                metric_id INTEGER UNIQUE,
                min_val REAL,
                max_val REAL,
                FOREIGN KEY (metric_id) REFERENCES metrics(id)
            );
        """)
        # Заполнение базы данных данными с Open-Meteo
        if not conn.execute("SELECT 1 FROM sources").fetchone():
            conn.execute(
                "INSERT INTO sources (name, url) VALUES (?, ?)",
                ("Open-Meteo Tyumen", DEFAULT_SOURCE_URL),
            )
            conn.execute("INSERT INTO metrics (source_id, name, unit) VALUES (1, 'temperature', '°C')")
            conn.execute("INSERT INTO thresholds (metric_id, min_val, max_val) VALUES (1, -30.0, 25.0)")
        else:
            conn.execute(
                "UPDATE sources SET url = ? WHERE url = ?",
                (DEFAULT_SOURCE_URL, "https://open-meteo.com"),
            )


async def send_telegram_alert(text: str):
    print(f"[ALERT] {text}")
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(url, json={"chat_id": TG_CHAT_ID, "text": text})
    except Exception as e:
        logging.error(f"Ошибка отправки в Telegram: {e}")


async def fetch_with_retries(url: str, retries: int = 3) -> Optional[float]:
    for attempt in range(1, retries + 1):
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                resp = await client.get(url)
                resp.raise_for_status()
                data = resp.json()
                return float(data["current"]["temperature_2m"])
        except Exception as e:
            logging.error(f"Попытка {attempt}/{retries} не удалась для {url}: {e}")
            await asyncio.sleep(1)
    return None


async def backfill_last_week():
    with get_db() as conn:
        metric = conn.execute("SELECT id FROM metrics LIMIT 1").fetchone()
        if not metric:
            return
        metric_id = metric["id"]
        since = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
        existing = {
            r["recorded_at"]
            for r in conn.execute(
                "SELECT recorded_at FROM measurements WHERE metric_id = ? AND recorded_at >= ?",
                (metric_id, since),
            ).fetchall()
        }

    url = (
        "https://api.open-meteo.com/v1/forecast"
        "?latitude=57.1522&longitude=65.5272"
        "&hourly=temperature_2m&past_days=7&forecast_days=1&timezone=Asia%2FYekaterinburg"
    )
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(url)
            resp.raise_for_status()
            data = resp.json()
    except Exception as e:
        logging.error(f"Не удалось загрузить данные за неделю: {e}")
        return

    times = data.get("hourly", {}).get("time", [])
    temps = data.get("hourly", {}).get("temperature_2m", [])
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    for t, v in zip(times, temps):
        if v is None:
            continue
        recorded_at = str(t).replace("T", " ")
        if len(recorded_at) == 16:
            recorded_at += ":00"
        if recorded_at > now_str:
            continue
        if recorded_at in existing:
            continue
        rows.append((metric_id, float(v), recorded_at))

    if not rows:
        return

    with get_db() as conn:
        conn.executemany(
            "INSERT INTO measurements (metric_id, value, recorded_at) VALUES (?, ?, ?)",
            rows,
        )


async def collector_worker():
    while True:
        with get_db() as conn:
            metric = conn.execute("""
                SELECT m.id, m.name, s.url, t.min_val, t.max_val
                FROM metrics m
                JOIN sources s ON m.source_id = s.id
                LEFT JOIN thresholds t ON t.metric_id = m.id
                LIMIT 1
            """).fetchone()

        if metric:
            val = await fetch_with_retries(metric["url"])
            if val is not None:
                now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                with get_db() as conn:
                    conn.execute(
                        "INSERT INTO measurements (metric_id, value, recorded_at) VALUES (?, ?, ?)",
                        (metric["id"], val, now)
                    )
                # Проверка порогов
                if (metric["min_val"] is not None and val < metric["min_val"]) or \
                   (metric["max_val"] is not None and val > metric["max_val"]):
                    await send_telegram_alert(
                        f"!Выход за порог! Метрика {metric['name']} = {val} (допустимо: {metric['min_val']}..{metric['max_val']})"
                    )
        await asyncio.sleep(3600)  # Сбор раз в час


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    await backfill_last_week()
    task = asyncio.create_task(collector_worker())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


class ThresholdUpdate(BaseModel):
    min_val: Optional[float] = None
    max_val: Optional[float] = None


@app.get("/", response_class=HTMLResponse)
async def serve_dashboard():
    index_path = BASE_DIR / "index.html"
    return HTMLResponse(index_path.read_text(encoding="utf-8"))


@app.get("/style.css")
async def serve_css():
    return FileResponse(BASE_DIR / "style.css", media_type="text/css")


@app.get("/api/measurements")
def get_measurements(
    source_id: Optional[int] = None,
    metric_id: Optional[int] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    if not date_from:
        date_from = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")

    base_query = """
        SELECT ms.id, ms.value, ms.recorded_at, m.name as metric, m.unit, s.name as source,
               ROW_NUMBER() OVER (
                   PARTITION BY strftime('%Y-%m-%d %H', ms.recorded_at)
                   ORDER BY ms.recorded_at DESC
               ) AS rn
        FROM measurements ms
        JOIN metrics m ON ms.metric_id = m.id
        JOIN sources s ON m.source_id = s.id
        WHERE 1=1
    """
    params = []
    if source_id:
        base_query += " AND s.id = ?"
        params.append(source_id)
    if metric_id:
        base_query += " AND m.id = ?"
        params.append(metric_id)
    if date_from:
        base_query += " AND ms.recorded_at >= ?"
        params.append(date_from)
    if date_to:
        base_query += " AND ms.recorded_at <= ?"
        params.append(date_to)

    query = f"""
        SELECT id, value, recorded_at, metric, unit, source
        FROM ({base_query})
        WHERE rn = 1
        ORDER BY recorded_at DESC
        LIMIT 1000
    """

    with get_db() as conn:
        rows = [dict(r) for r in conn.execute(query, params).fetchall()]
        rows.reverse()

        # Расчёт данных и определенние общего тренда
        if not rows:
            stats = {"avg": 0, "min": 0, "max": 0, "trend": "нет данных"}
        else:
            vals = [r["value"] for r in rows]
            trend = "стабильно"
            if len(vals) >= 2:
                if vals[-1] > vals[-2]:
                    trend = "рост"
                elif vals[-1] < vals[-2]:
                    trend = "падение"
            stats = {
                "avg": round(sum(vals) / len(vals), 2),
                "min": min(vals),
                "max": max(vals),
                "trend": trend,
            }

        threshold = conn.execute("SELECT min_val, max_val FROM thresholds WHERE metric_id = 1").fetchone()

    return {"data": rows, "stats": stats, "threshold": dict(threshold) if threshold else {}}


@app.post("/api/thresholds/{metric_id}")
def update_threshold(metric_id: int, payload: ThresholdUpdate):
    with get_db() as conn:
        cur = conn.execute(
            "UPDATE thresholds SET min_val = ?, max_val = ? WHERE metric_id = ?",
            (payload.min_val, payload.max_val, metric_id)
        )
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Метрика не найдена")
    return {"status": "ok"}