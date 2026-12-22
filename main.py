import asyncio
import hashlib
import hmac
import logging
import math
import os
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel

from common import (
    BASE_DIR,
    BOT_DB_PATH,
    DEFAULT_CHECK_INTERVAL,
    MAX_CHECK_INTERVAL,
    MIN_CHECK_INTERVAL,
    MONITORING_DB_PATH,
    init_bot_db_schema,
    open_db,
    utc_now_str,
)

load_dotenv(BASE_DIR / ".env")

# Логгирование
logging.basicConfig(
    filename=str(BASE_DIR / "errors.log"),
    level=logging.ERROR,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
TG_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()

TELEGRAM_BOT_USERNAME = "weathdashboard_bot"
SESSION_SECRET = TG_BOT_TOKEN or "dev-session-secret"
SESSION_COOKIE = "weather_session"
SESSION_MAX_AGE = 30 * 24 * 3600
LOGIN_TOKEN_TTL = 300


def get_db():
    return open_db(MONITORING_DB_PATH)


def sign_session(user_id: int) -> str:
    signature = hmac.new(
        SESSION_SECRET.encode(), str(user_id).encode(), hashlib.sha256
    ).hexdigest()
    return f"{user_id}.{signature}"


def session_user_id(request: Request) -> Optional[int]:
    value = request.cookies.get(SESSION_COOKIE)
    if not value or "." not in value:
        return None
    raw_id, signature = value.split(".", 1)
    try:
        user_id = int(raw_id)
    except ValueError:
        return None
    expected = hmac.new(
        SESSION_SECRET.encode(), str(user_id).encode(), hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(signature, expected):
        return None
    return user_id


def set_session_cookie(response: Response, user_id: int) -> None:
    response.set_cookie(
        SESSION_COOKIE,
        sign_session(user_id),
        max_age=SESSION_MAX_AGE,
        httponly=True,
        samesite="lax",
        secure=False,
        path="/",
    )


def get_bot_user_settings(telegram_id: int) -> dict:
    result = {
        "default_city": None,
        "min_limit": None,
        "max_limit": None,
        "check_interval": DEFAULT_CHECK_INTERVAL,
    }
    if not BOT_DB_PATH.exists():
        return result
    try:
        with open_db(BOT_DB_PATH) as conn:
            row = conn.execute(
                "SELECT city, latitude, longitude, timezone, min_limit, max_limit, "
                "check_interval FROM bot_users WHERE user_id = ?",
                (telegram_id,),
            ).fetchone()
    except sqlite3.Error:
        return result
    if not row:
        return result
    result["min_limit"] = row["min_limit"]
    result["max_limit"] = row["max_limit"]
    result["check_interval"] = row["check_interval"] or DEFAULT_CHECK_INTERVAL
    if row["city"] and row["latitude"] is not None and row["longitude"] is not None:
        label = row["city"]
        result["default_city"] = {
            "name": label,
            "label": label,
            "admin1": "",
            "country": "",
            "latitude": float(row["latitude"]),
            "longitude": float(row["longitude"]),
            "timezone": row["timezone"] or "UTC",
        }
    return result


BACKFILL_DAYS = 365
FORECAST_PAST_DAYS = 92  # максимум, который отдаёт forecast API Open-Meteo
CURRENT_WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_WEATHER_TTL = 600  # 10 минут: Open-Meteo обновляет текущую погоду раз в 15 минут
CURRENT_WEATHER_ERROR_TTL = 60

WEATHER_CODE_LABELS = {
    0: "солнечно",
    1: "малооблачно",
    2: "облачно",
    3: "пасмурно",
    45: "туман",
    48: "туман",
    51: "морось",
    53: "морось",
    55: "морось",
    56: "ледяная морось",
    57: "ледяная морось",
    61: "дождь",
    63: "дождь",
    65: "дождь",
    66: "ледяной дождь",
    67: "ледяной дождь",
    71: "снег",
    73: "снег",
    75: "снег",
    77: "снежная крупа",
    80: "ливень",
    81: "ливень",
    82: "ливень",
    85: "снегопад",
    86: "снегопад",
    95: "гроза",
    96: "гроза с градом",
    99: "гроза с градом",
}

_current_weather_cache: dict[tuple[float, float, str], tuple[Optional[dict], float]] = {}


def weather_condition_label(code) -> str:
    if code is None:
        return ""
    try:
        return WEATHER_CODE_LABELS.get(int(code), "неизвестно")
    except (TypeError, ValueError):
        return ""


async def fetch_current_weather(
    latitude: float, longitude: float, timezone_name: str
) -> Optional[dict]:
    timezone_name = timezone_name or "UTC"
    key = (round(float(latitude), 3), round(float(longitude), 3), timezone_name)
    cached = _current_weather_cache.get(key)
    if cached is not None:
        value, fetched_at = cached
        ttl = CURRENT_WEATHER_TTL if value is not None else CURRENT_WEATHER_ERROR_TTL
        if time.monotonic() - fetched_at < ttl:
            return value
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                CURRENT_WEATHER_URL,
                params={
                    "latitude": latitude,
                    "longitude": longitude,
                    "current": "temperature_2m,weather_code",
                    "timezone": timezone_name,
                },
            )
            resp.raise_for_status()
            data = resp.json()
        current = data.get("current") or {}
        temperature = current.get("temperature_2m")
        code = current.get("weather_code")
        result = {
            "temperature": float(temperature) if temperature is not None else None,
            "weather_code": int(code) if code is not None else None,
            "condition": weather_condition_label(code),
            "time": current.get("time"),
        }
        _current_weather_cache[key] = (result, time.monotonic())
        return result
    except Exception as e:
        logging.error(
            f"Не удалось загрузить текущую погоду ({latitude}, {longitude}): {e}"
        )
        fallback = cached[0] if cached else None
        _current_weather_cache[key] = (fallback, time.monotonic())
        return fallback


def build_source_url(latitude: float, longitude: float, timezone: str) -> str:
    return (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={latitude}&longitude={longitude}"
        f"&current=temperature_2m,weather_code&timezone={quote(timezone)}"
    )


def build_label(name: str, admin1: Optional[str] = None, country: Optional[str] = None) -> str:
    parts = []
    seen = set()
    for part in (name, admin1, country):
        part = (part or "").strip()
        if part and part.casefold() not in seen:
            parts.append(part)
            seen.add(part.casefold())
    return ", ".join(parts)


def normalize_region(region: str) -> str:
    region = (region or "").strip()
    for wrong, right in (
        (" Область", " область"),
        (" Автономный Округ", " автономный округ"),
        (" Автономная Область", " автономная область"),
    ):
        region = region.replace(wrong, right)
    return region


RU_REGION_MARKERS = (
    "область",
    "край",
    "республика",
    "округ",
    "автономная",
    "москва",
    "санкт-петербург",
    "севастополь",
)


def needs_region_clarification(name: str, admin1: str, country: str, country_code: str) -> bool:
    if not admin1 or not country:
        return True
    admin1_folded = admin1.casefold()
    if admin1_folded == name.casefold():
        return True
    if (country_code or "").upper() == "RU":
        return not any(marker in admin1_folded for marker in RU_REGION_MARKERS)
    return False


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
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT
            );
            CREATE TABLE IF NOT EXISTS web_users (
                telegram_id INTEGER PRIMARY KEY,
                username TEXT NOT NULL DEFAULT '',
                first_name TEXT NOT NULL DEFAULT '',
                created_at TEXT,
                last_login TEXT
            );
        """)

        # Миграция: координаты и часовой пояс источника для загрузки по городам
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(sources)").fetchall()}
        for column, column_type in (
            ("latitude", "REAL"),
            ("longitude", "REAL"),
            ("timezone", "TEXT"),
            ("admin1", "TEXT"),
            ("country", "TEXT"),
        ):
            if column not in columns:
                conn.execute(f"ALTER TABLE sources ADD COLUMN {column} {column_type}")

        # Приводим имя источника из старой версии к названию города
        conn.execute("UPDATE sources SET name = 'Тюмень' WHERE name = 'Open-Meteo Tyumen'")

        # Убеждаемся, что у существующих источников есть метрика и порог
        for source in conn.execute("SELECT id FROM sources").fetchall():
            source_id = source["id"]
            metric = conn.execute(
                "SELECT id FROM metrics WHERE source_id = ? ORDER BY id LIMIT 1",
                (source_id,),
            ).fetchone()
            if metric:
                metric_id = metric["id"]
            else:
                cur = conn.execute(
                    "INSERT INTO metrics (source_id, name, unit) VALUES (?, 'temperature', '°C')",
                    (source_id,),
                )
                metric_id = cur.lastrowid
            conn.execute(
                "INSERT OR IGNORE INTO thresholds (metric_id, min_val, max_val) VALUES (?, ?, ?)",
                (metric_id, -30.0, 25.0),
            )


def set_last_update_utc() -> None:
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO meta (key, value) VALUES ('last_update_utc', ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),),
        )


def get_last_update_utc() -> Optional[str]:
    with get_db() as conn:
        row = conn.execute(
            "SELECT value FROM meta WHERE key = 'last_update_utc'"
        ).fetchone()
    return row["value"] if row else None


def parse_hourly_rows(data, metric_id: int, now_str: str, existing: set) -> list:
    times = data.get("hourly", {}).get("time", [])
    temps = data.get("hourly", {}).get("temperature_2m", [])
    rows = []
    for t, v in zip(times, temps):
        if v is None:
            continue
        recorded_at = str(t).replace("T", " ")
        if len(recorded_at) == 16:
            recorded_at += ":00"
        if recorded_at > now_str or recorded_at in existing:
            continue
        rows.append((metric_id, float(v), recorded_at))
    return rows


def save_rows(rows: list):
    if not rows:
        return
    with get_db() as conn:
        conn.executemany(
            "INSERT INTO measurements (metric_id, value, recorded_at) VALUES (?, ?, ?)",
            rows,
        )


async def fetch_json(client: httpx.AsyncClient, url: str, label: str):
    try:
        resp = await client.get(url)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        logging.error(f"Не удалось загрузить данные для {label}: {e}")
        return None


async def backfill_history(source_ids: Optional[list[int]] = None):
    query = """
        SELECT s.id AS source_id, s.latitude, s.longitude, s.timezone,
               m.id AS metric_id
        FROM sources s
        JOIN metrics m ON m.source_id = s.id
        WHERE s.latitude IS NOT NULL AND s.longitude IS NOT NULL
    """
    params = []
    if source_ids:
        placeholders = ",".join("?" for _ in source_ids)
        query += f" AND s.id IN ({placeholders})"
        params.extend(source_ids)
    query += " ORDER BY s.id, m.id"

    with get_db() as conn:
        sources = conn.execute(query, params).fetchall()

    if not sources:
        return

    updated = False
    async with httpx.AsyncClient(timeout=30.0) as client:
        for src in sources:
            timezone = src["timezone"] or "UTC"
            try:
                tz = ZoneInfo(timezone)
            except Exception:
                tz = ZoneInfo("UTC")

            now_local = datetime.now(tz)
            now_str = now_local.strftime("%Y-%m-%d %H:%M:%S")
            since = (now_local - timedelta(days=BACKFILL_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
            label = f"источника {src['source_id']}"

            with get_db() as conn:
                existing = {
                    r["recorded_at"]
                    for r in conn.execute(
                        "SELECT recorded_at FROM measurements WHERE metric_id = ? AND recorded_at >= ?",
                        (src["metric_id"], since),
                    ).fetchall()
                }

            # Свежие данные (до 92 дней) берём из forecast API
            forecast_days = min(BACKFILL_DAYS, FORECAST_PAST_DAYS)
            forecast_url = (
                "https://api.open-meteo.com/v1/forecast"
                f"?latitude={src['latitude']}&longitude={src['longitude']}"
                f"&hourly=temperature_2m&past_days={forecast_days}&forecast_days=1"
                f"&timezone={quote(timezone)}"
            )
            data = await fetch_json(client, forecast_url, label)
            if data:
                rows = parse_hourly_rows(data, src["metric_id"], now_str, existing)
                save_rows(rows)
                existing.update(r[2] for r in rows)
                updated = True

            # Более старую историю (до года) — из archive API
            if BACKFILL_DAYS > FORECAST_PAST_DAYS:
                archive_start = (now_local - timedelta(days=BACKFILL_DAYS)).date()
                archive_end = (now_local - timedelta(days=FORECAST_PAST_DAYS + 1)).date()
                if archive_start <= archive_end:
                    archive_url = (
                        "https://archive-api.open-meteo.com/v1/archive"
                        f"?latitude={src['latitude']}&longitude={src['longitude']}"
                        f"&start_date={archive_start.isoformat()}&end_date={archive_end.isoformat()}"
                        f"&hourly=temperature_2m&timezone={quote(timezone)}"
                    )
                    data = await fetch_json(client, archive_url, label)
                    if data:
                        rows = parse_hourly_rows(data, src["metric_id"], now_str, existing)
                        save_rows(rows)
                        updated = True

    if updated:
        set_last_update_utc()


async def collector_worker():
    while True:
        await asyncio.sleep(3600)  # Обновление раз в час
        try:
            await backfill_history()
        except Exception as e:
            logging.error(f"Ошибка обновления исторических данных: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    init_bot_db_schema()
    await backfill_history()
    task = asyncio.create_task(collector_worker())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


class ThresholdUpdate(BaseModel):
    min_val: Optional[float] = None
    max_val: Optional[float] = None


class DefaultCityUpdate(BaseModel):
    label: str
    latitude: float
    longitude: float
    timezone: str = "UTC"


class DefaultLimitsUpdate(BaseModel):
    min_limit: float
    max_limit: float
    check_interval: Optional[int] = None


def require_auth_user(request: Request) -> int:
    user_id = session_user_id(request)
    if user_id is None:
        raise HTTPException(status_code=401, detail="Требуется вход через Telegram")
    return user_id


def save_bot_user_city(
    user_id: int, label: str, latitude: float, longitude: float, timezone_name: str
) -> None:
    with get_db() as web_conn:
        web_row = web_conn.execute(
            "SELECT username FROM web_users WHERE telegram_id = ?", (user_id,)
        ).fetchone()
    username = web_row["username"] if web_row else ""
    now = utc_now_str()
    with open_db(BOT_DB_PATH) as conn:
        cur = conn.execute(
            """
            UPDATE bot_users
            SET city = ?, latitude = ?, longitude = ?, timezone = ?,
                last_temp = NULL, last_checked = NULL, alerted = 0, updated_at = ?
            WHERE user_id = ?
            """,
            (label, latitude, longitude, timezone_name, now, user_id),
        )
        if cur.rowcount == 0:
            conn.execute(
                """
                INSERT INTO bot_users
                    (user_id, username, chat_id, city, latitude, longitude, timezone, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (user_id, username, user_id, label, latitude, longitude, timezone_name, now),
            )


def save_bot_user_limits(
    user_id: int,
    min_limit: float,
    max_limit: float,
    check_interval: Optional[int] = None,
) -> None:
    with get_db() as web_conn:
        web_row = web_conn.execute(
            "SELECT username FROM web_users WHERE telegram_id = ?", (user_id,)
        ).fetchone()
    username = web_row["username"] if web_row else ""
    now = utc_now_str()
    with open_db(BOT_DB_PATH) as conn:
        cur = conn.execute(
            """
            UPDATE bot_users
            SET min_limit = ?, max_limit = ?,
                check_interval = COALESCE(?, check_interval),
                last_temp = NULL, last_checked = NULL, alerted = 0, updated_at = ?
            WHERE user_id = ?
            """,
            (min_limit, max_limit, check_interval, now, user_id),
        )
        if cur.rowcount == 0:
            conn.execute(
                """
                INSERT INTO bot_users
                    (user_id, username, chat_id, min_limit, max_limit,
                     check_interval, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    user_id,
                    username,
                    user_id,
                    min_limit,
                    max_limit,
                    check_interval if check_interval is not None else DEFAULT_CHECK_INTERVAL,
                    now,
                ),
            )


@app.get("/", response_class=HTMLResponse)
async def serve_dashboard():
    index_path = BASE_DIR / "index.html"
    return HTMLResponse(index_path.read_text(encoding="utf-8"))


@app.get("/style.css")
async def serve_css():
    return FileResponse(
        BASE_DIR / "style.css",
        media_type="text/css",
        headers={"Cache-Control": "no-cache"},
    )


@app.post("/api/auth/start")
def auth_start():
    token = secrets.token_urlsafe(24)
    now = datetime.now(timezone.utc)
    now_str = now.strftime("%Y-%m-%d %H:%M:%S")
    expires_str = (now + timedelta(seconds=LOGIN_TOKEN_TTL)).strftime("%Y-%m-%d %H:%M:%S")
    with open_db(BOT_DB_PATH) as conn:
        conn.execute("DELETE FROM web_login_tokens WHERE expires_at < ?", (now_str,))
        conn.execute(
            "INSERT INTO web_login_tokens (token, created_at, expires_at) VALUES (?, ?, ?)",
            (token, now_str, expires_str),
        )
    return {
        "token": token,
        "url": f"https://t.me/{TELEGRAM_BOT_USERNAME}?start=login_{token}",
        "expires_in": LOGIN_TOKEN_TTL,
    }


@app.get("/api/auth/status")
def auth_status(token: str, response: Response):
    now_str = utc_now_str()
    with open_db(BOT_DB_PATH) as conn:
        row = conn.execute(
            "SELECT * FROM web_login_tokens WHERE token = ?", (token,)
        ).fetchone()
        if not row:
            return {"status": "invalid"}
        if row["expires_at"] < now_str:
            conn.execute("DELETE FROM web_login_tokens WHERE token = ?", (token,))
            return {"status": "expired"}
        if not row["confirmed_at"]:
            return {"status": "pending"}
        telegram_id = int(row["telegram_id"])
        username = row["username"] or ""
        first_name = row["first_name"] or ""
        conn.execute("DELETE FROM web_login_tokens WHERE token = ?", (token,))

    now_iso = utc_now_str()
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO web_users (telegram_id, username, first_name, created_at, last_login)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(telegram_id) DO UPDATE SET
                username = excluded.username,
                first_name = excluded.first_name,
                last_login = excluded.last_login
            """,
            (telegram_id, username, first_name, now_iso, now_iso),
        )

    set_session_cookie(response, telegram_id)
    profile = get_bot_user_settings(telegram_id)
    return {
        "status": "ok",
        "user": {
            "telegram_id": telegram_id,
            "username": username,
            "first_name": first_name,
        },
        **profile,
    }


@app.get("/api/auth/me")
def auth_me(request: Request):
    user_id = session_user_id(request)
    if user_id is None:
        return {"authenticated": False}
    with get_db() as conn:
        row = conn.execute(
            "SELECT telegram_id, username, first_name FROM web_users WHERE telegram_id = ?",
            (user_id,),
        ).fetchone()
    if not row:
        return {"authenticated": False}
    profile = get_bot_user_settings(user_id)
    return {
        "authenticated": True,
        "user": dict(row),
        **profile,
    }


@app.post("/api/auth/logout")
def auth_logout(response: Response):
    response.delete_cookie(SESSION_COOKIE, path="/")
    return {"status": "ok"}


@app.post("/api/auth/default-city")
def auth_default_city(payload: DefaultCityUpdate, request: Request):
    user_id = require_auth_user(request)
    label = (payload.label or "").strip()
    if not label:
        raise HTTPException(status_code=400, detail="Не указан город")
    if not (
        math.isfinite(payload.latitude)
        and math.isfinite(payload.longitude)
        and -90.0 <= payload.latitude <= 90.0
        and -180.0 <= payload.longitude <= 180.0
    ):
        raise HTTPException(status_code=400, detail="Некорректные координаты города")
    timezone_name = (payload.timezone or "UTC").strip() or "UTC"
    save_bot_user_city(
        user_id, label, float(payload.latitude), float(payload.longitude), timezone_name
    )
    profile = get_bot_user_settings(user_id)
    return {"status": "ok", **profile}


@app.post("/api/auth/limits")
def auth_limits(payload: DefaultLimitsUpdate, request: Request):
    user_id = require_auth_user(request)
    low = float(payload.min_limit)
    high = float(payload.max_limit)
    if not (math.isfinite(low) and math.isfinite(high)):
        raise HTTPException(status_code=400, detail="Лимиты должны быть числами")
    if low >= high:
        raise HTTPException(
            status_code=400, detail="Минимум должен быть меньше максимума"
        )
    check_interval = payload.check_interval
    if check_interval is not None and not (
        MIN_CHECK_INTERVAL <= check_interval <= MAX_CHECK_INTERVAL
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                f"Интервал проверки должен быть от {MIN_CHECK_INTERVAL} "
                f"до {MAX_CHECK_INTERVAL} секунд"
            ),
        )
    save_bot_user_limits(user_id, low, high, check_interval)
    profile = get_bot_user_settings(user_id)
    return {"status": "ok", **profile}


_avatar_cache: dict[int, tuple[Optional[bytes], str, float]] = {}
AVATAR_TTL = 600
AVATAR_NEGATIVE_TTL = 60


async def fetch_telegram_avatar(user_id: int) -> tuple[Optional[bytes], str]:
    cached = _avatar_cache.get(user_id)
    if cached:
        ttl = AVATAR_TTL if cached[0] else AVATAR_NEGATIVE_TTL
        if time.monotonic() - cached[2] < ttl:
            return cached[0], cached[1]
    if not TG_BOT_TOKEN:
        return None, ""
    api_base = f"https://api.telegram.org/bot{TG_BOT_TOKEN}"
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{api_base}/getUserProfilePhotos",
                params={"user_id": user_id, "limit": 1},
            )
            resp.raise_for_status()
            payload = resp.json()
            if not payload.get("ok"):
                raise ValueError("Telegram API returned ok=false")
            photos = (payload.get("result") or {}).get("photos") or []
            if not photos:
                _avatar_cache[user_id] = (None, "", time.monotonic())
                return None, ""
            sizes = photos[0] or []
            if not sizes:
                _avatar_cache[user_id] = (None, "", time.monotonic())
                return None, ""
            photo = max(
                sizes,
                key=lambda s: (
                    (s.get("width") or 0) * (s.get("height") or 0),
                    s.get("file_size") or 0,
                ),
            )
            file_id = photo.get("file_id")
            if not file_id:
                _avatar_cache[user_id] = (None, "", time.monotonic())
                return None, ""
            file_resp = await client.get(
                f"{api_base}/getFile", params={"file_id": file_id}
            )
            file_resp.raise_for_status()
            file_payload = file_resp.json()
            file_path = ((file_payload.get("result") or {}).get("file_path") or "").lstrip("/")
            if not file_path:
                _avatar_cache[user_id] = (None, "", time.monotonic())
                return None, ""
            img_resp = await client.get(
                f"https://api.telegram.org/file/bot{TG_BOT_TOKEN}/{file_path}"
            )
            img_resp.raise_for_status()
            content = img_resp.content
            if not content:
                _avatar_cache[user_id] = (None, "", time.monotonic())
                return None, ""
            content_type = (
                img_resp.headers.get("content-type", "image/jpeg").split(";")[0].strip()
                or "image/jpeg"
            )
            _avatar_cache[user_id] = (content, content_type, time.monotonic())
            return content, content_type
    except Exception as exc:
        logging.error("Ошибка получения аватара Telegram: %s", type(exc).__name__)
        _avatar_cache[user_id] = (None, "", time.monotonic())
        return None, ""


@app.get("/api/auth/avatar")
async def auth_avatar(request: Request):
    user_id = require_auth_user(request)
    content, content_type = await fetch_telegram_avatar(user_id)
    if not content:
        raise HTTPException(status_code=404, detail="Аватар не найден")
    return Response(
        content=content,
        media_type=content_type,
        headers={"Cache-Control": "private, max-age=600"},
    )


def source_to_dict(row) -> dict:
    result = dict(row)
    result["label"] = build_label(result.get("name"), result.get("admin1"), result.get("country"))
    return result


@app.get("/api/sources")
def get_sources():
    with get_db() as conn:
        rows = conn.execute("""
            SELECT s.id, s.name, s.admin1, s.country, m.id AS metric_id
            FROM sources s
            JOIN metrics m ON m.source_id = s.id
            ORDER BY s.id, m.id
        """).fetchall()
    return [source_to_dict(r) for r in rows]


GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
NOMINATIM_REVERSE_URL = "https://nominatim.openstreetmap.org/reverse"
NOMINATIM_HEADERS = {"User-Agent": "weather-monitoring-dashboard/1.0 (educational project)"}
_region_cache: dict[tuple[float, float], tuple[str, str]] = {}


async def fetch_region(client: httpx.AsyncClient, lat: float, lon: float) -> tuple[str, str]:
    key = (round(lat, 3), round(lon, 3))
    if key in _region_cache:
        return _region_cache[key]
    try:
        resp = await client.get(
            NOMINATIM_REVERSE_URL,
            params={
                "lat": lat,
                "lon": lon,
                "format": "jsonv2",
                "accept-language": "ru",
                "zoom": 10,
                "addressdetails": 1,
            },
            headers=NOMINATIM_HEADERS,
        )
        resp.raise_for_status()
        address = resp.json().get("address") or {}
        region = (
            address.get("state")
            or address.get("region")
            or address.get("county")
            or ""
        ).strip()
        country = (address.get("country") or "").strip()
        if region or country:
            result = (region, country)
            _region_cache[key] = result
            return result
    except Exception as e:
        logging.error(f"Ошибка уточнения региона ({lat}, {lon}): {e}")
    return "", ""


class CityCreate(BaseModel):
    name: str
    latitude: float
    longitude: float
    timezone: str = "UTC"
    admin1: Optional[str] = None
    country: Optional[str] = None


@app.get("/api/cities/search")
async def search_cities(q: str = "", limit: int = 8):
    query = q.strip()
    if len(query) < 2:
        return []

    count = max(1, min(limit, 20))
    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            resp = await client.get(
                GEOCODING_URL,
                params={"name": query, "count": count, "language": "ru", "format": "json"},
            )
            resp.raise_for_status()
            payload = resp.json()
        except Exception as e:
            logging.error(f"Ошибка поиска городов: {e}")
            raise HTTPException(status_code=502, detail="Сервис поиска городов недоступен")

        results = []
        with get_db() as conn:
            for item in payload.get("results") or []:
                name = item.get("name")
                lat = item.get("latitude")
                lon = item.get("longitude")
                if not name or lat is None or lon is None:
                    continue
                lat = float(lat)
                lon = float(lon)
                match = conn.execute(
                    "SELECT id FROM sources "
                    "WHERE latitude IS NOT NULL AND longitude IS NOT NULL "
                    "AND ABS(latitude - ?) < 0.02 AND ABS(longitude - ?) < 0.02 "
                    "ORDER BY id LIMIT 1",
                    (lat, lon),
                ).fetchone()
                results.append({
                    "name": name,
                    "admin1": normalize_region(item.get("admin1") or ""),
                    "country": item.get("country") or "",
                    "country_code": item.get("country_code") or "",
                    "label": "",
                    "latitude": lat,
                    "longitude": lon,
                    "timezone": item.get("timezone") or "UTC",
                    "existing_source_id": match["id"] if match else None,
                })

        for result in results:
            name = result["name"]
            admin1 = result["admin1"]
            country = result["country"]
            # В Open-Meteo у некоторых городов регион совпадает с названием,
            # сокращён или отсутствует — уточняем его через обратный геокодинг.
            if needs_region_clarification(name, admin1, country, result["country_code"]):
                region, geo_country = await fetch_region(
                    client, result["latitude"], result["longitude"]
                )
                region = normalize_region(region)
                if region and region.casefold() != name.casefold():
                    admin1 = region
                if geo_country:
                    country = geo_country
                result["admin1"] = admin1
                result["country"] = country
            result["label"] = build_label(name, admin1, country)
            result.pop("country_code", None)
    return results


@app.post("/api/sources")
async def add_source(payload: CityCreate):
    name = payload.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Не указано название города")
    timezone = (payload.timezone or "UTC").strip() or "UTC"

    created = False
    with get_db() as conn:
        row = conn.execute(
            "SELECT id, name FROM sources "
            "WHERE latitude IS NOT NULL AND longitude IS NOT NULL "
            "AND ABS(latitude - ?) < 0.02 AND ABS(longitude - ?) < 0.02 "
            "ORDER BY id LIMIT 1",
            (payload.latitude, payload.longitude),
        ).fetchone()
        if row:
            source_id = row["id"]
            name = row["name"]
            if payload.admin1 or payload.country:
                conn.execute(
                    "UPDATE sources SET "
                    "admin1 = COALESCE(NULLIF(?, ''), admin1), "
                    "country = COALESCE(NULLIF(?, ''), country) "
                    "WHERE id = ?",
                    (payload.admin1, payload.country, source_id),
                )
        else:
            url = build_source_url(payload.latitude, payload.longitude, timezone)
            cur = conn.execute(
                "INSERT INTO sources (name, url, latitude, longitude, timezone, admin1, country) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (name, url, payload.latitude, payload.longitude, timezone, payload.admin1, payload.country),
            )
            source_id = cur.lastrowid
            cur = conn.execute(
                "INSERT INTO metrics (source_id, name, unit) VALUES (?, 'temperature', '°C')",
                (source_id,),
            )
            metric_id = cur.lastrowid
            conn.execute(
                "INSERT OR IGNORE INTO thresholds (metric_id, min_val, max_val) VALUES (?, ?, ?)",
                (metric_id, -30.0, 25.0),
            )
            created = True

    if created:
        try:
            await backfill_history(source_ids=[source_id])
        except Exception as e:
            logging.error(f"Ошибка загрузки данных для источника {source_id}: {e}")

    with get_db() as conn:
        source = conn.execute(
            "SELECT s.id, s.name, s.admin1, s.country, m.id AS metric_id "
            "FROM sources s JOIN metrics m ON m.source_id = s.id "
            "WHERE s.id = ? ORDER BY m.id LIMIT 1",
            (source_id,),
        ).fetchone()
    return source_to_dict(source) if source else {"id": source_id, "name": name, "label": name}


@app.post("/api/sources/{source_id}/select")
def select_source(source_id: int):
    with get_db() as conn:
        source = conn.execute("SELECT id FROM sources WHERE id = ?", (source_id,)).fetchone()
        if not source:
            raise HTTPException(status_code=404, detail="Город не найден")

    with get_db() as conn:
        row = conn.execute(
            "SELECT s.id, s.name, s.admin1, s.country, m.id AS metric_id "
            "FROM sources s JOIN metrics m ON m.source_id = s.id "
            "WHERE s.id = ? ORDER BY m.id LIMIT 1",
            (source_id,),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Метрика города не найдена")
    return source_to_dict(row)


def compute_trend(rows: list) -> str:
    """Тренд по пиковым значениям за относительно свежие интервалы.

    Шаг интервалов зависит от длительности выбранного периода:
    до 2 суток — час, до месяца — день, до полугода — две недели, далее — месяц.
    Анализируются только последние 6 пиковых значений.
    """
    if not rows:
        return "нет данных"

    times = [datetime.fromisoformat(r["recorded_at"]) for r in rows]
    span_hours = (times[-1] - times[0]).total_seconds() / 3600

    if span_hours <= 48:
        keys = [t.strftime("%Y-%m-%d %H") for t in times]
    elif span_hours <= 31 * 24:
        keys = [t.date().isoformat() for t in times]
    elif span_hours <= 200 * 24:
        keys = [t.date().toordinal() // 14 for t in times]
    else:
        keys = [t.year * 12 + t.month for t in times]

    peaks = {}
    for key, row in zip(keys, rows):
        value = row["value"]
        if key not in peaks or value > peaks[key]:
            peaks[key] = value

    recent = list(peaks.values())[-6:]
    if len(recent) < 2:
        return "стабильно"

    n = len(recent)
    mean_x = (n - 1) / 2
    mean_y = sum(recent) / n
    denom = sum((x - mean_x) ** 2 for x in range(n))
    slope = (
        sum((x - mean_x) * (y - mean_y) for x, y in enumerate(recent)) / denom
        if denom
        else 0.0
    )
    total_change = slope * (n - 1)
    threshold = max(0.5, abs(mean_y) * 0.03)

    if total_change > threshold:
        return "рост"
    if total_change < -threshold:
        return "падение"
    return "стабильно"


def normalize_date(value: Optional[str], end_of_day: bool = False) -> Optional[str]:
    if not value:
        return None
    value = value.strip()
    if len(value) == 10:  # формат YYYY-MM-DD из input[type=date]
        return value + (" 23:59:59" if end_of_day else " 00:00:00")
    return value


@app.get("/api/measurements")
async def get_measurements(
    source_id: Optional[int] = None,
    metric_id: Optional[int] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    date_from = normalize_date(date_from)
    date_to = normalize_date(date_to, end_of_day=True)

    if not date_from and not date_to:
        date_from = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")

    base_query = """
        SELECT ms.id, ms.value, ms.recorded_at, m.name as metric, m.unit, s.name as source,
               ROW_NUMBER() OVER (
                   PARTITION BY ms.metric_id, strftime('%Y-%m-%d %H', ms.recorded_at)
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
        LIMIT 10000
    """

    with get_db() as conn:
        source_row = None
        if source_id:
            source_row = conn.execute(
                "SELECT latitude, longitude, timezone FROM sources WHERE id = ?",
                (source_id,),
            ).fetchone()
        rows = [dict(r) for r in conn.execute(query, params).fetchall()]
        rows.reverse()

        # Расчёт данных и определение общего тренда
        if not rows:
            stats = {"avg": None, "min": None, "max": None, "trend": "нет данных"}
        else:
            vals = [r["value"] for r in rows]
            stats = {
                "avg": round(sum(vals) / len(vals), 2),
                "min": min(vals),
                "max": max(vals),
                "trend": compute_trend(rows),
            }

        threshold_metric_id = metric_id
        if not threshold_metric_id:
            if source_id:
                metric_row = conn.execute(
                    "SELECT id FROM metrics WHERE source_id = ? ORDER BY id LIMIT 1",
                    (source_id,),
                ).fetchone()
            else:
                metric_row = conn.execute("SELECT id FROM metrics ORDER BY id LIMIT 1").fetchone()
            threshold_metric_id = metric_row["id"] if metric_row else None

        threshold = None
        if threshold_metric_id:
            threshold = conn.execute(
                "SELECT min_val, max_val FROM thresholds WHERE metric_id = ?",
                (threshold_metric_id,),
            ).fetchone()

    current = None
    if (
        source_row
        and source_row["latitude"] is not None
        and source_row["longitude"] is not None
    ):
        current = await fetch_current_weather(
            source_row["latitude"],
            source_row["longitude"],
            source_row["timezone"] or "UTC",
        )

    last_update = get_last_update_utc()
    updated_at_utc = last_update.split(" ")[-1] if last_update else None

    return {
        "data": rows,
        "stats": stats,
        "current": current or {
            "temperature": None,
            "weather_code": None,
            "condition": "",
            "time": None,
        },
        "threshold": dict(threshold) if threshold else {},
        "updated_at_utc": updated_at_utc,
    }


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