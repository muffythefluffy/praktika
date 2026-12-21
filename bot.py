import asyncio
import logging
import math
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import httpx
from dotenv import load_dotenv
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

BOT_DB_PATH = os.getenv("BOT_DB_PATH", "").strip() or str(BASE_DIR / "data" / "bot.db")
CHECK_INTERVAL = max(1, int(os.getenv("CHECK_INTERVAL", "60")))

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
NOMINATIM_REVERSE_URL = "https://nominatim.openstreetmap.org/reverse"
NOMINATIM_HEADERS = {"User-Agent": "weather-monitoring-bot/1.0 (educational project)"}
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
_region_cache: dict[tuple[float, float], tuple[str, str]] = {}

logging.basicConfig(format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO)
logger = logging.getLogger(__name__)


@contextmanager
def bot_db():
    conn = sqlite3.connect(BOT_DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_bot_db() -> None:
    Path(BOT_DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    with bot_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS bot_users (
                user_id INTEGER PRIMARY KEY,
                username TEXT NOT NULL DEFAULT '',
                chat_id INTEGER NOT NULL,
                city TEXT,
                latitude REAL,
                longitude REAL,
                timezone TEXT,
                min_limit REAL,
                max_limit REAL,
                last_temp REAL,
                last_checked TEXT,
                alerted INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS web_login_tokens (
                token TEXT PRIMARY KEY,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                confirmed_at TEXT,
                telegram_id INTEGER,
                username TEXT,
                first_name TEXT
            )
        """)


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def upsert_user(user_id: int, username: str, chat_id: int) -> None:
    with bot_db() as conn:
        conn.execute(
            """
            INSERT INTO bot_users (user_id, username, chat_id, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                username = excluded.username,
                chat_id = excluded.chat_id,
                updated_at = excluded.updated_at
            """,
            (user_id, username or "", chat_id, utc_now()),
        )


def get_user(user_id: int) -> Optional[dict]:
    with bot_db() as conn:
        row = conn.execute(
            "SELECT * FROM bot_users WHERE user_id = ?", (user_id,)
        ).fetchone()
    return dict(row) if row else None


def confirm_web_login(
    token: str, user_id: int, username: str, first_name: str
) -> bool:
    now = utc_now()
    with bot_db() as conn:
        cur = conn.execute(
            """
            UPDATE web_login_tokens
            SET confirmed_at = ?, telegram_id = ?, username = ?, first_name = ?
            WHERE token = ? AND confirmed_at IS NULL AND expires_at >= ?
            """,
            (now, user_id, username, first_name, token, now),
        )
        return cur.rowcount > 0


def save_user_city(user_id: int, city: dict) -> None:
    with bot_db() as conn:
        conn.execute(
            """
            UPDATE bot_users
            SET city = ?, latitude = ?, longitude = ?, timezone = ?,
                last_temp = NULL, last_checked = NULL, alerted = 0, updated_at = ?
            WHERE user_id = ?
            """,
            (
                city["label"],
                city["latitude"],
                city["longitude"],
                city["timezone"],
                utc_now(),
                user_id,
            ),
        )


def save_user_limits(user_id: int, min_limit: float, max_limit: float) -> None:
    with bot_db() as conn:
        conn.execute(
            """
            UPDATE bot_users
            SET min_limit = ?, max_limit = ?,
                last_temp = NULL, last_checked = NULL, alerted = 0, updated_at = ?
            WHERE user_id = ?
            """,
            (min_limit, max_limit, utc_now(), user_id),
        )


def get_monitored_users() -> list[dict]:
    with bot_db() as conn:
        rows = conn.execute(
            """
            SELECT * FROM bot_users
            WHERE latitude IS NOT NULL AND longitude IS NOT NULL
              AND (min_limit IS NOT NULL OR max_limit IS NOT NULL)
            ORDER BY user_id
            """
        ).fetchall()
    return [dict(row) for row in rows]


def save_weather_check(user_id: int, temp: float, checked_at: str, alerted: bool) -> None:
    with bot_db() as conn:
        conn.execute(
            """
            UPDATE bot_users
            SET last_temp = ?, last_checked = ?, alerted = ?
            WHERE user_id = ?
            """,
            (temp, checked_at, 1 if alerted else 0, user_id),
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
        logger.error("Ошибка уточнения региона (%s, %s): %s", lat, lon, e)
    return "", ""


async def search_cities(query: str, limit: int = 6) -> list[dict]:
    text = query.strip()
    if len(text) < 2:
        return []

    count = max(1, min(limit, 20))
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(
            GEOCODING_URL,
            params={"name": text, "count": count, "language": "ru", "format": "json"},
        )
        resp.raise_for_status()
        payload = resp.json()

        results = []
        for item in payload.get("results") or []:
            name = item.get("name")
            lat = item.get("latitude")
            lon = item.get("longitude")
            if not name or lat is None or lon is None:
                continue
            results.append({
                "name": name,
                "label": "",
                "admin1": normalize_region(item.get("admin1") or ""),
                "country": item.get("country") or "",
                "country_code": item.get("country_code") or "",
                "latitude": float(lat),
                "longitude": float(lon),
                "timezone": item.get("timezone") or "UTC",
            })

        for result in results:
            name = result["name"]
            admin1 = result["admin1"]
            country = result["country"]
            if needs_region_clarification(name, admin1, country, result["country_code"]):
                region, geo_country = await fetch_region(
                    client, result["latitude"], result["longitude"]
                )
                region = normalize_region(region)
                if region and region.casefold() != name.casefold():
                    admin1 = region
                if geo_country:
                    country = geo_country
            result["label"] = build_label(name, admin1, country)
            result.pop("admin1", None)
            result.pop("country", None)
            result.pop("country_code", None)

    return results


async def fetch_temperature(
    client: httpx.AsyncClient, latitude: float, longitude: float, timezone_name: str
) -> Optional[float]:
    try:
        resp = await client.get(
            WEATHER_URL,
            params={
                "latitude": latitude,
                "longitude": longitude,
                "current": "temperature_2m",
                "timezone": timezone_name or "UTC",
            },
        )
        resp.raise_for_status()
        data = resp.json()
        value = (data.get("current") or {}).get("temperature_2m")
        return float(value) if value is not None else None
    except Exception as e:
        logger.error("Ошибка получения температуры (%s, %s): %s", latitude, longitude, e)
        return None


def format_limits(min_limit: Optional[float], max_limit: Optional[float]) -> str:
    if min_limit is None and max_limit is None:
        return "не заданы"
    if min_limit is None:
        return f"до {max_limit:g}°C"
    if max_limit is None:
        return f"от {min_limit:g}°C"
    return f"{min_limit:g}…{max_limit:g}°C"


def format_status(user: dict) -> str:
    return (
        f"Город: {user.get('city') or 'не задан'}\n"
        f"Лимиты: {format_limits(user.get('min_limit'), user.get('max_limit'))}"
    )


def limits_reason(temp: float, min_limit: Optional[float], max_limit: Optional[float]) -> str:
    if min_limit is not None and temp < min_limit:
        return f"ниже лимита {min_limit:g}°C"
    if max_limit is not None and temp > max_limit:
        return f"выше лимита {max_limit:g}°C"
    return ""


async def apply_weather_check(bot, user: dict, temp: float) -> None:
    reason = limits_reason(temp, user.get("min_limit"), user.get("max_limit"))
    out = bool(reason)
    should_alert = out and not bool(user.get("alerted"))
    save_weather_check(user["user_id"], temp, utc_now(), out)
    if should_alert:
        try:
            await bot.send_message(
                chat_id=user["chat_id"],
                text=f"⚠️ {user['city']}: {temp:.1f}°C — {reason}",
            )
        except Exception:
            logger.exception("Не удалось отправить уведомление пользователю %s", user["user_id"])


async def check_user_now(bot, user_id: int) -> None:
    user = get_user(user_id)
    if not user or user.get("latitude") is None or user.get("longitude") is None:
        return
    if user.get("min_limit") is None and user.get("max_limit") is None:
        return
    async with httpx.AsyncClient(timeout=10.0) as client:
        temp = await fetch_temperature(
            client,
            user["latitude"],
            user["longitude"],
            user.get("timezone") or "UTC",
        )
    if temp is not None:
        await apply_weather_check(bot, user, temp)


async def watch_users(app) -> None:
    while True:
        try:
            users = get_monitored_users()
            if users:
                cache: dict[tuple, Optional[float]] = {}
                async with httpx.AsyncClient(timeout=10.0) as client:
                    for user in users:
                        key = (
                            round(user["latitude"], 3),
                            round(user["longitude"], 3),
                            user.get("timezone") or "UTC",
                        )
                        if key not in cache:
                            cache[key] = await fetch_temperature(
                                client,
                                user["latitude"],
                                user["longitude"],
                                user.get("timezone") or "UTC",
                            )
                        temp = cache[key]
                        if temp is not None:
                            await apply_weather_check(app.bot, user, temp)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Ошибка проверки лимитов")
        await asyncio.sleep(CHECK_INTERVAL)


def main_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Задать город", callback_data="action:location"),
            InlineKeyboardButton("Задать лимиты", callback_data="action:limit"),
        ]
    ])


def user_identity(update: Update) -> Optional[tuple[int, str, int]]:
    tg_user = update.effective_user
    chat = update.effective_chat
    if not tg_user or not chat:
        return None
    username = tg_user.username or tg_user.full_name or str(tg_user.id)
    return tg_user.id, username, chat.id


def ensure_user(update: Update) -> Optional[tuple[int, str, int]]:
    identity = user_identity(update)
    if identity:
        upsert_user(*identity)
    return identity


def reset_flow(context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data.pop("state", None)
    context.user_data.pop("city_results", None)


def start_location_flow(context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data["state"] = "waiting_city"
    context.user_data.pop("city_results", None)


def start_limit_flow(context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data["state"] = "waiting_limits"


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    identity = ensure_user(update)
    if not identity or not update.message:
        return
    reset_flow(context)
    prefix = ""
    if context.args and context.args[0].startswith("login_"):
        token = context.args[0][len("login_"):]
        first_name = getattr(update.effective_user, "first_name", "") or ""
        if confirm_web_login(token, identity[0], identity[1], first_name):
            prefix = "Вход на сайт подтверждён.\n\n"
        else:
            prefix = "Ссылка для входа устарела.\n\n"
    user = get_user(identity[0])
    await update.message.reply_text(
        prefix + format_status(user) + "\n\nВыберите действие:",
        reply_markup=main_menu(),
    )


async def cmd_setlocation(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not ensure_user(update) or not update.message:
        return
    start_location_flow(context)
    await update.message.reply_text("Введите название города:")


async def cmd_setlimit(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not ensure_user(update) or not update.message:
        return
    start_limit_flow(context)
    await update.message.reply_text(
        "Введите минимум и максимум через пробел, например: -20 25"
    )


async def process_city_query(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text = (update.message.text or "").strip()
    if len(text) < 2:
        await update.message.reply_text("Введите минимум 2 символа:")
        return
    try:
        results = await search_cities(text)
    except Exception:
        logger.exception("Ошибка поиска города")
        await update.message.reply_text("Не удалось найти город. Попробуйте ещё раз:")
        return
    if not results:
        await update.message.reply_text("Город не найден. Введите другое название:")
        return

    context.user_data["city_results"] = results
    keyboard = [
        [InlineKeyboardButton(city["label"], callback_data=f"city:{index}")]
        for index, city in enumerate(results)
    ]
    await update.message.reply_text(
        "Уточните город:",
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


def parse_limits(text: str) -> Optional[tuple[float, float]]:
    parts = text.replace(",", " ").replace(";", " ").split()
    if len(parts) != 2:
        return None
    try:
        low = float(parts[0])
        high = float(parts[1])
    except ValueError:
        return None
    if not (math.isfinite(low) and math.isfinite(high)) or low >= high:
        return None
    return low, high


async def process_limits_input(
    update: Update, context: ContextTypes.DEFAULT_TYPE, user_id: int
) -> None:
    parsed = parse_limits(update.message.text or "")
    if not parsed:
        await update.message.reply_text(
            "Нужны два числа через пробел, минимум меньше максимума. Например: -20 25"
        )
        return

    low, high = parsed
    save_user_limits(user_id, low, high)
    context.user_data.pop("state", None)
    user = get_user(user_id)
    if not user or user.get("latitude") is None:
        await update.message.reply_text(
            f"Лимиты сохранены: {low:g}…{high:g}°C. Город не задан."
        )
        return

    await update.message.reply_text(f"Лимиты сохранены: {low:g}…{high:g}°C.")
    await check_user_now(context.bot, user_id)


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    identity = ensure_user(update)
    if not identity or not update.message or not update.message.text:
        return
    state = context.user_data.get("state")
    if state == "waiting_city":
        await process_city_query(update, context)
    elif state == "waiting_limits":
        await process_limits_input(update, context, identity[0])
    else:
        await update.message.reply_text("Используйте /start.")


async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.from_user:
        return
    identity = ensure_user(update)
    if not identity:
        return
    user_id = identity[0]
    data = query.data or ""

    if data == "action:location":
        await query.answer()
        start_location_flow(context)
        await query.message.reply_text("Введите название города:")
        return

    if data == "action:limit":
        await query.answer()
        start_limit_flow(context)
        await query.message.reply_text(
            "Введите минимум и максимум через пробел, например: -20 25"
        )
        return

    if data.startswith("city:"):
        try:
            index = int(data.split(":", 1)[1])
        except ValueError:
            await query.answer()
            return
        results = context.user_data.get("city_results") or []
        if index < 0 or index >= len(results):
            await query.answer("Список устарел, отправьте /setlocation", show_alert=True)
            return
        city = results[index]
        save_user_city(user_id, city)
        reset_flow(context)
        await query.answer("Город сохранён")
        try:
            await query.edit_message_text(f"Город: {city['label']}")
        except Exception:
            logger.exception("Не удалось обновить сообщение выбора города")
        await check_user_now(context.bot, user_id)
        return

    await query.answer()


async def on_startup(app) -> None:
    try:
        await app.bot.set_my_commands([
            BotCommand("start", "Меню"),
            BotCommand("setlocation", "Задать город"),
            BotCommand("setlimit", "Задать лимиты"),
        ])
    except Exception:
        logger.exception("Не удалось установить список команд")
    app.bot_data["task"] = asyncio.create_task(watch_users(app))


async def on_shutdown(app) -> None:
    task = app.bot_data.get("task")
    if task:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


def main() -> None:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Не задан TELEGRAM_BOT_TOKEN в .env")

    init_bot_db()
    app = (
        ApplicationBuilder()
        .token(token)
        .post_init(on_startup)
        .post_shutdown(on_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("setlocation", cmd_setlocation))
    app.add_handler(CommandHandler("setlimit", cmd_setlimit))
    app.add_handler(CallbackQueryHandler(handle_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))

    logger.info("Бот запущен")
    app.run_polling()


if __name__ == "__main__":
    main()
