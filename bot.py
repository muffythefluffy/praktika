import asyncio
import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional

import httpx
from dotenv import load_dotenv
from telegram import BotCommand, Update
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from common import (
    BASE_DIR,
    BOT_DB_PATH,
    DEFAULT_CHECK_INTERVAL,
    init_bot_db_schema,
    open_db,
    utc_now_str,
)

load_dotenv(BASE_DIR / ".env")

WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
POLL_TICK_SECONDS = 1

logging.basicConfig(format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO)
logger = logging.getLogger(__name__)


def upsert_user(user_id: int, username: str, chat_id: int) -> None:
    with open_db(BOT_DB_PATH) as conn:
        conn.execute(
            """
            INSERT INTO bot_users (user_id, username, chat_id, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                username = excluded.username,
                chat_id = excluded.chat_id,
                updated_at = excluded.updated_at
            """,
            (user_id, username or "", chat_id, utc_now_str()),
        )


def get_user(user_id: int) -> Optional[dict]:
    with open_db(BOT_DB_PATH) as conn:
        row = conn.execute(
            "SELECT * FROM bot_users WHERE user_id = ?", (user_id,)
        ).fetchone()
    return dict(row) if row else None


def confirm_web_login(
    token: str, user_id: int, username: str, first_name: str
) -> bool:
    now = utc_now_str()
    with open_db(BOT_DB_PATH) as conn:
        cur = conn.execute(
            """
            UPDATE web_login_tokens
            SET confirmed_at = ?, telegram_id = ?, username = ?, first_name = ?
            WHERE token = ? AND confirmed_at IS NULL AND expires_at >= ?
            """,
            (now, user_id, username, first_name, token, now),
        )
        return cur.rowcount > 0


def get_monitored_users() -> list[dict]:
    with open_db(BOT_DB_PATH) as conn:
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
    with open_db(BOT_DB_PATH) as conn:
        conn.execute(
            """
            UPDATE bot_users
            SET last_temp = ?, last_checked = ?, alerted = ?
            WHERE user_id = ?
            """,
            (temp, checked_at, 1 if alerted else 0, user_id),
        )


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
    interval = int(user.get("check_interval") or DEFAULT_CHECK_INTERVAL)
    return (
        f"Город: {user.get('city') or 'не задан'}\n"
        f"Лимиты: {format_limits(user.get('min_limit'), user.get('max_limit'))}\n"
        f"Проверка: каждые {interval} с"
    )


async def current_weather_text(user: dict) -> str:
    if user.get("latitude") is None or user.get("longitude") is None:
        return "Погода: город не задан"
    async with httpx.AsyncClient(timeout=10.0) as client:
        temp = await fetch_temperature(
            client,
            user["latitude"],
            user["longitude"],
            user.get("timezone") or "UTC",
        )
    if temp is None:
        return "Погода: не удалось получить"
    return f"Погода: {temp:.1f}°C"


def limits_reason(temp: float, min_limit: Optional[float], max_limit: Optional[float]) -> str:
    if min_limit is not None and temp < min_limit:
        return f"ниже лимита {min_limit:g}°C"
    if max_limit is not None and temp > max_limit:
        return f"выше лимита {max_limit:g}°C"
    return ""


async def apply_weather_check(bot, user: dict, temp: float) -> None:
    reason = limits_reason(temp, user.get("min_limit"), user.get("max_limit"))
    out = bool(reason)

    if out:
        try:
            await bot.send_message(
                chat_id=user["chat_id"],
                text=f"⚠️ {user.get('city') or 'Город'}: {temp:.1f}°C ({reason})",
            )
        except Exception:
            logger.exception(
                "Не удалось отправить уведомление пользователю %s", user["user_id"]
            )

    save_weather_check(user["user_id"], temp, utc_now_str(), out)


def parse_utc_timestamp(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


async def watch_users(app) -> None:
    last_attempts: dict[int, float] = {}
    last_seen_state: dict[int, str] = {}
    while True:
        try:
            users = get_monitored_users()
            now_utc = datetime.now(timezone.utc)
            mono = time.monotonic()
            due_users = []
            active_ids = set()
            for user in users:
                user_id = user["user_id"]
                active_ids.add(user_id)
                interval = max(
                    1, int(user.get("check_interval") or DEFAULT_CHECK_INTERVAL)
                )

                current_checked = user.get("last_checked")
                state_marker = f"{user.get('updated_at')}|{current_checked}"
                if user_id in last_seen_state and last_seen_state[user_id] != state_marker:
                    # Настройки были изменены через веб (last_checked сброшен в NULL),
                    # поэтому сбрасываем локальный таймер для немедленной проверки.
                    if not current_checked:
                        last_attempts.pop(user_id, None)
                last_seen_state[user_id] = state_marker

                last_attempt = last_attempts.get(user_id)
                if last_attempt is not None and mono - last_attempt < interval:
                    continue

                last_checked = parse_utc_timestamp(current_checked)
                if last_checked is not None:
                    elapsed = (now_utc - last_checked).total_seconds()
                    if 0 <= elapsed < interval:
                        continue
                due_users.append(user)

            for stale_id in list(last_attempts):
                if stale_id not in active_ids:
                    del last_attempts[stale_id]
            for stale_id in list(last_seen_state):
                if stale_id not in active_ids:
                    del last_seen_state[stale_id]

            if due_users:
                cache: dict[tuple, Optional[float]] = {}
                async with httpx.AsyncClient(timeout=10.0) as client:
                    for user in due_users:
                        last_attempts[user["user_id"]] = time.monotonic()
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
        await asyncio.sleep(POLL_TICK_SECONDS)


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


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    identity = ensure_user(update)
    if not identity or not update.message:
        return
    prefix = ""
    if context.args and context.args[0].startswith("login_"):
        token = context.args[0][len("login_"):]
        first_name = getattr(update.effective_user, "first_name", "") or ""
        if confirm_web_login(token, identity[0], identity[1], first_name):
            prefix = "Вход на сайт подтверждён.\n\n"
        else:
            prefix = "Ссылка для входа устарела.\n\n"
    user = get_user(identity[0]) or {}
    weather = await current_weather_text(user)
    await update.message.reply_text(prefix + format_status(user) + "\n" + weather)


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        await update.message.reply_text("Используйте /start.")


async def on_startup(app) -> None:
    try:
        await app.bot.set_my_commands([
            BotCommand("start", "Настройки и погода"),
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

    init_bot_db_schema()
    app = (
        ApplicationBuilder()
        .token(token)
        .post_init(on_startup)
        .post_shutdown(on_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))

    logger.info("Бот запущен")
    app.run_polling()


if __name__ == "__main__":
    main()
