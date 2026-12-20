import asyncio
import logging
import os
import sqlite3
from pathlib import Path

from dotenv import load_dotenv
from telegram import Update
from telegram.ext import ApplicationBuilder, CommandHandler, ContextTypes, MessageHandler, filters

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

DB_PATH = os.getenv("DB_PATH", "").strip() or str(BASE_DIR / "monitoring.db")
CHAT_ID_FILE = BASE_DIR / ".chat_id"

TEMP_MIN = -20.0
TEMP_MAX = 25.0
CHECK_INTERVAL = 15

logging.basicConfig(format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO)
logger = logging.getLogger(__name__)


def load_chat_id() -> str:
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if chat_id:
        return chat_id
    if CHAT_ID_FILE.exists():
        return CHAT_ID_FILE.read_text(encoding="utf-8").strip()
    return ""


TG_CHAT_ID = load_chat_id()


def save_chat_id(chat_id: str) -> None:
    global TG_CHAT_ID
    TG_CHAT_ID = chat_id
    CHAT_ID_FILE.write_text(chat_id, encoding="utf-8")


def get_latest_measurement():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT id, value, recorded_at FROM measurements ORDER BY id DESC LIMIT 1"
        ).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


async def remember_chat(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_chat:
        save_chat_id(str(update.effective_chat.id))


# async def test_alert(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
#     if not update.message:
#         return
#     save_chat_id(str(update.message.chat_id))
#     await update.message.reply_text("Ок")
#     await asyncio.sleep(15)

#     row = get_latest_measurement()
#     if row:
#         value = float(row["value"])
#         if value < TEMP_MIN:
#             reason = f"ниже {TEMP_MIN:.0f}°C"
#         elif value > TEMP_MAX:
#             reason = f"выше {TEMP_MAX:.0f}°C"
#         else:
#             reason = f"тест (порог: ниже {TEMP_MIN:.0f}°C или выше {TEMP_MAX:.0f}°C)"
#         text = (
#             "Плохая погода!\n"
#             f"Значение: {value:.1f}°C\n"
#             f"Причина: {reason}\n"
#             f"Время: {row['recorded_at']}"
#         )
#     else:
#         text = (
#             "Плохая погода!\n"
#             "Значение: нет данных\n"
#             f"Причина: тест (порог: ниже {TEMP_MIN:.0f}°C или выше {TEMP_MAX:.0f}°C)\n"
#             "Время: нет данных"
#         )

#     await context.bot.send_message(chat_id=update.message.chat_id, text=text)


async def watch_temperature(app) -> None:
    last_id = None
    alerted_out = False

    while True:
        try:
            row = get_latest_measurement()
            if row and row["id"] != last_id:
                last_id = row["id"]
                value = float(row["value"])
                out = value < TEMP_MIN or value > TEMP_MAX

                if out and not alerted_out and TG_CHAT_ID:
                    reason = f"ниже {TEMP_MIN:.0f}°C" if value < TEMP_MIN else f"выше {TEMP_MAX:.0f}°C"
                    await app.bot.send_message(
                        chat_id=TG_CHAT_ID,
                        text=(
                            "Плохая погода!\n"
                            f"Значение: {value:.1f}°C\n"
                            f"Причина: {reason}\n"
                            f"Время: {row['recorded_at']}"
                        ),
                    )
                alerted_out = out
        except Exception:
            logger.exception("Ошибка проверки температуры")

        await asyncio.sleep(CHECK_INTERVAL)


async def on_startup(app) -> None:
    app.bot_data["task"] = asyncio.create_task(watch_temperature(app))


async def on_shutdown(app) -> None:
    task = app.bot_data.get("task")
    if task:
        task.cancel()


def main() -> None:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Не задан TELEGRAM_BOT_TOKEN в .env")

    app = ApplicationBuilder().token(token).post_init(on_startup).post_shutdown(on_shutdown).build()
    # app.add_handler(CommandHandler("test", test_alert))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, remember_chat))

    logger.info("Бот запущен")
    app.run_polling()


if __name__ == "__main__":
    main()
