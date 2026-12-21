import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
DEFAULT_CHECK_INTERVAL = 3600
MIN_CHECK_INTERVAL = 1
MAX_CHECK_INTERVAL = 86400


def _resolve_monitoring_db_path() -> Path:
    data_db = DATA_DIR / "monitoring.db"
    root_db = BASE_DIR / "monitoring.db"
    if data_db.exists():
        return data_db
    if root_db.exists():
        return root_db
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    return data_db


MONITORING_DB_PATH = _resolve_monitoring_db_path()
BOT_DB_PATH = DATA_DIR / "bot.db"


def utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


@contextmanager
def open_db(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_bot_db_schema() -> None:
    with open_db(BOT_DB_PATH) as conn:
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
                check_interval INTEGER NOT NULL DEFAULT 3600,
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
        columns = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(bot_users)").fetchall()
        }
        if "check_interval" not in columns:
            try:
                conn.execute(
                    "ALTER TABLE bot_users "
                    f"ADD COLUMN check_interval INTEGER NOT NULL DEFAULT {DEFAULT_CHECK_INTERVAL}"
                )
            except sqlite3.OperationalError as exc:
                if "duplicate column" not in str(exc).lower():
                    raise
