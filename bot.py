#!/usr/bin/env python3
# bot.py
# pip install aiogram
#
# МУЛЬТИПОЛЬЗОВАТЕЛЬСКИЙ БИЗНЕС-БОТ для офферов NFT-подарков.
# + админ-панель (/admin): подписки, блокировки, админы.

import asyncio
import logging
import os
import random
import re
import string
import sqlite3
import time
from contextlib import asynccontextmanager
from logging.handlers import RotatingFileHandler

from aiogram import Bot, Dispatcher, types, F
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.enums import ParseMode
from aiogram.exceptions import (
    TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter,
)
from aiogram.filters import Command
from aiogram.types import (
    CallbackQuery, BusinessConnection, InlineKeyboardButton,
    InlineKeyboardMarkup, Message,
)

# ═══════════════════════════════════════════════════════════════
#  КОНФИГ
# ═══════════════════════════════════════════════════════════════
BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise SystemExit("BOT_TOKEN не задан в env")

# главный админ (может выдавать админку, подписки, блокировать)
ADMIN_ID = int(os.getenv("ADMIN_ID", "8821629412"))

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.getenv("DB_PATH", os.path.join(BASE_DIR, "offers.db"))
LOG_PATH = os.getenv("LOG_PATH", os.path.join(BASE_DIR, "bot.log"))

OFFER_TTL_HOURS = int(os.getenv("OFFER_TTL_HOURS", "24"))
OFFER_RETENTION_DAYS = int(os.getenv("OFFER_RETENTION_DAYS", "14"))
MIN_PRICE_STARS = int(os.getenv("MIN_PRICE_STARS", "1"))
MAX_PRICE_STARS = int(os.getenv("MAX_PRICE_STARS", "1000000"))
MAX_PENDING_PER_OWNER = int(os.getenv("MAX_PENDING_PER_OWNER", "500"))

CONNECTION_SEND_INTERVAL = float(os.getenv("CONNECTION_SEND_INTERVAL", "3.0"))
PEER_REPLY_INTERVAL = float(os.getenv("PEER_REPLY_INTERVAL", "1.0"))
SLOW_JITTER = (2.5, 6.0)
FAST_JITTER = (0.3, 1.2)

HOURLY_NEW_PEER_LIMIT = int(os.getenv("HOURLY_NEW_PEER_LIMIT", "12"))
DAILY_NEW_PEER_LIMIT = int(os.getenv("DAILY_NEW_PEER_LIMIT", "80"))
WARMUP_DURATION = int(os.getenv("WARMUP_DURATION", "7200"))
WARMUP_HOURLY_LIMIT = int(os.getenv("WARMUP_HOURLY_LIMIT", "3"))
FLOOD_BACKOFFS = [600, 1800, 7200, 21600, 43200, 86400]

CLEANUP_INTERVAL_SEC = int(os.getenv("CLEANUP_INTERVAL_SEC", "600"))
EXPIRY_INTERVAL_SEC = int(os.getenv("EXPIRY_INTERVAL_SEC", "60"))
HEALTH_PORT = int(os.getenv("PORT", "8080"))

# ─── SELF-PING для Render ─────────────────────────────────────
SELF_PING_URL = os.getenv("SELF_PING_URL", "").rstrip("/")
if not SELF_PING_URL:
    SELF_PING_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")
SELF_PING_INTERVAL = int(os.getenv("SELF_PING_INTERVAL", "840"))
SELF_PING_ENABLED = bool(SELF_PING_URL)

SELF_PING_LAST_OK: float = 0.0
SELF_PING_LAST_STATUS: int = 0

# ═══════════════════════════════════════════════════════════════
#  ЛОГИ
# ═══════════════════════════════════════════════════════════════
log = logging.getLogger("offers")
log.setLevel(logging.INFO)
fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
ch = logging.StreamHandler()
ch.setFormatter(fmt)
log.addHandler(ch)
try:
    fh = RotatingFileHandler(LOG_PATH, maxBytes=5_000_000, backupCount=3, encoding="utf-8")
    fh.setFormatter(fmt)
    log.addHandler(fh)
except Exception as e:
    print(f"[log] файловый лог недоступен: {e}")

# ═══════════════════════════════════════════════════════════════
#  БОТ
# ═══════════════════════════════════════════════════════════════
session = AiohttpSession(timeout=60)
bot = Bot(
    token=BOT_TOKEN,
    session=session,
    default=DefaultBotProperties(parse_mode=ParseMode.HTML),
)
dp = Dispatcher()

OFF_CMD_RE = re.compile(r"^\s*/?off\s+(\S+)\s+(\d+)\s*$", re.IGNORECASE)
NFT_LINK_RE = re.compile(r"(?:https?://)?t\.me/nft/([A-Za-z0-9_]+)-(\d+)", re.IGNORECASE)


# ═══════════════════════════════════════════════════════════════
#  БАЗА
# ═══════════════════════════════════════════════════════════════
class Database:
    def __init__(self, path: str):
        self.path = path
        self._lock = asyncio.Lock()
        self._conn: sqlite3.Connection | None = None

    def _open(self) -> sqlite3.Connection:
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        c = sqlite3.connect(self.path, timeout=30.0, check_same_thread=False)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=NORMAL")
        c.execute("PRAGMA busy_timeout=30000")
        c.execute("PRAGMA foreign_keys=ON")
        return c

    @asynccontextmanager
    async def cursor(self):
        async with self._lock:
            if self._conn is None:
                self._conn = self._open()
            cur = self._conn.cursor()
            try:
                yield cur
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            finally:
                cur.close()

    async def exec(self, sql: str, params: tuple = ()):
        async with self.cursor() as cur:
            cur.execute(sql, params)
            return cur.lastrowid

    async def fetchone(self, sql: str, params: tuple = ()):
        async with self.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    async def fetchall(self, sql: str, params: tuple = ()):
        async with self.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    async def _cols(self, cur, table: str) -> set[str]:
        try:
            return {r["name"] for r in cur.execute(f"PRAGMA table_info({table})").fetchall()}
        except Exception:
            return set()

    async def init_schema(self):
        async with self.cursor() as cur:
            cols = await self._cols(cur, "offers")
            req = {"code", "owner_id", "chat_id", "business_connection_id",
                   "gift_link", "gift_name", "gift_num", "price", "status",
                   "created_at", "expires_at", "card_msg_id"}
            if cols and not req.issubset(cols):
                log.info("[db] старая схема offers — пересоздаю")
                cur.execute("DROP TABLE IF EXISTS offers")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS offers (
                    code TEXT PRIMARY KEY,
                    owner_id INTEGER NOT NULL,
                    owner_username TEXT,
                    owner_name TEXT,
                    chat_id INTEGER NOT NULL,
                    business_connection_id TEXT NOT NULL,
                    gift_link TEXT NOT NULL,
                    gift_name TEXT NOT NULL,
                    gift_num TEXT NOT NULL,
                    price INTEGER NOT NULL,
                    status TEXT DEFAULT 'pending',
                    created_at REAL,
                    expires_at REAL,
                    accepted_by INTEGER,
                    accepted_at REAL,
                    declined_at REAL,
                    card_msg_id INTEGER
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS idx_offers_status ON offers(status)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_offers_owner ON offers(owner_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_offers_owner_status ON offers(owner_id, status)")

            cols = await self._cols(cur, "business_accounts")
            if cols and "owner_id" not in cols:
                cur.execute("DROP TABLE IF EXISTS business_accounts")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS business_accounts (
                    business_connection_id TEXT PRIMARY KEY,
                    owner_id INTEGER NOT NULL,
                    owner_username TEXT,
                    owner_name TEXT,
                    is_enabled INTEGER DEFAULT 1,
                    connected_at REAL,
                    updated_at REAL
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS idx_ba_owner ON business_accounts(owner_id)")

            cols = await self._cols(cur, "settings")
            if cols and "owner_id" not in cols:
                cur.execute("DROP TABLE IF EXISTS settings")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS settings (
                    owner_id INTEGER PRIMARY KEY,
                    footer TEXT,
                    cooldown_sec INTEGER DEFAULT 0,
                    auto_delete_command INTEGER DEFAULT 1
                )
            """)

            cols = await self._cols(cur, "cooldown")
            if cols and "owner_id" not in cols:
                cur.execute("DROP TABLE IF EXISTS cooldown")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS cooldown (
                    owner_id INTEGER NOT NULL,
                    chat_id INTEGER NOT NULL,
                    last_action REAL,
                    PRIMARY KEY (owner_id, chat_id)
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS connection_blocks (
                    business_connection_id TEXT PRIMARY KEY,
                    until REAL,
                    reason TEXT
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS send_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL,
                    business_connection_id TEXT,
                    chat_id INTEGER,
                    peer_initiated INTEGER
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS idx_send_log_conn_ts ON send_log(business_connection_id, ts)")

            cur.execute("""
                CREATE TABLE IF NOT EXISTS peer_activity (
                    business_connection_id TEXT NOT NULL,
                    chat_id INTEGER NOT NULL,
                    first_at REAL,
                    last_at REAL,
                    PRIMARY KEY (business_connection_id, chat_id)
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS connection_floods (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    business_connection_id TEXT,
                    ts REAL
                )
            """)

            # ── ПОЛЬЗОВАТЕЛИ / ПОДПИСКИ / АДМИНЫ ───────────────
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    full_name TEXT,
                    is_admin INTEGER DEFAULT 0,
                    is_blocked INTEGER DEFAULT 0,
                    sub_until REAL DEFAULT 0,
                    first_seen REAL,
                    last_seen REAL
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS idx_users_admin ON users(is_admin)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_users_blocked ON users(is_blocked)")


db = Database(DB_PATH)
BUSINESS_CACHE: dict[str, tuple[int, str, str]] = {}


# ═══════════════════════════════════════════════════════════════
#  ПОЛЬЗОВАТЕЛИ / ПРАВА
# ═══════════════════════════════════════════════════════════════
async def touch_user(user: types.User):
    now = time.time()
    await db.exec(
        """
        INSERT INTO users (user_id, username, full_name, first_seen, last_seen)
        VALUES (?,?,?,?,?)
        ON CONFLICT(user_id) DO UPDATE SET
            username=excluded.username,
            full_name=excluded.full_name,
            last_seen=excluded.last_seen
        """,
        (user.id, user.username or "", user.full_name or "", now, now),
    )
    # гарантируем, что главный админ всегда админ
    if user.id == ADMIN_ID:
        await db.exec("UPDATE users SET is_admin=1 WHERE user_id=?", (ADMIN_ID,))


async def get_user(user_id: int):
    row = await db.fetchone("SELECT * FROM users WHERE user_id=?", (user_id,))
    return dict(row) if row else None


async def is_admin(user_id: int) -> bool:
    if user_id == ADMIN_ID:
        return True
    row = await db.fetchone("SELECT is_admin FROM users WHERE user_id=?", (user_id,))
    return bool(row and row["is_admin"])


async def is_blocked(user_id: int) -> bool:
    row = await db.fetchone("SELECT is_blocked FROM users WHERE user_id=?", (user_id,))
    return bool(row and row["is_blocked"])


async def has_access(user_id: int) -> bool:
    """админ или активная подписка"""
    if await is_admin(user_id):
        return True
    row = await db.fetchone("SELECT sub_until FROM users WHERE user_id=?", (user_id,))
    return bool(row and (row["sub_until"] or 0) > time.time())


async def set_subscription(user_id: int, days: int) -> float:
    now = time.time()
    row = await db.fetchone("SELECT sub_until FROM users WHERE user_id=?", (user_id,))
    base = now
    if row and row["sub_until"] and row["sub_until"] > now:
        base = row["sub_until"]
    until = base + days * 86400
    await db.exec(
        "INSERT INTO users (user_id, sub_until, first_seen, last_seen) VALUES (?,?,?,?) "
        "ON CONFLICT(user_id) DO UPDATE SET sub_until=excluded.sub_until",
        (user_id, until, now, now),
    )
    return until


async def remove_subscription(user_id: int):
    await db.exec("UPDATE users SET sub_until=0 WHERE user_id=?", (user_id,))


async def set_blocked(user_id: int, blocked: bool):
    await db.exec(
        "INSERT INTO users (user_id, is_blocked, first_seen, last_seen) VALUES (?,?,?,?) "
        "ON CONFLICT(user_id) DO UPDATE SET is_blocked=excluded.is_blocked",
        (user_id, 1 if blocked else 0, time.time(), time.time()),
    )


async def set_admin(user_id: int, admin: bool):
    await db.exec(
        "INSERT INTO users (user_id, is_admin, first_seen, last_seen) VALUES (?,?,?,?) "
        "ON CONFLICT(user_id) DO UPDATE SET is_admin=excluded.is_admin",
        (user_id, 1 if admin else 0, time.time(), time.time()),
    )


# ═══════════════════════════════════════════════════════════════
#  АНТИ-ФЛУД
# ═══════════════════════════════════════════════════════════════
async def is_conn_blocked(conn_bid: str) -> tuple[bool, float, str]:
    row = await db.fetchone(
        "SELECT until, reason FROM connection_blocks WHERE business_connection_id=?",
        (conn_bid,),
    )
    if row and (row["until"] or 0) > time.time():
        return True, row["until"], row["reason"] or ""
    return False, 0.0, ""


async def mark_conn_blocked(conn_bid: str, reason: str, duration: float) -> float:
    until = time.time() + duration
    await db.exec(
        "INSERT INTO connection_blocks (business_connection_id, until, reason) VALUES (?,?,?) "
        "ON CONFLICT(business_connection_id) DO UPDATE SET until=excluded.until, reason=excluded.reason",
        (conn_bid, until, reason),
    )
    return until


async def record_flood(conn_bid: str):
    await db.exec("INSERT INTO connection_floods (business_connection_id, ts) VALUES (?,?)",
                  (conn_bid, time.time()))


async def calc_flood_backoff(conn_bid: str) -> int:
    day_ago = time.time() - 86400
    row = await db.fetchone(
        "SELECT COUNT(*) c FROM connection_floods WHERE business_connection_id=? AND ts > ?",
        (conn_bid, day_ago),
    )
    n = row["c"] if row else 1
    idx = min(max(n - 1, 0), len(FLOOD_BACKOFFS) - 1)
    return FLOOD_BACKOFFS[idx]


async def record_send(conn_bid: str, chat_id: int, peer_initiated: bool):
    await db.exec(
        "INSERT INTO send_log (ts, business_connection_id, chat_id, peer_initiated) VALUES (?,?,?,?)",
        (time.time(), conn_bid, chat_id, 1 if peer_initiated else 0),
    )


async def is_peer_initiated(conn_bid: str, chat_id: int) -> bool:
    row = await db.fetchone(
        "SELECT 1 FROM peer_activity WHERE business_connection_id=? AND chat_id=?",
        (conn_bid, chat_id),
    )
    return row is not None


async def record_peer_activity(conn_bid: str, chat_id: int):
    now = time.time()
    await db.exec(
        "INSERT INTO peer_activity (business_connection_id, chat_id, first_at, last_at) VALUES (?,?,?,?) "
        "ON CONFLICT(business_connection_id, chat_id) DO UPDATE SET last_at=excluded.last_at",
        (conn_bid, chat_id, now, now),
    )


async def quota_ok(conn_bid: str, peer_initiated: bool) -> tuple[bool, str]:
    if peer_initiated:
        return True, ""
    now = time.time()
    acc = await db.fetchone(
        "SELECT connected_at FROM business_accounts WHERE business_connection_id=?",
        (conn_bid,),
    )
    if acc and (now - acc["connected_at"]) < WARMUP_DURATION:
        hour_count = (await db.fetchone(
            "SELECT COUNT(*) c FROM send_log WHERE business_connection_id=? AND peer_initiated=0 AND ts > ?",
            (conn_bid, now - 3600),
        ))["c"]
        if hour_count >= WARMUP_HOURLY_LIMIT:
            return False, f"разогрев: максимум {WARMUP_HOURLY_LIMIT}/час в первые {WARMUP_DURATION // 3600} ч"
    hour_count = (await db.fetchone(
        "SELECT COUNT(*) c FROM send_log WHERE business_connection_id=? AND peer_initiated=0 AND ts > ?",
        (conn_bid, now - 3600),
    ))["c"]
    if hour_count >= HOURLY_NEW_PEER_LIMIT:
        return False, f"часовой лимит: {HOURLY_NEW_PEER_LIMIT}/час"
    day_count = (await db.fetchone(
        "SELECT COUNT(*) c FROM send_log WHERE business_connection_id=? AND peer_initiated=0 AND ts > ?",
        (conn_bid, now - 86400),
    ))["c"]
    if day_count >= DAILY_NEW_PEER_LIMIT:
        return False, f"дневной лимит: {DAILY_NEW_PEER_LIMIT}/сутки"
    return True, ""


async def _notify_owner(owner_id: int, text: str):
    try:
        await bot.send_message(owner_id, text)
    except Exception:
        pass


# ═══════════════════════════════════════════════════════════════
#  КРАСИВАЯ ВЫДАЧА
# ═══════════════════════════════════════════════════════════════
def render_offer_card(gift_name: str, gift_num: str, gift_link: str,
                      price: int, code: str, footer: str | None = None) -> str:
    sep = "━━━━━━━━━━━━━━━━━━━━"
    text = (
        f"<b>💎 ПРЕДЛОЖЕНИЕ НА ПОКУПКУ</b>\n"
        f"{sep}\n"
        f"🎁 <b>Подарок:</b>  <a href='{gift_link}'>{gift_name} #{gift_num}</a>\n"
        f"💰 <b>Цена:</b>  <b>{price:,} ⭐</b>\n"
        f"🆔 <b>Код сделки:</b>  <code>#{code}</code>\n"
        f"{sep}\n"
    )
    if footer:
        text += f"\n{footer}\n"
    text += (
        f"\n<i>⏳ предложение действует {OFFER_TTL_HOURS} ч.</i>\n"
        f"<i>нажми «✅ Принять» чтобы передать подарок,\n"
        f"или «❌ Отклонить» чтобы отказаться.</i>"
    )
    return text


def render_accepted_card(gift_name: str, gift_num: str, gift_link: str,
                         price: int, code: str) -> str:
    sep = "━━━━━━━━━━━━━━━━━━━━"
    return (
        f"<b>✅ ОФФЕР ПРИНЯТ</b>\n"
        f"{sep}\n"
        f"🎁 <b>Подарок:</b>  <a href='{gift_link}'>{gift_name} #{gift_num}</a>\n"
        f"💰 <b>Цена:</b>  <b>{price:,} ⭐</b>\n"
        f"🆔 <b>Код сделки:</b>  <code>#{code}</code>\n"
        f"{sep}\n\n"
        f"<i>📦 нажми «🎁 Передать подарок» — откроется Telegram\n"
        f"с формой передачи подарка покупателю.</i>"
    )


def render_declined_card(gift_name: str, gift_num: str, price: int, code: str) -> str:
    sep = "━━━━━━━━━━━━━━━━━━━━"
    return (
        f"<b>❌ ОФФЕР ОТКЛОНЁН</b>\n"
        f"{sep}\n"
        f"🎁 {gift_name} #{gift_num}\n"
        f"💰 {price:,} ⭐\n"
        f"🆔 <code>#{code}</code>"
    )


def render_expired_card(gift_name: str, gift_num: str, price: int, code: str) -> str:
    sep = "━━━━━━━━━━━━━━━━━━━━"
    return (
        f"<b>⌛ ОФФЕР ИСТЁК</b>\n"
        f"{sep}\n"
        f"🎁 {gift_name} #{gift_num}\n"
        f"💰 {price:,} ⭐\n"
        f"🆔 <code>#{code}</code>"
    )


# ═══════════════════════════════════════════════════════════════
#  УТИЛИТЫ
# ═══════════════════════════════════════════════════════════════
def gen_code() -> str:
    tail = "".join(random.choices(string.ascii_uppercase + string.digits, k=4))
    return f"OFF{tail}"


async def new_unique_code() -> str:
    for _ in range(50):
        c = gen_code()
        if not await db.fetchone("SELECT 1 FROM offers WHERE code=?", (c,)):
            return c
    return f"OFF{int(time.time())}"


async def get_settings(owner_id: int) -> dict:
    row = await db.fetchone("SELECT * FROM settings WHERE owner_id=?", (owner_id,))
    if not row:
        await db.exec(
            "INSERT OR IGNORE INTO settings (owner_id, footer, cooldown_sec, auto_delete_command) VALUES (?,?,?,?)",
            (owner_id, None, 0, 1),
        )
        return {"owner_id": owner_id, "footer": None, "cooldown_sec": 0, "auto_delete_command": 1}
    return dict(row)


async def set_setting(owner_id: int, **fields):
    if not fields:
        return
    await get_settings(owner_id)
    sets = ", ".join(f"{k}=?" for k in fields)
    await db.exec(f"UPDATE settings SET {sets} WHERE owner_id=?",
                  tuple(list(fields.values()) + [owner_id]))


async def cooldown_ok(owner_id: int, chat_id: int, seconds: int) -> bool:
    if seconds <= 0:
        return True
    now = time.time()
    row = await db.fetchone(
        "SELECT last_action FROM cooldown WHERE owner_id=? AND chat_id=?",
        (owner_id, chat_id),
    )
    if row and now - row["last_action"] < seconds:
        return False
    await db.exec(
        "INSERT INTO cooldown (owner_id, chat_id, last_action) VALUES (?,?,?) "
        "ON CONFLICT(owner_id, chat_id) DO UPDATE SET last_action=excluded.last_action",
        (owner_id, chat_id, now),
    )
    return True


def build_nft_link(offer) -> str:
    return f"https://t.me/nft/{offer['gift_name']}-{offer['gift_num']}"


def build_send_gift_link(offer) -> str:
    return f"tg://send_gift?user_id={offer['owner_id']}&gift={offer['gift_name']}-{offer['gift_num']}"


def seller_kb(code: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="❌ Отклонить", callback_data=f"decline:{code}"),
        InlineKeyboardButton(text="✅ Принять", callback_data=f"accept:{code}"),
    ]])


def transfer_kb(offer) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎁 Передать подарок", url=build_send_gift_link(offer))],
        [InlineKeyboardButton(text="👁 Открыть подарок", url=build_nft_link(offer))],
    ])


# ═══════════════════════════════════════════════════════════════
#  ОЧЕРЕДЬ ОТПРАВКИ
# ═══════════════════════════════════════════════════════════════
class SendQueue:
    def __init__(self):
        self.q: asyncio.Queue = asyncio.Queue()
        self._last_send: dict[str, float] = {}
        self._task: asyncio.Task | None = None

    def start(self):
        if self._task is None:
            self._task = asyncio.create_task(self._worker())

    def qsize(self) -> int:
        return self.q.qsize()

    async def enqueue(self, item: dict):
        await self.q.put(item)

    async def _worker(self):
        while True:
            item = await self.q.get()
            try:
                await self._process(item)
            except Exception as e:
                log.exception(f"[queue] {e}")
            finally:
                self.q.task_done()

    async def _process(self, item: dict):
        conn_bid = item["conn_bid"]
        chat_id = item["chat_id"]
        owner_id = item["owner_id"]
        code = item["code"]
        peer_initiated = item["peer_initiated"]
        attempts = item.get("attempts", 0)

        blocked, until, _ = await is_conn_blocked(conn_bid)
        if blocked:
            mins = max(1, int((until - time.time()) / 60))
            log.info(f"[queue] conn заблокирован, скип #{code}")
            await _notify_owner(
                owner_id,
                f"⚠️ оффер <b>#{code}</b> не отправлен: подключение на паузе "
                f"(PEER_FLOOD, осталось ~{mins} мин)",
            )
            return

        ok, reason = await quota_ok(conn_bid, peer_initiated)
        if not ok:
            log.info(f"[queue] quota: {reason}")
            await _notify_owner(
                owner_id,
                f"⚠️ оффер <b>#{code}</b> не отправлен: {reason}\n\n"
                f"это защита от PEER_FLOOD. подробнее /status",
            )
            return

        last = self._last_send.get(conn_bid, 0)
        min_interval = PEER_REPLY_INTERVAL if peer_initiated else CONNECTION_SEND_INTERVAL
        wait = min_interval - (time.time() - last)
        if wait > 0:
            await asyncio.sleep(wait)
        jitter = random.uniform(*(FAST_JITTER if peer_initiated else SLOW_JITTER))
        await asyncio.sleep(jitter)

        blocked, until, _ = await is_conn_blocked(conn_bid)
        if blocked:
            return

        try:
            msg = await bot.send_message(
                chat_id=chat_id,
                text=item["card_text"],
                reply_markup=seller_kb(code),
                business_connection_id=conn_bid,
            )
            self._last_send[conn_bid] = time.time()
            await record_send(conn_bid, chat_id, peer_initiated)
            await db.exec(
                """
                INSERT INTO offers
                (code, owner_id, owner_username, owner_name, chat_id, business_connection_id,
                 gift_link, gift_name, gift_num, price, status, created_at, expires_at, card_msg_id)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    code, owner_id, item["owner_username"], item["owner_name"],
                    chat_id, conn_bid, item["gift_link"], item["gift_name"],
                    item["gift_num"], item["price"], "pending",
                    item["created_at"], item["expires_at"], msg.message_id,
                ),
            )
            log.info(f"[queue] #{code} отправлен owner={owner_id} chat={chat_id}")
        except TelegramBadRequest as e:
            s = str(e)
            if "PEER_FLOOD" in s:
                await record_flood(conn_bid)
                backoff = await calc_flood_backoff(conn_bid)
                await mark_conn_blocked(conn_bid, "PEER_FLOOD", backoff)
                mins = backoff // 60
                log.warning(f"[flood] PEER_FLOOD conn={conn_bid[:12]}… блок на {mins} мин")
                await _notify_owner(
                    owner_id,
                    f"⚠️ <b>PEER_FLOOD</b>\n\n"
                    f"Telegram заблокировал отправку.\n"
                    f"подключение на паузе <b>{mins} мин</b>.\n\n"
                    f"это ограничение Telegram на твой аккаунт.\n"
                    f"лучший способ обхода — попроси продавца написать тебе первым.",
                )
            elif "CHAT_WRITE_FORBIDDEN" in s or "USER_IS_BLOCKED" in s:
                log.warning(f"[queue] forbidden: {s}")
                await _notify_owner(owner_id, f"⚠️ не могу написать в чат {chat_id}: {s}")
            else:
                log.warning(f"[queue] bad: {s}")
                await _notify_owner(owner_id, f"⚠️ ошибка оффера #{code}: {s}")
        except TelegramRetryAfter as e:
            wait = e.retry_after + 1
            if attempts < 3:
                log.info(f"[queue] retry_after {wait}s попытка {attempts + 1}/3")
                await asyncio.sleep(wait)
                item["attempts"] = attempts + 1
                await self.q.put(item)
            else:
                log.info(f"[queue] #{code} отброшен после 3 ретраев")
                await _notify_owner(owner_id, f"⚠️ оффер #{code} не ушёл после 3 попыток")
        except Exception as e:
            log.exception(f"[queue] {e}")
            await _notify_owner(owner_id, f"⚠️ ошибка оффера #{code}: {e}")


send_queue = SendQueue()


# ═══════════════════════════════════════════════════════════════
#  BUSINESS CONNECTION
# ═══════════════════════════════════════════════════════════════
@dp.business_connection()
async def on_business_connection(conn: BusinessConnection):
    owner = conn.user
    BUSINESS_CACHE[conn.id] = (owner.id, owner.username or "", owner.full_name or "")
    await db.exec(
        """
        INSERT INTO business_accounts
        (business_connection_id, owner_id, owner_username, owner_name,
         is_enabled, connected_at, updated_at)
        VALUES (?,?,?,?,?,?,?)
        ON CONFLICT(business_connection_id) DO UPDATE SET
            owner_id=excluded.owner_id,
            owner_username=excluded.owner_username,
            owner_name=excluded.owner_name,
            is_enabled=excluded.is_enabled,
            updated_at=excluded.updated_at
        """,
        (
            conn.id, owner.id, owner.username or "", owner.full_name or "",
            1 if getattr(conn, "is_enabled", True) else 0,
            time.time(), time.time(),
        ),
    )
    log.info(f"[business] conn={conn.id} owner=@{owner.username} ({owner.id}) "
             f"enabled={getattr(conn, 'is_enabled', None)}")
    if getattr(conn, "is_enabled", True):
        try:
            await bot.send_message(
                owner.id,
                "✅ <b>Бот подключён</b>\n\n"
                "оффер: <code>/off &lt;ссылка&gt; &lt;цена&gt;</code>\n"
                "пример: <code>/off https://t.me/nft/ChillFlame-255294 800</code>\n\n"
                "⚠️ первые 2 часа — разогрев (3 оффера/час).\n"
                "дальше — 12/час, 80/сутки — защита от PEER_FLOOD.\n"
                "лучший способ: <b>попроси продавца написать первым</b> — тогда лимиты не считаются.",
            )
        except Exception as e:
            log.info(f"[business] notify owner failed: {e}")


async def resolve_owner(conn_bid: str) -> tuple[int, str, str] | None:
    if conn_bid in BUSINESS_CACHE:
        return BUSINESS_CACHE[conn_bid]
    row = await db.fetchone(
        "SELECT owner_id, owner_username, owner_name FROM business_accounts WHERE business_connection_id=?",
        (conn_bid,),
    )
    if row:
        t = (row["owner_id"], row["owner_username"] or "", row["owner_name"] or "")
        BUSINESS_CACHE[conn_bid] = t
        return t
    return None


# ═══════════════════════════════════════════════════════════════
#  ОБРАБОТКА БИЗНЕС-СООБЩЕНИЙ
# ═══════════════════════════════════════════════════════════════
async def process_business_message(message: Message):
    conn_bid = message.business_connection_id
    if not conn_bid:
        return
    owner = await resolve_owner(conn_bid)
    if not owner:
        log.warning(f"[business] unknown connection {conn_bid}")
        return
    owner_id, owner_username, owner_name = owner

    if message.from_user and message.from_user.id != owner_id:
        await record_peer_activity(conn_bid, message.chat.id)
        log.info(f"[peer] conn={conn_bid[:12]} chat={message.chat.id} from={message.from_user.id}")
        return

    if not message.from_user or message.from_user.id != owner_id:
        return

    text = message.text or message.caption or ""
    m = OFF_CMD_RE.match(text)
    if not m:
        return

    # ─── проверка доступа (подписка / админ / блок) ──────────
    if await is_blocked(owner_id):
        await _notify_owner(owner_id, "🚫 <b>вы заблокированы</b>, офферы недоступны")
        return
    if not await has_access(owner_id):
        await _notify_owner(
            owner_id,
            "⛔ <b>нужна подписка</b>\n\n"
            "офферы доступны по подписке. напишите администратору чтобы получить доступ.",
        )
        return

    raw_link = m.group(1).strip()
    try:
        price = int(m.group(2))
    except ValueError:
        log.info("[off] price not int")
        return

    if price < MIN_PRICE_STARS or price > MAX_PRICE_STARS:
        await _notify_owner(owner_id, f"⚠️ цена {price} вне диапазона ({MIN_PRICE_STARS}–{MAX_PRICE_STARS})")
        return

    nft_m = NFT_LINK_RE.search(raw_link)
    if not nft_m:
        await _notify_owner(owner_id, f"⚠️ не смог распарсить ссылку:\n<code>{raw_link}</code>")
        return

    gift_name, gift_num = nft_m.group(1), nft_m.group(2)
    gift_link = f"https://t.me/nft/{gift_name}-{gift_num}"

    settings = await get_settings(owner_id)
    if not await cooldown_ok(owner_id, message.chat.id, int(settings["cooldown_sec"] or 0)):
        log.info(f"[off] cooldown chat={message.chat.id}")
        return

    cnt = await db.fetchone("SELECT COUNT(*) c FROM offers WHERE owner_id=? AND status='pending'", (owner_id,))
    if cnt and cnt["c"] >= MAX_PENDING_PER_OWNER:
        await _notify_owner(owner_id, "⚠️ слишком много активных офферов")
        return

    peer_initiated = await is_peer_initiated(conn_bid, message.chat.id)
    code = await new_unique_code()
    now = time.time()

    card_text = render_offer_card(
        gift_name, gift_num, gift_link, price, code, settings.get("footer")
    )

    if settings.get("auto_delete_command"):
        try:
            await bot.delete_business_messages(
                business_connection_id=conn_bid,
                message_ids=[message.message_id],
            )
        except Exception as e:
            log.info(f"[off] delete cmd failed: {e}")

    await send_queue.enqueue({
        "code": code, "owner_id": owner_id,
        "owner_username": owner_username, "owner_name": owner_name,
        "conn_bid": conn_bid, "chat_id": message.chat.id,
        "gift_link": gift_link, "gift_name": gift_name, "gift_num": gift_num,
        "price": price, "card_text": card_text,
        "created_at": now, "expires_at": now + OFFER_TTL_HOURS * 3600,
        "peer_initiated": peer_initiated,
    })

    qsize = send_queue.qsize()
    if qsize > 1:
        await _notify_owner(owner_id, f"⏳ оффер #{code} в очереди (позиция {qsize})")
    log.info(f"[off] #{code} → в очередь (peer={peer_initiated})")


@dp.business_message()
async def on_business_message(message: Message):
    try:
        await process_business_message(message)
    except Exception as e:
        log.exception(f"[business_message] {e}")


@dp.edited_business_message()
async def on_edited_business_message(message: Message):
    try:
        await process_business_message(message)
    except Exception as e:
        log.exception(f"[edited_business_message] {e}")


# ═══════════════════════════════════════════════════════════════
#  КОЛБЭКИ КНОПОК
# ═══════════════════════════════════════════════════════════════
async def _get_offer(code: str):
    row = await db.fetchone("SELECT * FROM offers WHERE code=?", (code,))
    return dict(row) if row else None


async def safe_edit_business(chat_id: int, message_id: int, conn_bid: str,
                             text: str, reply_markup: InlineKeyboardMarkup | None = None):
    try:
        return await bot.edit_message_text(
            chat_id=chat_id, message_id=message_id, text=text,
            reply_markup=reply_markup, business_connection_id=conn_bid,
        )
    except TelegramBadRequest as e:
        if "message is not modified" in str(e):
            return None
        log.warning(f"[edit] {e}")
        return None
    except Exception as e:
        log.warning(f"[edit] {e}")
        return None


@dp.callback_query(F.data.startswith("decline:"))
async def on_decline(cb: CallbackQuery):
    code = cb.data.split(":", 1)[1]
    offer = await _get_offer(code)
    if not offer:
        await cb.answer("оффер не найден", show_alert=True)
        return
    if offer["status"] != "pending":
        await cb.answer(f"оффер уже {offer['status']}", show_alert=True)
        return
    await db.exec("UPDATE offers SET status='declined', declined_at=? WHERE code=?", (time.time(), code))
    await safe_edit_business(
        chat_id=offer["chat_id"], message_id=offer["card_msg_id"],
        conn_bid=offer["business_connection_id"],
        text=render_declined_card(
            offer["gift_name"], offer["gift_num"], offer["price"], code
        ),
    )
    await cb.answer("отклонено")
    log.info(f"[decline] #{code}")
    await _notify_owner(
        offer["owner_id"],
        f"❌ продавец отклонил оффер <b>#{code}</b> "
        f"({offer['gift_name']}#{offer['gift_num']}, {offer['price']:,} ⭐)",
    )


@dp.callback_query(F.data.startswith("accept:"))
async def on_accept(cb: CallbackQuery):
    code = cb.data.split(":", 1)[1]
    offer = await _get_offer(code)
    if not offer:
        await cb.answer("оффер не найден", show_alert=True)
        return
    if offer["status"] != "pending":
        await cb.answer(f"оффер уже {offer['status']}", show_alert=True)
        return
    if time.time() > offer["expires_at"]:
        await db.exec("UPDATE offers SET status='expired' WHERE code=?", (code,))
        await cb.answer("оффер истёк", show_alert=True)
        return
    await db.exec(
        "UPDATE offers SET status='accepted', accepted_by=?, accepted_at=? WHERE code=?",
        (cb.from_user.id, time.time(), code),
    )
    await safe_edit_business(
        chat_id=offer["chat_id"], message_id=offer["card_msg_id"],
        conn_bid=offer["business_connection_id"],
        text=render_accepted_card(
            offer["gift_name"], offer["gift_num"], offer["gift_link"],
            offer["price"], code,
        ),
        reply_markup=transfer_kb(offer),
    )
    await cb.answer("принято")
    log.info(f"[accept] #{code} by {cb.from_user.id}")
    await _notify_owner(
        offer["owner_id"],
        f"🎉 оффер <b>#{code}</b> принят!\n"
        f"продавец: <a href='tg://user?id={cb.from_user.id}'>{cb.from_user.full_name}</a>\n"
        f"{offer['gift_name']}#{offer['gift_num']} — {offer['price']:,} ⭐",
    )


# ═══════════════════════════════════════════════════════════════
#  АДМИН-ПАНЕЛЬ
# ═══════════════════════════════════════════════════════════════
def admin_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👥 Пользователи", callback_data="adm:users:0")],
        [InlineKeyboardButton(text="📊 Статистика", callback_data="adm:stats")],
        [InlineKeyboardButton(text="🔄 Обновить", callback_data="adm:refresh")],
    ])


def user_kb(uid: int, is_admin_flag: bool, is_blocked_flag: bool) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(text="+1 день", callback_data=f"adm:sub:{uid}:1"),
            InlineKeyboardButton(text="+7 дней", callback_data=f"adm:sub:{uid}:7"),
            InlineKeyboardButton(text="+30 дней", callback_data=f"adm:sub:{uid}:30"),
        ],
        [InlineKeyboardButton(text="🔻 снять подписку", callback_data=f"adm:unsub:{uid}")],
        [
            InlineKeyboardButton(
                text=("🚫 заблокировать" if not is_blocked_flag else "✅ разблокировать"),
                callback_data=f"adm:block:{uid}:{0 if is_blocked_flag else 1}",
            )
        ],
        [
            InlineKeyboardButton(
                text=("👑 снять админа" if is_admin_flag else "👑 сделать админом"),
                callback_data=f"adm:admin:{uid}:{0 if is_admin_flag else 1}",
            )
        ],
        [InlineKeyboardButton(text="◀️ назад", callback_data="adm:users:0")],
    ]
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def admin_stats_text() -> str:
    sep = "━━━━━━━━━━━━━━━━━━━━"
    total_users = (await db.fetchone("SELECT COUNT(*) c FROM users"))["c"]
    admins = (await db.fetchone("SELECT COUNT(*) c FROM users WHERE is_admin=1"))["c"]
    blocked = (await db.fetchone("SELECT COUNT(*) c FROM users WHERE is_blocked=1"))["c"]
    active_subs = (await db.fetchone(
        "SELECT COUNT(*) c FROM users WHERE sub_until > ?", (time.time(),)))["c"]
    offers = (await db.fetchone("SELECT COUNT(*) c FROM offers"))["c"]
    pending = (await db.fetchone(
        "SELECT COUNT(*) c FROM offers WHERE status='pending'"))["c"]
    accepted = (await db.fetchone(
        "SELECT COUNT(*) c FROM offers WHERE status='accepted'"))["c"]
    return (
        "🛠 <b>АДМИН-ПАНЕЛЬ</b>\n"
        f"{sep}\n"
        f"👥 пользователей: <b>{total_users}</b>\n"
        f"👑 админов: <b>{admins}</b>\n"
        f"🚫 заблокировано: <b>{blocked}</b>\n"
        f"💳 активных подписок: <b>{active_subs}</b>\n"
        f"{sep}\n"
        f"📨 офферов всего: <b>{offers}</b>\n"
        f"⏳ в ожидании: <b>{pending}</b>\n"
        f"✅ принято: <b>{accepted}</b>\n"
        f"{sep}\n"
        f"📤 очередь: <b>{send_queue.qsize()}</b>"
    )


async def admin_users_page(page: int = 0, per_page: int = 8):
    offset = page * per_page
    rows = await db.fetchall(
        "SELECT * FROM users ORDER BY last_seen DESC LIMIT ? OFFSET ?",
        (per_page, offset),
    )
    total = (await db.fetchone("SELECT COUNT(*) c FROM users"))["c"]
    total_pages = max(1, (total + per_page - 1) // per_page)
    sep = "━━━━━━━━━━━━━━━━━━━━"
    lines = [f"👥 <b>ПОЛЬЗОВАТЕЛИ</b> ({page + 1}/{total_pages})\n{sep}"]
    kb_rows = []
    for r in rows:
        name = r["full_name"] or "—"
        uname = f"@{r['username']}" if r["username"] else "—"
        tags = []
        if r["is_admin"]:
            tags.append("👑")
        if r["is_blocked"]:
            tags.append("🚫")
        if (r["sub_until"] or 0) > time.time():
            days = int((r["sub_until"] - time.time()) / 86400)
            tags.append(f"💳{days}д")
        tag_str = " ".join(tags)
        lines.append(
            f"• <code>{r['user_id']}</code> — {name} {uname} {tag_str}"
        )
        kb_rows.append([
            InlineKeyboardButton(
                text=f"{(name[:16] or 'user')} · {r['user_id']}",
                callback_data=f"adm:user:{r['user_id']}",
            )
        ])
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="◀️", callback_data=f"adm:users:{page - 1}"))
    if page + 1 < total_pages:
        nav.append(InlineKeyboardButton(text="▶️", callback_data=f"adm:users:{page + 1}"))
    if nav:
        kb_rows.append(nav)
    kb_rows.append([InlineKeyboardButton(text="🏠 в панель", callback_data="adm:refresh")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=kb_rows)


@dp.message(Command("admin"))
async def cmd_admin(message: types.Message):
    await touch_user(message.from_user)
    if not await is_admin(message.from_user.id):
        await message.answer("❌ нет доступа")
        return
    await message.answer(await admin_stats_text(), reply_markup=admin_kb())


@dp.callback_query(F.data.startswith("adm:"))
async def on_admin_cb(cb: CallbackQuery):
    if not await is_admin(cb.from_user.id):
        await cb.answer("нет доступа", show_alert=True)
        return
    parts = cb.data.split(":")
    action = parts[1]

    if action == "refresh":
        await cb.message.edit_text(await admin_stats_text(), reply_markup=admin_kb())
        await cb.answer()
        return

    if action == "stats":
        await cb.message.edit_text(await admin_stats_text(), reply_markup=admin_kb())
        await cb.answer()
        return

    if action == "users":
        page = int(parts[2]) if len(parts) > 2 else 0
        text, kb = await admin_users_page(page)
        try:
            await cb.message.edit_text(text, reply_markup=kb)
        except Exception:
            await cb.message.answer(text, reply_markup=kb)
        await cb.answer()
        return

    if action == "user":
        uid = int(parts[2])
        u = await get_user(uid)
        if not u:
            await cb.answer("пользователь не найден", show_alert=True)
            return
        sep = "━━━━━━━━━━━━━━━━━━━━"
        sub = "—"
        if (u["sub_until"] or 0) > time.time():
            days = int((u["sub_until"] - time.time()) / 86400) + 1
            sub = f"💳 {days} дн."
        text = (
            f"👤 <b>ПОЛЬЗОВАТЕЛЬ</b>\n{sep}\n"
            f"id: <code>{u['user_id']}</code>\n"
            f"имя: {u['full_name'] or '—'}\n"
            f"username: @{u['username'] or '—'}\n"
            f"админ: {'✅' if u['is_admin'] else '❌'}\n"
            f"заблокирован: {'🚫' if u['is_blocked'] else '❌'}\n"
            f"подписка: {sub}\n"
        )
        await cb.message.edit_text(
            text,
            reply_markup=user_kb(uid, bool(u["is_admin"]), bool(u["is_blocked"])),
        )
        await cb.answer()
        return

    if action == "sub":
        uid = int(parts[2])
        days = int(parts[3])
        until = await set_subscription(uid, days)
        await cb.answer(f"+{days} дней")
        u = await get_user(uid)
        try:
            await bot.send_message(
                uid,
                f"💳 <b>подписка активна</b>\n\nдобавлено: <b>+{days} дн.</b>\n"
                f"до: <code>{time.strftime('%Y-%m-%d %H:%M', time.localtime(until))}</code>\n\n"
                f"теперь можно создавать офферы: <code>/off ...</code>",
            )
        except Exception:
            pass
        await cb.message.edit_text(
            f"✅ выдано +{days} дн. пользователю <code>{uid}</code>\n\n"
            + (await admin_stats_text()),
            reply_markup=admin_kb(),
        )
        return

    if action == "unsub":
        uid = int(parts[2])
        await remove_subscription(uid)
        await cb.answer("подписка снята")
        try:
            await bot.send_message(uid, "⛔ <b>подписка снята</b> администратором")
        except Exception:
            pass
        await cb.message.edit_text(await admin_stats_text(), reply_markup=admin_kb())
        return

    if action == "block":
        uid = int(parts[2])
        val = int(parts[3])
        await set_blocked(uid, bool(val))
        await cb.answer("заблокирован" if val else "разблокирован")
        try:
            if val:
                await bot.send_message(uid, "🚫 <b>вы заблокированы</b> администратором")
            else:
                await bot.send_message(uid, "✅ <b>вы разблокированы</b>")
        except Exception:
            pass
        await cb.message.edit_text(await admin_stats_text(), reply_markup=admin_kb())
        return

    if action == "admin":
        uid = int(parts[2])
        val = int(parts[3])
        await set_admin(uid, bool(val))
        await cb.answer("назначен админом" if val else "снят с админов")
        try:
            await bot.send_message(
                uid,
                "👑 <b>вы назначены администратором</b>\n\nкоманда: /admin"
                if val else
                "👤 <b>вы сняты с администраторов</b>",
            )
        except Exception:
            pass
        await cb.message.edit_text(await admin_stats_text(), reply_markup=admin_kb())
        return

    await cb.answer()


# ═══════════════════════════════════════════════════════════════
#  КОМАНДЫ В ЛИЧКЕ
# ═══════════════════════════════════════════════════════════════
def _help_text() -> str:
    sep = "━━━━━━━━━━━━━━━━━━━━"
    return (
        "👋 <b>NFT Offer Business Bot</b>\n"
        f"{sep}\n"
        "офферы на покупку NFT-подарков из личных чатов через Telegram Business.\n\n"
        "<b>подключить:</b> Настройки → Telegram Business → Чат-боты\n"
        "права: читать, отвечать, редактировать, удалять; чаты: «Все личные»\n\n"
        "<b>создать оффер:</b> в чате с продавцом:\n"
        "<code>/off &lt;ссылка&gt; &lt;цена&gt;</code>\n"
        "пример: <code>/off https://t.me/nft/ChillFlame-255294 800</code>\n"
        "или без https: <code>/off t.me/nft/ChillFlame-255294 800</code>\n\n"
        "<b>лимиты (анти-PEER_FLOOD):</b>\n"
        "• первые 2 часа — 3/час\n"
        "• дальше — 12/час, 80/сутки\n"
        "• если продавец <b>сам написал тебе</b> — лимит не считается\n\n"
        "<b>команды:</b>\n"
        "/myoffers /stats /status /settings /unblock /help\n"
        "/cancel &lt;код&gt;\n"
        "/admin — панель (только админ)"
    )


@dp.message(Command("start"))
async def cmd_start(message: types.Message):
    await touch_user(message.from_user)
    if await is_blocked(message.from_user.id):
        await message.answer("🚫 вы заблокированы")
        return

    row = await db.fetchone(
        "SELECT business_connection_id, is_enabled FROM business_accounts WHERE owner_id=? AND is_enabled=1",
        (message.from_user.id,),
    )
    extra = ""
    if row:
        conn_bid = row["business_connection_id"]
        blocked, until, _ = await is_conn_blocked(conn_bid)
        stats = await _quota_stats(conn_bid)
        extra = "✅ подключение активно\n"
        extra += f"📊 лимиты: час {stats['hour']}/{HOURLY_NEW_PEER_LIMIT}, сутки {stats['day']}/{DAILY_NEW_PEER_LIMIT}"
        if stats["warmup"]:
            extra += f"\n🔥 разогрев: {stats['hour']}/{WARMUP_HOURLY_LIMIT}"
        if blocked:
            mins = max(1, int((until - time.time()) / 60))
            extra += f"\n⚠️ PEER_FLOOD: пауза ещё {mins} мин"
    else:
        extra = "❌ подключение не найдено"

    if await is_admin(message.from_user.id):
        access = "👑 админ"
    elif await has_access(message.from_user.id):
        u = await get_user(message.from_user.id)
        days = int((u["sub_until"] - time.time()) / 86400) + 1
        access = f"💳 подписка: {days} дн."
    else:
        access = "⛔ нет подписки — офферы недоступны"

    await message.answer(
        _help_text() + f"\n\nдоступ: {access}\nстатус: {extra}"
    )


@dp.message(Command("help"))
async def cmd_help(message: types.Message):
    await message.answer(_help_text())


@dp.message(Command("status"))
async def cmd_status(message: types.Message):
    await touch_user(message.from_user)
    row = await db.fetchone(
        "SELECT business_connection_id, is_enabled FROM business_accounts WHERE owner_id=?",
        (message.from_user.id,),
    )
    access = "👑 админ" if await is_admin(message.from_user.id) else (
        "💳 подписка" if await has_access(message.from_user.id) else "⛔ нет доступа"
    )
    if not row:
        await message.answer(f"❌ бот не подключён\nдоступ: {access}")
        return
    conn_bid = row["business_connection_id"]
    blocked, until, _ = await is_conn_blocked(conn_bid)
    stats = await _quota_stats(conn_bid)
    sep = "━━━━━━━━━━━━━━━━━━━━"
    lines = [
        "📡 <b>СТАТУС</b>",
        sep,
        f"доступ: <b>{access}</b>",
        f"id: <code>{conn_bid[:16]}…</code>",
        f"активно: {'✅ да' if row['is_enabled'] else '❌ нет'}",
        "",
        "📊 <b>лимиты</b>",
        f"  час:   <b>{stats['hour']}</b> / {HOURLY_NEW_PEER_LIMIT}",
        f"  сутки: <b>{stats['day']}</b> / {DAILY_NEW_PEER_LIMIT}",
    ]
    if stats["warmup"]:
        lines.append(f"  🔥 разогрев: <b>{stats['hour']}</b> / {WARMUP_HOURLY_LIMIT}")
    if blocked:
        mins = max(1, int((until - time.time()) / 60))
        lines.append("")
        lines.append(f"⚠️ PEER_FLOOD: пауза ещё <b>{mins} мин</b>")
    lines.append("")
    lines.append(f"📤 очередь: <b>{send_queue.qsize()}</b>")
    if SELF_PING_ENABLED:
        if SELF_PING_LAST_OK:
            ago = int(time.time() - SELF_PING_LAST_OK)
            lines.append(f"📡 selfping: ✅ {SELF_PING_LAST_STATUS} · {ago} сек назад")
        else:
            lines.append("📡 selfping: ⏳ ещё не было")
    else:
        lines.append("📡 selfping: ❌ выключен")
    await message.answer("\n".join(lines))


@dp.message(Command("myoffers"))
async def cmd_myoffers(message: types.Message):
    await touch_user(message.from_user)
    rows = await db.fetchall(
        "SELECT * FROM offers WHERE owner_id=? ORDER BY created_at DESC LIMIT 20",
        (message.from_user.id,),
    )
    if not rows:
        await message.answer("у вас пока нет офферов")
        return
    emo = {"pending": "⏳", "accepted": "✅", "declined": "❌", "cancelled": "🚫", "expired": "⌛"}
    sep = "━━━━━━━━━━━━━━━━━━━━"
    lines = [f"📋 <b>ВАШИ ОФФЕРЫ</b>", sep]
    for r in rows:
        lines.append(
            f"{emo.get(r['status'], '•')} <b>#{r['code']}</b>\n"
            f"   🎁 {r['gift_name']} #{r['gift_num']}\n"
            f"   💰 {r['price']:,} ⭐  ·  <i>{r['status']}</i>"
        )
    await message.answer("\n".join(lines))


@dp.message(Command("stats"))
async def cmd_stats(message: types.Message):
    await touch_user(message.from_user)
    uid = message.from_user.id
    total = (await db.fetchone("SELECT COUNT(*) c FROM offers WHERE owner_id=?", (uid,)))["c"]
    pending = (await db.fetchone("SELECT COUNT(*) c FROM offers WHERE owner_id=? AND status='pending'", (uid,)))["c"]
    accepted = (await db.fetchone("SELECT COUNT(*) c FROM offers WHERE owner_id=? AND status='accepted'", (uid,)))["c"]
    declined = (await db.fetchone("SELECT COUNT(*) c FROM offers WHERE owner_id=? AND status='declined'", (uid,)))["c"]
    expired = (await db.fetchone("SELECT COUNT(*) c FROM offers WHERE owner_id=? AND status='expired'", (uid,)))["c"]
    sep = "━━━━━━━━━━━━━━━━━━━━"
    text = (
        "📊 <b>СТАТИСТИКА</b>\n"
        f"{sep}\n"
        f"всего:      <b>{total}</b>\n"
        f"⏳ в ожидании: <b>{pending}</b>\n"
        f"✅ принято:    <b>{accepted}</b>\n"
        f"❌ отклонено:  <b>{declined}</b>\n"
        f"⌛ истекло:    <b>{expired}</b>"
    )
    row = await db.fetchone(
        "SELECT business_connection_id FROM business_accounts WHERE owner_id=? AND is_enabled=1", (uid,)
    )
    if row:
        conn_bid = row["business_connection_id"]
        day_ago = time.time() - 86400
        floods = (await db.fetchone(
            "SELECT COUNT(*) c FROM connection_floods WHERE business_connection_id=? AND ts>?",
            (conn_bid, day_ago),
        ))["c"]
        stats = await _quota_stats(conn_bid)
        text += (
            f"\n{sep}\n"
            f"📈 <b>Лимиты</b>\n"
            f"час:   <b>{stats['hour']}</b> / {HOURLY_NEW_PEER_LIMIT}\n"
            f"сутки: <b>{stats['day']}</b> / {DAILY_NEW_PEER_LIMIT}\n"
            f"флудов за сутки: <b>{floods}</b>\n"
            f"очередь: <b>{send_queue.qsize()}</b>"
        )
    await message.answer(text)


@dp.message(Command("cancel"))
async def cmd_cancel(message: types.Message):
    await touch_user(message.from_user)
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await message.answer("формат: <code>/cancel &lt;код&gt;</code>")
        return
    code = args[1].strip().lstrip("#").upper()
    offer = await _get_offer(code)
    if not offer:
        await message.answer("оффер не найден")
        return
    if offer["owner_id"] != message.from_user.id:
        await message.answer("это не ваш оффер")
        return
    if offer["status"] != "pending":
        await message.answer(f"оффер уже <b>{offer['status']}</b>")
        return
    await db.exec("UPDATE offers SET status='cancelled' WHERE code=?", (code,))
    await safe_edit_business(
        chat_id=offer["chat_id"], message_id=offer["card_msg_id"],
        conn_bid=offer["business_connection_id"],
        text=f"🚫 <b>ОФФЕР ОТМЕНЁН</b>\n\nкод: <code>#{code}</code>",
    )
    await message.answer(f"✅ оффер #{code} отменён")


@dp.message(Command("unblock"))
async def cmd_unblock(message: types.Message):
    await touch_user(message.from_user)
    row = await db.fetchone(
        "SELECT business_connection_id FROM business_accounts WHERE owner_id=? AND is_enabled=1",
        (message.from_user.id,),
    )
    if not row:
        await message.answer("подключение не найдено")
        return
    await db.exec("DELETE FROM connection_blocks WHERE business_connection_id=?", (row["business_connection_id"],))
    await message.answer(
        "✅ блокировка снята.\n"
        "⚠️ если снова пойдёт пачкой — опять заблокирует. "
        "лучше подождать или попроси продавца написать первым."
    )


@dp.message(Command("settings"))
async def cmd_settings(message: types.Message):
    await touch_user(message.from_user)
    s = await get_settings(message.from_user.id)
    footer = s["footer"] or "<i>— пусто —</i>"
    sep = "━━━━━━━━━━━━━━━━━━━━"
    await message.answer(
        "⚙️ <b>НАСТРОЙКИ</b>\n"
        f"{sep}\n"
        f"<b>подпись под карточкой:</b>\n{footer}\n\n"
        f"<b>пауза между офферами в один чат:</b> <b>{s['cooldown_sec']}</b> сек\n"
        f"<b>автоудаление /off:</b> <b>{'да' if s['auto_delete_command'] else 'нет'}</b>\n\n"
        f"<b>изменить:</b>\n"
        f"<code>/set_footer текст</code>\n"
        f"<code>/set_cooldown 60</code>\n"
        f"<code>/set_autodelete on</code> / <code>off</code>"
    )


@dp.message(Command("set_footer"))
async def cmd_set_footer(message: types.Message):
    await touch_user(message.from_user)
    args = message.text.split(maxsplit=1)
    text = args[1] if len(args) > 1 else ""
    if not text:
        await set_setting(message.from_user.id, footer=None)
        await message.answer("✅ подпись очищена")
        return
    if len(text) > 400:
        await message.answer("❌ максимум 400 символов")
        return
    await set_setting(message.from_user.id, footer=text)
    await message.answer("✅ подпись установлена")


@dp.message(Command("set_cooldown"))
async def cmd_set_cooldown(message: types.Message):
    await touch_user(message.from_user)
    args = message.text.split(maxsplit=1)
    if len(args) < 2 or not args[1].isdigit():
        await message.answer("формат: <code>/set_cooldown 60</code>")
        return
    sec = int(args[1])
    if sec < 0 or sec > 3600:
        await message.answer("❌ диапазон 0–3600")
        return
    await set_setting(message.from_user.id, cooldown_sec=sec)
    await message.answer(f"✅ пауза = {sec} сек")


@dp.message(Command("set_autodelete"))
async def cmd_set_autodelete(message: types.Message):
    await touch_user(message.from_user)
    args = message.text.split(maxsplit=1)
    if len(args) < 2 or args[1].lower() not in ("on", "off"):
        await message.answer("формат: <code>/set_autodelete on|off</code>")
        return
    val = 1 if args[1].lower() == "on" else 0
    await set_setting(message.from_user.id, auto_delete_command=val)
    await message.answer(f"✅ автоудаление = {'вкл' if val else 'выкл'}")


# ═══════════════════════════════════════════════════════════════
#  ФОН
# ═══════════════════════════════════════════════════════════════
async def expiry_loop():
    while True:
        try:
            now = time.time()
            rows = await db.fetchall(
                "SELECT * FROM offers WHERE status='pending' AND expires_at < ?",
                (now,),
            )
            for r in rows:
                await db.exec("UPDATE offers SET status='expired' WHERE code=?", (r["code"],))
                await safe_edit_business(
                    chat_id=r["chat_id"], message_id=r["card_msg_id"],
                    conn_bid=r["business_connection_id"],
                    text=render_expired_card(
                        r["gift_name"], r["gift_num"], r["price"], r["code"]
                    ),
                )
                log.info(f"[expire] #{r['code']}")
        except Exception as e:
            log.exception(f"[expiry_loop] {e}")
        await asyncio.sleep(EXPIRY_INTERVAL_SEC)


async def cleanup_loop():
    while True:
        try:
            cutoff = time.time() - OFFER_RETENTION_DAYS * 86400
            await db.exec(
                "DELETE FROM offers WHERE status IN ('accepted','declined','cancelled','expired') "
                "AND created_at < ?",
                (cutoff,),
            )
            await db.exec("DELETE FROM connection_blocks WHERE until < ?", (time.time(),))
            await db.exec("DELETE FROM send_log WHERE ts < ?", (time.time() - 7 * 86400,))
            await db.exec("DELETE FROM connection_floods WHERE ts < ?", (time.time() - 7 * 86400,))
        except Exception as e:
            log.exception(f"[cleanup_loop] {e}")
        await asyncio.sleep(CLEANUP_INTERVAL_SEC)


async def run_health_server():
    try:
        from aiohttp import web
    except Exception as e:
        print(f"[health] aiohttp нет: {e}")
        return

    async def health(request):
        return web.Response(text="ok")

    async def ping(request):
        return web.Response(text="pong")

    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    app.router.add_get("/ping", ping)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", HEALTH_PORT)
    await site.start()
    print(f"[health] listening on :{HEALTH_PORT} (/, /health, /ping)")


async def self_ping_loop():
    global SELF_PING_LAST_OK, SELF_PING_LAST_STATUS

    if not SELF_PING_ENABLED:
        print("[selfping] выключен (нет SELF_PING_URL / RENDER_EXTERNAL_URL)")
        return

    url = f"{SELF_PING_URL}/health"
    print(f"[selfping] запущен: {url} каждые {SELF_PING_INTERVAL}s")

    try:
        import aiohttp
    except Exception as e:
        print(f"[selfping] aiohttp нет: {e}")
        return

    async with aiohttp.ClientSession() as session:
        await asyncio.sleep(60)
        while True:
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as r:
                    SELF_PING_LAST_OK = time.time()
                    SELF_PING_LAST_STATUS = r.status
                    log.info(f"[selfping] {r.status} {url}")
            except Exception as e:
                log.warning(f"[selfping] ошибка: {e}")
            await asyncio.sleep(SELF_PING_INTERVAL)


# ═══════════════════════════════════════════════════════════════
#  ЗАПУСК
# ═══════════════════════════════════════════════════════════════
async def main():
    await db.init_schema()
    print(f"[db] файл: {DB_PATH}")

    me = None
    for attempt in range(5):
        try:
            me = await bot.get_me()
            break
        except Exception as e:
            log.warning(f"[startup] get_me попытка {attempt + 1}/5: {e}")
            await asyncio.sleep(3 * (attempt + 1))
    if me is None:
        print("[bot] не смог достучаться до Telegram API — проверь интернет/VPN")
        raise SystemExit(1)

    print(f"[bot] запущен как @{me.username}")
    print(f"[bot] business mode: "
          f"{'включён' if getattr(me, 'can_connect_to_business', False) else 'НЕ ВКЛЮЧЁН в BotFather!'}")

    # гарантируем запись главного админа
    await db.exec(
        "INSERT INTO users (user_id, is_admin, first_seen, last_seen) VALUES (?,?,?,?) "
        "ON CONFLICT(user_id) DO UPDATE SET is_admin=1",
        (ADMIN_ID, 1, time.time(), time.time()),
    )
    print(f"[bot] главный админ: {ADMIN_ID}")

    try:
        rows = await db.fetchall(
            "SELECT business_connection_id, owner_id, owner_username "
            "FROM business_accounts WHERE is_enabled=1"
        )
        print(f"[bot] активных business-подключений: {len(rows)}")
        for r in rows:
            BUSINESS_CACHE[r["business_connection_id"]] = (
                r["owner_id"], r["owner_username"] or "", ""
            )
    except Exception as e:
        print(f"[bot] load business_accounts: {e}")

    print(f"[bot] selfping: {'ON ' + SELF_PING_URL if SELF_PING_ENABLED else 'OFF'} "
          f"(каждые {SELF_PING_INTERVAL}s)")

    send_queue.start()
    asyncio.create_task(expiry_loop())
    asyncio.create_task(cleanup_loop())
    asyncio.create_task(run_health_server())
    asyncio.create_task(self_ping_loop())

    while True:
        try:
            await dp.start_polling(
                bot,
                allowed_updates=[
                    "message",
                    "edited_message",
                    "callback_query",
                    "business_connection",
                    "business_message",
                    "edited_business_message",
                    "deleted_business_messages",
                ],
            )
        except Exception as e:
            log.exception(f"[polling] упал: {e} — рестарт через 5 сек")
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
