#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Единая система управления сделками, работниками и администраторами (Telegram, aiogram 3).
Весь проект в одном файле. Зависимости: aiogram 3.x. Для базы — стандартный sqlite3.
"""

import asyncio
import html
import json
import logging
import os
import secrets
import sqlite3
import string
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    CallbackQuery,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    MessageEntity,
)

# ============================================================================
# КОНФИГУРАЦИЯ
# ============================================================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "9146693714:AAEAjCDezbabYBqEvrI5OgiH5QwomYMggqM")
# Первый ID — главный администратор (его нельзя удалить или заблокировать)
ADMIN_IDS = [int(x) for x in os.getenv("ADMIN_IDS", "6358456805,8141857093").split(",") if x.strip()]
MAIN_ADMIN_ID = ADMIN_IDS[0]                     # главный администратор (нельзя удалить)
OWNER_ID = ADMIN_IDS[1] if len(ADMIN_IDS) > 1 else ADMIN_IDS[0]  # владелец
MANAGER_IDS = {MAIN_ADMIN_ID, OWNER_ID}          # могут добавлять/удалять админов

DB_PATH = os.getenv("DB_PATH", "data/bot_fresh.sqlite3")
BACKUP_DIR = os.getenv("BACKUP_DIR", "data/backups")
LOG_FILE = os.getenv("LOG_FILE", "data/bot.log")
BACKUP_KEEP = 14
BACKUP_EVERY_HOURS = 6

TZ_OFFSET_HOURS = 4              # Asia/Yerevan (UTC+4)
CURRENCY = "₽"
RATE_LIMIT_SEC = 0.6
PAGE_SIZE = 8
BROADCAST_DELAY = 0.05

# Значения по умолчанию; меняются в разделе «Настройки» админ-панели
DEFAULT_SETTINGS = {
    "ref_bonus": "1",             # +% пригласившему за каждого одобренного работника
    "ref_cap": "5",               # максимум реферальной надбавки
    "personal_bonus": "0",        # персональная надбавка нового работника
    "app_percent_default": "3",   # комиссия сделки, если админ нажал «Пропустить»
    "rules_url": "",              # ссылка кнопки «Правила»
    "terms_url": "",              # ссылка кнопки «Условия»
}

# ============================================================================
# ЛОГИ И КАТАЛОГИ
# ============================================================================
os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
os.makedirs(BACKUP_DIR, exist_ok=True)
os.makedirs(os.path.dirname(LOG_FILE) or ".", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE, encoding="utf-8")],
)

# ============================================================================
# БАЗА ДАННЫХ (sqlite3 в отдельном потоке, без сторонних библиотек)
# ============================================================================
SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    tg_id INTEGER PRIMARY KEY,
    username TEXT,
    full_name TEXT,
    reg_date TEXT
);
CREATE TABLE IF NOT EXISTS workers (
    tg_id INTEGER PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'pending',
    motivation TEXT,
    fio TEXT,
    contact TEXT,
    requisites TEXT,
    percent REAL DEFAULT 0,
    ref_bonus REAL DEFAULT 0,
    referral_code TEXT UNIQUE,
    referred_by INTEGER,
    ref_rewarded INTEGER DEFAULT 0,
    created_at TEXT,
    approved_at TEXT
);
CREATE TABLE IF NOT EXISTS applications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    amount REAL NOT NULL,
    percent REAL NOT NULL,
    description TEXT,
    status TEXT NOT NULL DEFAULT 'published',
    created_by INTEGER,
    taken_by INTEGER,
    created_at TEXT,
    updated_at TEXT
);
CREATE TABLE IF NOT EXISTS deals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    application_id INTEGER UNIQUE,
    worker_id INTEGER NOT NULL,
    admin_id INTEGER,
    amount REAL NOT NULL,
    percent REAL NOT NULL,
    reward REAL NOT NULL,
    description TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    paid INTEGER DEFAULT 0,
    created_at TEXT,
    updated_at TEXT,
    completed_at TEXT
);
CREATE TABLE IF NOT EXISTS deal_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    deal_id INTEGER,
    actor INTEGER,
    action TEXT,
    details TEXT,
    ts TEXT
);
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    deal_id INTEGER,
    sender INTEGER,
    receiver INTEGER,
    text TEXT,
    ts TEXT
);
CREATE TABLE IF NOT EXISTS admins (
    tg_id INTEGER PRIMARY KEY,
    added_by INTEGER,
    added_at TEXT
);
CREATE TABLE IF NOT EXISTS logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    actor INTEGER,
    action TEXT,
    details TEXT,
    ts TEXT
);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT
);
CREATE TABLE IF NOT EXISTS contests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT,
    description TEXT,
    prize TEXT,
    metric TEXT,
    starts_at TEXT,
    ends_at TEXT,
    winners INTEGER,
    status TEXT DEFAULT 'active',
    created_by INTEGER
);
CREATE TABLE IF NOT EXISTS design (
    key TEXT PRIMARY KEY,
    text TEXT,
    entities TEXT,
    media_id TEXT,
    media_type TEXT
);
CREATE TABLE IF NOT EXISTS buttons (
    key TEXT PRIMARY KEY,
    label TEXT,
    emoji TEXT,
    style TEXT,
    icon_id TEXT
);
"""

MIGRATIONS = [
    ("users", "ref_from", "INTEGER"),
    ("deals", "completed_at", "TEXT"),
    ("deals", "paid", "INTEGER DEFAULT 0"),
    ("buttons", "emoji", "TEXT"),
    ("buttons", "icon_id", "TEXT"),
    ("buttons", "style", "TEXT"),
    ("workers", "bank", "TEXT"),
    ("workers", "card", "TEXT"),
]

_db_lock = threading.Lock()


def _open() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def _run(sql: str, params: tuple) -> tuple[list[dict], int, Optional[int]]:
    with _db_lock:
        conn = _open()
        try:
            cur = conn.execute(sql, params)
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            return rows, cur.rowcount, cur.lastrowid
        finally:
            conn.close()


def _init_sync() -> None:
    with _db_lock:
        conn = _open()
        try:
            conn.executescript(SCHEMA)
            for table, col, decl in MIGRATIONS:
                cols = [r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]
                if col not in cols:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")
                    logging.info("Миграция: %s.%s добавлена", table, col)
        finally:
            conn.close()


async def init_db() -> None:
    await asyncio.to_thread(_init_sync)


async def fetch_all(sql: str, p: tuple = ()) -> list[dict]:
    return (await asyncio.to_thread(_run, sql, p))[0]


async def fetch_one(sql: str, p: tuple = ()) -> Optional[dict]:
    rows = await fetch_all(sql, p)
    return rows[0] if rows else None


async def execute(sql: str, p: tuple = ()) -> tuple[int, Optional[int]]:
    _, rc, lid = await asyncio.to_thread(_run, sql, p)
    return rc, lid


async def scalar(sql: str, p: tuple = ()) -> Any:
    row = await fetch_one(sql, p)
    if not row:
        return 0
    val = list(row.values())[0]
    return 0 if val is None else val


def _take_sync(app_id: int, worker_id: int, percent_total: float) -> tuple[bool, Optional[int], str]:
    """Атомарное принятие сделки: одну сделку не возьмут два работника."""
    with _db_lock:
        conn = _open()
        try:
            conn.execute("BEGIN IMMEDIATE")
            app = conn.execute("SELECT * FROM applications WHERE id=?", (app_id,)).fetchone()
            if not app or app["status"] != "published":
                conn.execute("ROLLBACK")
                return False, None, "Сделка уже недоступна"
            cur = conn.execute(
                "UPDATE applications SET status='taken', taken_by=?, updated_at=? WHERE id=? AND status='published'",
                (worker_id, now_s(), app_id),
            )
            if cur.rowcount == 0:
                conn.execute("ROLLBACK")
                return False, None, "Сделку уже принял другой работник"
            reward = round(app["amount"] * percent_total / 100, 2)
            cur = conn.execute(
                "INSERT INTO deals(application_id, worker_id, admin_id, amount, percent, reward, description, "
                "status, created_at, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (app_id, worker_id, app["created_by"], app["amount"], percent_total, reward,
                 app["description"], "active", now_s(), now_s()),
            )
            deal_id = cur.lastrowid
            conn.execute("INSERT INTO deal_history(deal_id, actor, action, details, ts) VALUES(?,?,?,?,?)",
                         (deal_id, worker_id, "created", "Сделка принята работником", now_s()))
            conn.execute("COMMIT")
            return True, deal_id, ""
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()


async def take_application(app_id: int, worker_id: int, percent_total: float) -> tuple[bool, Optional[int], str]:
    return await asyncio.to_thread(_take_sync, app_id, worker_id, percent_total)


def now_s() -> str:
    return datetime.now(timezone(timedelta(hours=TZ_OFFSET_HOURS))).replace(tzinfo=None).isoformat(timespec="seconds")


def esc(v: Any) -> str:
    return html.escape("—" if v is None or v == "" else str(v))


def money(v: Any) -> str:
    return f"{float(v or 0):,.2f}".replace(",", " ") + f" {CURRENCY}"


def fmt_amount(v: Any) -> str:
    f = float(v or 0)
    s = str(int(f)) if f.is_integer() else f"{f:.2f}".rstrip("0").rstrip(".")
    return s + CURRENCY


def fmt_pct(v: Any) -> str:
    f = float(v or 0)
    return str(int(f)) if f.is_integer() else f"{f:.1f}"


async def log_action(actor: Optional[int], action: str, details: str = "") -> None:
    await execute("INSERT INTO logs(actor, action, details, ts) VALUES(?,?,?,?)",
                  (actor, action, details, now_s()))


async def get_setting(key: str) -> str:
    row = await fetch_one("SELECT value FROM settings WHERE key=?", (key,))
    return row["value"] if row and row["value"] is not None else DEFAULT_SETTINGS.get(key, "")


async def get_num(key: str) -> float:
    try:
        return float(await get_setting(key) or 0)
    except ValueError:
        return float(DEFAULT_SETTINGS.get(key, 0) or 0)


async def set_setting(key: str, value: str) -> None:
    await execute("INSERT INTO settings(key, value) VALUES(?,?) "
                  "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))


async def ensure_user(uid: int, username: Optional[str], full_name: str, ref_from: Optional[int]) -> None:
    await execute(
        "INSERT INTO users(tg_id, username, full_name, reg_date, ref_from) VALUES(?,?,?,?,?) "
        "ON CONFLICT(tg_id) DO UPDATE SET username=excluded.username, full_name=excluded.full_name",
        (uid, username, full_name, now_s(), ref_from),
    )
    if ref_from:
        await execute("UPDATE users SET ref_from=? WHERE tg_id=? AND ref_from IS NULL", (ref_from, uid))


async def worker_row(uid: int) -> Optional[dict]:
    return await fetch_one("SELECT * FROM workers WHERE tg_id=?", (uid,))


async def is_worker(uid: int) -> bool:
    w = await worker_row(uid)
    return bool(w and w["status"] == "approved")


async def is_admin(uid: int) -> bool:
    if uid in ADMIN_IDS:
        return True
    return bool(await fetch_one("SELECT 1 AS x FROM admins WHERE tg_id=?", (uid,)))


def is_manager(uid: int) -> bool:
    return uid in MANAGER_IDS


async def resolve_user(raw: str) -> tuple[Optional[int], str]:
    """Принимает Telegram ID или @username. По @username ищет среди тех, кто запускал бота."""
    raw = (raw or "").strip()
    if raw.isdigit():
        return int(raw), ""
    if raw.startswith("@") and len(raw) > 1:
        row = await fetch_one("SELECT tg_id FROM users WHERE LOWER(username)=?", (raw[1:].lower(),))
        if row:
            return row["tg_id"], ""
        return None, "Такой пользователь ещё не запускал бота. Пусть нажмёт /start и повторите."
    return None, "Введите Telegram ID числом или @username."


async def all_admin_ids() -> list[int]:
    ids = set(ADMIN_IDS)
    ids.update(r["tg_id"] for r in await fetch_all("SELECT tg_id FROM admins"))
    return sorted(ids)


async def deal_history(deal_id: int, actor: Optional[int], action: str, details: str = "") -> None:
    await execute("INSERT INTO deal_history(deal_id, actor, action, details, ts) VALUES(?,?,?,?,?)",
                  (deal_id, actor, action, details, now_s()))


def random_code() -> str:
    return "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(8))


# ============================================================================
# ДИЗАЙН: ВСЕ ТЕКСТЫ И КНОПКИ, КОТОРЫЕ ВИДИТ ПОЛЬЗОВАТЕЛЬ
# ============================================================================
# Ключ: (название в редакторе, HTML-текст по умолчанию). Переменные — в {фигурных скобках}.
TEXT_DEFS: dict[str, tuple[str, str]] = {
    "menu_title": (
        "Главное меню",
        "🏠 <b>Главное меню</b>\n\n<i>Выберите раздел ниже. Всё управление происходит в этом сообщении.</i>",
    ),
    "become_intro": (
        "Стать работником (экран)",
        "👷 <b>Стать работником</b>\n\n"
        "<blockquote>Работайте со сделками и получайте вознаграждение за каждую завершённую работу.</blockquote>\n\n"
        "📜 Прочитайте <b>правила</b> и <b>условия</b>, затем нажмите <b>«Принять и продолжить»</b>.",
    ),
    "ask_motivation": (
        "Анкета: шаг 1 — мотивация",
        "✍️ <b>Анкета · шаг 1 из 5</b>\n\n"
        "<blockquote>Расскажите своими словами, почему вы хотите стать работником и какая у вас цель.</blockquote>\n\n"
        "<i>От 10 до 1000 символов.</i>",
    ),
    "ask_fio": (
        "Анкета: шаг 2 — ФИО",
        "👤 <b>Анкета · шаг 2 из 5</b>\n\n"
        "<blockquote>Введите ФИО полностью, как в документах.</blockquote>\n\n"
        "<i>Например: Иванов Иван Иванович</i>",
    ),
    "ask_contact": (
        "Анкета: шаг 3 — контакт",
        "📞 <b>Анкета · шаг 3 из 5</b>\n\n"
        "<blockquote>Укажите контакт для связи: Telegram-юзернейм, телефон или e-mail.</blockquote>",
    ),
    "ask_bank": (
        "Анкета: шаг 4 — банк",
        "🏦 <b>Анкета · шаг 4 из 5</b>\n\n"
        "<blockquote>Укажите банк или платёжную систему, например Сбербанк, Тинькофф, ЮMoney.</blockquote>",
    ),
    "ask_requisites": (
        "Анкета: шаг 5 — номер",
        "💳 <b>Анкета · шаг 5 из 5</b>\n\n"
        "<blockquote>Укажите номер карты, счёта или кошелька для выплат.</blockquote>\n\n"
        "<i>Реквизиты используются только для выплат за выполненную работу.</i>",
    ),
    "reg_sent": (
        "Анкета отправлена",
        "✅ <b>Анкета отправлена!</b>\n\n"
        "<blockquote>Администрация рассмотрит её и сообщит вам о решении.</blockquote>\n\n"
        "<i>Обычно это занимает до одного рабочего дня.</i>",
    ),
    "reg_approved": (
        "Анкета одобрена",
        "🎉 <b>Поздравляем, вы одобрены!</b>\n\n"
        "<blockquote>Теперь вам доступны сделки и раздел «Мои сделки».</blockquote>\n\n"
        "<i>Откройте главное меню, чтобы начать работу.</i>",
    ),
    "reg_rejected": (
        "Анкета отклонена",
        "😔 <b>Анкета отклонена.</b>\n\n"
        "<blockquote>Администрация не смогла одобрить вашу анкету.</blockquote>\n\n"
        "<i>Если у вас есть вопросы, напишите администратору.</i>",
    ),
    "deal_broadcast": (
        "Новая сделка (рассылка работникам)",
        "🆕 <b>Новая сделка</b>\n\n"
        "💰 Сумма: <b>{amount}</b>\n"
        "🧾 Комиссия: <b>{percent}%</b>\n"
        "{desc_line}"
        "👤 ЛС: {contact}\n\n"
        "<i>Нажмите «Принять», чтобы взять сделку. Её получает тот, кто нажал первым.</i>",
    ),
    "deal_sent_admin": (
        "Сделка отправлена (админу)",
        "✅ <b>Сделка отправлена</b>\n\n"
        "<blockquote>👷 Одобренных работников: {total}\n📬 Получили: {sent}\n⚠️ Не получили: {failed}</blockquote>\n"
        "{warn}",
    ),
    "deal_taken_worker": (
        "Сделка принята (работнику)",
        "🤝 <b>Сделка #{deal_id} закреплена за вами</b>\n\n"
        "<blockquote>💰 Сумма: <b>{amount}</b>\n🧾 Комиссия: <b>{percent}%</b>\n{desc_line}</blockquote>\n\n"
        "<i>Переписка с администратором — кнопками ниже.</i>",
    ),
    "deal_taken_admin": (
        "Сделка принята (админу)",
        "🤝 <b>Ваша сделка #{deal_id} принята</b>\n\n{reqs_html}\n\n"
        "<i>Откройте карточку, чтобы вести переписку.</i>",
    ),
    "deal_message_worker": (
        "Сообщение админа (работнику)",
        "✉️ <b>Сообщение по сделке #{deal_id}</b>\n\n<blockquote>{text}</blockquote>",
    ),
    "deal_reply_admin": (
        "Ответ работника (админу)",
        "↩️ <b>Ответ по сделке #{deal_id}</b>\n\n👷 {fio}\n\n<blockquote>{text}</blockquote>",
    ),
    "deal_status_notice": (
        "Смена статуса сделки",
        "ℹ️ <b>Статус сделки #{deal_id}</b>\n\n<blockquote>Новый статус: <b>{status}</b></blockquote>",
    ),
    "admin_title": (
        "Панель администратора",
        "🛡 <b>Панель администратора</b>\n\n"
        "<blockquote>⚡ Быстрые действия — вверху\n👷 Работники и команда — в середине\n⚙️ Настройки — внизу</blockquote>\n\n"
        "<i>Всё управление в одном окне.</i>",
    ),
    "contest_announce": (
        "Объявление о конкурсе",
        "🏆 <b>Новый конкурс: {title}</b>\n\n<blockquote>{description}</blockquote>\n\n🎁 Приз: <b>{prize}</b>",
    ),
}

# Ключ: (название, обычный эмодзи по умолчанию, цвет: primary | success | danger | None)
BUTTON_DEFS: dict[str, tuple[str, str, Optional[str]]] = {
    "b_become": ("Стать работником", "👷", "primary"),
    "b_profile": ("Профиль", "👤", "primary"),
    "b_ref": ("Реферальная система", "🔗", "primary"),
    "b_contests": ("Конкурсы и призы", "🏆", "primary"),
    "b_admin": ("Админ-панель", "🛡", "primary"),
    "b_apps": ("Доступные сделки", "📋", "primary"),
    "b_deals": ("Мои сделки", "📂", "primary"),
    "b_rules": ("Правила", "📜", "primary"),
    "b_terms": ("Условия", "📄", "primary"),
    "b_accept": ("Принять и продолжить", "✅", "success"),
    "b_cancel": ("Отмена", "✖️", "danger"),
    "b_back": ("Назад", "◀️", None),
    "b_home": ("В главное меню", "🏠", None),
    "b_take": ("Принять", "✅", "success"),
    "b_write": ("Написать", "✉️", "primary"),
    "b_reply": ("Ответить", "↩️", "primary"),
    "b_msg": ("Написать работнику", "✉️", "primary"),
    "b_history": ("Переписка", "💬", None),
    "b_open_deal": ("Открыть сделку", "🧾", "primary"),
    "b_skip": ("Пропустить", "⏭", None),
    "b_yes": ("Да", "✅", "success"),
    "b_no": ("Нет", "✖️", "danger"),
    "b_ok_worker": ("Принять", "✅", "success"),
    "b_no_worker": ("Отклонить", "⛔", "danger"),
}

SAMPLE = {  # значения для предпросмотра
    "amount": "1500₽", "percent": "3", "contact": "@example", "desc": "Пример описания",
    "deal_id": "12", "fio": "Иванов Иван", "uid": "123456", "text": "Пример сообщения",
    "status": "В работе", "total": "5", "sent": "4", "failed": "1", "warn": "",
    "title": "Пример", "description": "Описание конкурса", "prize": "Приз",
}

STATUS_RU = {
    "pending": "На рассмотрении", "approved": "Одобрен", "rejected": "Отклонён", "blocked": "Заблокирован",
    "published": "Опубликована", "taken": "Принята", "cancelled": "Отменена", "active": "В работе",
    "on_hold": "На паузе", "completed": "Завершена",
}
METRIC_RU = {"deals": "Завершённые сделки", "amount": "Сумма завершённых сделок", "apps": "Принятые сделки"}


# ============================================================================
# ОТРИСОВКА: ТЕКСТ + МЕДИА + PREMIUM EMOJI
# ============================================================================
BOT: Optional[Bot] = None
BOT_USERNAME = ""
ENTITY_KEYS = ("type", "offset", "length", "url", "language", "custom_emoji_id")


def clean_entities(raw: list[dict]) -> list[MessageEntity]:
    return [MessageEntity(**{k: e[k] for k in ENTITY_KEYS if k in e and e[k] is not None}) for e in raw]


def _desc_line(desc: str, as_html: bool) -> str:
    if not desc:
        return ""
    if as_html:
        return f"📝 <i>Описание:</i> {html.escape(desc)}\n"
    return f"📝 Описание: {desc}\n"


async def render(key: str, **fmt: Any) -> tuple[str, dict, Optional[tuple[str, str]]]:
    """
    Возвращает (текст, параметры отправки, медиа) для ключа дизайна.
    Свой текст админа с Premium Emoji/форматированием отправляется через entities.
    Стандартный текст — HTML; значения экранируются.
    """
    row = await fetch_one("SELECT text, entities, media_id, media_type FROM design WHERE key=?", (key,))
    media = (row["media_id"], row["media_type"]) if row and row["media_id"] else None
    if row and row["text"]:
        ents = json.loads(row["entities"] or "[]")
        text = row["text"]
        if ents:
            return text, {"entities": clean_entities(ents)}, media
        values = {k: v for k, v in fmt.items() if k != "desc_line"}
        if "desc" in fmt:
            values["desc_line"] = _desc_line(str(fmt["desc"] or ""), as_html=False)
        try:
            text = text.format(**values)
        except (KeyError, IndexError, ValueError):
            pass
        return text, {}, media
    base = TEXT_DEFS[key][1]
    values = {}
    for k, v in fmt.items():
        if k in ("desc", "desc_line"):
            continue
        values[k] = str(v) if k.endswith("_html") else (html.escape(str(v)) if v not in (None, "") else "")
    if "desc" in fmt:
        values["desc_line"] = _desc_line(str(fmt["desc"] or ""), as_html=True)
    try:
        text = base.format(**values)
    except (KeyError, IndexError, ValueError):
        text = base
    return text, {"parse_mode": "HTML"}, media


async def send_safe(chat_id: int, text: str, markup=None, kw: Optional[dict] = None,
                    media: Optional[tuple[str, str]] = None) -> Optional[Any]:
    kw = kw if kw is not None else {"parse_mode": "HTML"}
    try:
        if media:
            fid, mtype = media
            cap: dict = {}
            if "entities" in kw:
                cap["caption_entities"] = kw["entities"]
            elif "parse_mode" in kw:
                cap["parse_mode"] = kw["parse_mode"]
            fn = {"photo": BOT.send_photo, "video": BOT.send_video,
                  "animation": BOT.send_animation}.get(mtype, BOT.send_document)
            return await fn(chat_id, fid, caption=text, reply_markup=markup, **cap)
        return await BOT.send_message(chat_id, text, reply_markup=markup, **kw)
    except TelegramAPIError as e:
        logging.warning("Не удалось отправить сообщение %s: %s", chat_id, e)
        return None


async def send_key(chat_id: int, key: str, markup=None, **fmt: Any) -> Optional[Any]:
    text, kw, media = await render(key, **fmt)
    return await send_safe(chat_id, text, markup, kw, media)


async def show(cb: CallbackQuery, text: str, markup=None, kw: Optional[dict] = None) -> None:
    """Меняет текущее сообщение (одно окно вместо множества постов)."""
    kw = kw if kw is not None else {"parse_mode": "HTML"}
    try:
        await cb.message.edit_text(text, reply_markup=markup, **kw)
    except TelegramBadRequest as e:
        if "not modified" not in str(e):
            await send_safe(cb.message.chat.id, text, markup, kw)
    except TelegramAPIError:
        await send_safe(cb.message.chat.id, text, markup, kw)
    await cb.answer()


async def show_key(cb: CallbackQuery, key: str, markup=None, **fmt: Any) -> None:
    text, kw, media = await render(key, **fmt)
    if media:
        await send_safe(cb.message.chat.id, text, markup, kw, media)
        await cb.answer()
        return
    await show(cb, text, markup, kw)


async def panel(chat_id: int, state: FSMContext, text: str, markup=None, kw: Optional[dict] = None) -> None:
    """Обновляет основное окно диалога (FSM) вместо отправки новых сообщений."""
    kw = kw if kw is not None else {"parse_mode": "HTML"}
    pid = (await state.get_data()).get("panel")
    if pid:
        try:
            await BOT.edit_message_text(text, chat_id=chat_id, message_id=pid, reply_markup=markup, **kw)
            return
        except TelegramBadRequest as e:
            if "not modified" in str(e):
                return
        except TelegramAPIError:
            pass
    msg = await BOT.send_message(chat_id, text, reply_markup=markup, **kw)
    await state.update_data(panel=msg.message_id)


async def step(chat_id: int, state: FSMContext, key: str, markup, error: str = "") -> None:
    text, kw, _ = await render(key)
    if error:
        text = f"{text}\n\n❗ {error}"
        kw = {} if "entities" in kw else kw
    await panel(chat_id, state, text, markup, kw)


async def tidy(message: Message) -> None:
    try:
        await message.delete()
    except TelegramAPIError:
        pass


def make_button(label: str, cb: Optional[str] = None, url: Optional[str] = None,
                style: Optional[str] = None, icon_id: Optional[str] = None) -> InlineKeyboardButton:
    kw: dict = {"text": label}
    if cb:
        kw["callback_data"] = cb
    if url:
        kw["url"] = url
    extra: dict = {}
    if style and style != "none":
        extra["style"] = style          # Bot API 9.4+: цвет кнопки
    if icon_id:
        extra["icon_custom_emoji_id"] = icon_id  # премиум-иконка кнопки
    if extra:
        try:
            return InlineKeyboardButton(**kw, **extra)
        except Exception as e:
            logging.warning("Версия aiogram не поддерживает цвет/иконку кнопки: %s", e)
    return InlineKeyboardButton(**kw)


async def ibtn(key: str, cb: Optional[str] = None, url: Optional[str] = None) -> InlineKeyboardButton:
    """Кнопка из дизайна: текст, эмодзи, премиум-иконка и цвет берутся из настроек."""
    label, default_emoji, default_style = BUTTON_DEFS[key]
    row = await fetch_one("SELECT label, emoji, style, icon_id FROM buttons WHERE key=?", (key,))
    text = (row and row["label"]) or label
    icon = row["icon_id"] if row else None
    emoji = row["emoji"] if row and row["emoji"] is not None else default_emoji
    style = row["style"] if row and row["style"] else default_style
    if icon:
        pass  # премиум-иконка заменяет обычный эмодзи
    elif emoji:
        text = f"{emoji} {text}"
    return make_button(text, cb=cb, url=url, style=style, icon_id=icon)


def mk(*rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows if r])


async def back(cb: str = "m:menu") -> list:
    return [await ibtn("b_back", cb=cb)]


async def menu_markup(uid: int) -> InlineKeyboardMarkup:
    rows = []
    if await is_worker(uid):
        rows.append([await ibtn("b_apps", cb="w:apps"), await ibtn("b_deals", cb="w:deals")])
    else:
        rows.append([await ibtn("b_become", cb="m:become")])
    rows.append([await ibtn("b_profile", cb="m:profile"), await ibtn("b_ref", cb="m:ref")])
    rows.append([await ibtn("b_contests", cb="m:contests")])
    if await is_admin(uid):
        rows.append([await ibtn("b_admin", cb="adm:menu")])
    return mk(*rows)


# ============================================================================
# FSM СОСТОЯНИЯ
# ============================================================================
class RegState(StatesGroup):
    motivation = State()
    fio = State()
    contact = State()
    bank = State()
    requisites = State()


class AppState(StatesGroup):
    amount = State()
    percent = State()
    description = State()
    confirm = State()


class DealState(StatesGroup):
    admin_text = State()
    worker_reply = State()


class BroadcastState(StatesGroup):
    content = State()
    buttons = State()


class ContestState(StatesGroup):
    title = State()
    description = State()
    prize = State()
    metric = State()
    days = State()
    winners = State()


class WorkerAdminState(StatesGroup):
    add_id = State()
    fio = State()
    contact = State()
    percent = State()


class AdminMgmtState(StatesGroup):
    add_id = State()


class SearchState(StatesGroup):
    query = State()


class SettingsState(StatesGroup):
    value = State()
    restore_file = State()


class DesignState(StatesGroup):
    text = State()
    media = State()
    label = State()
    emoji = State()


# ============================================================================
# MIDDLEWARE
# ============================================================================
class RateLimit(BaseMiddleware):
    def __init__(self) -> None:
        self.last: dict[int, float] = {}

    async def __call__(self, handler, event, data):
        uid = event.from_user.id if isinstance(event, (Message, CallbackQuery)) and event.from_user else None
        if uid is not None:
            now = time.monotonic()
            if now - self.last.get(uid, 0) < RATE_LIMIT_SEC:
                if isinstance(event, CallbackQuery):
                    await event.answer("Слишком часто, подождите секунду")
                return None
            self.last[uid] = now
        return await handler(event, data)


class ErrorGuard(BaseMiddleware):
    async def __call__(self, handler, event, data):
        try:
            return await handler(event, data)
        except TelegramAPIError as e:
            logging.warning("Telegram API ошибка: %s", e)
        except Exception:
            logging.exception("Необработанная ошибка в обработчике")
        return None


router = Router()


# ============================================================================
# ОБЩИЕ КОМАНДЫ И МЕНЮ
# ============================================================================
@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext) -> None:
    await state.clear()
    ref_from = None
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) == 2:
        row = await fetch_one("SELECT tg_id FROM workers WHERE referral_code=? AND status='approved'",
                              (parts[1].strip(),))
        if row and row["tg_id"] != message.from_user.id:
            ref_from = row["tg_id"]
    u = message.from_user
    await ensure_user(u.id, u.username, u.full_name, ref_from)
    text, kw, media = await render("menu_title")
    await send_safe(message.chat.id, text, await menu_markup(u.id), kw, media)


@router.message(Command("menu"))
async def cmd_menu(message: Message, state: FSMContext) -> None:
    await state.clear()
    text, kw, media = await render("menu_title")
    await send_safe(message.chat.id, text, await menu_markup(message.from_user.id), kw, media)


@router.message(Command("help"))
async def cmd_help(message: Message) -> None:
    await message.answer(
        "<b>Справка</b>\n\n"
        "/start — главное меню\n"
        "/profile — ваш профиль\n"
        "/cancel — отменить текущее действие\n"
        "/admin — панель администратора\n\n"
        "<i>Если вы застряли в диалоге, нажмите «Отмена» или отправьте /cancel.</i>",
        parse_mode="HTML",
    )


@router.message(Command("profile"))
async def cmd_profile(message: Message, state: FSMContext) -> None:
    await state.clear()
    text, markup = await profile_view(message.from_user.id)
    await message.answer(text, reply_markup=markup, parse_mode="HTML")


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext) -> None:
    await state.clear()
    text, kw, media = await render("menu_title")
    await send_safe(message.chat.id, "Действие отменено.", None, {})
    await send_safe(message.chat.id, text, await menu_markup(message.from_user.id), kw, media)


@router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext) -> None:
    await state.clear()
    if not await is_admin(message.from_user.id):
        return await message.answer("⛔ Доступ запрещён.")
    text, kw, media = await render("admin_title")
    await send_safe(message.chat.id, text, await admin_menu_markup(message.from_user.id), kw, media)


@router.callback_query(F.data == "cancel")
async def cb_cancel(cb: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await show_key(cb, "menu_title", await menu_markup(cb.from_user.id))


@router.callback_query(F.data == "m:menu")
async def cb_menu(cb: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await show_key(cb, "menu_title", await menu_markup(cb.from_user.id))


@router.callback_query(F.data == "noop")
async def cb_noop(cb: CallbackQuery) -> None:
    await cb.answer()


@router.callback_query(F.data == "info:nolink")
async def cb_nolink(cb: CallbackQuery) -> None:
    await cb.answer("Ссылка пока не добавлена администратором", show_alert=True)


# ============================================================================
# ПРОФИЛЬ (открывается всегда)
# ============================================================================
async def profile_view(uid: int) -> tuple[str, InlineKeyboardMarkup]:
    user = await fetch_one("SELECT * FROM users WHERE tg_id=?", (uid,))
    w = await worker_row(uid)
    name = esc(w["fio"]) if w and w["fio"] else esc(user and user["full_name"])
    reg = esc(((user and user["reg_date"]) or "")[:10])
    if not w:
        status_line = "❌ <b>Вы не работник</b>\n<i>Станьте работником, чтобы брать сделки и получать вознаграждение.</i>"
    elif w["status"] == "approved":
        status_line = "✅ <b>Вы работник</b>"
    elif w["status"] == "pending":
        status_line = "⏳ <b>Анкета на рассмотрении</b>"
    elif w["status"] == "rejected":
        status_line = "⛔ <b>Анкета отклонена</b>"
    else:
        status_line = "🔒 <b>Доступ заблокирован</b>"

    accepted = completed = cancelled = 0
    total = rewards = invited = 0.0
    personal = ref = 0.0
    code = "—"
    if w:
        accepted = await scalar("SELECT COUNT(*) FROM deals WHERE worker_id=?", (uid,))
        completed = await scalar("SELECT COUNT(*) FROM deals WHERE worker_id=? AND status='completed'", (uid,))
        cancelled = await scalar("SELECT COUNT(*) FROM deals WHERE worker_id=? AND status='cancelled'", (uid,))
        total = await scalar("SELECT COALESCE(SUM(amount),0) FROM deals WHERE worker_id=? AND status='completed'", (uid,))
        rewards = await scalar("SELECT COALESCE(SUM(reward),0) FROM deals WHERE worker_id=? AND status='completed'", (uid,))
        invited = await scalar("SELECT COUNT(*) FROM workers WHERE referred_by=? AND status='approved'", (uid,))
        personal = w["percent"] or 0
        ref = w["ref_bonus"] or 0
        code = esc(w["referral_code"])

    text = (
        f"👤 <b>Профиль</b>\n\n"
        f"{status_line}\n\n"
        f"<blockquote>🆔 ID: <code>{uid}</code>\n"
        f"📛 Имя: {name}\n"
        f"📅 В боте с: {reg}</blockquote>\n\n"
        f"<b>Статистика</b>\n"
        f"📥 Принято сделок: <b>{accepted}</b>\n"
        f"✅ Завершено: <b>{completed}</b>\n"
        f"✖️ Отменено: <b>{cancelled}</b>\n"
        f"💼 Сумма выполненных: <b>{money(total)}</b>\n"
        f"💰 Начислено: <b>{money(rewards)}</b>\n\n"
        f"<b>Вознаграждение</b>\n"
        f"📈 Персональная надбавка: <b>{personal:.1f}%</b>\n"
        f"🎁 Реферальная надбавка: <b>+{ref:.1f}%</b>\n"
        f"🔗 Реферальный код: <code>{code}</code>\n"
        f"👥 Приглашено работников: <b>{invited}</b>"
    )
    rows = []
    if not w or w["status"] in ("rejected",):
        rows.append([await ibtn("b_become", cb="m:become")])
    if w and w["status"] == "approved":
        deals = await fetch_all("SELECT id, status FROM deals WHERE worker_id=? ORDER BY id DESC LIMIT 6", (uid,))
        rows += [[make_button(f"🧾 Сделка #{d['id']} · {STATUS_RU.get(d['status'], d['status'])}",
                              cb=f"d:v:{d['id']}")] for d in deals]
    rows.append(await back("m:menu"))
    return text, mk(*rows)


@router.callback_query(F.data == "m:profile")
async def cb_profile(cb: CallbackQuery) -> None:
    try:
        text, markup = await profile_view(cb.from_user.id)
        await show(cb, text, markup)
    except Exception:
        logging.exception("Ошибка при открытии профиля %s", cb.from_user.id)
        await cb.answer("Не удалось открыть профиль, попробуйте позже", show_alert=True)


@router.callback_query(F.data == "m:ref")
async def cb_ref(cb: CallbackQuery) -> None:
    w = await worker_row(cb.from_user.id)
    if not w or w["status"] != "approved":
        text = ("🔗 <b>Реферальная система</b>\n\n"
                "❌ <b>Вы не работник</b>\n<i>Программа доступна работникам. Станьте работником, "
                "чтобы получить свою ссылку.</i>")
        return await show(cb, text, mk([await ibtn("b_become", cb="m:become")], await back("m:menu")))
    bonus = await get_num("ref_bonus")
    cap = await get_num("ref_cap")
    invited = await scalar("SELECT COUNT(*) FROM workers WHERE referred_by=? AND status='approved'", (cb.from_user.id,))
    link = f"https://t.me/{BOT_USERNAME}?start={w['referral_code']}"
    text = (
        "🔗 <b>Реферальная система</b>\n\n"
        "<blockquote>Приглашайте работников и получайте надбавку к вознаграждению.</blockquote>\n\n"
        f"Ваша ссылка:\n<code>{esc(link)}</code>\n\n"
        f"За каждого приглашённого и одобренного работника: <b>+{bonus:.1f}%</b>\n"
        f"Максимум: <b>+{cap:.1f}%</b>\n\n"
        f"👥 Приглашено: <b>{invited}</b>\n"
        f"🎁 Текущая надбавка: <b>+{(w['ref_bonus'] or 0):.1f}%</b>\n\n"
        "<i>Самоприглашения и повторные регистрации не засчитываются.</i>"
    )
    await show(cb, text, mk(await back("m:menu")))


# ============================================================================
# СТАТЬ РАБОТНИКОМ: правила и условия, анкета
# ============================================================================
@router.callback_query(F.data == "m:become")
async def cb_become(cb: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    w = await worker_row(cb.from_user.id)
    if w:
        msgs = {"approved": "Вы уже работник.", "pending": "Ваша анкета на рассмотрении.",
                "rejected": "Ваша анкета была отклонена.", "blocked": "Ваш доступ заблокирован."}
        return await cb.answer(msgs.get(w["status"], "Анкета уже подана"), show_alert=True)
    rules = await get_setting("rules_url")
    terms = await get_setting("terms_url")
    rules_btn = await ibtn("b_rules", url=rules) if rules else await ibtn("b_rules", cb="info:nolink")
    terms_btn = await ibtn("b_terms", url=terms) if terms else await ibtn("b_terms", cb="info:nolink")
    markup = mk(
        [rules_btn, terms_btn],
        [await ibtn("b_accept", cb="reg:go")],
        await back("m:menu"),
    )
    await show_key(cb, "become_intro", markup)


@router.callback_query(F.data == "reg:go")
async def cb_reg_go(cb: CallbackQuery, state: FSMContext) -> None:
    if await worker_row(cb.from_user.id):
        return await cb.answer("Анкета уже подана", show_alert=True)
    await state.clear()
    await state.set_state(RegState.motivation)
    await state.update_data(panel=cb.message.message_id)
    markup = mk([await ibtn("b_cancel", cb="cancel")])
    await show_key(cb, "ask_motivation", markup)


@router.message(RegState.motivation, F.text)
async def reg_motivation(message: Message, state: FSMContext) -> None:
    await tidy(message)
    text = message.text.strip()
    cancel = mk([await ibtn("b_cancel", cb="cancel")])
    if not 10 <= len(text) <= 1000:
        return await step(message.chat.id, state, "ask_motivation", cancel, "От 10 до 1000 символов.")
    await state.update_data(motivation=text)
    await state.set_state(RegState.fio)
    await step(message.chat.id, state, "ask_fio", cancel)


@router.message(RegState.fio, F.text)
async def reg_fio(message: Message, state: FSMContext) -> None:
    await tidy(message)
    fio = " ".join(message.text.split())
    cancel = mk([await ibtn("b_cancel", cb="cancel")])
    if len(fio.split()) < 2 or len(fio) > 150:
        return await step(message.chat.id, state, "ask_fio", cancel, "Введите имя и фамилию, до 150 символов.")
    await state.update_data(fio=fio)
    await state.set_state(RegState.contact)
    await step(message.chat.id, state, "ask_contact", cancel)


@router.message(RegState.contact, F.text)
async def reg_contact(message: Message, state: FSMContext) -> None:
    await tidy(message)
    contact = message.text.strip()
    cancel = mk([await ibtn("b_cancel", cb="cancel")])
    if not 3 <= len(contact) <= 120:
        return await step(message.chat.id, state, "ask_contact", cancel, "От 3 до 120 символов.")
    await state.update_data(contact=contact)
    await state.set_state(RegState.bank)
    await step(message.chat.id, state, "ask_bank", cancel)


@router.message(RegState.bank, F.text)
async def reg_bank(message: Message, state: FSMContext) -> None:
    await tidy(message)
    bank = " ".join(message.text.split())
    cancel = mk([await ibtn("b_cancel", cb="cancel")])
    if not 2 <= len(bank) <= 60:
        return await step(message.chat.id, state, "ask_bank", cancel, "От 2 до 60 символов.")
    await state.update_data(bank=bank)
    await state.set_state(RegState.requisites)
    await step(message.chat.id, state, "ask_requisites", cancel)


@router.message(RegState.requisites, F.text)
async def reg_requisites(message: Message, state: FSMContext) -> None:
    await tidy(message)
    card = message.text.strip()
    cancel = mk([await ibtn("b_cancel", cb="cancel")])
    if not 5 <= len(card) <= 40:
        return await step(message.chat.id, state, "ask_requisites", cancel, "От 5 до 40 символов.")
    data = await state.get_data()
    bank = data.get("bank", "")
    req = f"{bank}, {card}"
    uid = message.from_user.id
    if await worker_row(uid):
        await state.clear()
        return
    user = await fetch_one("SELECT ref_from FROM users WHERE tg_id=?", (uid,))
    referred_by = user["ref_from"] if user and user["ref_from"] not in (None, uid) else None
    await execute(
        "INSERT INTO workers(tg_id, status, motivation, fio, contact, requisites, bank, card, percent, ref_bonus, "
        "referral_code, referred_by, created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (uid, "pending", data["motivation"], data["fio"], data["contact"], req, bank, card,
         await get_num("personal_bonus"), 0, random_code(), referred_by, now_s()),
    )
    await log_action(uid, "worker_applied", data["fio"])
    text, kw, _ = await render("reg_sent")
    await panel(message.chat.id, state, text, mk([await ibtn("b_home", cb="m:menu")]), kw)
    await state.clear()
    card = (f"🆕 <b>Новая анкета работника</b>\n\n"
            f"ID: <code>{uid}</code>\nФИО: {esc(data['fio'])}\nКонтакт: {esc(data['contact'])}\n"
            f"Цель: {esc(data['motivation'])}\nБанк: {esc(bank)}\nНомер: {esc(card)}\n"
            f"Приглашён по ссылке от: {esc(referred_by)}")
    markup = mk([await ibtn("b_ok_worker", cb=f"wk:ok:{uid}"), await ibtn("b_no_worker", cb=f"wk:no:{uid}")])
    for aid in await all_admin_ids():
        await send_safe(aid, card, markup)


@router.callback_query(F.data.startswith("wk:"))
async def cb_worker_decision(cb: CallbackQuery) -> None:
    if not await is_admin(cb.from_user.id):
        return await cb.answer("Нет доступа", show_alert=True)
    _, action, uid_s = cb.data.split(":")
    uid = int(uid_s)
    w = await worker_row(uid)
    if not w or w["status"] != "pending":
        return await cb.answer("Анкета уже обработана", show_alert=True)
    if action == "ok":
        await execute("UPDATE workers SET status='approved', approved_at=? WHERE tg_id=? AND status='pending'",
                      (now_s(), uid))
        text, kw, _ = await render("reg_approved")
        await send_safe(uid, text, await menu_markup(uid), kw)
        if w["referred_by"] and not w["ref_rewarded"]:
            await reward_referrer(w["referred_by"], uid)
        await log_action(cb.from_user.id, "worker_approved", str(uid))
        verdict = "✅ <b>Одобрено</b>"
    else:
        await execute("UPDATE workers SET status='rejected' WHERE tg_id=? AND status='pending'", (uid,))
        text, kw, _ = await render("reg_rejected")
        await send_safe(uid, text, None, kw)
        await log_action(cb.from_user.id, "worker_rejected", str(uid))
        verdict = "⛔ <b>Отклонено</b>"
    try:
        await cb.message.edit_text(cb.message.html_text + f"\n\n{verdict}", parse_mode="HTML")
    except TelegramAPIError:
        pass
    await cb.answer()


async def reward_referrer(referrer_id: int, new_worker_id: int) -> None:
    ref = await worker_row(referrer_id)
    if not ref or ref["status"] != "approved" or referrer_id == new_worker_id:
        return
    cap = await get_num("ref_cap")
    bonus = await get_num("ref_bonus")
    new_bonus = min((ref["ref_bonus"] or 0) + bonus, cap)
    await execute("UPDATE workers SET ref_bonus=? WHERE tg_id=?", (new_bonus, referrer_id))
    await execute("UPDATE workers SET ref_rewarded=1 WHERE tg_id=?", (new_worker_id,))
    await log_action(None, "referral_bonus", f"{referrer_id} +{bonus} за {new_worker_id}")
    await send_safe(referrer_id,
                    "🎁 <b>По вашей ссылке зарегистрировался новый работник!</b>\n\n"
                    f"Ваша реферальная надбавка теперь: <b>+{new_bonus:.1f}%</b>.")


# ============================================================================
# СДЕЛКИ: ДОСТУПНЫЕ (работник), ПРИНЯТИЕ
# ============================================================================
@router.callback_query(F.data == "w:apps")
async def cb_worker_apps(cb: CallbackQuery) -> None:
    if not await is_worker(cb.from_user.id):
        return await cb.answer("Доступно только работникам", show_alert=True)
    apps = await fetch_all("SELECT * FROM applications WHERE status='published' ORDER BY id DESC LIMIT ?",
                           (PAGE_SIZE,))
    rows = [[make_button(f"#{a['id']} · {fmt_amount(a['amount'])} · {fmt_pct(a['percent'])}%",
                         cb=f"app:v:{a['id']}")] for a in apps]
    rows.append(await back("m:menu"))
    text = ("📋 <b>Доступные сделки</b>\n\n<i>Нажмите на сделку, чтобы посмотреть условия и принять её.</i>"
            if apps else
            "📋 <b>Доступных сделок пока нет</b>\n\n<i>Как только появится новая сделка, вы получите уведомление.</i>")
    await show(cb, text, mk(*rows))


def app_card(a: dict) -> str:
    return (f"📋 <b>Сделка #{a['id']}</b>\n\n"
            f"<blockquote>💰 Сумма: <b>{fmt_amount(a['amount'])}</b>\n"
            f"🧾 Комиссия: <b>{fmt_pct(a['percent'])}%</b>\n"
            f"📝 Описание: {esc(a['description'])}</blockquote>\n\n"
            f"Статус: <b>{STATUS_RU.get(a['status'], a['status'])}</b>")


@router.callback_query(F.data.startswith("app:v:"))
async def cb_app_view(cb: CallbackQuery) -> None:
    aid = int(cb.data.split(":")[2])
    uid = cb.from_user.id
    a = await fetch_one("SELECT * FROM applications WHERE id=?", (aid,))
    if not a:
        return await cb.answer("Сделка не найдена", show_alert=True)
    is_owner = await is_admin(uid) and a["created_by"] == uid
    worker = await is_worker(uid)
    if not is_owner and not worker:
        return await cb.answer("Эта сделка недоступна", show_alert=True)
    rows = []
    if worker and a["status"] == "published":
        rows.append([await ibtn("b_take", cb=f"app:take:{aid}")])
    deal = await fetch_one("SELECT id, worker_id FROM deals WHERE application_id=?", (aid,))
    if deal and (is_owner or deal["worker_id"] == uid):
        rows.append([await ibtn("b_open_deal", cb=f"d:v:{deal['id']}")])
    rows.append(await back("adm:deals:all:0" if is_owner else "w:apps"))
    await show(cb, app_card(a), mk(*rows))


@router.callback_query(F.data.startswith("app:take:"))
async def cb_app_take(cb: CallbackQuery) -> None:
    uid = cb.from_user.id
    if not await is_worker(uid):
        return await cb.answer("Доступно только работникам", show_alert=True)
    aid = int(cb.data.split(":")[2])
    w = await worker_row(uid)
    app = await fetch_one("SELECT * FROM applications WHERE id=?", (aid,))
    if not app:
        return await cb.answer("Сделка не найдена", show_alert=True)
    percent_total = app["percent"] + (w["percent"] or 0) + (w["ref_bonus"] or 0)
    ok, deal_id, err = await take_application(aid, uid, percent_total)
    if not ok:
        return await cb.answer(err, show_alert=True)
    await log_action(uid, "application_taken", f"app={aid} deal={deal_id}")
    text, kw, _ = await render("deal_taken_worker", deal_id=deal_id, amount=fmt_amount(app["amount"]),
                               percent=fmt_pct(percent_total), desc=app["description"])
    markup = mk(
        [make_button("↩️ Ответить администратору", cb=f"d:rep:{deal_id}")],
        [await ibtn("b_open_deal", cb=f"d:v:{deal_id}")],
        await back("m:menu"),
    )
    await show(cb, text, markup, kw)
    t2, kw2, _ = await render("deal_taken_admin", deal_id=deal_id, reqs_html=req_quote(uid, w))
    await send_safe(app["created_by"], t2, mk([await ibtn("b_open_deal", cb=f"d:v:{deal_id}")]), kw2)


@router.callback_query(F.data == "w:deals")
async def cb_worker_deals(cb: CallbackQuery) -> None:
    if not await is_worker(cb.from_user.id):
        return await cb.answer("Доступно только работникам", show_alert=True)
    deals = await fetch_all("SELECT * FROM deals WHERE worker_id=? ORDER BY id DESC LIMIT 20", (cb.from_user.id,))
    rows = [[make_button(f"#{d['id']} · {fmt_amount(d['amount'])} · {STATUS_RU.get(d['status'], d['status'])}",
                         cb=f"d:v:{d['id']}")] for d in deals]
    rows.append(await back("m:menu"))
    await show(cb, "📂 <b>Мои сделки</b>" if deals else "📂 <b>У вас пока нет сделок</b>", mk(*rows))


# ============================================================================
# КАРТОЧКА СДЕЛКИ И ПЕРЕПИСКА
# ============================================================================
def req_quote(uid: int, wk: dict) -> str:
    card = wk.get("card") or wk.get("requisites")
    return (
        "<blockquote>"
        f"👤 ФИО: <b>{esc(wk.get('fio'))}</b>\n"
        f"🏦 Банк: {esc(wk.get('bank'))}\n"
        f"💳 Номер: <code>{esc(card)}</code>\n"
        f"📞 Контакт: {esc(wk.get('contact'))}\n"
        f"🆔 ID: <code>{uid}</code>"
        "</blockquote>"
    )


def deal_card(d: dict) -> str:
    return (
        f"🧾 <b>Сделка #{d['id']}</b>\n\n"
        f"<blockquote>💰 Сумма: <b>{fmt_amount(d['amount'])}</b>\n"
        f"🧾 Комиссия: <b>{fmt_pct(d['percent'])}%</b>\n"
        f"💵 Вознаграждение: <b>{money(d['reward'])}</b>\n"
        f"📝 Описание: {esc(d['description'])}</blockquote>\n\n"
        f"📌 Статус: <b>{STATUS_RU.get(d['status'], d['status'])}</b>\n"
        f"💳 Выплата: {'выплачено ✅' if d.get('paid') else 'не выплачено'}\n"
        f"🕒 Создана: {esc(d['created_at'])}"
    )


async def show_deal(cb: CallbackQuery, did: int, uid: int) -> None:
    d = await fetch_one("SELECT * FROM deals WHERE id=?", (did,))
    if not d:
        return await cb.answer("Сделка не найдена", show_alert=True)
    is_worker_of = d["worker_id"] == uid
    is_owner = d["admin_id"] == uid and await is_admin(uid)
    if not is_worker_of and not is_owner:
        return await cb.answer("Эта сделка создана другим администратором", show_alert=True)
    text = deal_card(d)
    if is_owner:
        wk = await worker_row(d["worker_id"]) or {}
        text += "\n\n<b>👷 Работник</b>\n" + req_quote(d["worker_id"], wk)
    rows = []
    if is_owner:
        rows.append([await ibtn("b_msg", cb=f"d:msg:{did}"), await ibtn("b_history", cb=f"d:h:{did}")])
        rows.append([make_button("▶️ В работу", cb=f"dl:st:{did}:active"),
                     make_button("⏸ На паузу", cb=f"dl:st:{did}:on_hold")])
        rows.append([make_button("✅ Завершить", cb=f"dl:st:{did}:completed"),
                     make_button("✖️ Отменить", cb=f"dl:st:{did}:cancelled")])
        rows.append([make_button("💰 Отметить выплату", cb=f"dl:pay:{did}")])
        rows.append(await back("adm:deals:all:0"))
    else:
        rows.append([await ibtn("b_reply", cb=f"d:rep:{did}"), await ibtn("b_history", cb=f"d:h:{did}")])
        rows.append(await back("w:deals"))
    hist = await fetch_all("SELECT * FROM deal_history WHERE deal_id=? ORDER BY id DESC LIMIT 5", (did,))
    if hist:
        text += "\n\n<b>История:</b>\n" + "\n".join(f"• {esc(h['ts'])} — {esc(h['details'])}" for h in hist)
    await show(cb, text, mk(*rows))


@router.callback_query(F.data.startswith("d:v:"))
async def cb_deal_view(cb: CallbackQuery) -> None:
    await show_deal(cb, int(cb.data.split(":")[2]), cb.from_user.id)


@router.callback_query(F.data.startswith("d:h:"))
async def cb_deal_history(cb: CallbackQuery) -> None:
    did = int(cb.data.split(":")[2])
    uid = cb.from_user.id
    d = await fetch_one("SELECT * FROM deals WHERE id=?", (did,))
    if not d or (d["worker_id"] != uid and not (d["admin_id"] == uid and await is_admin(uid))):
        return await cb.answer("Сделка недоступна", show_alert=True)
    msgs = await fetch_all("SELECT * FROM messages WHERE deal_id=? ORDER BY id DESC LIMIT 10", (did,))
    if msgs:
        lines = []
        for m in reversed(msgs):
            who = "👷 Работник" if m["sender"] == d["worker_id"] else "🛡 Администратор"
            lines.append(f"<b>{who}</b> · <i>{esc((m['ts'] or '')[5:16])}</i>\n"
                         f"<blockquote>{esc((m['text'] or '')[:200])}</blockquote>")
        text = f"💬 <b>Переписка по сделке #{did}</b>\n\n" + "\n".join(lines)
    else:
        text = f"💬 <b>Переписка по сделке #{did}</b>\n\n<i>Сообщений пока нет.</i>"
    rows = []
    if d["worker_id"] == uid:
        rows.append([await ibtn("b_reply", cb=f"d:rep:{did}")])
    else:
        rows.append([await ibtn("b_msg", cb=f"d:msg:{did}")])
    rows.append(await back(f"d:v:{did}"))
    await show(cb, text, mk(*rows))


@router.callback_query(F.data.startswith("d:msg:"))
async def cb_admin_write(cb: CallbackQuery, state: FSMContext) -> None:
    did = int(cb.data.split(":")[2])
    d = await fetch_one("SELECT * FROM deals WHERE id=?", (did,))
    if not d or d["admin_id"] != cb.from_user.id or not await is_admin(cb.from_user.id):
        return await cb.answer("Эта сделка недоступна", show_alert=True)
    await state.clear()
    await state.set_state(DealState.admin_text)
    await state.update_data(deal_id=did, panel=cb.message.message_id)
    await show(cb, f"✉️ <b>Сообщение работнику по сделке #{did}</b>\n\n"
                   "<i>Напишите текст. Он придёт работнику с кнопкой «Ответить».</i>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(DealState.admin_text, F.text)
async def admin_text_send(message: Message, state: FSMContext) -> None:
    await tidy(message)
    data = await state.get_data()
    did = data["deal_id"]
    d = await fetch_one("SELECT * FROM deals WHERE id=?", (did,))
    if not d or d["admin_id"] != message.from_user.id:
        await state.clear()
        return
    await execute("INSERT INTO messages(deal_id, sender, receiver, text, ts) VALUES(?,?,?,?,?)",
                  (did, message.from_user.id, d["worker_id"], message.text, now_s()))
    await log_action(message.from_user.id, "deal_message", str(did))
    text, kw, _ = await render("deal_message_worker", deal_id=did, text=message.text)
    sent = await send_safe(d["worker_id"], text, mk([await ibtn("b_reply", cb=f"d:rep:{did}")]), kw)
    result = "✅ <b>Сообщение отправлено работнику.</b>" if sent else "⚠️ <b>Не удалось доставить сообщение работнику.</b>"
    await panel(message.chat.id, state, result, mk([await ibtn("b_back", cb=f"d:v:{did}")]))
    await state.clear()


@router.callback_query(F.data.startswith("d:rep:"))
async def cb_worker_reply(cb: CallbackQuery, state: FSMContext) -> None:
    did = int(cb.data.split(":")[2])
    d = await fetch_one("SELECT * FROM deals WHERE id=?", (did,))
    if not d or d["worker_id"] != cb.from_user.id:
        return await cb.answer("Сделка недоступна", show_alert=True)
    await state.clear()
    await state.set_state(DealState.worker_reply)
    await state.update_data(deal_id=did, panel=cb.message.message_id)
    await show(cb, f"↩️ <b>Ответ администратору по сделке #{did}</b>\n\n"
                   "<i>Напишите текст. Он придёт администратору, который создал сделку.</i>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(DealState.worker_reply, F.text)
async def worker_text_send(message: Message, state: FSMContext) -> None:
    await tidy(message)
    did = (await state.get_data())["deal_id"]
    d = await fetch_one("SELECT * FROM deals WHERE id=? AND worker_id=?", (did, message.from_user.id))
    if not d:
        await state.clear()
        return
    target = d["admin_id"] or MAIN_ADMIN_ID
    await execute("INSERT INTO messages(deal_id, sender, receiver, text, ts) VALUES(?,?,?,?,?)",
                  (did, message.from_user.id, target, message.text, now_s()))
    w = await worker_row(message.from_user.id)
    text, kw, _ = await render("deal_reply_admin", deal_id=did, fio=(w and w["fio"]) or message.from_user.id,
                               text=message.text)
    sent = await send_safe(target, text, mk([await ibtn("b_msg", cb=f"d:msg:{did}")]), kw)
    result = "✅ <b>Ответ отправлен администратору.</b>" if sent else "⚠️ <b>Не удалось отправить ответ.</b>"
    await panel(message.chat.id, state, result, mk([await ibtn("b_back", cb=f"d:v:{did}")]))
    await state.clear()


@router.callback_query(F.data.startswith("dl:st:"))
async def cb_deal_status(cb: CallbackQuery) -> None:
    _, _, did_s, new_status = cb.data.split(":")
    did = int(did_s)
    d = await fetch_one("SELECT * FROM deals WHERE id=?", (did,))
    if not d or d["admin_id"] != cb.from_user.id or not await is_admin(cb.from_user.id):
        return await cb.answer("Эта сделка недоступна", show_alert=True)
    ok, msg = await change_deal_status(did, new_status, cb.from_user.id)
    if not ok:
        return await cb.answer(msg, show_alert=True)
    await cb.answer("Статус обновлён")
    await show_deal(cb, did, cb.from_user.id)


async def change_deal_status(did: int, new_status: str, actor: int) -> tuple[bool, str]:
    if new_status not in ("active", "on_hold", "completed", "cancelled"):
        return False, "Недопустимый статус"
    d = await fetch_one("SELECT * FROM deals WHERE id=?", (did,))
    if not d:
        return False, "Сделка не найдена"
    if d["status"] == new_status:
        return False, "Сделка уже в этом статусе"
    if d["status"] == "completed":
        return False, "Завершённую сделку нельзя изменить"
    if d["status"] == "cancelled" and new_status != "active":
        return False, "Отменённую сделку можно только вернуть в работу"
    completed_at = now_s() if new_status == "completed" else None
    rc, _ = await execute(
        "UPDATE deals SET status=?, updated_at=?, completed_at=COALESCE(?, completed_at) WHERE id=? AND status=?",
        (new_status, now_s(), completed_at, did, d["status"]),
    )
    if rc == 0:
        return False, "Статус уже изменён"
    await deal_history(did, actor, "status", f"{STATUS_RU.get(d['status'])} → {STATUS_RU.get(new_status)}")
    await log_action(actor, "deal_status", f"deal={did} {d['status']}→{new_status}")
    await send_key(d["worker_id"], "deal_status_notice", deal_id=did, status=STATUS_RU.get(new_status))
    return True, "Статус обновлён"


@router.callback_query(F.data.startswith("dl:pay:"))
async def cb_deal_pay(cb: CallbackQuery) -> None:
    did = int(cb.data.split(":")[2])
    d = await fetch_one("SELECT * FROM deals WHERE id=?", (did,))
    if not d or d["admin_id"] != cb.from_user.id or not await is_admin(cb.from_user.id):
        return await cb.answer("Эта сделка недоступна", show_alert=True)
    if d["status"] != "completed":
        return await cb.answer("Выплата доступна только для завершённых сделок", show_alert=True)
    new_paid = 0 if d["paid"] else 1
    await execute("UPDATE deals SET paid=? WHERE id=?", (new_paid, did))
    await deal_history(did, cb.from_user.id, "payout", "Выплата отмечена" if new_paid else "Отметка снята")
    await log_action(cb.from_user.id, "payout_toggle", f"deal={did} paid={new_paid}")
    await show_deal(cb, did, cb.from_user.id)


# ============================================================================
# АДМИН-ПАНЕЛЬ
# ============================================================================
ADMIN_SECTIONS = [
    ("Создать сделку", "adm:new"), ("Все сделки", "adm:deals:all:0"),
    ("Крупные сделки", "adm:big"), ("Статистика", "adm:stats"),
    ("Топ работников", "adm:top"), ("Конкурсы и призы", "adm:ct"),
    ("Рассылка", "adm:bc"), ("Дизайн бота", "adm:design"),
    ("Управление работниками", "adm:workers"), ("Управление администраторами", "adm:admins"),
    ("Финансовый учёт", "adm:fin"), ("Журнал действий", "adm:logs"),
    ("Настройки", "adm:set"),
]


async def admin_menu_markup(uid: Optional[int] = None) -> InlineKeyboardMarkup:
    show_team = uid is None or is_manager(uid)
    team_row = [make_button("🛡 Администраторы", cb="adm:admins", style="primary")] if show_team else []
    rows = [
        [make_button("➕ Создать сделку", cb="adm:new", style="success"),
         make_button("🧾 Все сделки", cb="adm:deals:all:0", style="primary")],
        [make_button("📊 Статистика", cb="adm:stats", style="primary"),
         make_button("💎 Крупные сделки", cb="adm:big", style="primary")],
        [make_button("📣 Рассылка", cb="adm:bc", style="primary"),
         make_button("🏆 Конкурсы", cb="adm:ct", style="primary")],
        [make_button("👷 Работники", cb="adm:workers", style="success")] + team_row,
        [make_button("💼 Финансы", cb="adm:fin"), make_button("🏅 Топ работников", cb="adm:top")],
        [make_button("🎨 Дизайн бота", cb="adm:design"), make_button("⚙️ Настройки", cb="adm:set")],
        [make_button("📜 Журнал действий", cb="adm:logs")],
        [make_button("🏠 В главное меню", cb="m:menu")],
    ]
    return mk(*rows)


async def need_admin(cb: CallbackQuery) -> bool:
    if not await is_admin(cb.from_user.id):
        await cb.answer("⛔ Нет доступа", show_alert=True)
        return False
    return True


@router.callback_query(F.data == "adm:menu")
async def cb_admin_menu(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await state.clear()
    await show_key(cb, "admin_title", await admin_menu_markup(cb.from_user.id))


# --- Создание сделки ---------------------------------------------------------------
@router.callback_query(F.data == "adm:new")
async def cb_new_app(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await state.clear()
    await state.set_state(AppState.amount)
    await state.update_data(panel=cb.message.message_id)
    await show(cb, "💰 <b>Новая сделка · шаг 1</b>\n\n<blockquote>Введите сумму сделки, например <b>1500</b>.</blockquote>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(AppState.amount, F.text)
async def app_amount(message: Message, state: FSMContext) -> None:
    await tidy(message)
    cancel = mk([await ibtn("b_cancel", cb="cancel")])
    try:
        amount = float(message.text.replace(" ", "").replace(",", "."))
        if not 0 < amount < 1e12:
            raise ValueError
    except ValueError:
        return await panel(message.chat.id, state,
                           "💰 <b>Новая сделка · шаг 1</b>\n\n❗ Введите положительное число, например 1500.", cancel)
    await state.update_data(amount=amount)
    await state.set_state(AppState.percent)
    default = await get_setting("app_percent_default")
    await panel(message.chat.id, state,
                "📈 <b>Новая сделка · шаг 2</b>\n\n<blockquote>Комиссия исполнителя в процентах, от 0.1 до 100.</blockquote>\n\n"
                f"<i>Если пропустить, будет {fmt_pct(default)}%.</i>",
                mk([make_button(f"⏭ Пропустить ({fmt_pct(default)}%)", cb="ap:skip_pct")],
                   [await ibtn("b_cancel", cb="cancel")]))


@router.message(AppState.percent, F.text)
async def app_percent(message: Message, state: FSMContext) -> None:
    await tidy(message)
    try:
        pct = float(message.text.replace(",", "."))
        if not 0.1 <= pct <= 100:
            raise ValueError
    except ValueError:
        return await panel(message.chat.id, state,
                           "📈 <b>Новая сделка · шаг 2</b>\n\n❗ Процент — число от 0.1 до 100.",
                           mk([await ibtn("b_cancel", cb="cancel")]))
    await state.update_data(percent=pct)
    await _ask_description(message.chat.id, state)


@router.callback_query(AppState.percent, F.data == "ap:skip_pct")
async def app_skip_percent(cb: CallbackQuery, state: FSMContext) -> None:
    await state.update_data(percent=await get_num("app_percent_default") or 3.0)
    await state.update_data(panel=cb.message.message_id)
    await cb.answer()
    await _ask_description(cb.message.chat.id, state)


async def _ask_description(chat_id: int, state: FSMContext) -> None:
    await state.set_state(AppState.description)
    await panel(chat_id, state,
                "📝 <b>Новая сделка · шаг 3</b>\n\n<blockquote>Введите описание сделки.</blockquote>\n\n"
                "<i>Можно пропустить — тогда описания не будет.</i>",
                mk([await ibtn("b_skip", cb="ap:skip_desc")], [await ibtn("b_cancel", cb="cancel")]))


@router.message(AppState.description, F.text)
async def app_description(message: Message, state: FSMContext) -> None:
    await tidy(message)
    if len(message.text) > 1000:
        return await panel(message.chat.id, state,
                           "📝 <b>Новая сделка · шаг 3</b>\n\n❗ Описание до 1000 символов.",
                           mk([await ibtn("b_cancel", cb="cancel")]))
    await state.update_data(description=message.text)
    await _ask_publish(message.chat.id, state)


@router.callback_query(AppState.description, F.data == "ap:skip_desc")
async def app_skip_description(cb: CallbackQuery, state: FSMContext) -> None:
    await state.update_data(description="", panel=cb.message.message_id)
    await cb.answer()
    await _ask_publish(cb.message.chat.id, state)


async def _ask_publish(chat_id: int, state: FSMContext) -> None:
    await state.set_state(AppState.confirm)
    await panel(chat_id, state, "🚀 <b>Опубликовать сделку?</b>\n\n<i>Сделка уйдёт всем одобренным работникам.</i>",
                mk([await ibtn("b_yes", cb="ap:yes"), await ibtn("b_no", cb="ap:no")]))


@router.callback_query(AppState.confirm, F.data == "ap:no")
async def app_no(cb: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await show_key(cb, "admin_title", await admin_menu_markup(cb.from_user.id))


@router.callback_query(AppState.confirm, F.data == "ap:yes")
async def app_yes(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    data = await state.get_data()
    await state.clear()
    if "amount" not in data:
        return await cb.answer("Данные сделки потеряны, создайте заново", show_alert=True)
    _, aid = await execute(
        "INSERT INTO applications(amount, percent, description, status, created_by, created_at, updated_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (data["amount"], data["percent"], data.get("description", ""), "published",
         cb.from_user.id, now_s(), now_s()),
    )
    await log_action(cb.from_user.id, "application_published", str(aid))
    username = cb.from_user.username
    contact = f"@{username}" if username else f"ID {cb.from_user.id}"
    write_url = f"https://t.me/{username}" if username else f"tg://user?id={cb.from_user.id}"
    amount_s = fmt_amount(data["amount"])
    percent_s = fmt_pct(data["percent"])
    desc = data.get("description", "")

    workers = await fetch_all("SELECT tg_id FROM workers WHERE status='approved'")
    sent, failed = 0, 0
    for w in workers:
        markup = mk([await ibtn("b_take", cb=f"app:take:{aid}"), await ibtn("b_write", url=write_url)])
        try:
            text, kw, _ = await render("deal_broadcast", amount=amount_s, percent=percent_s,
                                       contact=contact, desc=desc)
            res = await send_safe(w["tg_id"], text, markup, kw)
            if res is None:
                failed += 1
            else:
                sent += 1
        except Exception:
            failed += 1
            logging.exception("Не удалось отправить сделку #%s работнику %s", aid, w["tg_id"])
        await asyncio.sleep(BROADCAST_DELAY)

    warn = ""
    if not workers:
        warn = ("⚠️ Нет одобренных работников, поэтому сделка никому не ушла. "
                "Одобрите анкеты в разделе «Управление работниками».")
    text, kw, _ = await render("deal_sent_admin", total=len(workers), sent=sent, failed=failed, warn=warn)
    await show(cb, text, mk([make_button(f"📂 Открыть сделку #{aid}", cb=f"app:v:{aid}")],
                            [await ibtn("b_back", cb="adm:menu")]), kw)


# --- Все сделки (только свои) ---------------------------------------------------------
FILTER_SQL = {
    "all": "",
    "pub": " AND a.status='published'",
    "work": " AND d.status IN ('active','on_hold')",
    "done": " AND d.status='completed'",
    "canc": " AND d.status='cancelled'",
}
FILTER_TITLES = [("all", "Все"), ("pub", "Опубликованные"), ("work", "В работе"),
                 ("done", "Завершённые"), ("canc", "Отменённые")]


@router.callback_query(F.data.startswith("adm:deals:"))
async def cb_all_deals(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    _, _, flt, page_s = cb.data.split(":")
    page = int(page_s)
    cond = FILTER_SQL.get(flt, "")
    base = ("FROM applications a LEFT JOIN deals d ON d.application_id = a.id "
            f"WHERE a.created_by=?{cond}")
    total = await scalar(f"SELECT COUNT(*) {base}", (cb.from_user.id,))
    items = await fetch_all(
        f"SELECT a.id, a.amount, a.status AS app_status, d.id AS deal_id, d.status AS deal_status {base} "
        "ORDER BY a.id DESC LIMIT ? OFFSET ?",
        (cb.from_user.id, PAGE_SIZE, page * PAGE_SIZE),
    )
    rows = []
    for it in items:
        if it["deal_id"]:
            label = f"#{it['deal_id']} · {fmt_amount(it['amount'])} · {STATUS_RU.get(it['deal_status'], '')}"
            rows.append([make_button(label, cb=f"d:v:{it['deal_id']}")])
        else:
            label = f"📣 #{it['id']} · {fmt_amount(it['amount'])} · {STATUS_RU.get(it['app_status'], '')}"
            rows.append([make_button(label, cb=f"app:v:{it['id']}")])
    nav = []
    if page > 0:
        nav.append(make_button("◀️", cb=f"adm:deals:{flt}:{page - 1}"))
    if (page + 1) * PAGE_SIZE < total:
        nav.append(make_button("▶️", cb=f"adm:deals:{flt}:{page + 1}"))
    if nav:
        rows.append(nav)
    filter_btns = [make_button(("• " if flt == k else "") + t, cb=f"adm:deals:{k}:0") for k, t in FILTER_TITLES]
    rows.insert(0, filter_btns[:3])
    rows.insert(1, filter_btns[3:])
    rows.append(await back("adm:menu"))
    await show(cb, f"📚 <b>Все сделки</b> · ваших: {total}", mk(*rows))


@router.callback_query(F.data == "adm:big")
async def cb_big(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    items = await fetch_all("SELECT * FROM deals WHERE admin_id=? AND status!='cancelled' ORDER BY amount DESC LIMIT 10",
                            (cb.from_user.id,))
    rows = [[make_button(f"#{d['id']} · {fmt_amount(d['amount'])} · {STATUS_RU.get(d['status'])}", cb=f"d:v:{d['id']}")]
            for d in items]
    rows.append(await back("adm:menu"))
    await show(cb, "💎 <b>Крупные сделки</b>" if items else "Ваших сделок пока нет.", mk(*rows))


# --- Статистика и топ ----------------------------------------------------------------
PERIODS = {"today": "Сегодня", "week": "Неделя", "month": "Месяц", "all": "Всё время"}


def period_since(p: str) -> Optional[str]:
    now = datetime.now(timezone(timedelta(hours=TZ_OFFSET_HOURS))).replace(tzinfo=None)
    if p == "today":
        return now.replace(hour=0, minute=0, second=0, microsecond=0).isoformat(timespec="seconds")
    if p == "week":
        return (now - timedelta(days=7)).isoformat(timespec="seconds")
    if p == "month":
        return (now - timedelta(days=30)).isoformat(timespec="seconds")
    return None


async def stats_block(p: str) -> str:
    s = period_since(p)
    par = (s,) if s else ()
    w_and = lambda col: f" AND {col} >= ?" if s else ""
    w_where = lambda col: f" WHERE {col} >= ?" if s else ""
    users = await scalar(f"SELECT COUNT(*) FROM users{w_where('reg_date')}", par)
    workers_all = await scalar("SELECT COUNT(*) FROM workers WHERE status='approved'")
    new_workers = await scalar(f"SELECT COUNT(*) FROM workers WHERE status='approved'{w_and('approved_at')}", par)
    active_workers = await scalar("SELECT COUNT(DISTINCT worker_id) FROM deals WHERE updated_at >= ?",
                                  (period_since("month") or "2000-01-01",))
    apps_created = await scalar(f"SELECT COUNT(*) FROM applications{w_where('created_at')}", par)
    apps_taken = await scalar(f"SELECT COUNT(*) FROM applications WHERE status='taken'{w_and('updated_at')}", par)
    pending = await scalar("SELECT COUNT(*) FROM workers WHERE status='pending'")
    completed = await scalar(f"SELECT COUNT(*) FROM deals WHERE status='completed'{w_and('completed_at')}", par)
    cancelled = await scalar(f"SELECT COUNT(*) FROM deals WHERE status='cancelled'{w_and('updated_at')}", par)
    active = await scalar("SELECT COUNT(*) FROM deals WHERE status IN ('active','on_hold')")
    total_amount = await scalar(f"SELECT COALESCE(SUM(amount),0) FROM deals WHERE status='completed'{w_and('completed_at')}", par)
    rewards = await scalar(f"SELECT COALESCE(SUM(reward),0) FROM deals WHERE status='completed'{w_and('completed_at')}", par)
    avg = (total_amount / completed) if completed else 0
    return (
        f"<b>{PERIODS[p]}</b>\n"
        f"👤 Пользователи: {users} · 👷 Работники: {workers_all} · 🟢 Активные (30 дн.): {active_workers} · "
        f"🆕 Новые: {new_workers}\n"
        f"📝 Сделок создано: {apps_created} · Принято: {apps_taken} · Анкет на рассмотрении: {pending}\n"
        f"✅ Завершено: {completed} · ✖️ Отменено: {cancelled} · ⏳ Активных: {active}\n"
        f"💼 Сумма сделок: {money(total_amount)}\n"
        f"💰 Вознаграждения: {money(rewards)} · Средний чек: {money(avg)}\n"
    )


@router.callback_query(F.data == "adm:stats")
async def cb_stats(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    blocks = [await stats_block(p) for p in PERIODS]
    await show(cb, "📊 <b>Статистика</b>\n\n" + "\n".join(blocks), mk(await back("adm:menu")))


@router.callback_query(F.data == "adm:top")
async def cb_top(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    lines = []
    for title, sql, is_count in [
        ("По завершённым сделкам",
         "SELECT worker_id AS uid, COUNT(*) AS v FROM deals WHERE status='completed' GROUP BY worker_id ORDER BY v DESC LIMIT 5", True),
        ("По сумме сделок",
         "SELECT worker_id AS uid, SUM(amount) AS v FROM deals WHERE status='completed' GROUP BY worker_id ORDER BY v DESC LIMIT 5", False),
        ("По вознаграждениям",
         "SELECT worker_id AS uid, SUM(reward) AS v FROM deals WHERE status='completed' GROUP BY worker_id ORDER BY v DESC LIMIT 5", False),
    ]:
        rows = await fetch_all(sql)
        lines.append(f"<b>{title}</b>")
        for i, r in enumerate(rows, 1):
            w = await worker_row(r["uid"])
            name = esc(w["fio"]) if w else str(r["uid"])
            val = str(int(r["v"])) if is_count else money(r["v"])
            lines.append(f"{i}. {name} — {val}")
        if not rows:
            lines.append("—")
        lines.append("")
    await show(cb, "🏅 <b>Топ работников</b>\n\n" + "\n".join(lines), mk(await back("adm:menu")))


# --- Конкурсы (админ) ----------------------------------------------------------------
@router.callback_query(F.data == "adm:ct")
async def cb_ct_admin(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    items = await fetch_all("SELECT * FROM contests ORDER BY id DESC LIMIT 15")
    rows = [[make_button(f"{'🟢' if c['status'] == 'active' else '🏁'} {c['title'][:40]}", cb=f"adm:ctv:{c['id']}")]
            for c in items]
    rows.append([make_button("➕ Создать конкурс", cb="adm:ctnew")])
    rows.append(await back("adm:menu"))
    await show(cb, "🏆 <b>Конкурсы и призы</b>", mk(*rows))


@router.callback_query(F.data.startswith("adm:ctv:"))
async def cb_ct_view(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    cid = int(cb.data.split(":")[2])
    c = await fetch_one("SELECT * FROM contests WHERE id=?", (cid,))
    if not c:
        return await cb.answer("Не найден", show_alert=True)
    rank = await contest_rank(c)
    text = (f"🏆 <b>{esc(c['title'])}</b>\n{esc(c['description'])}\nПриз: {esc(c['prize'])}\n"
            f"Критерий: {METRIC_RU.get(c['metric'])}\nПериод: {c['starts_at'][:10]} — {c['ends_at'][:10]}\n"
            f"Победителей: {c['winners']}\nСтатус: {STATUS_RU.get(c['status'], c['status'])}\n\n<b>Рейтинг:</b>\n")
    for i, (uid, v) in enumerate(rank[:10], 1):
        text += f"{i}. ID {uid} — {fmt_metric(c['metric'], v)}\n"
    rows = []
    if c["status"] == "active":
        rows.append([make_button("🏁 Завершить сейчас", cb=f"adm:ctend:{cid}")])
    rows.append(await back("adm:ct"))
    await show(cb, text, mk(*rows))


@router.callback_query(F.data.startswith("adm:ctend:"))
async def cb_ct_end(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    cid = int(cb.data.split(":")[2])
    c = await fetch_one("SELECT * FROM contests WHERE id=? AND status='active'", (cid,))
    if not c:
        return await cb.answer("Конкурс уже завершён", show_alert=True)
    await finish_contest(c)
    await cb.answer("Конкурс завершён")


@router.callback_query(F.data == "adm:ctnew")
async def cb_ct_new(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await state.clear()
    await state.set_state(ContestState.title)
    await state.update_data(panel=cb.message.message_id)
    await show(cb, "🏆 <b>Новый конкурс · шаг 1 из 6</b>\n\n<blockquote>Введите название конкурса.</blockquote>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(ContestState.title, F.text)
async def ct_title(message: Message, state: FSMContext) -> None:
    await tidy(message)
    await state.update_data(title=message.text[:100])
    await state.set_state(ContestState.description)
    await panel(message.chat.id, state, "🏆 <b>Шаг 2 из 6</b>\n\n<blockquote>Введите описание и условия участия.</blockquote>",
                mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(ContestState.description, F.text)
async def ct_desc(message: Message, state: FSMContext) -> None:
    await tidy(message)
    await state.update_data(description=message.text[:800])
    await state.set_state(ContestState.prize)
    await panel(message.chat.id, state, "🏆 <b>Шаг 3 из 6</b>\n\n<blockquote>Опишите приз.</blockquote>",
                mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(ContestState.prize, F.text)
async def ct_prize(message: Message, state: FSMContext) -> None:
    await tidy(message)
    await state.update_data(prize=message.text[:200])
    await state.set_state(ContestState.metric)
    await panel(message.chat.id, state, "🏆 <b>Шаг 4 из 6</b>\n\n<blockquote>Выберите критерий победы.</blockquote>", mk(
        [make_button("Количество завершённых сделок", cb="cm:deals")],
        [make_button("Сумма завершённых сделок", cb="cm:amount")],
        [make_button("Количество принятых сделок", cb="cm:apps")],
        [await ibtn("b_cancel", cb="cancel")],
    ))


@router.callback_query(ContestState.metric, F.data.startswith("cm:"))
async def ct_metric(cb: CallbackQuery, state: FSMContext) -> None:
    await state.update_data(metric=cb.data.split(":")[1], panel=cb.message.message_id)
    await state.set_state(ContestState.days)
    await show(cb, "🏆 <b>Шаг 5 из 6</b>\n\n<blockquote>Сколько дней длится конкурс? Число от 1 до 365.</blockquote>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(ContestState.days, F.text)
async def ct_days(message: Message, state: FSMContext) -> None:
    await tidy(message)
    if not message.text.isdigit() or not 1 <= int(message.text) <= 365:
        return await panel(message.chat.id, state, "🏆 <b>Шаг 5 из 6</b>\n\n❗ Введите число дней от 1 до 365.",
                           mk([await ibtn("b_cancel", cb="cancel")]))
    await state.update_data(days=int(message.text))
    await state.set_state(ContestState.winners)
    await panel(message.chat.id, state, "🏆 <b>Шаг 6 из 6</b>\n\n<blockquote>Сколько будет победителей? От 1 до 10.</blockquote>",
                mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(ContestState.winners, F.text)
async def ct_winners(message: Message, state: FSMContext) -> None:
    await tidy(message)
    if not message.text.isdigit() or not 1 <= int(message.text) <= 10:
        return await panel(message.chat.id, state, "🏆 <b>Шаг 6 из 6</b>\n\n❗ Введите число от 1 до 10.",
                           mk([await ibtn("b_cancel", cb="cancel")]))
    d = await state.get_data()
    start = now_s()
    end = (datetime.fromisoformat(start) + timedelta(days=d["days"])).isoformat(timespec="seconds")
    _, cid = await execute(
        "INSERT INTO contests(title, description, prize, metric, starts_at, ends_at, winners, status, created_by) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        (d["title"], d["description"], d["prize"], d["metric"], start, end, int(message.text), "active",
         message.from_user.id),
    )
    await log_action(message.from_user.id, "contest_created", str(cid))
    await state.clear()
    await panel(message.chat.id, state, f"✅ Конкурс «{esc(d['title'])}» создан.", mk(await back("adm:ct")))
    for w in await fetch_all("SELECT tg_id FROM workers WHERE status='approved'"):
        await send_key(w["tg_id"], "contest_announce", title=d["title"],
                       description=d["description"], prize=d["prize"])
        await asyncio.sleep(BROADCAST_DELAY)


async def contest_rank(c: dict) -> list[tuple[int, float]]:
    since, until = c["starts_at"], c["ends_at"]
    if c["metric"] == "amount":
        sql = ("SELECT worker_id AS uid, COALESCE(SUM(amount),0) AS v FROM deals WHERE status='completed' "
               "AND completed_at BETWEEN ? AND ? GROUP BY worker_id ORDER BY v DESC")
    elif c["metric"] == "apps":
        sql = ("SELECT worker_id AS uid, COUNT(*) AS v FROM deals WHERE created_at BETWEEN ? AND ? "
               "GROUP BY worker_id ORDER BY v DESC")
    else:
        sql = ("SELECT worker_id AS uid, COUNT(*) AS v FROM deals WHERE status='completed' "
               "AND completed_at BETWEEN ? AND ? GROUP BY worker_id ORDER BY v DESC")
    rows = await fetch_all(sql, (since, until))
    return [(r["uid"], float(r["v"])) for r in rows]


def fmt_metric(metric: str, value: float) -> str:
    return money(value) if metric == "amount" else str(int(value))


async def finish_expired_contests() -> None:
    for c in await fetch_all("SELECT * FROM contests WHERE status='active' AND ends_at < ?", (now_s(),)):
        await finish_contest(c)


async def finish_contest(c: dict) -> None:
    rc, _ = await execute("UPDATE contests SET status='finished' WHERE id=? AND status='active'", (c["id"],))
    if rc == 0:
        return
    rank = await contest_rank(c)
    await set_setting(f"contest_res:{c['id']}", json.dumps(rank[: max(c["winners"], 10)]))
    await log_action(None, "contest_finished", str(c["id"]))
    for place, (uid, _) in enumerate(rank[: c["winners"]], 1):
        await send_safe(uid, f"🏆 <b>Поздравляем!</b> Вы заняли {place} место в конкурсе «{esc(c['title'])}».\n\n"
                             f"🎁 Приз: <b>{esc(c['prize'])}</b>")
        await asyncio.sleep(BROADCAST_DELAY)
    for aid in await all_admin_ids():
        await send_safe(aid, f"🏁 Конкурс «{esc(c['title'])}» завершён. Победителей: {min(c['winners'], len(rank))}.")


@router.callback_query(F.data == "m:contests")
async def cb_contests(cb: CallbackQuery) -> None:
    await finish_expired_contests()
    active = await fetch_all("SELECT * FROM contests WHERE status='active' ORDER BY id DESC LIMIT 10")
    finished = await fetch_all("SELECT * FROM contests WHERE status='finished' ORDER BY id DESC LIMIT 5")
    rows = [[make_button(f"🟢 {c['title'][:45]}", cb=f"c:v:{c['id']}")] for c in active]
    rows += [[make_button(f"🏁 {c['title'][:45]}", cb=f"c:v:{c['id']}")] for c in finished]
    rows.append(await back("m:menu"))
    text = ("🏆 <b>Конкурсы и призы</b>\n\n<i>Выберите конкурс, чтобы увидеть условия, призы и рейтинг.</i>"
            if (active or finished) else
            "🏆 <b>Конкурсы и призы</b>\n\n<i>Сейчас активных конкурсов нет. Загляните позже.</i>")
    await show(cb, text, mk(*rows))


@router.callback_query(F.data.startswith("c:v:"))
async def cb_contest_view(cb: CallbackQuery) -> None:
    cid = int(cb.data.split(":")[2])
    c = await fetch_one("SELECT * FROM contests WHERE id=?", (cid,))
    if not c:
        return await cb.answer("Конкурс не найден", show_alert=True)
    text = (f"🏆 <b>{esc(c['title'])}</b>\n\n<blockquote>{esc(c['description'])}</blockquote>\n\n"
            f"🎁 Приз: <b>{esc(c['prize'])}</b>\n"
            f"📊 Критерий: {METRIC_RU.get(c['metric'], c['metric'])}\n"
            f"🥇 Победителей: {c['winners']}\n"
            f"📅 Период: {c['starts_at'][:10]} — {c['ends_at'][:10]}\n"
            f"Статус: {STATUS_RU.get(c['status'], c['status'])}")
    if c["status"] == "active":
        rank = await contest_rank(c)
        place = next((i + 1 for i, (uid, _) in enumerate(rank) if uid == cb.from_user.id), None)
        mine = next((v for uid, v in rank if uid == cb.from_user.id), 0)
        text += (f"\n\nВаше место: <b>{place or '—'}</b>\nВаш результат: "
                 f"<b>{fmt_metric(c['metric'], mine)}</b>\n\n<b>Топ-5:</b>\n")
        for i, (uid, v) in enumerate(rank[:5], 1):
            text += f"{i}. ID {uid} — {fmt_metric(c['metric'], v)}\n"
    else:
        snapshot = json.loads(await get_setting(f"contest_res:{cid}") or "[]")
        text += "\n\n<b>Результаты:</b>\n"
        for i, (uid, v) in enumerate(snapshot, 1):
            text += f"{i}. ID {uid} — {fmt_metric(c['metric'], v)}\n"
    await show(cb, text, mk(await back("m:contests")))


# ============================================================================
# РАССЫЛКА
# ============================================================================
@router.callback_query(F.data == "adm:bc")
async def cb_bc(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    await show(cb, "📣 <b>Рассылка</b>\n\n<i>Выберите, кому отправить сообщение.</i>", mk(
        [make_button("👥 Всем пользователям", cb="adm:bc:all")],
        [make_button("👷 Только работникам", cb="adm:bc:wk")],
        await back("adm:menu"),
    ))


@router.callback_query(F.data.startswith("adm:bc:"))
async def cb_bc_target(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await state.clear()
    await state.set_state(BroadcastState.content)
    await state.update_data(target=cb.data.split(":")[2], panel=cb.message.message_id)
    await show(cb, "📝 <b>Рассылка · шаг 1</b>\n\n<blockquote>Отправьте сообщение: текст с форматированием и "
                   "Premium Emoji, фото, видео или файл. Оно уйдёт в том же виде.</blockquote>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(BroadcastState.content)
async def bc_content(message: Message, state: FSMContext) -> None:
    await state.update_data(src_chat=message.chat.id, src_msg=message.message_id)
    await state.set_state(BroadcastState.buttons)
    await panel(message.chat.id, state,
                "🔘 <b>Рассылка · шаг 2</b>\n\n<blockquote>Добавьте кнопки-ссылки. Каждая строка: "
                "<code>Текст - https://ссылка</code>.</blockquote>\n<i>Отправьте «-», если кнопки не нужны.</i>",
                mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(BroadcastState.buttons, F.text)
async def bc_buttons(message: Message, state: FSMContext) -> None:
    await tidy(message)
    rows: list[list[InlineKeyboardButton]] = []
    if message.text.strip() != "-":
        for line in message.text.splitlines():
            if " - " not in line:
                continue
            label, url = line.rsplit(" - ", 1)
            if url.strip().startswith(("http://", "https://")) and label.strip():
                rows.append([make_button(label.strip()[:60], url=url.strip())])
        if not rows:
            return await panel(message.chat.id, state,
                               "🔘 <b>Рассылка · шаг 2</b>\n\n❗ Не нашёл корректных кнопок. Формат: Текст - https://ссылка, или «-».",
                               mk([await ibtn("b_cancel", cb="cancel")]))
    data = await state.get_data()
    await state.update_data(buttons=[[b.model_dump(exclude_none=True) for b in r] for r in rows])
    total = await scalar("SELECT COUNT(*) FROM users") if data["target"] == "all" else \
        await scalar("SELECT COUNT(*) FROM workers WHERE status='approved'")
    markup = mk(*rows) if rows else None
    await BOT.copy_message(message.chat.id, data["src_chat"], data["src_msg"], reply_markup=markup)
    await panel(message.chat.id, state,
                f"👀 <b>Так увидят получатели выше.</b>\n\n👥 Получателей: <b>{total}</b>\n\n<i>Отправить?</i>",
                mk([make_button("📤 Отправить", cb="bc:go")], [await ibtn("b_cancel", cb="cancel")]))


@router.callback_query(F.data == "bc:go")
async def bc_go(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    data = await state.get_data()
    await state.clear()
    if "src_msg" not in data:
        return await cb.answer("Сообщение не найдено, начните заново", show_alert=True)
    if data["target"] == "all":
        recipients = await fetch_all("SELECT tg_id FROM users")
    else:
        recipients = await fetch_all("SELECT tg_id FROM workers WHERE status='approved'")
    markup = None
    if data.get("buttons"):
        markup = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(**b) for b in r] for r in data["buttons"]])
    ok = err = 0
    await cb.answer("Рассылка запущена")
    for r in recipients:
        try:
            await BOT.copy_message(r["tg_id"], data["src_chat"], data["src_msg"], reply_markup=markup)
            ok += 1
        except TelegramAPIError:
            err += 1
        await asyncio.sleep(BROADCAST_DELAY)
    await log_action(cb.from_user.id, "broadcast", f"{data['target']} ok={ok} err={err}")
    await show(cb, f"📣 <b>Рассылка завершена</b>\n\n✅ Доставлено: {ok}\n⚠️ Ошибок: {err}\n"
                   f"👥 Всего получателей: {len(recipients)}", mk(await back("adm:menu")))


# ============================================================================
# ДИЗАЙН БОТА: тексты и кнопки
# ============================================================================
@router.callback_query(F.data == "adm:design")
async def cb_design(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    await show(cb, "🎨 <b>Дизайн бота</b>\n\n<i>Здесь меняется всё, что видит пользователь: тексты, кнопки, "
                   "эмодзи, цвета и медиа.</i>", mk(
        [make_button("📝 Тексты и сообщения", cb="adm:dtx")],
        [make_button("🔘 Кнопки", cb="adm:dbt")],
        await back("adm:menu"),
    ))


@router.callback_query(F.data == "adm:dtx")
async def cb_design_texts(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    rows = [[make_button(f"✏️ {label}", cb=f"dz:t:{k}")] for k, (label, _) in TEXT_DEFS.items()]
    rows.append(await back("adm:design"))
    await show(cb, "📝 <b>Тексты и сообщения</b>\n\nВыберите, что изменить.", mk(*rows))


@router.callback_query(F.data == "adm:dbt")
async def cb_design_buttons(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    rows = [[make_button(f"🔘 {label}", cb=f"dz:b:{k}")] for k, (label, _, _) in BUTTON_DEFS.items()]
    rows.append(await back("adm:design"))
    await show(cb, "🔘 <b>Кнопки</b>\n\nВыберите кнопку: текст, эмодзи, премиум-иконку или цвет.", mk(*rows))


@router.callback_query(F.data.startswith("dz:t:"))
async def cb_design_text(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await show(cb, f"📝 <b>{TEXT_DEFS[key][0]}</b>\n\n<i>Что изменить?</i>", mk(
        [make_button("✏️ Изменить текст", cb=f"dz:tt:{key}")],
        [make_button("🖼 Добавить медиа", cb=f"dz:tm:{key}")],
        [make_button("🗑 Убрать медиа", cb=f"dz:tr:{key}")],
        [make_button("👁 Предпросмотр", cb=f"dz:tp:{key}")],
        [make_button("↩️ Вернуть стандартный", cb=f"dz:rs:{key}")],
        await back("adm:dtx"),
    ))


@router.callback_query(F.data.startswith("dz:tt:"))
async def cb_design_text_edit(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await state.clear()
    await state.set_state(DesignState.text)
    await state.update_data(key=key, panel=cb.message.message_id)
    await show(cb, f"✏️ <b>{TEXT_DEFS[key][0]}</b>\n\n<blockquote>Отправьте новый текст. Жирный, курсив, цитаты, "
                   "ссылки и Premium Emoji сохранятся.</blockquote>\n\n"
                   "<i>В сохранённом тексте переменные вроде {amount} не подставляются.</i>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(DesignState.text)
async def design_text_save(message: Message, state: FSMContext) -> None:
    if not await is_admin(message.from_user.id):
        return await state.clear()
    if not message.text:
        return await message.answer("Отправьте текстовое сообщение.")
    data = await state.get_data()
    key = data["key"]
    ents = [{k: getattr(e, k) for k in ENTITY_KEYS if getattr(e, k, None) is not None} for e in message.entities or []]
    await execute(
        "INSERT INTO design(key, text, entities) VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET "
        "text=excluded.text, entities=excluded.entities",
        (key, message.text, json.dumps(ents, ensure_ascii=False)),
    )
    await log_action(message.from_user.id, "design_text", key)
    await tidy(message)
    await panel(message.chat.id, state, f"✅ <b>Текст сохранён:</b> {TEXT_DEFS[key][0]}",
                mk([make_button("👁 Предпросмотр", cb=f"dz:tp:{key}")], await back(f"dz:t:{key}")))
    await state.clear()


@router.callback_query(F.data.startswith("dz:tm:"))
async def cb_design_media(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await state.clear()
    await state.set_state(DesignState.media)
    await state.update_data(key=key, panel=cb.message.message_id)
    await show(cb, "🖼 <b>Добавить медиа</b>\n\n<i>Отправьте фото, видео, GIF или файл.</i>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(DesignState.media)
async def design_media_save(message: Message, state: FSMContext) -> None:
    if not await is_admin(message.from_user.id):
        return await state.clear()
    key = (await state.get_data())["key"]
    if message.photo:
        fid, mtype = message.photo[-1].file_id, "photo"
    elif message.video:
        fid, mtype = message.video.file_id, "video"
    elif message.animation:
        fid, mtype = message.animation.file_id, "animation"
    elif message.document:
        fid, mtype = message.document.file_id, "document"
    else:
        return await message.answer("Поддерживаются фото, видео, GIF и файлы.")
    row = await fetch_one("SELECT text FROM design WHERE key=?", (key,))
    await execute(
        "INSERT INTO design(key, text, entities, media_id, media_type) VALUES(?,?,?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET media_id=excluded.media_id, media_type=excluded.media_type",
        (key, row["text"] if row and row["text"] else TEXT_DEFS[key][1], "[]", fid, mtype),
    )
    await log_action(message.from_user.id, "design_media", key)
    await tidy(message)
    await panel(message.chat.id, state, "✅ <b>Медиа добавлено.</b>", mk(await back(f"dz:t:{key}")))
    await state.clear()


@router.callback_query(F.data.startswith("dz:tr:"))
async def cb_design_media_rm(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await execute("UPDATE design SET media_id=NULL, media_type=NULL WHERE key=?", (key,))
    await log_action(cb.from_user.id, "design_media_removed", key)
    await cb.answer("Медиа убрано")


@router.callback_query(F.data.startswith("dz:tp:"))
async def cb_design_preview(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    text, kw, media = await render(key, **SAMPLE)
    await send_safe(cb.from_user.id, text, None, kw, media)
    await cb.answer("Предпросмотр отправлен")


@router.callback_query(F.data.startswith("dz:rs:"))
async def cb_design_reset(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await execute("DELETE FROM design WHERE key=?", (key,))
    await log_action(cb.from_user.id, "design_reset", key)
    await cb.answer("Возвращён стандартный текст")


@router.callback_query(F.data.startswith("dz:b:"))
async def cb_design_btn(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await show(cb, f"🔘 <b>Кнопка: {BUTTON_DEFS[key][0]}</b>\n\n<i>Что изменить?</i>", mk(
        [make_button("✏️ Изменить текст", cb=f"dz:bl:{key}")],
        [make_button("😀 Изменить эмодзи (или премиум-иконку)", cb=f"dz:be:{key}")],
        [make_button("🎨 Изменить цвет", cb=f"dz:bc:{key}")],
        [make_button("👁 Предпросмотр", cb=f"dz:bp:{key}")],
        [make_button("↩️ Сбросить к стандартной", cb=f"dz:bs:{key}")],
        await back("adm:dbt"),
    ))


@router.callback_query(F.data.startswith("dz:bl:"))
async def cb_btn_label(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await state.clear()
    await state.set_state(DesignState.label)
    await state.update_data(key=key, panel=cb.message.message_id)
    await show(cb, "✏️ <b>Новый текст кнопки</b>\n\n<i>До 40 символов.</i>", mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(DesignState.label, F.text)
async def btn_label_save(message: Message, state: FSMContext) -> None:
    await tidy(message)
    key = (await state.get_data())["key"]
    if len(message.text) > 40:
        return await panel(message.chat.id, state, "✏️ <b>Новый текст кнопки</b>\n\n❗ Не длиннее 40 символов.",
                           mk([await ibtn("b_cancel", cb="cancel")]))
    await execute("INSERT INTO buttons(key, label) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET label=excluded.label",
                  (key, message.text))
    await log_action(message.from_user.id, "button_label", key)
    await panel(message.chat.id, state, "✅ <b>Название кнопки сохранено.</b>", mk(await back(f"dz:b:{key}")))
    await state.clear()


@router.callback_query(F.data.startswith("dz:be:"))
async def cb_btn_emoji(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await state.clear()
    await state.set_state(DesignState.emoji)
    await state.update_data(key=key, panel=cb.message.message_id)
    await show(cb, "😀 <b>Эмодзи кнопки</b>\n\n"
                   "<blockquote>• Обычный эмодзи — появится перед названием.\n"
                   "• Премиум-эмодзи — станет иконкой кнопки, обычный при этом пропадёт.\n"
                   "• «-» — убрать эмодзи.</blockquote>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(DesignState.emoji)
async def btn_emoji_save(message: Message, state: FSMContext) -> None:
    await tidy(message)
    key = (await state.get_data())["key"]
    custom = [e for e in (message.entities or []) if e.type == "custom_emoji" and e.custom_emoji_id]
    if message.text and message.text.strip() == "-":
        emoji, icon = "", None
    elif custom:
        emoji, icon = "", custom[0].custom_emoji_id
    elif message.text and message.text.strip():
        emoji, icon = message.text.strip()[:8], None
    else:
        return await panel(message.chat.id, state, "😀 <b>Эмодзи кнопки</b>\n\n❗ Отправьте эмодзи или «-».",
                           mk([await ibtn("b_cancel", cb="cancel")]))
    await execute(
        "INSERT INTO buttons(key, emoji, icon_id) VALUES(?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET emoji=excluded.emoji, icon_id=excluded.icon_id",
        (key, emoji, icon),
    )
    await log_action(message.from_user.id, "button_emoji", key)
    note = " Премиум-иконка установлена." if icon else ""
    await panel(message.chat.id, state, f"✅ <b>Эмодзи кнопки сохранено.</b>{note}", mk(await back(f"dz:b:{key}")))
    await state.clear()


@router.callback_query(F.data.startswith("dz:bc:"))
async def cb_btn_color(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await show(cb, f"🎨 <b>Цвет кнопки: {BUTTON_DEFS[key][0]}</b>\n\n"
                   "<i>Цвет показывается в клиентах Telegram, которые его поддерживают.</i>", mk(
        [make_button("🔵 Синий", cb=f"dz:bs2:{key}:primary")],
        [make_button("🟢 Зелёный", cb=f"dz:bs2:{key}:success")],
        [make_button("🔴 Красный", cb=f"dz:bs2:{key}:danger")],
        [make_button("⚪ Без цвета", cb=f"dz:bs2:{key}:none")],
        await back(f"dz:b:{key}"),
    ))


@router.callback_query(F.data.startswith("dz:bs2:"))
async def cb_btn_color_set(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    _, _, key, style = cb.data.split(":")
    await execute("INSERT INTO buttons(key, style) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET style=excluded.style",
                  (key, style))
    await log_action(cb.from_user.id, "button_style", f"{key}={style}")
    await cb.answer("Цвет сохранён")


@router.callback_query(F.data.startswith("dz:bp:"))
async def cb_btn_preview(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await send_safe(cb.from_user.id, "Так будет выглядеть кнопка:", mk([await ibtn(key, cb="noop")]), {})
    await cb.answer()


@router.callback_query(F.data.startswith("dz:bs:"))
async def cb_btn_reset(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    await execute("DELETE FROM buttons WHERE key=?", (key,))
    await log_action(cb.from_user.id, "button_reset", key)
    await cb.answer("Кнопка сброшена")


# ============================================================================
# УПРАВЛЕНИЕ РАБОТНИКАМИ
# ============================================================================
@router.callback_query(F.data == "adm:workers")
async def cb_workers(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    ws = await fetch_all("SELECT * FROM workers WHERE status IN ('approved','blocked') ORDER BY created_at DESC LIMIT 20")
    rows = [[make_button(f"{'🔒' if w['status'] == 'blocked' else '✅'} {str(w['fio'])[:30]} · {w['tg_id']}",
                         cb=f"adm:wv:{w['tg_id']}")] for w in ws]
    rows.append([make_button("➕ Добавить по Telegram ID", cb="adm:wadd")])
    rows.append(await back("adm:menu"))
    await show(cb, "👥 <b>Управление работниками</b>", mk(*rows))


@router.callback_query(F.data == "adm:wadd")
async def cb_worker_add(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await state.clear()
    await state.set_state(WorkerAdminState.add_id)
    await state.update_data(panel=cb.message.message_id)
    await show(cb, "➕ <b>Добавить работника</b>\n\n<i>Введите @username или Telegram ID.</i>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(WorkerAdminState.add_id, F.text)
async def worker_add_id(message: Message, state: FSMContext) -> None:
    await tidy(message)
    uid, err = await resolve_user(message.text)
    if uid is None:
        return await panel(message.chat.id, state, f"➕ <b>Добавить работника</b>\n\n❗ {err}",
                           mk([await ibtn("b_cancel", cb="cancel")]))
    if await worker_row(uid):
        await state.clear()
        return await panel(message.chat.id, state, "Этот пользователь уже есть в списке работников.",
                           mk(await back("adm:workers")))
    await execute(
        "INSERT INTO workers(tg_id, status, fio, contact, requisites, percent, ref_bonus, referral_code, created_at, "
        "approved_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
        (uid, "approved", "Не указано", "Не указано", "Не указано", await get_num("personal_bonus"), 0,
         random_code(), now_s(), now_s()),
    )
    await log_action(message.from_user.id, "worker_added_manually", str(uid))
    await send_key(uid, "reg_approved", await menu_markup(uid))
    await state.clear()
    await panel(message.chat.id, state, f"✅ Работник {uid} добавлен. ФИО и контакты можно заполнить в карточке.",
                mk([make_button("👤 Открыть карточку", cb=f"adm:wv:{uid}")]))


@router.callback_query(F.data.startswith("adm:wv:"))
async def cb_worker_view(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    uid = int(cb.data.split(":")[2])
    w = await worker_row(uid)
    if not w:
        return await cb.answer("Работник не найден", show_alert=True)
    completed = await scalar("SELECT COUNT(*) FROM deals WHERE worker_id=? AND status='completed'", (uid,))
    rewards = await scalar("SELECT COALESCE(SUM(reward),0) FROM deals WHERE worker_id=? AND status='completed'", (uid,))
    text = (f"👤 <b>Работник</b> <code>{uid}</code>\nСтатус: <b>{STATUS_RU.get(w['status'], w['status'])}</b>\n"
            f"{req_quote(uid, w)}\n"
            f"Персональная надбавка: {(w['percent'] or 0):.1f}% · Реферальная: +{(w['ref_bonus'] or 0):.1f}%\n"
            f"Завершено сделок: {completed}\nНачислено: {money(rewards)}\nМотивация: {esc(w['motivation'])}")
    rows = [
        [make_button("🔒 Заблокировать" if w["status"] == "approved" else "🔓 Разблокировать", cb=f"adm:wblk:{uid}")],
        [make_button("📈 Изменить надбавку", cb=f"adm:wpct:{uid}"), make_button("✏️ Изменить ФИО", cb=f"adm:wfio:{uid}")],
        [make_button("📞 Изменить контакт", cb=f"adm:wcon:{uid}")],
        [make_button("📂 История сделок", cb=f"adm:wdeals:{uid}")],
        [make_button("🗑 Удалить работника", cb=f"adm:wdel:{uid}")],
        await back("adm:workers"),
    ]
    await show(cb, text, mk(*rows))


@router.callback_query(F.data.startswith("adm:wdeals:"))
async def cb_worker_deals(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    uid = int(cb.data.split(":")[2])
    ds = await fetch_all("SELECT * FROM deals WHERE worker_id=? ORDER BY id DESC LIMIT 15", (uid,))
    rows = [[make_button(f"#{d['id']} · {fmt_amount(d['amount'])} · {STATUS_RU.get(d['status'])}", cb=f"d:v:{d['id']}")]
            for d in ds]
    rows.append(await back(f"adm:wv:{uid}"))
    await show(cb, f"📂 Сделки работника {uid}" if ds else "Сделок пока нет.", mk(*rows))


@router.callback_query(F.data.startswith("adm:wblk:"))
async def cb_worker_block(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    uid = int(cb.data.split(":")[2])
    w = await worker_row(uid)
    if not w:
        return await cb.answer("Не найден", show_alert=True)
    if uid in ADMIN_IDS:
        return await cb.answer("Нельзя заблокировать главного администратора", show_alert=True)
    new = "blocked" if w["status"] == "approved" else "approved"
    await execute("UPDATE workers SET status=? WHERE tg_id=?", (new, uid))
    await log_action(cb.from_user.id, "worker_block" if new == "blocked" else "worker_unblock", str(uid))
    await send_safe(uid, "🔒 <b>Ваш доступ к работе приостановлен администрацией.</b>" if new == "blocked"
                    else "🔓 <b>Ваш доступ к работе восстановлен.</b>")
    await cb.answer("Готово")


@router.callback_query(F.data.startswith("adm:wdel:"))
async def cb_worker_delete(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    uid = int(cb.data.split(":")[2])
    if uid in ADMIN_IDS:
        return await cb.answer("Нельзя удалить главного администратора", show_alert=True)
    await execute("DELETE FROM workers WHERE tg_id=?", (uid,))
    await log_action(cb.from_user.id, "worker_deleted", str(uid))
    await show(cb, f"🗑 Работник {uid} удалён. Его сделки сохранены в истории.", mk(await back("adm:workers")))


async def _ask_worker_field(cb: CallbackQuery, state: FSMContext, st: State, field: str, prompt: str) -> None:
    uid = int(cb.data.split(":")[2])
    await state.clear()
    await state.set_state(st)
    await state.update_data(uid=uid, field=field, panel=cb.message.message_id)
    await show(cb, prompt, mk([await ibtn("b_cancel", cb="cancel")]))


@router.callback_query(F.data.startswith("adm:wpct:"))
async def cb_wpct(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await _ask_worker_field(cb, state, WorkerAdminState.percent, "percent",
                            "📈 <b>Персональная надбавка</b>\n\n<i>Число от 0 до 100.</i>")


@router.callback_query(F.data.startswith("adm:wfio:"))
async def cb_wfio(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await _ask_worker_field(cb, state, WorkerAdminState.fio, "fio", "✏️ <b>Введите ФИО работника.</b>")


@router.callback_query(F.data.startswith("adm:wcon:"))
async def cb_wcon(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await _ask_worker_field(cb, state, WorkerAdminState.contact, "contact", "📞 <b>Введите контакт работника.</b>")


@router.message(WorkerAdminState.percent, F.text)
@router.message(WorkerAdminState.fio, F.text)
@router.message(WorkerAdminState.contact, F.text)
async def worker_field_save(message: Message, state: FSMContext) -> None:
    await tidy(message)
    if not await is_admin(message.from_user.id):
        return await state.clear()
    data = await state.get_data()
    uid, field = data["uid"], data["field"]
    value: Any = message.text.strip()
    error = ""
    if field == "percent":
        try:
            value = float(value.replace(",", "."))
            if not 0 <= value <= 100:
                raise ValueError
        except ValueError:
            error = "Надбавка — число от 0 до 100."
    elif field == "fio" and not 2 <= len(value) <= 150:
        error = "ФИО — от 2 до 150 символов."
    elif field == "contact" and not 3 <= len(value) <= 120:
        error = "Контакт — от 3 до 120 символов."
    if error:
        return await panel(message.chat.id, state, f"❗ {error}", mk([await ibtn("b_cancel", cb="cancel")]))
    await execute(f"UPDATE workers SET {field}=? WHERE tg_id=?", (value, uid))
    await log_action(message.from_user.id, f"worker_{field}", str(uid))
    await panel(message.chat.id, state, "✅ <b>Сохранено.</b>", mk([make_button("👤 Открыть карточку", cb=f"adm:wv:{uid}")]))
    await state.clear()


# ============================================================================
# АДМИНИСТРАТОРЫ
# ============================================================================
@router.callback_query(F.data == "adm:admins")
async def cb_admins(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    db_admins = await fetch_all("SELECT * FROM admins ORDER BY added_at")
    rows = [[make_button(f"👑 Главный: {MAIN_ADMIN_ID}", cb="noop")],
            [make_button(f"💎 Владелец: {OWNER_ID}", cb="noop")]]
    rows += [[make_button(f"⚙️ Из конфига: {a}", cb="noop")] for a in ADMIN_IDS[2:]]
    rows += [[make_button(f"🛡 {a['tg_id']} · удалить", cb=f"adm:arem:{a['tg_id']}")] for a in db_admins]
    if is_manager(cb.from_user.id):
        rows.append([make_button("➕ Добавить администратора", cb="adm:aadd")])
    rows.append(await back("adm:menu"))
    await show(cb, "🛡 <b>Администраторы</b>\n\n<i>Главного администратора и админов из конфига удалить нельзя.</i>",
               mk(*rows))


@router.callback_query(F.data == "adm:aadd")
async def cb_aadd(cb: CallbackQuery, state: FSMContext) -> None:
    if not is_manager(cb.from_user.id):
        return await cb.answer("Только владелец или главный администратор", show_alert=True)
    await state.clear()
    await state.set_state(AdminMgmtState.add_id)
    await state.update_data(panel=cb.message.message_id)
    await show(cb, "➕ <b>Новый администратор</b>\n\n<i>Введите @username или Telegram ID.</i>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(AdminMgmtState.add_id, F.text)
async def aadd_save(message: Message, state: FSMContext) -> None:
    await tidy(message)
    if not is_manager(message.from_user.id):
        return await state.clear()
    uid, err = await resolve_user(message.text)
    if uid is None:
        return await panel(message.chat.id, state, f"❗ {err}", mk([await ibtn("b_cancel", cb="cancel")]))
    if await is_admin(uid):
        await state.clear()
        return await panel(message.chat.id, state, "Этот пользователь уже администратор.", mk(await back("adm:admins")))
    await execute("INSERT INTO admins(tg_id, added_by, added_at) VALUES(?,?,?)", (uid, message.from_user.id, now_s()))
    await log_action(message.from_user.id, "admin_added", str(uid))
    await state.clear()
    await panel(message.chat.id, state, f"✅ Администратор {uid} добавлен.", mk(await back("adm:admins")))


@router.callback_query(F.data.startswith("adm:arem:"))
async def cb_arem(cb: CallbackQuery) -> None:
    if not is_manager(cb.from_user.id):
        return await cb.answer("Только владелец или главный администратор", show_alert=True)
    uid = int(cb.data.split(":")[2])
    if uid in ADMIN_IDS:
        return await cb.answer("Этого администратора нельзя удалить", show_alert=True)
    await execute("DELETE FROM admins WHERE tg_id=?", (uid,))
    await log_action(cb.from_user.id, "admin_removed", str(uid))
    await cb.answer("Администратор удалён")


# ============================================================================
# ФИНАНСЫ, ЖУРНАЛ
# ============================================================================
@router.callback_query(F.data == "adm:fin")
async def cb_fin(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    accrued = await scalar("SELECT COALESCE(SUM(reward),0) FROM deals WHERE status='completed' AND admin_id=?",
                           (cb.from_user.id,))
    paid = await scalar("SELECT COALESCE(SUM(reward),0) FROM deals WHERE status='completed' AND paid=1 AND admin_id=?",
                        (cb.from_user.id,))
    unpaid_rows = await fetch_all("SELECT * FROM deals WHERE status='completed' AND paid=0 AND admin_id=? "
                                  "ORDER BY id LIMIT 10", (cb.from_user.id,))
    rows = [[make_button(f"💰 #{d['id']} · {money(d['reward'])} · ID {d['worker_id']}", cb=f"dl:pay:{d['id']}")]
            for d in unpaid_rows]
    rows.append(await back("adm:menu"))
    text = (f"💼 <b>Финансовый учёт</b>\n\nНачислено: <b>{money(accrued)}</b>\n"
            f"Выплачено: <b>{money(paid)}</b>\nК выплате: <b>{money(accrued - paid)}</b>\n\n"
            "<i>Нажмите на сделку, чтобы отметить выплату.</i>")
    await show(cb, text, mk(*rows))


@router.callback_query(F.data == "adm:logs")
async def cb_logs(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    logs = await fetch_all("SELECT * FROM logs ORDER BY id DESC LIMIT 30")
    body = "\n".join(f"{esc((l['ts'] or '')[5:16])} · {esc(l['actor'])} · {esc(l['action'])} "
                     f"{esc((l['details'] or '')[:60])}" for l in logs) if logs else "<i>Журнал пуст.</i>"
    await show(cb, "📜 <b>Журнал действий</b>\n\n" + body, mk(await back("adm:menu")))


# ============================================================================
# НАСТРОЙКИ
# ============================================================================
SETTING_FIELDS = {
    "rules_url": ("🔗 Ссылка «Правила»", "url"),
    "terms_url": ("🔗 Ссылка «Условия»", "url"),
    "ref_bonus": ("🎁 Реферальная надбавка за работника, %", "num"),
    "ref_cap": ("🧮 Максимум реферальной надбавки, %", "num"),
    "personal_bonus": ("📈 Персональная надбавка нового работника, %", "num"),
    "app_percent_default": ("📌 Комиссия сделки по умолчанию, %", "num"),
}


@router.callback_query(F.data == "adm:set")
async def cb_settings(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    lines = []
    for k, (label, kind) in SETTING_FIELDS.items():
        v = await get_setting(k)
        shown = esc(v) if kind == "url" else (f"{float(v or 0):g}")
        lines.append(f"{label}: <b>{shown or '—'}</b>")
    rows = [[make_button(label, cb=f"set:v:{k}")] for k, (label, _) in SETTING_FIELDS.items()]
    rows.append([make_button("💾 Создать резервную копию", cb="set:bk")])
    rows.append([make_button("♻️ Восстановить из файла", cb="set:restore")])
    rows.append(await back("adm:menu"))
    await show(cb, "⚙️ <b>Настройки</b>\n\n" + "\n".join(lines), mk(*rows))


@router.callback_query(F.data.startswith("set:v:"))
async def cb_set_value(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    key = cb.data.split(":", 2)[2]
    label, kind = SETTING_FIELDS[key]
    hint = ("Отправьте ссылку вида https://… или «-», чтобы убрать." if kind == "url"
            else "Отправьте число от 0 до 100.")
    await state.clear()
    await state.set_state(SettingsState.value)
    await state.update_data(skey=key, panel=cb.message.message_id)
    await show(cb, f"⚙️ <b>{label}</b>\n\n<i>{hint}</i>", mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(SettingsState.value, F.text)
async def settings_value_save(message: Message, state: FSMContext) -> None:
    await tidy(message)
    if not await is_admin(message.from_user.id):
        return await state.clear()
    key = (await state.get_data())["skey"]
    label, kind = SETTING_FIELDS[key]
    value = message.text.strip()
    if kind == "url":
        if value == "-":
            value = ""
        elif not value.startswith(("https://", "http://")):
            return await panel(message.chat.id, state, f"⚙️ <b>{label}</b>\n\n❗ Ссылка должна начинаться с https://",
                               mk([await ibtn("b_cancel", cb="cancel")]))
    else:
        try:
            num = float(value.replace(",", "."))
            if not 0 <= num <= 100:
                raise ValueError
            value = str(num)
        except ValueError:
            return await panel(message.chat.id, state, f"⚙️ <b>{label}</b>\n\n❗ Число от 0 до 100.",
                               mk([await ibtn("b_cancel", cb="cancel")]))
    await set_setting(key, value)
    await log_action(message.from_user.id, "setting_changed", f"{key}={value}")
    await panel(message.chat.id, state, "✅ <b>Настройка сохранена.</b>", mk(await back("adm:set")))
    await state.clear()


async def do_backup(reason: str) -> str:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.join(BACKUP_DIR, f"backup_{stamp}_{reason}.sqlite3")

    def _copy() -> None:
        src = sqlite3.connect(DB_PATH)
        dst = sqlite3.connect(path)
        try:
            src.backup(dst)
        finally:
            dst.close()
            src.close()

    await asyncio.to_thread(_copy)
    backups = sorted(f for f in os.listdir(BACKUP_DIR) if f.startswith("backup_") and f.endswith(".sqlite3"))
    for old in backups[:-BACKUP_KEEP]:
        os.remove(os.path.join(BACKUP_DIR, old))
    logging.info("Резервная копия создана: %s", path)
    return path


@router.callback_query(F.data == "set:bk")
async def cb_backup(cb: CallbackQuery) -> None:
    if not await need_admin(cb):
        return
    path = await do_backup("manual")
    await log_action(cb.from_user.id, "backup", os.path.basename(path))
    await cb.message.answer_document(FSInputFile(path), caption="💾 Резервная копия создана.")
    await cb.answer()


@router.callback_query(F.data == "set:restore")
async def cb_restore(cb: CallbackQuery, state: FSMContext) -> None:
    if not await need_admin(cb):
        return
    await state.clear()
    await state.set_state(SettingsState.restore_file)
    await state.update_data(panel=cb.message.message_id)
    await show(cb, "♻️ <b>Восстановление</b>\n\n<i>Отправьте файл резервной копии (.sqlite3). "
                   "Текущая база сохранится как резервная копия перед восстановлением.</i>",
               mk([await ibtn("b_cancel", cb="cancel")]))


@router.message(SettingsState.restore_file, F.document)
async def restore_save(message: Message, state: FSMContext) -> None:
    if not await is_admin(message.from_user.id):
        return await state.clear()
    if message.document.file_size and message.document.file_size > 200 * 1024 * 1024:
        return await message.answer("Файл слишком большой.")
    tmp = os.path.join(BACKUP_DIR, "incoming.sqlite3")
    file = await BOT.get_file(message.document.file_id)
    await BOT.download_file(file.file_path, destination=tmp)
    with open(tmp, "rb") as fh:
        if fh.read(16) != b"SQLite format 3\x00":
            os.remove(tmp)
            return await message.answer("Это не файл базы данных SQLite. Восстановление отменено.")
    await do_backup("before_restore")
    os.replace(tmp, DB_PATH)
    await log_action(message.from_user.id, "restore", message.document.file_name or "")
    await state.clear()
    await message.answer("♻️ База восстановлена. Рекомендуется перезапустить бота.")


# ============================================================================
# ФОНОВЫЕ ЗАДАЧИ
# ============================================================================
async def background_tasks() -> None:
    last_backup = 0.0
    while True:
        try:
            await finish_expired_contests()
            if time.time() - last_backup > BACKUP_EVERY_HOURS * 3600:
                await do_backup("auto")
                last_backup = time.time()
        except Exception:
            logging.exception("Ошибка фоновой задачи")
        await asyncio.sleep(600)


# ============================================================================
# ЗАПУСК
# ============================================================================
async def main() -> None:
    global BOT, BOT_USERNAME
    if BOT_TOKEN.startswith("PASTE"):
        raise SystemExit("Укажите BOT_TOKEN: переменная окружения или значение в конфигурации.")
    await init_db()
    BOT = Bot(BOT_TOKEN)
    me = await BOT.get_me()
    BOT_USERNAME = me.username
    dp = Dispatcher(storage=MemoryStorage())
    dp.update.outer_middleware(ErrorGuard())
    router.message.middleware(RateLimit())
    router.callback_query.middleware(RateLimit())
    dp.include_router(router)
    asyncio.create_task(background_tasks())
    logging.info("Бот @%s запущен", BOT_USERNAME)
    await dp.start_polling(BOT)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("Бот остановлен")