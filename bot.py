import asyncio
import json
import os
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from telethon import TelegramClient
from telethon.errors import (
    RPCError,
    SessionPasswordNeededError,
)
from telethon.utils import get_peer_id
from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    ReplyKeyboardMarkup,
    Update,
)
from telegram.error import NetworkError, TimedOut
from telegram.request import HTTPXRequest
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
from dotenv import load_dotenv

try:
    import socks
except ImportError:
    socks = None

from invite_userbot import AccountConfig, invite_one


DATA_FILE = Path("panel_data.json")
SESSIONS_DIR = Path("sessions")
DB_FILE = Path("inviter.db")

BTN_ADD_ACCOUNT = "➕ Добавить аккаунт"
BTN_ACCOUNTS = "👤 Аккаунты"
BTN_LOGIN = "🔐 Войти в аккаунт"
BTN_CHATS = "💬 Обновить чаты"
BTN_PARSE_LINK = "🔎 Парс по ссылке"
BTN_TARGET = "📥 Выбрать цель"
BTN_CURRENT = "⚙️ Текущие настройки"
BTN_RUN = "🚀 Запуск"
BTN_IMPORT_SESSION = "📎 Импорт .session"
BTN_BACK = "⬅ Назад"


@dataclass
class PendingLogin:
    account_name: str
    phone: str
    phone_code_hash: str
    need_password: bool = False


def main_menu_markup() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [
            [BTN_ADD_ACCOUNT, BTN_ACCOUNTS],
            [BTN_LOGIN, BTN_CHATS],
            [BTN_PARSE_LINK, BTN_TARGET],
            [BTN_IMPORT_SESSION, BTN_CURRENT],
            [BTN_RUN],
        ],
        resize_keyboard=True,
    )


def back_only_markup() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup([[BTN_BACK]], resize_keyboard=True)


def load_data() -> dict[str, Any]:
    if not DATA_FILE.exists():
        return {"accounts": {}, "users": {}}
    try:
        return json.loads(DATA_FILE.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {"accounts": {}, "users": {}}


def save_data(data: dict[str, Any]) -> None:
    DATA_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def init_db() -> None:
    conn = sqlite3.connect(DB_FILE)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS invite_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                owner_user_id INTEGER NOT NULL,
                account_name TEXT NOT NULL,
                source_chat_id TEXT NOT NULL,
                source_chat_title TEXT NOT NULL,
                tg_user_id INTEGER NOT NULL,
                username TEXT NOT NULL DEFAULT '',
                display_name TEXT NOT NULL DEFAULT '',
                added_at TEXT NOT NULL,
                UNIQUE(owner_user_id, account_name, tg_user_id)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS parsed_chats (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                owner_user_id INTEGER NOT NULL,
                account_name TEXT NOT NULL,
                source_chat_id TEXT NOT NULL,
                source_chat_title TEXT NOT NULL,
                parsed_at TEXT NOT NULL,
                UNIQUE(owner_user_id, account_name, source_chat_id)
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def db_is_chat_parsed(owner_user_id: int, account_name: str, source_chat_id: str) -> bool:
    conn = sqlite3.connect(DB_FILE)
    try:
        row = conn.execute(
            """
            SELECT 1
            FROM parsed_chats
            WHERE owner_user_id = ? AND account_name = ? AND source_chat_id = ?
            LIMIT 1
            """,
            (owner_user_id, account_name, source_chat_id),
        ).fetchone()
        return row is not None
    finally:
        conn.close()


def db_mark_chat_parsed(
    owner_user_id: int,
    account_name: str,
    source_chat_id: str,
    source_chat_title: str,
) -> None:
    conn = sqlite3.connect(DB_FILE)
    try:
        conn.execute(
            """
            INSERT INTO parsed_chats (owner_user_id, account_name, source_chat_id, source_chat_title, parsed_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(owner_user_id, account_name, source_chat_id)
            DO UPDATE SET source_chat_title = excluded.source_chat_title, parsed_at = excluded.parsed_at
            """,
            (owner_user_id, account_name, source_chat_id, source_chat_title, datetime.now(timezone.utc).isoformat()),
        )
        conn.commit()
    finally:
        conn.close()


def db_add_users_to_queue(
    owner_user_id: int,
    account_name: str,
    source_chat_id: str,
    source_chat_title: str,
    users: list[tuple[int, str, str]],
) -> tuple[int, int]:
    conn = sqlite3.connect(DB_FILE)
    try:
        inserted = 0
        duplicated = 0
        for tg_user_id, username, display_name in users:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO invite_queue
                (owner_user_id, account_name, source_chat_id, source_chat_title, tg_user_id, username, display_name, added_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    owner_user_id,
                    account_name,
                    source_chat_id,
                    source_chat_title,
                    tg_user_id,
                    username,
                    display_name,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            if cur.rowcount == 1:
                inserted += 1
            else:
                duplicated += 1
        conn.commit()
        return inserted, duplicated
    finally:
        conn.close()


def db_get_queue(owner_user_id: int, account_name: str, limit: int = 0) -> list[dict[str, Any]]:
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    try:
        query = """
            SELECT id, tg_user_id, username, display_name
            FROM invite_queue
            WHERE owner_user_id = ? AND account_name = ?
            ORDER BY id ASC
        """
        params: tuple[Any, ...]
        if limit > 0:
            query += " LIMIT ?"
            params = (owner_user_id, account_name, limit)
        else:
            params = (owner_user_id, account_name)
        rows = conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def db_remove_queue_item(item_id: int) -> None:
    conn = sqlite3.connect(DB_FILE)
    try:
        conn.execute("DELETE FROM invite_queue WHERE id = ?", (item_id,))
        conn.commit()
    finally:
        conn.close()


def db_get_counts(owner_user_id: int, account_name: str) -> tuple[int, int]:
    conn = sqlite3.connect(DB_FILE)
    try:
        queue_count_row = conn.execute(
            """
            SELECT COUNT(*) FROM invite_queue
            WHERE owner_user_id = ? AND account_name = ?
            """,
            (owner_user_id, account_name),
        ).fetchone()
        parsed_count_row = conn.execute(
            """
            SELECT COUNT(*) FROM parsed_chats
            WHERE owner_user_id = ? AND account_name = ?
            """,
            (owner_user_id, account_name),
        ).fetchone()
        queue_count = int(queue_count_row[0]) if queue_count_row else 0
        parsed_count = int(parsed_count_row[0]) if parsed_count_row else 0
        return queue_count, parsed_count
    finally:
        conn.close()


def ensure_user_state(data: dict[str, Any], user_id: int) -> dict[str, Any]:
    users = data.setdefault("users", {})
    state = users.setdefault(
        str(user_id),
        {"selected_account": "", "sources": [], "target": None, "last_dialogs": [], "pending_parse_link": ""},
    )
    state.setdefault("selected_account", "")
    state.setdefault("sources", [])
    state.setdefault("target", None)
    state.setdefault("last_dialogs", [])
    state.setdefault("pending_parse_link", "")
    return state


def build_account_config(account_name: str, account_data: dict[str, Any]) -> AccountConfig:
    api_id, api_hash = get_global_api_credentials()
    session = account_data.get("session") or str(SESSIONS_DIR / f"{account_name}.session")
    return AccountConfig(api_id=api_id, api_hash=api_hash, session_name=session)


def get_normalized_proxy_url() -> str | None:
    raw = os.getenv("TG_PROXY_URL", "").strip()
    if not raw:
        return None
    return raw


def get_telethon_proxy(proxy_url: str | None) -> Any | None:
    if not proxy_url:
        return None

    if socks is None:
        raise ValueError("Set PySocks dependency to use TG_PROXY_URL (pip install PySocks).")
    parsed = urlparse(proxy_url)
    if not parsed.hostname or not parsed.port:
        raise ValueError("TG_PROXY_URL format is invalid. Example: socks5://127.0.0.1:1080")

    scheme = parsed.scheme.lower()
    if scheme in {"socks5", "socks5h"}:
        proxy_type = socks.SOCKS5
    elif scheme in {"socks4", "socks4a"}:
        proxy_type = socks.SOCKS4
    elif scheme in {"http", "https"}:
        proxy_type = socks.HTTP
    else:
        raise ValueError("Unsupported proxy scheme in TG_PROXY_URL. Use socks5/socks4/http.")

    return (
        proxy_type,
        parsed.hostname,
        parsed.port,
        True,
        parsed.username,
        parsed.password,
    )


def get_ptb_proxy_url() -> str | None:
    raw = get_normalized_proxy_url()
    if not raw:
        return None
    if "://" not in raw:
        return f"socks5://{raw}"
    return raw


def get_telethon_proxy_candidates() -> list[str | None]:
    raw = get_normalized_proxy_url()
    if not raw:
        return [None]
    if "://" in raw:
        candidates: list[str | None] = [raw]
    else:
        candidates = [f"socks5://{raw}", f"http://{raw}"]
    if os.getenv("TG_PROXY_DIRECT_FALLBACK", "1").strip().lower() in {"1", "true", "yes", "on"}:
        candidates.append(None)
    return candidates


def create_telegram_client(
    session_name: str,
    api_id: int,
    api_hash: str,
    *,
    proxy_url: str | None = None,
) -> TelegramClient:
    return TelegramClient(
        session_name,
        api_id,
        api_hash,
        proxy=get_telethon_proxy(proxy_url),
        timeout=20,
        request_retries=5,
        connection_retries=5,
        retry_delay=2,
        auto_reconnect=True,
    )


async def connect_telegram_client_with_fallback(
    session_name: str,
    api_id: int,
    api_hash: str,
) -> TelegramClient:
    last_exc: Exception | None = None
    for proxy_url in get_telethon_proxy_candidates():
        client = create_telegram_client(
            session_name,
            api_id,
            api_hash,
            proxy_url=proxy_url,
        )
        try:
            await client.connect()
            return client
        except Exception as exc:
            last_exc = exc
            try:
                await client.disconnect()
            except Exception:
                pass
    if last_exc is not None:
        raise last_exc
    raise RuntimeError("Unable to connect Telegram client.")


async def with_account_client(
    account_name: str,
    data: dict[str, Any],
):
    account_data = data["accounts"].get(account_name)
    if not account_data:
        raise ValueError(f"Аккаунт '{account_name}' не найден.")
    cfg = build_account_config(account_name, account_data)
    return await connect_telegram_client_with_fallback(cfg.session_name, cfg.api_id, cfg.api_hash)


def source_picker_markup(state: dict[str, Any]) -> InlineKeyboardMarkup:
    selected = set(state.get("sources", []))
    dialogs = state.get("last_dialogs", [])
    rows: list[list[InlineKeyboardButton]] = []
    for item in dialogs[:40]:
        peer_id = item["peer_id"]
        checked = "✅" if peer_id in selected else "⬜"
        text = f"{checked} {item['title'][:40]}"
        rows.append([InlineKeyboardButton(text, callback_data=f"src_toggle:{peer_id}")])
    rows.append([InlineKeyboardButton("Готово", callback_data="src_done")])
    return InlineKeyboardMarkup(rows)


def target_picker_markup(state: dict[str, Any]) -> InlineKeyboardMarkup:
    current_target = state.get("target")
    dialogs = state.get("last_dialogs", [])
    rows: list[list[InlineKeyboardButton]] = []
    for item in dialogs[:40]:
        peer_id = item["peer_id"]
        checked = "✅" if peer_id == current_target else "⬜"
        text = f"{checked} {item['title'][:40]}"
        rows.append([InlineKeyboardButton(text, callback_data=f"target_set:{peer_id}")])
    return InlineKeyboardMarkup(rows)


def accounts_select_markup(data: dict[str, Any], action: str) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for name in data.get("accounts", {}).keys():
        rows.append([InlineKeyboardButton(name, callback_data=f"{action}:{name}")])
    return InlineKeyboardMarkup(rows)


def accounts_manage_markup(data: dict[str, Any], selected_account: str = "") -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for name in data.get("accounts", {}).keys():
        selected_mark = "✅ " if name == selected_account else ""
        rows.append(
            [
                InlineKeyboardButton(f"{selected_mark}{name}", callback_data=f"acc_select:{name}"),
                InlineKeyboardButton("🗑", callback_data=f"acc_del:{name}"),
            ]
        )
    return InlineKeyboardMarkup(rows)


def parse_warning_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("Назад", callback_data="parse_back")],
            [InlineKeyboardButton("Все равно парсить", callback_data="parse_force")],
        ]
    )


def target_mode_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("Из списка чатов", callback_data="target_mode:list")],
            [InlineKeyboardButton("По ссылке / @username", callback_data="target_mode:link")],
        ]
    )


async def refresh_dialogs_for_user(user_id: int, data: dict[str, Any]) -> str:
    state = ensure_user_state(data, user_id)
    account_name = state.get("selected_account")
    if not account_name:
        return "Сначала выбери аккаунт (кнопка 'Аккаунты')."
    try:
        client = await with_account_client(account_name, data)
    except ValueError as exc:
        return str(exc)
    except Exception as exc:
        return format_telethon_connection_error(exc)

    try:
        if not await client.is_user_authorized():
            return f"Аккаунт '{account_name}' не авторизован. Нажми 'Войти в аккаунт'."

        dialogs = await client.get_dialogs(limit=200)
        parsed: list[dict[str, Any]] = []
        for dlg in dialogs:
            if not dlg.is_group and not dlg.is_channel:
                continue
            parsed.append({"peer_id": get_peer_id(dlg.entity), "title": dlg.name})
            if len(parsed) >= 60:
                break

        state["last_dialogs"] = parsed
        save_data(data)
        return f"Чаты обновлены: {len(parsed)}"
    except Exception as exc:
        return format_telethon_connection_error(exc)
    finally:
        await client.disconnect()


async def parse_chat_to_queue(
    owner_user_id: int,
    account_name: str,
    source_ref: str,
    data: dict[str, Any],
    force: bool = False,
) -> dict[str, Any]:
    try:
        client = await with_account_client(account_name, data)
    except ValueError as exc:
        return {"status": "error", "message": str(exc)}
    except Exception as exc:
        return {"status": "error", "message": format_telethon_connection_error(exc)}

    try:
        if not await client.is_user_authorized():
            return {"status": "error", "message": f"Аккаунт '{account_name}' не авторизован."}

        source_entity = await client.get_entity(source_ref)
        source_input = await client.get_input_entity(source_entity)
        source_chat_id = str(get_peer_id(source_entity))
        source_chat_title = getattr(source_entity, "title", "") or source_ref

        if not force and db_is_chat_parsed(owner_user_id, account_name, source_chat_id):
            return {
                "status": "already_parsed",
                "source_chat_id": source_chat_id,
                "source_chat_title": source_chat_title,
            }

        users_payload: list[tuple[int, str, str]] = []
        async for participant in client.iter_participants(source_input):
            if participant.bot or participant.deleted:
                continue
            display_name = (
                f"{(participant.first_name or '').strip()} {(participant.last_name or '').strip()}".strip()
            )
            users_payload.append((participant.id, participant.username or "", display_name))

        added, duplicated = db_add_users_to_queue(
            owner_user_id=owner_user_id,
            account_name=account_name,
            source_chat_id=source_chat_id,
            source_chat_title=source_chat_title,
            users=users_payload,
        )
        db_mark_chat_parsed(owner_user_id, account_name, source_chat_id, source_chat_title)

        return {
            "status": "ok",
            "source_chat_id": source_chat_id,
            "source_chat_title": source_chat_title,
            "added": added,
            "duplicated": duplicated,
            "total_found": len(users_payload),
        }
    except RPCError as exc:
        return {"status": "error", "message": f"Ошибка Telegram API: {exc.__class__.__name__}"}
    except Exception as exc:
        return {"status": "error", "message": format_telethon_connection_error(exc)}
    finally:
        await client.disconnect()


async def resolve_target_chat(
    owner_user_id: int,
    account_name: str,
    target_ref: str,
    data: dict[str, Any],
) -> dict[str, Any]:
    try:
        client = await with_account_client(account_name, data)
    except ValueError as exc:
        return {"status": "error", "message": str(exc)}
    except Exception as exc:
        return {"status": "error", "message": format_telethon_connection_error(exc)}

    try:
        if not await client.is_user_authorized():
            return {"status": "error", "message": f"Аккаунт '{account_name}' не авторизован."}
        target_entity = await client.get_entity(target_ref)
        target_chat_id = get_peer_id(target_entity)
        target_title = getattr(target_entity, "title", "") or target_ref
        return {"status": "ok", "target_id": target_chat_id, "target_title": target_title}
    except RPCError as exc:
        return {"status": "error", "message": f"Ошибка Telegram API: {exc.__class__.__name__}"}
    except Exception as exc:
        return {"status": "error", "message": format_telethon_connection_error(exc)}
    finally:
        await client.disconnect()


async def start_login_for_account(
    account_name: str,
    user_id: int,
    context: ContextTypes.DEFAULT_TYPE,
    data: dict[str, Any],
) -> str:
    account = data.get("accounts", {}).get(account_name)
    if not account:
        return f"Аккаунт '{account_name}' не найден."

    cfg = build_account_config(account_name, account)
    client = None
    try:
        client = await connect_telegram_client_with_fallback(cfg.session_name, cfg.api_id, cfg.api_hash)
        if await client.is_user_authorized():
            await client.disconnect()
            return f"Аккаунт '{account_name}' уже авторизован."

        sent = await client.send_code_request(account["phone"])
        pending: dict[int, PendingLogin] = context.bot_data.setdefault("pending_login", {})
        clients: dict[int, TelegramClient] = context.bot_data.setdefault("login_client", {})
        pending[user_id] = PendingLogin(
            account_name=account_name,
            phone=account["phone"],
            phone_code_hash=sent.phone_code_hash,
        )
        clients[user_id] = client
        return (
            "Код отправлен в Telegram.\n"
            "Пришли сюда код (например: 12345).\n"
            "Если запросит 2FA — пришли просто пароль.\n"
            "Чтобы выйти, нажми '⬅ Назад'."
        )
    except RPCError as exc:
        if client:
            await client.disconnect()
        return f"Ошибка Telegram API: {exc.__class__.__name__}"
    except Exception as exc:
        if client:
            await client.disconnect()
        return format_telethon_connection_error(exc)


def default_api_credentials() -> tuple[int, str] | None:
    api_id_raw = os.getenv("TG_API_ID")
    api_hash = os.getenv("TG_API_HASH")
    if not api_id_raw or not api_hash:
        return None
    try:
        return int(api_id_raw), api_hash
    except ValueError:
        return None


def get_global_api_credentials() -> tuple[int, str]:
    creds = default_api_credentials()
    if not creds:
        raise ValueError("Set TG_API_ID and TG_API_HASH environment variables.")
    return creds


def format_telethon_connection_error(exc: Exception) -> str:
    return (
        "Не удалось подключиться к Telegram (таймаут/сеть).\n"
        "Проверь интернет, VPN/прокси и повтори позже.\n"
        "Подсказка: можно задать TG_PROXY_URL в .env, например socks5://127.0.0.1:1080\n"
        f"Детали: {exc.__class__.__name__}"
    )


async def check_sessions_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    data = load_data()
    accounts = data.get("accounts", {})
    if not accounts:
        return

    now = datetime.now(timezone.utc).isoformat()
    changed = False
    for account_name, account_data in accounts.items():
        status = "unknown"
        client = None
        try:
            cfg = build_account_config(account_name, account_data)
            client = await connect_telegram_client_with_fallback(
                cfg.session_name,
                cfg.api_id,
                cfg.api_hash,
            )
            status = "ok" if await client.is_user_authorized() else "expired"
        except Exception as exc:
            status = f"error:{exc.__class__.__name__}"
        finally:
            if client:
                try:
                    await client.disconnect()
                except Exception:
                    pass

        if account_data.get("status") != status or account_data.get("last_check") != now:
            account_data["status"] = status
            account_data["last_check"] = now
            changed = True

    if changed:
        save_data(data)


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text = (
        "Панель управления инвайтером.\n"
        "Используй кнопки внизу для работы."
    )
    await update.message.reply_text(text, reply_markup=main_menu_markup())


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await cmd_start(update, context)


async def cmd_add_account(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) < 2:
        await update.message.reply_text(
            "Использование: /add_account <name> <phone>"
        )
        return
    name, phone = context.args[0], context.args[1]

    data = load_data()
    accounts = data.setdefault("accounts", {})
    SESSIONS_DIR.mkdir(parents=True, exist_ok=True)
    current = accounts.get(name, {})
    accounts[name] = {
        "phone": phone,
        "session": str(SESSIONS_DIR / f"{name}.session"),
        "status": current.get("status", "unknown"),
        "last_check": current.get("last_check", ""),
    }
    save_data(data)
    await update.message.reply_text(
        f"Аккаунт '{name}' сохранен. Теперь авторизуй его кнопкой 'Войти в аккаунт'."
    )


async def cmd_accounts(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    data = load_data()
    accounts = data.get("accounts", {})
    if not accounts:
        await update.message.reply_text("Аккаунтов пока нет. Добавь через /add_account.")
        return

    lines = ["Аккаунты:"]
    for name, value in accounts.items():
        phone = value.get("phone", "unknown")
        status = value.get("status", "unknown")
        lines.append(f"- {name} ({phone}) [{status}]")
    selected = ensure_user_state(data, update.effective_user.id).get("selected_account", "")
    await update.message.reply_text(
        "\n".join(lines) + "\n\nНажми на аккаунт чтобы выбрать, 🗑 чтобы удалить.",
        reply_markup=accounts_manage_markup(data, selected_account=selected),
    )


async def cmd_select_account(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) < 1:
        await update.message.reply_text("Использование: /select_account <name>")
        return

    name = context.args[0]
    data = load_data()
    if name not in data.get("accounts", {}):
        await update.message.reply_text(f"Аккаунт '{name}' не найден.")
        return

    state = ensure_user_state(data, update.effective_user.id)
    state["selected_account"] = name
    save_data(data)
    await update.message.reply_text(f"Выбран аккаунт: {name}")


async def cmd_login(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) < 1:
        await update.message.reply_text("Использование: /login <name>")
        return

    account_name = context.args[0]
    data = load_data()
    result = await start_login_for_account(account_name, update.effective_user.id, context, data)
    if result.startswith("Код отправлен"):
        await update.message.reply_text(result, reply_markup=back_only_markup())
    else:
        await update.message.reply_text(result)


async def cmd_chats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    data = load_data()
    message = await refresh_dialogs_for_user(update.effective_user.id, data)
    await update.message.reply_text(message)


def parse_indexes(raw: str) -> list[int]:
    parts = [x.strip() for x in raw.split(",") if x.strip()]
    indexes: list[int] = []
    for p in parts:
        indexes.append(int(p))
    return indexes


async def cmd_set_sources(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) < 1:
        await update.message.reply_text("Использование: /set_sources 1,2,3")
        return

    data = load_data()
    state = ensure_user_state(data, update.effective_user.id)
    dialogs = state.get("last_dialogs", [])
    if not dialogs:
        await update.message.reply_text("Сначала получи список чатов: /chats")
        return

    try:
        indexes = parse_indexes(context.args[0])
    except ValueError:
        await update.message.reply_text("Индексы должны быть числами через запятую, например: 1,2,5")
        return

    selected = []
    for idx in indexes:
        if idx < 1 or idx > len(dialogs):
            await update.message.reply_text(f"Индекс {idx} вне диапазона.")
            return
        selected.append(dialogs[idx - 1]["peer_id"])

    unique = list(dict.fromkeys(selected))
    state["sources"] = unique
    save_data(data)
    await update.message.reply_text(f"Source чаты выбраны: {len(unique)}")


async def cmd_set_target(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) < 1:
        await update.message.reply_text("Использование: /set_target 4")
        return

    data = load_data()
    state = ensure_user_state(data, update.effective_user.id)
    dialogs = state.get("last_dialogs", [])
    if not dialogs:
        await update.message.reply_text("Сначала получи список чатов: /chats")
        return

    try:
        idx = int(context.args[0])
    except ValueError:
        await update.message.reply_text("Индекс должен быть числом.")
        return

    if idx < 1 or idx > len(dialogs):
        await update.message.reply_text("Индекс вне диапазона.")
        return

    item = dialogs[idx - 1]
    state["target"] = item["peer_id"]
    save_data(data)
    await update.message.reply_text(f"Target чат: {item['title']}")


async def cmd_current(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    data = load_data()
    state = ensure_user_state(data, update.effective_user.id)
    selected = state.get("selected_account") or ""
    account_info = data.get("accounts", {}).get(selected, {}) if selected else {}
    account_status = account_info.get("status", "unknown") if selected else "n/a"
    last_check = account_info.get("last_check", "-") if selected else "-"
    queue_count, parsed_count = (0, 0)
    if selected:
        queue_count, parsed_count = db_get_counts(update.effective_user.id, selected)
    await update.message.reply_text(
        "Текущие настройки:\n"
        f"Аккаунт: {selected or 'не выбран'}\n"
        f"Статус сессии: {account_status}\n"
        f"Проверено: {last_check}\n"
        f"Очередь на инвайт: {queue_count}\n"
        f"Уже парсилось чатов: {parsed_count}\n"
        f"Target: {state.get('target')}"
    )


async def cmd_run(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    limit = 0
    delay = 3.0
    if len(context.args) >= 1:
        try:
            limit = int(context.args[0])
        except ValueError:
            await update.message.reply_text("limit должен быть числом.")
            return
    if len(context.args) >= 2:
        try:
            delay = float(context.args[1])
        except ValueError:
            await update.message.reply_text("delay должен быть числом, например 3 или 3.5")
            return

    data = load_data()
    state = ensure_user_state(data, update.effective_user.id)
    account_name = state.get("selected_account")
    target = state.get("target")
    if not account_name:
        await update.message.reply_text("Выбери аккаунт: /select_account <name>")
        return
    if target is None:
        await update.message.reply_text("Выбери target чат: /set_target ...")
        return

    queue_rows = db_get_queue(update.effective_user.id, account_name, limit=limit)
    if not queue_rows:
        await update.message.reply_text(
            "Очередь пустая. Нажми 'Парс по ссылке' и отправь ссылку на чат для парса."
        )
        return

    await update.message.reply_text("Стартую инвайт. Это может занять время...")

    try:
        client = await with_account_client(account_name, data)
    except Exception as exc:
        await update.message.reply_text(format_telethon_connection_error(exc))
        return
    try:
        if not await client.is_user_authorized():
            await update.message.reply_text(f"Аккаунт '{account_name}' не авторизован. Выполни /login {account_name}")
            return

        target_entity = await client.get_entity(target)
        target_input = await client.get_input_entity(target_entity)

        stats: dict[str, int] = {}
        total = len(queue_rows)
        for idx, row in enumerate(queue_rows, start=1):
            try:
                user = await client.get_entity(int(row["tg_user_id"]))
                result = await invite_one(client, target_input, user)
            except RPCError:
                result = "resolve_failed"

            stats[result] = stats.get(result, 0) + 1
            db_remove_queue_item(int(row["id"]))

            if idx % 25 == 0 or idx == total:
                await update.message.reply_text(f"Прогресс: {idx}/{total}")
            if result == "peer_flood":
                await update.message.reply_text("Остановлено: PeerFlood (лимит Telegram).")
                break
            await asyncio.sleep(delay)

        lines = ["Готово. Статистика:"]
        for key, value in stats.items():
            lines.append(f"- {key}: {value}")
        await update.message.reply_text("\n".join(lines))
    except RPCError as exc:
        await update.message.reply_text(f"Ошибка Telegram API: {exc.__class__.__name__}")
    except Exception as exc:
        await update.message.reply_text(format_telethon_connection_error(exc))
    finally:
        await client.disconnect()


async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if query is None:
        return
    await query.answer()
    user_id = query.from_user.id
    data = load_data()
    state = ensure_user_state(data, user_id)
    payload = query.data or ""

    if payload.startswith("acc_select:"):
        name = payload.split(":", 1)[1]
        if name not in data.get("accounts", {}):
            await query.edit_message_text("Аккаунт не найден.")
            return
        state["selected_account"] = name
        save_data(data)
        await query.edit_message_text(f"Выбран аккаунт: {name}")
        return

    if payload.startswith("acc_del:"):
        name = payload.split(":", 1)[1]
        if name not in data.get("accounts", {}):
            await query.edit_message_text("Аккаунт не найден.")
            return
        context.user_data["pending_delete_account"] = name
        await query.edit_message_text(
            f"Удалить аккаунт '{name}'?",
            reply_markup=InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("Да, удалить", callback_data="acc_del_yes")],
                    [InlineKeyboardButton("Отмена", callback_data="acc_del_no")],
                ]
            ),
        )
        return

    if payload == "acc_del_no":
        context.user_data.pop("pending_delete_account", None)
        selected = state.get("selected_account", "")
        await query.edit_message_text(
            "Удаление отменено. Аккаунты:",
            reply_markup=accounts_manage_markup(data, selected_account=selected),
        )
        return

    if payload == "acc_del_yes":
        name = context.user_data.pop("pending_delete_account", "")
        accounts = data.get("accounts", {})
        account = accounts.get(name)
        if not account:
            await query.edit_message_text("Аккаунт уже удален или не найден.")
            return

        session_path = str(account.get("session", "")).strip()
        accounts.pop(name, None)

        users = data.get("users", {})
        for user_state in users.values():
            if isinstance(user_state, dict) and user_state.get("selected_account") == name:
                user_state["selected_account"] = ""

        save_data(data)

        if session_path:
            try:
                p = Path(session_path)
                if p.exists():
                    p.unlink()
            except Exception:
                pass

        selected = state.get("selected_account", "")
        if accounts:
            await query.edit_message_text(
                f"Аккаунт '{name}' удален.",
                reply_markup=accounts_manage_markup(data, selected_account=selected),
            )
        else:
            await query.edit_message_text(f"Аккаунт '{name}' удален. Список пуст.")
        return

    if payload.startswith("acc_login:"):
        name = payload.split(":", 1)[1]
        result = await start_login_for_account(name, user_id, context, data)
        await query.edit_message_text(result)
        if result.startswith("Код отправлен"):
            await query.message.reply_text("Режим ввода кода активен.", reply_markup=back_only_markup())
        return

    if payload.startswith("src_toggle:"):
        peer_id = int(payload.split(":", 1)[1])
        sources = state.setdefault("sources", [])
        if peer_id in sources:
            sources.remove(peer_id)
        else:
            sources.append(peer_id)
        save_data(data)
        await query.edit_message_reply_markup(reply_markup=source_picker_markup(state))
        return

    if payload == "src_done":
        await query.edit_message_text(f"Источники сохранены: {len(state.get('sources', []))}")
        return

    if payload.startswith("target_set:"):
        peer_id = int(payload.split(":", 1)[1])
        state["target"] = peer_id
        save_data(data)
        await query.edit_message_reply_markup(reply_markup=target_picker_markup(state))
        await query.message.reply_text(f"Цель сохранена: {peer_id}")
        return

    if payload == "target_mode:list":
        if not state.get("last_dialogs"):
            message = await refresh_dialogs_for_user(user_id, data)
            if not state.get("last_dialogs"):
                await query.edit_message_text(message)
                return
        await query.edit_message_text(
            "Выбери target чат:",
            reply_markup=target_picker_markup(state),
        )
        return

    if payload == "target_mode:link":
        input_mode: dict[int, str] = context.bot_data.setdefault("input_mode", {})
        input_mode[user_id] = "await_target_link"
        await query.edit_message_text(
            "Отправь ссылку на target чат.\nПример: @targetchat или https://t.me/targetchat"
        )
        await query.message.reply_text("Для отмены нажми '⬅ Назад'.", reply_markup=back_only_markup())
        return

    if payload == "parse_back":
        input_mode: dict[int, str] = context.bot_data.setdefault("input_mode", {})
        input_mode[user_id] = "await_parse_link"
        state["pending_parse_link"] = ""
        save_data(data)
        await query.edit_message_text("Отменено. Пришли другую ссылку на чат.")
        return

    if payload == "parse_force":
        input_mode: dict[int, str] = context.bot_data.setdefault("input_mode", {})
        input_mode.pop(user_id, None)
        source_ref = state.get("pending_parse_link", "")
        account_name = state.get("selected_account")
        if not source_ref or not account_name:
            await query.edit_message_text("Нет данных для повтора парса.")
            return

        result = await parse_chat_to_queue(
            owner_user_id=user_id,
            account_name=account_name,
            source_ref=source_ref,
            data=data,
            force=True,
        )
        state["pending_parse_link"] = ""
        save_data(data)
        if result["status"] == "ok":
            await query.edit_message_text(
                "Парс выполнен повторно.\n"
                f"Чат: {result['source_chat_title']}\n"
                f"Найдено: {result['total_found']}\n"
                f"Добавлено в очередь: {result['added']}\n"
                f"Пропущено дублей: {result['duplicated']}"
            )
            return
        await query.edit_message_text(result.get("message", "Не удалось повторно распарсить чат."))
        return


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message or not update.message.text:
        return
    text = update.message.text.strip()
    user_id = update.effective_user.id
    data = load_data()
    state = ensure_user_state(data, user_id)

    pending: dict[int, PendingLogin] = context.bot_data.setdefault("pending_login", {})
    clients: dict[int, TelegramClient] = context.bot_data.setdefault("login_client", {})
    input_mode: dict[int, str] = context.bot_data.setdefault("input_mode", {})
    account_draft: dict[int, dict[str, str]] = context.bot_data.setdefault("account_draft", {})

    if text == BTN_BACK:
        if user_id in pending:
            client = clients.pop(user_id, None)
            pending.pop(user_id, None)
            if client is not None:
                try:
                    await client.disconnect()
                except Exception:
                    pass
        input_mode.pop(user_id, None)
        account_draft.pop(user_id, None)
        state["pending_parse_link"] = ""
        save_data(data)
        await update.message.reply_text("Возврат в меню.", reply_markup=main_menu_markup())
        return

    if input_mode.get(user_id) == "await_add_account_name":
        name = text.strip().replace(" ", "_")
        if not name:
            await update.message.reply_text("Имя аккаунта не должно быть пустым.", reply_markup=back_only_markup())
            return
        draft = account_draft.setdefault(user_id, {})
        draft["name"] = name
        input_mode[user_id] = "await_add_account_phone"
        await update.message.reply_text("Теперь отправь номер телефона аккаунта.", reply_markup=back_only_markup())
        return

    if input_mode.get(user_id) == "await_add_account_phone":
        draft = account_draft.get(user_id, {})
        name = draft.get("name", "").strip()
        phone = text.strip()
        if not name:
            input_mode.pop(user_id, None)
            account_draft.pop(user_id, None)
            await update.message.reply_text(
                "Сессия добавления сброшена. Начни заново: '➕ Добавить аккаунт'.",
                reply_markup=main_menu_markup(),
            )
            return
        if not phone:
            await update.message.reply_text("Номер телефона не должен быть пустым.", reply_markup=back_only_markup())
            return
        accounts = data.setdefault("accounts", {})
        current = accounts.get(name, {})
        accounts[name] = {
            "phone": phone,
            "session": str(SESSIONS_DIR / f"{name}.session"),
            "status": current.get("status", "unknown"),
            "last_check": current.get("last_check", ""),
        }
        input_mode.pop(user_id, None)
        account_draft.pop(user_id, None)
        save_data(data)
        await update.message.reply_text(
            f"Аккаунт '{name}' добавлен.",
            reply_markup=main_menu_markup(),
        )
        return

    if input_mode.get(user_id) == "await_parse_link":
        source_ref = text
        account_name = state.get("selected_account")
        if not account_name:
            input_mode.pop(user_id, None)
            await update.message.reply_text("Сначала выбери аккаунт.")
            return

        result = await parse_chat_to_queue(
            owner_user_id=user_id,
            account_name=account_name,
            source_ref=source_ref,
            data=data,
            force=False,
        )
        if result["status"] == "already_parsed":
            input_mode.pop(user_id, None)
            state["pending_parse_link"] = source_ref
            save_data(data)
            await update.message.reply_text(
                f"Чат '{result['source_chat_title']}' уже парсился.\nВыбери действие:",
                reply_markup=parse_warning_markup(),
            )
            return
        input_mode.pop(user_id, None)
        state["pending_parse_link"] = ""
        save_data(data)
        if result["status"] == "ok":
            await update.message.reply_text(
                "Парс завершен.\n"
                f"Чат: {result['source_chat_title']}\n"
                f"Найдено: {result['total_found']}\n"
                f"Добавлено в очередь: {result['added']}\n"
                f"Пропущено дублей: {result['duplicated']}"
            )
            return
        await update.message.reply_text(
            result.get("message", "Не удалось распарсить чат."),
            reply_markup=back_only_markup(),
        )
        return

    if input_mode.get(user_id) == "await_target_link":
        account_name = state.get("selected_account")
        if not account_name:
            input_mode.pop(user_id, None)
            await update.message.reply_text("Сначала выбери аккаунт.")
            return

        result = await resolve_target_chat(
            owner_user_id=user_id,
            account_name=account_name,
            target_ref=text,
            data=data,
        )
        if result["status"] == "ok":
            state["target"] = result["target_id"]
            input_mode.pop(user_id, None)
            save_data(data)
            await update.message.reply_text(f"Цель сохранена: {result['target_title']}")
            return

        await update.message.reply_text(
            result.get("message", "Не удалось выбрать target чат."),
            reply_markup=back_only_markup(),
        )
        return

    if user_id in pending:
        login = pending[user_id]
        client = clients.get(user_id)
        if client is None:
            pending.pop(user_id, None)
            await update.message.reply_text("Сессия логина потеряна. Повтори вход.")
            return

        try:
            raw = text.strip()
            code_value = ""
            pass_value = ""
            if raw.lower().startswith("code:"):
                code_value = raw.split(":", 1)[1].strip()
            elif raw.lower().startswith("pass:"):
                pass_value = raw.split(":", 1)[1].strip()
            elif login.need_password:
                pass_value = raw
            else:
                code_value = raw.replace(" ", "")

            if code_value:
                try:
                    await client.sign_in(
                        phone=login.phone,
                        code=code_value,
                        phone_code_hash=login.phone_code_hash,
                    )
                    await update.message.reply_text(
                        f"Аккаунт '{login.account_name}' успешно авторизован.",
                        reply_markup=main_menu_markup(),
                    )
                    pending.pop(user_id, None)
                    clients.pop(user_id, None)
                    await client.disconnect()
                except SessionPasswordNeededError:
                    login.need_password = True
                    await update.message.reply_text(
                        "Нужен пароль 2FA. Отправь просто пароль.",
                        reply_markup=back_only_markup(),
                    )
                return

            if pass_value:
                if not login.need_password:
                    await update.message.reply_text("Сначала отправь код из Telegram.", reply_markup=back_only_markup())
                    return
                await client.sign_in(password=pass_value)
                await update.message.reply_text(
                    f"Аккаунт '{login.account_name}' успешно авторизован (2FA).",
                    reply_markup=main_menu_markup(),
                )
                pending.pop(user_id, None)
                clients.pop(user_id, None)
                await client.disconnect()
                return

            await update.message.reply_text(
                "Отправь код из Telegram, либо пароль 2FA (если запросило).",
                reply_markup=back_only_markup(),
            )
            return
        except RPCError as exc:
            await update.message.reply_text(f"Ошибка авторизации: {exc.__class__.__name__}")
            return

    if text == BTN_ADD_ACCOUNT:
        input_mode[user_id] = "await_add_account_name"
        account_draft.pop(user_id, None)
        await update.message.reply_text("Отправь имя аккаунта.", reply_markup=back_only_markup())
        return

    if text == BTN_ACCOUNTS:
        accounts = data.get("accounts", {})
        if not accounts:
            await update.message.reply_text("Аккаунтов пока нет. Нажми 'Добавить аккаунт'.")
            return
        lines = ["Аккаунты:"]
        for name, value in accounts.items():
            lines.append(
                f"- {name} ({value.get('phone', 'unknown')}) [{value.get('status', 'unknown')}]"
            )
        await update.message.reply_text(
            "\n".join(lines) + "\n\nНажми на аккаунт чтобы выбрать, 🗑 чтобы удалить.",
            reply_markup=accounts_manage_markup(data, selected_account=state.get("selected_account", "")),
        )
        return

    if text == BTN_LOGIN:
        accounts = data.get("accounts", {})
        if not accounts:
            await update.message.reply_text("Сначала добавь аккаунт.")
            return
        await update.message.reply_text(
            "Выбери аккаунт для входа:",
            reply_markup=accounts_select_markup(data, "acc_login"),
        )
        return

    if text == BTN_CHATS:
        message = await refresh_dialogs_for_user(user_id, data)
        await update.message.reply_text(message)
        return

    if text == BTN_PARSE_LINK:
        input_mode[user_id] = "await_parse_link"
        await update.message.reply_text(
            "Отправь ссылку на чат/канал для парса.\n"
            "Пример: @chatname или https://t.me/chatname",
            reply_markup=back_only_markup(),
        )
        return

    if text == BTN_TARGET:
        await update.message.reply_text(
            "Как выбрать target чат?",
            reply_markup=target_mode_markup(),
        )
        return

    if text == BTN_CURRENT:
        await cmd_current(update, context)
        return

    if text == BTN_RUN:
        context.args = []
        await cmd_run(update, context)
        return

    if text == BTN_IMPORT_SESSION:
        await update.message.reply_text(
            "Пришли файл .session как документ.\n"
            "Можно добавить подпись:\n"
            "name phone\n\n"
            "Если подписи нет, возьму name из имени файла,\n"
            "phone останется пустым."
        )
        return


async def on_document(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message or not update.message.document:
        return

    document = update.message.document
    if not document.file_name or not document.file_name.lower().endswith(".session"):
        await update.message.reply_text("Нужен файл с расширением .session")
        return

    user_id = update.effective_user.id
    data = load_data()
    state = ensure_user_state(data, user_id)

    account_name = Path(document.file_name).stem
    phone = ""

    caption = (update.message.caption or "").strip()
    if caption:
        parts = caption.split()
        if len(parts) >= 1:
            account_name = parts[0]
        if len(parts) >= 2:
            phone = parts[1]

    account_name = account_name.strip().replace(" ", "_")
    if not account_name:
        await update.message.reply_text("Не удалось определить имя аккаунта.")
        return

    SESSIONS_DIR.mkdir(parents=True, exist_ok=True)
    dst_path = SESSIONS_DIR / f"{account_name}.session"

    file = await context.bot.get_file(document.file_id)
    await file.download_to_drive(custom_path=str(dst_path))

    accounts = data.setdefault("accounts", {})
    current = accounts.get(account_name, {})
    accounts[account_name] = {
        "phone": phone or current.get("phone", ""),
        "session": str(dst_path),
        "status": current.get("status", "unknown"),
        "last_check": current.get("last_check", ""),
    }
    state["selected_account"] = account_name

    check_message = ""
    check_status = "unknown"
    try:
        cfg = build_account_config(account_name, accounts[account_name])
        client = await connect_telegram_client_with_fallback(cfg.session_name, cfg.api_id, cfg.api_hash)
        try:
            if await client.is_user_authorized():
                check_status = "ok"
                check_message = "Сессия валидна, аккаунт сразу готов к работе."
            else:
                check_status = "expired"
                check_message = "Сессия загружена, но не авторизована. Нажми 'Войти в аккаунт'."
        finally:
            await client.disconnect()
    except Exception as exc:
        check_status = f"error:{exc.__class__.__name__}"
        check_message = "Сессию добавил, но сейчас не удалось проверить авторизацию."

    accounts[account_name]["status"] = check_status
    accounts[account_name]["last_check"] = datetime.now(timezone.utc).isoformat()
    save_data(data)

    await update.message.reply_text(
        f".session импортирован. Аккаунт '{account_name}' добавлен и выбран.\n{check_message}",
        reply_markup=main_menu_markup(),
    )


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    if isinstance(update, Update) and update.effective_message is not None:
        await update.effective_message.reply_text(
            "Произошла ошибка во время обработки запроса. Попробуй еще раз."
        )


def validate_bot_token() -> str:
    token = os.getenv("TG_BOT_TOKEN")
    if not token:
        raise ValueError("Set TG_BOT_TOKEN environment variable.")
    return token


def build_application(token: str) -> Application:
    proxy_url = get_ptb_proxy_url()
    request = HTTPXRequest(
        connect_timeout=20.0,
        read_timeout=30.0,
        write_timeout=30.0,
        pool_timeout=10.0,
        media_write_timeout=60.0,
        httpx_kwargs={"trust_env": False},
    )
    app_builder = Application.builder().token(token).request(request)
    if proxy_url:
        app_builder = app_builder.proxy(proxy_url).get_updates_proxy(proxy_url)
    app = app_builder.build()
    job_queue = getattr(app, "_job_queue", None)
    if job_queue is not None:
        job_queue.run_repeating(check_sessions_job, interval=900, first=5)
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("add_account", cmd_add_account))
    app.add_handler(CommandHandler("accounts", cmd_accounts))
    app.add_handler(CommandHandler("select_account", cmd_select_account))
    app.add_handler(CommandHandler("login", cmd_login))
    app.add_handler(CommandHandler("chats", cmd_chats))
    app.add_handler(CommandHandler("set_sources", cmd_set_sources))
    app.add_handler(CommandHandler("set_target", cmd_set_target))
    app.add_handler(CommandHandler("current", cmd_current))
    app.add_handler(CommandHandler("run", cmd_run))
    app.add_handler(MessageHandler(filters.Document.ALL, on_document))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    app.add_error_handler(on_error)
    return app


async def run_polling_once(app: Application) -> None:
    await app.initialize()
    await app.start()
    await app.updater.start_polling(drop_pending_updates=True)
    try:
        await asyncio.Future()
    finally:
        await app.updater.stop()
        await app.stop()
        await app.shutdown()


async def run_bot_forever(token: str) -> None:
    while True:
        app = build_application(token)
        try:
            await run_polling_once(app)
            return
        except asyncio.CancelledError:
            raise
        except (NetworkError, TimedOut) as exc:
            print(f"Control bot network error: {exc}. Retry in 15s...")
            await asyncio.sleep(15)
        except Exception as exc:
            print(f"Control bot startup error: {exc}. Retry in 15s...")
            await asyncio.sleep(15)


def main() -> None:
    load_dotenv()
    SESSIONS_DIR.mkdir(parents=True, exist_ok=True)
    init_db()
    token = validate_bot_token()
    get_global_api_credentials()
    asyncio.run(run_bot_forever(token))


if __name__ == "__main__":
    main()
