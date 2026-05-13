import argparse
import asyncio
import json
import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from telethon import TelegramClient
from dotenv import load_dotenv
from telethon.errors import (
    ChannelPrivateError,
    ChatAdminRequiredError,
    FloodWaitError,
    PeerFloodError,
    RPCError,
    UserAlreadyParticipantError,
    UserChannelsTooMuchError,
    UserPrivacyRestrictedError,
)
from telethon.tl.functions.channels import InviteToChannelRequest
from telethon.tl.functions.messages import AddChatUserRequest
from telethon.tl.types import InputPeerChannel, InputPeerChat

try:
    import socks
except ImportError:
    socks = None


@dataclass
class AccountConfig:
    api_id: int
    api_hash: str
    session_name: str


def get_normalized_proxy_url() -> str | None:
    raw = os.getenv("TG_PROXY_URL", "").strip()
    if not raw:
        return None
    return raw


def get_telethon_proxy(proxy_url: str | None):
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


def read_env_int(name: str) -> int:
    value = os.getenv(name)
    if value is None:
        raise ValueError(f"Environment variable {name} is required.")
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be an integer.") from exc


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Parse users from one chat and invite them to another via user account."
    )
    parser.add_argument(
        "--source",
        required=True,
        help="Source chat to parse participants from: @username, chat ID, or invite link.",
    )
    parser.add_argument(
        "--target",
        required=True,
        help="Target chat to invite users to: @username, chat ID, or invite link.",
    )
    parser.add_argument(
        "--account",
        default=os.getenv("TG_ACCOUNT", ""),
        help="Account key from accounts file (multi-account mode).",
    )
    parser.add_argument(
        "--accounts-file",
        default=os.getenv("TG_ACCOUNTS_FILE", "accounts.json"),
        help="Path to JSON file with account profiles. Default: accounts.json.",
    )
    parser.add_argument(
        "--session",
        default=os.getenv("TG_SESSION", "invite_userbot"),
        help="Telethon session name override (default: invite_userbot or TG_SESSION env).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="How many users to invite at most. 0 means no limit.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=3.0,
        help="Delay (seconds) between invite attempts. Default: 3.",
    )
    return parser.parse_args()


def load_account_from_file(accounts_file: str, account_key: str) -> AccountConfig:
    file_path = Path(accounts_file)
    if not file_path.exists():
        raise ValueError(
            f"Accounts file not found: {accounts_file}. Create it or use env variables for single account."
        )

    try:
        data = json.loads(file_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Accounts file has invalid JSON: {accounts_file}") from exc

    accounts = data.get("accounts")
    if not isinstance(accounts, dict) or not accounts:
        raise ValueError("Accounts file must contain non-empty object 'accounts'.")

    key = account_key or data.get("default")
    if not key:
        raise ValueError("Specify --account or set 'default' in accounts file.")

    account = accounts.get(key)
    if not isinstance(account, dict):
        raise ValueError(f"Account '{key}' not found in {accounts_file}.")

    try:
        api_id = int(account["api_id"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"Account '{key}' must contain integer 'api_id'.") from exc

    api_hash = account.get("api_hash")
    if not api_hash:
        raise ValueError(f"Account '{key}' must contain non-empty 'api_hash'.")

    session_name = account.get("session") or f"invite_userbot_{key}"
    return AccountConfig(api_id=api_id, api_hash=api_hash, session_name=session_name)


def resolve_account_config(args: argparse.Namespace) -> AccountConfig:
    if args.account:
        account = load_account_from_file(args.accounts_file, args.account)
    else:
        accounts_file = Path(args.accounts_file)
        if accounts_file.exists():
            account = load_account_from_file(args.accounts_file, "")
        else:
            api_id = read_env_int("TG_API_ID")
            api_hash = os.getenv("TG_API_HASH")
            if not api_hash:
                raise ValueError("Environment variable TG_API_HASH is required.")
            account = AccountConfig(api_id=api_id, api_hash=api_hash, session_name=args.session)

    if args.session:
        account.session_name = args.session
    return account


async def invite_one(client: TelegramClient, target_input, user) -> str:
    try:
        if isinstance(target_input, InputPeerChannel):
            await client(InviteToChannelRequest(channel=target_input, users=[user]))
        elif isinstance(target_input, InputPeerChat):
            await client(AddChatUserRequest(chat_id=target_input.chat_id, user_id=user, fwd_limit=10))
        else:
            return "unsupported_target_type"
        return "invited"
    except UserAlreadyParticipantError:
        return "already_in_chat"
    except UserPrivacyRestrictedError:
        return "privacy_restricted"
    except UserChannelsTooMuchError:
        return "user_too_many_channels"
    except ChatAdminRequiredError:
        return "no_admin_rights"
    except ChannelPrivateError:
        return "target_chat_private"
    except PeerFloodError:
        return "peer_flood"
    except FloodWaitError as error:
        await asyncio.sleep(error.seconds + 1)
        try:
            if isinstance(target_input, InputPeerChannel):
                await client(InviteToChannelRequest(channel=target_input, users=[user]))
            elif isinstance(target_input, InputPeerChat):
                await client(
                    AddChatUserRequest(chat_id=target_input.chat_id, user_id=user, fwd_limit=10)
                )
            else:
                return "unsupported_target_type"
            return "invited_after_wait"
        except RPCError:
            return "failed_after_wait"
    except RPCError:
        return "rpc_error"


async def invite_users(
    source_ref: str,
    target_ref: str,
    account: AccountConfig,
    limit: int,
    delay: float,
) -> None:
    client = None
    last_exc: Exception | None = None
    for proxy_url in get_telethon_proxy_candidates():
        candidate = create_telegram_client(
            account.session_name,
            account.api_id,
            account.api_hash,
            proxy_url=proxy_url,
        )
        try:
            await candidate.start()
            client = candidate
            break
        except Exception as exc:
            last_exc = exc
            try:
                await candidate.disconnect()
            except Exception:
                pass
    if client is None:
        if last_exc is not None:
            raise last_exc
        raise RuntimeError("Failed to initialize Telegram client.")

    try:
        source_entity = await client.get_entity(source_ref)
        target_entity = await client.get_entity(target_ref)

        source_input = await client.get_input_entity(source_entity)
        target_input = await client.get_input_entity(target_entity)

        users = []
        async for participant in client.iter_participants(source_input):
            if participant.bot or participant.deleted:
                continue
            users.append(participant)
            if limit > 0 and len(users) >= limit:
                break

        if not users:
            print("No suitable users found in source chat.")
            return

        print(f"Collected {len(users)} users from source chat. Starting invites...")

        stats = {}
        for index, user in enumerate(users, start=1):
            result = await invite_one(client, target_input, user)
            stats[result] = stats.get(result, 0) + 1
            display_name = user.username or str(user.id)
            print(f"[{index}/{len(users)}] {display_name}: {result}")

            if result == "peer_flood":
                print("Stopped: Telegram temporary limit (peer flood).")
                break
            await asyncio.sleep(delay)

        print("\nDone. Result stats:")
        for key, value in stats.items():
            print(f"{key}: {value}")
    finally:
        await client.disconnect()


def main() -> None:
    load_dotenv()
    args = parse_args()
    account = resolve_account_config(args)
    asyncio.run(invite_users(args.source, args.target, account, args.limit, args.delay))


if __name__ == "__main__":
    main()
