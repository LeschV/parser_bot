import asyncio
import json
import os
import time
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional

from telethon import TelegramClient
from telethon.errors import FloodWaitError, RPCError, MessageNotModifiedError

CONFIG_PATH = "config.json"
STATE_PATH = "state.json"
MEDIA_DIR = "media_tmp"
EDIT_STATE_KEY = "edit_state"


class MediaDownloadTimeout(Exception):
    pass


class MediaTooLarge(Exception):
    pass


def load_json(path: str, default: Any) -> Any:
    if not os.path.exists(path):
        return default
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def save_json(path: str, data: Any) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(data, handle, ensure_ascii=False, indent=2)


def normalize_channel(value: str) -> str:
    raw = value.strip()
    raw = raw.replace("https://", "").replace("http://", "")
    if raw.startswith("t.me/"):
        raw = raw[5:]
    if raw.startswith("@"):
        raw = raw[1:]
    return raw


def build_footer(footer_text: str, ticket_link: str) -> str:
    link = ticket_link.strip()
    if link:
        return f"{footer_text} {link}".strip()
    return footer_text.strip()


def build_caption(text: str, footer: str) -> str:
    base = (text or "").strip()
    if base:
        return f"{base}\n\n{footer}".strip()
    return footer.strip()


def has_footer(text: str, footer: str) -> bool:
    if not footer:
        return True
    return footer in (text or "")


def ensure_footer(text: str, footer: str) -> str:
    base = (text or "").strip()
    if not footer:
        return base
    if footer in base:
        return base
    if base:
        return f"{base}\n\n{footer}".strip()
    return footer.strip()


def limit_text(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    if limit <= 3:
        return text[:limit]
    return text[: limit - 3] + "..."


def chunk_text(text: str, limit: int) -> List[str]:
    if len(text) <= limit:
        return [text]
    parts = []
    remaining = text
    while remaining:
        parts.append(remaining[:limit])
        remaining = remaining[limit:]
    return parts


async def edit_target_message(
    user_client: TelegramClient,
    target,
    target_message,
    source_message,
    footer: str,
    media_timeout_seconds: int,
    max_media_size_mb: float,
) -> None:
    caption = build_caption(source_message.raw_text or "", footer)
    if target_message.media:
        caption = limit_text(caption, 1024)
        if source_message.media:
            if max_media_size_mb > 0:
                size_mb = get_media_size_mb(source_message)
                if size_mb and size_mb > max_media_size_mb:
                    raise MediaTooLarge(
                        f"media too large ({size_mb:.1f} MB) for source {source_message.id}"
                    )
            print(f"[info] downloading media for source {source_message.id}")
            try:
                media_path = await asyncio.wait_for(
                    download_media(user_client, source_message, MEDIA_DIR),
                    timeout=media_timeout_seconds,
                )
            except asyncio.TimeoutError as exc:
                raise MediaDownloadTimeout(
                    f"media download timeout for source {source_message.id}"
                ) from exc
            if media_path:
                try:
                    await user_client.edit_message(target, target_message.id, caption, file=media_path)
                finally:
                    try:
                        os.remove(media_path)
                    except OSError:
                        pass
                return
        await user_client.edit_message(target, target_message.id, caption)
    else:
        caption = limit_text(caption, 4096)
        await user_client.edit_message(target, target_message.id, caption)


async def apply_footer_only(
    user_client: TelegramClient,
    target,
    target_message,
    footer: str,
) -> None:
    raw_text = target_message.raw_text or ""
    if has_footer(raw_text, footer):
        return
    updated = ensure_footer(raw_text, footer)
    if target_message.media:
        updated = limit_text(updated, 1024)
    else:
        updated = limit_text(updated, 4096)
    await user_client.edit_message(target, target_message.id, updated)


async def ensure_connected(client: TelegramClient, retries: int = 5, base_delay: float = 2.0) -> None:
    delay = base_delay
    for attempt in range(retries):
        if client.is_connected():
            return
        try:
            await client.connect()
            if client.is_connected():
                return
        except (OSError, RPCError) as exc:
            if attempt == retries - 1:
                raise
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)


async def safe_call(
    operation,
    client: Optional[TelegramClient] = None,
    retries: int = 5,
    base_delay: float = 2.0,
) -> bool:
    delay = base_delay
    last_exc: Optional[Exception] = None
    for attempt in range(retries):
        try:
            if client:
                await ensure_connected(client, retries=3, base_delay=base_delay)
            await operation()
            return True
        except MessageNotModifiedError:
            return True
        except FloodWaitError as exc:
            last_exc = exc
            await asyncio.sleep(exc.seconds + 1)
        except (OSError, RPCError) as exc:
            if attempt == 0:
                print(f"[warn] Потеряна связь. Пробую переподключиться... ({exc})")
            last_exc = exc
            if attempt == retries - 1:
                break
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)
    if last_exc:
        raise RuntimeError("Retry limit reached") from last_exc
    return False


async def download_media(client: TelegramClient, message, media_dir: str) -> Optional[str]:
    if not message.media:
        return None
    os.makedirs(media_dir, exist_ok=True)
    filename = f"{message.id}_{int(time.time())}"
    path = os.path.join(media_dir, filename)
    return await client.download_media(message, file=path)


def extract_group(messages, start_index: int) -> List:
    msg = messages[start_index]
    if not msg.grouped_id:
        return [msg]
    grouped_id = msg.grouped_id
    group = []
    idx = start_index
    while idx < len(messages) and messages[idx].grouped_id == grouped_id:
        group.append(messages[idx])
        idx += 1
    return group


async def iter_unique_posts(
    client: TelegramClient,
    channel: str,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    require_media: bool = False,
    min_id: int = 0,
):
    last_grouped_id = None
    async for msg in client.iter_messages(
        channel,
        reverse=True,
        offset_date=start_date,
        min_id=min_id,
    ):
        if start_date and msg.date and msg.date < start_date:
            continue
        if end_date and msg.date and msg.date >= end_date:
            break
        if msg.grouped_id:
            if msg.grouped_id == last_grouped_id:
                continue
            last_grouped_id = msg.grouped_id
        else:
            last_grouped_id = None
        if require_media and not msg.media:
            continue
        if msg.raw_text or msg.media:
            yield msg


async def send_text(bot_client: TelegramClient, target, text: str) -> None:
    for part in chunk_text(text, 4096):
        await bot_client.send_message(target, part)


async def send_media_group(
    user_client: TelegramClient,
    bot_client: TelegramClient,
    target,
    messages: List,
    caption: str,
) -> None:
    files = []
    for msg in messages:
        media_path = await download_media(user_client, msg, MEDIA_DIR)
        if media_path:
            files.append(media_path)

    if not files:
        await send_text(bot_client, target, caption)
        return

    if len(caption) > 1024:
        await bot_client.send_file(target, files)
        await send_text(bot_client, target, caption)
    else:
        await bot_client.send_file(target, files, caption=caption)

    for path in files:
        try:
            os.remove(path)
        except OSError:
            pass


async def post_message(
    user_client: TelegramClient,
    bot_client: TelegramClient,
    target,
    messages: List,
    footer: str,
) -> None:
    text_source = ""
    for msg in messages:
        if msg.raw_text:
            text_source = msg.raw_text
            break

    caption = build_caption(text_source, footer)

    if any(msg.media for msg in messages):
        await send_media_group(user_client, bot_client, target, messages, caption)
    else:
        await send_text(bot_client, target, caption)


async def maybe_send_ad(bot_client: TelegramClient, target, state: Dict[str, Any], config: Dict[str, Any]) -> None:
    if not config.get("ad_enabled", False):
        return

    every_n = int(config.get("ad_every_n_posts", 0))
    if every_n <= 0:
        return

    state["post_count"] = int(state.get("post_count", 0)) + 1
    if state["post_count"] % every_n != 0:
        return

    ad_text = str(config.get("ad_text", "")).strip()
    if ad_text:
        await send_text(bot_client, target, ad_text)


def parse_start_date(value: str) -> datetime:
    raw = value.strip()
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        parsed = datetime.strptime(raw, "%Y-%m-%d")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def normalize_dt(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def get_media_size_mb(message) -> Optional[float]:
    size = None
    file_obj = getattr(message, "file", None)
    if file_obj:
        size = getattr(file_obj, "size", None)
    if not size:
        return None
    return size / (1024 * 1024)


async def load_messages_by_ids(client: TelegramClient, channel: str, ids: List[int]) -> List:
    if not ids:
        return []
    messages = await client.get_messages(channel, ids=ids)
    if not isinstance(messages, list):
        messages = [messages]
    result = [msg for msg in messages if msg]
    result.sort(key=lambda msg: normalize_dt(msg.date))
    return result


async def iter_messages_by_ids(
    client: TelegramClient,
    channel: str,
    ids: List[int],
    batch_size: int = 50,
):
    if not ids:
        return
    sorted_ids = sorted(ids)
    for idx in range(0, len(sorted_ids), batch_size):
        batch = sorted_ids[idx : idx + batch_size]
        for msg in await load_messages_by_ids(client, channel, batch):
            yield msg


class SourceState:
    def __init__(
        self,
        name: str,
        iterator,
        buffer: Optional[List] = None,
        pending: Optional = None,
        last_fetched_id: int = 0,
    ):
        self.name = name
        self.iterator = iterator
        self.buffer = buffer or []
        self.pending = pending
        self.last_fetched_id = last_fetched_id
        self.exhausted = False


async def fill_source_buffer(state: SourceState, until_dt: datetime) -> None:
    while not state.exhausted:
        msg = state.pending
        state.pending = None
        if not msg:
            try:
                msg = await state.iterator.__anext__()
            except StopAsyncIteration:
                state.exhausted = True
                return
        state.last_fetched_id = max(state.last_fetched_id, msg.id)
        msg_dt = normalize_dt(msg.date)
        if msg_dt <= until_dt:
            state.buffer.append(msg)
            continue
        state.pending = msg
        return


def prune_source_buffer(state: SourceState, cutoff_dt: datetime) -> None:
    while state.buffer and normalize_dt(state.buffer[0].date) < cutoff_dt:
        state.buffer.pop(0)


def pick_best_candidate(
    sources: List[SourceState],
    target_dt: datetime,
    preferred_delta: timedelta,
    max_delta: timedelta,
    used_ids_map: Dict[str, set],
    prefer_no_media: bool,
):
    best_state = None
    best_msg = None
    best_score = None
    for state in sources:
        used_ids = used_ids_map.get(state.name, set())
        for msg in state.buffer:
            if msg.id in used_ids:
                continue
            msg_dt = normalize_dt(msg.date)
            diff = abs(msg_dt - target_dt)
            if diff > max_delta:
                continue
            tier = 0 if diff <= preferred_delta else 1
            media_penalty = 0
            if prefer_no_media and msg.media:
                media_penalty = 1
            score = (tier, media_penalty, diff)
            if best_score is None or score < best_score:
                best_score = score
                best_state = state
                best_msg = msg
    if best_state and best_msg:
        best_state.buffer.remove(best_msg)
    return best_state, best_msg


class SourceCursor:
    def __init__(self, name: str, iterator):
        self.name = name
        self.iterator = iterator

    async def next_message(self):
        try:
            return await self.iterator.__anext__()
        except StopAsyncIteration:
            return None


async def process_channel(
    user_client: TelegramClient,
    bot_client: TelegramClient,
    target,
    channel: str,
    state: Dict[str, Any],
    config: Dict[str, Any],
    footer: str,
) -> None:
    channels_state = state.setdefault("channels", {})
    last_id = int(channels_state.get(channel, 0))
    fetch_limit = int(config.get("fetch_limit", 50))

    if last_id == 0 and config.get("skip_initial", True):
        latest = await user_client.get_messages(channel, limit=1)
        if latest:
            channels_state[channel] = latest[0].id
            save_json(STATE_PATH, state)
        return

    messages = [
        msg
        async for msg in user_client.iter_messages(
            channel,
            min_id=last_id,
            limit=fetch_limit,
            reverse=True,
        )
    ]
    if messages and messages[-1].grouped_id:
        trailing_group = messages[-1].grouped_id
        drop_index = len(messages)
        while drop_index > 0 and messages[drop_index - 1].grouped_id == trailing_group:
            drop_index -= 1
        if drop_index > 0:
            messages = messages[:drop_index]
    if not messages:
        return

    idx = 0
    while idx < len(messages):
        group = extract_group(messages, idx)
        max_id = max(msg.id for msg in group)
        try:
            await post_message(user_client, bot_client, target, group, footer)
            channels_state[channel] = max_id
            try:
                await maybe_send_ad(bot_client, target, state, config)
            except FloodWaitError as exc:
                await asyncio.sleep(exc.seconds + 1)
            except Exception as exc:
                print(f"[warn] ad post failed: {exc}")
            save_json(STATE_PATH, state)
        except FloodWaitError as exc:
            await asyncio.sleep(exc.seconds + 1)
            continue
        idx += len(group)


async def run_repost(config: Dict[str, Any]) -> None:
    api_id = config.get("api_id")
    api_hash = config.get("api_hash")
    bot_token = config.get("bot_token")
    target_channel = config.get("target_channel")
    source_channels = config.get("source_channels", [])

    if not all([api_id, api_hash, bot_token, target_channel, source_channels]):
        raise SystemExit("Config is missing required fields.")

    normalized_sources = [normalize_channel(ch) for ch in source_channels]
    footer = build_footer(
        str(config.get("footer_text", "Для покупки билета писать сюда ->")),
        str(config.get("ticket_link", "LINK_HERE")),
    )

    state = load_json(STATE_PATH, {"channels": {}, "post_count": 0})

    user_client = TelegramClient("user_session", api_id, api_hash)
    bot_client = TelegramClient("bot_session", api_id, api_hash)

    await user_client.start()
    await bot_client.start(bot_token=bot_token)
    me = await user_client.get_me()
    if getattr(me, "bot", False):
        raise SystemExit(
            "User session is logged in as a bot. Delete user_session.session and rerun. "
            "When prompted, enter your phone number (not the bot token)."
        )

    poll_interval = int(config.get("poll_interval_seconds", 30))

    while True:
        for channel in normalized_sources:
            try:
                await process_channel(
                    user_client,
                    bot_client,
                    target_channel,
                    channel,
                    state,
                    config,
                    footer,
                )
            except FloodWaitError as exc:
                await asyncio.sleep(exc.seconds + 1)
            except Exception as exc:
                print(f"[warn] channel {channel}: {exc}")
        await asyncio.sleep(poll_interval)


async def run_edit(config: Dict[str, Any]) -> None:
    api_id = config.get("api_id")
    api_hash = config.get("api_hash")
    target_channel = config.get("target_channel")
    source_channels = config.get("source_channels", [])
    start_date_raw = config.get("start_date")
    jump_date_raw = config.get("jump_date")
    edit_targets_with_media_only = bool(config.get("edit_targets_with_media_only", False))
    edit_require_media_sources = bool(config.get("edit_require_media_sources", False))
    media_timeout_seconds = int(config.get("media_timeout_seconds", 180))
    media_timeout_action = str(config.get("media_timeout_action", "stop")).lower()
    max_media_size_mb = float(config.get("max_media_size_mb", 0))

    if not all([api_id, api_hash, target_channel, source_channels, start_date_raw]):
        raise SystemExit("Config is missing required fields for edit mode.")

    start_date = parse_start_date(str(start_date_raw))
    jump_date = parse_start_date(str(jump_date_raw)) if jump_date_raw else None
    jump_pending = jump_date is not None and jump_date > start_date
    normalized_sources = [normalize_channel(ch) for ch in source_channels]
    footer = build_footer(
        str(config.get("footer_text", "Для покупки билета писать сюда ->")),
        str(config.get("ticket_link", "LINK_HERE")),
    )

    user_client = TelegramClient("user_session", api_id, api_hash)
    await user_client.start()
    me = await user_client.get_me()
    if getattr(me, "bot", False):
        raise SystemExit(
            "User session is logged in as a bot. Delete user_session.session and rerun. "
            "When prompted, enter your phone number (not the bot token)."
        )

    def build_sources(phase_start: datetime, phase_end: Optional[datetime], last_ids: Dict[str, int]):
        return [
            SourceCursor(
                name,
                iter_unique_posts(
                    user_client,
                    name,
                    phase_start,
                    phase_end,
                    edit_require_media_sources,
                    min_id=last_ids.get(name, 0),
                ),
            )
            for name in normalized_sources
        ]

    state = load_json(STATE_PATH, {})
    edit_state = state.get(EDIT_STATE_KEY, {})
    last_target_id = int(edit_state.get("last_target_id", 0))
    last_source_ids = {
        key: int(value) for key, value in edit_state.get("last_source_ids", {}).items()
    }
    source_index = int(edit_state.get("source_index", 0))
    jump_done = bool(edit_state.get("jump_done", False))
    jump_pending = jump_date is not None and jump_date > start_date and not jump_done
    phase_start = jump_date if jump_done and jump_date else start_date
    phase_end = jump_date if jump_pending else None

    def save_progress() -> None:
        state[EDIT_STATE_KEY] = {
            "last_target_id": last_target_id,
            "last_source_ids": last_source_ids,
            "source_index": source_index,
            "jump_done": not jump_pending,
        }
        save_json(STATE_PATH, state)

    sources = build_sources(phase_start, phase_end, last_source_ids)
    edited = 0
    stop = False
    processed_targets = 0
    skipped_targets = 0
    log_every_n = int(config.get("edit_log_every_n", 25))

    try:
        while True:
            try:
                async for target_msg in iter_unique_posts(
                    user_client,
                    target_channel,
                    require_media=False,
                    min_id=last_target_id,
                ):
                    processed_targets += 1
                    current_target_id = target_msg.id
                    if edit_targets_with_media_only and not target_msg.media:
                        skipped_targets += 1
                        last_target_id = current_target_id
                        if log_every_n > 0 and processed_targets % log_every_n == 0:
                            print(
                                f"[progress] edited={edited} processed={processed_targets} skipped={skipped_targets}"
                            )
                        print(f"[skip] target {current_target_id}: no media")
                        save_progress()
                        continue

                    print(f"[found] target {current_target_id}: has_media={bool(target_msg.media)}")
                    while True:
                        if not sources:
                            if jump_pending:
                                sources = build_sources(jump_date, None, last_source_ids)
                                jump_pending = False
                                source_index = 0
                                print(f"[info] jump to {jump_date.date()} for all sources")
                                save_progress()
                                continue
                            stop = True
                            break
                        if source_index >= len(sources):
                            source_index = 0
                        source = sources[source_index]
                        src_msg = await source.next_message()
                        if not src_msg:
                            sources.pop(source_index)
                            continue
                        try:
                            print(
                                f"[found] source {source.name} msg {src_msg.id}: has_media={bool(src_msg.media)}"
                            )
                            await safe_call(
                                lambda: edit_target_message(
                                    user_client,
                                    target_channel,
                                    target_msg,
                                    src_msg,
                                    footer,
                                    media_timeout_seconds,
                                    max_media_size_mb,
                                ),
                                client=user_client,
                            )
                            edited += 1
                            last_target_id = current_target_id
                            last_source_ids[source.name] = src_msg.id
                            source_index += 1
                            save_progress()
                            if log_every_n > 0 and edited % log_every_n == 0:
                                print(
                                    f"[progress] edited={edited} processed={processed_targets} skipped={skipped_targets}"
                                )
                        except (MediaDownloadTimeout, MediaTooLarge) as exc:
                            if media_timeout_action == "skip":
                                print(f"[warn] {exc}. Пропускаю источник и иду дальше.")
                                last_source_ids[source.name] = src_msg.id
                                source_index += 1
                                save_progress()
                                continue
                            print(f"[warn] {exc}. Остановлено для перезапуска.")
                            stop = True
                            break
                        except (OSError, RPCError, RuntimeError) as exc:
                            print(f"[warn] Потеряна связь. Остановлено для перезапуска. ({exc})")
                            stop = True
                            break
                        except Exception as exc:
                            print(f"[warn] edit failed for {current_target_id}: {exc}")
                        break
                    if stop:
                        break
                break
            except (OSError, RPCError) as exc:
                print(f"[warn] Потеряна связь. Пробую переподключиться... ({exc})")
                await asyncio.sleep(5)
                continue
            if stop:
                break
    except (KeyboardInterrupt, asyncio.CancelledError):
        print("[info] Остановлено пользователем. Прогресс сохранен.")
        save_progress()
        return

    print(f"Edited {edited} posts.")


async def run_edit_date(config: Dict[str, Any]) -> None:
    api_id = config.get("api_id")
    api_hash = config.get("api_hash")
    target_channel = config.get("target_channel")
    source_channels = config.get("source_channels", [])
    start_date_raw = config.get("start_date")
    jump_date_raw = config.get("jump_date")
    edit_targets_with_media_only = bool(config.get("edit_targets_with_media_only", False))
    edit_require_media_sources = bool(config.get("edit_require_media_sources", False))
    media_timeout_seconds = int(config.get("media_timeout_seconds", 180))
    media_timeout_action = str(config.get("media_timeout_action", "stop")).lower()
    max_media_size_mb = float(config.get("max_media_size_mb", 0))
    log_every_n = int(config.get("edit_log_every_n", 25))
    preferred_days = int(config.get("edit_date_window_days", 3))
    max_days = int(config.get("edit_date_window_max_days", 7))
    edit_process_skips_only = bool(config.get("edit_process_skips_only", False))
    edit_record_skips = bool(config.get("edit_record_skips", True))
    edit_target_id_list = str(config.get("edit_target_id_list", "")).strip().lower()
    edit_footer_only = bool(config.get("edit_footer_only", False))

    if not all([api_id, api_hash, target_channel, source_channels, start_date_raw]):
        raise SystemExit("Config is missing required fields for edit mode.")

    if max_days < preferred_days:
        max_days = preferred_days

    start_date = parse_start_date(str(start_date_raw))
    if jump_date_raw:
        print("[info] edit_match_mode=date: jump_date игнорируется")
    normalized_sources = [normalize_channel(ch) for ch in source_channels]
    footer = build_footer(
        str(config.get("footer_text", "Для покупки билета писать сюда ->")),
        str(config.get("ticket_link", "LINK_HERE")),
    )

    user_client = TelegramClient("user_session", api_id, api_hash)
    await user_client.start()
    me = await user_client.get_me()
    if getattr(me, "bot", False):
        raise SystemExit(
            "User session is logged in as a bot. Delete user_session.session and rerun. "
            "When prompted, enter your phone number (not the bot token)."
        )

    preferred_delta = timedelta(days=preferred_days)
    max_delta = timedelta(days=max_days)

    state = load_json(STATE_PATH, {})
    edit_state = state.get(EDIT_STATE_KEY, {})
    last_target_id = int(edit_state.get("last_target_id", 0))
    last_source_ids = {
        key: int(value) for key, value in edit_state.get("last_source_ids", {}).items()
    }
    buffer_ids_map = edit_state.get("source_buffers", {})
    pending_ids_map = edit_state.get("pending_source_ids", {})
    skipped_target_ids = {int(value) for value in edit_state.get("skipped_target_ids", [])}
    used_source_ids_raw = edit_state.get("used_source_ids", {})
    used_source_ids_map = {
        name: {int(value) for value in used_source_ids_raw.get(name, [])}
        for name in normalized_sources
    }
    text_only_target_ids = {
        int(value) for value in edit_state.get("text_only_target_ids", [])
    }
    missing_footer_target_ids = {
        int(value) for value in edit_state.get("missing_footer_target_ids", [])
    }

    sources: List[SourceState] = []
    for name in normalized_sources:
        iterator = iter_unique_posts(
            user_client,
            name,
            start_date,
            None,
            edit_require_media_sources,
            min_id=last_source_ids.get(name, 0),
        )
        buffer_ids = [int(value) for value in buffer_ids_map.get(name, [])]
        buffer_msgs = await load_messages_by_ids(user_client, name, buffer_ids)
        pending_id = int(pending_ids_map.get(name, 0) or 0)
        pending_msg = None
        if pending_id:
            pending_msgs = await load_messages_by_ids(user_client, name, [pending_id])
            pending_msg = pending_msgs[0] if pending_msgs else None
        last_fetched_id = int(last_source_ids.get(name, 0))
        if buffer_msgs:
            last_fetched_id = max(last_fetched_id, buffer_msgs[-1].id)
        if pending_msg:
            last_fetched_id = max(last_fetched_id, pending_msg.id)
        sources.append(SourceState(name, iterator, buffer_msgs, pending_msg, last_fetched_id))

    def save_progress() -> None:
        state[EDIT_STATE_KEY] = {
            "last_target_id": last_target_id,
            "last_source_ids": {src.name: src.last_fetched_id for src in sources},
            "source_buffers": {src.name: [msg.id for msg in src.buffer] for src in sources},
            "pending_source_ids": {
                src.name: src.pending.id if src.pending else 0 for src in sources
            },
            "skipped_target_ids": sorted(skipped_target_ids),
            "used_source_ids": {
                name: sorted(values) for name, values in used_source_ids_map.items()
            },
            "text_only_target_ids": sorted(text_only_target_ids),
            "missing_footer_target_ids": sorted(missing_footer_target_ids),
            "match_mode": "date",
        }
        save_json(STATE_PATH, state)

    processed_targets = 0
    skipped_targets = 0
    edited = 0
    stop = False

    selected_target_ids: Optional[set] = None
    if edit_target_id_list:
        if edit_target_id_list == "skipped":
            selected_target_ids = skipped_target_ids
        elif edit_target_id_list == "text_only":
            selected_target_ids = text_only_target_ids
        elif edit_target_id_list == "missing_footer":
            selected_target_ids = missing_footer_target_ids
        else:
            raise SystemExit(f"Unknown edit_target_id_list: {edit_target_id_list}")
    elif edit_process_skips_only:
        selected_target_ids = skipped_target_ids

    if selected_target_ids is not None and not selected_target_ids:
        print("[info] Нет сохраненных целей для обработки.")
        return

    enforce_media_only = edit_targets_with_media_only
    if edit_target_id_list == "text_only":
        enforce_media_only = False

    try:
        while True:
            try:
                if selected_target_ids is not None:
                    target_iter = iter_messages_by_ids(
                        user_client,
                        target_channel,
                        sorted(selected_target_ids),
                    )
                else:
                    target_iter = iter_unique_posts(
                        user_client,
                        target_channel,
                        require_media=False,
                        min_id=last_target_id,
                    )
                async for target_msg in target_iter:
                    processed_targets += 1
                    current_target_id = target_msg.id
                    if selected_target_ids is not None and current_target_id not in selected_target_ids:
                        continue
                    if edit_footer_only:
                        try:
                            await safe_call(
                                lambda: apply_footer_only(
                                    user_client, target_channel, target_msg, footer
                                ),
                                client=user_client,
                            )
                            missing_footer_target_ids.discard(current_target_id)
                            save_progress()
                            edited += 1
                            if log_every_n > 0 and edited % log_every_n == 0:
                                print(
                                    f"[progress] edited={edited} processed={processed_targets} skipped={skipped_targets}"
                                )
                        except (OSError, RPCError, RuntimeError) as exc:
                            print(f"[warn] Потеряна связь. Остановлено для перезапуска. ({exc})")
                            stop = True
                            break
                        except Exception as exc:
                            print(f"[warn] edit failed for {current_target_id}: {exc}")
                        continue
                    if enforce_media_only and not target_msg.media:
                        skipped_targets += 1
                        last_target_id = current_target_id
                        print(f"[skip] target {current_target_id}: no media")
                        if edit_record_skips:
                            skipped_target_ids.add(current_target_id)
                        if log_every_n > 0 and processed_targets % log_every_n == 0:
                            print(
                                f"[progress] edited={edited} processed={processed_targets} skipped={skipped_targets}"
                            )
                        save_progress()
                        continue

                    target_dt = normalize_dt(target_msg.date)
                    upper_dt = target_dt + max_delta
                    lower_dt = target_dt - max_delta

                    for src in sources:
                        await fill_source_buffer(src, upper_dt)
                        prune_source_buffer(src, lower_dt)

                    while True:
                        src_state, src_msg = pick_best_candidate(
                            sources,
                            target_dt,
                            preferred_delta,
                            max_delta,
                            used_source_ids_map,
                            prefer_no_media=not target_msg.media,
                        )
                        if not src_msg:
                            last_target_id = current_target_id
                            print(
                                f"[skip] target {current_target_id}: no source within +/-{max_days}d"
                            )
                        if edit_record_skips:
                            skipped_target_ids.add(current_target_id)
                        save_progress()
                        if all(src.exhausted for src in sources) and not any(
                            src.buffer or src.pending for src in sources
                        ):
                            stop = True
                        break
                    
                        diff = abs(normalize_dt(src_msg.date) - target_dt)
                        diff_days = round(diff.total_seconds() / 86400, 2)
                        print(
                            f"[match] target {current_target_id} -> {src_state.name} {src_msg.id} (Δ{diff_days}d)"
                        )
                        try:
                            await safe_call(
                                lambda: edit_target_message(
                                    user_client,
                                    target_channel,
                                    target_msg,
                                    src_msg,
                                    footer,
                                    media_timeout_seconds,
                                    max_media_size_mb,
                                ),
                                client=user_client,
                            )
                            edited += 1
                            last_target_id = current_target_id
                            used_source_ids_map.setdefault(src_state.name, set()).add(src_msg.id)
                            skipped_target_ids.discard(current_target_id)
                            text_only_target_ids.discard(current_target_id)
                            missing_footer_target_ids.discard(current_target_id)
                            save_progress()
                            if log_every_n > 0 and edited % log_every_n == 0:
                                print(
                                    f"[progress] edited={edited} processed={processed_targets} skipped={skipped_targets}"
                                )
                            break
                        except (MediaDownloadTimeout, MediaTooLarge) as exc:
                            if media_timeout_action == "skip":
                                print(f"[warn] {exc}. Пропускаю источник и ищу другой.")
                                used_source_ids_map.setdefault(src_state.name, set()).add(src_msg.id)
                                save_progress()
                                continue
                            print(f"[warn] {exc}. Остановлено для перезапуска.")
                            stop = True
                            break
                        except (OSError, RPCError, RuntimeError) as exc:
                            print(f"[warn] Потеряна связь. Остановлено для перезапуска. ({exc})")
                            stop = True
                            break
                        except Exception as exc:
                            print(f"[warn] edit failed for {current_target_id}: {exc}")
                            break
                            stop = True
                            break
                        except Exception as exc:
                            print(f"[warn] edit failed for {current_target_id}: {exc}")
                            break
                    if stop:
                        break
                break
            except (OSError, RPCError) as exc:
                print(f"[warn] Потеряна связь. Пробую переподключиться... ({exc})")
                await asyncio.sleep(5)
                continue
            if stop:
                break
    except (KeyboardInterrupt, asyncio.CancelledError):
        print("[info] Остановлено пользователем. Прогресс сохранен.")
        save_progress()
        return

    print(f"Edited {edited} posts.")


async def run_scan(config: Dict[str, Any]) -> None:
    api_id = config.get("api_id")
    api_hash = config.get("api_hash")
    target_channel = config.get("target_channel")
    scan_start_date_raw = config.get("scan_start_date")
    start_date_raw = config.get("start_date")

    if not all([api_id, api_hash, target_channel]):
        raise SystemExit("Config is missing required fields for scan mode.")

    footer = build_footer(
        str(config.get("footer_text", "Для покупки билета писать сюда ->")),
        str(config.get("ticket_link", "")),
    )

    scan_start = None
    if scan_start_date_raw:
        scan_start = parse_start_date(str(scan_start_date_raw))
    elif start_date_raw:
        scan_start = parse_start_date(str(start_date_raw))

    user_client = TelegramClient("user_session", api_id, api_hash)
    await user_client.start()
    me = await user_client.get_me()
    if getattr(me, "bot", False):
        raise SystemExit(
            "User session is logged in as a bot. Delete user_session.session and rerun. "
            "When prompted, enter your phone number (not the bot token)."
        )

    state = load_json(STATE_PATH, {})
    edit_state = state.get(EDIT_STATE_KEY, {})
    text_only_target_ids = {
        int(value) for value in edit_state.get("text_only_target_ids", [])
    }
    missing_footer_target_ids = {
        int(value) for value in edit_state.get("missing_footer_target_ids", [])
    }

    scanned = 0
    for msg in [m async for m in iter_unique_posts(user_client, target_channel, scan_start)]:
        scanned += 1
        raw_text = msg.raw_text or ""
        if not msg.media:
            text_only_target_ids.add(msg.id)
        if not has_footer(raw_text, footer):
            missing_footer_target_ids.add(msg.id)

    edit_state["text_only_target_ids"] = sorted(text_only_target_ids)
    edit_state["missing_footer_target_ids"] = sorted(missing_footer_target_ids)
    edit_state["scan_footer"] = footer
    state[EDIT_STATE_KEY] = edit_state
    save_json(STATE_PATH, state)

    print(
        f"Scan done. total={scanned} text_only={len(text_only_target_ids)} "
        f"missing_footer={len(missing_footer_target_ids)}"
    )


async def run() -> None:
    config = load_json(CONFIG_PATH, None)
    if not config:
        raise SystemExit("Config not found. Copy config.example.json to config.json and fill it.")

    mode = str(config.get("mode", "repost")).lower()
    if mode == "scan":
        await run_scan(config)
    elif mode == "edit":
        match_mode = str(config.get("edit_match_mode", "order")).lower()
        if match_mode == "date":
            await run_edit_date(config)
        else:
            await run_edit(config)
    else:
        await run_repost(config)


if __name__ == "__main__":
    asyncio.run(run())
