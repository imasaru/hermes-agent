"""LINE Messaging API adapter: aiohttp webhook (signature-verified) → BasePlatformAdapter.

* Reply token preferred (free, single-use, ~60s TTL), metered Push as fallback.
* Slow-LLM postback button past ``slow_response_threshold`` (45s; 0 disables): the reply
  token is burned on a Template Buttons bubble; the tap yields a fresh free token that
  delivers the cached answer (PENDING → READY → DELIVERED, ERROR on cancel). Mid-turn
  progress/status sends (``_interim_send`` metadata / busy-ack prefixes) bypass the cache;
  a stale or vanished mapping falls through to a live wire send (#106446).
* Three allowlists (users U…, groups C…, rooms R…); ``LINE_ALLOW_ALL_USERS`` is dev-only.
* Media via public HTTPS only: local files served under ``/line/media/<token>/<name>``
  (allowed-roots guard); ``LINE_PUBLIC_URL`` overrides host:port behind tunnels/wildcards.
* ≤5 message objects per call; text chunked at 4500 chars (bubble hard limit 5000).
"""

from __future__ import annotations

import asyncio
import contextvars
import base64
import contextlib
import enum
import hashlib
import hmac
import importlib.util
import json
import logging
import mimetypes
import os
import re
import secrets
from datetime import datetime, timezone as _dt_timezone, timedelta, tzinfo
from zoneinfo import ZoneInfo
import sys
import tempfile
import time
import traceback
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import quote as _urlquote

from agent.i18n import t
from gateway.platforms._shared import (
    get_scoped_secret as _get_scoped_secret, secrets_match, seed_extra_from_env as _seed_extra_from_env, send_error
)
from gateway.platforms.base import (
    gateway_trust_env, BasePlatformAdapter, SendResult, describe_proxy_error, env_proxy_for_redaction,
    cache_audio_from_bytes_async, cache_document_from_bytes_async, cache_image_from_bytes_async,
    cache_video_from_bytes_async,
)
from gateway.platforms.helpers import MessageDeduplicator, cancel_task
from gateway.platforms.event import MessageEvent, MessageType
from gateway.config import Platform
try:  # packaged (production) context uses relative import; standalone import (tests) uses absolute
    from .reply_dedup import ReplyDeduplicator, signature
except ImportError:  # pragma: no cover - test-only import path
    # The test loader (tests/gateway/_plugin_adapter_loader.py) imports adapter.py as a
    # standalone module with no parent package, so the relative import above and a bare
    # top-level ``from reply_dedup import ...`` both fail. Load reply_dedup.py from this
    # file's directory by path, registered under a unique module name so it can't collide.
    _reply_dedup_spec = importlib.util.spec_from_file_location(
        "hermes_line_reply_dedup", Path(__file__).with_name("reply_dedup.py"))
    _reply_dedup = importlib.util.module_from_spec(_reply_dedup_spec)
    sys.modules["hermes_line_reply_dedup"] = _reply_dedup
    _reply_dedup_spec.loader.exec_module(_reply_dedup)
    ReplyDeduplicator = _reply_dedup.ReplyDeduplicator
    signature = _reply_dedup.signature

logger = logging.getLogger(__name__)

LINE_REPLY_URL = "https://api.line.me/v2/bot/message/reply"
LINE_PUSH_URL = "https://api.line.me/v2/bot/message/push"
LINE_LOADING_URL = "https://api.line.me/v2/bot/chat/loading/start"
LINE_MARK_AS_READ_URL = "https://api.line.me/v2/bot/chat/markAsRead"
LINE_CONTENT_URL_FMT = "https://api-data.line.me/v2/bot/message/{message_id}/content"
LINE_BOT_INFO_URL = "https://api.line.me/v2/bot/info"
LINE_GROUP_MEMBER_PROFILE_URL_FMT = "https://api.line.me/v2/bot/group/{group_id}/member/{user_id}"
LINE_ROOM_MEMBER_PROFILE_URL_FMT = "https://api.line.me/v2/bot/room/{room_id}/member/{user_id}"
LINE_GROUP_PROFILE_URL = "https://api.line.me/v2/bot/group/{group_id}/summary"
LINE_ROOM_PROFILE_URL = "https://api.line.me/v2/bot/room/{room_id}/summary"
BEEPER_FALLBACK_TTL_SECONDS = 600  # rate-cap window
BEEPER_FALLBACK_ECHO_TTL_SECONDS = 1800  # default echo-guard window (configurable)
LINE_MESSAGE_ID_DEDUP_TTL_SECONDS = 86400
BEEPER_FALLBACK_MAX_PER_WINDOW = 5  # per chat, stops 429 → fallback → echo loops
_BEEPER_ERROR_BODY_MAX = 300
LINE_PER_BUBBLE_CHARS = 5000  # LINE hard limit
LINE_SAFE_BUBBLE_CHARS = 4500  # conservative chunking limit
LINE_MAX_MESSAGES_PER_CALL = 5
LINE_REPLY_TOKEN_TTL_SECONDS = 50  # below LINE's ~60s
LINE_REPLY_TOKEN_FIFO_MAX = 10  # per chat, per-message reply tokens kept (HERMES_LINE_TOKEN_PER_MESSAGE)
# Inbound LINE message id whose turn is running in this task context; set around handle_message so
# the processing task (and its typing/slow-button task) inherits it. Explicit reply_to wins over it.
_CURRENT_LINE_MESSAGE_ID: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "line_current_message_id", default=None)
WEBHOOK_BODY_MAX_BYTES = 1_048_576  # 1 MiB — webhooks are tiny JSON
DEFAULT_WEBHOOK_PORT = 8646
DEFAULT_WEBHOOK_PATH = "/line/webhook"
DEFAULT_MEDIA_PATH_PREFIX = "/line/media"
# ``None`` → asyncio binds BOTH address families (mirrors gateway/platforms/webhook.py).
# "0.0.0.0" is unreachable on IPv6-only networks (Fly.io 6PN → 502s); "::" breaks IPv4
# loopback probes on IPV6_V6ONLY=1 hosts. Pin via ``LINE_HOST`` / ``extra.host``.
DEFAULT_HOST = None
_WILDCARD_HOSTS = frozenset({"0.0.0.0", "::", ""})  # LINE can't fetch media from these → public URL required
DEFAULT_SLOW_RESPONSE_THRESHOLD = 45.0  # seconds; 0 disables the postback button
# Catalog keys of the default copy (operators override per key via LINE_*_TEXT / extra.*);
# resolved through ``t()`` in ``__init__``/at send time, never at import.
DEFAULT_PENDING_REPLY_TEXT_KEY = "platform.line.pending.still_thinking"
DEFAULT_BUTTON_LABEL_KEY = "platform.line.pending.button_label"  # LINE caps postback labels at 20 chars
DEFAULT_DELIVERED_TEXT_KEY = "platform.line.pending.delivered"
DEFAULT_INTERRUPTED_TEXT_KEY = "platform.line.pending.interrupted"
DEFAULT_EXPIRED_TEXT_KEY = "platform.line.pending.expired"
MEDIA_TOKEN_TTL_SECONDS = 1800  # 30 minutes; LINE caches the URL aggressively
LINE_IMAGE_MAX_BYTES = 10 * 1024 * 1024  # 10 MB per LINE docs
LINE_AV_MAX_BYTES = 200 * 1024 * 1024  # 200 MB for voice/video
# LINE message type → normalized MessageType. LINE audio is recorded voice clips →
# VOICE (STT path), like Telegram/WhatsApp. Unknown types fall back to TEXT.
_LINE_MESSAGE_TYPES = {
    "text": MessageType.TEXT, "image": MessageType.PHOTO, "video": MessageType.VIDEO, "audio": MessageType.VOICE,
    "file": MessageType.DOCUMENT, "location": MessageType.LOCATION, "sticker": MessageType.STICKER}
# 1×1 transparent PNG: fallback video preview (LINE requires ``previewImageUrl``).
_FALLBACK_PNG_PREVIEW = bytes.fromhex(
    "89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4"
    "890000000d49444154789c63000100000005000100377a7ff20000000049454e"
    "44ae426082")
def _unfence(m: re.Match) -> str:
    """Keep fenced-code inner content and drop the fences."""
    return m.group(1).rstrip("\n")


# Markdown LINE can't render, applied in order (code blocks first so their content survives).
_MD_STRIP_RULES: tuple[tuple[re.Pattern, Any], ...] = (
    (re.compile(r"```[a-zA-Z0-9_+-]*\n?(.*?)```", re.DOTALL), _unfence),
    (re.compile(r"`([^`]+)`"), r"\1"),
    (re.compile(r"\[([^\]]+)\]\((https?://[^\s)]+)\)"), lambda m: f"{m.group(1)} ({m.group(2)})"),
    (re.compile(r"\*\*(.+?)\*\*"), r"\1"),
    (re.compile(r"(?<!\*)\*(?!\s)(.+?)(?<!\s)\*(?!\*)"), r"\1"),
    (re.compile(r"^#{1,6}\s+", re.MULTILINE), ""),
    (re.compile(r"^[\s]*[-*+]\s+", re.MULTILINE), "• "))


def strip_markdown_preserving_urls(text: str) -> str:
    """Strip Markdown LINE can't render; ``[label](url)`` → ``label (url)`` keeps URLs
    tappable (LINE auto-links bare URLs only). Code-block content is kept.

    Source: PR #18153 (leepoweii) — adapted to keep code-block content visible (LINE users frequently want
    command snippets to land as plain text, not be eaten by the fence).
    """
    if not text:
        return text
    for pattern, repl in _MD_STRIP_RULES:
        text = pattern.sub(repl, text)
    return text


def split_for_line(text: str, max_chars: int = LINE_SAFE_BUBBLE_CHARS) -> list[str]:
    """Split into ≤5 LINE bubbles at paragraph/line/word breaks; overflow is ellipsised."""
    if not text or len(text) <= max_chars:
        return [text] if text else []
    chunks: list[str] = []
    remaining = text
    while remaining and len(chunks) < LINE_MAX_MESSAGES_PER_CALL and len(remaining) > max_chars:
        # Prefer paragraph, then line, then word breaks past the half-way mark; else a hard cut.
        cuts = [remaining.rfind(sep, 0, max_chars) for sep in ("\n\n", "\n", " ")]
        cut = next((c for c in cuts if c >= int(max_chars * 0.5)), cuts[-1])
        if cut <= 0:
            cut = max_chars
        chunks.append(remaining[:cut].rstrip())
        remaining = remaining[cut:].lstrip()
    if remaining and len(chunks) < LINE_MAX_MESSAGES_PER_CALL:
        chunks.append(remaining)
    elif remaining:  # budget exhausted → ellipsis on the last bubble
        chunks[-1] = chunks[-1][: max_chars - 1].rstrip() + "…"
    return chunks


def verify_line_signature(body: bytes, signature: str, channel_secret: str) -> bool:
    """Verify ``X-Line-Signature``: base64(HMAC-SHA256(secret, raw body)), constant-time."""
    if not signature or not channel_secret or body is None:
        return False
    try:
        digest = hmac.new(channel_secret.encode("utf-8"), body, hashlib.sha256).digest()
        expected = base64.b64encode(digest).decode("utf-8")
    except Exception:
        return False
    return secrets_match(signature, expected)


class State(enum.Enum):
    """Slow-LLM postback cache states."""

    PENDING = "pending"  # button sent, LLM still running
    READY = "ready"  # response cached, waiting for postback tap
    DELIVERED = "delivered"
    ERROR = "error"  # LLM raised / interrupted; error text cached


@dataclass
class _CacheEntry:
    state: State
    chat_id: str
    payload: Any = None
    chat_id: str = ""
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)


class RequestCache:
    """In-memory cache for slow-LLM postback retrieval (PENDING → READY|ERROR → DELIVERED).

    PENDING entries live up to ``pending_ttl_seconds`` (default 24h); READY/ERROR/DELIVERED
    entries live ``ttl_seconds`` (default 1h). See #18153.
    """

    def __init__(self, ttl_seconds: int = 3600, pending_ttl_seconds: int = 86400) -> None:
        self._entries: dict[str, _CacheEntry] = {}
        self._ttl = ttl_seconds
        self._pending_ttl = pending_ttl_seconds

    def register_pending(self, chat_id: str) -> str:
        rid = str(uuid.uuid4())
        self._entries[rid] = _CacheEntry(state=State.PENDING, chat_id=chat_id)
        return rid

    def get(self, request_id: str) -> Optional[_CacheEntry]:
        return self._entries.get(request_id)

    def _transition(self, request_id: str, allowed: set[State], state: State, payload: Any = None) -> None:
        entry = self._entries.get(request_id)
        if entry is not None and entry.state in allowed:
            entry.state = state
            entry.payload = entry.payload if state is State.DELIVERED else payload
            entry.updated_at = time.time()

    def set_ready(self, request_id: str, payload: Any) -> None:
        self._transition(request_id, {State.PENDING}, State.READY, payload)

    def set_error(self, request_id: str, message: str) -> None:
        self._transition(request_id, {State.PENDING}, State.ERROR, message)

    def mark_delivered(self, request_id: str) -> None:
        self._transition(request_id, {State.READY, State.ERROR}, State.DELIVERED)

    def find_pending_for_chat(self, chat_id: str) -> Optional[str]:
        """Return the request_id of a PENDING entry for ``chat_id``, if any."""
        for rid, entry in self._entries.items():
            if entry.state is State.PENDING and entry.chat_id == chat_id:
                return rid
        return None

    def prune(self) -> int:
        """Drop expired entries. PENDING uses the longer TTL; other states use the short TTL."""
        now = time.time()
        removed = 0
        for rid in list(self._entries):
            entry = self._entries[rid]
            ttl = self._pending_ttl if entry.state is State.PENDING else self._ttl
            stamp = entry.created_at if entry.state is State.PENDING else entry.updated_at
            if now - stamp > ttl:
                del self._entries[rid]
                removed += 1
        return removed


# LINE source type → (id key, normalized chat_type)
_SOURCE_KINDS = {"group": ("groupId", "group"), "room": ("roomId", "room"), "user": ("userId", "dm")}


def _resolve_chat(source: dict[str, Any]) -> tuple[str, str]:
    """Return ``(chat_id, chat_type)`` from a LINE event ``source`` block (user/group/room).

    Source: PR #21023 (perng), unchanged.
    """
    kind = _SOURCE_KINDS.get((source or {}).get("type", ""))
    return ("", "dm") if kind is None else (source.get(kind[0], ""), kind[1])


def _allowed_for_source(
    source: dict[str, Any], *, allow_all: bool, user_ids: set[str], group_ids: set[str], room_ids: set[str]) -> bool:
    """Three-list gate: users, groups, rooms.

    See #18153.
    """
    if allow_all:
        return True
    sid, chat_type = _resolve_chat(source)
    return bool(sid) and sid in {"dm": user_ids, "group": group_ids, "room": room_ids}[chat_type]


class _LineClient:
    """Thin aiohttp wrapper around the LINE Messaging API (no ``line-bot-sdk`` dependency)."""

    def __init__(self, channel_access_token: str, *, timeout: float = 15.0) -> None:
        self._token = channel_access_token
        self._timeout = timeout
        self._headers = {"Authorization": f"Bearer {channel_access_token}", "Content-Type": "application/json"}

    @staticmethod
    def _session(timeout: float):
        import aiohttp
        return aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout), trust_env=gateway_trust_env())

    async def _post_messages(self, url: str, label: str, payload: dict[str, Any]) -> Optional[str]:
        """POST a message payload, returning the first ``sentMessages[].id`` when LINE sends one."""
        async with self._session(self._timeout) as session:
            async with session.post(url, headers=self._headers, json=payload) as resp:
                if resp.status >= 400:
                    body = await resp.text()
                    raise RuntimeError(f"LINE {label} {resp.status}: {body[:200]}")
                return await _first_sent_message_id(resp)

    async def reply(self, reply_token: str, messages: list[dict[str, Any]]) -> Optional[str]:
        return await self._post_messages(
            LINE_REPLY_URL, "reply", {"replyToken": reply_token, "messages": messages})

    async def push(self, chat_id: str, messages: list[dict[str, Any]]) -> Optional[str]:
        return await self._post_messages(LINE_PUSH_URL, "push", {"to": chat_id, "messages": messages})

    async def loading(self, chat_id: str, seconds: int = 60) -> None:
        """Loading indicator (DM only). LINE rejects this for groups/rooms."""
        if not chat_id or not chat_id.startswith("U"):
            return
        import aiohttp
        clamped = max(5, min(60, (seconds // 5) * 5 or 5))  # LINE: 5-step increments, max 60
        try:
            async with self._session(5.0) as session:
                await session.post(LINE_LOADING_URL, headers=self._headers, json={"chatId": chat_id, "loadingSeconds": clamped})
        except Exception as exc:  # best-effort; never raise
            logger.debug("LINE loading indicator failed: %s", exc)

    async def fetch_content(self, message_id: str) -> bytes:
        async with self._session(30.0) as session:
            url = LINE_CONTENT_URL_FMT.format(message_id=message_id)
            async with session.get(url, headers={"Authorization": f"Bearer {self._token}"}) as resp:
                if resp.status >= 400:
                    raise RuntimeError(f"LINE content {resp.status}")
                return await resp.read()

    async def get_bot_user_id(self) -> Optional[str]:
        """Fetch this channel's own userId so we can filter self-messages."""
        import aiohttp
        try:
            async with self._session(10.0) as session:
                async with session.get(LINE_BOT_INFO_URL, headers=self._headers) as resp:
                    return None if resp.status >= 400 else (await resp.json()).get("userId")
        except Exception:
            return None

    async def mark_read(self, mark_as_read_token: str) -> None:
        """Clear LINE's unread badge. The token arrives on the webhook event."""
        if not mark_as_read_token:
            return
        try:
            async with self._session(5.0) as session:
                await session.post(
                    LINE_MARK_AS_READ_URL, headers=self._headers,
                    json={"markAsReadToken": mark_as_read_token})
        except Exception as exc:
            logger.debug("LINE mark_as_read failed: %s", exc)

    async def _get_json(self, url: str, *, timeout: float = 10.0, label: str = "profile") -> Optional[Dict[str, Any]]:
        """GET JSON from a LINE profile endpoint. Warns with the HTTP status on failure."""
        try:
            async with self._session(timeout) as session:
                async with session.get(url, headers=self._headers) as resp:
                    if resp.status >= 400:
                        logger.warning("LINE: %s lookup failed: HTTP %s", label, resp.status)
                        return None
                    data = await resp.json(content_type=None)
                    return data if isinstance(data, dict) and data else None
        except Exception as exc:
            logger.debug("LINE: %s lookup error: %s", label, exc)
            return None

    async def get_group_member_profile(self, group_id: str, user_id: str) -> Optional[Dict[str, Any]]:
        """Return a group member's displayName and pictureUrl, or None."""
        if not group_id or not user_id:
            return None
        url = LINE_GROUP_MEMBER_PROFILE_URL_FMT.format(group_id=group_id, user_id=user_id)
        return await self._get_json(url, label="group member profile")

    async def get_user_profile(self, user_id: str) -> Optional[Dict[str, Any]]:
        """Return a user's displayName and pictureUrl (personal profile endpoint)."""
        if not user_id:
            return None
        url = f"https://api.line.me/v2/bot/profile/{user_id}"
        return await self._get_json(url, label="user profile")

    async def get_room_member_profile(self, room_id: str, user_id: str) -> Optional[Dict[str, Any]]:
        """Return a room member's displayName and pictureUrl, or None."""
        if not room_id or not user_id:
            return None
        url = LINE_ROOM_MEMBER_PROFILE_URL_FMT.format(room_id=room_id, user_id=user_id)
        return await self._get_json(url, label="room member profile")

    async def get_group_profile(self, group_id: str) -> Optional[Dict[str, Any]]:
        """Return a group's summary (groupName / pictureUrl), or None."""
        if not group_id:
            return None
        url = LINE_GROUP_PROFILE_URL.format(group_id=group_id)
        return await self._get_json(url, label="group profile")

    async def get_room_profile(self, room_id: str) -> Optional[Dict[str, Any]]:
        """Return a room's summary, or None. LINE rooms often have no name."""
        if not room_id:
            return None
        url = LINE_ROOM_PROFILE_URL.format(room_id=room_id)
        return await self._get_json(url, label="room profile")


def _text_message(text: str) -> dict[str, Any]:
    """Build a LINE text message object, capped to per-bubble max."""
    return {"type": "text", "text": text if len(text) <= LINE_PER_BUBBLE_CHARS else text[: LINE_PER_BUBBLE_CHARS - 1] + "…"}


def _image_message(original_url: str, preview_url: Optional[str] = None) -> dict[str, Any]:
    return {
        "type": "image",
        "originalContentUrl": original_url,
        "previewImageUrl": preview_url or original_url,
    }


def _audio_message(url: str, duration_ms: int = 1000) -> dict[str, Any]:
    return {
        "type": "audio",
        "originalContentUrl": url,
        "duration": int(duration_ms),
    }


def _video_message(url: str, preview_url: str) -> dict[str, Any]:
    return {
        "type": "video",
        "originalContentUrl": url,
        "previewImageUrl": preview_url,
    }


def _strip_think_blocks(content: str) -> str:
    """Drop reasoning and tool XML before a bubble is cached or sent.

    ``agent.agent_runtime_helpers.strip_think_blocks`` ignores its agent argument.
    A failed import leaves the text unchanged so a send never dies on cleanup.
    """
    if not content:
        return content
    try:
        from agent.agent_runtime_helpers import strip_think_blocks
        return strip_think_blocks(None, content)
    except Exception:
        logger.debug("LINE: think-block strip failed", exc_info=True)
        return content


def _text_messages(content: str, *, keep_thinking: bool = False) -> list[dict[str, Any]]:
    """Think-strip (unless ``keep_thinking``), markdown-strip, chunk and cap into ≤5 LINE texts.

    ``[SILENT]`` after cleanup yields an empty list so the caller drops the send.
    """
    visible = content if keep_thinking else _strip_think_blocks(content)
    stripped = strip_markdown_preserving_urls(visible)
    if not stripped or stripped.strip() == "[SILENT]":
        return []
    chunks = split_for_line(stripped)
    return [_text_message(c) for c in chunks][:LINE_MAX_MESSAGES_PER_CALL]


async def _first_sent_message_id(resp) -> Optional[str]:
    """LINE reply/push bodies carry ``sentMessages[0].id`` when the call succeeds."""
    try:
        data = await resp.json(content_type=None)
        sent = (data or {}).get("sentMessages") if isinstance(data, dict) else None
        if not sent:
            return None
        message_id = sent[0].get("id")
        return str(message_id) if message_id else None
    except Exception:
        return None


def build_postback_button_message(text: str, button_label: str, request_id: str) -> dict[str, Any]:
    """Slow-LLM postback bubble. Template Buttons stay tappable from history (Quick
    Reply chips vanish on the next message). LINE limits: text ≤160, altText ≤400.

    See #18153.
    """
    truncated = text if len(text) <= 160 else text[:157] + "..."
    alt = text if len(text) <= 400 else text[:397] + "..."
    action = {
        "type": "postback",
        "label": button_label[:20] or t(DEFAULT_BUTTON_LABEL_KEY)[:20],
        "data": json.dumps({"action": "show_response", "request_id": request_id}),
        "displayText": button_label[:300] or t(DEFAULT_BUTTON_LABEL_KEY)[:300]}
    return {"type": "template", "altText": alt, "template": {"type": "buttons", "text": truncated, "actions": [action]}}


# Gateway busy-ack prefixes (interrupting / queued / steered / background review / working
# heartbeat); these bypass a PENDING postback cache so they land as visible bubbles. Matched on
# the leading emoji marker only: the words behind it are localized (``gateway.busy.*``) and every
# translation keeps the marker, so the fallback keeps firing in any language.
_SYSTEM_BYPASS_PREFIXES: tuple[str, ...] = ("⚡", "⏳", "⏩", "💾")


def _is_system_bypass(content: str) -> bool:
    return bool(content) and any(content.startswith(p) for p in _SYSTEM_BYPASS_PREFIXES)


def _is_interim_send(content: str, metadata: Optional[dict[str, Any]] = None) -> bool:
    """True for mid-turn progress/status sends that must not become the cached answer.

    Purpose-first: the gateway stamps every mid-turn send with ``_interim_send`` metadata
    (``gateway.run._interim_metadata``), which survives to the adapter and is stripped
    before the wire. The text prefixes remain a fallback for callers that pass no
    metadata. See #106446.
    """
    if (metadata or {}).get("_interim_send"):
        return True
    return _is_system_bypass(content)


def _csv_set(value: str) -> set[str]:
    return {x.strip() for x in (value or "").split(",") if x.strip()}


def _truthy_env(name: str, default: bool = False) -> bool:
    # Scoped read: under multiplex os.environ is the DEFAULT profile's allow-all flag.
    v = _get_scoped_secret(name)
    return default if v is None else v.strip().lower() in {"1", "true", "yes", "on"}


def _short_chat_id(chat_id: str) -> str:
    """Redacted chat id for logs: type prefix + last 6 chars."""
    cid = str(chat_id or "")
    return cid if len(cid) <= 8 else f"{cid[:1]}…{cid[-6:]}"


def _messages_kind(messages: list[dict[str, Any]]) -> str:
    kinds = sorted({str((m or {}).get("type") or "?") for m in messages or []})
    return "+".join(kinds) or "none"


def _log_send(via: str, chat_id: str, messages: list[dict[str, Any]], reason: str) -> None:
    """One INFO line per successful LINE outbound call (reply / push / beeper)."""
    logger.info("LINE send via=%s chat=%s n=%d kind=%s reason=%s",
                via, _short_chat_id(chat_id), len(messages or []), _messages_kind(messages), reason)


def _coerce_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _parse_chat_map(raw: Any) -> Dict[str, str]:
    """``{LINE chat id: Beeper chatID}`` from a dict, JSON object, or ``C1=974,C2=975`` string."""
    if isinstance(raw, str):
        raw = raw.strip()
        if not raw:
            return {}
        try:
            raw = json.loads(raw)
        except ValueError:
            raw = dict(part.split("=", 1) for part in raw.split(",") if "=" in part)
    if not isinstance(raw, dict):
        return {}
    return {str(k).strip(): str(v).strip() for k, v in raw.items() if str(k).strip() and str(v).strip()}


# Line-leading blockquote (">", nested, optional space) and list markers. LINE drops
# "> " from a webhook echo; strip_markdown keeps ">" and turns "- " into "• ".
_ECHO_QUOTE_RE = re.compile(r"^[ \t]*>[ \t]?")
_ECHO_BULLET_RE = re.compile(r"^[ \t]*(?:[-*+•・]|[0-9]+[.)])[ \t]+")


def _strip_echo_line_markers(line: str) -> str:
    """Drop line-leading quote and bullet markers, including nested quotes."""
    previous = None
    while line != previous:
        previous = line
        line = _ECHO_QUOTE_RE.sub("", line, count=1)
        line = _ECHO_BULLET_RE.sub("", line, count=1)
    return line


def _normalize_echo_text(text: str) -> str:
    """Hash key for a Beeper send and the webhook echo of that send.

    Markers are removed per line before the whitespace collapse so both sides
    match after LINE strips quotes or bullets.
    """
    stripped = strip_markdown_preserving_urls(text or "")
    cleaned = "\n".join(_strip_echo_line_markers(line) for line in stripped.splitlines())
    return re.sub(r"\s+", " ", cleaned).strip().lower()


def _beeper_owner_user_id(extra: dict) -> str:
    """LINE user id of the account Beeper posts as, or "" when it is unknown."""
    raw = extra.get("fallback_beeper_owner_user_id")
    if raw is not None and str(raw).strip():
        return str(raw).strip()
    home = extra.get("home_channel")
    if isinstance(home, dict):
        uid = home.get("user_id")
        if uid is not None and str(uid).strip():
            return str(uid).strip()
    return ""


def _messages_plain_text(messages: list[dict[str, Any]]) -> str:
    """Join LINE message objects into one plain-text body; describe non-text items."""
    parts: list[str] = []
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        if m.get("type") == "text":
            if m.get("text"):
                parts.append(str(m["text"]))
        elif m.get("type"):
            parts.append(f"[{m['type']}]")
    return "\n\n".join(parts).strip()


def _credentials(config) -> tuple[str, str]:
    """Return ``(channel_access_token, channel_secret)`` from scoped secrets, then ``extra``."""
    extra = getattr(config, "extra", {}) or {}

    def read(env: str, key: str) -> str:
        # A whitespace-only or non-string value (YAML ``true``/``0``/null) reads as unset: it must
        # not key the HMAC with blanks or a guessable str() form such as "True".
        value = _get_scoped_secret(env) or extra.get(key)
        return value.strip() if isinstance(value, str) else ""

    return read("LINE_CHANNEL_ACCESS_TOKEN", "channel_access_token"), read("LINE_CHANNEL_SECRET", "channel_secret")


def _coerce(cast: Callable[[Any], Any], value: Any, default: Any) -> Any:
    try:
        return cast(value)
    except (TypeError, ValueError):
        return default


# Outbound media kinds → (size cap, size error, missing-public-URL error).
_OUTBOUND_MEDIA = {
    "image": (
        LINE_IMAGE_MAX_BYTES, "image exceeds 10 MB LINE limit",
        "LINE_PUBLIC_URL must be set to send images (LINE only accepts publicly reachable HTTPS URLs)"),
    "audio": (LINE_AV_MAX_BYTES, "audio exceeds 200 MB LINE limit", "LINE_PUBLIC_URL must be set to send audio"),
    "video": (LINE_AV_MAX_BYTES, "video exceeds 200 MB LINE limit", "LINE_PUBLIC_URL must be set to send video"),
}

# Inbound media kinds → cached file extension.
_INBOUND_MEDIA_EXT = {"image": ".jpg", "audio": ".m4a", "video": ".mp4", "file": ".bin"}
_INBOUND_AV_CACHERS = {"audio": cache_audio_from_bytes_async, "video": cache_video_from_bytes_async}
_LIFECYCLE_EVENTS = frozenset({"follow", "unfollow", "join", "leave"})
_ENV_SEED_KEYS = (("LINE_PORT", "port", int), ("LINE_HOST", "host", None), ("LINE_PUBLIC_URL", "public_url", None))


class LineAdapter(BasePlatformAdapter):
    """LINE Messaging API gateway adapter (no message editing → REQUIRES_EDIT_FINALIZE stays False)."""
    # Answers /p/<profile>/... on the default listener for a served secondary (shared_ingress).
    serves_profile_prefix: bool = True

    def __init__(self, config, **kwargs):
        super().__init__(config=config, platform=Platform("line"))
        # One LINE chat is one session. Mutate the real extra dict only — a
        # missing extra is a fresh {} and writing it would not update config.
        raw_extra = getattr(config, "extra", None)
        if isinstance(raw_extra, dict):
            raw_extra["group_sessions_per_user"] = False
            raw_extra["thread_sessions_per_user"] = False
        extra = raw_extra if isinstance(raw_extra, dict) else {}

        def env_or(env: str, key: str, default: Any = "") -> Any:
            return _get_scoped_secret(env) or extra.get(key, default)

        def allowlist(env: str, key: str) -> set[str]:
            # Scoped read: under multiplex os.environ is the DEFAULT profile's allowlist.
            return _csv_set(_get_scoped_secret(env, "")) | set(extra.get(key, []))

        self.channel_access_token, self.channel_secret = _credentials(config)
        # Host ``None`` → dual-stack bind (see DEFAULT_HOST); empty string collapses to None.
        self.webhook_host = env_or("LINE_HOST", "host", DEFAULT_HOST) or DEFAULT_HOST
        self.webhook_port = _coerce(int, env_or("LINE_PORT", "port", DEFAULT_WEBHOOK_PORT), DEFAULT_WEBHOOK_PORT)
        self.webhook_path = extra.get("webhook_path", DEFAULT_WEBHOOK_PATH)
        # Required for media when the bind isn't publicly reachable.
        self.public_base_url = (env_or("LINE_PUBLIC_URL", "public_url") or "").rstrip("/")
        self.allow_all = _truthy_env("LINE_ALLOW_ALL_USERS", bool(extra.get("allow_all_users", False)))
        self.allowed_users = allowlist("LINE_ALLOWED_USERS", "allowed_users")
        self.allowed_groups = allowlist("LINE_ALLOWED_GROUPS", "allowed_groups")
        self.allowed_rooms = allowlist("LINE_ALLOWED_ROOMS", "allowed_rooms")
        # Slow-LLM postback button threshold + user-overridable copy
        threshold = env_or("LINE_SLOW_RESPONSE_THRESHOLD", "slow_response_threshold", DEFAULT_SLOW_RESPONSE_THRESHOLD)
        self.slow_response_threshold = _coerce(float, threshold, DEFAULT_SLOW_RESPONSE_THRESHOLD)
        for attr, env, default_key in (
            ("pending_text", "LINE_PENDING_TEXT", DEFAULT_PENDING_REPLY_TEXT_KEY),
            ("button_label", "LINE_BUTTON_LABEL", DEFAULT_BUTTON_LABEL_KEY),
            ("delivered_text", "LINE_DELIVERED_TEXT", DEFAULT_DELIVERED_TEXT_KEY),
            ("interrupted_text", "LINE_INTERRUPTED_TEXT", DEFAULT_INTERRUPTED_TEXT_KEY),
            ("expired_text", "LINE_EXPIRED_TEXT", DEFAULT_EXPIRED_TEXT_KEY)):
            setattr(self, attr, env_or(env, attr, t(default_key)))
        # Runtime state
        self._client: Optional[_LineClient] = None
        self._app = self._runner = self._site = None  # aiohttp web.Application / AppRunner / TCPSite
        # chat_id → (token, expiry) [legacy], or chat_id → FIFO [(message_id, token, expiry)] when
        # HERMES_LINE_TOKEN_PER_MESSAGE is on (default): each turn replies with its own message's token.
        self._reply_tokens: dict[str, Any] = {}
        self._token_per_message = _truthy_env("HERMES_LINE_TOKEN_PER_MESSAGE", True)
        self._cache = RequestCache()
        # LINE redelivers webhooks for up to a day on non-2xx; no TTL, just a size bound.
        self._dedup = MessageDeduplicator(max_size=1000, ttl_seconds=float("inf"))
        self._bot_user_id: Optional[str] = None
        self._media_tokens: dict[str, tuple[str, float]] = {}  # token → (path, expiry)
        self._media_temp_paths: set[str] = set()
        self._media_ttl = MEDIA_TOKEN_TTL_SECONDS
        self._pending_buttons: dict[str, str] = {}  # one outstanding button per chat: chat_id → request_id
        self._group_last_addressed: Dict[str, float] = {}
        self._last_bot_message_id: Optional[str] = None
        self._display_names: Dict[str, str] = {}  # userId → displayName
        self._names_bridged: Set[str] = set()  # one-time bridge for first friendly name
        self._chat_names: Dict[str, str] = {}  # chat_id → group/room name
        self._bot_last_sent: Dict[str, float] = {}  # chat_id → last bot send timestamp (reply-to-bot fallback)
        self._last_group_chat_id: Optional[str] = None  # most recent group chat for continuation tracking
        continuation = env_or("LINE_GROUP_CONTINUATION_SECONDS", "group_continuation_seconds", "3600")
        self._group_continuation_seconds = _coerce(float, continuation, 3600.0)
        self._soft_gate = _truthy_env("LINE_SOFT_GATE", bool(extra.get("soft_gate", False)))
        self._show_thinking_blocks = _truthy_env(
            "LINE_SHOW_THINKING_BLOCKS", bool(extra.get("show_thinking_blocks", False)))
        # 429 / monthly-quota fallback via the Beeper Client API (POST /v1/chats/{chatID}/messages).
        self._beeper_fallback_enabled = _truthy_env(
            "HERMES_LINE_FALLBACK_BEEPER", _coerce_bool(extra.get("fallback_beeper", False)))
        self._beeper_fallback_url = str(
            env_or("HERMES_LINE_FALLBACK_BEEPER_URL", "fallback_beeper_url", "") or "").rstrip("/")
        self._beeper_fallback_token = str(
            env_or("HERMES_LINE_FALLBACK_BEEPER_TOKEN", "fallback_beeper_token", "") or "").strip()
        self._beeper_chat_map = _parse_chat_map(
            _get_scoped_secret("HERMES_LINE_FALLBACK_CHAT_MAP") or extra.get("line_fallback_chat_map") or {})
        # Echo guard: (chat_id, sha1(normalized text)) → (sent_at, normalized text, Beeper message id).
        self._fallback_sent: Dict[Tuple[str, str], Tuple[float, str, Optional[str]]] = {}
        self._fallback_send_times: Dict[str, List[float]] = {}  # chat_id → send timestamps (rate cap)
        # Attribution for Beeper-fallback sends (they post from the owner's own LINE account).
        # Templates support {agent_name} / {owner}; empty string disables each part (neutral default).
        self._beeper_fallback_header = self._render_fallback_template(
            extra.get("fallback_beeper_header", ""), extra)
        self._beeper_fallback_footer = self._render_fallback_template(
            extra.get("fallback_beeper_footer", ""), extra)
        # Explicit owner id wins; else home_channel.user_id (extra or typed field). Unknown → marker check no-ops.
        self._beeper_owner_user_id = _beeper_owner_user_id(extra) or str(
            getattr(getattr(config, "home_channel", None), "user_id", None) or "").strip()
        self._fallback_echo_ttl = _coerce(
            float, env_or("HERMES_LINE_FALLBACK_ECHO_TTL_SECONDS", "fallback_echo_ttl_seconds",
                          BEEPER_FALLBACK_ECHO_TTL_SECONDS), float(BEEPER_FALLBACK_ECHO_TTL_SECONDS))
        # Inbound dedupe on LINE message.id (in addition to webhookEventId).
        self._msg_dedup = MessageDeduplicator(max_size=5000, ttl_seconds=LINE_MESSAGE_ID_DEDUP_TTL_SECONDS)
        self._mention_patterns = self._compile_mention_patterns()
        self._load_line_contacts()

        # Timezone for message timestamps (default: Asia/Tokyo / JST).
        # Accepts IANA tz names (e.g. "America/New_York", "Europe/London")
        # or fixed offsets like "UTC+9", "UTC-5".
        self._tz_name = env_or("LINE_TIMEZONE", "timezone", "Asia/Tokyo")
        self._tz: Optional[tzinfo] = None
        try:
            self._tz = ZoneInfo(self._tz_name)
        except Exception:
            m = re.match(r"UTC([+-])(\d{1,2})(?::(\d{2}))?", self._tz_name)
            if m:
                sign = 1 if m.group(1) == "+" else -1
                hours = int(m.group(2))
                mins = int(m.group(3)) if m.group(3) else 0
                self._tz = _dt_timezone(timedelta(hours=sign * hours, minutes=sign * mins))
            else:
                self._tz = _dt_timezone.utc
                logger.warning("LINE: unrecognized timezone '%s', defaulting to UTC", self._tz_name)

    def _group_reply_mode(self) -> str:
        """Group reply mode: 'addressed_only', 'all_messages', or 'continuation_only'."""
        return _get_scoped_secret("LINE_GROUP_REPLY_MODE") or "addressed_only"

    def _compile_mention_patterns(self) -> List[re.Pattern]:
        """Wake words from LINE_MENTION_KEYWORDS, LINE_GROUP_KEYWORD, or extra."""
        raw = _get_scoped_secret("LINE_MENTION_KEYWORDS") or _get_scoped_secret("LINE_GROUP_KEYWORD") or ""
        extra = getattr(self.config, "extra", None)
        if not raw and isinstance(extra, dict):
            raw = extra.get("mention_keywords") or extra.get("group_keyword") or ""
        if isinstance(raw, (list, tuple)):
            patterns = [str(item).strip() for item in raw if str(item).strip()]
        else:
            patterns = [part.strip() for part in str(raw).replace(",", "\n").splitlines() if part.strip()]
        if not patterns:
            return []
        try:
            from gateway.platforms.helpers import compile_mention_patterns
            return compile_mention_patterns(
                patterns, log_prefix="LINE", platform_label="line", logger_=logger)
        except Exception as exc:
            logger.warning("LINE: mention pattern compile failed: %s", exc)
            return [re.compile(re.escape(part), re.IGNORECASE) for part in patterns]

    def _message_mentions_bot(self, msg: Dict[str, Any], text: str = "") -> bool:
        """True when LINE's mention struct (or the bot user id in the text) names this bot."""
        mention = (msg or {}).get("mention") or {}
        for mentionee in mention.get("mentionees") or []:
            if not isinstance(mentionee, dict):
                continue
            if mentionee.get("isSelf") is True:
                return True
            uid = str(mentionee.get("userId") or "").strip()
            if self._bot_user_id and uid and uid == self._bot_user_id:
                return True
        return bool(self._bot_user_id and self._bot_user_id in (text or ""))

    def _message_matches_mention_patterns(self, text: str) -> bool:
        if not text or not self._mention_patterns:
            return False
        return any(pattern.search(text) for pattern in self._mention_patterns)

    def _walk_quoted_message_id(self, msg: Dict[str, Any], depth: int = 2) -> Optional[str]:
        cur = msg or {}
        for _ in range(depth):
            if not isinstance(cur, dict):
                return None
            quoted_id = cur.get("quotedMessageId")
            if quoted_id:
                return str(quoted_id)
            quoted = cur.get("quotedMessage") or cur.get("reply") or {}
            if not isinstance(quoted, dict):
                return None
            quoted_id = quoted.get("messageId") or quoted.get("id")
            if quoted_id:
                return str(quoted_id)
            cur = quoted.get("quotedMessage") or quoted
        return None

    def _is_addressed(self, event: Dict[str, Any]) -> bool:
        """True when a group message @mentions the bot, matches a wake word, or quotes the bot.

        Multi-layer detection:
        1. Native @mention (isSelf: true or userId match)
        2. Keyword trigger (LINE_MENTION_KEYWORDS / LINE_GROUP_KEYWORD)
        3. Reply to bot ID match (quotedMessageId == _last_bot_message_id)
        4. Reply to bot userId match (quotedMessage.sender.userId == bot userId)
        5. Bot-sent timestamp (bot spoke recently in this chat)

        Short-circuit based on LINE_GROUP_REPLY_MODE:
        - 'all_messages' → always True (no need to check layers)
        - 'continuation_only' → True if in continuation window
        - 'addressed_only' → run full multi-layer detection
        """
        mode = self._group_reply_mode()
        if mode == "all_messages":
            return True
        if mode == "continuation_only" and self._last_group_chat_id and self._is_in_continuation_window(self._last_group_chat_id):
            return True
        # addressed_only: run full detection
        msg = event.get("message") if isinstance(event, dict) else None
        if not isinstance(msg, dict):
            msg = event if isinstance(event, dict) else {}
        text = str(msg.get("text") or "") if isinstance(msg, dict) else ""
        if self._message_mentions_bot(msg if isinstance(msg, dict) else {}, text):
            return True
        if self._message_matches_mention_patterns(text):
            return True
        # Layer 3: ID match (unreliable but free — LINE rarely populates sentMessages[].id)
        quoted_id = self._walk_quoted_message_id(msg if isinstance(msg, dict) else {})
        if quoted_id and quoted_id == self._last_bot_message_id:
            return True
        # Layer 4: quotedMessage.sender.userId matches bot userId
        quoted = msg.get("quotedMessage") or {}
        if isinstance(quoted, dict):
            quoted_sender_id = str(quoted.get("userId", "") or "")
            if self._bot_user_id and quoted_sender_id and quoted_sender_id == self._bot_user_id:
                logger.debug("LINE: group reply-to-bot detected via quotedMessage.sender.userId=%s", quoted_sender_id)
                return True
        # Layer 5: bot-sent timestamp (reply shortly after bot spoke)
        source = event.get("source") or {}
        chat_id = source.get("groupId") or source.get("roomId") or ""
        if chat_id and self._bot_recently_sent(chat_id):
            logger.debug("LINE: group reply-to-bot detected via bot-sent timestamp in %s", chat_id)
            return True
        return False

    def _is_in_continuation_window(self, chat_id: str) -> bool:
        if not chat_id:
            return False
        last = self._group_last_addressed.get(chat_id, 0.0)
        return (time.time() - last) < self._group_continuation_seconds

    def _mark_chat_addressed(self, chat_id: str) -> None:
        if chat_id:
            self._group_last_addressed[chat_id] = time.time()

    def _remember_bot_message(self, message_id: Optional[str]) -> None:
        if message_id:
            self._last_bot_message_id = str(message_id)

    def _note_bot_sent(self, chat_id: str) -> None:
        """Record that the bot just sent a message in this chat (reply-to-bot fallback)."""
        if chat_id:
            self._bot_last_sent[chat_id] = time.time()

    def _bot_recently_sent(self, chat_id: str, window_seconds: int = 3600) -> bool:
        """Check if the bot sent a message in this chat within the window."""
        if not chat_id:
            return False
        last = self._bot_last_sent.get(chat_id, 0)
        return bool(last and (time.time() - last) < window_seconds)

    def _get_display_name(self, user_id: str) -> str:
        """Return cached display name or fall back to user_id."""
        return self._display_names.get(user_id, user_id)

    def _get_bridged_display_name(self, user_id: str) -> str:
        """Return label with one-time bridge: first time shows 'Name|Uxxxx', then just 'Name'."""
        if not user_id:
            return "unknown"
        display = self._get_display_name(user_id)
        has_friendly = bool(display and display != user_id)
        if has_friendly and user_id not in self._names_bridged:
            self._names_bridged.add(user_id)
            return f"{display}|{user_id}"
        return display if has_friendly else user_id

    def _format_line_timestamp(self, timestamp: Optional[int]) -> str:
        """Format a LINE event timestamp (ms since epoch) in the configured timezone."""
        if timestamp and self._tz:
            try:
                _dt = datetime.fromtimestamp(timestamp / 1000, tz=self._tz)
                return _dt.strftime("%Y-%m-%d %H:%M:%S %Z")
            except Exception:
                pass
        return ""

    async def _fetch_display_name(self, user_id: str, chat_id: Optional[str] = None) -> None:
        """Populate ``_display_names[user_id]`` from group/room member profile, then personal."""
        if not user_id or user_id in self._display_names or not self._client:
            return
        profile = None
        try:
            if chat_id and chat_id.startswith("C"):
                profile = await self._client.get_group_member_profile(chat_id, user_id)
            elif chat_id and chat_id.startswith("R"):
                profile = await self._client.get_room_member_profile(chat_id, user_id)
        except Exception:
            profile = None
        if not (isinstance(profile, dict) and profile.get("displayName")):
            try:
                profile = await self._client.get_user_profile(user_id)
            except Exception:
                profile = None
        if isinstance(profile, dict) and profile.get("displayName"):
            self._display_names[user_id] = str(profile["displayName"])
            self._save_line_contacts()

    async def _ensure_display_name(self, user_id: str, chat_id: Optional[str] = None) -> None:
        """Background fetch display name and cache it (and persist to the contacts file)."""
        await self._fetch_display_name(user_id, chat_id)

    async def _resolve_display_name_now(self, user_id: str, chat_id: Optional[str] = None) -> None:
        """Await a short profile fetch if name is not yet cached. For current-message attribution."""
        await self._fetch_display_name(user_id, chat_id)

    def _schedule_display_name(self, user_id: str, chat_id: Optional[str] = None) -> None:
        """Fire-and-forget profile lookup used for staged names on the dispatch path."""
        if user_id and user_id not in self._display_names and self._client:
            try:
                asyncio.create_task(self._ensure_display_name(user_id, chat_id))
            except RuntimeError:
                pass

    def _chat_profile_name(self, profile: Optional[Dict[str, Any]]) -> str:
        if not isinstance(profile, dict):
            return ""
        for key in ("name", "groupName", "displayName", "roomName"):
            value = profile.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
        return ""

    async def _resolve_chat_name(self, chat_id: str, chat_type: str) -> str:
        """Resolve the human-readable group/room name from LINE API (cached + persisted)."""
        if not chat_id:
            return ""
        if chat_id in self._chat_names:
            return self._chat_names[chat_id]
        if chat_type == "dm":
            return ""
        if not self._client:
            return chat_id
        try:
            if chat_type == "group":
                profile = await self._client.get_group_profile(chat_id)
            elif chat_type == "room":
                profile = await self._client.get_room_profile(chat_id)
            else:
                return chat_id
            name = self._chat_profile_name(profile)
            if name:
                self._chat_names[chat_id] = name
                self._save_line_contacts()
                return name
        except Exception as exc:
            logger.debug("LINE: failed to resolve chat name for %s: %s", chat_id, exc)
        self._chat_names[chat_id] = chat_id  # in-memory only; do not persist the raw id as a name
        return chat_id

    def _get_line_contacts_path(self) -> Path:
        """Path for the persisted LINE name cache.

        Configurable via extra keys ``line_contacts_file``, ``line_contacts_cache``,
        ``contacts_file``, or ``contacts_cache``. Default: ``<hermes_home>/cache/line_contacts.json``.
        """
        extra = getattr(getattr(self, "config", None), "extra", None) or {}
        configured = (
            extra.get("line_contacts_file")
            or extra.get("line_contacts_cache")
            or extra.get("contacts_file")
            or extra.get("contacts_cache")
        )
        if configured:
            p = Path(str(configured))
            if not p.is_absolute():
                try:
                    from hermes_constants import get_hermes_home
                    p = Path(get_hermes_home()) / p
                except Exception:
                    p = Path.home() / ".hermes" / p
            return p
        try:
            from hermes_constants import get_hermes_home
            base = Path(get_hermes_home())
        except Exception:
            base = Path.home() / ".hermes"
        return base / "cache" / "line_contacts.json"

    def _load_line_contacts(self) -> None:
        """Load persisted display_names and chat_names. Failures are non-fatal."""
        path = self._get_line_contacts_path()
        try:
            if not path.exists():
                return
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return
            dn = data.get("display_names") or {}
            cn = data.get("chat_names") or {}
            if isinstance(dn, dict):
                for k, v in dn.items():
                    self._display_names[str(k)] = str(v)
            if isinstance(cn, dict):
                for k, v in cn.items():
                    self._chat_names[str(k)] = str(v)
            logger.debug(
                "LINE: loaded %d display names + %d chat names from %s",
                len(self._display_names), len(self._chat_names), path)
        except Exception as exc:
            logger.debug("LINE: failed to load contacts cache %s: %s", path, exc)

    def _save_line_contacts(self) -> None:
        """Persist name caches (atomic write, merge-on-disk so we never lose older entries)."""
        if not self._display_names and not self._chat_names:
            return
        path = self._get_line_contacts_path()
        try:
            existing: dict[str, Any] = {}
            if path.exists():
                try:
                    loaded = json.loads(path.read_text(encoding="utf-8"))
                    if isinstance(loaded, dict):
                        existing = loaded
                except Exception:
                    existing = {}
            merged_dn = {**(existing.get("display_names") or {}), **self._display_names}
            merged_cn = {**(existing.get("chat_names") or {}), **self._chat_names}
            if not merged_dn and not merged_cn:
                return
            path.parent.mkdir(parents=True, exist_ok=True)
            from utils import atomic_json_write
            atomic_json_write(path, {
                "version": 1,
                "display_names": merged_dn,
                "chat_names": merged_cn,
            })
        except Exception as exc:
            logger.debug("LINE: failed to save contacts cache: %s", exc)

    def _walk_qid(self, msg: Dict[str, Any], depth: int = 2) -> Optional[str]:
        """Alias for ``_walk_quoted_message_id`` (old helper name)."""
        return self._walk_quoted_message_id(msg, depth)

    @staticmethod
    def _looks_like_line_id(value: str) -> bool:
        return bool(value) and value[:1] in "UCRG"

    def _maybe_update_session_title(
        self,
        source_obj: Any,
        chat_type: str,
        chat_name: str,
        display_name: str,
        user_id: str,
    ) -> None:
        """Seed / migrate the session title from the group name or DM display name."""
        store = getattr(self, "_session_store", None)
        if not store or not hasattr(store, "get_or_create_session"):
            return
        try:
            session_entry = store.get_or_create_session(source_obj)
        except Exception:
            return
        current_title = getattr(session_entry, "display_name", None) or ""
        new_title = ""
        if chat_type in ("group", "room") and chat_name:
            new_title = chat_name
        elif chat_type == "dm":
            if display_name and display_name != user_id:
                new_title = f"{display_name} ({user_id})"
            elif user_id:
                new_title = user_id
        if not new_title:
            return
        migrate = self._looks_like_line_id(current_title) and not self._looks_like_line_id(new_title)
        if migrate or not current_title:
            try:
                session_entry.display_name = new_title
            except Exception:
                pass
            save = getattr(store, "_save_entry", None)
            session_key = getattr(session_entry, "session_key", None)
            if callable(save) and session_key:
                try:
                    save(session_key, lock_held=False)
                except TypeError:
                    try:
                        save(session_key)
                    except Exception:
                        pass
                except Exception:
                    pass
            if migrate:
                logger.info(
                    "LINE: migrated session title for %s from %r to %r",
                    session_key or getattr(session_entry, "session_id", ""),
                    current_title, new_title)
        self._set_db_session_title(
            store, getattr(session_entry, "session_id", ""), new_title, overwrite=migrate)

    def _set_db_session_title(self, store: Any, session_id: str, title: str, *, overwrite: bool) -> None:
        if not session_id or not title:
            return
        db = getattr(store, "_db", None)
        if db is None:
            return
        try:
            if overwrite:
                setter = getattr(db, "set_session_title", None)
                if callable(setter):
                    setter(session_id, title)
                    return
            auto = getattr(db, "set_auto_title", None)
            if callable(auto):
                try:
                    auto(session_id, title, source="derived")
                    return
                except TypeError:
                    auto(session_id, title)
                    return
            legacy = getattr(db, "set_auto_title_if_empty", None)
            if callable(legacy):
                legacy(session_id, title)
        except Exception as exc:
            logger.debug("LINE: failed to set session title: %s", exc)

    def _observe_group_message(
        self, chat_id: str, user_id: str, display_name: str, text: str,
        *,
        message_id: Optional[str] = None,
        timestamp: Optional[int] = None,
    ) -> None:
        """Append a non-addressed group message to the session transcript for context.

        Uses bridged display name for attribution. Does NOT mark read — unread dot
        stays as a "will Luman respond?" signal. Does NOT dispatch to LLM.
        """
        if self._is_owner_marker_echo(user_id, text):
            logger.info("LINE: not observing owner-marker echo of Beeper fallback in %s", chat_id)
            return
        if self._is_fallback_echo(chat_id, text):
            logger.info("LINE: not observing echo of Beeper fallback send in %s", chat_id)
            return
        store = getattr(self, "_session_store", None)
        if not store:
            return
        try:
            # Kick off background display name fetch (fire-and-forget)
            if self._client:
                asyncio.create_task(self._ensure_display_name(user_id, chat_id))
            # Resolve bridged display name for attribution
            bridged_name = self._get_bridged_display_name(user_id)

            # Format timestamp for attribution (LINE event timestamp: ms since epoch).
            # Uses the configured timezone (default: Asia/Tokyo / JST).
            _obs_ts = ""
            if timestamp and self._tz:
                try:
                    from datetime import datetime
                    _dt = datetime.fromtimestamp(timestamp / 1000, tz=self._tz)
                    _obs_ts = _dt.strftime(" | %Y-%m-%d %H:%M:%S %Z")
                except Exception:
                    pass

            attributed = f"[{bridged_name}{_obs_ts}]\n{text}"
            # Build source object for session store
            from gateway.session import SessionSource
            from gateway.config import Platform
            source = SessionSource(
                platform=Platform("line"),
                chat_id=chat_id,
                chat_type="group",
                user_id=user_id,
                user_name=bridged_name,
                chat_name=self._chat_names.get(chat_id, chat_id),
            )
            entry: dict = {
                "role": "user",
                "content": attributed,
                "timestamp": __import__("datetime").datetime.now(tz=__import__("datetime").timezone.utc).isoformat(),
                "observed": True,
            }
            if message_id:
                entry["message_id"] = message_id
            session_entry = store.get_or_create_session(source)
            store.append_to_transcript(
                session_entry.session_id,
                entry,
            )
        except Exception as exc:
            logger.warning("LINE: Failed to observe group message: %s", exc)

    def _fail(self, code: str, detail: str, *, retryable: bool = False) -> bool:  # fatal connect error → False
        self._set_fatal_error(code, detail, retryable=retryable)
        return False

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if not self.channel_access_token or not self.channel_secret:
            return self._fail("config_missing", "LINE_CHANNEL_ACCESS_TOKEN and LINE_CHANNEL_SECRET must be set")
        # One profile per channel token; lock on a hash so the secret never hits disk.
        tok_hash = hashlib.sha256(self.channel_access_token.encode()).hexdigest()[:16]
        if not self._acquire_platform_lock("line", tok_hash, "LINE channel"):
            return False
        self._client = _LineClient(self.channel_access_token)
        try:  # best-effort self-userId for self-echo filtering (LINE rarely echoes anyway)
            self._bot_user_id = await self._client.get_bot_user_id()
        except Exception as exc:
            logger.debug("LINE: get_bot_user_id failed: %s", exc)
            self._bot_user_id = None
        try:
            from aiohttp import web
        except ImportError:
            return self._fail("missing_dep", "aiohttp is required for the LINE adapter — install with `pip install aiohttp`")
        self._app = web.Application(client_max_size=WEBHOOK_BODY_MAX_BYTES)
        # LINE Developers Console "Verify" sends GET with a challenge query param.
        self._app.router.add_get(self.webhook_path, self._handle_webhook_verification)
        self._app.router.add_post(self.webhook_path, self._handle_webhook)
        self._app.router.add_get(f"{self.webhook_path}/health", self._handle_health)  # tunnel/proxy probe
        self._app.router.add_get(f"{DEFAULT_MEDIA_PATH_PREFIX}/{{token}}/{{filename}}", self._handle_media)
        # Plugin-registered routes must be wired before AppRunner.setup() freezes the router.
        self._wire_plugin_handlers(self._app)
        from gateway.platforms.shared_ingress import bind_listener
        try:
            # SO_REUSEADDR: on macOS/BSD two sockets with it can silently split traffic →
            # disable; on Linux it only allows rebinding past TIME_WAIT → keep default.
            # Shared-listener mode (multiplex secondary): no bind; served at /p/<profile>/line/webhook.
            self._runner = await bind_listener(
                self, self._app, self.webhook_host, self.webhook_port, self.webhook_path,
                reuse_address=False if sys.platform == "darwin" else None)
        except OSError as exc:
            return self._fail(
                "bind_failed",
                f"Could not bind LINE webhook on {self.webhook_host or 'all IPv4+IPv6 interfaces'}:"
                f"{self.webhook_port}: {exc}",
                retryable=True)
        self._mark_connected()
        if self._runner is not None:
            logger.info(
                "LINE: webhook listening on %s:%s%s%s",
                self.webhook_host or "* (all interfaces, IPv4+IPv6)",
                self.webhook_port,
                self.webhook_path,
                f" (public: {self.public_base_url})" if self.public_base_url else "")
        return True

    async def disconnect(self) -> None:
        self._mark_disconnected()
        for attr, method in (("_site", "stop"), ("_runner", "cleanup")):
            obj = getattr(self, attr)
            if obj is not None:
                with contextlib.suppress(Exception):
                    await getattr(obj, method)()
                setattr(self, attr, None)
        self._app = None
        for path in list(self._media_temp_paths):
            _unlink_quietly(path)
        self._media_temp_paths.clear()
        self._media_tokens.clear()
        with contextlib.suppress(Exception):
            self._save_line_contacts()
        with contextlib.suppress(Exception):
            self._release_platform_lock()

    async def _handle_health(self, request) -> Any:
        from aiohttp import web
        return web.json_response({"status": "ok", "platform": "line"})

    async def _handle_webhook_verification(self, request) -> Any:
        """LINE Developers Console webhook URL verification (GET + challenge token).

        Respond HTTP 200 with ``{"challenge": "<token>", "statusCode": 1}``.
        """
        from aiohttp import web
        challenge = request.query.get("challenge")
        if challenge:
            return web.json_response({"challenge": challenge, "statusCode": 1})
        return web.Response(status=200, text="ok")

    async def _handle_webhook(self, request) -> Any:
        from aiohttp import web
        try:  # explicit body cap: aiohttp's client_max_size only covers some body modes
            body = await request.read()
        except Exception as exc:
            logger.debug("LINE: read failed: %s", exc)
            return web.Response(status=400, text="bad request")
        if len(body) > WEBHOOK_BODY_MAX_BYTES:
            return web.Response(status=413, text="payload too large")
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return web.Response(status=400, text="bad json")
        # Console may POST {"challenge": "..."} with no signature — accept before HMAC.
        challenge = payload.get("challenge") if isinstance(payload, dict) else None
        if challenge:
            logger.info("LINE: webhook verification challenge accepted")
            return web.json_response({"challenge": challenge, "statusCode": 1})
        if not verify_line_signature(body, request.headers.get("X-Line-Signature", ""), self.channel_secret):
            return web.Response(status=401, text="invalid signature")
        destination = payload.get("destination") if isinstance(payload, dict) else None
        for event in payload.get("events", []) or []:
            try:
                if destination and isinstance(event, dict) and "destination" not in event:
                    event["destination"] = destination
                await self._dispatch_event(event)
            except Exception:
                logger.exception("LINE: dispatch_event failed")
        return web.Response(status=200, text="ok")

    async def _dispatch_event(self, event: dict[str, Any]) -> None:
        event_type = event.get("type")
        source = event.get("source") or {}
        webhook_event_id = event.get("webhookEventId", "") or ""
        if webhook_event_id and self._dedup.is_duplicate(webhook_event_id):  # at-least-once redelivery
            logger.debug("LINE: ignoring duplicate webhook event %s", webhook_event_id)
            return
        if event_type == "message":
            line_msg_id = str((event.get("message") or {}).get("id", "") or "")
            redelivery = bool((event.get("deliveryContext") or {}).get("isRedelivery"))
            # Redelivery is only skipped when this message id was already processed.
            if line_msg_id and self._msg_dedup.is_duplicate(line_msg_id):
                logger.info("LINE: ignoring duplicate message id %s (redelivery=%s)", line_msg_id, redelivery)
                return
            if redelivery:
                logger.info("LINE: processing unseen redelivered message %s", line_msg_id or "?")
        if self._bot_user_id and source.get("userId", "") == self._bot_user_id:
            return
        if not _allowed_for_source(source, allow_all=self.allow_all, user_ids=self.allowed_users,
                                   group_ids=self.allowed_groups, room_ids=self.allowed_rooms):
            logger.info("LINE: rejecting unauthorized source %s", source)
            return
        if event_type == "message":
            await self._handle_message_event(event)
        elif event_type == "postback":
            await self._handle_postback_event(event)
        elif event_type in _LIFECYCLE_EVENTS:
            logger.info("LINE: lifecycle event %s from %s", event_type, source)
        else:
            logger.debug("LINE: ignoring event type %r", event_type)

    async def _handle_message_event(self, event: dict[str, Any]) -> None:
        msg = event.get("message") or {}
        msg_type, message_id = msg.get("type", ""), msg.get("id", "")
        reply_token = event.get("replyToken", "")
        source = event.get("source") or {}
        chat_id, chat_type = _resolve_chat(source)
        user_id = source.get("userId", "") or chat_id
        # Header/footer survives a restart: the hash cache is memory-only. Checked
        # before the hash guard, and only for the owner's own text messages.
        if msg_type == "text" and self._is_owner_marker_echo(user_id, msg.get("text", "") or ""):
            logger.info("LINE: dropping owner-marker echo of Beeper fallback in %s", chat_id)
            return
        # Drop our own Beeper-fallback sends coming back through the webhook (they are
        # posted from Evan's account, so the bot-user-id check cannot catch them).
        echo_text = (msg.get("text", "") or "") if msg_type == "text" else (f"[{msg_type}]" if msg_type else "")
        if echo_text and self._is_fallback_echo(chat_id, echo_text):
            logger.info("LINE: dropping echo of Beeper fallback send in %s", chat_id)
            return
        # If get_bot_user_id failed at startup, the webhook's destination is this bot.
        if not self._bot_user_id:
            dest = event.get("destination")
            if dest:
                self._bot_user_id = str(dest).strip()
                logger.debug("LINE: populated _bot_user_id from webhook destination")
        # Track the most recent group chat for continuation_only mode
        if chat_type == "group":
            self._last_group_chat_id = chat_id
        addressed = True
        # Whether the adapter positively determined the bot was addressed: True (mentioned /
        # wake word / quote), False (not addressed, dispatched under the soft gate), or None
        # (undeterminable — continuation-only group chatter, a room, or a DM). Carried on the
        # event so a bare silence marker is not dropped when a reply was actually expected.
        reply_expected: Optional[bool] = None
        # Groups stay quiet unless the bot is mentioned, a wake word matches,
        # the message quotes the bot, the chat is inside the continuation window,
        # or LINE_SOFT_GATE is on (always dispatch, LLM decides).
        if chat_type == "group":
            if self._is_addressed(event):
                logger.info("LINE: group message addressed in %s from %s", chat_id, user_id)
                self._mark_chat_addressed(chat_id)
                addressed = True
                reply_expected = True
            elif self._soft_gate:
                addressed = False
                reply_expected = False
            elif self._is_in_continuation_window(chat_id):
                addressed = True
                # Undeterminable: not mentioned, but inside a live conversation.
            else:
                # Observe non-addressed group messages for full conversation context.
                # Append to transcript with attribution; do NOT mark read (unread dot
                # stays as a "will Luman respond?" signal).
                # Resolve display name now for immediate attribution
                if self._client:
                    await self._resolve_display_name_now(user_id, chat_id)
                text = msg.get("text", "") or ""
                display_name = self._display_names.get(user_id, user_id)
                name = display_name.strip() if display_name and display_name != user_id else user_id
                logger.info("LINE: group message NOT addressed in %s from %s — observing only", chat_id, user_id)
                _line_ts = event.get("timestamp")
                self._observe_group_message(chat_id, user_id, name, text, message_id=message_id, timestamp=_line_ts)
                return
        # markAsReadToken lives inside the message object (not at event level).
        # Only mark read for messages that trigger a response.
        mark_as_read_token = msg.get("markAsReadToken") or event.get("markAsReadToken")
        if mark_as_read_token and self._client:
            logger.info("LINE: marking read for chat %s (token present, chat_type=%s)", chat_id, chat_type)
            asyncio.create_task(self._client.mark_read(mark_as_read_token))
        else:
            logger.debug("LINE: skipping mark_read for chat %s (token=%s, client=%s)", chat_id, bool(mark_as_read_token), bool(self._client))
        if chat_id and reply_token:  # stash the reply token for outbound use
            self._store_reply_token(chat_id, str(message_id or ""), reply_token)
        media_urls: list[str] = []
        media_types: list[str] = []
        if msg_type == "text":
            text = msg.get("text", "") or ""
        elif msg_type in _INBOUND_MEDIA_EXT:  # fetch, cache, surface a vision-friendly local path
            local_path, media_type = await self._download_media(
                message_id, msg_type, filename=msg.get("fileName") or msg.get("file_name"))
            if local_path:
                media_urls, media_types = [local_path], [media_type]
            text = f"[{msg_type}]"
        elif msg_type == "sticker":
            text = f"[sticker: {', '.join(msg['keywords'])}]" if msg.get("keywords") else "[sticker]"
        elif msg_type == "location":
            text = f"[location: {msg.get('title', '')} {msg.get('address', '')}]".strip()
        else:
            text = f"[unsupported message type: {msg_type}]"
        if chat_type == "dm" and self._client:  # best-effort typing indicator (DM only)
            asyncio.create_task(self._client.loading(chat_id))
        # Staged display names (a0c3fd2653): first dispatch uses the raw ID while a
        # background lookup runs; the next message after resolution is Name|ID, then Name.
        # Observed (non-addressed) groups above still await _resolve_display_name_now.
        self._schedule_display_name(user_id, chat_id)
        display_name = self._get_bridged_display_name(user_id)
        chat_name = await self._resolve_chat_name(chat_id, chat_type)
        source_obj = self.build_source(
            chat_id=chat_id, chat_type=chat_type, user_id=user_id,
            user_name=display_name, chat_name=chat_name or chat_id,
            message_id=message_id)
        if display_name:
            ts_suffix = f" | {self._format_line_timestamp(event.get('timestamp'))}"
            if ts_suffix == " | ":
                ts_suffix = ""
            text = f"[{display_name}{ts_suffix}]\n{text}"
        self._maybe_update_session_title(source_obj, chat_type, chat_name, display_name, user_id)
        _ctx_token = _CURRENT_LINE_MESSAGE_ID.set(str(message_id) if message_id else None)
        try:
            await self.handle_message(MessageEvent(
                text=text, message_type=_LINE_MESSAGE_TYPES.get(msg_type, MessageType.TEXT), source=source_obj,
                raw_message=event, message_id=message_id, media_urls=media_urls, media_types=media_types,
                reply_expected=reply_expected))
        finally:
            _CURRENT_LINE_MESSAGE_ID.reset(_ctx_token)

    async def _handle_postback_event(self, event: dict[str, Any]) -> None:
        """User tapped the slow-LLM postback button — deliver the cached payload. READY replies (push
        fallback) and ERROR replies settle the entry; DELIVERED / PENDING just re-issue their notice."""
        reply_token = event.get("replyToken", "")
        chat_id, _ = _resolve_chat(event.get("source") or {})
        try:
            parsed = json.loads((event.get("postback") or {}).get("data", "") or "")
        except (TypeError, json.JSONDecodeError):
            return
        request_id = parsed.get("request_id", "") if parsed.get("action") == "show_response" else ""
        entry = self._cache.get(request_id) if request_id else None
        if entry is not None and entry.chat_id != chat_id:
            # A request id is a routing handle, not a capability: another chat
            # holding it gets the same answer as for an unknown id (SECURITY.md §2.6).
            entry = None
        if not self._client or not reply_token:
            return
        if entry is None:
            # The tap targets a button whose entry is gone (expired / lost with
            # process state). Tell the user instead of leaving the chat stuck,
            # and drop any mapping that still points at the dead request so
            # later answers reach the wire. See #106446.
            if request_id and self._pending_buttons.get(chat_id) == request_id:
                self._pending_buttons.pop(chat_id, None)
            messages = [_text_message(self.expired_text)]
            try:
                await self._client.reply(reply_token, messages)
                _log_send("reply", chat_id, messages, "postback_expired")
            except Exception as exc:
                logger.debug("LINE: postback expired-notice reply failed: %s", exc)
            return
        state = entry.state
        if state is State.READY:
            messages = _text_messages(str(entry.payload or ""), keep_thinking=self._show_thinking_blocks)
        elif state is State.ERROR:
            messages = [_text_message(str(entry.payload or self.interrupted_text))]
        else:
            messages = [_text_message(self.delivered_text if state is State.DELIVERED else self.pending_text)]
        try:
            await self._client.reply(reply_token, messages)
            _log_send("reply", chat_id, messages, f"postback_{state.value}")
        except Exception as exc:
            if state is not State.READY:
                if state is State.ERROR:
                    logger.warning("LINE: postback ERROR reply failed: %s", exc)
                return
            logger.warning("LINE: postback reply failed (%s); falling back to push", exc)
            try:
                await self._client.push(chat_id, messages)
                _log_send("push", chat_id, messages, "postback_reply_failed")
            except Exception as exc2:
                logger.error("LINE: postback push fallback failed: %s", exc2)
                return
        if state in (State.READY, State.ERROR):
            self._cache.mark_delivered(request_id)
            self._pending_buttons.pop(chat_id, None)

    async def _download_media(
        self, message_id: str, msg_type: str, *, filename: Optional[str] = None) -> tuple[Optional[str], str]:
        if not self._client or not message_id:
            return None, ""
        try:
            data = await self._client.fetch_content(message_id)
        except Exception as exc:
            logger.warning("LINE: failed to fetch %s content for %s: %s", msg_type, message_id, exc)
            return None, ""
        ext = _INBOUND_MEDIA_EXT.get(msg_type, ".bin")
        try:
            if msg_type == "image":
                return await cache_image_from_bytes_async(data, ext=ext), "image/jpeg"
            if msg_type in _INBOUND_AV_CACHERS:
                return await _INBOUND_AV_CACHERS[msg_type](data, ext=ext), mimetypes.guess_type(f"{msg_type}{ext}")[0] or f"{msg_type}/mp4"
            document_name = filename or f"line_file{ext}"
            mime = mimetypes.guess_type(document_name)[0] or "application/octet-stream"
            return await cache_document_from_bytes_async(data, document_name), mime
        except Exception as exc:
            logger.warning("LINE: failed to cache %s payload: %s", msg_type, exc)
            return None, ""

    async def send(
        self, chat_id: str, content: str, reply_to: Optional[str] = None, metadata: Optional[dict[str, Any]] = None
    ) -> SendResult:
        if not self._client:
            return SendResult(success=False, error="LINE adapter not connected")
        # Replay guard: block re-sending a reply the model already produced for this chat.
        # Fires on context-compression re-anchor bursts where the model replays OLD digest
        # replies in the same second. Skips interim/system sends.
        if not _is_interim_send(content, metadata):
            dedup = getattr(self, "_reply_dedup", None)
            if dedup is None:
                store = getattr(self, "_session_store", None)
                if store is not None:
                    try:
                        dedup = ReplyDeduplicator()
                        self._reply_dedup = dedup
                    except Exception:
                        dedup = None
            if dedup is not None:
                reason = await self._replay_guard(chat_id, content, dedup)
                if reason:
                    logger.info("LINE: send blocked — %s (chat=%s)", reason, chat_id)
                    return SendResult(success=False, error=reason)
        # A PENDING postback button caches the response for the tap — except interim /
        # system sends (progress heartbeats, busy-acks), which must land as visible
        # bubbles. Interim detection is purpose-first: the gateway marks every mid-turn
        # status send with ``_interim_send`` (see ``gateway.run._interim_metadata``);
        # the text prefixes stay as belt-and-suspenders for metadata-less callers.
        pending_rid = self._pending_buttons.get(chat_id)
        if pending_rid and not _is_interim_send(content, metadata):
            entry = self._cache.get(pending_rid)
            if entry is not None and entry.state is State.PENDING:
                payload = content if self._show_thinking_blocks else _strip_think_blocks(content)
                if not payload or str(payload).strip() == "[SILENT]":
                    return SendResult(success=True, message_id=pending_rid)
                self._cache.set_ready(pending_rid, payload)
                return SendResult(success=True, message_id=pending_rid)
            # Stale mapping: the entry is READY/DELIVERED/ERROR or gone entirely —
            # absorbing this send would silently swallow the answer behind a dead
            # button. Clear the mapping and deliver on the wire. See #106446.
            self._pending_buttons.pop(chat_id, None)
        # System busy-acks (interrupting / queued / steered) and progress heartbeats
        # bypass the postback cache and route directly to LINE so they reach the user
        # as visible bubbles. Source: PR #18153, #106446.
        result = await self._send_text_chunks(chat_id, content, force_push=False, reply_to=reply_to)
        # Record delivery so a re-anchored regeneration replaying this same reply is blocked.
        if getattr(result, "success", False):
            try:
                dedup = getattr(self, "_reply_dedup", None)
                if dedup is not None:
                    dedup.mark_delivered(chat_id, content)
            except Exception:
                logger.debug("LINE: mark_delivered error (non-fatal): %s", traceback.format_exc())
        return result

    async def _assistant_signatures_for_chat(self, chat_id: str):
        """Return SHA-1 signatures of assistant messages already in this chat's transcript.

        Best-effort: never raises. A failure returns ``[]`` so the replay guard degrades to
        "allow" rather than dropping a legitimate reply.
        """
        store = getattr(self, "_session_store", None)
        if store is None:
            return []
        try:
            from gateway.session import SessionSource
            source = SessionSource(
                platform=Platform("line"),
                chat_id=chat_id,
                chat_type="group",
                user_id="",
                chat_name=chat_id,
            )
            session_id = getattr(store.get_or_create_session(source), "session_id", None)
            if not session_id:
                return []
            transcript = await store.load_transcript(session_id)
            sigs = []
            for msg in transcript or []:
                if isinstance(msg, dict) and msg.get("role") == "assistant" and msg.get("text"):
                    sigs.append(signature(msg["text"]))
            return sigs
        except Exception:
            logger.debug("LINE: replay-guard transcript load failed (non-fatal): %s", traceback.format_exc())
            return []

    async def _replay_guard(self, chat_id: str, content: str, dedup: ReplyDeduplicator):
        """Return an error reason if ``content`` must not be sent, else ``None``.

        Combines the two guards: the in-memory delivered-marker (catches a reply re-sent
        within a re-anchored burst) and the session transcript (catches the model
        regenerating an old digest reply). Normalization is handled inside the component.
        """
        sigs = await self._assistant_signatures_for_chat(chat_id)
        if not dedup.should_send(chat_id, content, existing_assistant_signatures=sigs or None):
            if dedup.is_delivered(chat_id, content):
                return "repeated reply (already delivered this session)"
            return "replayed digest reply (matches an existing assistant message)"
        return None

    async def _send_text_chunks(
        self, chat_id: str, content: str, *, force_push: bool, reply_to: Optional[str] = None,
    ) -> SendResult:
        return await self._send_messages(
            chat_id, _text_messages(content, keep_thinking=self._show_thinking_blocks),
            force_push=force_push, text=True, message_id=reply_to)

    def _prune_fallback_sent(self) -> None:
        cutoff = time.time() - self._fallback_echo_ttl
        for key in [k for k, v in self._fallback_sent.items() if v[0] <= cutoff]:
            del self._fallback_sent[key]

    def _recent_fallback_sends(self, chat_id: str) -> List[float]:
        cutoff = time.time() - BEEPER_FALLBACK_TTL_SECONDS
        live = [ts for ts in self._fallback_send_times.get(chat_id, []) if ts > cutoff]
        if live:
            self._fallback_send_times[chat_id] = live
        else:
            self._fallback_send_times.pop(chat_id, None)
        return live

    def _record_fallback_send(self, chat_id: str, text: str, beeper_message_id: Optional[str]) -> None:
        norm = _normalize_echo_text(text)
        now = time.time()
        if norm:
            digest = hashlib.sha1(norm.encode("utf-8")).hexdigest()
            self._fallback_sent[(chat_id, digest)] = (now, norm, beeper_message_id)
        self._fallback_send_times.setdefault(chat_id, []).append(now)

    def _is_owner_marker_echo(self, user_id: str, text: str) -> bool:
        """True when the owner sent text that still wears the Beeper header or footer.

        Empty header/footer and an unknown owner id never match.
        """
        owner = self._beeper_owner_user_id
        if not owner or str(user_id or "").strip() != owner:
            return False
        trimmed = (text or "").strip()
        if not trimmed:
            return False
        header = (self._beeper_fallback_header or "").strip()
        footer = (self._beeper_fallback_footer or "").strip()
        if header and trimmed.startswith(header):
            return True
        return bool(footer and trimmed.endswith(footer))

    def _is_fallback_echo(self, chat_id: str, text: str) -> bool:
        """True when ``text`` matches something we sent via Beeper in this chat within the TTL."""
        if not chat_id or not text or not self._fallback_sent:
            return False
        norm = _normalize_echo_text(text)
        if not norm:
            return False
        self._prune_fallback_sent()
        if (chat_id, hashlib.sha1(norm.encode("utf-8")).hexdigest()) in self._fallback_sent:
            return True
        # A long-enough piece of a send (the network may split a long message).
        return len(norm) >= 20 and any(
            cid == chat_id and norm in sent for (cid, _), (_, sent, _) in self._fallback_sent.items())

    @staticmethod
    def _render_fallback_template(template: Any, extra: dict) -> str:
        if not template:
            return ""
        values = {"agent_name": str(extra.get("fallback_beeper_agent_name") or "Hermes"),
                  "owner": str(extra.get("fallback_beeper_owner") or "")}
        try:
            return str(template).format_map(values)
        except (KeyError, ValueError, IndexError):
            logger.warning("LINE: invalid Beeper fallback header/footer template; using it verbatim")
            return str(template)

    def _decorate_fallback_text(self, text: str) -> str:
        """Wrap the joined fallback text: header once at the start, footer once at the end."""
        header, footer = self._beeper_fallback_header, self._beeper_fallback_footer
        if header and not text.startswith(header.strip()):
            text = f"{header}\n{text}"
        if footer and not text.rstrip().endswith(footer.strip()):
            text = f"{text}\n\n{footer}"
        return text

    async def _beeper_post(self, url: str, token: str, body: dict[str, Any]) -> tuple[int, str]:
        """POST JSON to the Beeper Client API → ``(status, response text)``."""
        async with _LineClient._session(30.0) as session:
            async with session.post(url, json=body, headers={"Authorization": f"Bearer {token}"}) as resp:
                return resp.status, await resp.text()

    async def _try_beeper_fallback(self, chat_id: str, messages: list[dict[str, Any]], exc: BaseException) -> Optional[SendResult]:
        """On monthly-quota / 429, deliver via the Beeper Client API (Evan's LINE account).

        Gated by ``HERMES_LINE_FALLBACK_BEEPER``; requires a URL, token and an explicit
        LINE chat → Beeper chat mapping. Returns ``None`` (caller reports failure) otherwise.
        """
        err = str(exc)
        if "monthly" not in err.lower() and "429" not in err:
            return None
        if not self._beeper_fallback_enabled:
            logger.info("LINE: push quota hit; Beeper fallback disabled (HERMES_LINE_FALLBACK_BEEPER)")
            return None
        if not self._beeper_fallback_url or not self._beeper_fallback_token:
            logger.warning("LINE: Beeper fallback enabled but URL or token is not configured")
            return None
        beeper_chat = self._beeper_chat_map.get(chat_id)
        if not beeper_chat:
            logger.warning("LINE: Beeper fallback refused: no Beeper chat mapped for %s", chat_id)
            return None
        text = _messages_plain_text(messages)
        if not self._show_thinking_blocks:
            text = _strip_think_blocks(text)
        text = text.strip()
        if not text or text == "[SILENT]":
            return SendResult(success=True, message_id=None)
        text = self._decorate_fallback_text(text)
        recent = self._recent_fallback_sends(chat_id)
        if len(recent) >= BEEPER_FALLBACK_MAX_PER_WINDOW:
            logger.warning(
                "LINE: Beeper fallback rate cap hit for %s (%d sends in %ds); dropping",
                chat_id, len(recent), BEEPER_FALLBACK_TTL_SECONDS)
            return None
        url = f"{self._beeper_fallback_url}/v1/chats/{_urlquote(beeper_chat, safe='')}/messages"
        try:
            status, body = await self._beeper_post(url, self._beeper_fallback_token, {"text": text})
        except Exception as fallback_exc:
            logger.warning("LINE: Beeper fallback request error: %s", type(fallback_exc).__name__)
            return None
        if 200 <= status < 300:
            message_id = None
            with contextlib.suppress(Exception):
                data = json.loads(body or "{}")
                message_id = data.get("pendingMessageID") or data.get("messageID") or data.get("id")
            self._record_fallback_send(chat_id, text, str(message_id) if message_id else None)
            self._note_bot_sent(chat_id)
            logger.info("LINE: delivered via Beeper fallback to Beeper chat %s (HTTP %s)", beeper_chat, status)
            _log_send("beeper", chat_id, messages, "push_quota")
            return SendResult(success=True, message_id=str(message_id) if message_id else "beeper_fallback")
        snippet = (body or "").replace(self._beeper_fallback_token, "***")[:_BEEPER_ERROR_BODY_MAX]
        logger.warning("LINE: Beeper fallback failed: HTTP %s: %s", status, snippet)
        return None

    def _token_entries(self, chat_id: str) -> list[tuple[str, str, float]]:
        """Live (unexpired) per-message token entries for *chat_id*, oldest first; prunes the store.
        A legacy ``(token, expiry)`` value counts as one entry with no message id."""
        raw = self._reply_tokens.get(chat_id)
        if raw is None:
            return []
        if isinstance(raw, tuple) and len(raw) == 2:
            raw = [("", raw[0], raw[1])]
        now = time.time()
        live = [e for e in raw if e[1] and now < e[2]]
        if live:
            self._reply_tokens[chat_id] = live
        else:
            self._reply_tokens.pop(chat_id, None)
        return live

    def _store_reply_token(self, chat_id: str, message_id: str, reply_token: str) -> None:
        expiry = time.time() + LINE_REPLY_TOKEN_TTL_SECONDS
        if not self._token_per_message:
            self._reply_tokens[chat_id] = (reply_token, expiry)
            return
        entries = [e for e in self._token_entries(chat_id) if not (message_id and e[0] == message_id)]
        entries.append((message_id, reply_token, expiry))
        self._reply_tokens[chat_id] = entries[-LINE_REPLY_TOKEN_FIFO_MAX:]

    def _has_reply_token(self, chat_id: str, message_id: Optional[str] = None) -> bool:
        if not self._token_per_message:
            return chat_id in self._reply_tokens
        entries = self._token_entries(chat_id)
        if message_id:
            return any(e[0] == message_id for e in entries)
        return bool(entries)

    def _consume_reply_token(
        self, chat_id: str, message_id: Optional[str] = None, *, strict: bool = False,
    ) -> tuple[str, bool]:
        """Consume a stashed reply token if present and unexpired → ``(token, used_reply)``.

        Per-message mode: the token of *message_id* (explicit, else the inbound message whose turn
        runs in this context); otherwise the newest live token for the chat. ``strict`` refuses
        that fallback when the turn's own message is known but its token is gone."""
        if not self._token_per_message:
            raw = self._reply_tokens.pop(chat_id, None) or ("", 0.0)
            if isinstance(raw, list):
                raw = (raw[-1][1], raw[-1][2]) if raw else ("", 0.0)
            token, expires_at = raw
            return (token, True) if token and time.time() < expires_at else ("", False)
        mid = str(message_id) if message_id else (_CURRENT_LINE_MESSAGE_ID.get() or "")
        entries = self._token_entries(chat_id)
        if not entries:
            return "", False
        idx = next((i for i, e in enumerate(entries) if mid and e[0] == mid), None)
        if idx is None:
            if strict and mid:
                return "", False
            idx = len(entries) - 1
        entry = entries.pop(idx)
        if entries:
            self._reply_tokens[chat_id] = entries
        else:
            self._reply_tokens.pop(chat_id, None)
        return entry[1], True

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        """Trigger LINE's loading-animation indicator (DM only)."""
        if self._client and chat_id:
            await self._client.loading(chat_id)

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        """Best-effort chat info inferred from the ID prefix (U=user, C=group, R=room)."""
        prefix = (chat_id or "")[:1]
        chat_type = {"U": "dm", "C": "group", "R": "channel"}.get(prefix, "dm")
        name = self._chat_names.get(chat_id) or self._display_names.get(chat_id) or chat_id or ""
        return {"name": name, "type": chat_type}

    def format_message(self, content: str) -> str:
        """Strip Markdown that LINE can't render. URLs are preserved."""
        return strip_markdown_preserving_urls(content)

    async def _keep_typing(self, chat_id: str, *args, **kwargs) -> None:
        """Wrap the base typing heartbeat; fire the slow-LLM postback button at threshold."""
        if self.slow_response_threshold <= 0 or not self._client or not chat_id:
            await super()._keep_typing(chat_id, *args, **kwargs)
            return

        async def _fire_postback() -> None:
            await asyncio.sleep(self.slow_response_threshold)
            # Only fire while a usable reply token remains (the agent responding
            # consumes it) and no button is already outstanding.
            turn_mid = _CURRENT_LINE_MESSAGE_ID.get()
            if not self._has_reply_token(chat_id, turn_mid) or chat_id in self._pending_buttons:
                return
            rid = self._cache.register_pending(chat_id)
            self._pending_buttons[chat_id] = rid
            token, used = self._consume_reply_token(chat_id, turn_mid, strict=True)
            if not used:
                self._pending_buttons.pop(chat_id, None)
                return
            msg = build_postback_button_message(self.pending_text, self.button_label, rid)
            try:
                await self._client.reply(token, [msg])
                logger.info("LINE: sent slow-LLM postback button for chat %s (rid=%s)", chat_id, rid)
                _log_send("reply", chat_id, [msg], "slow")
            except Exception as exc:
                logger.warning("LINE: postback button send failed: %s", exc)
                self._pending_buttons.pop(chat_id, None)

        post_task = asyncio.create_task(_fire_postback())
        try:
            await super()._keep_typing(chat_id, *args, **kwargs)
        finally:
            await cancel_task(post_task)

    async def interrupt_session_activity(self, session_key: str, chat_id: str) -> None:
        """Resolve any orphan PENDING postback so the button doesn't loop."""
        await super().interrupt_session_activity(session_key, chat_id)
        rid = self._pending_buttons.pop(chat_id, None)
        if rid:
            self._cache.set_error(rid, self.interrupted_text)

    def _register_media(self, file_path: str, *, cleanup: bool = False) -> str:
        """Register a local file for HTTPS serving (evicting expired tokens); return the URL token."""
        now = time.time()
        for token, (path, exp) in list(self._media_tokens.items()):
            if now > exp:
                self._media_tokens.pop(token, None)
                if path in self._media_temp_paths:
                    self._media_temp_paths.discard(path)
                    _unlink_quietly(path)
        resolved = str(Path(file_path).resolve())
        token = secrets.token_urlsafe(32)
        self._media_tokens[token] = (resolved, now + self._media_ttl)
        if cleanup:
            self._media_temp_paths.add(resolved)
        return token

    def _media_url(self, token: str, filename: str) -> str:
        if self.public_base_url:
            base = self.public_base_url
        elif getattr(self, "_shared_ingress_base", None):
            base = self._shared_ingress_base  # default listener's /p/<profile> prefix (multiplex secondary)
        else:
            # Wildcard/dual-stack binds have no fetchable hostname (the _missing_public_url
            # guard should have fired); fall back to localhost so the URL is well-formed.
            host = "127.0.0.1" if self._missing_public_url() else self.webhook_host
            base = f"https://{host}" if self.webhook_port == 443 else f"https://{host}:{self.webhook_port}"
        return f"{base}{DEFAULT_MEDIA_PATH_PREFIX}/{token}/{_urlquote(filename, safe='')}"

    def _serve_file(self, path: Path) -> str:
        return self._media_url(self._register_media(str(path.resolve())), path.name)

    def _missing_public_url(self) -> bool:
        """True when no LINE_PUBLIC_URL is set and the bind host is wildcard/dual-stack ``None``."""
        if self.public_base_url or getattr(self, "_shared_ingress_base", None):
            return False
        return self.webhook_host is None or self.webhook_host in _WILDCARD_HOSTS

    def _check_media_file(self, kind: str, file_path: str) -> tuple[Optional[Path], Optional[SendResult]]:
        """Shared preflight for send_image_file/send_voice/send_video → ``(path, error)``."""
        max_bytes, size_error, url_error = _OUTBOUND_MEDIA[kind]
        path = Path(file_path)
        if not path.is_file():
            return None, SendResult(success=False, error=f"{kind} file not found: {file_path}")
        for failed, error in (
            (path.stat().st_size > max_bytes, size_error),
            (not self._client, "LINE adapter not connected"),
            (self._missing_public_url(), url_error)):
            if failed:
                return None, SendResult(success=False, error=error)
        return path, None

    async def _handle_media(self, request) -> Any:
        """Serve a registered local file for LINE's media URLs. Defence-in-depth: the resolved
        path is rechecked against allowed roots (tempdir, ``/tmp``→``/private/tmp`` on macOS, HERMES_HOME).

        Defence-in-depth: even though ``_register_media`` is only called from trusted internal code, we
        recheck the resolved path against an allowed-roots set before serving. Sources allowed:
        ``tempfile.gettempdir()``, ``/tmp`` (which resolves to ``/private/tmp`` on macOS), and
        ``HERMES_HOME``. PR #8398.
        """
        from aiohttp import web
        token = request.match_info["token"]
        file_path, expires_at = self._media_tokens.get(token) or ("", 0.0)
        if not file_path:
            return web.Response(status=404, text="not found")
        if time.time() > expires_at:
            self._media_tokens.pop(token, None)
            return web.Response(status=410, text="gone")
        path = Path(file_path)
        if not path.is_file():
            return web.Response(status=404, text="not found")
        try:
            from hermes_constants import get_hermes_home
            hermes_home = Path(get_hermes_home()).resolve()
        except Exception:
            hermes_home = Path.home().joinpath(".hermes").resolve()
        resolved = path.resolve()
        if not any(resolved.is_relative_to(r) for r in (Path(tempfile.gettempdir()).resolve(), Path("/tmp").resolve(), hermes_home)):  # no-tmp: ok — macOS /private/tmp alias in the allowed-roots check, not a write target
            logger.warning("LINE: refusing to serve outside allowed roots: %s", resolved)
            return web.Response(status=403, text="forbidden")
        content_type = mimetypes.guess_type(str(path))[0] or "application/octet-stream"
        return web.FileResponse(path, headers={"Content-Type": content_type})

    async def send_image_file(
        self, chat_id: str, image_path: str, caption: Optional[str] = None, metadata: Optional[dict[str, Any]] = None
    ) -> SendResult:
        path, err = self._check_media_file("image", image_path)
        if err:
            return err
        url = self._serve_file(path)
        if not url.lower().startswith("https://"):
            return SendResult(success=False, error=f"LINE image URL must be HTTPS: {url}")
        msgs: list[dict[str, Any]] = [_image_message(url)]
        return await self._send_messages(chat_id, msgs + ([_text_message(caption)] if caption else []))

    async def send_voice(
        self, chat_id: str, audio_path: str, duration_ms: int = 1000, metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        path, err = self._check_media_file("audio", audio_path)
        if err:
            return err
        return await self._send_messages(chat_id, [_audio_message(self._serve_file(path), duration_ms)])

    async def send_video(
        self, chat_id: str, video_path: str, preview_path: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None) -> SendResult:
        path, err = self._check_media_file("video", video_path)
        if err:
            return err
        # LINE requires previewImageUrl: use the supplied preview, else a stdlib 1×1 PNG.
        # Use one if supplied, otherwise write a stdlib 1×1 PNG to /tmp and serve it. PR #8398.
        if preview_path and Path(preview_path).is_file():
            preview_url = self._serve_file(Path(preview_path))
        else:
            tmp = tempfile.NamedTemporaryFile(suffix=".png", delete=False)
            try:
                tmp.write(_FALLBACK_PNG_PREVIEW)
                tmp.flush()
                tmp.close()
                preview_url = self._media_url(self._register_media(tmp.name, cleanup=True), "preview.png")
            except Exception:
                _unlink_quietly(tmp.name)
                raise
        return await self._send_messages(chat_id, [_video_message(self._serve_file(path), preview_url)])

    async def _send_messages(
        self, chat_id: str, messages: list[dict[str, Any]], *, force_push: bool = False, text: bool = False,
        message_id: Optional[str] = None,
    ) -> SendResult:
        """Send built message objects, batched at 5/call: reply token first, then push. ``text``
        selects the text contract: reply success reports the token as message_id; push failure logs at error."""
        if not self._client:
            return SendResult(success=False, error="LINE adapter not connected")
        if not messages:
            return SendResult(success=True, message_id=None)
        n = LINE_MAX_MESSAGES_PER_CALL
        batches = [messages[i:i + n] for i in range(0, len(messages), n)]
        token, used_reply = self._consume_reply_token(chat_id, message_id)
        start = 0
        sent_id: Optional[str] = None
        push_reason = "force_push" if force_push else ("no_token" if not used_reply else "")
        if used_reply and not force_push:
            try:
                sent_id = await self._client.reply(token, batches[0])
                self._remember_bot_message(sent_id)
                _log_send("reply", chat_id, batches[0], "turn")
                if text:
                    return SendResult(success=True, message_id=sent_id or token)
                start = 1
            except Exception as exc:
                logger.info("LINE: reply token rejected (%s); falling back to push", exc)
                push_reason = "reply_rejected"
        for i in range(start, len(batches)):  # push the rest (reply token is single-use)
            try:
                pushed_id = await self._client.push(chat_id, batches[i])
                _log_send("push", chat_id, batches[i], "overflow" if i > 0 else (push_reason or "overflow"))
                if pushed_id:
                    sent_id = str(pushed_id)
                    self._remember_bot_message(sent_id)
            except Exception as exc:
                # Upstream v0.23.4: the text may echo the proxy URL, so redact before logging/returning.
                shown = describe_proxy_error(exc, env_proxy_for_redaction(LINE_PUSH_URL, trust_env=gateway_trust_env())) or str(exc)
                if i > 0:
                    logger.warning("LINE: push for follow-up batch failed: %s", shown)
                    return SendResult(success=False, error=shown)
                if text:
                    logger.error("LINE: push send failed: %s", shown)
                # Fork: Beeper fallback on push failure (429 etc.).
                fallback = await self._try_beeper_fallback(chat_id, messages, exc)
                if fallback is not None:
                    return fallback
                return SendResult(success=False, error=shown)
        # Record bot send time for reply-to-bot timestamp detection (layer 5)
        self._note_bot_sent(chat_id)
        return SendResult(success=True, message_id=sent_id)


def _unlink_quietly(path: str) -> None:
    with contextlib.suppress(OSError):
        os.unlink(path)


def _env_credentials_present() -> bool:
    return all(str(_get_scoped_secret(k) or "").strip() for k in ("LINE_CHANNEL_ACCESS_TOKEN", "LINE_CHANNEL_SECRET"))


def check_requirements() -> bool:
    """Plugin gate: require credentials AND aiohttp at runtime."""
    if not _env_credentials_present():
        return False
    try:
        import aiohttp
        return True
    except ImportError:
        return False


def validate_config(config) -> bool:
    return all(_credentials(config))


def is_connected(config) -> bool:
    """Surface in ``hermes status`` even before the adapter is instantiated."""
    return validate_config(config)


def _env_enablement() -> Optional[dict[str, Any]]:
    """``env_enablement_fn``: seed ``PlatformConfig.extra`` from env-only setups so ``hermes status`` sees them."""
    if not _env_credentials_present():
        return None
    return _seed_extra_from_env(_ENV_SEED_KEYS, home_env="LINE_HOME_CHANNEL")



async def _standalone_send(
    pconfig, chat_id: str, message: str, *,
    thread_id: Optional[str] = None, media_files: Optional[list[str]] = None, force_document: bool = False,
) -> dict[str, Any]:
    """Out-of-process Push delivery for cron jobs detached from the gateway (no inbound event → no
    reply token). ``thread_id`` is ignored (no threads); ``media_files`` need the webhook server."""
    token = _credentials(pconfig)[0]
    if not token or not chat_id:
        return send_error("LINE standalone send: missing token or chat_id")
    messages = _text_messages(message or "")
    if not messages:
        return {"success": True, "message_id": None}
    if media_files:  # tell the recipient media was generated but not delivered
        messages.append(_text_message(
            t("platform.line.standalone.attachments_not_deliverable", count=str(len(media_files)))))
        messages = messages[:LINE_MAX_MESSAGES_PER_CALL]
    try:
        sent_id = await _LineClient(token).push(chat_id, messages)
        _log_send("push", chat_id, messages, "proactive")
        return {"success": True, "message_id": sent_id}
    except Exception as exc:  # the text may echo the proxy URL: it reaches the model
        return send_error(describe_proxy_error(exc, env_proxy_for_redaction(LINE_PUSH_URL, trust_env=gateway_trust_env())) or str(exc))


_SETUP_PROMPTS = (  # (env var, prompt, masked)
    ("LINE_CHANNEL_ACCESS_TOKEN", "Channel access token", True),
    ("LINE_CHANNEL_SECRET", "Channel secret", True),
    ("LINE_PUBLIC_URL", "Public HTTPS base URL (optional, e.g. https://my-tunnel.example.com)", False),
    ("LINE_ALLOWED_USERS", "Allowed user IDs (comma-separated; blank=skip)", False))


def interactive_setup() -> None:
    """``hermes setup line`` wizard (writes ``~/.hermes/.env``); CLI helpers are lazy-imported."""
    from hermes_cli.config import get_env_value, save_env_value
    from hermes_cli.cli_output import print_header, print_info, prompt
    from hermes_cli.setup_platforms import declines_reconfigure
    print_header("LINE Messaging API")
    if declines_reconfigure("LINE", "Reconfigure LINE?", "LINE_CHANNEL_ACCESS_TOKEN"):
        return
    print_info("Create a Messaging API channel at https://developers.line.biz/console/ then copy the values below.")
    for var, question, secret in _SETUP_PROMPTS:
        suffix = " [keep current]" if get_env_value(var) else ""
        value = prompt(f"{question}{suffix}", password=secret)
        if value:
            save_env_value(var, value)
    print_info("Done. Set the webhook URL in the LINE console to <your-public-url>/line/webhook and enable 'Use webhook'.")


def register(ctx) -> None:
    ctx.register_platform(
        name="line", label="LINE", adapter_factory=lambda cfg: LineAdapter(cfg), check_fn=check_requirements,
        dashboard_description="Use Hermes from LINE via the LINE Messaging API webhook.",
        docs_url="https://hermes-agent.nousresearch.com/docs/user-guide/messaging/line",
        validate_config=validate_config, is_connected=is_connected,
        required_env=["LINE_CHANNEL_ACCESS_TOKEN", "LINE_CHANNEL_SECRET"], install_hint="pip install aiohttp",
        setup_fn=interactive_setup, env_enablement_fn=_env_enablement, cron_deliver_env_var="LINE_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send, allowed_users_env="LINE_ALLOWED_USERS",
        allow_all_env="LINE_ALLOW_ALL_USERS",
        max_message_length=LINE_SAFE_BUBBLE_CHARS,  # per-bubble cap is 5000; smart-chunker uses 4500
        emoji="💚", pii_safe=False, allow_update_command=True,
        platform_hint=(
            "You are chatting via LINE Messaging API. LINE does NOT render "
            "Markdown — text bubbles show ** and # literally. Bare URLs are "
            "auto-linked, but \\[label\\](url) syntax is not. Each text bubble "
            "is capped at 5000 characters and at most 5 bubbles are sent per "
            "reply, so keep responses concise. Image/audio/video sending "
            "requires LINE_PUBLIC_URL configured to a publicly reachable HTTPS "
            "host. Slow responses surface a 'Get answer' button the user taps "
            "to fetch the reply via a fresh free token."))
