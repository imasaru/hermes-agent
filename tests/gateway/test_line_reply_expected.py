"""reply_expected propagation from the LINE adapter onto MessageEvent, and the
silence_allowed verdict it feeds into.

LINE is the one platform that can positively assert, per inbound message, whether
the bot was addressed:

* True  -- mentioned (native @mention / wake word / quote), so a reply IS expected.
* False -- NOT addressed, dispatched only because LINE_SOFT_GATE is on; the adapter
  positively determined the bot is not addressed, so a bare silence marker is fine.
* None  -- undeterminable (continuation-only group chatter, a room, or a DM); the
  marker must not be dropped.

That verdict rides on MessageEvent.reply_expected and decides whether a successful
bare silence marker is kept.

Outcome-based: feed a real webhook event through _handle_message_event and assert on
MessageEvent.reply_expected; assert on silence_allowed directly.
"""
from __future__ import annotations

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.gateway._plugin_adapter_loader import load_plugin_adapter

_line = load_plugin_adapter("line")
LineAdapter = _line.LineAdapter

from gateway.response_filters import INTERNAL_NOTIFICATION_DISPLAY_KIND, silence_allowed  # noqa: E402


def _clear_line_env(monkeypatch):
    for var in (
        "LINE_CHANNEL_ACCESS_TOKEN", "LINE_CHANNEL_SECRET",
        "LINE_MENTION_KEYWORDS", "LINE_GROUP_KEYWORD",
        "LINE_SOFT_GATE", "LINE_SHOW_THINKING_BLOCKS",
        "LINE_GROUP_REPLY_MODE", "LINE_PUBLIC_URL", "LINE_HOST",
        "HERMES_LINE_FALLBACK_BEEPER", "HERMES_LINE_FALLBACK_SCRIPT",
        "HERMES_LINE_FALLBACK_BEEPER_URL", "HERMES_LINE_FALLBACK_BEEPER_TOKEN", "HERMES_LINE_FALLBACK_CHAT_MAP",
    ):
        monkeypatch.delenv(var, raising=False)


def _cfg(tmp_path, **extra):
    from gateway.config import PlatformConfig
    base = {
        "channel_access_token": "tok",
        "channel_secret": "sec",
        "mention_keywords": ["hermes"],
        "contacts_file": str(tmp_path / "line_contacts.json"),
        "public_url": "https://line.example.test",
    }
    base.update(extra)
    return PlatformConfig(enabled=True, extra=base)


def _adapter(monkeypatch, tmp_path, **extra):
    _clear_line_env(monkeypatch)
    ad = LineAdapter(_cfg(tmp_path, **extra))
    ad._client = MagicMock()
    ad._client.loading = AsyncMock()
    ad._client.mark_read = AsyncMock()
    ad._client.reply = AsyncMock()
    ad._client.push = AsyncMock()
    ad._client.get_user_profile = AsyncMock(return_value=None)
    ad._client.get_group_member_profile = AsyncMock(return_value=None)
    ad._client.get_room_member_profile = AsyncMock(return_value=None)
    ad._client.get_group_profile = AsyncMock(return_value=None)
    ad._client.get_room_profile = AsyncMock(return_value=None)
    ad.handle_message = AsyncMock()
    return ad


def _dm_event(text, *, user_id="U1", mid="m1"):
    return {
        "type": "message", "replyToken": "rt",
        "source": {"type": "user", "userId": user_id},
        "message": {"type": "text", "id": mid, "text": text},
    }


def _group_event(text, *, user_id="U1", group_id="C1", mid="m1"):
    return {
        "type": "message", "replyToken": "rt", "timestamp": 1791700000000,
        "source": {"type": "group", "groupId": group_id, "userId": user_id},
        "message": {"type": "text", "id": mid, "text": text},
    }


def _room_event(text, *, user_id="U1", room_id="R1", mid="m1"):
    return {
        "type": "message", "replyToken": "rt",
        "source": {"type": "room", "roomId": room_id, "userId": user_id},
        "message": {"type": "text", "id": mid, "text": text},
    }


async def _deliver(ad, event):
    await ad._handle_message_event(event)
    pending = [t for t in asyncio.all_tasks() if t is not asyncio.current_task() and not t.done()]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    await asyncio.sleep(0)


def _event(ad):
    return ad.handle_message.await_args.args[0]


class TestReplyExpectedFromAdapter:

    def test_soft_gate_unaddressed_group_is_false(self, monkeypatch, tmp_path):
        """Not addressed, dispatched only because LINE_SOFT_GATE is on: the adapter
        positively determined the bot is NOT addressed."""
        ad = _adapter(monkeypatch, tmp_path, soft_gate=True)
        asyncio.run(_deliver(ad, _group_event("dinner at 7")))
        ad.handle_message.assert_awaited_once()
        assert _event(ad).reply_expected is False
        assert _event(ad).metadata["line_group_addressed"] is False

    def test_mention_group_is_true(self, monkeypatch, tmp_path):
        """Native @mention (mentionees isSelf): the bot was addressed."""
        ad = _adapter(monkeypatch, tmp_path)
        ad._bot_user_id = "Ubot"
        event = _group_event("hey")
        event["message"]["mention"] = {"mentionees": [{"isSelf": True, "userId": "Ubot"}]}
        asyncio.run(_deliver(ad, event))
        ad.handle_message.assert_awaited_once()
        assert _event(ad).reply_expected is True
        assert _event(ad).metadata["is_mentioned"] is True

    def test_keyword_group_is_true(self, monkeypatch, tmp_path):
        """Wake-word match addresses the bot -> reply_expected True."""
        ad = _adapter(monkeypatch, tmp_path)
        asyncio.run(_deliver(ad, _group_event("hermes, what's up")))
        ad.handle_message.assert_awaited_once()
        assert _event(ad).reply_expected is True

    def test_continuation_window_group_is_none(self, monkeypatch, tmp_path):
        """Not mentioned, but inside a live conversation: undeterminable -> None."""
        ad = _adapter(monkeypatch, tmp_path)
        # Place C1 inside the continuation window (recently addressed).
        ad._group_last_addressed["C1"] = time.time()
        asyncio.run(_deliver(ad, _group_event("got it")))
        ad.handle_message.assert_awaited_once()
        assert _event(ad).reply_expected is None

    def test_room_is_none(self, monkeypatch, tmp_path):
        """Rooms do not run the addressing check."""
        ad = _adapter(monkeypatch, tmp_path)
        asyncio.run(_deliver(ad, _room_event("hello", user_id="U9", room_id="R9")))
        ad.handle_message.assert_awaited_once()
        assert _event(ad).reply_expected is None

    def test_dm_is_none(self, monkeypatch, tmp_path):
        """DMs keep today's behaviour: reply_expected stays unset (None)."""
        ad = _adapter(monkeypatch, tmp_path)
        asyncio.run(_deliver(ad, _dm_event("hello")))
        ad.handle_message.assert_awaited_once()
        assert _event(ad).reply_expected is None


class TestSilenceAllowedVerdict:

    # A plainly human display kind: not in MACHINERY_DISPLAY_KINDS.
    NON_MACHINERY = "human_turn"

    def test_unknown_reply_needed(self):
        """Unknown addressing (None) means a reply IS needed: silence not allowed."""
        assert silence_allowed(self.NON_MACHINERY, None) is False

    def test_not_addressed_silence_allowed(self):
        """Adapter determined not addressed (False): silence allowed."""
        assert silence_allowed(self.NON_MACHINERY, False) is True

    def test_addressed_reply_needed(self):
        """Adapter determined addressed (True): silence not allowed."""
        assert silence_allowed(self.NON_MACHINERY, True) is False

    def test_machinery_silence_allowed(self):
        """Machinery display kind is silent regardless of reply_expected."""
        assert silence_allowed(INTERNAL_NOTIFICATION_DISPLAY_KIND, None) is True
        assert silence_allowed(INTERNAL_NOTIFICATION_DISPLAY_KIND, True) is True
