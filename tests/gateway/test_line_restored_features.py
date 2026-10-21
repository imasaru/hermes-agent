"""Regression tests for LINE adapter features restored from a0c3fd2653.

These must fail if a restored feature is removed again: staged display names,
contacts persistence, webhook verification, 429/Beeper fallback, LINE_SOFT_GATE,
LINE_SHOW_THINKING_BLOCKS, group/room names, room member profiles, session titles,
media builders, reply-state prune/find_pending_for_chat, and _unfence.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.gateway._plugin_adapter_loader import load_plugin_adapter

_line = load_plugin_adapter("line")
LineAdapter = _line.LineAdapter
RequestCache = _line.RequestCache
State = _line.State
_unfence = _line._unfence
_image_message = _line._image_message
_audio_message = _line._audio_message
_video_message = _line._video_message
_text_messages = _line._text_messages
_LineClient = _line._LineClient
strip_markdown_preserving_urls = _line.strip_markdown_preserving_urls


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


class _FakeResp:
    def __init__(self, status=200, payload=None):
        self.status = status
        self._payload = payload if payload is not None else {}

    async def json(self, content_type=None):
        return self._payload

    async def text(self):
        return json.dumps(self._payload)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeSession:
    def __init__(self, status=200, payload=None):
        self._resp = _FakeResp(status, payload)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def get(self, url, headers=None):
        return self._resp

    def post(self, url, headers=None, json=None):
        return self._resp


class _FakeReq:
    def __init__(self, *, query=None, body=b"", headers=None):
        self.query = query or {}
        self.headers = headers or {}
        self._body = body

    async def read(self):
        return self._body


# ---------------------------------------------------------------------------
# Staged display names + contacts persistence
# ---------------------------------------------------------------------------

class TestStagedDisplayNameAndContacts:

    def test_dm_staged_names_and_contacts_reload(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad._client.get_user_profile = AsyncMock(return_value={"displayName": "Alice"})

        asyncio.run(_deliver(ad, _dm_event("hello", user_id="U1")))
        first = ad.handle_message.await_args.args[0]
        assert first.source.user_name == "U1"
        assert ad._client.get_user_profile.await_count >= 1
        assert ad._display_names["U1"] == "Alice"

        asyncio.run(_deliver(ad, _dm_event("again", user_id="U1", mid="m2")))
        second = ad.handle_message.await_args.args[0]
        assert second.source.user_name == "Alice|U1"

        asyncio.run(_deliver(ad, _dm_event("third", user_id="U1", mid="m3")))
        third = ad.handle_message.await_args.args[0]
        assert third.source.user_name == "Alice"

        contacts = json.loads((tmp_path / "line_contacts.json").read_text(encoding="utf-8"))
        assert contacts["display_names"]["U1"] == "Alice"

        ad2 = LineAdapter(_cfg(tmp_path))
        assert ad2._display_names["U1"] == "Alice"

    def test_addressed_group_staged_names(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad._client.get_group_member_profile = AsyncMock(return_value={"displayName": "Carol"})

        asyncio.run(_deliver(ad, _group_event("hermes hi", user_id="U1")))
        first = ad.handle_message.await_args.args[0]
        assert first.source.user_name == "U1"
        assert ad._client.get_group_member_profile.await_count >= 1

        asyncio.run(_deliver(ad, _group_event("hermes again", user_id="U1", mid="m2")))
        assert ad.handle_message.await_args.args[0].source.user_name == "Carol|U1"

        asyncio.run(_deliver(ad, _group_event("hermes third", user_id="U1", mid="m3")))
        assert ad.handle_message.await_args.args[0].source.user_name == "Carol"

    def test_profile_lookup_failure_logs_http_status(self, monkeypatch, tmp_path, caplog):
        _clear_line_env(monkeypatch)
        ad = LineAdapter(_cfg(tmp_path))
        ad._client = _LineClient("tok")
        monkeypatch.setattr(
            _LineClient, "_session",
            staticmethod(lambda _timeout: _FakeSession(status=403, payload={"message": "forbidden"})),
        )
        with caplog.at_level(logging.WARNING, logger=_line.logger.name):
            asyncio.run(ad._ensure_display_name("Ufail"))
        assert "403" in caplog.text
        assert "HTTP" in caplog.text
        assert "Ufail" not in ad._display_names


# ---------------------------------------------------------------------------
# Webhook verification
# ---------------------------------------------------------------------------

class TestWebhookVerification:

    def test_get_challenge(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        resp = asyncio.run(ad._handle_webhook_verification(_FakeReq(query={"challenge": "abc123"})))
        assert resp.status == 200
        body = json.loads(resp.body.decode() if isinstance(resp.body, (bytes, bytearray)) else resp.text)
        assert body == {"challenge": "abc123", "statusCode": 1}

    def test_get_without_challenge_ok(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        resp = asyncio.run(ad._handle_webhook_verification(_FakeReq(query={})))
        assert resp.status == 200

    def test_post_challenge_skips_signature(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        body = json.dumps({"challenge": "post-tok"}).encode()
        resp = asyncio.run(ad._handle_webhook(_FakeReq(body=body, headers={})))
        assert resp.status == 200
        payload = json.loads(resp.body.decode() if isinstance(resp.body, (bytes, bytearray)) else resp.text)
        assert payload["challenge"] == "post-tok"
        assert payload["statusCode"] == 1

    def test_connect_registers_get_verification_route(self, monkeypatch, tmp_path):
        _clear_line_env(monkeypatch)
        ad = LineAdapter(_cfg(tmp_path))
        monkeypatch.setattr(ad, "_acquire_platform_lock", lambda *a, **k: True)
        monkeypatch.setattr(ad, "_wire_plugin_handlers", lambda app: None)
        monkeypatch.setattr(ad, "_mark_connected", lambda: None)
        monkeypatch.setattr(_LineClient, "get_bot_user_id", AsyncMock(return_value="Ubot"))
        captured = {}

        async def fake_bind(adapter, app, *args, **kwargs):
            captured["app"] = app
            return MagicMock()

        monkeypatch.setattr("gateway.platforms.shared_ingress.bind_listener", fake_bind)
        assert asyncio.run(ad.connect()) is True
        methods = {(route.method, str(route.resource.canonical)) for route in captured["app"].router.routes()}
        assert ("GET", ad.webhook_path) in methods
        assert ("POST", ad.webhook_path) in methods


# ---------------------------------------------------------------------------
# 429 / monthly quota → Beeper fallback
# ---------------------------------------------------------------------------

_BEEPER_TOKEN = "bdapi_TESTSECRET_never_log_me_1234567890"


def _fb_adapter(monkeypatch, tmp_path, **extra):
    base = {
        "fallback_beeper": True,
        "fallback_beeper_url": "http://beeper.test:23373",
        "fallback_beeper_token": _BEEPER_TOKEN,
        "line_fallback_chat_map": {"Cgroup": "974"},
    }
    base.update(extra)
    ad = _adapter(monkeypatch, tmp_path, **base)
    ad._client.push = AsyncMock(side_effect=RuntimeError('LINE push 429: {"message":"You have reached your monthly limit."}'))
    return ad


class TestBeeperQuotaFallback:

    def test_success_builds_rest_request_with_mapped_chat_and_plain_text(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(200, '{"chatID":"974","pendingMessageID":"p1"}'))
        result = asyncio.run(ad.send("Cgroup", "**hello** <think>secret plan</think>world"))
        assert result.success and result.message_id == "p1"
        url, token, body = ad._beeper_post.await_args.args
        assert url == "http://beeper.test:23373/v1/chats/974/messages"
        assert token == _BEEPER_TOKEN
        assert set(body) == {"text"}
        assert "hello" in body["text"] and "world" in body["text"]
        assert "secret plan" not in body["text"] and "{'type'" not in body["text"]
        assert ad._bot_recently_sent("Cgroup")

    def test_plain_text_joins_parts_and_describes_media(self):
        txt = _line._messages_plain_text([
            {"type": "text", "text": "a"}, {"type": "image", "originalContentUrl": "x"}, {"type": "text", "text": "b"}])
        assert txt == "a\n\n[image]\n\nb"

    def test_unmapped_chat_refuses(self, monkeypatch, tmp_path, caplog):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(200, "{}"))
        with caplog.at_level(logging.WARNING):
            result = asyncio.run(ad.send("Cother", "hello"))
        assert not result.success
        ad._beeper_post.assert_not_awaited()
        assert "no Beeper chat mapped" in caplog.text

    def test_dm_unmapped_refuses(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(200, "{}"))
        assert not asyncio.run(ad.send("Uevan", "hi")).success
        ad._beeper_post.assert_not_awaited()

    def test_disabled_gate_does_not_call(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path, fallback_beeper=False)
        ad._beeper_post = AsyncMock(return_value=(200, "{}"))
        assert not asyncio.run(ad.send("Cgroup", "hello")).success
        ad._beeper_post.assert_not_awaited()

    def test_env_off_overrides(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        monkeypatch.setenv("HERMES_LINE_FALLBACK_BEEPER", "off")
        ad2 = LineAdapter(_cfg(tmp_path, fallback_beeper=True, fallback_beeper_url="http://x",
                               fallback_beeper_token="t", line_fallback_chat_map={"Cgroup": "974"}))
        assert ad2._beeper_fallback_enabled is False

    def test_chat_map_env_parsing(self):
        assert _line._parse_chat_map('{"C1": 974}') == {"C1": "974"}
        assert _line._parse_chat_map("C1=974,C2=975") == {"C1": "974", "C2": "975"}
        assert _line._parse_chat_map("") == {}

    def test_non_quota_error_does_not_call_beeper(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._client.push = AsyncMock(side_effect=RuntimeError("LINE push 500: boom"))
        ad._beeper_post = AsyncMock(return_value=(200, "{}"))
        assert not asyncio.run(ad.send("Cgroup", "hello")).success
        ad._beeper_post.assert_not_awaited()

    def test_401_logged_as_failure_without_token(self, monkeypatch, tmp_path, caplog):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(401, '{"message":"Unauthorized","echo":"%s"}' % _BEEPER_TOKEN))
        with caplog.at_level(logging.DEBUG):
            result = asyncio.run(ad.send("Cgroup", "hello"))
        assert not result.success
        assert "HTTP 401" in caplog.text and "Unauthorized" in caplog.text
        assert _BEEPER_TOKEN not in caplog.text
        assert not ad._fallback_sent

    def test_token_never_logged_on_success_or_error(self, monkeypatch, tmp_path, caplog):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(side_effect=RuntimeError(f"conn refused {_BEEPER_TOKEN}"))
        with caplog.at_level(logging.DEBUG):
            asyncio.run(ad.send("Cgroup", "hello"))
            ad._beeper_post = AsyncMock(return_value=(200, "{}"))
            asyncio.run(ad.send("Cgroup", "hello again"))
        assert _BEEPER_TOKEN not in caplog.text

    def test_real_http_request_shape(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        seen = {}

        class _Resp:
            status = 200
            async def text(self):
                return "{}"
            async def __aenter__(self):
                return self
            async def __aexit__(self, *a):
                return False

        class _Sess:
            async def __aenter__(self):
                return self
            async def __aexit__(self, *a):
                return False
            def post(self, url, json=None, headers=None):
                seen.update(url=url, json=json, headers=headers)
                return _Resp()

        monkeypatch.setattr(_LineClient, "_session", staticmethod(lambda timeout: _Sess()))
        status, _ = asyncio.run(ad._beeper_post("http://b/v1/chats/974/messages", "tkn", {"text": "x"}))
        assert status == 200 and seen["json"] == {"text": "x"}
        assert seen["headers"]["Authorization"] == "Bearer tkn"

    def test_echo_of_fallback_send_is_dropped(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(200, "{}"))
        asyncio.run(ad.send("Cgroup", "Hermes reply text"))
        store_rows = []
        ad._observe_group_message = lambda *a, **k: store_rows.append(a)
        # Arrives from Evan's account (not the bot), addressed or not: must be dropped.
        asyncio.run(_deliver(ad, _group_event("hermes reply   text", user_id="Uevan", group_id="Cgroup")))
        asyncio.run(_deliver(ad, _group_event("Hermes reply text", user_id="Uevan", group_id="Cgroup", mid="m2")))
        ad.handle_message.assert_not_awaited()
        assert store_rows == []
        # A different message still flows.
        asyncio.run(_deliver(ad, _group_event("hermes something else", user_id="Uevan", group_id="Cgroup", mid="m3")))
        ad.handle_message.assert_awaited()

    def test_dm_fallback_echo_dropped_other_text_processed(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path,
                         line_fallback_chat_map={"Cgroup": "974", "Uevan": "1090"})
        ad._beeper_post = AsyncMock(return_value=(200, "{}"))
        res = asyncio.run(ad.send("Uevan", "Here is **your** answer"))
        assert res.success
        assert ad._beeper_post.await_args.args[0].endswith("/v1/chats/1090/messages")
        # Echo arrives as a DM from Evan's own user id (LINE DM chat_id == userId).
        asyncio.run(_deliver(ad, _dm_event("Here is your answer", user_id="Uevan")))
        ad.handle_message.assert_not_awaited()
        asyncio.run(_deliver(ad, _dm_event("thanks, and another question", user_id="Uevan", mid="m2")))
        ad.handle_message.assert_awaited_once()
        assert ad.handle_message.await_args.args[0].text.endswith("thanks, and another question")

    def test_echo_of_split_long_send_dropped(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path, line_fallback_chat_map={"Uevan": "1090"})
        ad._record_fallback_send("Uevan", "first part of a long reply. second part of it", None)
        assert ad._is_fallback_echo("Uevan", "second part of it")  is False  # < 20 chars
        assert ad._is_fallback_echo("Uevan", "first part of a long reply.")
        assert not ad._is_fallback_echo("Cgroup", "first part of a long reply.")

    def test_multi_entry_chat_map(self):
        m = _line._parse_chat_map("Cda21=974,Ue44=1090")
        assert m == {"Cda21": "974", "Ue44": "1090"}
        assert _line._parse_chat_map(" Cda21 = 974 , Ue44=1090 ") == {"Cda21": "974", "Ue44": "1090"}

    def test_echo_guard_ttl_default_30min(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        assert ad._fallback_echo_ttl == 1800
        ad._record_fallback_send("Cgroup", "Hermes reply text", "bm1")
        key = next(iter(ad._fallback_sent))
        assert key[0] == "Cgroup" and len(key[1]) == 40  # chat + sha1
        assert ad._fallback_sent[key][2] == "bm1"
        assert ad._is_fallback_echo("Cgroup", "Hermes reply text")
        ts, norm, bid = ad._fallback_sent[key]
        ad._fallback_sent[key] = (time.time() - 1801, norm, bid)
        assert not ad._is_fallback_echo("Cgroup", "Hermes reply text")

    def test_echo_ttl_configurable(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path, fallback_echo_ttl_seconds=60)
        assert ad._fallback_echo_ttl == 60

    def test_echo_within_ttl_dropped_after_ttl_processed(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(200, '{"pendingMessageID":"bm9"}'))
        asyncio.run(ad.send("Cgroup", "Hermes reply text"))
        assert any(v[2] == "bm9" for v in ad._fallback_sent.values())
        asyncio.run(_deliver(ad, _group_event("hermes reply text", user_id="Uevan", group_id="Cgroup")))
        ad.handle_message.assert_not_awaited()
        for k, (ts, norm, bid) in list(ad._fallback_sent.items()):
            ad._fallback_sent[k] = (ts - 3600, norm, bid)
        asyncio.run(_deliver(ad, _group_event("hermes reply text", user_id="Uevan", group_id="Cgroup", mid="m2")))
        ad.handle_message.assert_awaited_once()

    def test_echo_other_chat_not_dropped(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._record_fallback_send("Cgroup", "Hermes reply text", None)
        asyncio.run(_deliver(ad, _group_event("hermes reply text", user_id="Uevan", group_id="Cother")))
        ad.handle_message.assert_awaited_once()

    def test_echo_non_text_type_dropped(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._download_media = AsyncMock(return_value=(None, None))
        ad._record_fallback_send("Uevan", "[image]", None)
        ev = _dm_event("", user_id="Uevan")
        ev["message"] = {"type": "image", "id": "mimg"}
        asyncio.run(_deliver(ad, ev))
        ad.handle_message.assert_not_awaited()

    def test_observe_path_drops_echo(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        store = MagicMock()
        ad._session_store = store
        ad._record_fallback_send("Cgroup", "plain group chatter here", None)
        ad._observe_group_message("Cgroup", "Uevan", "Evan", "plain group chatter here", message_id="x")
        store.get_or_create_session.assert_not_called()
        store.append_to_transcript.assert_not_called()

    def test_rate_cap(self, monkeypatch, tmp_path, caplog):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(200, "{}"))
        results = [asyncio.run(ad.send("Cgroup", f"msg {i}")).success for i in range(7)]
        assert results == [True] * 5 + [False] * 2
        assert ad._beeper_post.await_count == 5

    def test_silent_not_sent(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(200, "{}"))
        res = asyncio.run(ad._try_beeper_fallback("Cgroup", [{"type": "text", "text": "[SILENT]"}], RuntimeError("429")))
        assert res is not None and res.success
        ad._beeper_post.assert_not_awaited()

    def test_fallback_does_not_block_event_loop(self, monkeypatch, tmp_path):
        ad = _fb_adapter(monkeypatch, tmp_path)

        async def slow_post(url, token, body):
            await asyncio.sleep(0.5)
            return 200, "{}"

        ad._beeper_post = slow_post
        ticks = []

        async def ticker():
            for _ in range(20):
                ticks.append(time.monotonic())
                await asyncio.sleep(0.02)

        async def main():
            t = asyncio.create_task(ticker())
            res = await ad.send("Cgroup", "hello")
            await t
            return res

        result = asyncio.run(main())
        assert result.success
        gaps = [b - a for a, b in zip(ticks, ticks[1:])]
        assert len(ticks) == 20 and max(gaps) < 0.3

    def test_no_subprocess_used(self):
        import inspect
        assert "subprocess" not in inspect.getsource(_line)


# ---------------------------------------------------------------------------
# LINE_SOFT_GATE
# ---------------------------------------------------------------------------

class TestSoftGate:

    def test_soft_gate_dispatches_unaddressed_group(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path, soft_gate=True)
        assert ad._soft_gate is True
        asyncio.run(_deliver(ad, _group_event("dinner at 7")))
        ad.handle_message.assert_awaited_once()
        event = ad.handle_message.await_args.args[0]
        assert event.metadata["line_group_addressed"] is False

    def test_hard_gate_observes_unaddressed_group(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        store = SimpleNamespace(sources=[], rows=[])

        def get_or_create_session(source, **_kw):
            store.sources.append(source)
            return SimpleNamespace(session_id="sid", session_key="k", display_name=source.chat_id)

        store.get_or_create_session = get_or_create_session
        store.append_to_transcript = lambda sid, entry, **kw: store.rows.append((sid, entry))
        ad.set_session_store(store)
        asyncio.run(_deliver(ad, _group_event("dinner at 7")))
        ad.handle_message.assert_not_awaited()
        assert store.rows


# ---------------------------------------------------------------------------
# LINE_SHOW_THINKING_BLOCKS
# ---------------------------------------------------------------------------

class TestThinkingBlocks:

    def test_off_strips_think_blocks_from_send_and_cache(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        assert ad._show_thinking_blocks is False
        rid = ad._cache.register_pending("Uchat")
        ad._pending_buttons["Uchat"] = rid
        asyncio.run(ad.send("Uchat", "<think>hidden</think>Visible answer"))
        assert ad._cache.get(rid).payload == "Visible answer"

    def test_on_keeps_think_blocks(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path, show_thinking_blocks=True)
        monkeypatch.setenv("LINE_SHOW_THINKING_BLOCKS", "true")
        ad._show_thinking_blocks = True
        rid = ad._cache.register_pending("Uchat")
        ad._pending_buttons["Uchat"] = rid
        raw = "<think>hidden</think>Visible answer"
        asyncio.run(ad.send("Uchat", raw))
        assert ad._cache.get(rid).payload == raw

        ad._pending_buttons.clear()
        asyncio.run(ad.send("Uother", raw))
        sent = ad._client.push.call_args.args[1]
        assert any("hidden" in (m.get("text") or "") for m in sent)

    def test_env_enables_flag(self, monkeypatch, tmp_path):
        _clear_line_env(monkeypatch)
        monkeypatch.setenv("LINE_SHOW_THINKING_BLOCKS", "true")
        ad = LineAdapter(_cfg(tmp_path))
        assert ad._show_thinking_blocks is True


# ---------------------------------------------------------------------------
# Group / room names + room member names
# ---------------------------------------------------------------------------

class TestChatAndRoomNames:

    def test_group_name_on_addressed_message(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad._client.get_group_profile = AsyncMock(return_value={"groupName": "Team Chat"})
        asyncio.run(_deliver(ad, _group_event("hermes ping")))
        event = ad.handle_message.await_args.args[0]
        assert event.source.chat_name == "Team Chat"
        assert ad._chat_names["C1"] == "Team Chat"

    def test_room_name_and_member_name(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad._client.get_room_profile = AsyncMock(return_value={"name": "Room Nine"})
        ad._client.get_room_member_profile = AsyncMock(return_value={"displayName": "Rin"})
        asyncio.run(_deliver(ad, _room_event("hello", user_id="U9", room_id="R9")))
        first = ad.handle_message.await_args.args[0]
        assert first.source.chat_name == "Room Nine"
        assert first.source.user_name == "U9"
        assert ad._client.get_room_member_profile.await_count >= 1
        assert ad._display_names["U9"] == "Rin"

        asyncio.run(_deliver(ad, _room_event("again", user_id="U9", room_id="R9", mid="m2")))
        assert ad.handle_message.await_args.args[0].source.user_name == "Rin|U9"

    def test_get_chat_info_uses_cached_name(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad._chat_names["C1"] = "Team Chat"
        info = asyncio.run(ad.get_chat_info("C1"))
        assert info["name"] == "Team Chat"
        assert info["type"] == "group"


# ---------------------------------------------------------------------------
# Session titles
# ---------------------------------------------------------------------------

class TestSessionTitles:

    def _store(self, display_name="Craw"):
        db = SimpleNamespace(
            titles=[],
            set_auto_title=MagicMock(side_effect=lambda sid, title, source="derived": db.titles.append(title) or True),
            set_session_title=MagicMock(side_effect=lambda sid, title: db.titles.append(("overwrite", title)) or True),
            set_auto_title_if_empty=MagicMock(),
        )
        entry = SimpleNamespace(session_id="sid-1", session_key="line:C1", display_name=display_name)
        store = SimpleNamespace(entry=entry, saved=[], _db=db)

        def get_or_create_session(source, **_kw):
            return entry

        def _save_entry(key, lock_held=False):
            store.saved.append((key, entry.display_name))

        store.get_or_create_session = get_or_create_session
        store._save_entry = _save_entry
        return store

    def test_group_title_from_chat_name(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        store = self._store(display_name="")
        ad.set_session_store(store)
        ad._client.get_group_profile = AsyncMock(return_value={"groupName": "Team Chat"})
        asyncio.run(_deliver(ad, _group_event("hermes hello")))
        assert store.entry.display_name == "Team Chat"
        assert store.saved
        assert "Team Chat" in store._db.titles

    def test_migrates_old_id_title(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        store = self._store(display_name="C1oldid")
        ad.set_session_store(store)
        ad._client.get_group_profile = AsyncMock(return_value={"groupName": "Team Chat"})
        asyncio.run(_deliver(ad, _group_event("hermes hello")))
        assert store.entry.display_name == "Team Chat"
        assert store._db.set_session_title.called
        assert store._db.set_session_title.call_args.args[1] == "Team Chat"

    def test_dm_title_from_display_name(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        store = self._store(display_name="")
        store.entry.session_key = "line:U1"
        ad.set_session_store(store)
        ad._display_names["U1"] = "Alice"
        asyncio.run(_deliver(ad, _dm_event("hi")))
        assert "Alice" in store.entry.display_name
        assert "U1" in store.entry.display_name


# ---------------------------------------------------------------------------
# Media builders
# ---------------------------------------------------------------------------

class TestMediaBuilders:

    def test_builder_shapes(self):
        img = _image_message("https://x/a.jpg")
        assert img == {
            "type": "image",
            "originalContentUrl": "https://x/a.jpg",
            "previewImageUrl": "https://x/a.jpg",
        }
        aud = _audio_message("https://x/a.m4a", 1500)
        assert aud == {"type": "audio", "originalContentUrl": "https://x/a.m4a", "duration": 1500}
        vid = _video_message("https://x/v.mp4", "https://x/p.png")
        assert vid == {
            "type": "video",
            "originalContentUrl": "https://x/v.mp4",
            "previewImageUrl": "https://x/p.png",
        }

    def test_send_image_uses_builder(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        img = tmp_path / "pic.jpg"
        img.write_bytes(b"\xff\xd8\xff")
        result = asyncio.run(ad.send_image_file("Uchat", str(img), caption="hi"))
        assert result.success
        messages = ad._client.push.call_args.args[1]
        assert messages[0]["type"] == "image"
        assert messages[0]["originalContentUrl"].startswith("https://")
        assert messages[1] == {"type": "text", "text": "hi"}

    def test_send_voice_uses_builder(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        audio = tmp_path / "a.m4a"
        audio.write_bytes(b"audio")
        result = asyncio.run(ad.send_voice("Uchat", str(audio), duration_ms=2500))
        assert result.success
        msg = ad._client.push.call_args.args[1][0]
        assert msg["type"] == "audio"
        assert msg["duration"] == 2500

    def test_send_video_uses_builder(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        video = tmp_path / "v.mp4"
        video.write_bytes(b"video")
        result = asyncio.run(ad.send_video("Uchat", str(video)))
        assert result.success
        msg = ad._client.push.call_args.args[1][0]
        assert msg["type"] == "video"
        assert "previewImageUrl" in msg


# ---------------------------------------------------------------------------
# Reply-state prune / find_pending_for_chat
# ---------------------------------------------------------------------------

class TestReplyState:

    def test_find_pending_for_chat(self):
        cache = RequestCache()
        rid = cache.register_pending("Uchat")
        assert cache.find_pending_for_chat("Uchat") == rid
        assert cache.find_pending_for_chat("Uother") is None
        cache.set_ready(rid, "done")
        assert cache.find_pending_for_chat("Uchat") is None

    def test_prune_expired_pending_and_ready(self):
        cache = RequestCache(ttl_seconds=1, pending_ttl_seconds=5)
        pending = cache.register_pending("Upend")
        ready = cache.register_pending("Uready")
        cache.set_ready(ready, "x")
        cache._entries[pending].created_at = time.time() - 100
        cache._entries[ready].updated_at = time.time() - 100
        removed = cache.prune()
        assert removed == 2
        assert cache.get(pending) is None
        assert cache.get(ready) is None

    def test_prune_keeps_fresh_pending(self):
        cache = RequestCache(ttl_seconds=3600, pending_ttl_seconds=86400)
        rid = cache.register_pending("Uchat")
        assert cache.prune() == 0
        assert cache.get(rid).state is State.PENDING


# ---------------------------------------------------------------------------
# _unfence + silent + mention/postback leftovers
# ---------------------------------------------------------------------------

class TestUnfenceAndHelpers:

    def test_unfence_drops_fences_keeps_content(self):
        match = re.search(r"```[a-zA-Z0-9_+-]*\n?(.*?)```", "```py\nprint(1)\n```", re.DOTALL)
        assert _unfence(match) == "print(1)"
        assert strip_markdown_preserving_urls("```\ncmd\n```") == "cmd"

    def test_silent_is_dropped(self):
        assert _text_messages("[SILENT]") == []

    def test_native_mention_addresses_group(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad._bot_user_id = "Ubot"
        event = _group_event("hey")
        event["message"]["mention"] = {"mentionees": [{"isSelf": True, "userId": "Ubot"}]}
        asyncio.run(_deliver(ad, event))
        ad.handle_message.assert_awaited_once()
        assert ad.handle_message.await_args.args[0].metadata["is_mentioned"] is True
        assert ad.handle_message.await_args.args[0].metadata["line_group_addressed"] is True

    def test_webhook_destination_fills_bot_user_id(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad._bot_user_id = None
        event = _dm_event("hi")
        event["destination"] = "Ubotdest"
        asyncio.run(_deliver(ad, event))
        assert ad._bot_user_id == "Ubotdest"

    def test_walk_qid_alias(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        msg = {"quotedMessageId": "mid-9"}
        assert ad._walk_qid(msg) == "mid-9"
        assert ad._walk_quoted_message_id(msg) == "mid-9"


# ---------------------------------------------------------------------------
# Inbound dedupe: webhookEventId + message.id + redelivery
# ---------------------------------------------------------------------------

class TestInboundDedupe:

    def _ev(self, *, eid, mid, redelivery=False, text="hello"):
        ev = _dm_event(text, user_id="U1", mid=mid)
        ev["webhookEventId"] = eid
        ev["deliveryContext"] = {"isRedelivery": redelivery}
        return ev

    def test_same_event_id_dropped(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad.allow_all = True
        asyncio.run(ad._dispatch_event(self._ev(eid="E1", mid="M1")))
        asyncio.run(ad._dispatch_event(self._ev(eid="E1", mid="M1")))
        assert ad.handle_message.await_count == 1

    def test_same_message_id_different_event_id_dropped(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad.allow_all = True
        asyncio.run(ad._dispatch_event(self._ev(eid="E1", mid="M1")))
        asyncio.run(ad._dispatch_event(self._ev(eid="E2", mid="M1", redelivery=True)))
        assert ad.handle_message.await_count == 1

    def test_unseen_redelivery_processed(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad.allow_all = True
        asyncio.run(ad._dispatch_event(self._ev(eid="E9", mid="M9", redelivery=True)))
        assert ad.handle_message.await_count == 1

    def test_different_messages_processed(self, monkeypatch, tmp_path):
        ad = _adapter(monkeypatch, tmp_path)
        ad.allow_all = True
        asyncio.run(ad._dispatch_event(self._ev(eid="E1", mid="M1")))
        asyncio.run(ad._dispatch_event(self._ev(eid="E2", mid="M2", text="another")))
        assert ad.handle_message.await_count == 2
