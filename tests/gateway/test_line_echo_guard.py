"""Beeper-fallback echoes must not be dispatched back into the agent.

LINE posts the fallback from the owner's account, then delivers that same
text on the webhook. Outcome: drive ``_handle_message_event`` and assert the
message was dispatched or dropped.
"""
from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

from tests.gateway.test_line_restored_features import (
    _deliver,
    _dm_event,
    _fb_adapter,
    _group_event,
)

HDR = "【{agent_name}】"
FTR = "― {agent_name} 🦞（{owner}のアカウント経由）"
CFG = dict(
    fallback_beeper_agent_name="Luman",
    fallback_beeper_owner="Evan",
    fallback_beeper_header=HDR,
    fallback_beeper_footer=FTR,
    fallback_beeper_owner_user_id="Uevan",
)

# Recorded markdown keeps quote/list markers; the webhook echo has them stripped.
_SENT_WITH_MARKERS = (
    "hermes look\n"
    "> quoted this exact sentence from the earlier thread\n"
    ">> nested quote that line also lost its markers\n"
    "- a bullet point that line also changed\n"
    "1. numbered item that should match too"
)
_ECHO_WITHOUT_MARKERS = (
    "hermes look\n"
    "quoted this exact sentence from the earlier thread\n"
    "nested quote that line also lost its markers\n"
    "a bullet point that line also changed\n"
    "numbered item that should match too"
)


def _markers(ad):
    return ad._beeper_fallback_header.strip(), ad._beeper_fallback_footer.strip()


def _observe_store(ad):
    store = SimpleNamespace(rows=[])

    def get_or_create_session(source, **_kw):
        return SimpleNamespace(session_id="sid")

    store.get_or_create_session = get_or_create_session
    store.append_to_transcript = lambda sid, entry, **kw: store.rows.append((sid, entry))
    ad.set_session_store(store)
    return store


def test_blockquote_echo_without_gt_dropped(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path)
    ad._record_fallback_send("Cgroup", _SENT_WITH_MARKERS, None)
    asyncio.run(_deliver(
        ad, _group_event(_ECHO_WITHOUT_MARKERS, user_id="Uevan", group_id="Cgroup")))
    ad.handle_message.assert_not_awaited()


def test_owner_header_footer_dropped_with_empty_cache(monkeypatch, tmp_path, caplog):
    """Restart: memory cache is empty, so only the rendered header/footer can drop it."""
    ad = _fb_adapter(monkeypatch, tmp_path, **CFG)
    assert ad._fallback_sent == {}
    header, footer = _markers(ad)
    assert header and footer
    echo = f"\n{header}\nhermes full echo after a restart\n\n{footer}\n"
    store = _observe_store(ad)
    with caplog.at_level(logging.INFO):
        asyncio.run(_deliver(ad, _group_event(echo, user_id="Uevan", group_id="Cgroup")))
    ad.handle_message.assert_not_awaited()
    assert "owner-marker" in caplog.text
    # Unaddressed owner echo (no wake word) must not land in the transcript either.
    quiet = f"{header}\njust chatter no wake word\n\n{footer}"
    asyncio.run(_deliver(ad, _group_event(quiet, user_id="Uevan", group_id="Cgroup", mid="m2")))
    assert store.rows == []
    asyncio.run(_deliver(ad, _group_event("dinner at 7", user_id="Uevan", group_id="Cgroup", mid="m3")))
    assert store.rows
    ad.handle_message.assert_not_awaited()
    assert ad._beeper_owner_user_id == "Uevan"


def test_owner_plain_mention_processed(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path, **CFG)
    assert ad._fallback_sent == {}
    asyncio.run(_deliver(
        ad, _group_event("hermes what's the plan", user_id="Uevan", group_id="Cgroup")))
    ad.handle_message.assert_awaited_once()
    assert "what's the plan" in ad.handle_message.await_args.args[0].text


def test_non_owner_header_processed(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path, **CFG)
    header, footer = _markers(ad)
    text = f"{header}\nhermes a human pasted the attribution\n\n{footer}"
    asyncio.run(_deliver(ad, _group_event(text, user_id="Uother", group_id="Cgroup")))
    ad.handle_message.assert_awaited_once()
    # Owner id unknown: the marker check does nothing, so the same text is processed.
    cfg = {k: v for k, v in CFG.items() if k != "fallback_beeper_owner_user_id"}
    ad2 = _fb_adapter(monkeypatch, tmp_path, **cfg)
    asyncio.run(_deliver(ad2, _group_event(text, user_id="Uevan", group_id="Cgroup", mid="m9")))
    ad2.handle_message.assert_awaited_once()


def test_header_only_and_footer_only_echo_dropped(monkeypatch, tmp_path):
    cfg = {k: v for k, v in CFG.items() if k != "fallback_beeper_owner_user_id"}
    cfg["home_channel"] = {"user_id": "Uevan", "chat_id": "Cgroup", "name": "Home"}
    ad = _fb_adapter(monkeypatch, tmp_path, **cfg)
    header, footer = _markers(ad)
    header_only = f"{header}\nhermes header-only echo body stays"
    footer_only = f"hermes footer-only echo body stays\n\n{footer}"
    assert header_only.strip().startswith(header) and not header_only.strip().endswith(footer)
    assert footer_only.strip().endswith(footer) and not footer_only.strip().startswith(header)
    assert ad._fallback_sent == {}
    asyncio.run(_deliver(
        ad, _group_event(header_only, user_id="Uevan", group_id="Cgroup", mid="m1")))
    asyncio.run(_deliver(
        ad, _group_event(footer_only, user_id="Uevan", group_id="Cgroup", mid="m2")))
    ad.handle_message.assert_not_awaited()


def test_short_send_echo_dropped_by_hash(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path, **CFG)
    ad._record_fallback_send("Uevan", "🦞", None)
    asyncio.run(_deliver(ad, _dm_event("🦞", user_id="Uevan", mid="m1")))
    ad.handle_message.assert_not_awaited()
    asyncio.run(_deliver(ad, _dm_event("ok", user_id="Uevan", mid="m2")))
    ad.handle_message.assert_awaited_once()


def test_non_text_echo_unchanged(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path, **CFG)
    ad._download_media = AsyncMock(return_value=(None, None))
    ad._record_fallback_send("Uevan", "[image]", None)
    ev = _dm_event("", user_id="Uevan", mid="mimg")
    ev["message"] = {"type": "image", "id": "mimg"}
    asyncio.run(_deliver(ad, ev))
    ad.handle_message.assert_not_awaited()
    ev2 = _dm_event("", user_id="Uother", mid="mimg2")
    ev2["message"] = {"type": "image", "id": "mimg2"}
    asyncio.run(_deliver(ad, ev2))
    ad.handle_message.assert_awaited_once()


def test_empty_header_footer_config_unchanged(monkeypatch, tmp_path):
    ad = _fb_adapter(
        monkeypatch, tmp_path,
        fallback_beeper_owner_user_id="Uevan",
        fallback_beeper_agent_name="Luman",
        fallback_beeper_owner="Evan",
        fallback_beeper_header="",
        fallback_beeper_footer="",
    )
    assert ad._beeper_fallback_header == ""
    assert ad._beeper_fallback_footer == ""
    text = "【Luman】\nhermes hello from the owner\n\n― Luman 🦞（Evanのアカウント経由）"
    asyncio.run(_deliver(ad, _group_event(text, user_id="Uevan", group_id="Cgroup")))
    ad.handle_message.assert_awaited_once()


def test_owner_from_typed_home_channel_in_real_config(monkeypatch, tmp_path):
    """Production config: home_channel is a typed PlatformConfig field, not in extra."""
    from gateway.config import PlatformConfig
    from plugins.platforms.line.adapter import LineAdapter
    from tests.gateway.test_line_restored_features import _adapter
    cfg = {k: v for k, v in CFG.items() if k != "fallback_beeper_owner_user_id"}
    pc = PlatformConfig.from_dict({
        "enabled": True, "channel_access_token": "tok", "channel_secret": "sec",
        "mention_keywords": ["hermes"], "contacts_file": str(tmp_path / "c.json"),
        "home_channel": {"platform": "line", "chat_id": "Uevan", "name": "Uevan", "user_id": "Uevan"},
        **cfg,
    })
    assert "home_channel" not in (pc.extra or {})
    assert LineAdapter(pc)._beeper_owner_user_id == "Uevan"
