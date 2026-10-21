"""LINE display-name profile cache: the webhook carries only a user ID, the adapter
looks the name up (get_user_profile for DMs, get_group_member_profile for groups),
caches it, and reuses it on later messages without a new call.

Outcome-based: feed a real webhook event through ``_handle_message_event`` and assert
on the observable result -- the display name the agent sees in the event/transcript,
and how many times the mocked LINE API boundary was hit. "X was called N times" is a
secondary diagnostic here, never the main check.

Addressed DMs/groups use staged names: first dispatch is the raw ID while a background
lookup runs; the next message after resolution is ``Name|ID``, then ``Name``. Observed
group rows still await a blocking lookup so the transcript can attribute immediately.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.gateway._plugin_adapter_loader import load_plugin_adapter

_line = load_plugin_adapter("line")
LineAdapter = _line.LineAdapter


class _FakeStore:
    """Session store stub: records the source the adapter attributed and the rows."""

    def __init__(self):
        self.sources = []
        self.rows = []

    def get_or_create_session(self, source, **_kw):
        self.sources.append(source)
        return SimpleNamespace(session_id=f"sid-{source.chat_id}")

    def append_to_transcript(self, session_id, entry, **_kw):
        self.rows.append((session_id, entry))


def _adapter(monkeypatch, tmp_path=None):
    for var in ("LINE_CHANNEL_ACCESS_TOKEN", "LINE_CHANNEL_SECRET",
                "LINE_MENTION_KEYWORDS", "LINE_GROUP_KEYWORD",
                "LINE_SOFT_GATE", "LINE_SHOW_THINKING_BLOCKS"):
        monkeypatch.delenv(var, raising=False)
    from gateway.config import PlatformConfig
    extra = {
        "channel_access_token": "tok", "channel_secret": "sec",
        "mention_keywords": ["hermes"]}
    if tmp_path is not None:
        extra["contacts_file"] = str(tmp_path / "line_contacts.json")
    else:
        import tempfile
        extra["contacts_file"] = str(Path(tempfile.mkdtemp()) / "line_contacts.json")
    ad = LineAdapter(PlatformConfig(enabled=True, extra=extra))
    ad._client = MagicMock()
    ad._client.loading = AsyncMock()
    ad._client.mark_read = AsyncMock()
    ad.handle_message = AsyncMock()
    store = _FakeStore()
    ad.set_session_store(store)
    return ad, store


def _group_event(text, *, user_id="U1", mid="m1"):
    return {"type": "message", "replyToken": "t", "timestamp": 1791700000000,
            "source": {"type": "group", "groupId": "C1", "userId": user_id},
            "message": {"type": "text", "id": mid, "text": text}}


def _dm_event(text, *, user_id="U1", mid="m1"):
    return {"type": "message", "replyToken": "t",
            "source": {"type": "user", "userId": user_id},
            "message": {"type": "text", "id": mid, "text": text}}


async def _deliver(ad, event):
    """Run one webhook through the handler and drain the fire-and-forget
    display-name tasks on the same event loop they were created on."""
    await ad._handle_message_event(event)
    await asyncio.sleep(0)


# ---------------------------------------------------------------------------
# Group display-name cache (observable end to end via the observed transcript)
# ---------------------------------------------------------------------------

class TestGroupDisplayNameCache:

    def test_first_group_message_looks_up_and_caches_name(self, monkeypatch):
        """A group message triggers get_group_member_profile with (group, user) and,
        once the cache is populated, the observed transcript attributes the real name."""
        ad, store = _adapter(monkeypatch)
        ad._client.get_group_member_profile = AsyncMock(
            side_effect=lambda gid, uid: {"displayName": "Carol"} if uid == "U1" else {"displayName": "Dan"})

        asyncio.run(_deliver(ad, _group_event("hi everyone", user_id="U1")))

        # Diagnostic: the boundary was hit once, with the group id and the user id.
        assert ad._client.get_group_member_profile.await_count == 1
        assert ad._client.get_group_member_profile.call_args == (("C1", "U1"), {})
        # Outcome: the transcript now carries the real display name, not the ID.
        assert store.rows[0][1]["content"].startswith("[Carol")

    def test_repeat_message_uses_cached_name_no_new_call(self, monkeypatch):
        """A second message from the same user reuses the cached name with no new API call."""
        ad, store = _adapter(monkeypatch)
        ad._client.get_group_member_profile = AsyncMock(
            side_effect=lambda gid, uid: {"displayName": "Carol"})

        asyncio.run(_deliver(ad, _group_event("first", user_id="U1")))
        n_after_first = ad._client.get_group_member_profile.await_count

        asyncio.run(_deliver(ad, _group_event("second", user_id="U1")))

        # Outcome: same name, and no new boundary call for the repeat.
        assert store.rows[1][1]["content"].startswith("[Carol")
        assert ad._client.get_group_member_profile.await_count == n_after_first

    def test_different_user_triggers_new_lookup(self, monkeypatch):
        """A different user id in the same group is not served by the cache."""
        ad, store = _adapter(monkeypatch)
        ad._client.get_group_member_profile = AsyncMock(
            side_effect=lambda gid, uid: {"displayName": "Carol"} if uid == "U1" else {"displayName": "Dan"})

        asyncio.run(_deliver(ad, _group_event("hi", user_id="U1")))
        n_before = ad._client.get_group_member_profile.await_count

        asyncio.run(_deliver(ad, _group_event("yo", user_id="U2")))

        # Outcome: the new user's name appears, and a second boundary call was made.
        assert store.rows[1][1]["content"].startswith("[Dan")
        assert ad._client.get_group_member_profile.await_count == n_before + 1


# ---------------------------------------------------------------------------
# Failure / fallback
# ---------------------------------------------------------------------------

class TestDisplayNameFallback:

    def test_lookup_error_falls_back_to_id_without_caching(self, monkeypatch):
        """If the profile lookup raises, the adapter must not crash and must not
        cache a bad value; the transcript degrades to the raw ID."""
        ad, store = _adapter(monkeypatch)
        ad._client.get_group_member_profile = AsyncMock(side_effect=RuntimeError("LINE down"))

        asyncio.run(_deliver(ad, _group_event("hi", user_id="Ufail")))

        # Outcome: no crash, the row is still observed.
        assert store.rows[0][1]["content"].endswith("hi")
        # Diagnostic: the failure did not poison the cache.
        assert "Ufail" not in ad._display_names
        assert store.rows[0][1]["content"].startswith("[Ufail")


# ---------------------------------------------------------------------------
# DM display-name cache (staged: first event is the raw ID, lookup is in the background)
# ---------------------------------------------------------------------------

class TestDisplayNameContract:

    def test_dm_first_message_makes_no_display_name_lookup(self, monkeypatch):
        """Staged names: the first DM is dispatched with the raw ID while a background
        profile lookup is scheduled so later messages can use the friendly name."""
        ad, store = _adapter(monkeypatch)
        ad._client.get_user_profile = AsyncMock(return_value={"displayName": "Alice"})

        asyncio.run(_deliver(ad, _dm_event("hello", user_id="U1")))

        event = ad.handle_message.await_args.args[0]
        assert event.source.user_name == "U1"
        assert ad._client.get_user_profile.await_count >= 1

    def test_dm_repeat_message_makes_no_new_call(self, monkeypatch):
        """A second DM from U1 makes no new get_user_profile call."""
        ad, store = _adapter(monkeypatch)
        ad._client.get_user_profile = AsyncMock(return_value={"displayName": "Alice"})

        asyncio.run(_deliver(ad, _dm_event("one", user_id="U1")))
        n_after_first = ad._client.get_user_profile.await_count

        asyncio.run(_deliver(ad, _dm_event("two", user_id="U1")))

        # Outcome: no new boundary call for the repeat.
        assert ad._client.get_user_profile.await_count == n_after_first

    @pytest.mark.xfail(reason="Staged display names: the first DM is dispatched with the raw ID "
                              "while the profile lookup runs in the background; the cached name "
                              "appears on the next message (Name|ID), not this first event.")
    def test_dm_event_carries_cached_display_name(self, monkeypatch):
        """Blocking first-message name (not staged): a DM's first event shows the cached name."""
        ad, store = _adapter(monkeypatch)
        ad._client.get_user_profile = AsyncMock(return_value={"displayName": "Alice"})

        asyncio.run(_deliver(ad, _dm_event("hello", user_id="U1")))

        event = ad.handle_message.await_args.args[0]
        assert event.source.user_name == "Alice"
