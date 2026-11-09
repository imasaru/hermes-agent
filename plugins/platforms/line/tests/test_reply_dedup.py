"""Strict-TDD tests for the LINE reply-dedup guard (written before the fix).

Ported from the job-92 workspace to the LIVE plugin tree. Imports resolve against the
live adapter via the flat `adapter` module (run with the live line dir on PYTHONPATH):
  * component imports: `from reply_dedup import ...`
  * adapter imports:   `from adapter import LineAdapter, MessageEvent, SendResult`

Covers the four required behaviors:
  1. marker check        -- an already-delivered reply is not sent again.
  2. quote/bullet norm   -- dedupe matches despite ``> `` / ``・`` / `` / `` differences.
  3. observe path        -- observed / inbound-echo messages never trigger a send.
  4. regression          -- a burst of old-digest replays after a new digest yields
                            exactly one new reply and zero replays.
"""

import asyncio
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

# Load the live line modules by file path (mirrors tests/gateway/_plugin_adapter_loader.py)
# so this test runs without the line dir on PYTHONPATH. A bare top-level ``from reply_dedup``
# / ``from adapter`` import fails when collected from plugins/.../tests, where the line dir is
# not on sys.path. Register each under its import name before the imports below resolve it.
_LINE_DIR = Path(__file__).resolve().parents[1]
for _name, _fname in (("reply_dedup", "reply_dedup.py"), ("adapter", "adapter.py")):
    _spec = importlib.util.spec_from_file_location(_name, _LINE_DIR / _fname)
    _mod = importlib.util.module_from_spec(_spec)
    sys.modules[_name] = _mod
    _spec.loader.exec_module(_mod)

from reply_dedup import ReplyDeduplicator, normalize_reply_text, signature
from adapter import LineAdapter, MessageEvent, SendResult


class MarkerAndRegressionTests(unittest.TestCase):
    """Tests 1 (marker) and 4 (regression) against the component."""

    def test_marker_blocks_repeated_send_of_same_reply(self):
        """A reply delivered once is not delivered again (idempotent re-send guard)."""
        dedup = ReplyDeduplicator()
        chat = "group:cda"
        reply = "今日は「分割」と「モデルがコンピュータ化」が来た。\n\n■ Qwenputer"

        # First delivery is allowed and marks it delivered.
        self.assertTrue(dedup.should_send(chat, reply))
        self.assertFalse(dedup.mark_delivered(chat, reply))

        # A second, identical send is blocked by the delivered marker.
        self.assertFalse(dedup.should_send(chat, reply))
        self.assertTrue(dedup.mark_delivered(chat, reply))  # already delivered

    def test_distinct_replies_are_not_blocked(self):
        dedup = ReplyDeduplicator()
        self.assertTrue(dedup.should_send("c1", "first digest reply"))
        self.assertTrue(dedup.should_send("c1", "a completely different digest"))

    def test_regression_replays_blocked_new_reply_allowed(self):
        """After a new digest arrives, the model replays OLD digest replies plus one new
        reply. Exactly one new reply is sent; every replay is blocked."""
        dedup = ReplyDeduplicator()
        chat = "group:cda"

        # Assistant replies already in the session (old digests the model can replay).
        existing = [
            "今日はEvanの環境に直接刺さる3つ。■ 一番近い＝Liquid AI「LFM3」",
            "今日は「分割」と「モデルがコンピュータ化」が来た。■ Qwenputer",
            "今日は「制御不能」が一段上がった日。■ マウスの脳手術",
            "今日は「攻撃の速さ」が来てる。■ GLM 5.3",
            "Uncle RogerがTTSのビデオに出演",
            "今日は「データ汚染」が刺さる。",
        ]
        existing_sigs = [signature(m) for m in existing]

        # The burst: 5 replays of old digests (two only reformatted with "> " / "・")
        # + 1 genuine new reply. The reformatted ones must still be caught.
        replays = [
            existing[0],                                              # exact replay
            "> " + existing[1],                                       # quote-prefixed replay
            "・" + existing[2],                                       # bullet-prefixed replay
            existing[3],                                              # exact replay
            existing[4],                                              # exact replay
            existing[5],                                              # exact replay
            "【11/5ダイジェスト】OpenAIが実際のハードウェアを設計",  # NEW digest reply
        ]

        sent = 0
        for reply in replays:
            if dedup.should_send(chat, reply, existing_assistant_signatures=existing_sigs):
                dedup.mark_delivered(chat, reply)
                sent += 1

        self.assertEqual(sent, 1, "exactly one genuine new reply should be sent")
        self.assertTrue(dedup.is_delivered(chat, "【11/5ダイジェスト】OpenAIが実際のハードウェアを設計"))


class NormalizationTests(unittest.TestCase):
    """Test 2: quote/bullet/separator normalization makes reformatted replays match."""

    def test_quote_bullet_separator_differences_normalize_equal(self):
        base = "今日は「分割」と「モデルがコンピュータ化」が来た。"
        variants = [
            base,                                   # bare
            "> " + base,                            # quote-prefixed
            "・" + base,                            # bullet
            "- " + base,                            # dash bullet
            "* " + base,                            # star bullet
        ]
        norms = {normalize_reply_text(v) for v in variants}
        self.assertEqual(len(norms), 1, "all formatting variants must normalize to one signature")
        self.assertEqual(signature(base), signature("> " + base))
        self.assertEqual(signature(base), signature("・" + base))

    def test_slash_separator_collapses(self):
        self.assertEqual(normalize_reply_text("A / B / C"), normalize_reply_text("A  B  C"))
        self.assertEqual(normalize_reply_text("A／B"), normalize_reply_text("A / B"))

    def test_code_fences_and_whitespace_ignored(self):
        a = "```\nhello world\n```"
        b = "  hello   world  "
        self.assertEqual(normalize_reply_text(a), normalize_reply_text(b))

    def test_empty_and_none_safe(self):
        self.assertEqual(normalize_reply_text(""), "")
        self.assertEqual(normalize_reply_text(None), "")


class ObservePathTests(unittest.TestCase):
    """Test 3: observed / inbound-echo messages never trigger a send."""

    def _make_adapter(self):
        """Build a LineAdapter without real credentials or a live client."""
        from adapter import LineAdapter
        config = types.SimpleNamespace(
            extra={"group_sessions_per_user": False, "thread_sessions_per_user": False},
        )
        with mock.patch.object(
            __import__("adapter", fromlist=["_credentials"]),
            "_credentials", return_value=("fake_token", "fake_secret"),
        ), mock.patch(
            "adapter._get_scoped_secret", return_value="",
        ):
            adapter = LineAdapter(config)
        return adapter

    def _wire(self, adapter):
        """Mock the LLM dispatch hook; returns the handle so tests assert on it."""
        handle = mock.AsyncMock(side_effect=lambda *a, **k: None)
        adapter.handle_message = handle
        return handle

    def test_self_echo_never_dispatches(self):
        """A message whose userId is the bot's own id (inbound echo) must not dispatch."""
        bot_id = "U-bot-user-id"
        adapter = self._make_adapter()
        adapter.allow_all = True
        adapter._bot_user_id = bot_id
        handle = self._wire(adapter)
        event = {
            "type": "message",
            "webhookEventId": "w1",
            "source": {"type": "group", "platform": "line", "groupId": "Cgrp", "userId": bot_id},
            "message": {"type": "text", "id": "m1", "text": "this is the bot echoing itself"},
        }
        asyncio.run(adapter._dispatch_event(event))
        handle.assert_not_called()

    def test_non_addressed_group_is_observed_not_sent(self):
        """A non-addressed group message is observed (transcript) and never dispatched to the LLM."""
        adapter = self._make_adapter()
        adapter.allow_all = True
        adapter._bot_user_id = "U-bot"
        handle = self._wire(adapter)
        observe = mock.AsyncMock(side_effect=lambda *a, **k: None)
        adapter._observe_group_message = observe
        event = {
            "type": "message",
            "webhookEventId": "w2",
            "source": {"type": "group", "platform": "line", "groupId": "Cgrp", "userId": "U-user"},
            "message": {"type": "text", "id": "m2", "text": "just chatter, not mentioning the bot"},
        }
        asyncio.run(adapter._dispatch_event(event))
        # Observed, not dispatched: no LLM turn, therefore no send.
        handle.assert_not_called()
        observe.assert_called_once()


class AdapterSendRegressionTests(unittest.IsolatedAsyncioTestCase):
    """End-to-end: adapter.send() itself must block replayed replies.

    This is the true strict-TDD regression gate: it fails when send() is wired to
    dispatch unconditionally, and passes once send() consults the deduplicator.
    """

    def _make_adapter(self):
        config = {"line": {"app_id": 12345, "bot_id": "U-bot"}}
        adapter = LineAdapter(config)
        adapter._client = mock.MagicMock()   # connected so send() proceeds past the guard
        adapter._bot_user_id = "U-bot"
        adapter._group_chat_id = "Cgrp"
        return adapter

    def _wire(self, adapter, transcript_texts):
        store = mock.MagicMock()

        async def _load_transcript(session_id):
            return [{"role": "assistant", "text": t} for t in transcript_texts]

        store.load_transcript = _load_transcript
        adapter._session_store = store
        adapter._reply_dedup = ReplyDeduplicator()
        sends = mock.AsyncMock()
        sends.return_value = SendResult(success=True)
        adapter._send_text_chunks = sends
        return sends

    async def test_send_blocks_replay_of_old_digest(self):
        adapter = self._make_adapter()
        sends = self._wire(adapter, [
            "今日はEvanの環境に直接刺さる3つ。■ 一番近い＝Liquid AI「LFM3」",
        ])
        # Replay of the OLD digest reply, only reformatted with a "> " quote prefix.
        replay = "> 今日はEvanの環境に直接刺さる3つ。■ 一番近い＝Liquid AI「LFM3」"
        res = await adapter.send("Cgrp", replay)
        sends.assert_not_called()
        assert res.success is False

    async def test_send_allows_genuinely_new_reply(self):
        adapter = self._make_adapter()
        sends = self._wire(adapter, [
            "今日はEvanの環境に直接刺さる3つ。■ 一番近い＝Liquid AI「LFM3」",
        ])
        new_reply = "【11/5ダイジェスト】OpenAIが実際のハードウェアを設計"
        res = await adapter.send("Cgrp", new_reply)
        sends.assert_called_once()
        assert res.success is True

if __name__ == "__main__":
    unittest.main()
