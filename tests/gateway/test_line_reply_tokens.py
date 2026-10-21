"""Per-message LINE reply tokens (HERMES_LINE_TOKEN_PER_MESSAGE) and per-send INFO log lines."""
from __future__ import annotations

import asyncio
import logging
import time
from unittest.mock import AsyncMock, patch

import pytest

from tests.gateway.test_line_restored_features import (  # noqa: F401  (shared fixtures/helpers)
    _adapter, _fb_adapter, _dm_event, _group_event, _line,
)

LineAdapter = _line.LineAdapter
_CTX = _line._CURRENT_LINE_MESSAGE_ID


def _ad(monkeypatch, tmp_path, *, per_message=True, **extra):
    monkeypatch.setenv("HERMES_LINE_TOKEN_PER_MESSAGE", "1" if per_message else "0")
    ad = _adapter(monkeypatch, tmp_path, **extra)
    assert ad._token_per_message is per_message
    ad._client.reply = AsyncMock(return_value="sent-r")
    ad._client.push = AsyncMock(return_value="sent-p")
    return ad


def _inbound(ad, chat, mid, token):
    ev = _group_event("hermes hi", group_id=chat, mid=mid)
    ev["replyToken"] = token
    asyncio.run(ad._handle_message_event(ev))


def _reply_tokens_used(ad):
    return [c.args[0] for c in ad._client.reply.await_args_list]


class TestPerMessageTokens:

    def test_default_on(self, monkeypatch, tmp_path):
        monkeypatch.delenv("HERMES_LINE_TOKEN_PER_MESSAGE", raising=False)
        assert _adapter(monkeypatch, tmp_path)._token_per_message is True

    def test_two_messages_each_reply_with_own_token(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        _inbound(ad, "C1", "mB", "tokB")
        assert asyncio.run(ad.send("C1", "answer A", reply_to="mA")).success
        assert asyncio.run(ad.send("C1", "answer B", reply_to="mB")).success
        assert _reply_tokens_used(ad) == ["tokA", "tokB"]
        ad._client.push.assert_not_awaited()

    def test_answer_order_reversed_still_matches(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        _inbound(ad, "C1", "mB", "tokB")
        asyncio.run(ad.send("C1", "answer B", reply_to="mB"))
        asyncio.run(ad.send("C1", "answer A", reply_to="mA"))
        assert _reply_tokens_used(ad) == ["tokB", "tokA"]

    def test_contextvar_identifies_turn_when_no_reply_to(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        _inbound(ad, "C1", "mB", "tokB")

        async def _turn():
            _CTX.set("mA")
            await ad.send("C1", "answer A")
        asyncio.run(_turn())
        assert _reply_tokens_used(ad) == ["tokA"]

    def test_handle_message_sees_inbound_message_id(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        seen = []
        ad.handle_message = AsyncMock(side_effect=lambda ev: seen.append(_CTX.get()))
        _inbound(ad, "C1", "mA", "tokA")
        assert seen == ["mA"] and _CTX.get() is None

    def test_unknown_message_falls_back_to_newest_valid(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        _inbound(ad, "C1", "mB", "tokB")
        asyncio.run(ad.send("C1", "system notice"))
        assert _reply_tokens_used(ad) == ["tokB"]

    def test_expired_token_falls_back_to_push(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        ad._reply_tokens["C1"] = [("mA", "tokA", time.time() - 1)]
        assert asyncio.run(ad.send("C1", "late", reply_to="mA")).success
        ad._client.reply.assert_not_awaited()
        ad._client.push.assert_awaited_once()
        assert "C1" not in ad._reply_tokens

    def test_own_token_expired_uses_newest_valid(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        now = time.time()
        ad._reply_tokens["C1"] = [("mA", "tokA", now - 1), ("mB", "tokB", now + 30)]
        asyncio.run(ad.send("C1", "late A", reply_to="mA"))
        assert _reply_tokens_used(ad) == ["tokB"]

    def test_token_single_use(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        asyncio.run(ad.send("C1", "one", reply_to="mA"))
        asyncio.run(ad.send("C1", "two", reply_to="mA"))
        assert _reply_tokens_used(ad) == ["tokA"]
        ad._client.push.assert_awaited_once()

    def test_fifo_is_bounded(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        for i in range(_line.LINE_REPLY_TOKEN_FIFO_MAX + 5):
            ad._store_reply_token("C1", f"m{i}", f"t{i}")
        assert len(ad._reply_tokens["C1"]) == _line.LINE_REPLY_TOKEN_FIFO_MAX

    def test_legacy_tuple_value_still_consumable(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        ad._reply_tokens["C1"] = ("rtok", time.time() + 30)
        asyncio.run(ad.send("C1", "hi", reply_to="whatever"))
        assert _reply_tokens_used(ad) == ["rtok"]


class TestFlagOffParity:

    def test_newer_inbound_overwrites_token(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path, per_message=False)
        _inbound(ad, "C1", "mA", "tokA")
        _inbound(ad, "C1", "mB", "tokB")
        assert ad._reply_tokens["C1"][0] == "tokB"
        asyncio.run(ad.send("C1", "answer A", reply_to="mA"))
        asyncio.run(ad.send("C1", "answer B", reply_to="mB"))
        assert _reply_tokens_used(ad) == ["tokB"]
        ad._client.push.assert_awaited_once()

    def test_expired_token_pushes(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path, per_message=False)
        ad._reply_tokens["C1"] = ("tokA", time.time() - 1)
        asyncio.run(ad.send("C1", "late"))
        ad._client.reply.assert_not_awaited()
        ad._client.push.assert_awaited_once()

    @pytest.mark.parametrize("per_message", [True, False])
    def test_single_message_same_behaviour(self, monkeypatch, tmp_path, per_message):
        ad = _ad(monkeypatch, tmp_path, per_message=per_message)
        _inbound(ad, "C1", "mA", "tokA")
        r = asyncio.run(ad.send("C1", "answer", reply_to="mA"))
        assert r.success and _reply_tokens_used(ad) == ["tokA"]
        assert "C1" not in ad._reply_tokens


def _run_slow_button(ad, chat, turn_mid):
    ad.slow_response_threshold = 0.01

    async def _base_typing(self, chat_id, *a, **k):
        await asyncio.sleep(0.1)

    async def _turn():
        _CTX.set(turn_mid)
        with patch.object(LineAdapter.__mro__[1], "_keep_typing", _base_typing):
            await ad._keep_typing(chat)
    asyncio.run(_turn())


class TestSlowButtonToken:

    def test_button_uses_turns_own_token(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        _inbound(ad, "C1", "mB", "tokB")
        _run_slow_button(ad, "C1", "mA")
        assert _reply_tokens_used(ad) == ["tokA"]
        assert ad._client.reply.await_args.args[1][0]["type"] == "template"
        assert [e[0] for e in ad._reply_tokens["C1"]] == ["mB"]

    def test_button_not_sent_with_another_messages_token(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        _inbound(ad, "C1", "mB", "tokB")
        asyncio.run(ad.send("C1", "answer A", reply_to="mA"))
        ad._client.reply.reset_mock()
        _run_slow_button(ad, "C1", "mA")
        ad._client.reply.assert_not_awaited()
        assert "C1" not in ad._pending_buttons
        assert [e[0] for e in ad._reply_tokens["C1"]] == ["mB"]

    def test_flag_off_button_uses_chat_token(self, monkeypatch, tmp_path):
        ad = _ad(monkeypatch, tmp_path, per_message=False)
        _inbound(ad, "C1", "mA", "tokA")
        _inbound(ad, "C1", "mB", "tokB")
        _run_slow_button(ad, "C1", "mA")
        assert _reply_tokens_used(ad) == ["tokB"]


class TestSendLogLines:

    def _lines(self, caplog):
        return [r.getMessage() for r in caplog.records if r.getMessage().startswith("LINE send via=")]

    def test_reply_line(self, monkeypatch, tmp_path, caplog):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "Cda21e34dab4864a953048bbf8c687a90", "mA", "tokA")
        with caplog.at_level(logging.INFO):
            asyncio.run(ad.send("Cda21e34dab4864a953048bbf8c687a90", "hi", reply_to="mA"))
        assert self._lines(caplog) == ["LINE send via=reply chat=C…687a90 n=1 kind=text reason=turn"]
        assert "Cda21e34dab4864a953048bbf8c687a90" not in "\n".join(self._lines(caplog))

    def test_push_no_token_and_overflow(self, monkeypatch, tmp_path, caplog):
        ad = _ad(monkeypatch, tmp_path)
        msgs = [_line._text_message(f"m{i}") for i in range(7)]
        with caplog.at_level(logging.INFO):
            asyncio.run(ad._send_messages("C1", msgs))
        assert self._lines(caplog) == [
            "LINE send via=push chat=C1 n=5 kind=text reason=no_token",
            "LINE send via=push chat=C1 n=2 kind=text reason=overflow",
        ]

    def test_reply_then_overflow_push(self, monkeypatch, tmp_path, caplog):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        msgs = [_line._text_message(f"m{i}") for i in range(6)]
        with caplog.at_level(logging.INFO):
            asyncio.run(ad._send_messages("C1", msgs, message_id="mA"))
        assert self._lines(caplog) == [
            "LINE send via=reply chat=C1 n=5 kind=text reason=turn",
            "LINE send via=push chat=C1 n=1 kind=text reason=overflow",
        ]

    def test_reply_rejected_line(self, monkeypatch, tmp_path, caplog):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        ad._client.reply = AsyncMock(side_effect=RuntimeError("Invalid reply token"))
        with caplog.at_level(logging.INFO):
            asyncio.run(ad.send("C1", "hi", reply_to="mA"))
        assert self._lines(caplog) == ["LINE send via=push chat=C1 n=1 kind=text reason=reply_rejected"]

    def test_beeper_line(self, monkeypatch, tmp_path, caplog):
        monkeypatch.setenv("HERMES_LINE_TOKEN_PER_MESSAGE", "1")
        ad = _fb_adapter(monkeypatch, tmp_path)
        ad._beeper_post = AsyncMock(return_value=(200, '{"pendingMessageID":"p1"}'))
        with caplog.at_level(logging.INFO):
            assert asyncio.run(ad.send("Cgroup", "hello")).success
        assert self._lines(caplog) == ["LINE send via=beeper chat=Cgroup n=1 kind=text reason=push_quota"]

    def test_slow_button_line(self, monkeypatch, tmp_path, caplog):
        ad = _ad(monkeypatch, tmp_path)
        _inbound(ad, "C1", "mA", "tokA")
        with caplog.at_level(logging.INFO):
            _run_slow_button(ad, "C1", "mA")
        assert self._lines(caplog) == ["LINE send via=reply chat=C1 n=1 kind=template reason=slow"]

    def test_postback_lines(self, monkeypatch, tmp_path, caplog):
        ad = _ad(monkeypatch, tmp_path)
        rid = ad._cache.register_pending("C1")
        ad._cache.set_ready(rid, "the answer")
        ev = {"type": "postback", "replyToken": "tokP", "source": {"type": "group", "groupId": "C1", "userId": "U1"},
              "postback": {"data": '{"action":"show_response","request_id":"%s"}' % rid}}
        with caplog.at_level(logging.INFO):
            asyncio.run(ad._handle_postback_event(ev))
        assert _reply_tokens_used(ad) == ["tokP"]
        assert self._lines(caplog) == ["LINE send via=reply chat=C1 n=1 kind=text reason=postback_ready"]

    def test_postback_push_fallback_line(self, monkeypatch, tmp_path, caplog):
        ad = _ad(monkeypatch, tmp_path)
        rid = ad._cache.register_pending("C1")
        ad._cache.set_ready(rid, "the answer")
        ad._client.reply = AsyncMock(side_effect=RuntimeError("expired"))
        ev = {"type": "postback", "replyToken": "tokP", "source": {"type": "group", "groupId": "C1", "userId": "U1"},
              "postback": {"data": '{"action":"show_response","request_id":"%s"}' % rid}}
        with caplog.at_level(logging.INFO):
            asyncio.run(ad._handle_postback_event(ev))
        assert self._lines(caplog) == ["LINE send via=push chat=C1 n=1 kind=text reason=postback_reply_failed"]

    def test_standalone_proactive_line(self, monkeypatch, tmp_path, caplog):
        monkeypatch.setattr(_line, "_credentials", lambda pconfig: ("tok", "sec"))
        monkeypatch.setattr(_line._LineClient, "push", AsyncMock(return_value="p9"))
        with caplog.at_level(logging.INFO):
            res = asyncio.run(_line._standalone_send(None, "Ue44ddc8332f61a1b675b975bd6a0738a", "digest"))
        assert res["success"]
        assert self._lines(caplog) == ["LINE send via=push chat=U…a0738a n=1 kind=text reason=proactive"]
