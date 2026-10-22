"""Beeper-fallback attribution header/footer (config-driven; normal LINE path untouched)."""
import asyncio
from unittest.mock import AsyncMock

from tests.gateway.test_line_restored_features import _adapter, _fb_adapter

HDR = "【{agent_name}】"
FTR = "― {agent_name} 🦞（{owner}のアカウント経由）"
CFG = dict(fallback_beeper_agent_name="Luman", fallback_beeper_owner="Evan",
           fallback_beeper_header=HDR, fallback_beeper_footer=FTR)


def _sent(ad, text):
    ad._beeper_post = AsyncMock(return_value=(200, "{\"pendingMessageID\":\"p1\"}"))
    assert asyncio.run(ad.send("Cgroup", text)).success
    return ad._beeper_post.await_args.args[2]["text"]


def test_configured_header_footer_applied(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path, **CFG)
    assert _sent(ad, "hello") == "【Luman】\nhello\n\n― Luman 🦞（Evanのアカウント経由）"


def test_no_double_header(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path, **CFG)
    out = _sent(ad, "【Luman】\nhello")
    assert out.count("【Luman】") == 1 and out.endswith("（Evanのアカウント経由）")


def test_empty_disables_each_part(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path, **{**CFG, "fallback_beeper_header": ""})
    assert _sent(ad, "hello") == "hello\n\n― Luman 🦞（Evanのアカウント経由）"
    ad = _fb_adapter(monkeypatch, tmp_path, **{**CFG, "fallback_beeper_footer": ""})
    assert _sent(ad, "hello") == "【Luman】\nhello"


def test_neutral_defaults_unchanged(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path)
    assert _sent(ad, "hello") == "hello"


def test_chunked_message_header_first_footer_last(monkeypatch, tmp_path):
    ad = _fb_adapter(monkeypatch, tmp_path, **CFG)
    out = _sent(ad, ("x" * 100 + "\n\n") * 60)  # > 4500 chars -> multiple LINE chunks
    assert out.startswith("【Luman】\n") and out.count("【Luman】") == 1
    assert out.endswith("（Evanのアカウント経由）") and out.count("― Luman") == 1


def test_normal_line_path_untouched(monkeypatch, tmp_path):
    ad = _adapter(monkeypatch, tmp_path, **CFG)
    asyncio.run(ad.send("Cgroup", "hello"))
    msgs = ad._client.push.await_args.args[1]
    texts = " ".join(m.get("text", "") for m in msgs)
    assert "【Luman】" not in texts and "アカウント経由" not in texts and "hello" in texts
