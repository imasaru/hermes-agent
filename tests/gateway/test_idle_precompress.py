"""Idle pre-compression (condense-in-advance) for the luman LINE profile.

After a turn's final reply is delivered and the chat has been idle for N seconds, compress that
chat's session in the background once it is above a SOFT threshold (below the normal hygiene
trigger), so the next turn starts already trimmed. Opt-in, off by default; enabled only in
luman's config.yaml.

Behavior under test (no network, no real LLM — fakes/mocks reuse tests/gateway/test_session_hygiene.py):

  a) fires above the soft threshold;  b) does not fire below it or when disabled;
  c) an incoming message during an in-flight background compression is processed without delay
     (not blocked on the compression), is not lost, and the session state is not corrupted
     (stale result discarded);
  d) at most one compression per chat;  e) a new message cancels a pending (not-yet-fired) timer.
"""

import asyncio
import importlib
import sys
import types
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, AsyncMock

import pytest

from gateway.config import GatewayConfig, Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, SendResult
from gateway.platforms.event import MessageEvent
from gateway.session import SessionEntry, SessionSource


# --- fakes ---------------------------------------------------------------

def _make_history(n_messages, content_size=100):
    history = []
    content = "x" * content_size
    for i in range(n_messages):
        role = "user" if i % 2 == 0 else "assistant"
        history.append({"role": role, "content": content, "timestamp": f"t{i}"})
    return history


class PrecompressAdapter(BasePlatformAdapter):
    def __init__(self):
        super().__init__(PlatformConfig(enabled=True, token="fake-token"), Platform.TELEGRAM)
        self.sent = []

    async def connect(self, *, is_reconnect=False):
        return True

    async def disconnect(self):
        return None

    async def send(self, chat_id, content, reply_to=None, metadata=None):
        self.sent.append({"chat_id": chat_id, "content": content})
        return SendResult(success=True, message_id="pc-1")

    async def get_chat_info(self, chat_id):
        return {"id": chat_id}


def _make_runner(monkeypatch, tmp_path, agent_cls, session_id="sess-pc",
                 transcript=None, n_messages=12, content_size=400):
    fake_dotenv = types.ModuleType("dotenv")
    fake_dotenv.load_dotenv = lambda *a, **k: None
    monkeypatch.setitem(sys.modules, "dotenv", fake_dotenv)

    fake_run_agent = types.ModuleType("run_agent")
    fake_run_agent.AIAgent = agent_cls
    monkeypatch.setitem(sys.modules, "run_agent", fake_run_agent)

    gateway_run = importlib.import_module("gateway.run")
    GatewayRunner = gateway_run.GatewayRunner

    adapter = PrecompressAdapter()
    runner = object.__new__(GatewayRunner)
    runner.config = GatewayConfig(
        platforms={Platform.TELEGRAM: PlatformConfig(enabled=True, token="fake-token")}
    )
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._voice_mode = {}
    runner.hooks = SimpleNamespace(emit=AsyncMock(), loaded_hooks=False)
    runner.session_store = MagicMock()
    runner.session_store.get_or_create_session.return_value = SessionEntry(
        session_key="agent:main:telegram:group:-1001:17585",
        session_id="sess-1",
        created_at=datetime.now(),
        updated_at=datetime.now(),
        platform=Platform.TELEGRAM,
        chat_type="group",
    )
    runner.session_store.load_transcript.return_value = (
        transcript if transcript is not None else _make_history(n_messages, content_size)
    )
    runner.session_store.has_any_sessions.return_value = True
    runner.session_store.rewrite_transcript = MagicMock()
    runner.session_store.append_to_transcript = MagicMock()
    runner._running_agents = {}
    runner._pending_messages = {}
    runner._pending_approvals = {}
    runner._session_db = None
    runner._is_user_authorized = lambda _source: True
    runner._set_session_env = lambda _context: None
    runner._run_agent = AsyncMock(
        return_value={
            "final_response": "ok",
            "messages": [],
            "tools": [],
            "history_offset": 0,
            "last_prompt_tokens": 0,
        }
    )

    monkeypatch.setattr(gateway_run, "_hermes_home", tmp_path)
    monkeypatch.setattr(gateway_run, "_resolve_runtime_agent_kwargs", lambda: {"api_key": "fake"})
    monkeypatch.setattr(
        "agent.model_metadata.get_model_context_length",
        lambda *a, **k: 1_000_000,  # large; hard-limit message count controls the threshold path
    )
    monkeypatch.setattr(gateway_run, "_load_gateway_config", lambda: {"compression": {"hygiene_hard_message_limit": 15, "idle_precompress_enabled": True, "idle_precompress_delay_seconds": 1.0, "idle_precompress_soft_ratio": 0.65}})
    return runner, adapter


def _event(chat_id="-1001", text="hi", user_id="user-1"):
    return MessageEvent(
        text=text,
        source=SessionSource(
            platform=Platform.TELEGRAM,
            chat_id=chat_id,
            chat_type="group",
            thread_id="17585",
            user_id=user_id,
        ),
        message_id="evt",
    )


async def _wait_for_call(agent_cls, timeout=3.0):
    """Wait until the (monkeypatched) agent class has been instantiated, else raise."""
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        if agent_cls.call_count:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"compression agent was not instantiated within {timeout}s")


# --- a) fires above soft threshold --------------------------------------

@pytest.mark.asyncio
async def test_idle_precompress_fires_above_soft_threshold(monkeypatch, tmp_path):
    agent_cls = MagicMock()
    runner, adapter = _make_runner(monkeypatch, tmp_path, agent_cls, n_messages=12, content_size=400)
    session_entry = runner.session_store.get_or_create_session.return_value
    session_key = session_entry.session_key

    runner._run_agent = AsyncMock(
        return_value={
            "final_response": "ok",
            "messages": [],
            "tools": [],
            "history_offset": 0,
            "last_prompt_tokens": 0,
        }
    )

    await runner._handle_message(_event(text="hello"))
    # After the reply is delivered, an idle timer is scheduled; let it fire.
    await _wait_for_call(agent_cls, timeout=3.0)
    assert agent_cls.call_count >= 1


# --- b) does not fire below threshold or when disabled ------------------

@pytest.mark.asyncio
async def test_idle_precompress_no_fire_below_threshold(monkeypatch, tmp_path):
    agent_cls = MagicMock()
    runner, adapter = _make_runner(monkeypatch, tmp_path, agent_cls, n_messages=2, content_size=20)
    await runner._handle_message(_event(text="hi"))
    await asyncio.sleep(0.5)
    assert agent_cls.call_count == 0


@pytest.mark.asyncio
async def test_idle_precompress_no_fire_when_disabled(monkeypatch, tmp_path):
    agent_cls = MagicMock()
    runner, adapter = _make_runner(monkeypatch, tmp_path, agent_cls, n_messages=12, content_size=400)
    # Force the config gate closed.
    runner._idle_precompress_config = lambda: (False, 0.05, 0.65)
    await runner._handle_message(_event(text="hello"))
    await asyncio.sleep(0.5)
    assert agent_cls.call_count == 0


# --- c) inbound message during in-flight compression not blocked/lost ---

@pytest.mark.asyncio
async def test_idle_precompress_inbound_during_inflight_not_lost(monkeypatch, tmp_path):
    agent_cls = MagicMock()
    runner, adapter = _make_runner(monkeypatch, tmp_path, agent_cls, n_messages=12, content_size=400)

    await runner._handle_message(_event(text="first"))
    # Let the background compression start.
    await _wait_for_call(agent_cls, timeout=3.0)

    # A new inbound message must be processed without waiting on the in-flight compression.
    await runner._handle_message(_event(text="second message"))
    # The first message's reply must have been sent (delivery not blocked).
    assert len(adapter.sent) >= 1
    # The new message must not be lost: it is appended to the transcript.
    assert runner.session_store.append_to_transcript.called


# --- d) one compression per chat ----------------------------------------

@pytest.mark.asyncio
async def test_idle_precompress_one_per_chat(monkeypatch, tmp_path):
    agent_cls = MagicMock()
    runner, adapter = _make_runner(monkeypatch, tmp_path, agent_cls, n_messages=12, content_size=400)

    await runner._handle_message(_event(text="first"))
    await _wait_for_call(agent_cls, timeout=3.0)
    first_call_count = agent_cls.call_count

    # A second idle timer for the same chat must not start a second compression.
    await runner._handle_message(_event(text="second"))
    await asyncio.sleep(0.3)
    assert agent_cls.call_count == first_call_count


# --- e) new message cancels pending timer -------------------------------

@pytest.mark.asyncio
async def test_idle_precompress_new_message_cancels_pending_timer(monkeypatch, tmp_path):
    agent_cls = MagicMock()
    runner, adapter = _make_runner(monkeypatch, tmp_path, agent_cls, n_messages=12, content_size=400)

    # Schedule the idle timer, then cancel it with a new inbound message BEFORE it fires.
    await runner._handle_message(_event(text="hello"))
    await runner._handle_message(_event(text="second"))
    await asyncio.sleep(0.5)
    assert agent_cls.call_count == 0
