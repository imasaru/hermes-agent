"""Reply dedup for the LINE platform adapter.

Prevents the LINE adapter from *replaying* assistant replies that duplicate messages
already in the session. This guards the concrete failure observed on the ``luman``
profile: after a context compression re-anchors the turn (its summary call hung, then
re-anchored ``current_turn_user_idx``), the model regenerated OLD digest replies in a
burst in the same second -- five replays of prior digests (Liquid AI "LFM3", Qwenputer,
mouse-surgery, GLM 5.3, data-contamination 11/03) plus a stale Uncle Roger reply -- before
the one genuine reply for the new digest.

Three, layered guards, all keyed per chat (for LINE one chat == one session):

  1. Delivered marker  -- a signature already sent this session is not sent again
                          (idempotent re-send guard).
  2. Replay detection  -- a reply whose normalized text matches an assistant message
                          already in the session transcript is a replay; block it.
  3. Observe guard      -- messages flagged ``observed`` (inbound echo / non-addressed
                          group chatter) never count as a reply to send.

Normalization makes guards 1 and 2 tolerant of cosmetic differences so a replay that
drops a ``> `` quote prefix, swaps a ``・`` for a ``-``/`` / `` or re-wraps still matches
the original. This module is intentionally free of any gateway/adapter coupling so the
guards can be unit-tested in isolation.
"""

from __future__ import annotations

import hashlib
import re
from collections import OrderedDict
from typing import Iterable, Optional

# Leading bullet glyphs (and a few arrow/loop markers LINE digests use) -> canonical "- ".
# Hyphen is escaped so it is a literal bullet, not a range operator between \uXXXX escapes.
_BULLET_LEAD = re.compile(
    r"^\s*"
    r"[\u30fb\u2022\u00b7\u25e6\u25cf\u25aa\u25ab\u25b7\u25b8\u25bc\u25ba"
    r"\u2013\u2014\u2015\u00ad\u00bb\u2190\u2191\u2192\u2193\u2194"
    r"\-\*"
    r"\s*[:=]?\s*"
    r"|\s*[-*\u2022\u00b7\u2013\u2014\u00bb\u2192]\s+"
)
# ``> `` / ``>> `` quote markers (a replay may quote an old digest).
_QUOTE_LEAD = re.compile(r"^\s*>+\s*")
# `` / `` and full-width ``／`` separators -> a single space so "A / B" ~ "A  B".
_SLASH = re.compile(r"\s*[\/\uFF0F]\s*")
# Markdown code fences.
_FENCE = re.compile(r"```[^\n`]*")
_WS = re.compile(r"\s+")


def normalize_reply_text(content: str) -> str:
    """Normalize a reply for equality comparison.

    Strips markdown fences, leading ``> `` quote markers and leading bullet glyphs,
    collapses `` / ``/``／`` separators and all whitespace, and lower-cases. Two replies
    that differ only in these cosmetic details normalize to the same string, which is what
    lets the dedup match a reformatted replay to the original digest.
    """
    if not content:
        return ""
    text = _FENCE.sub("", content)
    lines = [ _QUOTE_LEAD.sub("", _BULLET_LEAD.sub("", ln)) for ln in text.splitlines() ]
    joined = _SLASH.sub(" ", "\n".join(lines))
    joined = _WS.sub(" ", joined).strip()
    return joined.lower()


def signature(content: str) -> str:
    """Stable identity for a reply: the SHA-1 of its normalized form."""
    norm = normalize_reply_text(content)
    return hashlib.sha1(norm.encode("utf-8", "ignore")).hexdigest()


class ReplyDeduplicator:
    """Per-chat guard combining the delivered-marker and replay-detection checks.

    ``existing_assistant_signatures`` is supplied by the caller (the gateway/adapter loads
    the session transcript) and represents assistant messages already in the session; a new
    reply matching one is a replay. ``_delivered`` is the sliding marker set of signatures
    this session has actually sent.
    """

    def __init__(self, max_delivered: int = 256) -> None:
        self._max_delivered = max_delivered
        # chat_id -> OrderedDict[signature -> True], recency-ordered for trimming.
        self._delivered: dict[str, "OrderedDict[str, bool]"] = {}

    # -- delivered marker (guard 1) ---------------------------------------------------
    def mark_delivered(self, chat_id: str, content: str) -> bool:
        """Record that ``content`` was delivered to ``chat_id``.

        Returns ``True`` if the signature was *already* delivered (i.e. this is a
        duplicate/re-send that should have been blocked upstream).
        """
        bag = self._delivered.setdefault(chat_id, OrderedDict())
        sig = signature(content)
        if sig in bag:
            return True
        bag[sig] = True
        while len(bag) > self._max_delivered:
            bag.popitem(last=False)
        return False

    def is_delivered(self, chat_id: str, content: str) -> bool:
        return signature(content) in self._delivered.get(chat_id, {})

    # -- replay detection (guard 2) ----------------------------------------------------
    @staticmethod
    def is_replay(content: str, existing_assistant_signatures: Iterable[str]) -> bool:
        """True if ``content``'s normalized signature is already among assistant messages
        in the session (i.e. the model is regenerating an old reply)."""
        sig = signature(content)
        return any(sig == other for other in existing_assistant_signatures)

    # -- combined entry point ----------------------------------------------------------
    def should_send(
        self,
        chat_id: str,
        content: str,
        *,
        existing_assistant_signatures: Optional[Iterable[str]] = None,
    ) -> bool:
        """Whether ``content`` may be sent to ``chat_id``.

        Blocks when the reply was already delivered this session (marker) or when it
        reproduces an assistant message already present in the session (replay). Returns
        ``True`` only for a genuinely new reply.
        """
        if self.is_delivered(chat_id, content):
            return False
        if existing_assistant_signatures is not None and self.is_replay(
            content, existing_assistant_signatures
        ):
            return False
        return True
