"""
SecretString: a str subclass that masks itself in display/logging contexts.

Used for config values of type SECRET. Works transparently as a string
for HTTP headers, f-strings, concatenation, etc. Only masks in:
- repr() / str() / print() — display and logging
- % formatting — logging.info("key=%s", secret)

Note: json.dumps bypasses __str__ for str subclasses (uses C-level buffer).
Secret protection in JSON serialization is handled by:
- redact_secrets() — deep scrub before persistence
- _json_safe() in engine.py — converts SecretString to [REDACTED]
"""

from __future__ import annotations

import json
from typing import Any

from pydantic import BaseModel

from bifrost.secret_string import REDACTED, SecretString

_MIN_SECRET_LENGTH = 4
# Exact types that hold no text and pass through redaction unchanged.
_TEXTLESS_TYPES = frozenset((int, float, bool, type(None)))


def redact_secrets(obj: Any, secret_values: set[str]) -> Any:
    """
    Deep-walk a JSON-serializable object, replacing secret substrings with [REDACTED].

    Args:
        obj: Any JSON-serializable object (dict, list, str, int, etc.)
        secret_values: Set of plaintext secret values to redact.
                       Secrets shorter than 4 characters are skipped.

    Returns:
        A new object with all secret substrings replaced. Original is not mutated.
    """
    # Filter out short secrets to avoid false positives
    effective_secrets = tuple(s for s in secret_values if len(s) >= _MIN_SECRET_LENGTH)

    if not effective_secrets:
        return obj

    return _redact_recursive(obj, effective_secrets, min(map(len, effective_secrets)))


def redact_stream_text(text: str, secret_values: set[str]) -> str:
    """Scrub plain text and the escaped representations printed by containers."""
    spellings = {spelling for secret in secret_values for spelling in _spellings(secret)}
    return _redact_text(
        text, tuple(spelling for spelling in spellings if len(spelling) >= _MIN_SECRET_LENGTH),
    )


def _spellings(secret: str) -> tuple[str, ...]:
    """The secret itself and how JSON and ``repr`` print it inside a container."""
    if (
        secret.isascii() and secret.isprintable()
        and '"' not in secret and "'" not in secret and "\\" not in secret
    ):
        # Nothing to escape (every bearer token): all spellings are the secret.
        return (secret,)
    return (
        secret,
        json.dumps(secret)[1:-1],
        json.dumps(secret, ensure_ascii=False)[1:-1],
        repr(secret)[1:-1],
    )


def _redact_text(value: str, secrets: tuple[str, ...]) -> str:
    for secret in secrets:
        if secret in value:
            break
    else:
        return value

    # Locate matches in the original text so masking one never hides another.
    spans: list[tuple[int, int]] = []
    for secret in secrets:
        start = value.find(secret)
        while start != -1:
            end = start + len(secret)
            following = value.find(secret, start + 1)
            while following != -1 and following < end:
                end = following + len(secret)
                following = value.find(secret, following + 1)
            spans.append((start, end))
            start = following

    spans.sort()
    active_start, active_end = spans[0]
    pieces = [value[:active_start], REDACTED]
    for start, end in spans[1:]:
        if start < active_end:
            active_end = max(active_end, end)
            continue
        pieces.extend((value[active_end:start], REDACTED))
        active_end = end
    pieces.append(value[active_end:])
    return "".join(pieces)


def _redact_recursive(obj: Any, secrets: tuple[str, ...], shortest: int) -> Any:
    """Copy ``obj`` with secrets masked; ``shortest`` is the least secret length.

    Results reach tens of thousands of nodes, nearly all of them plain numbers
    and strings, so those are settled by exact type and length without a call.
    """
    if isinstance(obj, SecretString):
        return REDACTED
    if isinstance(obj, str):
        return _redact_text(obj, secrets)
    if isinstance(obj, bytes):
        text = obj.decode("utf-8", errors="surrogateescape")
        return _redact_text(text, secrets).encode("utf-8", errors="surrogateescape")
    if isinstance(obj, dict):
        redacted = {}
        key_index = 0
        for key, value in obj.items():
            if (
                (type(key) is not str or len(key) >= shortest)
                and isinstance(key, str)
                and _redact_recursive(key, secrets, shortest) != key
            ):
                key_index += 1
                key = f"[REDACTED_KEY_{key_index}]"
                while key in obj:
                    key_index += 1
                    key = f"[REDACTED_KEY_{key_index}]"
            kind = type(value)
            if kind in _TEXTLESS_TYPES or (kind is str and len(value) < shortest):
                redacted[key] = value
            else:
                redacted[key] = _redact_recursive(value, secrets, shortest)
        return redacted
    if isinstance(obj, (list, tuple)):
        redacted = [
            item if type(item) in _TEXTLESS_TYPES else _redact_recursive(item, secrets, shortest)
            for item in obj
        ]
        return redacted if isinstance(obj, list) else tuple(redacted)
    if isinstance(obj, set):
        return {_redact_recursive(item, secrets, shortest) for item in obj}
    # Handle Pydantic models — convert to dict and recurse
    if isinstance(obj, BaseModel):
        return _redact_recursive(obj.model_dump(), secrets, shortest)
    # int, float, bool, None and other objects pass through
    return obj
