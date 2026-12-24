"""Captured variables render as before without a per-node copy of large ones.

A workflow holding a 25,000-row list once spent most of its run cleaning that
list node by node, only to replace it with a "truncated" label.
"""

import json
import uuid
from collections import OrderedDict
from datetime import datetime
from decimal import Decimal
from enum import Enum, StrEnum
from typing import NamedTuple

import pytest
from pydantic import BaseModel, model_serializer

from src.core.secret_string import REDACTED, SecretString
from src.services.execution import engine


def _reference_clean(obj, seen=None):
    """The original cleaner: copies the ancestor set and encodes every leaf."""
    if seen is None:
        seen = set()
    obj_id = id(obj)
    if obj_id in seen:
        return "[Circular Reference]"
    seen = seen.copy()
    seen.add(obj_id)
    try:
        if isinstance(obj, SecretString):
            return REDACTED
        if isinstance(obj, dict):
            return {k: _reference_clean(v, seen) for k, v in obj.items()}
        elif isinstance(obj, (list, tuple)):
            cleaned = [_reference_clean(item, seen) for item in obj]
            return cleaned if isinstance(obj, list) else tuple(cleaned)
        elif isinstance(obj, set):
            return [_reference_clean(item, seen) for item in obj]
        elif isinstance(obj, BaseModel):
            return _reference_clean(obj.model_dump(), seen)
        else:
            json.dumps(obj)
            return obj
    except (TypeError, ValueError):
        return f"<{type(obj).__name__}>"


def _reference_variable(value):
    """The original capture of one variable."""
    cleaned = _reference_clean(value)
    try:
        serialized = json.dumps(cleaned, default=str)
        if len(serialized) > 10_000:
            return f"<{type(value).__name__}: {engine._human_size(len(serialized))}, truncated>"
        return cleaned
    except (TypeError, ValueError):
        return f"<{type(value).__name__}>"


class _Row(BaseModel):
    id: int
    seen: datetime | None = None
    tags: set[str] = set()
    secret: object = None


class _Unprintable(BaseModel):
    id: int = 1

    @model_serializer
    def refuse(self):
        raise ValueError("cannot be dumped")


class _Size(Enum):
    BIG = "big"


class _Name(StrEnum):
    A = "a"


class _Point(NamedTuple):
    x: int
    y: object


class _Rows(list):
    pass


class _Opaque:
    pass


def _cycle():
    parent: dict = {"name": "parent"}
    parent["children"] = [{"parent": parent}, (parent,)]
    return parent


def _shared():
    leaf = {"v": 1}
    return {"a": leaf, "b": [leaf, leaf]}


# (label, value) pairs; `large` repeats each inside a list big enough to be
# reported by size only, so both routes are compared.
_VALUES = [
    ("none", None), ("bool", True), ("nan", float("nan")), ("inf", float("-inf")), ("int", 5), ("big-int", 2**200),
    ("unprintable-int", 10**5000), ("text", "héllo \x00 \ud800"), ("secret", SecretString("s" * 50)),
    ("bytes", b"raw"), ("datetime", datetime(2026, 1, 1)), ("uuid", uuid.UUID(int=1)), ("decimal", Decimal("1.5")),
    ("enum", _Size.BIG), ("str-enum", _Name.A), ("object", _Opaque()), ("set", {1}), ("frozenset", frozenset({1})),
    ("nested-set", [{("a", 1)}, {"b"}]), ("tuple", (1, (2, b"x"))), ("named-tuple", _Point(1, _Opaque())),
    ("list-subclass", _Rows([1, b"x"])), ("ordered-dict", OrderedDict(b=1, a=b"x")),
    ("scalar-keys", {2: "a", None: "b", True: "c", 2.5: "d"}), ("tuple-key", {("a", 1): 2}),
    ("nested-tuple-key", {"ok": {("a", 1): 2}}), ("model", _Row(id=1, seen=datetime(2026, 1, 1), tags={"t"})),
    ("model-with-secret", _Row(id=1, secret=SecretString("s" * 50))), ("unprintable-model", _Unprintable()),
    ("models", [_Row(id=1), _Unprintable()]), ("cycle", _cycle()), ("shared", _shared()),
]


@pytest.mark.parametrize("value", [value for _, value in _VALUES], ids=[label for label, _ in _VALUES])
def test_variables_render_as_the_original_capture_did(value):
    for candidate in (value, {"holder": [value, "x" * 200]}, [value, "x" * 9_990], [value, "x" * 60_000]):
        expected, actual = _reference_variable(candidate), engine._captured_variable(candidate)
        # repr tells apart values that compare equal (True/1) and matches NaN.
        assert _rendering(actual) == _rendering(expected)
        assert _rendering(engine._json_safe(candidate)) == _rendering(_reference_clean(candidate))


def _rendering(value):
    if isinstance(value, dict):
        return type(value), [(_rendering(key), _rendering(item)) for key, item in value.items()]
    if isinstance(value, (list, tuple)):
        return type(value), [_rendering(item) for item in value]
    # An int beyond the print limit is only ever compared as "<int>".
    return type(value), repr(value)


@pytest.mark.parametrize(
    "value", [value for label, value in _VALUES if "secret" not in label], ids=[label for label, _ in _VALUES if "secret" not in label]
)
def test_values_reported_by_size_only_keep_their_exact_label(value):
    candidate = {"value": value, "rows": [{"i": index, "at": datetime(2026, 1, 1)} for index in range(4_000)]}

    assert engine._captured_variable(candidate) == _reference_variable(candidate)


def test_a_long_secret_is_masked_rather_than_reported_by_size():
    chain = SecretString("-----BEGIN-----" + "k" * 40_000)

    assert engine._captured_variable(chain) == REDACTED
    assert engine._captured_variable({"certificate": chain}) == {"certificate": REDACTED}


@pytest.mark.parametrize("count", [3_332, 3_333, 3_334, 9_999, 10_000, 10_001])
def test_the_item_limit_never_changes_which_values_are_shown(count):
    """One-character items sit right at the size limit."""
    for candidate in ([1] * count, tuple([[]] * count), {index: 1 for index in range(count)}, set(range(count))):
        assert engine._captured_variable(candidate) == _reference_variable(candidate)


class _CountedDict(dict):
    visits = 0

    def items(self):
        type(self).visits += 1
        return super().items()


@pytest.mark.parametrize("count", [3, 10_001])
def test_each_container_is_visited_once(monkeypatch, count):
    """Small values are copied, large ones only sized; neither does both."""
    rows = [_CountedDict(i=index) for index in range(count)]
    monkeypatch.setattr(_CountedDict, "visits", 0)
    encoded = []
    original = json.dumps
    monkeypatch.setattr(engine.json, "dumps", lambda *args, **kwargs: encoded.append(1) or original(*args, **kwargs))

    engine._captured_variable(rows)

    assert _CountedDict.visits == count
    # One native pass for the size, none per leaf.
    assert len(encoded) == 1


@pytest.mark.parametrize("wrap", [lambda inner: {"prev": inner}, lambda inner: [inner]], ids=["dict", "list"])
def test_a_value_nested_as_deep_as_before_is_still_captured(wrap):
    """A failure here would fail a run whose work is already done."""
    value = None
    for _ in range(800):
        value = wrap(value)

    assert engine._captured_variable(value) == value
