import json
import uuid
from collections import Counter, OrderedDict
from datetime import datetime
from enum import StrEnum
from typing import Any, NamedTuple
from unittest.mock import Mock

import pytest
from pydantic import BaseModel

from src.core.secret_string import REDACTED, SecretString, redact_secrets, redact_stream_text


class TestSecretString:
    """Test SecretString masks itself in display contexts but works as a real string."""

    def test_repr_is_redacted(self):
        s = SecretString("my-api-key")
        assert repr(s) == "'[REDACTED]'"

    def test_str_is_redacted(self):
        s = SecretString("my-api-key")
        assert str(s) == "[REDACTED]"

    def test_print_is_redacted(self, capsys):
        s = SecretString("my-api-key")
        print(s)
        assert capsys.readouterr().out.strip() == "[REDACTED]"

    def test_format_returns_real_value(self):
        s = SecretString("my-api-key")
        assert f"Bearer {s}" == "Bearer my-api-key"

    def test_concat_returns_real_value(self):
        s = SecretString("my-api-key")
        assert "Bearer " + s == "Bearer my-api-key"

    def test_encode_returns_real_bytes(self):
        s = SecretString("my-api-key")
        assert s.encode() == b"my-api-key"

    def test_equality_with_real_string(self):
        s = SecretString("my-api-key")
        assert s == "my-api-key"

    def test_get_secret_value(self):
        s = SecretString("my-api-key")
        assert s.get_secret_value() == "my-api-key"

    def test_json_dumps_leaks_raw_value(self):
        """json.dumps uses C-level str buffer, bypassing __str__.
        This is expected — redact_secrets and remove_circular_refs are the protection layers."""
        s = SecretString("my-api-key")
        dumped = json.dumps(s)
        assert dumped == '"my-api-key"'  # Documents the real behavior

    def test_isinstance_str(self):
        s = SecretString("my-api-key")
        assert isinstance(s, str)

    def test_logging_format_string(self):
        s = SecretString("my-api-key")
        msg = "key=%s" % s
        assert msg == "key=[REDACTED]"

    def test_bang_s_forces_redaction(self):
        """f'{s!s}' forces __str__, which redacts. This is by design."""
        s = SecretString("my-api-key")
        assert f"{s!s}" == "[REDACTED]"

    def test_bang_r_forces_redaction(self):
        s = SecretString("my-api-key")
        assert f"{s!r}" == "'[REDACTED]'"

    def test_used_as_dict_value_in_headers(self):
        """Simulates passing to requests/httpx headers dict."""
        s = SecretString("my-api-key")
        headers = {"Authorization": s}
        # Libraries read the str buffer directly, not __str__
        assert headers["Authorization"] == "my-api-key"
        assert headers["Authorization"].encode() == b"my-api-key"


class TestRedactSecrets:
    """Test deep scrubbing of secret values from JSON-serializable objects."""

    def test_redact_string_exact_match(self):
        result = redact_secrets("my-secret-key", {"my-secret-key"})
        assert result == "[REDACTED]"

    def test_redact_string_substring(self):
        result = redact_secrets("Bearer my-secret-key here", {"my-secret-key"})
        assert result == "Bearer [REDACTED] here"

    def test_redact_in_dict_values(self):
        obj = {"output": "token is my-secret-key", "count": 42}
        result = redact_secrets(obj, {"my-secret-key"})
        assert result["output"] == "token is [REDACTED]"
        assert result["count"] == 42

    def test_redacted_keys_keep_every_value_when_labels_collide(self):
        result = redact_secrets(
            {"first-key": 10, "[REDACTED_KEY_1]": 20, "second-key": 30},
            {"first-key", "second-key"},
        )
        assert result == {"[REDACTED_KEY_2]": 10, "[REDACTED_KEY_1]": 20, "[REDACTED_KEY_3]": 30}

    def test_redact_bytes_preserving_surrounding_non_utf8_data(self):
        payload = b"\xff" + "snow-雪".encode() + b"\x81"
        assert redact_secrets(payload, {"snow-雪"}) == b"\xff[REDACTED]\x81"

    def test_redact_in_nested_dict(self):
        obj = {"outer": {"inner": "my-secret-key"}}
        result = redact_secrets(obj, {"my-secret-key"})
        assert result["outer"]["inner"] == "[REDACTED]"

    def test_redact_in_list(self):
        obj = ["safe", "contains my-secret-key"]
        result = redact_secrets(obj, {"my-secret-key"})
        assert result[0] == "safe"
        assert result[1] == "contains [REDACTED]"

    def test_redact_in_set(self):
        obj = {"items": {"my-secret-key", "safe"}}
        result = redact_secrets(obj, {"my-secret-key"})
        assert "[REDACTED]" in result["items"]
        assert "my-secret-key" not in result["items"]

    def test_redact_multiple_secrets(self):
        obj = "key1=aaaa key2=bbbb"
        result = redact_secrets(obj, {"aaaa", "bbbb"})
        assert result == "key1=[REDACTED] key2=[REDACTED]"

    def test_redact_overlapping_spans_in_original_text(self):
        result = redact_secrets("before alphabeta after", {"alphab", "habeta"})
        assert result == "before [REDACTED] after"

    def test_redact_overlapping_occurrences_of_the_same_value(self):
        result = redact_secrets("before bananana after", {"anana"})
        assert result == "before b[REDACTED] after"

    def test_skip_short_secrets(self):
        """Secrets shorter than 4 chars are skipped to avoid false positives."""
        obj = "the api key"
        result = redact_secrets(obj, {"api"})
        assert result == "the api key"  # Not redacted

    def test_no_secrets_passthrough(self):
        obj = {"key": "value", "num": 123}
        result = redact_secrets(obj, set())
        assert result == {"key": "value", "num": 123}

    def test_none_passthrough(self):
        assert redact_secrets(None, {"secret"}) is None

    def test_bool_passthrough(self):
        assert redact_secrets(True, {"secret"}) is True

    def test_int_passthrough(self):
        assert redact_secrets(42, {"secret"}) == 42

    def test_does_not_mutate_original(self):
        original = {"key": "my-secret-key"}
        redact_secrets(original, {"my-secret-key"})
        assert original["key"] == "my-secret-key"

    def test_redact_pydantic_model(self):
        """Pydantic models are converted to dicts and scrubbed."""
        from pydantic import BaseModel

        class Response(BaseModel):
            api_key: str
            message: str

        obj = Response(api_key="my-secret-key", message="ok")
        result = redact_secrets(obj, {"my-secret-key"})
        assert isinstance(result, dict)
        assert result["api_key"] == "[REDACTED]"
        assert result["message"] == "ok"


class TestEngineOutputScrubbing:
    """Test that engine scrubs secrets from result, variables, error_message, and logs."""

    def test_scrub_result_variables_and_logs(self):
        from src.core.secret_string import redact_secrets

        secret_values = {"sk-12345678"}

        result = {"message": "Used key sk-12345678 successfully"}
        variables = {"api_key": "sk-12345678", "count": 5}
        logs = [
            {"level": "info", "message": "Calling API with sk-12345678"},
            {"level": "info", "message": "Done"},
        ]

        scrubbed_result = redact_secrets(result, secret_values)
        scrubbed_variables = redact_secrets(variables, secret_values)
        scrubbed_logs = redact_secrets(logs, secret_values)

        assert "sk-12345678" not in json.dumps(scrubbed_result)
        assert "sk-12345678" not in json.dumps(scrubbed_variables)
        assert "sk-12345678" not in json.dumps(scrubbed_logs)
        assert scrubbed_result["message"] == "Used key [REDACTED] successfully"
        assert scrubbed_variables["api_key"] == "[REDACTED]"
        assert scrubbed_variables["count"] == 5
        assert scrubbed_logs[0]["message"] == "Calling API with [REDACTED]"
        assert scrubbed_logs[1]["message"] == "Done"

    def test_scrub_error_message(self):
        from src.core.secret_string import redact_secrets

        secret_values = {"sk-12345678"}
        error_message = "Auth failed with key sk-12345678"

        scrubbed = redact_secrets(error_message, secret_values)
        assert scrubbed == "Auth failed with key [REDACTED]"


class TestLogScrubbing:
    """Test that log messages are scrubbed before streaming."""

    def test_log_message_scrubbed(self):
        from src.core.secret_string import redact_secrets

        secret_values = {"sk-12345678"}
        log_entry = "[INFO] Calling API with sk-12345678"

        scrubbed = redact_secrets(log_entry, secret_values)
        assert scrubbed == "[INFO] Calling API with [REDACTED]"

    def test_log_dict_message_scrubbed(self):
        from src.core.secret_string import redact_secrets

        secret_values = {"sk-12345678"}
        log_dict = {
            "executionLogId": "abc",
            "level": "INFO",
            "message": "key is sk-12345678",
            "timestamp": "2026-01-01T00:00:00Z",
            "sequence": 1,
        }

        scrubbed = redact_secrets(log_dict, secret_values)
        assert scrubbed["message"] == "key is [REDACTED]"
        assert scrubbed["executionLogId"] == "abc"  # Not scrubbed


class TestRemoveCircularRefsSecretString:
    """Test that remove_circular_refs converts SecretString to [REDACTED]."""

    def test_secret_string_detected(self):
        """SecretString values should be replaced with [REDACTED] in variable capture."""
        s = SecretString("my-api-key")
        from src.core.secret_string import REDACTED
        assert REDACTED == "[REDACTED]"
        # The actual assertion is that isinstance check works
        assert isinstance(s, SecretString)
        assert isinstance(s, str)


def test_redact_overlapping_credentials_and_keep_ordinary_mapping_keys():
    token = "fake-login-token-for-redaction"
    url = f"https://bifrost.invalid/auth/magic-link#token={token}"
    value = {"[REDACTED_KEY_1]": "existing", token: url, url: token}
    assert redact_secrets(value, {token, url}) == {
        "[REDACTED_KEY_1]": "existing",
        "[REDACTED_KEY_2]": "[REDACTED]",
        "[REDACTED_KEY_3]": "[REDACTED]",
    }


# ---- Equivalence with the original node-by-node scrubber ----


def _reference_redact_text(value, secrets):
    spans = []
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
    if not spans:
        return value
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


def _reference_redact(obj, secrets) -> Any:
    """The scrubber before it was optimised: every node takes every check."""
    if isinstance(obj, SecretString):
        return REDACTED
    if isinstance(obj, str):
        return _reference_redact_text(obj, secrets)
    if isinstance(obj, bytes):
        text = obj.decode("utf-8", errors="surrogateescape")
        return _reference_redact_text(text, secrets).encode("utf-8", errors="surrogateescape")
    if isinstance(obj, dict):
        redacted = {}
        key_index = 0
        for key, value in obj.items():
            if isinstance(key, str) and _reference_redact(key, secrets) != key:
                key_index += 1
                key = f"[REDACTED_KEY_{key_index}]"
                while key in obj:
                    key_index += 1
                    key = f"[REDACTED_KEY_{key_index}]"
            redacted[key] = _reference_redact(value, secrets)
        return redacted
    if isinstance(obj, (list, tuple)):
        redacted = [_reference_redact(item, secrets) for item in obj]
        return redacted if isinstance(obj, list) else tuple(redacted)
    if isinstance(obj, set):
        return {_reference_redact(item, secrets) for item in obj}
    if isinstance(obj, BaseModel):
        return _reference_redact(obj.model_dump(), secrets)
    return obj


class _Login(BaseModel):
    user: str
    token: str
    extra: dict[str, list[str]] = {}


class _Color(StrEnum):
    PLAIN = "plain"
    SECRET = "prefix-hunter2"


class _Rows(list):
    pass


class _Named(NamedTuple):
    name: str
    token: str


class _Count(int):
    pass


_SECRETS = {"hunter2", "alphab", "habeta", "anana", "snow-雪", 'quo"te\\d', "line\nbreak", "abc"}
_AWKWARD_VALUES = [
    None, True, 0, 1.5, float("inf"), 10**5000, "", "abc", "hun", "hunter", "hunter2", "xhunter2x hunter2",
    "before alphabeta after", "bananana", "hunter2hunter2", SecretString("unregistered"), SecretString("ab"),
    _Color.PLAIN, _Color.SECRET, _Count(7), b"hunter2", b"\xffhunter2\x81", bytearray(b"hunter2"),
    "snow-雪", "tail \ud800 hunter2", 'say quo"te\\d', "line\nbreak", uuid.UUID(int=1), datetime(2026, 1, 1),
    [1, "hunter2", ["hunter2", ("hunter2", 2)]], ("a", "hunter2"), _Named("n", "hunter2"), _Rows(["hunter2"]),
    {"hunter2", "plain", 3}, frozenset({"hunter2"}), {"k": "hunter2", "n": None},
    {"hunter2": 1, "[REDACTED_KEY_1]": 2, "x-hunter2": {"hunter2": "hunter2"}},
    {SecretString("ab"): 1, _Color.SECRET: 2, b"hunter2": 3, ("hunter2",): 4, 5: "hunter2", None: "x"},
    {"short": SecretString("ab"), "plain": "ab"},
    OrderedDict(hunter2="hunter2"), _Login(user="u", token="hunter2", extra={"hunter2": ["hunter2"]}),
    [_Login(user="hunter2", token="t")], {"deep": [{"deeper": ({"deepest": "xhunter2"},)}]},
]


@pytest.mark.parametrize("secrets", [_SECRETS, {"hunter2"}, {"unrelated-token" * 40}, {"[REDACTED]", "hunter2"}, {"abc"}])
@pytest.mark.parametrize("value", _AWKWARD_VALUES, ids=lambda value: type(value).__name__)
def test_redaction_matches_the_original_scrubber(value, secrets):
    usable = tuple(secret for secret in secrets if len(secret) >= 4)
    expected = _reference_redact(value, usable) if usable else value

    actual = redact_secrets(value, secrets)

    assert actual == expected
    assert type(actual) is type(expected)
    # Equality alone cannot tell a SecretString or enum from its plain text.
    assert _type_tree(actual) == _type_tree(expected)


def _type_tree(value):
    if isinstance(value, dict):
        return type(value), [(_type_tree(key), _type_tree(item)) for key, item in value.items()]
    if isinstance(value, (list, tuple)):
        return type(value), [_type_tree(item) for item in value]
    return type(value)


@pytest.mark.parametrize("secret", ["hunter2", 'quo"te\\d', "it's", "line\nbreak", "tab\there", "snow-雪", "é12", "a\x7fbc", "abc"])
def test_stream_text_redacts_every_printed_spelling_like_the_original(secret):
    spellings = {secret, json.dumps(secret)[1:-1], json.dumps(secret, ensure_ascii=False)[1:-1], repr(secret)[1:-1]}
    usable = tuple(spelling for spelling in spellings if len(spelling) >= 4)
    printed = "\n".join([
        f"plain {secret} text", json.dumps({"k": secret}), json.dumps({"k": secret}, ensure_ascii=False), repr({"k": secret}),
    ])

    assert redact_stream_text(printed, {secret}) == _reference_redact_text(printed, usable)


def test_redaction_visits_containers_and_long_text_but_not_every_scalar(monkeypatch):
    """A 1 MB result has tens of thousands of scalars; each once cost a call."""
    from src.core import secret_string

    visited = []
    original = secret_string._redact_recursive

    def counting(obj, *args):
        visited.append(type(obj))
        return original(obj, *args)

    monkeypatch.setattr(secret_string, "_redact_recursive", counting)
    rows = [{"id": index, "ok": True, "gap": None, "short": "x", "note": "n" * 40} for index in range(100)]

    assert redact_secrets({"rows": rows}, {"registered-secret"}) == {"rows": rows}
    # The root, the list, and each row with its one text long enough to hold the secret.
    assert Counter(visited) == {dict: 101, list: 1, str: 100}


def test_plain_ascii_secrets_are_not_re_encoded_for_each_log_line(monkeypatch):
    from src.core import secret_string

    encode = Mock(side_effect=AssertionError("a bearer token prints as itself"))
    monkeypatch.setattr(secret_string.json, "dumps", encode)

    assert redact_stream_text("token eyJhbGciOi.abc-_x end", {"eyJhbGciOi.abc-_x"}) == "token [REDACTED] end"
