"""The runtime logging scope sets levels and sanitizes once per run.

The scope nests: a run enters it around the worker and again around the
workflow. Every ``Logger.setLevel`` call clears the level cache of every logger
in the process, which cost each run more than its workflow did.
"""

import logging
from io import StringIO

import pytest

from src.core.log_safety import ServiceLogFormatter
from src.services.execution import engine


@pytest.fixture
def console():
    """A root handler with a service formatter, and the root level restored."""
    root = logging.getLogger()
    level = root.level
    root.setLevel(logging.INFO)
    stream = StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(ServiceLogFormatter("[w-1] %(levelname)s - %(message)s"))
    root.addHandler(handler)
    yield handler, stream
    root.removeHandler(handler)
    root.setLevel(level)


@pytest.fixture
def transport_loggers():
    loggers = {name: logging.getLogger(name) for name in ("httpcore", "httpcore.http11", "hpack.table", "h2x")}
    levels = {name: target.level for name, target in loggers.items()}
    loggers["httpcore"].setLevel(logging.WARNING)
    loggers["httpcore.http11"].setLevel(logging.NOTSET)
    loggers["hpack.table"].setLevel(logging.DEBUG)
    yield loggers
    for name, target in loggers.items():
        target.setLevel(levels[name])


@pytest.fixture
def cache_clears(monkeypatch):
    clears = []
    original = logging.Manager._clear_cache
    monkeypatch.setattr(logging.Manager, "_clear_cache", lambda manager: clears.append(1) or original(manager))
    return clears


def _scope(secrets=frozenset()):
    return engine._runtime_logging_scope(logging.getLogger(), lambda: set(secrets))


def test_nested_scopes_clear_the_level_caches_once_on_entry_and_once_on_exit(console, transport_loggers, cache_clears):
    cache_clears.clear()
    with _scope():
        assert len(cache_clears) == 1
        with _scope():
            pass
        assert len(cache_clears) == 1
    assert len(cache_clears) == 2


def test_levels_and_their_caches_follow_the_scope(console, transport_loggers):
    root = logging.getLogger()
    # Fill the caches the scope has to invalidate.
    assert not root.isEnabledFor(logging.DEBUG)
    assert transport_loggers["hpack.table"].isEnabledFor(logging.DEBUG)

    with _scope():
        assert root.level == logging.DEBUG and root.isEnabledFor(logging.DEBUG)
        assert transport_loggers["httpcore"].level == logging.WARNING
        assert transport_loggers["httpcore.http11"].level == logging.INFO
        assert not transport_loggers["hpack.table"].isEnabledFor(logging.DEBUG)
        # Only the named families are held back.
        assert transport_loggers["h2x"].isEnabledFor(logging.DEBUG)

    assert root.level == logging.INFO and not root.isEnabledFor(logging.DEBUG)
    assert transport_loggers["httpcore"].level == logging.WARNING
    assert transport_loggers["httpcore.http11"].level == logging.NOTSET
    assert transport_loggers["hpack.table"].isEnabledFor(logging.DEBUG)


def test_levels_a_workflow_changes_are_restored(console, transport_loggers):
    root = logging.getLogger()
    with _scope():
        with _scope():
            root.setLevel(logging.CRITICAL)
            transport_loggers["httpcore"].setLevel(logging.DEBUG)
        assert root.level == logging.DEBUG
        assert transport_loggers["httpcore"].level == logging.WARNING
    assert root.level == logging.INFO
    assert transport_loggers["httpcore"].level == logging.WARNING


def test_nested_scopes_sanitize_once_and_again_only_what_was_masked(console, monkeypatch):
    handler, stream = console
    formatter = handler.formatter
    passes = []
    original = engine._sanitize_runtime_log_message
    monkeypatch.setattr(
        engine, "_sanitize_runtime_log_message", lambda *args: passes.append(args[0]) or original(*args)
    )

    with _scope({"worker-secret"}), _scope({"context-secret"}):
        logging.getLogger("workflow").warning("nothing to hide")
        # pytest's own root handlers sanitize too, without this handler's prefix.
        assert len([text for text in passes if text.startswith("[w-1]")]) == 1
        passes.clear()
        logging.getLogger("workflow").warning(
            "worker-secret and context-secret\nAuthorization: Bearer other", extra={"execution_id": "worker-secret"}
        )
    assert handler.formatter is formatter
    assert len([text for text in passes if text.startswith("[w-1]")]) == 2
    assert stream.getvalue() == (
        "[w-1] WARNING - nothing to hide\n"
        "[w-1] WARNING - [REDACTED] and [REDACTED] execution_id=[REDACTED]\nAuthorization: [REDACTED]\n"
    )


def test_nested_scopes_mask_secrets_that_overlap_across_scopes(console):
    _, stream = console
    with _scope({"alphab"}), _scope({"habeta"}):
        logging.getLogger("workflow").warning("before alphabeta after")
    # Masking one scope's secret first would leave the rest of the other's.
    assert stream.getvalue() == "[w-1] WARNING - before [REDACTED] after\n"


def test_a_header_uncovered_by_masking_the_secret_before_it_is_masked_too(console):
    _, stream = console
    with _scope({"worker-secret"}), _scope({"s3cret-key"}):
        logging.getLogger("workflow").warning("s3cret-keyAuthorization: Basic dXNlcjpwdw==")
    assert stream.getvalue() == "[w-1] WARNING - [REDACTED]Authorization: [REDACTED]\n"


def _always_scanned(message: str) -> str:
    sanitized = engine._sanitize_structured_header_values(message)
    return engine._RUNTIME_HEADER_LINE_RE.sub(lambda match: f"{match.group(1)}[REDACTED]", sanitized)


@pytest.mark.parametrize("message", [
    "", "nothing here", "Authorization: Bearer abc", "PROXY-AUTHORIZATION : abc\r\nnext", "Set-Cookie: a=b; c",
    "{'cookie': 'a', \"authorization\": \"b\"}", "(b'Cookie', b'x')", "cookie jar is full", "authorization",
    # Letters outside ASCII that the case-insensitive patterns fold to k, i and s.
    "coo\u212aie: secret", "author\u0131zation: secret", "\u017fet-cook\u0130e: secret", "Author\u0130zation: secret",
    "caf\u00e9 cookie: secret",
])
def test_header_scan_is_skipped_only_when_it_cannot_match(message):
    assert engine._sanitize_runtime_log_message(message, set()) == _always_scanned(message)


def test_every_credential_header_is_covered_by_the_quick_check():
    for header in engine._RUNTIME_CREDENTIAL_HEADERS:
        assert engine._may_name_credential_header(f"X {header.upper()}: v")


def test_ordinary_log_lines_skip_the_header_patterns(monkeypatch):
    class Untouched:
        def __getattr__(self, name):
            raise AssertionError("an ordinary line needs no header scan")

    monkeypatch.setattr(engine, "_RUNTIME_HEADER_LINE_RE", Untouched())
    monkeypatch.setattr(engine, "_RUNTIME_HEADER_STRUCTURED_RE", Untouched())

    assert engine._sanitize_runtime_log_message("Loaded workflow 'x' with token-1234", {"token-1234"}) == (
        "Loaded workflow 'x' with [REDACTED]"
    )
