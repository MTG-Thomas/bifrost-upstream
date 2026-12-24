"""Process-local TLS configuration shared by SDK HTTP clients."""

from __future__ import annotations

import os
import ssl
import threading

import certifi


# The process, the trust store HTTPX would select, and the bundle's on-disk version.
_CacheKey = tuple[int, str, str, str | None, tuple[int, int, int] | None]

_context_lock = threading.Lock()
# The last item says whether children this process forks may keep the context.
_cached_context: tuple[_CacheKey, ssl.SSLContext, bool] | None = None


def _reset_after_fork() -> None:
    """Discard inherited state that may belong to vanished parent threads.

    A context the parent prepared for its children stays, under this process's
    key. The permission ends here: this child may start threads, so its own
    children start empty.
    """
    global _context_lock, _cached_context

    _context_lock = threading.Lock()
    if _cached_context is not None and _cached_context[2]:
        key, context, _ = _cached_context
        _cached_context = ((os.getpid(), *key[1:]), context, False)
    else:
        _cached_context = None


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)


def prepare_context_for_children() -> None:
    """Build the shared context once for every child this process forks.

    Only for a process that is single-threaded at each fork and opens no TLS
    connection itself. Parsing the CA bundle dominates the cost of a context,
    and the result holds public certificates and settings but no connection,
    session or key. What makes an inherited context unsafe in general is a
    parent thread holding one of its OpenSSL locks at the fork, which needs a
    second thread. OpenSSL reseeds its random generator in the child.

    A child still builds its own context when its trust environment or the
    bundle file differs from what was prepared.
    """
    global _cached_context

    cache_key, context_kwargs = _trust_store()
    _cached_context = (cache_key, ssl.create_default_context(**context_kwargs), True)


def _trust_store() -> tuple[_CacheKey, dict[str, str]]:
    """Return HTTPX's effective trust-environment selection and cache key."""
    cert_file = os.environ.get("SSL_CERT_FILE")
    if cert_file:
        return (
            (os.getpid(), "file", cert_file, _relative_path_cwd(cert_file), _file_version(cert_file)),
            {"cafile": cert_file},
        )

    cert_directory = os.environ.get("SSL_CERT_DIR")
    if cert_directory:
        # OpenSSL reads a certificate directory at verification, not up front.
        return (
            (os.getpid(), "directory", cert_directory, _relative_path_cwd(cert_directory), None),
            {"capath": cert_directory},
        )

    cert_file = certifi.where()
    return (os.getpid(), "certifi", cert_file, None, _file_version(cert_file)), {"cafile": cert_file}


def _file_version(path: str) -> tuple[int, int, int] | None:
    """Identify a bundle's content, so a rotated file is read again."""
    try:
        status = os.stat(path)
    except OSError:
        return None
    return status.st_ino, status.st_mtime_ns, status.st_size


def _relative_path_cwd(path: str) -> str | None:
    """Include the working directory when a trust-store path is relative."""
    return os.getcwd() if not os.path.isabs(path) else None


def shared_ssl_context() -> ssl.SSLContext:
    """Return a verified SSL context for the current HTTPX trust environment.

    HTTPX normally creates this context for every client. SDK clients can share
    it because its trust store is process-wide. The cache follows HTTPX's
    ``trust_env=True`` precedence and is replaced when the process, selected
    environment value, bundle file, or relative-path working directory changes.
    """
    global _cached_context

    cache_key, context_kwargs = _trust_store()
    with _context_lock:
        if _cached_context is None or _cached_context[0] != cache_key:
            _cached_context = (cache_key, ssl.create_default_context(**context_kwargs), False)
        return _cached_context[1]
