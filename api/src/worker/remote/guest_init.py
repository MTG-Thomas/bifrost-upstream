"""Bounded, non-secret facts and readiness outcomes for the Linux guest."""

import errno
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Literal, get_args

GUEST_CA = Path("/etc/cloudflare/certs/cloudflare-containers-ca.crt")
GUEST_SCRATCH = "/workspace/guest"
SHM = Path("/dev/shm")
CAP_MASKS = ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb")
GuestFact = bool | int | str | None
GuestFacts = dict[str, GuestFact]
GuestInitPhase = Literal[
    "identity", "prctl", "capabilities", "ca-unreadable",
    "scratch-unwritable", "runtime-import", "settings", "hook", "other",
]
_SIZE_BUCKETS = ("empty", "under-4k", "under-64k", "under-1m", "under-64m", "under-1g", "under-4g", "4g-or-more")
READY = b"\x01"
FACTS = b"\x02"
INIT_CODES: dict[bytes, GuestInitPhase] = {
    b"\x10": "identity",
    b"\x11": "prctl",
    b"\x12": "capabilities",
    b"\x13": "ca-unreadable",
    # 0x14 was the fixture-only shared-memory outcome. Leave it unused.
    b"\x15": "scratch-unwritable",
    b"\x16": "runtime-import",
    b"\x17": "settings",
    b"\x18": "hook",
    b"\x19": "other",
}
INIT_REASONS = frozenset(INIT_CODES.values()) | {
    "ready-timeout", "ready-eof", "ready-length", "ready-unknown", "ready-io",
    "ready-exit", "ready-signal",
}
SupervisorPrivilegeStep = Literal[
    "supervisor-identity", "single-thread", "capget", "inheritable-clear", "bounding-read", "bounding-drop",
    "no-new-privs", "keepcaps-enable", "setgroups", "setresgid", "setresuid", "supervisor-capset",
    "keepcaps-disable", "guest-spawn", "control-headers", "launcher-identity", "launch-pins",
    "launch-lifetime", "guest-pipes", "guest-grant", "guest-start", "control-credential", "launcher-setup",
]
SUPERVISOR_PRIVILEGE_STEPS = get_args(SupervisorPrivilegeStep)
STARTUP_EXIT_CODES: dict[SupervisorPrivilegeStep, int] = {
    "supervisor-identity": 32, "single-thread": 33, "capget": 34, "inheritable-clear": 35,
    "bounding-read": 36, "bounding-drop": 37, "no-new-privs": 38, "keepcaps-enable": 39,
    "setgroups": 40, "setresgid": 41, "setresuid": 42, "supervisor-capset": 43,
    "keepcaps-disable": 44, "guest-spawn": 45, "control-headers": 46, "launcher-identity": 47,
    "launch-pins": 48, "launch-lifetime": 49, "guest-pipes": 50, "guest-grant": 51,
    "guest-start": 52, "control-credential": 53, "launcher-setup": 54,
}
STARTUP_CAUSE_CLASSES = (
    "OSError", "PermissionError", "FileNotFoundError", "RuntimeError", "ValueError", "TypeError",
    "KeyError", "MemoryError", "SubprocessError", "TimeoutExpired", "IdentityError", "OverflowError",
    "AttributeError", "EOFError", "Exception",
)
SUPERVISOR_ERRNO_CLASSES = (
    "EPERM", "EACCES", "EINVAL", "ENOSYS", "EAGAIN", "ENOMEM", "EIO", "ENOENT", "none", "other",
)


class SupervisorPrivilegeError(RuntimeError):
    def __init__(
        self, step: SupervisorPrivilegeStep, code: int | None = None, *,
        bit: int | None = None, cause_class: str | None = None,
    ):
        name = errno.errorcode.get(code) if code is not None else "none"
        self.errno_class = name if name is not None and name in SUPERVISOR_ERRNO_CLASSES else "other"
        self.step = step
        self.bit = bit
        self.cause_class = cause_class if cause_class in STARTUP_CAUSE_CLASSES else (
            None if cause_class is None else "Exception"
        )
        self.exit_code = STARTUP_EXIT_CODES[step]
        super().__init__(f"Managed Container startup failed: {step} ({self.cause_class or type(self).__name__}, {self.errno_class})")


@contextmanager
def startup_step(step: SupervisorPrivilegeStep, *, bit: int | None = None) -> Iterator[None]:
    try:
        yield
    except SupervisorPrivilegeError:
        raise
    except Exception as exc:
        raise SupervisorPrivilegeError(
            step, exc.errno if isinstance(exc, OSError) else None, bit=bit, cause_class=type(exc).__name__,
        ) from None


class GuestInitError(RuntimeError):
    def __init__(self, reason: str, returncode: int | None = None):
        super().__init__("Managed Container guest initialization failed")
        self.reason = reason
        self.returncode = returncode


def proc_status() -> dict[str, str]:
    fields: dict[str, str] = {}
    for line in Path("/proc/self/status").read_text().splitlines():
        name, separator, value = line.partition(":")
        if separator:
            fields[name] = value.strip()
    return fields


def _size_bucket(size: int) -> str:
    if size == 0:
        return _SIZE_BUCKETS[0]
    return next(
        (bucket for limit, bucket in zip((2**12, 2**16, 2**20, 2**26, 2**30, 2**32), _SIZE_BUCKETS[1:]) if size < limit),
        _SIZE_BUCKETS[-1],
    )


def _memory_limit() -> str | None:
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        with suppress(OSError, ValueError):
            value = Path(path).read_text().strip()
            if value == "max" or int(value) >= 2**60:
                return "unlimited"
            return _size_bucket(int(value))
    return None


def collect_guest_facts(*, supervisor: bool) -> GuestFacts:
    """Probe only fixed paths, under the calling process's own identity."""
    status: dict[str, str] = {}
    with suppress(OSError, ValueError):
        status = proc_status()
    masks: GuestFacts = {}
    for name in CAP_MASKS:
        value = status.get(name, "")
        masks[name] = value.lower() if re.fullmatch(r"[0-9a-fA-F]{1,16}", value) else None
    kernel = re.match(r"\d{1,5}\.\d{1,5}(?!\d)", os.uname().release)
    shm_exists = SHM.is_dir()
    shm_size = None
    if shm_exists:
        with suppress(OSError):
            stat = os.statvfs(SHM)
            shm_size = _size_bucket(stat.f_blocks * stat.f_frsize)
    ca_exists = GUEST_CA.is_file()
    ca_size = None
    with suppress(OSError):
        ca_size = _size_bucket(GUEST_CA.stat().st_size)
    ca_readable = False
    if ca_exists:
        with suppress(OSError):
            with GUEST_CA.open("rb") as file:
                file.read(1)
            ca_readable = True
    scratch = Path(GUEST_SCRATCH)
    return {
        **masks, "NoNewPrivs": {"0": False, "1": True}.get(status.get("NoNewPrivs", "")),
        "uid": os.getuid(), "gid": os.getgid(), "groups": len(os.getgroups()),
        "shm_exists": shm_exists, "shm_size": shm_size,
        "ca_exists": ca_exists, "ca_readable": ca_readable, "ca_size": ca_size,
        "scratch_exists": scratch.is_dir(), "scratch_writable": os.access(scratch, os.W_OK | os.X_OK),
        "memory_limit": _memory_limit(), "cpu_count": os.cpu_count(),
        "kernel": kernel[0] if kernel else None,
        "pid_namespace": os.getpid() == 1 if supervisor else os.getppid() == 1,
    }


def valid_guest_facts(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    flags = ("shm_exists", "ca_exists", "ca_readable", "scratch_exists", "scratch_writable", "pid_namespace")
    numbers = ("uid", "gid", "groups", "cpu_count")
    sizes = ("shm_size", "ca_size")
    return (
        set(value) == {*CAP_MASKS, *flags, *numbers, *sizes, "memory_limit", "NoNewPrivs", "kernel"}
        and all(value[key] is None or (
            isinstance(value[key], str) and re.fullmatch(r"[a-f0-9]{1,16}", value[key]) is not None
        ) for key in CAP_MASKS)
        and all(type(value[key]) is bool for key in flags)
        and all(type(value[key]) is int and 0 <= value[key] < 2**32 for key in numbers if value[key] is not None)
        and all(value[key] is not None for key in ("uid", "gid", "groups"))
        and all(value[key] is None or value[key] in _SIZE_BUCKETS for key in sizes)
        and (value["memory_limit"] is None or value["memory_limit"] in (*_SIZE_BUCKETS, "unlimited"))
        and (value["NoNewPrivs"] is None or type(value["NoNewPrivs"]) is bool)
        and (value["kernel"] is None or (
            isinstance(value["kernel"], str) and re.fullmatch(r"[0-9]{1,5}\.[0-9]{1,5}", value["kernel"]) is not None
        ))
    )
