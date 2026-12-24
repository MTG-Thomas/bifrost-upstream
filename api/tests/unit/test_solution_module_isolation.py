"""Cross-install module isolation (criterion 3, Codex G6).

Per-execution import root namespaces module RESOLUTION, but Python caches
imported modules in ``sys.modules`` by bare name (``modules.foo``). Without
eviction, after Solution A's execution imports ``modules.foo`` from
``_solutions/A/...``, a reused worker running Solution B would get A's cached
``modules.foo`` instead of B's. ``clear_workspace_modules`` must evict a
solution-rooted module when the active solution differs from the one that
loaded it.
"""
from __future__ import annotations

import sys
import types
import uuid

import pytest

pytestmark = pytest.mark.e2e


@pytest.fixture(autouse=True)
def _restore_virtual_import_hook():
    """Importing worker installs the production hook; do not leak it to later tests."""
    from src.services.execution import virtual_import

    meta_path_before = list(sys.meta_path)
    finder_before = virtual_import._finder
    yield
    sys.meta_path[:] = meta_path_before
    virtual_import._finder = finder_before


def _fake_solution_module(
    name: str,
    rel_path: str,
    content_hash: str,
    storage_path: str,
):
    """Load a module through the real loader: __file__ is the bare relative path
    (e.g. 'modules/foo.py'), never a _solutions/{id}/-rooted one."""
    from src.services.execution.virtual_import import VirtualModuleLoader

    loader = VirtualModuleLoader(rel_path, "", content_hash=content_hash, storage_path=storage_path)
    module = types.ModuleType(name)
    loader.exec_module(module)
    return module


@pytest.fixture
def _clean_sys_modules():
    before = dict(sys.modules)
    yield
    for k in set(sys.modules) - set(before):
        sys.modules.pop(k, None)


def test_switching_solution_evicts_other_solutions_module(_clean_sys_modules, monkeypatch):
    import src.core.module_cache_sync as mcs
    from src.services.execution.workspace_modules import clear_workspace_modules

    sid_b = str(uuid.uuid4())

    sid_a = str(uuid.uuid4())
    sys.modules["modules.foo"] = _fake_solution_module(
        "modules.foo",
        "modules/foo.py",
        "same-hash",
        f"_solutions/{sid_a}/modules/foo.py",
    )
    monkeypatch.setattr(
        mcs,
        "get_module_sync",
        lambda _p: {
            "hash": "same-hash",
            "storage_path": f"_solutions/{sid_b}/modules/foo.py",
        },
    )

    # Now Solution B is the active execution.
    mcs.set_solution_context(sid_b, global_repo_access=False)
    try:
        clear_workspace_modules()
    finally:
        mcs._solution_ctx.value = None

    # A's modules.foo must be gone so B re-imports from its own root.
    assert "modules.foo" not in sys.modules, (
        "a different solution's cached module bled into this execution"
    )


def test_same_solution_keeps_its_module(_clean_sys_modules, monkeypatch):
    import src.core.module_cache_sync as mcs
    from src.services.execution.workspace_modules import clear_workspace_modules

    sid = str(uuid.uuid4())
    storage_path = f"_solutions/{sid}/modules/foo.py"
    sys.modules["modules.foo"] = _fake_solution_module(
        "modules.foo",
        "modules/foo.py",
        "hashA",
        storage_path,
    )
    monkeypatch.setattr(
        mcs,
        "get_module_sync",
        lambda _p: {"hash": "hashA", "storage_path": storage_path},
    )

    mcs.set_solution_context(sid, global_repo_access=False)
    try:
        clear_workspace_modules()
    finally:
        mcs._solution_ctx.value = None

    # Known module + unchanged content → kept.
    assert "modules.foo" in sys.modules


def test_child_without_workspace_modules_leaves_loaded_modules_untouched(_clean_sys_modules, monkeypatch):
    """Reading a module writes its reference count, copying the page it shares
    with the template; a fresh child has nothing to evict."""
    from src.services.execution import virtual_import
    from src.services.execution.workspace_modules import clear_workspace_modules

    reads: list[str] = []

    class Watched(types.ModuleType):
        def __getattribute__(self, name):
            reads.append(name)
            return super().__getattribute__(name)

    monkeypatch.setattr(virtual_import, "_workspace_modules_loaded", False)
    monkeypatch.setitem(sys.modules, "unrelated_platform_module", Watched("unrelated_platform_module"))

    clear_workspace_modules()

    assert reads == []


@pytest.mark.parametrize("kind", ["module", "namespace"])
def test_loading_any_workspace_module_enables_eviction(_clean_sys_modules, monkeypatch, kind):
    from src.services.execution import virtual_import
    from src.services.execution.workspace_modules import clear_workspace_modules

    monkeypatch.setattr(virtual_import, "_workspace_modules_loaded", False)
    loader = (
        virtual_import.VirtualModuleLoader("gone_pkg.py", "") if kind == "module"
        else virtual_import.NamespacePackageLoader("gone_pkg")
    )
    module = types.ModuleType("gone_pkg")
    loader.exec_module(module)
    sys.modules["gone_pkg"] = module

    clear_workspace_modules()

    # No content hash and no surviving child: neither can be kept.
    assert "gone_pkg" not in sys.modules


async def test_execute_async_delegates_once_to_shared_execution_core(monkeypatch):
    """The fork adapter delegates once; the shared core owns execution setup."""
    import src.services.execution.simple_worker as sw

    calls: list[tuple[str, dict[str, object]]] = []

    context: dict[str, object] = {"solution_id": str(uuid.uuid4())}

    async def _fake_run(_eid, _ctx):
        calls.append((_eid, _ctx))
        return {"status": "Success", "result": {}, "metrics": {}}

    import src.services.execution.worker as worker_mod
    monkeypatch.setattr(worker_mod, "run_execution", _fake_run)

    await sw._execute_async("exec-1", "worker-1", context)

    assert calls == [("exec-1", context)]


async def test_run_execution_refreshes_modules_and_clears_context_on_failure(monkeypatch):
    """The shared core refreshes modules and cleans up when refresh fails."""
    import src.core.module_cache_sync as mcs
    import src.services.execution.worker as worker

    sid = str(uuid.uuid4())
    calls: list[tuple[str, object]] = []

    monkeypatch.setattr(worker, "_set_process_engine_credentials", lambda _ctx: True)
    monkeypatch.setattr(worker, "_get_resource_usage", lambda: (0, 0.0, 0.0))
    monkeypatch.setattr(worker, "_capture_metrics", lambda *_args: types.SimpleNamespace(
        peak_memory_bytes=0,
        peak_process_rss_bytes=0,
        cpu_user_seconds=0.0,
        cpu_system_seconds=0.0,
        cpu_total_seconds=0.0,
    ))
    monkeypatch.setattr(
        mcs,
        "set_solution_context",
        lambda solution_id, global_repo_access=False: calls.append(
            ("set_context", solution_id)
        ),
    )
    monkeypatch.setattr(
        mcs,
        "clear_solution_context",
        lambda: calls.append(("clear_context", None)),
    )

    def _fail_refresh():
        calls.append(("clear_modules", None))
        raise RuntimeError("refresh failed")

    monkeypatch.setattr(worker, "_clear_workspace_modules", _fail_refresh)

    result = await worker.run_execution(
        "exec-direct",
        {
            "solution_id": sid,
            "solution_global_repo_access": False,
            "caller": {
                "user_id": str(uuid.uuid4()),
                "email": "user@example.com",
                "name": "User",
            },
        },
    )

    assert result["status"] == "Failed"
    assert result["error_type"] == "RuntimeError"
    assert calls == [
        ("set_context", sid),
        ("clear_modules", None),
        ("clear_context", None),
    ]
