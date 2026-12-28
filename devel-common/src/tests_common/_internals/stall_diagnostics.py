# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Diagnose tests that stall, slow garbage collections, and what tests leave behind in memory.

Enabled with ``--diagnose-test-stalls`` or ``DIAGNOSE_TEST_STALLS=true``. How to run it and read the
report: ``contributing-docs/testing/unit_tests.rst``, section "Diagnosing test stalls and leaks".
"""

from __future__ import annotations

import gc
import json
import re
import sys
import threading
import time
import traceback
import types
import weakref
from collections import Counter, deque
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import pytest

ENV_VARIABLE = "DIAGNOSE_TEST_STALLS"
DEFAULT_STALL_AFTER_SECONDS = 30.0
DEFAULT_TRACKED_TYPES = ("fastapi.applications.FastAPI", "sqlalchemy.engine.base.Engine")
MAX_DUMPS_PER_TEST = 3
SLOWEST_COLLECTIONS_KEPT = 10
TOP_TYPES_PER_MODULE = 5
# The search for leak root paths walks the whole heap, so it looks for a sample of the new instances.
MAX_PATH_TARGETS_PER_TYPE = 20
TERMINAL_MODULES_SHOWN = 15
WORKER_OUTPUT_KEY = "diagnose_test_stalls_report"

_NUMBER = re.compile(r"\d+")
# Taken when the plugin loads: tests that patch ``time.monotonic`` must not feed their values to the
# watchdog thread or the garbage collection timing, nor have those consume values meant for the test.
_clock = time.monotonic


def is_enabled(option_value: bool, env: Mapping[str, str]) -> bool:
    return option_value or env.get(ENV_VARIABLE, "").lower() == "true"


def normalize_thread_name(name: str) -> str:
    """Turn ``Thread-12 (serve)`` into ``Thread-N (serve)`` so threads started by the same code group."""
    return _NUMBER.sub("N", name)


def get_type_name(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


@dataclass
class Stall:
    test: str
    phase: str
    seconds: float
    threads: list[str]
    pools: list[str]


@dataclass
class SlowCollection:
    seconds: float
    generation: int
    collected: int
    test: str


@dataclass
class ModuleGrowth:
    module: str
    objects_after: int
    objects_delta: int
    threads_after: int
    new_threads: dict[str, int]
    tracked_after: dict[str, int]
    tracked_delta: dict[str, int]
    slowest_collection: float
    top_types: list[tuple[str, int]]
    leak_paths: dict[str, dict[str, int]] = field(default_factory=dict)


@dataclass
class Report:
    stalls: list[Stall] = field(default_factory=list)
    slow_collections: list[SlowCollection] = field(default_factory=list)
    modules: dict[str, ModuleGrowth] = field(default_factory=dict)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, text: str) -> Report:
        data = json.loads(text)
        return cls(
            stalls=[Stall(**stall) for stall in data["stalls"]],
            slow_collections=[SlowCollection(**c) for c in data["slow_collections"]],
            modules={
                name: ModuleGrowth(**{**m, "top_types": [tuple(t) for t in m["top_types"]]})
                for name, m in data["modules"].items()
            },
        )

    def add_slow_collection(self, collection: SlowCollection) -> None:
        self.slow_collections.append(collection)
        self.slow_collections.sort(key=lambda c: (-c.seconds, c.test))
        del self.slow_collections[SLOWEST_COLLECTIONS_KEPT:]

    def merge(self, other: Report) -> None:
        """Fold in a report from an xdist worker; a module that several workers ran sums their growth."""
        self.stalls.extend(other.stalls)
        self.stalls.sort(key=lambda s: (s.test, s.seconds))
        for collection in other.slow_collections:
            self.add_slow_collection(collection)
        for name, theirs in other.modules.items():
            if (ours := self.modules.get(name)) is None:
                self.modules[name] = theirs
                continue
            ours.objects_after = max(ours.objects_after, theirs.objects_after)
            ours.objects_delta += theirs.objects_delta
            ours.threads_after = max(ours.threads_after, theirs.threads_after)
            ours.new_threads = dict(Counter(ours.new_threads) + Counter(theirs.new_threads))
            ours.tracked_after = dict(Counter(ours.tracked_after) | Counter(theirs.tracked_after))
            ours.tracked_delta = _add_counts(ours.tracked_delta, theirs.tracked_delta)
            ours.slowest_collection = max(ours.slowest_collection, theirs.slowest_collection)
            ours.top_types = sorted(
                _add_counts(dict(ours.top_types), dict(theirs.top_types)).items(),
                key=lambda t: (-t[1], t[0]),
            )[:TOP_TYPES_PER_MODULE]
            for type_name, paths in theirs.leak_paths.items():
                ours.leak_paths[type_name] = _add_counts(ours.leak_paths.get(type_name, {}), paths)


def _add_counts(first: dict[str, int], second: dict[str, int]) -> dict[str, int]:
    result = dict(first)
    for key, count in second.items():
        result[key] = result.get(key, 0) + count
    return result


def _describe_key(key: Any) -> str:
    if issubclass(type(key), (str, int)):
        text = repr(key)
        return text if len(text) <= 80 else text[:77] + "..."
    return f"<{type(key).__qualname__} key>"


def _get_namespace(obj: Any) -> Any:
    """Return ``obj.__dict__``, or None when reading it fails: ``__getattr__`` can run any code."""
    try:
        return obj.__dict__
    except Exception:
        return None


def _describe_step(parent: Any, child: Any) -> str:
    """Name how ``parent`` refers to ``child``, without object addresses so the same leak reads the same."""
    if issubclass(type(parent), dict):
        for key, value in parent.items():
            if value is child:
                return f"[{_describe_key(key)}]"
            if key is child:
                return "[key]"
        return "[?]"
    if issubclass(type(parent), (list, tuple, set, frozenset, deque)):
        return f"[{type(parent).__name__} item]"
    namespace = _get_namespace(parent)
    if namespace is child:
        return f"<{get_type_name(type(parent))}>.__dict__"
    # Python 3.12+ keeps instance attributes inline, so the collector links an instance straight to them.
    if issubclass(type(namespace), dict):
        for key, value in namespace.items():
            if value is child:
                return f"<{get_type_name(type(parent))}>.{key}"
    if issubclass(type(parent), types.FunctionType):
        return f"<function {parent.__module__}.{parent.__qualname__}>"
    if issubclass(type(parent), types.CellType):
        return "<closure cell>"
    return f"<{get_type_name(type(parent))}>"


_SCALARS = (str, bytes, int, float, complex, bool, type(None))
# Scans over the whole heap test ``type(obj)``, never ``isinstance(obj, ...)``: isinstance falls back to
# ``obj.__class__``, which proxies and mocks override, and that code can raise or block.


def find_root_paths(targets: list[Any]) -> tuple[list[str], int]:
    """
    Find, for each target, the shortest chain of references from a module's globals.

    Walks the heap breadth first from every module in ``sys.modules`` in name order, following
    ``gc.get_referents``. Returns one rendered path per target found, and how many targets no module
    reaches: those are held only by a running thread's frames, or by C code that the collector does
    not see.
    """
    remaining = {id(target) for target in targets}
    parents: dict[int, tuple[int, Any] | None] = {}
    module_of_dict: dict[int, str] = {}
    queue: deque[Any] = deque()
    for name, module in sorted(list(sys.modules.items()), key=lambda item: item[0]):
        namespace = _get_namespace(module)
        if type(namespace) is dict and id(namespace) not in parents:
            parents[id(namespace)] = None
            module_of_dict[id(namespace)] = name
            queue.append(namespace)
    paths: list[str] = []
    while queue and remaining:
        node = queue.popleft()
        for child in gc.get_referents(node):
            if issubclass(type(child), _SCALARS) or id(child) in parents:
                continue
            parents[id(child)] = (id(node), node)
            if id(child) in remaining:
                remaining.discard(id(child))
                paths.append(_render_path(child, parents, module_of_dict))
            # Also past a target: another target, such as an app mounted in this one, may hang off it.
            queue.append(child)
    return paths, len(remaining)


def _render_path(target: Any, parents: dict[int, tuple[int, Any] | None], module_of_dict: dict[int, str]):
    steps = []
    current_id, current = id(target), target
    while (parent := parents[current_id]) is not None:
        parent_id, parent_object = parent
        steps.append(_describe_step(parent_object, current))
        current_id, current = parent_id, parent_object
    steps.append(f"module {module_of_dict[current_id]}")
    steps.reverse()
    return " -> ".join(steps)


def _render_thread_stacks() -> list[str]:
    names = {thread.ident: thread.name for thread in threading.enumerate()}
    main_ident = threading.main_thread().ident
    current_ident = threading.get_ident()
    stacks = []
    for ident, frame in sys._current_frames().items():
        if ident == current_ident:
            continue
        name = names.get(ident, "<unknown>")
        stack = "".join(traceback.format_stack(frame))
        stacks.append((ident != main_ident, name, f"Thread {name!r}:\n{stack}"))
    return [text for *_, text in sorted(stacks)]


def _render_pool_statuses() -> list[str]:
    engine_module = sys.modules.get("sqlalchemy.engine.base")
    if engine_module is None:
        return []
    engine_class = engine_module.Engine
    statuses = []
    for engine in [obj for obj in gc.get_objects() if issubclass(type(obj), engine_class)]:
        try:
            statuses.append(f"{engine.url.render_as_string(hide_password=True)}: {engine.pool.status()}")
        except Exception as error:
            statuses.append(f"<engine whose pool status failed: {error!r}>")
    return sorted(statuses)


class StallDiagnosticsPlugin:
    """Watch for stalled tests, time garbage collections and measure what each test module leaves behind."""

    def __init__(
        self,
        *,
        output_path: Path,
        stall_after: float = DEFAULT_STALL_AFTER_SECONDS,
        tracked_types: tuple[str, ...] = DEFAULT_TRACKED_TYPES,
        worker_id: str | None = None,
    ):
        self.output_path = output_path
        if worker_id:
            self.output_path = output_path.with_name(f"{output_path.stem}-{worker_id}{output_path.suffix}")
        self.stall_after = stall_after
        self.tracked_types = tracked_types
        self.is_worker = worker_id is not None
        self.report = Report()
        self._write_lock = threading.Lock()
        self._current: tuple[str, str, float] | None = None
        self._dumps_for_current = 0
        self._measuring = False
        self._collection_started = 0.0
        self._module_slowest_collection = 0.0
        self._baseline_taken = False
        self._objects_before = 0
        self._types_before: Counter[str] = Counter()
        self._threads_before: Counter[str] = Counter()
        self._tracked_before: dict[str, int] = {}
        self._known: dict[int, weakref.ref[Any] | None] = {}
        self._stop = threading.Event()
        self._watchdog = threading.Thread(target=self._watch, name="diagnose-test-stalls", daemon=True)

    def start(self) -> None:
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        # Each run starts a fresh file; it is created by the first write.
        self.output_path.unlink(missing_ok=True)
        gc.callbacks.append(self._on_gc)
        self._watchdog.start()

    def stop(self) -> None:
        self._stop.set()
        if self._on_gc in gc.callbacks:
            gc.callbacks.remove(self._on_gc)

    def _append_to_file(self, lines: list[str]) -> None:
        with self._write_lock, self.output_path.open("a") as output:
            output.write("\n".join(lines) + "\n")

    # --- stall watchdog ---------------------------------------------------------------------------

    def _watch(self) -> None:
        while not self._stop.wait(1.0):
            try:
                self.check_for_stall()
            except Exception as error:
                # The watchdog has to outlive whatever a test leaves behind.
                self._append_to_file([f"Stall check failed: {error!r}"])

    def check_for_stall(self) -> None:
        if (current := self._current) is None:
            return
        test, phase, started = current
        elapsed = _clock() - started
        if self._dumps_for_current >= MAX_DUMPS_PER_TEST:
            return
        if elapsed < self.stall_after * (self._dumps_for_current + 1):
            return
        self._dumps_for_current += 1
        stall = Stall(
            test=test,
            phase=phase,
            seconds=round(elapsed, 1),
            threads=_render_thread_stacks(),
            pools=_render_pool_statuses(),
        )
        self.report.stalls.append(stall)
        self._append_to_file(_render_stall(stall))

    # --- garbage collection timing ----------------------------------------------------------------

    def _on_gc(self, phase: str, info: dict[str, int]) -> None:
        if phase == "start":
            self._collection_started = _clock()
            return
        if self._measuring:
            return
        seconds = _clock() - self._collection_started
        self._module_slowest_collection = max(self._module_slowest_collection, seconds)
        kept = self.report.slow_collections
        # Young-generation collections run thousands of times a second: keep this path allocation-free.
        if len(kept) >= SLOWEST_COLLECTIONS_KEPT and seconds <= kept[-1].seconds:
            return
        current = self._current
        self.report.add_slow_collection(
            SlowCollection(
                seconds=round(seconds, 3),
                generation=info.get("generation", -1),
                collected=info.get("collected", 0),
                test=f"{current[0]} ({current[1]})" if current else "<between tests>",
            )
        )

    # --- per-module growth and leak root paths ----------------------------------------------------

    @staticmethod
    def _collect() -> list[Any]:
        gc.collect()
        return gc.get_objects()

    def _resolve_tracked_types(self) -> dict[str, type]:
        resolved = {}
        for dotted_path in self.tracked_types:
            module_name, _, class_name = dotted_path.rpartition(".")
            # Only types already imported: importing one here would add to what is being measured.
            if (module := sys.modules.get(module_name)) is not None and isinstance(
                cls := getattr(module, class_name, None), type
            ):
                resolved[dotted_path] = cls
        return resolved

    def _find_tracked(self, objects: list[Any]) -> dict[str, list[Any]]:
        tracked = self._resolve_tracked_types()
        found: dict[str, list[Any]] = {name: [] for name in tracked}
        classes = tuple(tracked.values())
        if not classes:
            return found
        for obj in objects:
            obj_type = type(obj)
            if issubclass(obj_type, classes):
                for name, cls in tracked.items():
                    if issubclass(obj_type, cls):
                        found[name].append(obj)
        return found

    def _is_known(self, obj: Any) -> bool:
        """Whether ``obj`` was alive at the last measurement, by identity rather than equality."""
        if id(obj) not in self._known:
            return False
        ref = self._known[id(obj)]
        # Without a weak reference the id cannot be checked; it was alive at the last measurement, and
        # an id is reused only after its object is freed, so a mistake needs both within one module.
        return ref is None or ref() is obj

    def _remember_alive(self, tracked: dict[str, list[Any]]) -> None:
        known: dict[int, weakref.ref[Any] | None] = {}
        for instances in tracked.values():
            for instance in instances:
                try:
                    known[id(instance)] = weakref.ref(instance)
                except TypeError:
                    known[id(instance)] = None
        self._known = known

    @staticmethod
    def _count_types(objects: list[Any]) -> Counter[str]:
        counts: Counter[str] = Counter()
        for cls, count in Counter(map(type, objects)).items():
            counts[get_type_name(cls)] += count
        return counts

    @staticmethod
    def _count_threads() -> Counter[str]:
        return Counter(normalize_thread_name(thread.name) for thread in threading.enumerate())

    def take_baseline(self) -> None:
        # Collections that measuring itself causes, including during the path search, are not the tests'.
        self._measuring = True
        try:
            self._take_baseline()
        finally:
            self._measuring = False

    def measure_module(self, module: str) -> None:
        self._measuring = True
        try:
            self._measure_module(module)
        finally:
            self._measuring = False

    def _take_baseline(self) -> None:
        objects = self._collect()
        self._objects_before = len(objects)
        self._types_before = self._count_types(objects)
        self._threads_before = self._count_threads()
        tracked = self._find_tracked(objects)
        del objects
        self._tracked_before = {name: len(instances) for name, instances in tracked.items()}
        self._remember_alive(tracked)
        self._baseline_taken = True
        self._module_slowest_collection = 0.0

    def _measure_module(self, module: str) -> None:
        objects = self._collect()
        objects_after = len(objects)
        types_after = self._count_types(objects)
        tracked = self._find_tracked(objects)
        del objects
        threads_after = self._count_threads()
        tracked_after = {name: len(instances) for name, instances in tracked.items()}
        growth = ModuleGrowth(
            module=module,
            objects_after=objects_after,
            objects_delta=objects_after - self._objects_before,
            threads_after=sum(threads_after.values()),
            new_threads=dict(sorted((threads_after - self._threads_before).items())),
            tracked_after=tracked_after,
            tracked_delta={
                name: count - self._tracked_before.get(name, 0)
                for name, count in sorted(tracked_after.items())
            },
            slowest_collection=round(self._module_slowest_collection, 3),
            top_types=sorted((types_after - self._types_before).items(), key=lambda t: (-t[1], t[0]))[
                :TOP_TYPES_PER_MODULE
            ],
        )
        for name, instances in sorted(tracked.items()):
            new_instances = [instance for instance in instances if not self._is_known(instance)]
            if not new_instances:
                continue
            paths, unreachable = find_root_paths(new_instances[:MAX_PATH_TARGETS_PER_TYPE])
            counted = Counter(paths)
            if unreachable:
                counted["<not reachable from any module: held by a thread's frames or by C code>"] = (
                    unreachable
                )
            growth.leak_paths[name] = dict(sorted(counted.items(), key=lambda p: (-p[1], p[0])))
            del new_instances
        self._remember_alive(tracked)
        del tracked
        self.report.modules[module] = growth
        # Written now, so a run that a leak gets killed still leaves what it measured.
        self._append_to_file(["MEASURED:", *_render_growth(growth), *_render_leak_paths(growth)])
        self._objects_before = objects_after
        self._types_before = types_after
        self._threads_before = threads_after
        self._tracked_before = tracked_after
        self._module_slowest_collection = 0.0

    # --- pytest hooks -------------------------------------------------------------------------------

    # The outermost wrapper, so a module is measured after pytest dropped the last test's fixture values.
    @pytest.hookimpl(hookwrapper=True, tryfirst=True)
    def pytest_runtest_protocol(self, item: pytest.Item, nextitem: pytest.Item | None):
        if not self._baseline_taken:
            self.take_baseline()
        self._dumps_for_current = 0
        self._current = (item.nodeid, "setup", _clock())
        yield
        self._current = None
        module = item.nodeid.split("::")[0]
        if nextitem is None or nextitem.nodeid.split("::")[0] != module:
            self.measure_module(module)

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_call(self, item: pytest.Item):
        if self._current is not None:
            self._current = (item.nodeid, "call", self._current[2])
        yield

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_teardown(self, item: pytest.Item, nextitem: pytest.Item | None):
        if self._current is not None:
            self._current = (item.nodeid, "teardown", self._current[2])
        yield

    @pytest.hookimpl(trylast=True)
    def pytest_sessionfinish(self, session: pytest.Session, exitstatus: int):
        self.stop()
        if self.is_worker and hasattr(session.config, "workeroutput"):
            session.config.workeroutput[WORKER_OUTPUT_KEY] = self.report.to_json()

    @pytest.hookimpl(optionalhook=True)
    def pytest_testnodedown(self, node, error):
        if serialized := getattr(node, "workeroutput", {}).get(WORKER_OUTPUT_KEY):
            self.report.merge(Report.from_json(serialized))

    def pytest_terminal_summary(self, terminalreporter, exitstatus: int, config: pytest.Config):
        if self.is_worker:
            return
        self._append_to_file(render_report(self.report, limit=None))
        terminalreporter.section("Test stall diagnostics", yellow=True, bold=True)
        for line in render_report(self.report, limit=TERMINAL_MODULES_SHOWN):
            terminalreporter.write_line(line)
        terminalreporter.write_line(f"Full report: {self.output_path}")


def _render_stall(stall: Stall) -> list[str]:
    lines = [f"STALL: {stall.test} still in {stall.phase} after {stall.seconds:.0f} s"]
    lines.extend(f"  Connection pool {status}" for status in stall.pools)
    for stack in stall.threads:
        lines.extend(f"  {line}" for line in stack.rstrip("\n").splitlines())
    return lines


def _render_growth(growth: ModuleGrowth) -> list[str]:
    tracked = ", ".join(
        f"{name.rpartition('.')[2]} {growth.tracked_after.get(name, 0)} ({delta:+d})"
        for name, delta in growth.tracked_delta.items()
    )
    lines = [
        f"  {growth.objects_delta:+12,d}  {growth.module}  objects {growth.objects_after:,}  "
        f"threads {growth.threads_after}  slowest collection {growth.slowest_collection:.3f} s"
        + (f"  {tracked}" if tracked else "")
    ]
    if growth.top_types:
        lines.append("      grew: " + ", ".join(f"{name} {count:+,d}" for name, count in growth.top_types))
    if growth.new_threads:
        lines.append(
            "      new threads: "
            + ", ".join(f"{name} x{count}" for name, count in growth.new_threads.items())
        )
    return lines


def _render_leak_paths(growth: ModuleGrowth) -> list[str]:
    lines = []
    for type_name, paths in growth.leak_paths.items():
        lines.append(f"  {growth.module}: {type_name}")
        lines.extend(f"    {count}x {path}" for path, count in paths.items())
    return lines


def render_report(report: Report, limit: int | None) -> list[str]:
    """Render the report; ``limit`` caps the modules listed and leaves out the stacks of stalled tests."""
    lines = [f"Stalled tests: {len(report.stalls)}"]
    for stall in report.stalls:
        if limit is None:
            lines.extend(_render_stall(stall))
        else:
            lines.append(f"  {stall.test} still in {stall.phase} after {stall.seconds:.0f} s")
    lines.append("Slowest garbage collections:")
    lines.extend(
        f"  {c.seconds:7.3f} s  generation {c.generation}  collected {c.collected:,}  during {c.test}"
        for c in report.slow_collections
    )
    modules = sorted(report.modules.values(), key=lambda m: (-m.objects_delta, m.module))
    shown = modules if limit is None else modules[:limit]
    lines.append(f"Test modules by objects left behind ({len(shown)} of {len(modules)}):")
    for growth in shown:
        lines.extend(_render_growth(growth))
    lines.append("Leak root paths (new instances of tracked types that survived the module):")
    for growth in sorted(report.modules.values(), key=lambda m: m.module):
        lines.extend(_render_leak_paths(growth))
    return lines
