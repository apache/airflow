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
from __future__ import annotations

import gc
import sys
import threading
import time
import types
from typing import Any
from unittest import mock

import pytest

from tests_common._internals import stall_diagnostics
from tests_common._internals.stall_diagnostics import (
    SLOWEST_COLLECTIONS_KEPT,
    ModuleGrowth,
    Report,
    SlowCollection,
    StallDiagnosticsPlugin,
    find_root_paths,
    is_enabled,
    normalize_thread_name,
    render_report,
)

LEAKY_MODULE = "stall_diagnostics_leaky_module"


class Leaky:
    """A class that tests hold on to from a module's globals, as a leaking cache would."""


class EqualLeaky(Leaky):
    """Instances that compare equal by value, so only identity tells a new one from an old one."""

    def __eq__(self, other):
        return isinstance(other, EqualLeaky)

    def __hash__(self):
        return 0


class ExplodingProxy:
    """An object whose attribute lookups raise, as a misbehaving proxy or mock can."""

    def __getattribute__(self, name):
        raise RuntimeError(f"no {name}")


@pytest.fixture
def leaky_module(monkeypatch):
    module = types.ModuleType(LEAKY_MODULE)
    module.Leaky = Leaky
    module.held = []
    monkeypatch.setitem(sys.modules, LEAKY_MODULE, module)
    return module


@pytest.fixture
def plugin(tmp_path):
    diagnostics = StallDiagnosticsPlugin(
        output_path=tmp_path / "test-stalls.txt",
        stall_after=10.0,
        tracked_types=(f"{LEAKY_MODULE}.Leaky",),
    )
    diagnostics.output_path.write_text("")
    return diagnostics


def _growth(module: str, objects_delta: int, **overrides) -> ModuleGrowth:
    values: dict[str, Any] = {
        "module": module,
        "objects_after": 1_000 + objects_delta,
        "objects_delta": objects_delta,
        "threads_after": 1,
        "new_threads": {},
        "tracked_after": {},
        "tracked_delta": {},
        "slowest_collection": 0.1,
        "top_types": [],
    }
    values.update(overrides)
    return ModuleGrowth(**values)


@pytest.mark.parametrize(
    ("option", "env", "expected"),
    [
        pytest.param(False, {}, False, id="off-by-default"),
        pytest.param(True, {}, True, id="option"),
        pytest.param(False, {"DIAGNOSE_TEST_STALLS": "true"}, True, id="env"),
        pytest.param(False, {"DIAGNOSE_TEST_STALLS": "false"}, False, id="env-false"),
    ],
)
def test_is_enabled(option, env, expected):
    assert is_enabled(option, env) is expected


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("Thread-12 (serve_forever)", "Thread-N (serve_forever)"),
        ("ThreadPoolExecutor-3_0", "ThreadPoolExecutor-N_N"),
        ("MainThread", "MainThread"),
    ],
)
def test_normalize_thread_name_groups_threads_started_by_the_same_code(name, expected):
    assert normalize_thread_name(name) == expected


def test_find_root_paths_names_the_module_global_that_holds_the_object(leaky_module):
    leaky_module.held.append({"app": Leaky()})

    paths, unreachable = find_root_paths([leaky_module.held[0]["app"]])

    assert paths == [f"module {LEAKY_MODULE} -> ['held'] -> [list item] -> ['app']"]
    assert unreachable == 0


def test_find_root_paths_counts_objects_that_no_module_reaches():
    held_only_by_this_frame = Leaky()

    paths, unreachable = find_root_paths([held_only_by_this_frame])

    assert paths == []
    assert unreachable == 1


def test_measure_module_reports_what_the_module_left_behind(plugin, leaky_module):
    plugin.take_baseline()
    leaky_module.held.extend([Leaky(), Leaky()])

    plugin.measure_module("tests/test_leaky.py")

    growth = plugin.report.modules["tests/test_leaky.py"]
    assert growth.objects_delta >= 2
    written = plugin.output_path.read_text()
    assert "tests/test_leaky.py" in written
    assert f"2x module {LEAKY_MODULE} -> ['held'] -> [list item]" in written
    assert growth.tracked_delta == {f"{LEAKY_MODULE}.Leaky": 2}
    assert growth.leak_paths == {
        f"{LEAKY_MODULE}.Leaky": {f"module {LEAKY_MODULE} -> ['held'] -> [list item]": 2}
    }


def test_find_root_paths_finds_a_target_that_hangs_off_another_target(leaky_module):
    parent = Leaky()
    parent.mounted = Leaky()
    leaky_module.held.append(parent)

    paths, unreachable = find_root_paths([parent, parent.mounted])

    assert paths == [
        f"module {LEAKY_MODULE} -> ['held'] -> [list item]",
        f"module {LEAKY_MODULE} -> ['held'] -> [list item] -> <{Leaky.__module__}.Leaky>.mounted",
    ]
    assert unreachable == 0


def test_measure_module_tells_new_instances_from_old_ones_by_identity(plugin, leaky_module):
    leaky_module.held.append(EqualLeaky())
    plugin.take_baseline()
    leaky_module.held.append(EqualLeaky())

    plugin.measure_module("tests/test_equal.py")

    assert plugin.report.modules["tests/test_equal.py"].leak_paths == {
        f"{LEAKY_MODULE}.Leaky": {f"module {LEAKY_MODULE} -> ['held'] -> [list item]": 1}
    }


def test_measure_module_survives_objects_whose_attribute_lookups_raise(plugin, leaky_module):
    leaky_module.held.append(ExplodingProxy())
    plugin.take_baseline()
    leaky_module.held.extend([ExplodingProxy(), Leaky()])

    plugin.measure_module("tests/test_proxy.py")

    assert plugin.report.modules["tests/test_proxy.py"].tracked_delta == {f"{LEAKY_MODULE}.Leaky": 1}


def test_measure_module_leaves_out_collections_during_its_path_search(plugin, leaky_module):
    plugin.take_baseline()
    leaky_module.held.append(Leaky())
    real_find_root_paths = stall_diagnostics.find_root_paths

    def find_root_paths_that_triggers_a_collection(targets):
        gc.collect()
        return real_find_root_paths(targets)

    gc.callbacks.append(plugin._on_gc)
    try:
        with mock.patch.object(
            stall_diagnostics,
            "find_root_paths",
            autospec=True,
            side_effect=find_root_paths_that_triggers_a_collection,
        ):
            plugin.measure_module("tests/test_leaky.py")
    finally:
        gc.callbacks.remove(plugin._on_gc)

    assert plugin.report.slow_collections == []


def test_measure_module_looks_only_for_paths_of_instances_it_has_not_seen(plugin, leaky_module):
    leaky_module.held.append(Leaky())
    plugin.take_baseline()

    plugin.measure_module("tests/test_clean.py")

    growth = plugin.report.modules["tests/test_clean.py"]
    assert growth.tracked_delta == {f"{LEAKY_MODULE}.Leaky": 0}
    assert growth.leak_paths == {}


def test_check_for_stall_dumps_the_threads_each_time_the_test_runs_another_threshold(plugin):
    plugin._current = ("tests/test_slow.py::test_slow", "call", time.monotonic() - 25)

    # The watchdog dumps from its own thread and leaves itself out of the dump.
    for _ in range(3):
        watchdog = threading.Thread(target=plugin.check_for_stall)
        watchdog.start()
        watchdog.join()

    assert [(s.test, s.phase) for s in plugin.report.stalls] == [
        ("tests/test_slow.py::test_slow", "call"),
        ("tests/test_slow.py::test_slow", "call"),
    ]
    assert plugin.report.stalls[0].threads[0].startswith("Thread 'MainThread':")
    dump = plugin.output_path.read_text()
    assert "STALL: tests/test_slow.py::test_slow still in call after 25 s" in dump
    assert "test_check_for_stall_dumps_the_threads_each_time_the_test_runs_another_threshold" in dump


@mock.patch("time.monotonic", autospec=True, side_effect=[0.0])
def test_stall_checks_ignore_tests_that_patch_the_clock(mock_monotonic, plugin):
    plugin._current = ("tests/test_clock.py::test_clock", "call", stall_diagnostics._clock())

    plugin.check_for_stall()

    assert plugin.report.stalls == []
    mock_monotonic.assert_not_called()


def test_check_for_stall_ignores_a_test_below_the_threshold(plugin):
    plugin._current = ("tests/test_fast.py::test_fast", "call", time.monotonic())

    plugin.check_for_stall()

    assert plugin.report.stalls == []


@mock.patch.object(stall_diagnostics, "_clock", autospec=True)
def test_on_gc_keeps_the_slowest_collections_with_the_test_that_ran_them(mock_clock, plugin):
    durations = [0.1 * n for n in range(1, SLOWEST_COLLECTIONS_KEPT + 3)]
    plugin._current = ("tests/test_gc.py::test_gc", "call", 0.0)
    for duration in durations:
        mock_clock.side_effect = [100.0, 100.0 + duration]
        plugin._on_gc("start", {"generation": 2, "collected": 0})
        plugin._on_gc("stop", {"generation": 2, "collected": 7})

    kept = plugin.report.slow_collections
    assert [c.seconds for c in kept] == [round(d, 3) for d in sorted(durations, reverse=True)][
        :SLOWEST_COLLECTIONS_KEPT
    ]
    assert kept[0].test == "tests/test_gc.py::test_gc (call)"
    assert kept[0].collected == 7


@mock.patch.object(stall_diagnostics, "_clock", autospec=True)
def test_on_gc_leaves_out_the_collections_it_runs_itself(mock_clock, plugin):
    mock_clock.side_effect = [100.0, 105.0]
    plugin._measuring = True

    plugin._on_gc("start", {"generation": 2, "collected": 0})
    plugin._on_gc("stop", {"generation": 2, "collected": 0})

    assert plugin.report.slow_collections == []


def test_worker_writes_its_own_file(tmp_path):
    diagnostics = StallDiagnosticsPlugin(output_path=tmp_path / "test-stalls.txt", worker_id="gw1")

    assert diagnostics.output_path == tmp_path / "test-stalls-gw1.txt"


def test_merge_adds_up_a_module_that_several_workers_ran():
    first = Report(
        modules={
            "tests/test_a.py": _growth(
                "tests/test_a.py",
                100,
                tracked_delta={"App": 1},
                top_types=[("builtins.dict", 60)],
                leak_paths={"App": {"module m -> ['cache']": 1}},
            )
        },
        slow_collections=[SlowCollection(seconds=0.5, generation=2, collected=1, test="a")],
    )
    second = Report(
        modules={
            "tests/test_a.py": _growth(
                "tests/test_a.py",
                50,
                tracked_delta={"App": 2},
                top_types=[("builtins.dict", 10), ("builtins.list", 30)],
                leak_paths={"App": {"module m -> ['cache']": 2}},
            ),
            "tests/test_b.py": _growth("tests/test_b.py", 7),
        },
        slow_collections=[SlowCollection(seconds=0.9, generation=2, collected=1, test="b")],
    )

    first.merge(Report.from_json(second.to_json()))

    merged = first.modules["tests/test_a.py"]
    assert merged.objects_delta == 150
    assert merged.tracked_delta == {"App": 3}
    assert merged.top_types == [("builtins.dict", 70), ("builtins.list", 30)]
    assert merged.leak_paths == {"App": {"module m -> ['cache']": 3}}
    assert first.modules["tests/test_b.py"].objects_delta == 7
    assert [c.test for c in first.slow_collections] == ["b", "a"]


def test_render_report_lists_the_modules_that_left_most_behind_first():
    report = Report(
        modules={
            "tests/test_small.py": _growth("tests/test_small.py", 10),
            "tests/test_big.py": _growth("tests/test_big.py", 5_000),
            "tests/test_middle.py": _growth("tests/test_middle.py", 300),
        }
    )

    lines = render_report(report, limit=2)

    modules_header = lines.index("Test modules by objects left behind (2 of 3):")
    assert "tests/test_big.py" in lines[modules_header + 1]
    assert "tests/test_middle.py" in lines[modules_header + 2]
    assert not any("tests/test_small.py" in line for line in lines)
