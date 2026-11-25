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

import hashlib
import json
import logging
import os
import subprocess
import sys
import threading
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, patch

import pytest
from task_sdk.definitions.conftest import make_xcom_arg

from airflow.sdk import BaseOperator
from airflow.sdk.bases.xcom import XComIterable
from airflow.sdk.definitions._internal.fingerprint import InputFingerprint, to_canonical_json
from airflow.sdk.definitions.xcom_arg import PlainXComArg, _ConcatResult, _MapResult, _ZipResult
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.sdk.serde import serialize


def fingerprint_of(mapped_kwargs) -> str | None:
    """The fingerprint of an index whose operator takes no partial kwarg from an upstream."""
    return build_fingerprint({}).compute(mapped_kwargs, Mock(spec=BaseOperator))


def build_fingerprint(partial_kwargs: dict[str, Any] | None = None, **kwargs) -> InputFingerprint:
    """The input fingerprint of one run: by default of an operator whose ``arg2`` comes from an upstream."""
    kwargs.setdefault("stop_requested", lambda: False)
    kwargs.setdefault("log", Mock(spec=logging.Logger))
    return InputFingerprint(
        {"arg2": make_xcom_arg(None)} if partial_kwargs is None else partial_kwargs, **kwargs
    )


class TestInputFingerprint:
    def test_fingerprint(self):
        """The digest follows the content, not the key order, and gives up on what serde cannot serialize."""
        assert fingerprint_of({"a": 1, "b": [1, 2]}) == fingerprint_of({"b": [1, 2], "a": 1})
        assert fingerprint_of({"a": 1}) != fingerprint_of({"a": 2})
        assert fingerprint_of({"a": object()}) is None

    def test_fingerprint_of_a_set_is_the_same_in_every_process(self):
        """
        serde writes a set's members in iteration order, which for strings follows the hash seed: a
        retry on a restarted worker must still digest the same input to the same fingerprint.
        """
        script = (
            "from airflow.sdk.definitions._internal.fingerprint import InputFingerprint\n"
            "fingerprint = InputFingerprint({}, stop_requested=lambda: False, log=None)\n"
            "print(fingerprint.compute({'tags': {'alpha', 'beta', 'gamma', 'delta'}, "
            "'nested': [frozenset({'x', 'y', 'z'})]}, None))\n"
        )
        digests = {
            subprocess.run(
                [sys.executable, "-c", script],
                env={**os.environ, "PYTHONHASHSEED": seed},
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
            for seed in ("1", "2", "3")
        }

        assert len(digests) == 1
        assert digests.pop() == fingerprint_of(
            {"tags": {"delta", "gamma", "beta", "alpha"}, "nested": [frozenset({"z", "y", "x"})]}
        )

    def test_canonical_json_of_a_value_without_a_set_is_serdes_own(self):
        """Only sets are reordered, so a checkpoint written before keeps its fingerprint."""
        value = {"b": [3, 1, 2], "a": ("x", {"k": None}), "c": "text"}

        assert to_canonical_json(value) == json.dumps(serialize(value), sort_keys=True)

    def test_upstream_inputs_are_serialized_and_hashed_once_per_run(self):
        """
        The partial kwargs from an upstream are the same for every index: they are serialized once and
        hashed once, so what is hashed does not grow with the number of indexes times their size.
        """
        rendered = SimpleNamespace(arg2="x" * 100_000)
        fingerprint = build_fingerprint()
        hashed = []
        sha256 = hashlib.sha256

        class CountingSha256:
            def __init__(self, data=b""):
                self._digest = sha256(data)
                hashed.append(len(data))

            def update(self, data):
                hashed.append(len(data))
                self._digest.update(data)

            def copy(self):
                clone = CountingSha256.__new__(CountingSha256)
                clone._digest = self._digest.copy()
                return clone

            def hexdigest(self):
                return self._digest.hexdigest()

        with (
            patch(
                "airflow.sdk.definitions._internal.fingerprint.to_canonical_json",
                autospec=True,
                wraps=to_canonical_json,
            ) as canonical,
            patch("airflow.sdk.definitions._internal.fingerprint.hashlib.sha256", CountingSha256),
        ):
            digests = [fingerprint.compute({"arg1": index}, rendered) for index in range(50)]

        assert sum("arg2" in call.args[0] for call in canonical.call_args_list) == 1
        assert sum(hashed) < 2 * 100_000
        assert len(set(digests)) == 50

    def test_fingerprint_follows_the_upstream_inputs(self):
        """Other upstream inputs give another fingerprint; none leaves the input's own digest as it was."""

        def with_upstream(value):
            return build_fingerprint().compute({"arg1": 1}, SimpleNamespace(arg2=value))

        own = fingerprint_of({"arg1": 1})

        assert with_upstream([1]) != own
        assert with_upstream([1]) != with_upstream([2])
        assert with_upstream(object()) is None

    def test_an_upstream_input_serde_cannot_serialize_leaves_no_fingerprint(self):
        """Like an input of its own serde refuses, its checkpoint can then not be matched to it."""
        rendered = SimpleNamespace(arg2=object())
        fingerprint = build_fingerprint()

        assert fingerprint.upstream_inputs.start_digest(rendered) is None
        assert fingerprint.compute({"arg1": "a"}, rendered) is None


class TestUpstreamInputs:
    """The ``.partial()`` kwargs an upstream provides, as the fingerprint of a run reads them."""

    @staticmethod
    def _recorded_for(rendered_value, **kwargs):
        """What the fingerprint records for a partial kwarg from upstream that rendered to ``rendered_value``."""
        return build_fingerprint(**kwargs).upstream_inputs.collect(SimpleNamespace(arg2=rendered_value))[
            "arg2"
        ]

    def test_partial_inputs_from_upstream_are_read_from_the_rendered_operator(self):
        upstream = make_xcom_arg(None)
        rendered = SimpleNamespace(
            arg2="rendered-arg2",
            op_kwargs={"y": "rendered-y", "z": 1, "cfg": {"x": "rendered-x", "when": 3}},
            op_args=["rendered-0", 1, ("rendered-2-0",)],
            retries=2,
        )
        partial_kwargs = {
            "arg2": upstream,
            "op_kwargs": {"y": upstream, "z": 1, "cfg": {"x": upstream, "when": "{{ ti.try_number }}"}},
            "op_args": [upstream, 1, (upstream,)],
            "retries": 2,
        }

        inputs = build_fingerprint(partial_kwargs).upstream_inputs.collect(rendered)

        assert inputs == {
            "arg2": "rendered-arg2",
            "op_kwargs.y": "rendered-y",
            "op_kwargs.cfg.x": "rendered-x",
            "op_args[0]": "rendered-0",
            "op_args[2][0]": "rendered-2-0",
        }

    @pytest.mark.parametrize(
        "lazy",
        [
            pytest.param(XComIterable(task_id="upstream", dag_id="d", run_id="r", length=2), id="iterated"),
            pytest.param(
                LazyXComSequence(xcom_arg=Mock(spec=PlainXComArg), ti=Mock(spec=RuntimeTaskInstance)),
                id="mapped",
            ),
        ],
    )
    def test_a_lazy_upstream_value_is_read_once_per_run_and_digested_by_its_items(self, lazy):
        """Every index of a run gets the digest the first one took; another run reads the upstream again."""
        reads = []
        items = [[1, 2]]

        def read_item(self, index):
            if index == 0:
                reads.append(1)
            return items[0][index]

        rendered = SimpleNamespace(arg2=lazy)

        with (
            patch.object(type(lazy), "__getitem__", read_item),
            patch.object(type(lazy), "__len__", lambda self: len(items[0])),
        ):
            fingerprint = build_fingerprint()
            first_run = [fingerprint.upstream_inputs.collect(rendered)["arg2"] for _ in range(3)]
            items[0] = [1, 3]
            second_run = build_fingerprint().upstream_inputs.collect(rendered)["arg2"]

        assert len(reads) == 2
        assert len(set(first_run)) == 1
        assert isinstance(first_run[0], str)
        assert second_run != first_run[0]

    COMPOSITIONS = {
        "map": lambda upstream: _MapResult(upstream, [lambda item: item * 10]),
        "zip": lambda upstream: _ZipResult([upstream, ["x", "y"]]),
        "concat": lambda upstream: _ConcatResult([upstream, ["x"]]),
    }

    @pytest.mark.parametrize("compose", COMPOSITIONS.values(), ids=COMPOSITIONS.keys())
    def test_an_upstream_behind_map_zip_or_concat_counts_by_its_items(self, compose):
        """
        ``.map()``, ``.zip()`` and ``.concat()`` render to a sequence around the iterated upstream's
        ``XComIterable``: its items make the digest, not its handle, which stays the same after a clear.
        """
        first, cleared, unchanged = (
            XComIterable(task_id="upstream", dag_id="test_dag", run_id="run", length=2) for _ in range(3)
        )
        items = {id(first): [1, 2], id(cleared): [1, 3], id(unchanged): [1, 2]}

        def upstream_item(self, index):
            return items[id(self)][index]

        with patch.object(XComIterable, "__getitem__", upstream_item):
            digests = [self._recorded_for(compose(upstream)) for upstream in (first, cleared, unchanged)]

        assert all(isinstance(digest, str) for digest in digests)
        assert digests[0] != digests[1]
        assert digests[0] == digests[2]

    @pytest.mark.parametrize(
        ("killed_while_reading", "expected_reads"),
        [(None, []), (1, [0, 1])],
        ids=["killed-before-the-digest", "killed-while-reading-an-item"],
    )
    def test_a_kill_ends_the_read_of_a_lazy_upstream_before_the_next_item(
        self, killed_while_reading, expected_reads
    ):
        """A kill stops the digest of a large upstream at the next item, and the value gets no digest."""
        killed = threading.Event()
        upstream = XComIterable(task_id="upstream", dag_id="test_dag", run_id="run", length=100)
        reads = []

        def read_item(self, index):
            reads.append(index)
            if index == killed_while_reading:
                killed.set()
            return index

        if killed_while_reading is None:
            killed.set()
        with patch.object(XComIterable, "__getitem__", read_item):
            recorded = self._recorded_for(upstream, stop_requested=killed.is_set)

        assert recorded is None
        assert reads == expected_reads

    def test_an_unreadable_item_count_is_asked_once_per_run_and_matches_no_other_run(self):
        """
        The count of a lazy upstream that cannot be read fails no indexed task. Nothing of that upstream
        is known, so its digest is the run's own: every index of the run gets the same one, the count
        is asked once, and another attempt gets another digest, so its indexed tasks run again rather
        than replay a result computed from another upstream value.
        """
        upstream = LazyXComSequence(xcom_arg=Mock(spec=PlainXComArg), ti=Mock(spec=RuntimeTaskInstance))
        counts = []

        def count(self):
            counts.append(1)
            raise RuntimeError("count request failed")

        with patch.object(LazyXComSequence, "__len__", count):
            fingerprint = build_fingerprint()
            recorded = [
                fingerprint.upstream_inputs.collect(SimpleNamespace(arg2=upstream))["arg2"] for _ in range(3)
            ]
            retry = self._recorded_for(upstream)

        assert isinstance(recorded[0], str)
        assert len(set(recorded)) == 1
        assert counts == [1, 1]
        assert retry != recorded[0]

    def test_a_map_callable_raising_for_one_item_still_counts_the_other_items(self):
        """
        The indexed tasks may never read that item, so its failure is not theirs: it counts as unreadable,
        and the other items still decide the digest, with a warning naming the upstream.
        """

        def refuse_two(item):
            if item == 2:
                raise ValueError("cannot map 2")
            return item

        log = Mock(spec=logging.Logger)
        digest = self._recorded_for(_MapResult([1, 2], [refuse_two]), log=log)

        assert isinstance(digest, str)
        assert self._recorded_for(_MapResult([1, 2], [refuse_two])) == digest
        assert self._recorded_for(_MapResult([3, 2], [refuse_two])) != digest
        log.warning.assert_called_once()
        assert log.warning.call_args.args[1:] == (1, 2, "arg2", 1)
