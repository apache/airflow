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

import datetime
import functools
import itertools
import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest
import requests
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from airflow._shared.timezones import timezone
from airflow.jobs.job import Job, JobState
from airflow.logging.remote import RemoteLogIO
from airflow.models.callback import Callback
from airflow.models.taskinstance import TaskInstance
from airflow.models.trigger import Trigger, TriggerKind
from airflow.utils.log import trigger_log_reader
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.trigger_log import (
    get_trigger_log_dir,
    get_trigger_log_rotated_mark_path,
    get_trigger_log_rotated_path,
)
from airflow.utils.log.trigger_log_reader import (
    _get_jobs_on_live_hosts,
    _get_served_jobs,
    _get_triggerer_job_ends,
    _get_triggerer_job_ids,
    read_trigger_logs,
    read_trigger_logs_since,
    read_trigger_logs_with_cursor,
)

from tests_common.test_utils.config import conf_vars

TRY_LOG = "dag_id=d/run_id=r/task_id=t/attempt=2.log"


def _line(second: int, event: str, trigger_id: int = 7) -> str:
    stamp = f"2026-10-21T12:00:{second:02d}Z"
    return json.dumps({"timestamp": stamp, "event": event, "level": "info", "trigger_id": trigger_id})


def _task_line(second: int, event: str) -> str:
    return json.dumps({"timestamp": f"2026-10-21T12:00:{second:02d}Z", "event": event, "ti_id": "ti"})


def _at(second):
    return datetime.datetime(2026, 10, 21, 12, 0, second, tzinfo=datetime.UTC)


def _dir(job_id: int | None = None, trigger_id: int = 7) -> str:
    return get_trigger_log_dir(trigger_id, job_id)


def _url(path: str) -> str:
    return f"http://trig-a:8794/log/{path}"


def _write(path, *lines):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{line}\n" for line in lines))


def _trigger(trigger_id, owner, kind=TriggerKind.ASSET_WATCHER, **attrs):
    """A trigger of ``kind`` on the live triggerer ``owner`` (job id, hostname), or on none."""
    trigger = mock.Mock(spec=Trigger, id=trigger_id, kind=kind, **attrs)
    trigger.triggerer_job = owner and mock.Mock(spec=Job, id=owner[0], hostname=owner[1], end_date=None)
    trigger.is_owner_alive.return_value = owner is not None
    return trigger


def _read(owner=None, tail_lines=10, trigger=None, read=read_trigger_logs):
    return read(trigger or _trigger(7, owner), tail_lines=tail_lines, session=mock.Mock(spec=Session))


def _events(messages):
    return [m.event for m in messages if not m.event.startswith("::")]


def _response(status_code, text, content_range=None, body=None):
    headers = {"content-range": content_range} if content_range else {}
    body = text.encode() if body is None else body
    response = mock.Mock(spec=requests.Response, status_code=status_code, text=text, headers=headers)
    response.iter_content.side_effect = lambda chunk_size: (
        body[i : i + chunk_size] for i in range(0, len(body), chunk_size)
    )
    return response


def _live(*lines):
    return _response(200, "".join(f"{line}\n" for line in lines))


def _remote(files, read=None):
    """Answer a remote path with the ``files`` (path: lines) it starts, in order, as a store lists them."""

    def stream(path):
        if read is not None:
            read.append(path)
        yield from files[path]

    def answer(prefix, tail_lines):
        paths = [path for path in files if path.startswith(prefix)]
        return [f"s3://b/{path}" for path in paths], [stream(path) for path in paths]

    return answer


@pytest.fixture
def base_log_folder(tmp_path):
    with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
        yield tmp_path


@pytest.fixture(autouse=True)
def triggerer_jobs():
    with mock.patch.object(
        trigger_log_reader, "_get_triggerer_job_ids", autospec=True, return_value=[]
    ) as jobs:
        yield jobs


@pytest.fixture(autouse=True)
def triggerer_job_ends():
    # No end known: the walk stops once it has tail_lines lines.
    with mock.patch.object(
        trigger_log_reader, "_get_triggerer_job_ends", autospec=True, return_value={}
    ) as ends:
        yield ends


@pytest.fixture(autouse=True)
def jobs_on_live_hosts():
    with mock.patch.object(
        trigger_log_reader, "_get_jobs_on_live_hosts", autospec=True, return_value={}
    ) as jobs:
        yield jobs


@pytest.fixture(autouse=True)
def log_servers_gone():
    with mock.patch.dict(trigger_log_reader._log_servers_gone, clear=True):
        yield


@pytest.fixture(autouse=True)
def served_files():
    with mock.patch.dict(trigger_log_reader._served_files, clear=True):
        yield trigger_log_reader._served_files


@pytest.fixture(autouse=True)
def served_jobs():
    with mock.patch.object(trigger_log_reader, "_get_served_jobs", autospec=True, return_value={}) as jobs:
        yield jobs


@pytest.fixture(autouse=True)
def late_unanswered():
    trigger_log_reader._late_unanswered.clear()
    yield trigger_log_reader._late_unanswered
    trigger_log_reader._late_unanswered.clear()


@pytest.fixture
def fetch():
    with mock.patch.object(trigger_log_reader, "fetch_logs_from_service", autospec=True) as fetch:
        yield fetch


@pytest.fixture
def no_remote():
    with mock.patch.object(
        trigger_log_reader, "_read_remote_streams", autospec=True, return_value=([], [])
    ) as remote:
        yield remote


@pytest.fixture
def task_trigger():
    ti = mock.Mock(spec=TaskInstance, id="ti", try_number=2)
    with (
        mock.patch.object(
            trigger_log_reader, "prepare_task_log_contexts", autospec=True, return_value={"ti": "ctx"}
        ),
        mock.patch.object(
            trigger_log_reader, "render_task_log_filename", autospec=True, return_value=TRY_LOG
        ),
    ):
        yield lambda owner: _trigger(5, owner, TriggerKind.TASK, task_instance=ti)


@pytest.mark.usefixtures("no_remote")
def test_merges_every_triggerers_local_files_in_time_order_and_tails(base_log_folder):
    _write(base_log_folder / f"{_dir(3)}/rotated/trigger.log", _line(1, "a1"), _line(3, "a3"))
    _write(base_log_folder / f"{_dir(3)}/trigger.log", _line(5, "a5"))
    _write(base_log_folder / f"{_dir(4)}/trigger.log", _line(2, "b2"), _line(4, "b4"), _line(6, "b6"))
    _write(base_log_folder / f"{_dir(4, trigger_id=70)}/trigger.log", _line(0, "another trigger"))

    messages = _read(None, 4)

    assert _events(messages) == ["a3", "b4", "a5", "b6"]
    assert messages[0].sources == [
        f"{_dir(4)}/trigger.log",
        f"{_dir(3)}/rotated/trigger.log",
        f"{_dir(3)}/trigger.log",
    ]


@pytest.mark.parametrize(
    ("head", "content_range"),
    [
        pytest.param("ial line\n", "bytes 9000-9999/10000", id="drops-the-partial-first-line"),
        pytest.param("", "bytes 0-99/100", id="keeps-the-first-line-of-a-range-from-the-start"),
    ],
)
@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_live_tail_asks_the_owner_for_a_range(fetch, head, content_range):
    fetch.return_value = _response(206, f"{head}{_line(1, 'x')}\n{_line(2, 'y')}\n", content_range)

    messages = _read((3, "trig-a"), 2)

    path = f"{_dir(3)}/trigger.log"
    assert fetch.call_args_list[0] == mock.call(
        _url(path), path, headers={"Range": "bytes=-4096"}, timeout=None
    )
    assert _events(messages) == ["x", "y"]
    assert messages[0].sources == [_url(f"{_dir(3)}/trigger.log")]


@pytest.mark.usefixtures("base_log_folder")
def test_a_live_log_server_that_stops_mid_body_is_a_source_note_not_an_error(fetch, no_remote):
    response = mock.Mock(spec=requests.Response, status_code=206, headers={"content-range": "bytes 0-99/100"})
    type(response).text = mock.PropertyMock(
        side_effect=requests.exceptions.ConnectionError("Read timed out.")
    )
    response.iter_content.side_effect = requests.exceptions.ConnectionError("Read timed out.")
    fetch.return_value = response
    no_remote.return_value = ([f"s3://b/{_dir(3)}/trigger.log"], [iter([_line(1, "stored")])])

    messages = _read((3, "trig-a"), 2)

    assert _events(messages)[:-1] == ["stored"]
    assert _events(messages)[-1].startswith("Could not read")
    assert any(s.startswith(f"Could not read {_url(f'{_dir(3)}/trigger.log')}") for s in messages[0].sources)


@pytest.mark.usefixtures("no_remote", "base_log_folder")
@conf_vars({("logging", "trigger_log_server_port"): None, ("logging", "triggerer_log_server_port"): "9002"})
def test_live_tail_uses_the_deprecated_port_option_as_task_logs_do(fetch):
    fetch.return_value = _live(_line(1, "x"))

    _read((3, "trig-a"), 1)

    assert fetch.call_args_list[0].args[0] == f"http://trig-a:9002/log/{_dir(3)}/trigger.log"


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_short_live_file_is_completed_from_the_owners_held_and_rotated_files(fetch):
    fetch.side_effect = [
        _live(_line(6, "new")),
        _live(_line(5, "held")),
        _response(206, f"tial\n{_line(3, 'old3')}\n{_line(4, 'old4')}\n", "bytes 10-99/100"),
    ]

    messages = _read((3, "trig-a"), 3)

    rotated = f"{_dir(3)}/rotated/trigger.log"
    assert fetch.call_args_list[2] == mock.call(
        _url(rotated), rotated, headers={"Range": "bytes=-2048"}, timeout=None
    )
    assert _events(messages) == ["old4", "held", "new"]
    assert messages[0].sources == [
        _url(f"{_dir(3)}/trigger.log"),
        _url(f"{_dir(3)}/trigger.held.log"),
        _url(rotated),
    ]


@pytest.mark.usefixtures("base_log_folder")
def test_a_full_read_asks_the_owner_for_the_parts_still_uploading(fetch, no_remote):
    no_remote.return_value = ([f"s3://b/{_dir(3)}/rotated/trigger.000004.log"], [iter([_line(1, "part 4")])])
    on_owner = {
        f"{_dir(3)}/trigger.log": _live(_line(3, "live")),
        f"{_dir(3)}/rotated/trigger.000005.log": _live(_line(2, "part 5, uploading")),
    }
    fetch.side_effect = lambda url, path, **_: on_owner.get(path, _response(404, ""))

    messages = _read((3, "trig-a"), 10)

    assert _events(messages) == ["part 4", "part 5, uploading", "live"]
    assert [c.args[1].removeprefix(f"{_dir(3)}/") for c in fetch.call_args_list] == [
        "trigger.log",
        "trigger.held.log",
        "rotated/trigger.log",
        "rotated/trigger.000005.log",
        "rotated/trigger.000006.log",
    ]
    # A part was on the owner: the store is not listed again.
    assert no_remote.call_count == 1


@pytest.mark.usefixtures("base_log_folder")
def test_a_short_full_read_lists_the_store_again_for_a_part_that_finished_uploading_meanwhile(
    fetch, no_remote
):
    part_4, part_5 = (
        f"s3://b/{_dir(3)}/rotated/trigger.000004.log",
        f"s3://b/{_dir(3)}/rotated/trigger.000005.log",
    )
    no_remote.side_effect = [
        ([part_4], [iter([_line(1, "part 4")])]),
        ([part_4, part_5], [iter([_line(1, "part 4")]), iter([_line(2, "part 5, stored meanwhile")])]),
    ]
    fetch.side_effect = lambda url, path, **_: (
        _live(_line(3, "live")) if path == f"{_dir(3)}/trigger.log" else _response(404, "")
    )

    messages = _read((3, "trig-a"), 10)

    assert _events(messages) == ["part 4", "part 5, stored meanwhile", "live"]
    assert no_remote.call_count == 2


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_no_rotated_file_on_the_owner_is_not_reported(fetch):
    fetch.side_effect = [_live(_line(5, "new")), _response(404, ""), _response(404, "")]

    messages = _read((3, "trig-a"), 3)

    assert _events(messages) == ["new"]
    assert messages[0].sources == [_url(f"{_dir(3)}/trigger.log")]


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_an_empty_live_file_is_not_an_error(fetch):
    fetch.side_effect = [_response(416, ""), _response(404, ""), _live(_line(1, "older"))]

    messages = _read((3, "trig-a"), 2)

    assert _events(messages) == ["older"]
    assert messages[0].sources == [_url(f"{_dir(3)}/trigger.log"), _url(f"{_dir(3)}/rotated/trigger.log")]


@pytest.mark.usefixtures("no_remote")
def test_an_unreachable_owner_is_reported_and_the_rest_still_read(fetch, base_log_folder):
    fetch.side_effect = ConnectionError("refused")
    _write(base_log_folder / f"{_dir(2)}/trigger.log", _line(1, "older"))

    messages = _read((3, "trig-a"))

    assert fetch.call_count == 1
    assert _events(messages)[:-1] == ["older"]
    assert _events(messages)[-1].startswith("Could not read")
    assert messages[0].sources[0] == f"Could not read {_url(f'{_dir(3)}/trigger.log')}: refused"


@pytest.mark.usefixtures("no_remote")
def test_a_log_server_that_refuses_the_read_is_reported(fetch, base_log_folder):
    # As when the triggerer's [api] secret_key is not the API server's.
    fetch.return_value = _response(403, "Forbidden")
    _write(base_log_folder / f"{_dir(2)}/trigger.log", _line(1, "older"))

    messages = _read((3, "trig-a"))

    assert fetch.call_count == 1
    assert _events(messages) == [
        "older",
        f"Could not read {_url(f'{_dir(3)}/trigger.log')}: the log server answered HTTP 403",
    ]


@pytest.mark.parametrize("kind", [TriggerKind.ASSET_WATCHER, TriggerKind.TASK, TriggerKind.CALLBACK])
@pytest.mark.usefixtures("no_remote", "base_log_folder")
@conf_vars({("triggerer", "triggerer_health_check_threshold"): "30"})
def test_a_late_triggerer_is_read_live_briefly_until_too_late_or_stopped(fetch, task_trigger, kind):
    context = {"dag_run": {"dag_run_id": "r"}}
    callback = mock.Mock(spec=Callback, id="0199", data={"dag_id": "d", "kwargs": {"context": context}})
    owner = (3, "trig-a")
    trigger = task_trigger(owner) if kind == TriggerKind.TASK else _trigger(7, owner, kind, callback=callback)
    trigger.is_owner_alive.return_value = False
    job = trigger.triggerer_job
    job.latest_heartbeat = timezone.utcnow() - datetime.timedelta(seconds=295)
    fetch.side_effect = served = [_live(_line(1, "still logging")), _response(404, ""), _response(404, "")]

    lines, cursor = _read(trigger=trigger, read=read_trigger_logs_with_cursor)
    job.latest_heartbeat -= datetime.timedelta(seconds=10)
    fetch.side_effect = served
    too_late = _read(trigger=trigger)
    job.latest_heartbeat, job.end_date = timezone.utcnow(), _at(2)

    assert (_events(lines), cursor) == (["still logging"], None)
    assert _events(too_late) == _events(_read(trigger=trigger)) == ["No logs found."]
    assert {c.kwargs.get("timeout") for c in fetch.call_args_list} == {trigger_log_reader.LATE_OWNER_TIMEOUT}


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_only_a_few_reads_wait_at_once_for_a_late_triggerer_that_does_not_answer(fetch):
    answer, asked = threading.Event(), threading.Semaphore(0)

    def log_server(url, *args, **kwargs):
        if url == f"http://trig-b:8794/log/{_dir(4, 8)}/trigger.log":
            return _live(_line(1, "trig-b answers"))
        if "trig-b" in url:
            return _response(404, "")
        asked.release()
        answer.wait(5)
        raise requests.exceptions.ReadTimeout("Read timed out")

    fetch.side_effect = log_server
    frozen, other = _trigger(7, (3, "trig-a")), _trigger(8, (4, "trig-b"))
    for trigger in (frozen, other):
        trigger.is_owner_alive.return_value = False
        trigger.triggerer_job.latest_heartbeat = timezone.utcnow() - datetime.timedelta(seconds=60)
    waiting = trigger_log_reader.LATE_OWNER_MAX_READS
    with ThreadPoolExecutor(waiting) as pool:
        held = [pool.submit(_read, trigger=frozen) for _ in range(waiting)]
        assert all(asked.acquire(timeout=5) for _ in range(waiting))
        turned_away = _read(trigger=frozen)
        other_late = _read(trigger=other)
        answer.set()
        timed_out = [future.result() for future in held]

    def asked_trig_a():
        return sum("trig-a" in call.args[0] for call in fetch.call_args_list)

    assert asked_trig_a() == waiting
    assert _events(turned_away) == [
        "No logs found.",
        f"Could not read {_url(f'{_dir(3)}/trigger.log')}: its triggerer is late to heartbeat and has not "
        f"answered {waiting} other reads yet",
    ]
    assert _events(other_late) == ["trig-b answers"]
    assert all(_events(messages)[-1].endswith("Read timed out") for messages in timed_out)
    fetch.side_effect = lambda *args, **kwargs: _response(404, "")
    assert _events(_read(trigger=frozen))[-1].endswith("its log server could not be read in the last 30 s")
    assert asked_trig_a() == waiting


@pytest.mark.usefixtures("base_log_folder")
def test_lines_also_streamed_with_their_time_to_the_millisecond_appear_once(fetch, no_remote):
    def line(stamp, event):
        return json.dumps({"timestamp": f"2026-10-21T12:00:{stamp}", "event": event, "trigger_id": 7})

    fetch.return_value = _live(line("01.123456Z", "x"), line("02.000999Z", "y"))
    no_remote.return_value = (
        ["stream"],
        [iter([line("01.123000+00:00", "x"), line("02.001000+00:00", "y")])],
    )

    assert _events(_read((3, "trig-a"))) == ["x", "y"]


@pytest.mark.usefixtures("base_log_folder")
def test_remote_logs_are_found_by_the_triggers_prefix(no_remote):
    no_remote.return_value = ([f"s3://bucket/{_dir(3)}/trigger.log"], [iter([_line(1, "uploaded")])])

    messages = _read()

    no_remote.assert_called_once_with(f"{_dir()}/", tail_lines=10)
    assert _events(messages) == ["uploaded"]


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_no_logs():
    assert [m.event for m in _read()] == ["No logs found."]


@pytest.mark.usefixtures("base_log_folder")
def test_no_file_yet_on_a_new_owner_is_said_plainly_and_older_lines_still_read(fetch, no_remote):
    fetch.return_value = _response(404, "")
    # The store has job 3's file only: a listing of job 4's folder finds nothing.
    no_remote.side_effect = lambda path, **_: (
        ([], [])
        if path.startswith(_dir(4))
        else ([f"s3://bucket/{_dir(3)}/trigger.log"], [iter([_line(1, "older")])])
    )

    messages = _read((4, "trig-b"))

    assert _events(messages) == ["older"]
    assert messages[0].sources == [
        f"http://trig-b:8794/log/{_dir(4)}/trigger.log: no file yet, the trigger has not logged on this triggerer",
        f"s3://bucket/{_dir(3)}/trigger.log",
    ]


def test_a_task_trigger_reads_only_the_trigger_part_of_its_task_try_log(
    fetch, task_trigger, base_log_folder, no_remote
):
    fetch.return_value = _live(_line(9, "live on job 4"))
    _write(base_log_folder / TRY_LOG, _line(1, "the worker's lines"))
    _write(base_log_folder / f"{TRY_LOG}.trigger.3.log", _line(2, "on job 3"))
    _write(base_log_folder / "dag_id=d/run_id=r/task_id=t/attempt=1.log.trigger.3.log", _line(0, "try 1"))

    messages = _read(trigger=task_trigger((4, "trig-b")))

    assert _events(messages) == ["on job 3", "live on job 4"]
    assert fetch.call_args.args[1] == f"{TRY_LOG}.trigger.4.log"
    no_remote.assert_called_once_with(f"{TRY_LOG}.trigger.", tail_lines=10)


@mock.patch.object(
    FileTaskHandler,
    "add_triggerer_suffix",
    autospec=True,
    side_effect=lambda full_path, job_id=None: f"{full_path}.trg" + (f".{job_id}.log" if job_id else ""),
)
def test_a_task_trigger_log_is_named_as_the_task_log_handler_names_it(
    _, fetch, task_trigger, base_log_folder, no_remote
):
    fetch.return_value = _live(_line(9, "live on job 4"))
    _write(base_log_folder / f"{TRY_LOG}.trg.3.log", _line(2, "on job 3"))

    messages = _read(trigger=task_trigger((4, "trig-b")))

    assert _events(messages) == ["on job 3", "live on job 4"]
    assert fetch.call_args.args[1] == f"{TRY_LOG}.trg.4.log"
    no_remote.assert_called_once_with(f"{TRY_LOG}.trg.", tail_lines=10)


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_task_triggers_files_of_other_jobs_are_read_from_the_hosts_that_serve_them(
    fetch, task_trigger, served_jobs
):
    # Job 3 ran the trigger on trig-a before a restart in place as job 4, the owner now; job 2 on trig-b, now late.
    served_jobs.return_value = {4: ("trig-a", False), 3: ("trig-a", False), 2: ("trig-b", True)}
    files = {
        _url(f"{TRY_LOG}.trigger.4.log"): _task_line(5, "after the restart"),
        _url(f"{TRY_LOG}.trigger.3.log"): _task_line(3, "before the restart"),
        f"http://trig-b:8794/log/{TRY_LOG}.trigger.2.log": _task_line(1, "on the late one"),
    }
    fetch.side_effect = lambda url, relative_path, **_: (
        _live(files[url]) if url in files else _response(404, "")
    )

    messages = _read(trigger=task_trigger((4, "trig-a")))

    assert _events(messages) == ["on the late one", "before the restart", "after the restart"]
    timeouts = {c.args[0]: c.kwargs["timeout"] for c in fetch.call_args_list}
    assert (
        timeouts[f"http://trig-b:8794/log/{TRY_LOG}.trigger.2.log"] == trigger_log_reader.LATE_OWNER_TIMEOUT
    )
    assert timeouts[_url(f"{TRY_LOG}.trigger.3.log")] is None


def test_a_callback_trigger_reads_the_callback_log(fetch, base_log_folder, no_remote):
    data = {"dag_id": "d", "kwargs": {"context": {"dag_run": {"dag_run_id": "r"}}}}
    callback = mock.Mock(spec=Callback, id="0199", data=data)
    _write(base_log_folder / "triggerer_callbacks/d/r/0199/callback.log", _line(1, "callback ran"))

    messages = _read(trigger=_trigger(6, None, TriggerKind.CALLBACK, callback=callback))

    assert _events(messages) == ["callback ran"]
    fetch.assert_not_called()
    no_remote.assert_called_once_with("triggerer_callbacks/d/r/0199/callback.log", tail_lines=10)


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_callbacks_file_on_a_host_that_ran_it_before_is_read_and_the_cursor_stays_on_the_owners(
    fetch, served_jobs
):
    # Job 3 on trig-a ran the callback before job 4 on trig-b took it; both files have the same name.
    data = {"dag_id": "d", "kwargs": {"context": {"dag_run": {"dag_run_id": "r"}}}}
    callback = mock.Mock(spec=Callback, id="0199", data=data)
    served_jobs.return_value = {4: ("trig-b", False), 3: ("trig-a", False)}
    path = "triggerer_callbacks/d/r/0199/callback.log"
    files = {
        _url(path): _line(1, "before the handoff, a longer line"),
        f"http://trig-b:8794/log/{path}": _line(5, "after"),
    }
    fetch.side_effect = lambda url, relative_path, **_: _live(files[url])

    messages, cursor = _read(
        trigger=_trigger(6, (4, "trig-b"), TriggerKind.CALLBACK, callback=callback),
        read=read_trigger_logs_with_cursor,
    )

    assert _events(messages) == ["before the handoff, a longer line", "after"]
    assert cursor["job_id"] == 4
    assert cursor["offset"] == len(_line(5, "after")) + 1


def _serve(files):
    """Answer a Range request for any of ``files`` (url: bytes) as its log server does; 404 for any other."""

    def answer(url, path, headers, **_):
        if url not in files:
            return _response(404, "")
        return _log_server(files[url])(url, path, headers)

    return answer


_RESUMED = _task_line(6, "after the stall")


@pytest.mark.parametrize(
    ("late_after", "served_after", "stored", "shown", "watched"),
    [
        pytest.param(b"", None, None, [], True, id="as-it-was"),
        pytest.param(f"{_RESUMED}\n".encode(), None, None, [_RESUMED], True, id="more-lines"),
        pytest.param(
            b'{"timestamp": "2026-10-21T12:00:06Z", "event": "cut sh', None, None, [], True, id="cut-short"
        ),
        pytest.param(None, None, [_RESUMED], [_RESUMED], False, id="uploaded-and-removed"),
        pytest.param(
            None, None, None, [trigger_log_reader._MOVED_LINES_NOT_FOUND], False, id="removed-and-not-stored"
        ),
        pytest.param(b"", {}, None, [], False, id="no-longer-served"),
        pytest.param(
            b"", {2: ("trig-a", True), 5: ("trig-c", False)}, None, [], True, id="another-host-starts"
        ),
        pytest.param(f"{_RESUMED}\n".encode(), {2: ("trig-a", False)}, None, [_RESUMED], True, id="back"),
        pytest.param(ConnectionError, None, None, [], True, id="not-answering"),
    ],
)
@pytest.mark.usefixtures("base_log_folder")
def test_an_open_tab_reads_on_in_another_hosts_file_of_the_trigger_from_where_it_last_read_it(
    fetch, no_remote, task_trigger, served_jobs, late_after, served_after, stored, shown, watched
):
    # Job 2 on trig-a is late and lost the trigger to job 4 on trig-b; the tab was opened during the stall.
    served_jobs.return_value = {4: ("trig-b", False), 2: ("trig-a", True)}
    owner_path, late_path = f"{TRY_LOG}.trigger.4.log", f"{TRY_LOG}.trigger.2.log"
    owner_line, late_line = _task_line(5, "taken over"), _task_line(1, "before the stall")
    fetch.side_effect = lambda url, path, **_: _live(owner_line if path == owner_path else late_line)
    trigger = task_trigger((4, "trig-b"))
    session = mock.Mock(spec=Session)
    _, cursor = read_trigger_logs_with_cursor(trigger, tail_lines=10, session=session)
    assert cursor["others"] == [
        {
            "host": "trig-a",
            "path": late_path,
            "offset": len(late_line) + 1,
            "mark": trigger_log_reader._mark(f"{late_line}\n".encode()),
        }
    ]

    if served_after is not None:
        served_jobs.return_value = {4: ("trig-b", False), **served_after}
    owner_after = f"{owner_line}\n{_task_line(7, 'owner on')}\n".encode()
    files = {f"http://trig-b:8794/log/{owner_path}": owner_after}
    if isinstance(late_after, bytes):
        files[_url(late_path)] = f"{late_line}\n".encode() + late_after
    no_remote.side_effect = lambda path, tail_lines: (
        ([f"s3://b/{path}"], [(line for line in [late_line, *stored])])
        if stored and path == late_path
        else ([], [])
    )
    serve = _serve(files)

    def log_server(url, path, headers, **kwargs):
        if late_after is ConnectionError and url == _url(late_path):
            raise requests.exceptions.ConnectionError("refused")
        return serve(url, path, headers, **kwargs)

    fetch.side_effect = log_server
    lines, after, more = read_trigger_logs_since(trigger, cursor, session=session)

    # Merged in time order with the owner's new line; a notice has no time, so it comes first.
    notices = [line for line in shown if not line.startswith("{")]
    assert [m.event for m in lines] == [
        *notices,
        *(json.loads(line)["event"] for line in sorted({*shown} - {*notices} | {_task_line(7, "owner on")})),
    ]
    assert ("others" in after, more) == (watched, False)
    assert not any("trig-c" in c.args[0] for c in fetch.call_args_list)
    # Each file is read on from where this read ended in it.
    assert read_trigger_logs_since(trigger, after, session=session) == ([], after, False)


@pytest.mark.parametrize(
    "failure",
    [_response(500, "error"), requests.exceptions.ConnectionError("refused")],
    ids=["500", "refused"],
)
@pytest.mark.parametrize(
    ("late_after", "shown", "watched"),
    [
        pytest.param([_task_line(1, "before the stall")], ["before the stall"], True, id="answers-again"),
        pytest.param([], [], True, id="answers-again-with-an-empty-file"),
        pytest.param(None, [], False, id="answers-again-without-the-file"),
    ],
)
@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_an_open_tab_reads_another_hosts_file_from_its_start_once_its_log_server_answers_again(
    fetch, task_trigger, served_jobs, failure, late_after, shown, watched
):
    # Job 2 on trig-a lost the trigger to job 4 on trig-b; trig-a's log server failed during the tab's first read.
    served_jobs.return_value = {4: ("trig-b", False), 2: ("trig-a", False)}
    owner_path, late_path = f"{TRY_LOG}.trigger.4.log", f"{TRY_LOG}.trigger.2.log"
    owner_line = _task_line(5, "taken over")

    def first_read(url, path, **_):
        if path == owner_path:
            return _live(owner_line)
        if isinstance(failure, Exception):
            raise failure
        return failure

    fetch.side_effect = first_read
    trigger = task_trigger((4, "trig-b"))
    session = mock.Mock(spec=Session)
    _, cursor = read_trigger_logs_with_cursor(trigger, tail_lines=10, session=session)
    files = {f"http://trig-b:8794/log/{owner_path}": f"{owner_line}\n{_task_line(7, 'owner on')}\n".encode()}
    if late_after is not None:
        files[_url(late_path)] = _bytes(late_after)
    fetch.side_effect = _serve(files)

    lines, after, more = read_trigger_logs_since(trigger, cursor, session=session)

    assert cursor["others"] == [{"host": "trig-a", "path": late_path, "offset": None, "mark": [0, ""]}]
    assert [m.event for m in lines] == [*shown, "owner on"]
    assert after.get("others") == ([_watched("trig-a", late_path, late_after)] if watched else None)
    assert not more
    assert read_trigger_logs_since(trigger, after, session=session) == ([], after, False)


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_an_open_tab_does_not_ask_another_host_for_a_file_it_did_not_have(fetch, task_trigger, served_jobs):
    # Job 5 on trig-b runs beside job 4 on trig-a, which runs the trigger; trig-b never ran it.
    served_jobs.return_value = {4: ("trig-a", False), 5: ("trig-b", False)}
    owner_path, owner_line = f"{TRY_LOG}.trigger.4.log", _task_line(5, "owner")
    fetch.side_effect = lambda url, path, **_: _live(owner_line) if path == owner_path else _response(404, "")
    trigger = task_trigger((4, "trig-a"))
    session = mock.Mock(spec=Session)
    _, cursor = read_trigger_logs_with_cursor(trigger, tail_lines=10, session=session)
    fetch.reset_mock()
    fetch.side_effect = _serve({_url(owner_path): f"{owner_line}\n".encode()})

    since = read_trigger_logs_since(trigger, cursor, session=session)

    assert "others" not in cursor
    assert since == ([], cursor, False)
    assert [c.args[0] for c in fetch.call_args_list] == [_url(owner_path)]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_task_triggers_lines_not_yet_in_a_streaming_store_are_read_from_the_hosts_that_serve_them(
    _, fetch, no_remote, task_trigger, served_jobs
):
    # Job 2 on trig-a is late and has not sent its lines; job 4 on trig-b took the trigger.
    served_jobs.return_value = {4: ("trig-b", False), 2: ("trig-a", True)}
    no_remote.return_value = ([f"cw://{TRY_LOG}.trigger.4.log"], [iter([_task_line(3, "taken over")])])
    late = f"http://trig-a:8794/log/{TRY_LOG}.trigger.2.log"
    fetch.side_effect = lambda url, path, **_: (
        _live(_task_line(1, "before the stall")) if url == late else _response(404, "")
    )

    assert _events(_read(trigger=task_trigger((4, "trig-b")))) == ["before the stall", "taken over"]


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_host_whose_log_server_fails_is_asked_once_and_named_once_per_read_for_a_file_it_had(
    fetch, task_trigger, served_jobs
):
    # Job 2 ran the trigger on trig-b, and its log server served job 2's file, before job 3 restarted there in
    # place without running it; that log server fails now.
    served_jobs.return_value = {4: ("trig-a", False), 3: ("trig-b", False), 2: ("trig-b", False)}
    fetch.side_effect = lambda url, path, **_: (
        _live(_task_line(1, "job 2")) if path.endswith(".2.log") else _response(404, "")
    )
    _read(trigger=task_trigger((2, "trig-b")))

    def log_server(url, path, **_):
        if "//trig-b:" in url:
            raise requests.exceptions.ConnectionError("refused")
        return _live(_task_line(5, "owner"))

    fetch.reset_mock()
    fetch.side_effect = log_server
    events = _events(_read(trigger=task_trigger((4, "trig-a"))))

    assert events[0] == "owner"
    # Job 3's file, asked for first, is not named: that host never had it.
    assert [e for e in events if e.startswith("Could not read http://trig-b")] == [
        f"Could not read http://trig-b:8794/log/{TRY_LOG}.trigger.2.log: refused"
    ]
    assert sum("//trig-b:" in c.args[0] for c in fetch.call_args_list) == 1


@pytest.mark.usefixtures("base_log_folder")
def test_a_callback_log_path_outside_the_log_folder_is_not_read(no_remote):
    callback = mock.Mock(spec=Callback, id="0199", data={"dag_id": "..", "kwargs": {}})

    messages = _read(trigger=_trigger(6, None, TriggerKind.CALLBACK, callback=callback))

    assert _events(messages) == [
        "Not reading a log outside the log folder: triggerer_callbacks/../unknown/0199/callback.log"
    ]
    no_remote.assert_not_called()


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize("streams", [False, True], ids=["read-only-handler", "stream-handler"])
# The merge sorts only within a buffer, here two lines, as it would past HEAP_DUMP_SIZE lines of a long log.
@mock.patch("airflow.utils.log.file_task_handler.HALF_HEAP_DUMP_SIZE", 1)
@mock.patch("airflow.utils.log.file_task_handler.HEAP_DUMP_SIZE", 2)
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_remote_logs_of_several_triggerers_merge_by_time(get_remote_task_log, streams):
    # Key order puts job 10's file before job 9's, though job 9 ran first.
    job_10 = f"{_line(5, 'job 10, first')}\n{_line(6, 'job 10, last')}\n"
    job_9 = f"{_line(1, 'job 9, first')}\n{_line(2, 'job 9, last')}\n"
    remote_io = mock.Mock(spec=["read", "stream"] if streams else ["read"])
    remote_io.read.return_value = ([f"s3://b/{_dir(10)}/", f"s3://b/{_dir(9)}/"], [job_10, job_9])
    if streams:
        remote_io.stream.return_value = (
            [f"gs://b/{_dir(10)}/", f"gs://b/{_dir(9)}/"],
            [iter(job_10.splitlines()), iter(job_9.splitlines())],
        )
    get_remote_task_log.return_value = remote_io

    assert _events(_read(None, 3)) == ["job 9, last", "job 10, first", "job 10, last"]


@pytest.mark.usefixtures("base_log_folder")
def test_a_watcher_is_read_newest_triggerer_first_until_enough_lines(no_remote):
    read: list[str] = []
    no_remote.side_effect = _remote(
        {
            f"{_dir(10)}/trigger.log": [_line(5, "job 10, a"), _line(6, "job 10, b")],
            f"{_dir(9)}/trigger.log": [_line(1, "job 9, a"), _line(2, "job 9, b")],
            f"{_dir(3)}/trigger.log": [_line(0, "job 3")],
        },
        read,
    )

    messages = _read(None, 3)

    no_remote.assert_called_once_with(f"{_dir()}/", tail_lines=3)
    assert read == [f"{_dir(10)}/trigger.log", f"{_dir(9)}/trigger.log"]
    assert _events(messages) == ["job 9, b", "job 10, a", "job 10, b"]
    assert messages[0].sources == [
        f"s3://b/{_dir(10)}/trigger.log",
        f"s3://b/{_dir(9)}/trigger.log",
        "Older logs, of triggerer job 3, were not read.",
    ]


@pytest.mark.usefixtures("base_log_folder")
def test_a_watcher_moved_to_an_older_triggerer_is_read_there_first(fetch, no_remote, triggerer_jobs):
    # Job 5 ran the watcher until it stopped; job 3, started before it, runs it now.
    triggerer_jobs.return_value = [3, 5]
    no_remote.side_effect = _remote({f"{_dir(5)}/trigger.log": [_line(1, "job 5, a"), _line(2, "job 5, b")]})
    fetch.return_value = _live(_line(5, "job 3, a"), _line(6, "job 3, b"))

    messages = _read((3, "trig-a"), 2)

    assert _events(messages) == ["job 3, a", "job 3, b"]
    assert messages[0].sources[-1] == "Older logs, of triggerer job 5, were not read."


@pytest.mark.parametrize(
    ("job_5", "live", "expected"),
    [
        pytest.param(
            {"trigger.log": [_line(4, "job 5, a"), _line(5, "job 5, b"), _line(6, "job 5, c")]},
            [_line(1, "job 3, a"), _line(2, "job 3, b"), _line(7, "job 3, c"), _line(8, "job 3, d")],
            ["job 5, b", "job 5, c", "job 3, c", "job 3, d"],
            id="keeps-the-lines-logged-in-between",
        ),
        pytest.param(
            {
                "rotated/1.log": [_line(4, "job 5, a")],
                "rotated/2.log": [_line(5, "job 5, b")],
                "trigger.log": [_line(6, "job 5, c")],
            },
            [_line(1, "job 3, a"), _line(8, "job 3, b")],
            ["job 5, a", "job 5, b", "job 5, c", "job 3, b"],
            id="reads-all-newer-lines-of-a-later-job-not-only-those-missing",
        ),
    ],
)
@pytest.mark.usefixtures("base_log_folder")
def test_a_watcher_back_on_a_triggerer_that_ran_it_before(
    fetch, no_remote, triggerer_jobs, triggerer_job_ends, job_5, live, expected
):
    # Job 3 ran the watcher, job 5 took it over and stopped at 12:00:06, and job 3 runs it again.
    triggerer_jobs.return_value = [3, 5]
    triggerer_job_ends.return_value = {5: _at(6)}
    no_remote.side_effect = _remote({f"{_dir(5)}/{name}": lines for name, lines in job_5.items()})
    fetch.return_value = _live(*live)

    assert _events(_read((3, "trig-a"), 4)) == expected


@pytest.mark.usefixtures("base_log_folder")
def test_a_job_that_ended_before_the_oldest_line_kept_is_not_read(fetch, no_remote, triggerer_job_ends):
    triggerer_job_ends.return_value = {5: _at(4), 2: _at(1)}
    read: list[str] = []
    no_remote.side_effect = _remote(
        {
            f"{_dir(5)}/trigger.log": [_line(3, "job 5, a"), _line(4, "job 5, b")],
            f"{_dir(2)}/trigger.log": [_line(1, "job 2")],
        },
        read,
    )
    fetch.return_value = _live(_line(5, "job 3, a"), _line(6, "job 3, b"))

    messages = _read((3, "trig-a"), 2)

    assert _events(messages) == ["job 3, a", "job 3, b"]
    no_remote.assert_called_once_with(f"{_dir()}/", tail_lines=2)
    assert read == []
    assert messages[0].sources[-1] == "Older logs, of triggerer jobs 2 to 5, were not read."


@pytest.mark.usefixtures("base_log_folder", "no_remote")
def test_a_watchers_files_on_a_live_triggerer_that_lost_it_are_read_there(fetch, triggerer_jobs, served_jobs):
    # Job 3 on trig-a was late, job 5 on trig-b took the watcher; job 3 heartbeats again.
    triggerer_jobs.return_value = [5, 3]
    served_jobs.return_value = {5: ("trig-b", False), 3: ("trig-a", False)}
    served = {
        _url(f"{_dir(3)}/trigger.log"): _line(1, "before the takeover"),
        f"http://trig-b:8794/log/{_dir(5)}/trigger.log": _line(5, "after the takeover"),
    }
    fetch.side_effect = lambda url, relative_path, **_: (
        _live(served[url]) if url in served else _response(404, "")
    )

    assert _events(_read((5, "trig-b"))) == ["before the takeover", "after the takeover"]


@pytest.mark.usefixtures("no_remote", "base_log_folder")
@conf_vars({("triggerer", "triggerer_health_check_threshold"): "30"})
@pytest.mark.parametrize("ran", [False, True], ids=["never-ran-them", "ran-them"])
def test_a_late_triggerer_that_does_not_answer_is_asked_once_per_threshold(
    fetch, triggerer_jobs, served_jobs, late_unanswered, served_files, ran
):
    # Job 4 on trig-b is late and does not answer; both watchers are owned by job 3 on trig-a. Unless ``ran``,
    # job 4 never ran them; else its log server served both its files before it stopped answering.
    triggerer_jobs.return_value = [4, 3]
    served_jobs.return_value = {3: ("trig-a", False), 4: ("trig-b", True)}
    if ran:
        served_files.update({("trig-b", f"{_dir(4, trigger_id)}/trigger.log"): None for trigger_id in (7, 8)})

    def log_server(url, *args, **kwargs):
        if "trig-b" in url:
            raise requests.exceptions.ReadTimeout("Read timed out")
        return _live(_line(1, "trig-a answers", trigger_id=8 if "trigger_id=8/" in url else 7))

    fetch.side_effect = log_server
    first, second = _read((3, "trig-a")), _read(trigger=_trigger(8, (3, "trig-a")))
    late_unanswered["trig-b"] -= 30
    again = _read((3, "trig-a"))

    def asked_trig_b():
        return sum("trig-b" in call.args[0] for call in fetch.call_args_list)

    assert _events(first) == [
        "trig-a answers",
        *([f"Could not read http://trig-b:8794/log/{_dir(4)}/trigger.log: Read timed out"] if ran else []),
    ]
    assert _events(second) == [
        "trig-a answers",
        *(
            [
                f"Could not read http://trig-b:8794/log/{_dir(4, 8)}/trigger.log: its triggerer is late to "
                "heartbeat and its log server could not be read in the last 30 s"
            ]
            if ran
            else []
        ),
    ]
    assert _events(again)[-1].endswith("Read timed out") == ran
    assert asked_trig_b() == 2


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize("stored", [False, True], ids=["not-stored", "stored-whole"])
def test_a_killed_triggerers_file_is_said_not_to_be_read_once_its_host_is_gone_unless_the_store_has_it_whole(
    fetch, no_remote, triggerer_jobs, served_jobs, served_files, stored
):
    # Job 3 ran the watcher on trig-a, whose log server served its file, and was killed with its host; job 5 on
    # trig-b took the watcher. With ``stored``, a triggerer restarted on trig-a's disk uploaded job 3's file whole.
    triggerer_jobs.return_value = [5, 3]
    served_jobs.return_value = {5: ("trig-b", False), 3: ("trig-a", True)}
    served_files[("trig-a", f"{_dir(3)}/trigger.log")] = None
    no_remote.side_effect = _remote({f"{_dir(3)}/trigger.log": [_line(1, "job 3")]} if stored else {})

    def log_server(url, *args, **kwargs):
        if "//trig-a:" in url:
            raise requests.exceptions.ConnectionError("refused")
        return _live(_line(5, "job 5"))

    fetch.side_effect = log_server

    assert _events(_read((5, "trig-b"))) == (
        ["job 3", "job 5"]
        if stored
        else ["job 5", f"Could not read http://trig-a:8794/log/{_dir(3)}/trigger.log: refused"]
    )


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize("uploaded", [False, True])
def test_a_killed_triggerers_files_are_read_through_the_triggerer_restarted_on_its_host(
    fetch, no_remote, triggerer_jobs, jobs_on_live_hosts, uploaded
):
    # Job 3 was killed on trig-a and restarted there as job 4, which has not uploaded job 3's files yet unless
    # ``uploaded``; the watcher moved to job 5 on trig-b.
    triggerer_jobs.return_value = [5, 4, 3]
    jobs_on_live_hosts.return_value = {3: "trig-a"}
    no_remote.side_effect = _remote({f"{_dir(3)}/trigger.log": [_line(1, "job 3, a")]})
    served = {
        f"http://trig-b:8794/log/{_dir(5)}/trigger.log": [_line(5, "job 5")],
        _url(f"{_dir(3)}/trigger.log"): [] if uploaded else [_line(1, "job 3, a"), _line(2, "job 3, b")],
    }
    fetch.side_effect = lambda url, relative_path, **_: (
        _live(*served[url]) if served.get(url) else _response(404, "")
    )

    messages = _read((5, "trig-b"))

    assert not any(_dir(4) in c.args[0] for c in fetch.call_args_list)
    assert _events(messages) == ["job 3, a", *([] if uploaded else ["job 3, b"]), "job 5"]
    assert messages[0].sources == [
        f"http://trig-b:8794/log/{_dir(5)}/trigger.log",
        *([] if uploaded else [_url(f"{_dir(3)}/trigger.log")]),
        f"s3://b/{_dir(3)}/trigger.log",
    ]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_BYTES", 2 * (len(_line(3, "job 10, 3")) + 1))
def test_a_request_reads_at_most_the_byte_cap_newest_lines_first(no_remote):
    read: list[str] = []
    no_remote.side_effect = _remote(
        {
            f"{_dir(10)}/trigger.log": [_line(s, f"job 10, {s}") for s in range(3, 6)],
            f"{_dir(9)}/trigger.log": [_line(1, "job 9")],
        },
        read,
    )

    messages = _read()

    assert _events(messages) == ["job 10, 4", "job 10, 5"]
    no_remote.assert_called_once_with(f"{_dir()}/", tail_lines=10)
    assert read == [f"{_dir(10)}/trigger.log"]
    assert messages[0].sources[-1] == trigger_log_reader._NOT_READ_PAST_CAP


@pytest.mark.usefixtures("no_remote")
def test_triggerers_of_a_watcher_are_also_found_from_its_local_directories(base_log_folder, triggerer_jobs):
    triggerer_jobs.return_value = [4]
    _write(base_log_folder / f"{_dir(4)}/trigger.log", _line(5, "job 4"))
    _write(base_log_folder / f"{_dir(2)}/rotated/trigger.log", _line(1, "job 2, rotated"))
    _write(base_log_folder / f"{_dir(2)}/trigger.log", _line(2, "job 2"))

    assert _events(_read(None, 2)) == ["job 2", "job 4"]
    assert _events(_read(None, 1)) == ["job 4"]


@pytest.mark.parametrize("on_disk", [True, False], ids=["local", "remote"])
def test_a_watchers_lines_from_a_triggerer_without_a_job_are_read(
    on_disk, no_remote, triggerer_jobs, base_log_folder
):
    # Job 4 is a triggerer with a Job; the other runs through the Execution API and has none.
    triggerer_jobs.return_value = [4]
    jobless = f"{get_trigger_log_dir(7, uuid.UUID(int=1))}/trigger.log"
    _write(base_log_folder / f"{_dir(4)}/trigger.log", _line(1, "job 4"))
    if on_disk:
        _write(base_log_folder / jobless, _line(2, "no job"))
    else:
        no_remote.side_effect = _remote({jobless: [_line(2, "no job")]})

    trigger = _trigger(7, None, triggerer_id=4 if on_disk else None)

    assert _events(_read(trigger=trigger)) == ["job 4", "no job"]


@pytest.mark.usefixtures("no_remote")
@mock.patch.object(trigger_log_reader, "READ_MAX_BYTES", 2 * (len(_line(1, "no job, 1")) + 1))
def test_a_triggerer_without_a_job_does_not_use_up_the_bytes_of_the_jobs(
    base_log_folder, triggerer_jobs, triggerer_job_ends
):
    triggerer_jobs.return_value = [4]
    triggerer_job_ends.return_value = {4: _at(9)}
    jobless = f"{get_trigger_log_dir(7, uuid.UUID(int=1))}/trigger.log"
    _write(base_log_folder / jobless, _line(1, "no job, 1"), _line(2, "no job, 2"), _line(3, "no job, 3"))
    _write(base_log_folder / f"{_dir(4)}/trigger.log", _line(5, "job 4, 5"), _line(6, "job 4, 6"))

    messages = _read(trigger=_trigger(7, None, triggerer_id=4), tail_lines=2)

    assert _events(messages) == ["job 4, 5", "job 4, 6"]


@pytest.mark.usefixtures("base_log_folder")
def test_only_the_newest_remote_files_of_a_triggerer_without_a_job_are_read_for_its_watcher(
    no_remote, triggerer_jobs
):
    # The whole directory is listed while no Job holds the watcher: job 4's files are the walk's to read.
    triggerer_jobs.return_value = [4]
    jobless = get_trigger_log_dir(7, uuid.UUID(int=1))
    read = []
    no_remote.side_effect = _remote(
        {
            f"{_dir(4)}/trigger.log": [_line(1, "job 4")],
            f"{jobless}/rotated/trigger.log": [_line(2, "no job, 2")],
            f"{jobless}/trigger.log": [_line(3, "no job, 3")],
        },
        read,
    )

    messages = _read(trigger=_trigger(7, None, triggerer_id=None), tail_lines=1)

    assert _events(messages) == ["no job, 3"]
    assert read == [f"{jobless}/trigger.log", f"{_dir(4)}/trigger.log"]


@pytest.mark.usefixtures("base_log_folder")
def test_remote_files_of_a_triggerer_without_a_job_are_not_read_while_a_job_holds_the_watcher(
    fetch, no_remote, triggerer_jobs
):
    # Nothing records which triggerers without a Job ran a trigger, so their remote files are only
    # found while no live Job holds it.
    triggerer_jobs.return_value = [4]
    jobless = get_trigger_log_dir(7, uuid.UUID(int=1))
    fetch.return_value = _response(404, "")
    no_remote.side_effect = _remote(
        {f"{_dir(4)}/trigger.log": [_line(1, "job 4")], f"{jobless}/trigger.log": [_line(2, "no job")]}
    )

    assert _events(_read(trigger=_trigger(7, (4, "trig-a"), triggerer_id=4))) == ["job 4"]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
@mock.patch.object(
    trigger_log_reader, "get_remote_task_log", autospec=True, return_value=mock.Mock(spec=object)
)
def test_stopped_last_triggerer_with_missing_stream_reads_jobless_and_reports_notice(
    _get_remote, _streaming, no_remote, triggerer_jobs
):
    # Repro for #78773: graceful stop leaves triggerer_id pointing to the stopped job (3).
    # Job 3's CloudWatch stream was never created, while a jobless triggerer and older jobs stored lines.
    triggerer_jobs.return_value = [3, 2, 1]
    jobless = get_trigger_log_dir(7, uuid.UUID(int=1))
    missing_notice = json.dumps(
        {
            "timestamp": "2026-10-21T12:01:00Z",
            "event": f"No log stream found in CloudWatch (log_group=g, log_stream={_dir(3)}/trigger.log).",
        }
    )
    no_remote.side_effect = _remote(
        {
            f"{_dir(1)}/trigger.log": [_line(1, "A run 1")],
            f"{_dir(2)}/trigger.log": [_line(2, "B run")],
            f"{jobless}/trigger.log": [_line(3, "jobless run")],
            f"{_dir(3)}/trigger.log": [missing_notice],
        }
    )
    trigger = _trigger(7, None, triggerer_id=3)
    trigger.triggerer_job = mock.Mock(spec=Job, id=3, hostname="trig-a", end_date=_at(10))

    messages = _read(trigger=trigger, tail_lines=10)

    assert _events(messages) == [
        "A run 1",
        "B run",
        "jobless run",
        "No logs found in remote storage for the last triggerer (job 3).",
    ]


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize(
    ("remote_files", "remote_enabled", "expected"),
    [
        pytest.param(
            {f"{_dir(3)}/trigger.log": [_line(1, "job 3")]},
            True,
            ["job 3"],
            id="has-remote-lines",
        ),
        pytest.param({}, False, ["No logs found."], id="remote-logging-off"),
        pytest.param(
            {f"{_dir(3)}/trigger.log": ["Could not read logs from s3://b/x with error: SlowDown"]},
            True,
            ["No logs found.", "Could not read logs from s3://b/x with error: SlowDown"],
            id="remote-read-error",
        ),
    ],
)
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_stopped_last_triggerer_notice_is_only_shown_when_remote_has_no_lines(
    get_remote_task_log, no_remote, triggerer_jobs, remote_files, remote_enabled, expected
):
    get_remote_task_log.return_value = mock.Mock(spec=object) if remote_enabled else None
    triggerer_jobs.return_value = [3]
    no_remote.side_effect = _remote(remote_files)
    trigger = _trigger(7, None, triggerer_id=3)
    trigger.triggerer_job = mock.Mock(spec=Job, id=3, hostname="trig-a", end_date=_at(10))

    messages = _read(trigger=trigger, tail_lines=10)

    assert _events(messages) == expected


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_remote_handler_lacks_stream", autospec=True, return_value=False)
@mock.patch.object(
    trigger_log_reader, "get_remote_task_log", autospec=True, return_value=mock.Mock(spec=object)
)
def test_stopped_last_triggerer_with_stream_listing_reads_jobless_and_reports_notice(
    _get_remote, _lacks_stream, no_remote, triggerer_jobs
):
    jobless = get_trigger_log_dir(7, uuid.UUID(int=1))
    no_remote.side_effect = _remote(
        {
            f"{_dir(1)}/trigger.log": [_line(1, "job 1")],
            f"{jobless}/trigger.log": [_line(2, "jobless run")],
        }
    )
    trigger = _trigger(7, None, triggerer_id=3)
    trigger.triggerer_job = mock.Mock(spec=Job, id=3, hostname="trig-a", end_date=_at(10))

    messages = _read(trigger=trigger, tail_lines=10)

    assert _events(messages) == [
        "job 1",
        "jobless run",
        "No logs found in remote storage for the last triggerer (job 3).",
    ]
    assert no_remote.call_args_list == [mock.call(f"{get_trigger_log_dir(7)}/", tail_lines=10)]
    triggerer_jobs.assert_not_called()


@pytest.mark.usefixtures("no_remote")
def test_a_job_with_no_row_is_read_after_the_lines_of_a_triggerer_without_a_job(base_log_folder):
    # As after ``airflow db clean``: job 4 has no row, so its end is unknown.
    jobless = f"{get_trigger_log_dir(7, uuid.UUID(int=1))}/trigger.log"
    _write(base_log_folder / jobless, _line(1, "no job, 1"), _line(2, "no job, 2"))
    _write(base_log_folder / f"{_dir(4)}/trigger.log", _line(5, "job 4, 5"), _line(6, "job 4, 6"))

    messages = _read(trigger=_trigger(7, None, triggerer_id=4), tail_lines=2)

    assert _events(messages) == ["job 4, 5", "job 4, 6"]


@pytest.mark.db_test
def test_the_triggerers_of_a_watcher_ran_since_it_was_created_the_last_to_heartbeat_first(session):
    created = timezone.utcnow()

    def add_job(seconds_after, job_type="TriggererJob"):
        job = Job(job_type=job_type, latest_heartbeat=created + datetime.timedelta(seconds=seconds_after))
        session.add(job)
        session.flush()
        return job

    before, scheduler = add_job(-60), add_job(2, job_type="SchedulerJob")
    # Added first, so with the lower id, but heartbeating last.
    older_alive, newer_stopped = add_job(2), add_job(1)

    job_ids = _get_triggerer_job_ids(mock.Mock(spec=Trigger, created_date=created), session=session)

    ours = {before.id, scheduler.id, older_alive.id, newer_stopped.id}
    assert [job_id for job_id in job_ids if job_id in ours] == [older_alive.id, newer_stopped.id]
    session.rollback()


@pytest.mark.db_test
@conf_vars({("triggerer", "triggerer_health_check_threshold"): "30"})
def test_a_triggerer_job_ended_at_its_end_else_its_last_heartbeat_and_the_health_threshold(session):
    now = timezone.utcnow()
    stopped = Job(job_type="TriggererJob", latest_heartbeat=now, end_date=now + datetime.timedelta(seconds=1))
    killed = Job(job_type="TriggererJob", latest_heartbeat=now)
    session.add_all([stopped, killed])
    session.flush()

    ends = _get_triggerer_job_ends([stopped.id, killed.id], session=session)

    assert ends == {
        stopped.id: now + datetime.timedelta(seconds=1),
        killed.id: now + datetime.timedelta(seconds=30),
    }
    session.rollback()


@pytest.mark.db_test
@conf_vars({("triggerer", "triggerer_health_check_threshold"): "30"})
@pytest.mark.parametrize("remote", [False, True], ids=["no-remote-logging", "remote-logging"])
def test_every_job_on_a_host_a_triggerer_runs_on_is_served_with_whether_that_host_is_late(session, remote):
    now = timezone.utcnow()

    def add_job(hostname, seconds_ago, state=JobState.RUNNING, ended=False):
        job = Job(job_type="TriggererJob", hostname=hostname, state=state)
        job.latest_heartbeat = now - datetime.timedelta(seconds=seconds_ago)
        job.end_date = now if ended else None
        session.add(job)
        session.flush()
        return job

    restarted = add_job("trig-a", 0)
    killed = add_job("trig-a", 60)
    stopped_before = add_job("trig-a", 120, state=JobState.SUCCESS, ended=True)
    failed_before = add_job("trig-a", 150, state=JobState.FAILED, ended=True)
    alive_elsewhere = add_job("trig-b", 0)
    stalled = add_job("trig-c", 60)
    stopped_on_stalled = add_job("trig-c", 90, state=JobState.SUCCESS, ended=True)
    # Not served: a host whose only triggerer is long gone, one whose triggerer stopped, a job before the trigger.
    gone = [
        add_job("trig-d", 600).id,
        add_job("trig-e", 60, state=JobState.SUCCESS, ended=True).id,
        add_job("trig-a", 1000, state=JobState.SUCCESS, ended=True).id,
    ]

    trigger = mock.Mock(spec=Trigger, created_date=now - datetime.timedelta(seconds=900))
    with mock.patch.object(
        trigger_log_reader,
        "get_remote_task_log",
        autospec=True,
        return_value=mock.Mock(spec=RemoteLogIO) if remote else None,
    ):
        found = _get_served_jobs(trigger, session=session)

    assert not found.keys() & set(gone)
    assert {
        restarted.id: ("trig-a", False),
        killed.id: ("trig-a", False),
        failed_before.id: ("trig-a", False),
        alive_elsewhere.id: ("trig-b", False),
        stalled.id: ("trig-c", True),
    }.items() <= found.items()
    # With remote logging, a job that stopped cleanly uploaded its files as it stopped: the store has them.
    stopped_cleanly = {stopped_before.id: ("trig-a", False), stopped_on_stalled.id: ("trig-c", True)}
    assert {job_id: found[job_id] for job_id in found.keys() & stopped_cleanly.keys()} == (
        {} if remote else stopped_cleanly
    )
    session.rollback()


@pytest.mark.db_test
def test_live_jobs_and_the_last_job_to_stop_on_each_host_a_live_triggerer_runs_on_are_found(session):
    now = timezone.utcnow()

    def add_job(hostname, seconds_ago, state=JobState.RUNNING):
        job = Job(job_type="TriggererJob", hostname=hostname, state=state)
        job.latest_heartbeat = now - datetime.timedelta(seconds=seconds_ago)
        session.add(job)
        session.flush()
        return job

    restarted = add_job("trig-a", 0)
    killed = add_job("trig-a", 60)
    killed_before = add_job("trig-a", 120, state=JobState.SUCCESS)
    alive_elsewhere = add_job("trig-b", 0)
    killed_alone = add_job("trig-c", 60)

    found = _get_jobs_on_live_hosts(
        [job.id for job in (restarted, killed, killed_before, alive_elsewhere, killed_alone)], session=session
    )

    # A live job that no longer holds the watcher, as after a pause or a takeover, still serves its files.
    assert found == {restarted.id: "trig-a", killed.id: "trig-a", alive_elsewhere.id: "trig-b"}
    session.rollback()


@pytest.mark.usefixtures("base_log_folder")
def test_lines_that_share_only_their_text_or_repeat_in_one_stream_are_all_kept(no_remote):
    def line(n, stamp="01.000100"):
        return json.dumps({"timestamp": f"2026-10-21T12:00:{stamp}Z", "event": "received", "n": n})

    repeats = [line(3, stamp) for stamp in ("01.000900", "01.001500", "01.002900")]
    no_remote.return_value = (["stream"], [iter([line(1), line(2), line(3), *repeats])])

    assert [m.model_dump().get("n") for m in _read() if m.event == "received"] == [1, 2, 3, 3, 3, 3]


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_long_live_lines_are_read_by_asking_for_a_larger_range(fetch):
    text = "".join(f"{_line(s, 'x' * 3000)}\n" for s in range(1, 4))
    fetch.side_effect = [
        # 4 KiB: the tail of one line only.
        _response(206, text[-4096:], content_range=f"bytes {len(text) - 4096}-{len(text) - 1}/{len(text)}"),
        _response(206, text, content_range=f"bytes 0-{len(text) - 1}/{len(text)}"),
    ]

    messages = _read((3, "trig-a"), 2)

    assert [len(e) for e in _events(messages)] == [3000, 3000]
    assert fetch.call_args_list[1].kwargs["headers"] == {"Range": f"bytes=-{4096 * 8}"}


@mock.patch.object(trigger_log_reader, "READ_MAX_JOBS", 3)
def test_a_watcher_is_looked_for_on_at_most_the_newest_triggerer_jobs(no_remote, base_log_folder):
    read: list[str] = []
    no_remote.side_effect = _remote(
        {
            f"{_dir(100)}/trigger.log": [_line(3, "job 100")],
            f"{_dir(99)}/trigger.log": [_line(2, "job 99")],
            f"{_dir(98)}/trigger.log": [_line(1, "job 98")],
        },
        read,
    )
    _write(base_log_folder / f"{_dir(5)}/trigger.log", _line(0, "job 5"))

    messages = _read()

    no_remote.assert_called_once_with(f"{_dir()}/", tail_lines=10)
    assert read == [f"{_dir(j)}/trigger.log" for j in (100, 99, 98)]
    assert _events(messages) == ["job 98", "job 99", "job 100"]
    assert messages[0].sources[-1] == "Local logs of triggerer job 5 were not read."


def test_after_a_remote_read_fails_older_jobs_are_read_only_locally(
    no_remote, triggerer_jobs, base_log_folder
):
    triggerer_jobs.return_value = [10, 9, 8]
    no_remote.side_effect = TimeoutError("connect timeout")
    _write(base_log_folder / f"{_dir(8)}/trigger.log", _line(1, "job 8"))

    messages = _read()

    assert [c.args[0] for c in no_remote.call_args_list] == [f"{_dir()}/"]
    assert _events(messages)[:-1] == ["job 8"]
    assert _events(messages)[-1].startswith("Could not read")
    assert messages[0].sources == [
        "Could not read remote logs: connect timeout",
        trigger_log_reader._REMOTE_NOT_READ_AFTER_FAILURE,
        f"{_dir(8)}/trigger.log",
    ]


@pytest.mark.usefixtures("base_log_folder")
def test_a_remote_stream_that_fails_while_read_is_reported_and_the_live_lines_kept(fetch, no_remote):
    def throttled():
        raise RuntimeError("ThrottlingException")
        yield

    fetch.return_value = _live(_line(5, "live"))
    no_remote.return_value = (["stream"], [throttled()])

    messages = _read((3, "trig-a"))

    assert _events(messages)[:-1] == ["live"]
    assert _events(messages)[-1].startswith("Could not read")
    assert "Could not read remote logs: ThrottlingException" in messages[0].sources


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_live_line_with_unicode_line_separators_stays_whole(fetch):
    event = "ls\u2028ps\u2029nel\x85end"
    fetch.return_value = _live(
        json.dumps({"timestamp": "2026-10-21T12:00:01Z", "event": event, "level": "info"}, ensure_ascii=False)
    )

    assert _events(_read((3, "trig-a"))) == [event]


@pytest.mark.usefixtures("base_log_folder")
def test_remote_lines_without_the_watchers_trigger_id_are_dropped(no_remote, triggerer_jobs):
    # A notice stamped now, one per triggerer job, would push the watcher's own lines out.
    triggerer_jobs.return_value = [4, 3]
    noise = [
        _line(3, "another trigger", trigger_id=70),
        json.dumps({"timestamp": "2026-10-21T12:59:59Z", "event": "No log stream found."}),
    ]
    no_remote.side_effect = _remote(
        {
            f"{_dir(4)}/trigger.log": [_line(2, "job 4"), *noise],
            f"{_dir(3)}/trigger.log": [_line(1, "job 3"), *noise],
        }
    )

    assert _events(_read(None, 2)) == ["job 3", "job 4"]


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize("triggerer_id", [3, None], ids=["job-walk", "no-job-holds-it"])
def test_a_remote_file_the_store_could_not_read_is_named_in_the_sources(
    no_remote, triggerer_jobs, triggerer_id
):
    # S3RemoteLogIO answers an object it could not read with this line instead of raising.
    triggerer_jobs.return_value = [3]
    error = f"Could not read logs from s3://b/{_dir(3)}/trigger.log with error: An error occurred (SlowDown)"
    no_remote.side_effect = _remote(
        {f"{_dir(3)}/rotated/trigger.000001.log": [_line(1, "part 1")], f"{_dir(3)}/trigger.log": [error]}
    )

    messages = _read(trigger=_trigger(7, None, triggerer_id=triggerer_id), tail_lines=2)

    assert _events(messages) == ["part 1", error]
    assert error in messages[0].sources


_LIST_FAILED = "could not list blobs Operation returned an invalid status 'Forbidden'"
_BLOB_NOT_READ = f"Unable to read remote blob '{_dir(4)}/trigger.log' in container 'logs'\nForbidden"


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize(
    ("newest", "shown"),
    [
        pytest.param(
            ([f"tried listing blobs with prefix={_dir(4)}/", _LIST_FAILED], None),
            ["No logs found.", _LIST_FAILED],
            id="list",
        ),
        pytest.param(
            ([f"wasb://logs/{_dir(4)}/trigger.log", _BLOB_NOT_READ], []), ["job 3", _BLOB_NOT_READ], id="blob"
        ),
    ],
)
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_what_azure_blob_storage_could_not_read_is_shown(get_remote_task_log, triggerer_jobs, newest, shown):
    # WasbRemoteLogIO.read says what failed in its sources, worded its own way, instead of raising.
    triggerer_jobs.return_value = [4, 3]
    remote_io = mock.Mock(spec=["read"])
    remote_io.read.side_effect = lambda path, ti: (
        newest
        if path == f"{_dir(4)}/"
        else ([f"wasb://logs/{_dir(3)}/trigger.log"], [f"{_line(1, 'job 3')}\n"])
    )
    get_remote_task_log.return_value = remote_io

    messages = _read()

    # As when S3's or GCS's listing raises, a failed listing stops the remote reads of older jobs.
    assert _events(messages) == shown
    assert shown[-1] in messages[0].sources


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize(
    "list_failed",
    [
        pytest.param(
            f"Could not list OSS objects under {TRY_LOG}.trigger.: Http Status Code: 403 AccessDenied",
            id="oss",
        ),
        pytest.param(
            "Could not list HDFS directory /logs/dag_id=d/run_id=r/task_id=t: Permission denied", id="hdfs"
        ),
    ],
)
def test_a_listing_a_handler_could_not_make_is_shown(task_trigger, no_remote, list_failed):
    # OSSRemoteLogIO.read and HdfsRemoteLogIO.read say so in their sources, then look for the exact name.
    no_remote.return_value = ([list_failed, f"{TRY_LOG}.trigger."], [])

    messages = _read(trigger=task_trigger(None))

    assert _events(messages) == ["No logs found.", list_failed]
    assert list_failed in messages[0].sources


def _blob_not_read(job_id: int, name: str) -> str:
    return f"Unable to read remote blob '{_dir(job_id)}/{name}' in container 'logs'\nBlobNotFound"


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize(
    ("name", "shown", "jobs_read"),
    [
        pytest.param("rotated/", ["job 3", "job 4", "job 5", "job 6"], [6, 5, 4, 3], id="folder"),
        pytest.param(
            "trigger.held.log",
            ["job 4", "job 5", "job 6", *(_blob_not_read(job, "trigger.held.log") for job in (6, 5, 4))],
            [6, 5, 4],
            id="blob",
        ),
    ],
)
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_only_a_blob_azure_blob_storage_could_not_read_counts_as_unreadable(
    get_remote_task_log, triggerer_jobs, name, shown, jobs_read
):
    # Listing a directory one level deep, WasbRemoteLogIO.read also tries to read the folder in it as a blob.
    triggerer_jobs.return_value = [6, 5, 4, 3]
    remote_io = mock.Mock(spec=["read"])
    remote_io.read.side_effect = lambda path, ti: (
        [f"wasb://logs/{path}trigger.log", _blob_not_read(int(path[-2]), name)],
        [f"{_line(int(path[-2]), f'job {path[-2]}')}\n"],
    )
    get_remote_task_log.return_value = remote_io

    messages = _read()

    assert _events(messages) == shown
    assert [c.args[0] for c in remote_io.read.call_args_list] == [f"{_dir(job)}/" for job in jobs_read]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_a_handler_without_stream_reads_watchers_per_job_until_enough_lines(
    get_remote_task_log, triggerer_jobs, triggerer_job_ends
):
    triggerer_jobs.return_value = [5, 4, 3]
    triggerer_job_ends.return_value = {5: _at(5), 4: _at(3), 3: _at(1)}
    remote_io = mock.Mock(spec=["read"])
    remote_io.read.side_effect = lambda path, ti: {
        f"{_dir(5)}/": (
            [f"wasb://logs/{_dir(5)}/trigger.log"],
            [f"{_line(4, 'job 5, a')}\n{_line(5, 'job 5, b')}\n"],
        ),
        f"{_dir(4)}/": ([f"wasb://logs/{_dir(4)}/trigger.log"], [f"{_line(2, 'job 4')}\n"]),
    }.get(path, ([], []))
    get_remote_task_log.return_value = remote_io

    messages = _read(None, 2)

    assert [c.args[0] for c in remote_io.read.call_args_list] == [f"{_dir(5)}/"]
    assert _events(messages) == ["job 5, a", "job 5, b"]
    assert messages[0].sources[-1] == "Older logs, of triggerer jobs 3 to 4, were not read."


@pytest.mark.usefixtures("base_log_folder")
def test_no_older_remote_file_of_a_watcher_is_read_once_the_store_could_not_read_three(no_remote):
    errors = [
        f"Could not read logs from s3://b/{_dir(job)}/trigger.log with error: An error occurred (SlowDown)"
        for job in (5, 4, 3)
    ]
    read: list[str] = []
    no_remote.side_effect = _remote(
        {
            f"{_dir(5)}/trigger.log": [errors[0]],
            f"{_dir(4)}/rotated/trigger.000001.log": [_line(2, "job 4, part 1")],
            f"{_dir(4)}/trigger.log": [errors[1]],
            f"{_dir(3)}/trigger.log": [errors[2]],
            f"{_dir(2)}/trigger.log": [_line(1, "job 2")],
        },
        read,
    )

    messages = _read()

    assert read == [
        f"{_dir(5)}/trigger.log",
        f"{_dir(4)}/trigger.log",
        f"{_dir(4)}/rotated/trigger.000001.log",
        f"{_dir(3)}/trigger.log",
    ]
    no_remote.assert_called_once_with(f"{_dir()}/", tail_lines=10)
    assert _events(messages) == ["job 4, part 1", *errors]
    assert messages[0].sources[-1] == trigger_log_reader._REMOTE_NOT_READ_AFTER_NOTICE


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize(("throttled", "shown"), [(1, ["job 4", "newer"]), (3, ["No logs found."])])
def test_a_file_the_store_could_not_read_stops_only_the_older_files_of_its_triggerer_without_a_job(
    no_remote, triggerer_jobs, throttled, shown
):
    # Triggerers without a Job are listed by id, not by time, and a store can throttle each one's prefix.
    triggerer_jobs.return_value = [4]
    names = ["rotated/trigger.000001.log", "rotated/trigger.000002.log", "trigger.log"]
    older = [f"{get_trigger_log_dir(7, uuid.UUID(int=i))}/" for i in range(throttled)]
    files = {f"{d}{name}": [f"Could not read logs from s3://b/{d}{name}"] for d in older for name in names}
    newer = f"{get_trigger_log_dir(7, uuid.UUID(int=9))}/trigger.log"
    no_remote.side_effect = _remote(
        {**files, newer: [_line(2, "newer")], f"{_dir(4)}/trigger.log": [_line(1, "job 4")]}
    )

    messages = _read(trigger=_trigger(7, None, triggerer_id=None))

    assert _events(messages) == [*shown, *(files[f"{d}trigger.log"][0] for d in older)]
    assert trigger_log_reader._TRIGGERER_NOT_READ in messages[0].sources


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize("streaming", [False, True], ids=["listed", "by-name"])
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True)
def test_a_task_triggers_remote_files_are_not_read_once_the_store_could_not_read_three(
    is_streaming, task_trigger, no_remote, triggerer_jobs, streaming
):
    is_streaming.return_value = streaming
    triggerer_jobs.return_value = [5, 4, 3, 2, 1]
    errors = [
        f"Could not read logs from s3://b/{TRY_LOG}.trigger.{job}.log with error: An error occurred (SlowDown)"
        for job in (5, 3, 2)
    ]
    read: list[str] = []
    no_remote.side_effect = _remote(
        {
            f"{TRY_LOG}.trigger.5.log": [errors[0]],
            f"{TRY_LOG}.trigger.4.log": [_task_line(1, "on job 4")],
            f"{TRY_LOG}.trigger.3.log": [errors[1]],
            f"{TRY_LOG}.trigger.2.log": [errors[2]],
            f"{TRY_LOG}.trigger.1.log": [_task_line(0, "on job 1")],
        },
        read,
    )

    messages = _read(trigger=task_trigger(None))

    assert read == [f"{TRY_LOG}.trigger.{job}.log" for job in (5, 4, 3, 2)]
    assert _events(messages) == ["on job 4", *errors]
    assert messages[0].sources[-1] == trigger_log_reader._REMOTE_NOT_READ_AFTER_NOTICE


@pytest.mark.usefixtures("base_log_folder")
def test_a_watchers_remote_files_are_read_newest_first_until_enough_lines(no_remote, triggerer_jobs):
    triggerer_jobs.return_value = [3]
    files = {
        f"{_dir(3)}/rotated/trigger.000001.log": [_line(1, "part 1")],
        f"{_dir(3)}/rotated/trigger.000002.log": [_line(2, "part 2"), _line(3, "part 2, b")],
        f"{_dir(3)}/rotated/trigger.000003.log": [_line(4, "part 3")],
        f"{_dir(3)}/trigger.log": [_line(5, "uploaded when it left")],
    }
    read: list[str] = []
    no_remote.side_effect = _remote(files, read)

    assert _events(_read()) == ["part 1", "part 2", "part 2, b", "part 3", "uploaded when it left"]
    read.clear()
    assert _events(_read(None, 3)) == ["part 2, b", "part 3", "uploaded when it left"]
    assert read == [f"{_dir(3)}/trigger.log", *(f"{_dir(3)}/rotated/trigger.00000{n}.log" for n in (3, 2))]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_BYTES", 2 * (len(_line(1, "part 1")) + 1))
def test_the_byte_cap_holds_across_a_watchers_remote_files(no_remote, triggerer_jobs):
    triggerer_jobs.return_value = [3]
    no_remote.side_effect = _remote(
        {f"{_dir(3)}/rotated/trigger.00000{n}.log": [_line(n, f"part {n}")] for n in range(1, 5)}
    )

    messages = _read()

    assert _events(messages) == ["part 3", "part 4"]
    assert messages[0].sources[-1] == trigger_log_reader._NOT_READ_PAST_CAP


@pytest.mark.usefixtures("no_remote")
def test_a_triggerer_directory_with_only_numbered_rotated_files_is_read_from_a_shared_disk(base_log_folder):
    _write(base_log_folder / f"{_dir(3)}/rotated/trigger.000002.log", _line(1, "job 3, rotated"))
    _write(base_log_folder / f"{_dir(4)}/trigger.log", _line(2, "job 4"))

    messages = _read()

    assert _events(messages) == ["job 3, rotated", "job 4"]
    assert messages[0].sources == [f"{_dir(4)}/trigger.log", f"{_dir(3)}/rotated/trigger.000002.log"]


@pytest.mark.usefixtures("no_remote")
def test_a_watchers_file_linked_from_outside_the_log_folder_is_not_read(base_log_folder, tmp_path_factory):
    outside = tmp_path_factory.mktemp("outside") / "secret.log"
    _write(outside, _line(1, "not a log"))
    (base_log_folder / f"{_dir(3)}/rotated").mkdir(parents=True)
    (base_log_folder / f"{_dir(3)}/rotated/trigger.000001.log").symlink_to(outside)
    _write(base_log_folder / f"{_dir(3)}/trigger.log", _line(2, "live"))

    messages = _read()

    assert _events(messages) == ["live"]
    assert messages[0].sources == [f"{_dir(3)}/trigger.log"]


@pytest.mark.usefixtures("base_log_folder")
def test_lines_of_the_same_millisecond_stay_in_order_across_a_watchers_files(no_remote, triggerer_jobs):
    triggerer_jobs.return_value = [3]
    no_remote.side_effect = _remote(
        {
            f"{_dir(3)}/rotated/trigger.000001.log": [_line(1, "a"), _line(2, "b")],
            f"{_dir(3)}/rotated/trigger.000002.log": [_line(2, "c"), _line(3, "d")],
            f"{_dir(3)}/trigger.log": [_line(3, "e")],
        }
    )

    assert _events(_read()) == ["a", "b", "c", "d", "e"]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_streaming_handlers_watcher_streams_are_listed_by_the_triggers_folder_once(_, no_remote):
    no_remote.side_effect = _remote(
        {f"{_dir(4)}/trigger.log": [_line(2, "job 4")], f"{_dir(3)}/trigger.log": [_line(1, "job 3")]}
    )

    messages = _read()

    no_remote.assert_called_once_with(f"{_dir()}/", tail_lines=10)
    assert _events(messages) == ["job 3", "job 4"]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_streaming_handler_that_cannot_list_still_reads_the_watchers_streams_by_name(
    _, no_remote, triggerer_jobs
):
    # While no triggerer holds the watcher its streams are listed too, which a role can lack permission for.
    triggerer_jobs.return_value = [4, 3]
    by_name = _remote(
        {f"{_dir(4)}/trigger.log": [_line(2, "job 4")], f"{_dir(3)}/trigger.log": [_line(1, "job 3")]}
    )

    def answer(path, tail_lines):
        if path.endswith("/"):
            raise PermissionError("not authorized to perform: logs:DescribeLogStreams")
        return by_name(path, tail_lines)

    no_remote.side_effect = answer

    messages = _read(trigger=_trigger(7, None, triggerer_id=None))

    assert _events(messages) == ["job 3", "job 4"]
    assert messages[0].sources[0] == (
        "Could not list remote logs: not authorized to perform: logs:DescribeLogStreams"
    )
    assert trigger_log_reader._REMOTE_NOT_READ_AFTER_FAILURE not in messages[0].sources


class _LazyProcessorsIO:
    @functools.cached_property
    def processors(self):
        raise ConnectionError("the log store is unreachable")


@pytest.mark.parametrize(
    ("remote_io", "streaming"),
    [
        pytest.param(None, False, id="no-remote-logging"),
        pytest.param(mock.Mock(spec=["read", "processors"], processors=()), False, id="stores-files"),
        pytest.param(mock.Mock(spec=["read", "processors"], processors=(print,)), True, id="streams-lines"),
        pytest.param(_LazyProcessorsIO(), True, id="not-built-to-tell"),
    ],
)
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_a_handler_streams_when_it_has_processors(get_remote_task_log, remote_io, streaming):
    get_remote_task_log.return_value = remote_io

    assert trigger_log_reader._is_remote_handler_streaming() is streaming


class _TailingIO:
    def stream(self, relative_path, ti, *, tail_lines=None):
        return [f"{relative_path} {tail_lines}"], [iter([_line(1, "last")])]


class _OlderIO:
    def stream(self, relative_path, ti):
        return [relative_path], [iter([_line(1, "last")])]


@pytest.mark.parametrize(
    ("remote_io", "source"),
    [
        pytest.param(_TailingIO(), f"{_dir(3)}/trigger.log 25", id="asked-for-the-end-of-each-log"),
        pytest.param(_OlderIO(), f"{_dir(3)}/trigger.log", id="without-tail-lines-asked-as-before"),
    ],
)
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_a_stream_is_asked_for_tail_lines_if_it_takes_them(get_remote_task_log, remote_io, source):
    get_remote_task_log.return_value = remote_io

    sources, streams = trigger_log_reader._read_remote_streams(f"{_dir(3)}/trigger.log", tail_lines=25)

    assert sources == [source]
    assert [list(stream) for stream in streams] == [[_line(1, "last")]]


def test_the_tail_of_several_triggerers_files_is_their_newest_lines_in_time_order():
    # Newest triggerer first, as the reader passes them; more lines than the task log merge holds.
    def lines(minute: int, count: int, tag: str) -> list[str]:
        start = datetime.datetime(2026, 10, 21, 12, minute, tzinfo=datetime.UTC)
        stamps = (start + datetime.timedelta(milliseconds=20 * i) for i in range(count))
        return [json.dumps({"timestamp": s.isoformat(), "event": f"{tag} {i}"}) for i, s in enumerate(stamps)]

    oldest, older, newest = lines(0, 3940, "a"), lines(2, 1088, "b"), lines(4, 7502, "c")
    every = [json.loads(line)["event"] for line in oldest + older + newest]

    tail = trigger_log_reader._build_tail([], [newest, older, oldest], tail_lines=10_000)

    assert [message.event for message in tail[2:]] == every[-10_000:]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_streaming_handlers_task_trigger_streams_are_listed_by_prefix_once(_, task_trigger, no_remote):
    # A stream with only a notice (no line of the try) is excluded from sources.
    no_remote.side_effect = _remote(
        {
            f"{TRY_LOG}.trigger.4.log": [_task_line(3, "on job 4")],
            # A stream holding lines of the try is kept whole, a line without the id too.
            f"{TRY_LOG}.trigger.3.log": [
                _task_line(1, "on job 3"),
                json.dumps({"timestamp": _at(2).isoformat(), "event": "no id"}),
            ],
            f"{TRY_LOG}.trigger.2.log": [
                json.dumps({"timestamp": "2026-10-21T12:59:59Z", "event": "No log stream found."})
            ],
        }
    )

    messages = _read(trigger=task_trigger(None))

    no_remote.assert_called_once_with(f"{TRY_LOG}.trigger.", tail_lines=10)
    assert _events(messages) == ["on job 3", "no id", "on job 4"]
    assert messages[0].sources == [f"s3://b/{TRY_LOG}.trigger.4.log", f"s3://b/{TRY_LOG}.trigger.3.log"]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_task_triggers_older_streams_are_not_read_once_the_remote_store_failed(
    _, task_trigger, no_remote, triggerer_jobs
):
    triggerer_jobs.return_value = [4, 3, 2]
    no_remote.side_effect = OSError("connect timeout")

    messages = _read(trigger=task_trigger(None))

    assert no_remote.call_count == 1
    assert _events(messages)[:-1] == ["No logs found."]
    assert _events(messages)[-1].startswith("Could not read")
    assert messages[0].sources == [
        "Could not read remote logs: connect timeout",
        trigger_log_reader._REMOTE_NOT_READ_AFTER_FAILURE,
    ]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_task_triggers_streams_are_read_until_enough_lines(_, task_trigger, no_remote):
    read: list[str] = []
    no_remote.side_effect = _remote(
        {
            f"{TRY_LOG}.trigger.4.log": [_task_line(2, "a"), _task_line(3, "b")],
            f"{TRY_LOG}.trigger.3.log": [_task_line(1, "old")],
        },
        read,
    )

    messages = _read(trigger=task_trigger(None), tail_lines=2)

    no_remote.assert_called_once_with(f"{TRY_LOG}.trigger.", tail_lines=2)
    assert read == [f"{TRY_LOG}.trigger.4.log"]
    assert _events(messages) == ["a", "b"]
    assert messages[0].sources[-1] == "Older logs, of triggerer job 3, were not read."


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_task_trigger_back_on_a_triggerer_that_ran_it_before(
    _, task_trigger, no_remote, triggerer_jobs, triggerer_job_ends
):
    # Job 4 ran the trigger, job 5 took it over and stopped at 12:00:06, and job 4 runs it again.
    triggerer_jobs.return_value = [4, 5]
    triggerer_job_ends.return_value = {5: _at(6)}
    no_remote.side_effect = _remote(
        {
            f"{TRY_LOG}.trigger.4.log": [_task_line(s, f"job 4, {c}") for s, c in zip((1, 2, 7, 8), "abcd")],
            f"{TRY_LOG}.trigger.5.log": [_task_line(4, "job 5, a"), _task_line(5, "job 5, b")],
        }
    )

    messages = _read(trigger=task_trigger(None), tail_lines=4)

    assert _events(messages) == ["job 5, a", "job 5, b", "job 4, c", "job 4, d"]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_BYTES", 100)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_task_triggers_streams_share_one_byte_budget(_, task_trigger, no_remote, triggerer_jobs):
    triggerer_jobs.return_value = [4, 3]
    no_remote.return_value = (["stream"], [iter([_task_line(1, "older"), _task_line(2, "newer")])])

    messages = _read(trigger=task_trigger(None))

    # Job 4's stream alone is over the budget: job 3's is not read.
    assert no_remote.call_count == 1
    assert _events(messages) == ["newer"]
    assert messages[0].sources[-1] == trigger_log_reader._NOT_READ_PAST_CAP


def test_keep_newest_keeps_at_most_max_lines():
    assert trigger_log_reader._keep_newest(["a", "bb", "ccc"], 100, max_lines=2) == (["bb", "ccc"], 9)


def _cursor(offset, job_id=3, trigger_id=7, before=""):
    path = f"{_dir(job_id)}/trigger.log"
    mark = trigger_log_reader._mark(before.encode())
    return {"trigger_id": trigger_id, "job_id": job_id, "path": path, "offset": offset, "mark": mark}


def _watched(host, path, lines):
    """A file a cursor reads on in, on ``host``, where its ``lines`` end."""
    data = _bytes(lines)
    return {"host": host, "path": path, "offset": len(data), "mark": trigger_log_reader._mark(data)}


def _watched_at(cursor, host="trig-a"):
    """The live file a cursor was in, read on in on ``host`` from where it was."""
    return {"host": host, "path": cursor["path"], "offset": cursor["offset"], "mark": cursor["mark"]}


@pytest.mark.parametrize(
    ("live", "offset", "before"),
    [
        pytest.param(_live(_line(1, "x")), len(_line(1, "x")) + 1, f"{_line(1, 'x')}\n", id="whole-file"),
        pytest.param(
            _response(206, f"ial\n{_line(1, 'x')}\n{{partial", "bytes 9000-9999/10000"),
            10000 - len("{partial"),
            f"{_line(1, 'x')}\n",
            id="tail-of-a-file-ending-mid-line",
        ),
        pytest.param(_response(404, ""), 0, "", id="no-file-yet"),
    ],
)
@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_full_read_returns_a_cursor_past_the_last_whole_live_line(fetch, live, offset, before):
    fetch.side_effect = lambda url, path, **_: (
        live if path == f"{_dir(3)}/trigger.log" else _response(404, "")
    )

    _, cursor = _read((3, "trig-a"), read=read_trigger_logs_with_cursor)

    # With no line read, from the start of the files.
    assert cursor == {**_cursor(offset, before=before), **({} if offset else {"part": 0})}


@pytest.mark.usefixtures("no_remote")
def test_a_full_read_returns_no_line_past_its_cursor_from_a_log_folder_shared_with_the_triggerer(
    fetch, base_log_folder
):
    def live_read(url, path, **_):
        # The live read sees one line; the triggerer then logs another to the shared file.
        _write(base_log_folder / _dir(3) / "trigger.log", _line(1, "old"), _line(2, "new"))
        return _live(_line(1, "old")) if path == f"{_dir(3)}/trigger.log" else _response(404, "")

    _write(base_log_folder / _dir(3) / "trigger.log", _line(1, "old"))
    fetch.side_effect = live_read
    lines, cursor = _read((3, "trig-a"), read=read_trigger_logs_with_cursor)

    assert (_events(lines), cursor) == (
        ["old"],
        _cursor(len(_line(1, "old")) + 1, before=f"{_line(1, 'old')}\n"),
    )


@pytest.mark.usefixtures("base_log_folder")
@pytest.mark.parametrize("task", [False, True], ids=["watcher", "task"])
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_full_read_returns_no_line_past_its_cursor_from_the_stream_the_live_file_is_sent_to(
    _, fetch, no_remote, task_trigger, triggerer_jobs, task
):
    old, new = (
        json.dumps({**json.loads(_line(s, event)), "ti_id": "ti"}) for s, event in ((1, "old"), (2, "new"))
    )
    live = f"{TRY_LOG}.trigger.3.log" if task else f"{_dir(3)}/trigger.log"
    triggerer_jobs.return_value = [3]
    fetch.side_effect = lambda url, path, **_: _live(old) if path == live else _response(404, "")
    # The triggerer sends each line to the stream as it logs it: a line can land just after the live read.
    no_remote.side_effect = lambda path, tail_lines: ([path], [iter([old, new] if fetch.called else [old])])
    trigger = task_trigger((3, "trig-a")) if task else _trigger(7, (3, "trig-a"))
    lines, cursor = _read(trigger=trigger, read=read_trigger_logs_with_cursor)

    assert (_events(lines), cursor["offset"]) == (["old"], len(old) + 1)


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_no_cursor_without_a_live_triggerer(fetch):
    assert _read(read=read_trigger_logs_with_cursor)[1] is None
    fetch.assert_not_called()


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_no_cursor_when_a_longer_read_of_the_live_file_fails_after_a_shorter_one(fetch):
    data = _bytes([_line(1, "x" * 3000), _line(2, "y" * 3000)])
    reads = []

    def answer(url, path, **_):
        if path != f"{_dir(3)}/trigger.log":
            return _response(404, "")
        reads.append(path)
        if len(reads) > 1:
            raise requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead")
        # The last line is longer than the first read asks for: it reads again, asking for more.
        return _response(206, "", f"bytes {len(data) - 2048}-{len(data) - 1}/{len(data)}", data[-2048:])

    fetch.side_effect = answer
    messages, cursor = _read((3, "trig-a"), 1, read=read_trigger_logs_with_cursor)

    assert len(reads) == 2
    assert _events(messages)[-1].startswith(f"Could not read {_url(f'{_dir(3)}/trigger.log')}")
    assert cursor is None


def test_a_cursor_read_asks_only_the_live_file_from_its_offset(fetch, no_remote):
    before = f"{_line(3, 'old')}\n"
    start = 100 - len(before)
    fetch.return_value = _response(
        206, f"{before}{_line(4, 'new')}\n{{still being wri", f"bytes {start}-199/200"
    )

    messages, cursor, more = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _cursor(100, before=before))

    fetch.assert_called_once_with(
        _url(f"{_dir(3)}/trigger.log"),
        f"{_dir(3)}/trigger.log",
        headers={"Range": f"bytes={start}-{100 + trigger_log_reader.CURSOR_READ_MAX_BYTES - 1}"},
    )
    no_remote.assert_not_called()
    assert [m.event for m in messages] == ["new"]
    assert cursor == _cursor(100 + len(_line(4, "new")) + 1, before=f"{_line(4, 'new')}\n")
    assert not more


def _log_server(data: bytes):
    """Answer a Range request for the bytes ``data`` as a log server does."""

    def answer(url, path, headers):
        first, _, last = headers["Range"].removeprefix("bytes=").partition("-")
        if int(first) >= len(data):
            return _response(416, "", f"bytes */{len(data)}")
        end = min(int(last), len(data) - 1)
        return _response(206, "", f"bytes {first}-{end}/{len(data)}", data[int(first) : end + 1])

    return answer


def _read_on(cursor, max_reads=100):
    """Read with ``cursor`` again at once while there is more; return each read's lines, cursor and more."""
    reads = []
    for _ in range(max_reads):
        read = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor)
        assert read is not None
        reads.append(read)
        cursor = read[1]
        if not read[2]:
            return reads
    raise AssertionError(f"still more after {max_reads} reads")


@mock.patch.object(trigger_log_reader, "CURSOR_READ_MAX_BYTES", 1000)
def test_a_cursor_read_of_more_than_a_request_reads_on_from_its_last_whole_line(fetch):
    old = f"{_line(0, 'old')}\n"
    # Not a whole number of lines per read, and characters of more than one byte that a read can end inside.
    new = [
        json.dumps({"timestamp": f"2026-10-21T12:{i // 60:02d}:{i % 60:02d}Z", "event": f"é {i}"})
        for i in range(300)
    ]
    data = (old + "".join(f"{line}\n" for line in new)).encode()
    fetch.side_effect = _log_server(data)

    reads = _read_on(_cursor(len(old), before=old))

    assert sum(len(lines) for lines, _, _ in reads) == len(new)
    assert [m.event for lines, _, _ in reads for m in lines] == [f"é {i}" for i in range(300)]
    assert len(reads) > (len(data) - len(old)) // 1000
    assert [more for _, _, more in reads] == [True] * (len(reads) - 1) + [False]
    assert reads[-1][1]["offset"] == len(data)
    longest = max(len(line) for line in data.split(b"\n")) + 1
    for call in fetch.call_args_list:
        first, last = map(int, call.kwargs["headers"]["Range"].removeprefix("bytes=").split("-"))
        assert last - first < 1000 + longest


@pytest.mark.parametrize("written", [True, False], ids=["then-lines", "still-being-written"])
@mock.patch.object(trigger_log_reader, "CURSOR_READ_MAX_BYTES", 1000)
def test_a_line_longer_than_a_cursor_read_is_not_shown_and_the_lines_after_it_are(fetch, written):
    old, before, after = (f"{_line(s, e)}\n" for s, e in ((0, "old"), (1, "before"), (3, "after")))
    long = json.dumps({"timestamp": "2026-10-21T12:00:02Z", "event": "x" * 3500})
    data = (old + before + long + ("\n" + after if written else "")).encode()
    fetch.side_effect = _log_server(data)

    reads = _read_on(_cursor(len(old), before=old))

    shown = [m.event for lines, _, _ in reads for m in lines]
    if written:
        assert shown == ["before", trigger_log_reader._LINE_PAST_CURSOR_READ, "after"]
        assert reads[-1][1] == _cursor(len(data), before=after)
    else:
        assert shown == ["before", trigger_log_reader._LINE_PAST_CURSOR_READ]
        # It waits at the end of the file for the rest of the line, and reads nothing it read before.
        assert read_trigger_logs_since(_trigger(7, (3, "trig-a")), reads[-1][1]) == ([], reads[-1][1], False)


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_line_still_being_written_is_shown_once_whole_on_the_next_read(fetch):
    one, two = _line(1, "one"), _line(2, "two")
    # The triggerer is still writing the second line when the tab loads.
    fetch.side_effect = lambda url, path, **_: (
        _response(200, f"{one}\n{two[:20]}") if path == f"{_dir(3)}/trigger.log" else _response(404, "")
    )
    lines, cursor = _read((3, "trig-a"), read=read_trigger_logs_with_cursor)
    fetch.side_effect = None
    size = len(one) + len(two) + 2
    fetch.return_value = _response(206, f"{one}\n{two}\n", f"bytes 0-{size - 1}/{size}")
    since, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor, session=mock.Mock(spec=Session))

    assert (_events(lines), _events(since)) == (["one"], ["two"])


def test_a_cursor_read_of_a_file_replaced_by_a_longer_one_says_to_read_everything_again(fetch):
    # A rotation started a new file that has grown past the offset: the line before it is another one.
    before = f"{_line(3, 'old')}\n"
    fetch.return_value = _response(206, f"{_line(8, 'other')}\n{_line(9, 'newer')}\n", "bytes 50-199/400")
    trigger = _trigger(7, (3, "trig-a"), kind=TriggerKind.CALLBACK)

    assert read_trigger_logs_since(trigger, _cursor(100, before=before)) is None


@pytest.mark.parametrize(
    ("response", "offset", "expected"),
    [
        pytest.param(
            _response(206, "x\n", "bytes 98-99/100"),
            100,
            ([], _cursor(100, before="x\n"), False),
            id="nothing-new",
        ),
        pytest.param(
            _response(416, "", "bytes */100"), 100, None, id="file-replaced-by-one-as-long-as-the-offset"
        ),
        pytest.param(_response(404, ""), 0, ([], _cursor(0), False), id="waits-for-a-file-not-created-yet"),
        pytest.param(_response(404, ""), 100, None, id="file-gone"),
        pytest.param(_response(416, "", "bytes */40"), 100, None, id="file-replaced-by-a-shorter-one"),
        pytest.param(_response(200, "everything"), 100, None, id="range-not-served"),
        pytest.param(requests.exceptions.ConnectionError("refused"), 100, None, id="read-fails"),
    ],
)
def test_a_cursor_read_says_when_to_read_everything_again(fetch, response, offset, expected):
    fetch.side_effect = [response]
    before = "x\n" if offset else ""
    trigger = _trigger(7, (3, "trig-a"), kind=TriggerKind.CALLBACK)

    assert read_trigger_logs_since(trigger, _cursor(offset, before=before)) == expected


def test_a_cursor_read_of_another_triggers_cursor_reads_nothing(fetch):
    assert read_trigger_logs_since(_trigger(8, (3, "trig-a")), _cursor(100)) is None
    fetch.assert_not_called()


@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_log_server_answering_more_than_asked_is_not_read_past_it(fetch):
    # As one that ignores the range would, with the whole file.
    fetch.return_value = _live(*(_line(1, f"line {i}") for i in range(100)))

    messages = _read((3, "trig-a"), 1)

    assert _events(messages) == [
        "No logs found.",
        f"Could not read {_url(f'{_dir(3)}/trigger.log')}: the log server answered more than the 2048 bytes asked",
    ]
    fetch.return_value.close.assert_called()


@pytest.mark.parametrize("read", ["full-read", "token-read", "watcher-token-read"])
@pytest.mark.usefixtures("no_remote", "base_log_folder")
@mock.patch.object(trigger_log_reader, "LIVE_READ_MAX_SECONDS", -1)
def test_a_log_server_that_keeps_sending_is_read_for_at_most_the_live_read_deadline(fetch, read):
    fetch.return_value = _response(206, f"{_line(1, 'x')}\n", "bytes 0-99/100")

    if read == "full-read":
        assert _events(_read((3, "trig-a"), 1))[-1].endswith(": the log server took more than -1 s to answer")
    elif read == "token-read":
        trigger = _trigger(7, (3, "trig-a"), kind=TriggerKind.CALLBACK)
        assert read_trigger_logs_since(trigger, _cursor(0)) is None
    else:
        lines, cursor, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _cursor(0))
        assert [m.event for m in lines] == [trigger_log_reader._LOG_SERVER_NOT_READ]
        assert cursor == {**_cursor(0), "slow": True}
        fetch.assert_called_once()
    fetch.return_value.close.assert_called()


@pytest.mark.parametrize("token", [False, True], ids=["full-read", "token-read"])
@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_no_database_connection_is_held_while_a_log_server_is_read(fetch, token):
    session = mock.Mock(spec=Session, new=[], dirty=[], deleted=[])
    session.in_transaction.return_value = True
    committed_before_read = []
    fetch.side_effect = lambda *args, **kwargs: (
        committed_before_read.append(session.commit.called) or _response(404, "")
    )

    if token:
        read_trigger_logs_since(_trigger(7, (3, "trig-a")), _cursor(0), session=session)
    else:
        read_trigger_logs_with_cursor(_trigger(7, (3, "trig-a")), tail_lines=1, session=session)

    assert committed_before_read
    assert all(committed_before_read)


@pytest.mark.db_test
@pytest.mark.parametrize("token", [False, True], ids=["full-read", "token-read"])
@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_read_does_not_commit_the_changes_its_caller_has_not_flushed(fetch, triggerer_jobs, session, token):
    fetch.return_value = _response(404, "")
    # The read's own queries flush the caller's changes.
    triggerer_jobs.side_effect = lambda *args, session, **kwargs: session.flush() or []
    session.scalar(select(func.count(Job.id)))
    hostname = f"not-committed-{uuid.uuid4()}"
    session.add(Job(job_type="TriggererJob", hostname=hostname))

    if token:
        read_trigger_logs_since(_trigger(7, (3, "trig-a")), _cursor(0), session=session)
    else:
        read_trigger_logs_with_cursor(_trigger(7, (3, "trig-a")), tail_lines=1, session=session)

    session.rollback()
    assert not session.scalar(select(func.count(Job.id)).where(Job.hostname == hostname))


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "time", autospec=True)
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_remote_logs_are_read_for_at_most_the_remote_read_deadline(get_remote_task_log, time_mock, fetch):
    # Each look at the clock is 20 s later: the store answers the listing in time, then is still sending.
    time_mock.monotonic.side_effect = itertools.count(0, 20)
    remote_io = mock.Mock(spec=["stream"])
    remote_io.stream.return_value = (
        [f"s3://b/{_dir(3)}/trigger.log"],
        [iter([_line(1, "stored 1"), _line(2, "stored 2")])],
    )
    get_remote_task_log.return_value = remote_io
    fetch.side_effect = lambda url, path, **_: (
        _live(_line(3, "live")) if path == f"{_dir(3)}/trigger.log" else _response(404, "")
    )

    messages, _ = read_trigger_logs_with_cursor(
        _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
    )

    assert _events(messages) == ["live", "Could not read remote logs: a request reads them for at most 30 s"]


@pytest.mark.parametrize("token", [False, True], ids=["full-read", "token-read"])
@pytest.mark.usefixtures("no_remote", "base_log_folder")
def test_a_cursor_counts_the_bytes_of_lines_that_are_not_utf_8(fetch, token):
    line = _line(1, "x").encode().replace(b'"x"', b'"\xff"') + b"\n"
    text = line.decode(errors="replace")
    if token:
        fetch.return_value = _response(206, text, f"bytes 0-{len(line) - 1}/{len(line)}", line)
        _, cursor, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _cursor(0))
    else:
        fetch.side_effect = lambda url, path, **_: (
            _response(200, text, body=line) if path == f"{_dir(3)}/trigger.log" else _response(404, "")
        )
        _, cursor = _read((3, "trig-a"), read=read_trigger_logs_with_cursor)

    assert cursor["offset"] == len(line)


@pytest.mark.usefixtures("no_remote")
@mock.patch.object(trigger_log_reader, "READ_MAX_JOBS", 2)
def test_a_watcher_is_looked_for_in_at_most_as_many_more_jobs_found_only_in_the_local_folder(base_log_folder):
    for job_id in range(1, 6):
        _write(base_log_folder / f"{_dir(job_id)}/trigger.log", _line(job_id, f"job {job_id}"))

    messages = _read(None, 10)

    assert _events(messages) == ["job 4", "job 5"]
    assert "Local logs of triggerer jobs 1 to 3 were not read." in messages[0].sources


@pytest.mark.parametrize("other_big_read", [False, True], ids=["alone", "beside-another-big-read"])
@mock.patch.object(trigger_log_reader, "CURSOR_BIG_READ_BYTES", 10)
def test_a_big_cursor_read_waits_for_another_to_end(fetch, other_big_read):
    before = f"{_line(3, 'old')}\n"
    start = 100 - len(before)
    fetch.return_value = _response(206, f"{before}{_line(4, 'new')}\n", f"bytes {start}-199/200")
    read = functools.partial(read_trigger_logs_since, _trigger(7, (3, "trig-a")), _cursor(100, before=before))

    if other_big_read:
        with trigger_log_reader._big_cursor_read, pytest.raises(trigger_log_reader.TriggerLogsBusyError):
            read()
        fetch.return_value.iter_content.assert_not_called()
    else:
        assert _events(read()[0]) == ["new"]
    assert not trigger_log_reader._big_cursor_read.locked()


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "get_remote_task_log", autospec=True)
def test_a_remote_file_that_fails_while_read_loses_only_itself(get_remote_task_log):
    def refused():
        raise OSError("403 GET newest")
        yield

    remote_io = mock.Mock(spec=["stream"])
    remote_io.stream.return_value = (
        [f"gs://b/{_dir(9)}/trigger.log", f"gs://b/{_dir(10)}/trigger.log"],
        [iter([_line(1, "job 9")]), refused()],
    )
    get_remote_task_log.return_value = remote_io

    assert _events(_read(None, 3)) == ["job 9", "Could not read remote logs: 403 GET newest"]


_LIVE, _ROTATED = f"{_dir(3)}/trigger.log", f"{_dir(3)}/rotated/trigger.log"


def _part(number):
    return f"{_dir(3)}/rotated/trigger.{number:06d}.log"


def _lines(*events, second=0):
    return [_line(second + i, event) for i, event in enumerate(events)]


def _bytes(lines):
    return "".join(f"{line}\n" for line in lines).encode()


def _log_server_files(files):
    """Answer a Range request for any of ``files`` (path: lines) as a log server does; 404 for any other."""

    def answer(url, path, headers):
        if path not in files:
            return _response(404, "")
        return _log_server(_bytes(files[path]))(url, path, headers)

    return answer


_OLD, _MIDDLE, _NEW = (
    _lines("o0", "o1", "o2", "o3"),
    _lines("m0", "m1", second=10),
    _lines("n0", "n1", second=20),
)
# The tab last read up to and with o1.
_AFTER_O1 = _cursor(len(_bytes(_OLD[:2])), before=f"{_OLD[1]}\n")


@pytest.mark.parametrize(
    ("served", "listings", "shown"),
    [
        pytest.param({_ROTATED: _OLD}, [{}], ["o2", "o3"], id="rotated-file-on-the-triggerer"),
        pytest.param({_part(1): _OLD}, [{}], ["o2", "o3"], id="rotated-file-being-uploaded"),
        pytest.param({}, [{_part(1): _OLD}], ["o2", "o3"], id="rotated-file-stored"),
        pytest.param(
            {}, [{_part(1): _OLD, _part(2): _MIDDLE}], ["o2", "o3", "m0", "m1"], id="rotated-twice-stored"
        ),
        pytest.param(
            {_part(2): _MIDDLE},
            [{_part(1): _OLD}],
            ["o2", "o3", "m0", "m1"],
            id="rotated-twice-newest-uploading",
        ),
        pytest.param(
            {},
            [{_part(1): _OLD}, {_part(1): _OLD, _part(2): _MIDDLE}],
            ["o2", "o3", "m0", "m1"],
            id="next-part-stored-between-the-listing-and-its-read",
        ),
        pytest.param(
            {},
            [
                {_part(1): _OLD, _part(2): _MIDDLE},
                {_part(1): _OLD, _part(2): _MIDDLE, _part(3): _lines("x0", second=15)},
            ],
            ["o2", "o3", "m0", "m1", "x0"],
            id="next-part-stored-between-the-listing-and-its-read-after-older-parts",
        ),
        pytest.param(
            {_ROTATED: [*_NEW, _line(30, "n2")]},
            [{_part(1): _OLD}],
            ["o2", "o3"],
            id="live-file-rotated-again-after-its-read",
        ),
        # With delete_local_logs off, the triggerer empties a part once it is stored.
        pytest.param(
            {_part(1): _OLD, _part(2): []},
            [{_part(1): _OLD, _part(2): _MIDDLE}],
            ["o2", "o3", "m0", "m1"],
            id="next-part-emptied-on-the-triggerer-once-stored",
        ),
        pytest.param(
            {_part(1): [], _part(2): []},
            [{_part(1): _OLD, _part(2): _MIDDLE}],
            ["o2", "o3", "m0", "m1"],
            id="rotated-twice-stored-and-emptied-on-the-triggerer",
        ),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_a_rotation_reads_on_in_the_files_it_was_rotated_to(
    _, fetch, no_remote, served, listings, shown
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW, **served})
    answers = iter([_remote(listing) for listing in listings])
    no_remote.side_effect = lambda prefix, tail_lines: next(answers, _remote(listings[-1]))(
        prefix, tail_lines
    )

    lines, cursor, more = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == [*shown, "n0", "n1"]
    assert cursor == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")
    assert not more


@pytest.mark.parametrize(
    ("served", "stored"),
    [
        pytest.param({_LIVE: _NEW}, {_part(1): _OLD}, id="rotated-file-stored"),
        pytest.param({}, {_LIVE: _OLD}, id="live-file-stored-on-stop"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_reads_on_in_a_stored_file_whose_lines_keep_their_newline(
    _, fetch, no_remote, served, stored
):
    # As GCS gives a stored file: each line with its newline.
    fetch.side_effect = _log_server_files(served)
    no_remote.side_effect = _remote({path: [f"{line}\n" for line in lines] for path, lines in stored.items()})

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == ["o2", "o3", *(["n0", "n1"] if served else [])]


@pytest.mark.parametrize(
    ("big_bytes", "other_big_read"),
    [
        pytest.param(16 * 1024 * 1024, False, id="alone"),
        pytest.param(0, False, id="after-a-big-read-of-the-live-file"),
        pytest.param(16 * 1024 * 1024, True, id="beside-another-big-read"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_a_rotation_waits_for_another_big_read_to_end(
    _, fetch, no_remote, big_bytes, other_big_read
):
    fetch.side_effect = _log_server_files({_LIVE: [*_NEW, _line(30, "n2")], _ROTATED: _OLD})
    read = functools.partial(read_trigger_logs_since, _trigger(7, (3, "trig-a")), _AFTER_O1)

    with mock.patch.object(trigger_log_reader, "CURSOR_BIG_READ_BYTES", big_bytes):
        if other_big_read:
            with trigger_log_reader._big_cursor_read, pytest.raises(trigger_log_reader.TriggerLogsBusyError):
                read()
        else:
            assert [m.event for m in read()[0]] == ["o2", "o3", "n0", "n1", "n2"]
    assert not trigger_log_reader._big_cursor_read.locked()


def test_a_cursor_after_a_full_read_during_a_rotation_reads_on_after_the_rotated_lines_it_showed(
    fetch, no_remote
):
    # The live read sees o0 o1, then the file grows to o0..o3 and is rotated to part 1 before the read asks for it.
    on_owner = {_LIVE: _OLD[:2], _part(1): _OLD}

    def answer(url, path, headers, **_):
        if path not in on_owner:
            return _response(404, "")
        if headers["Range"].startswith("bytes=-"):
            return _live(*on_owner[path])
        return _log_server(_bytes(on_owner[path]))(url, path, headers)

    fetch.side_effect = answer
    messages, cursor = read_trigger_logs_with_cursor(
        _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
    )
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _part(1): _OLD})
    no_remote.side_effect = _remote({_part(1): _OLD})

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor, session=mock.Mock(spec=Session))

    assert _events(messages) == ["o0", "o1", "o2", "o3"]
    # It reads on in the file the live file was rotated to.
    assert cursor["part"] == 1
    assert [m.event for m in lines] == ["n0", "n1"]


@pytest.mark.parametrize("ending", ["", "\n"], ids=["lines-without-newline", "lines-with-newline"])
def test_a_cursor_after_a_full_read_during_a_rotation_reads_once_the_lines_of_a_part_stored_meanwhile(
    fetch, no_remote, ending
):
    # The live read sees o0 o1; the file then grows to o0..o3 and is rotated to part 1, stored after the read asked
    # the triggerer for its rotated files but before it lists the store again.
    def answer(url, path, headers, **_):
        return _live(*_OLD[:2]) if path == _LIVE else _response(404, "")

    listings = iter([{}, {_part(1): [f"{line}{ending}" for line in _OLD]}])
    no_remote.side_effect = lambda prefix, tail_lines: _remote(next(listings))(prefix, tail_lines)
    fetch.side_effect = answer
    messages, cursor = read_trigger_logs_with_cursor(
        _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
    )
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _part(1): _OLD})
    no_remote.side_effect = _remote({_part(1): _OLD})

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor, session=mock.Mock(spec=Session))

    assert _events(messages) + [m.event for m in lines] == ["o0", "o1", "o2", "o3", "n0", "n1"]


@pytest.mark.parametrize("streaming", [True, False], ids=["streaming-store", "file-store"])
def test_a_cursor_after_a_full_read_during_two_rotations_reads_on_after_the_rotated_lines_it_showed(
    fetch, no_remote, streaming
):
    # The live read sees o0 o1; the file grows to o0..o3 and is rotated before the read asks for the rotated file,
    # then it is rotated again, to m0 m1, before anything else asks for it.
    rotated_reads = []

    def answer(url, path, headers, **_):
        if path == _LIVE:
            return _live(*_OLD[:2])
        if path != _ROTATED:
            return _response(404, "")
        rotated_reads.append(path)
        return _live(*_OLD) if len(rotated_reads) == 1 else _log_server(_bytes(_MIDDLE))(url, path, headers)

    fetch.side_effect = answer
    with mock.patch.object(
        trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=streaming
    ):
        if streaming:
            no_remote.side_effect = _stream_store(list(_streamed(_OLD[:2])))
        messages, cursor = read_trigger_logs_with_cursor(
            _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
        )
        fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
        no_remote.side_effect = (
            _stream_store(list(_streamed([*_OLD, *_MIDDLE, *_NEW[:1]])))
            if streaming
            else _remote({_part(1): _OLD})
        )
        lines, _, _ = read_trigger_logs_since(
            _trigger(7, (3, "trig-a")), cursor, session=mock.Mock(spec=Session)
        )

    assert _events(messages) == ["o0", "o1", "o2", "o3"]
    assert [m.event for m in lines] == ["m0", "m1", "n0", "n1"]


def _lines_in_one_millisecond(*events, first=0):
    """Lines a watcher logs at once, a microsecond apart."""
    return [
        json.dumps({**json.loads(_line(1, event)), "timestamp": f"2026-10-21T12:00:01.000{first + i:03d}Z"})
        for i, event in enumerate(events)
    ]


@pytest.mark.parametrize(
    ("old", "middle"),
    [
        pytest.param(_OLD, _MIDDLE, id="lines-seconds-apart"),
        pytest.param(
            _lines_in_one_millisecond("o0", "o1", "o2", "o3"),
            _lines_in_one_millisecond("m0", "m1", first=4),
            id="lines-in-one-millisecond",
        ),
    ],
)
@pytest.mark.parametrize(
    "newer_on_the_triggerer", [False, True], ids=["both-stored", "newer-one-on-the-triggerer"]
)
def test_a_full_read_during_two_rotations_shows_no_line_of_the_file_after_the_one_the_live_file_was_rotated_to(
    fetch, no_remote, old, middle, newer_on_the_triggerer
):
    # The live read sees o0 o1; the file then grows to o0..o3 and is rotated to part 1, stored before the store is
    # listed again, and m0 m1 are rotated after it.
    on_owner = {_ROTATED: middle} if newer_on_the_triggerer else {}
    listing = {_part(1): old} if newer_on_the_triggerer else {_part(1): old, _part(2): middle}

    def answer(url, path, headers, **_):
        if path == _LIVE:
            return _live(*old[:2])
        return _live(*on_owner[path]) if path in on_owner else _response(404, "")

    listings = iter([{}, listing])
    no_remote.side_effect = lambda prefix, tail_lines: _remote(next(listings))(prefix, tail_lines)
    fetch.side_effect = answer
    messages, cursor = read_trigger_logs_with_cursor(
        _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
    )
    fetch.side_effect = _log_server_files({_LIVE: _NEW, **on_owner})
    no_remote.side_effect = _remote(listing)

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor, session=mock.Mock(spec=Session))

    assert _events(messages) == ["o0", "o1"]
    assert [m.event for m in lines] == ["o2", "o3", "m0", "m1", "n0", "n1"]


@pytest.mark.parametrize("streaming", [True, False], ids=["streaming-store", "file-store"])
def test_a_full_read_during_a_rotation_of_the_live_file_shows_the_file_before_it_from_the_store(
    fetch, no_remote, streaming
):
    # o0..o3 are stored, m0 m1 are the rotated file, and the live read sees n0; the live file then grows to n0 n1
    # and is rotated before the read asks for the rotated file: m0 m1 are only in the store, from now on.
    def answer(url, path, headers, **_):
        if path == _LIVE:
            return _live(*_NEW[:1])
        return _live(*_NEW) if path == _ROTATED else _response(404, "")

    fetch.side_effect = answer
    with mock.patch.object(
        trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=streaming
    ):
        if streaming:
            stream = iter([_streamed(_OLD), _streamed([*_OLD, *_MIDDLE, *_NEW])])
            no_remote.side_effect = lambda path, tail_lines: _stream_store(list(next(stream)))(
                path, tail_lines
            )
        else:
            listings = iter([{_part(1): _OLD}, {_part(1): _OLD, _part(2): _MIDDLE}])
            no_remote.side_effect = lambda prefix, tail_lines: _remote(next(listings))(prefix, tail_lines)
        messages, _ = read_trigger_logs_with_cursor(
            _trigger(7, (3, "trig-a")), tail_lines=3, session=mock.Mock(spec=Session)
        )

    assert _events(messages) == ["m1", "n0", "n1"]


def test_a_full_read_shows_a_part_stored_and_removed_from_the_triggerer_while_the_next_one_uploads(
    fetch, no_remote
):
    # The store lists part 1; part 2 is then stored and removed from the triggerer, while part 3 uploads there.
    stored_meanwhile = _lines("x0", "x1", second=6)
    on_owner = {_LIVE: _NEW, _part(3): _MIDDLE}
    fetch.side_effect = lambda url, path, headers, **_: (
        _live(*on_owner[path]) if path in on_owner else _response(404, "")
    )
    listings = iter([{_part(1): _OLD}, {_part(1): _OLD, _part(2): stored_meanwhile}])
    no_remote.side_effect = lambda prefix, tail_lines: _remote(next(listings))(prefix, tail_lines)

    messages, _ = read_trigger_logs_with_cursor(
        _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
    )

    assert _events(messages) == ["o0", "o1", "o2", "o3", "x0", "x1", "m0", "m1", "n0", "n1"]


@pytest.mark.parametrize("streaming", [True, False], ids=["streaming-store", "no-store"])
def test_a_cursor_after_a_full_read_that_found_no_watcher_file_reads_on_after_a_rotation_since(
    fetch, no_remote, streaming
):
    # The read comes as the live file is rotated: neither it nor a rotated file is there. Before the next read the
    # watcher logs m0 m1, which are rotated, then n0 n1.
    fetch.side_effect = lambda url, path, headers, **_: _response(404, "")
    with mock.patch.object(
        trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=streaming
    ):
        if streaming:
            no_remote.side_effect = _stream_store(list(_streamed(_OLD)))
        messages, cursor = read_trigger_logs_with_cursor(
            _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
        )
        fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
        if streaming:
            no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_MIDDLE, *_NEW])))
        lines, _, _ = read_trigger_logs_since(
            _trigger(7, (3, "trig-a")), cursor, session=mock.Mock(spec=Session)
        )

    assert _events(messages) == (["o0", "o1", "o2", "o3"] if streaming else ["No logs found."])
    assert [m.event for m in lines] == ["m0", "m1", "n0", "n1"]


@pytest.mark.parametrize(
    ("on_owner", "listings"),
    [
        pytest.param({_ROTATED: _OLD}, [{}], id="rotated-file-on-the-triggerer"),
        pytest.param({}, [{_part(1): _OLD}], id="rotated-file-stored"),
        pytest.param({}, [{}, {_part(1): _OLD}], id="rotated-file-stored-during-the-read"),
    ],
)
def test_a_cursor_after_a_full_read_of_a_live_file_with_no_line_yet_reads_on_after_a_rotation_since(
    fetch, no_remote, on_owner, listings
):
    # The live file was rotated just before the read, which finds it empty; it is rotated again before the next.
    def answer(url, path, headers, **_):
        if path == _LIVE:
            return _response(416, "", "bytes */0")
        if path not in on_owner:
            return _response(404, "")
        return _live(*on_owner[path])

    answers = iter(listings)
    no_remote.side_effect = lambda prefix, tail_lines: _remote(next(answers, listings[-1]))(
        prefix, tail_lines
    )
    fetch.side_effect = answer
    messages, cursor = read_trigger_logs_with_cursor(
        _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
    )
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = _remote({_part(1): _OLD, _part(2): _MIDDLE})

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor, session=mock.Mock(spec=Session))

    assert _events(messages) + [m.event for m in lines] == ["o0", "o1", "o2", "o3", "m0", "m1", "n0", "n1"]


def _long_lines(*events, second=0):
    """Lines longer than 4 KiB, all as long and ending alike, as a watcher that logs the same payload each poll."""
    return [
        json.dumps({**json.loads(line), "payload": "x" * 5000}) for line in _lines(*events, second=second)
    ]


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_tells_a_new_live_file_from_its_old_one_by_the_start_of_the_line_it_marks(
    _, fetch, no_remote
):
    old, new = _long_lines("o0", "o1", "o2", "o3"), _long_lines("n0", "n1", "n2", second=20)
    # The new live file has a line as long, ending alike, where the cursor's line ended in the old one.
    fetch.side_effect = _log_server_files({_LIVE: new, _ROTATED: old})

    lines, cursor, _ = read_trigger_logs_since(
        _trigger(7, (3, "trig-a")), _cursor(len(_bytes(old[:2])), before=f"{old[1]}\n")
    )

    assert [m.event for m in lines] == ["o2", "o3", "n0", "n1", "n2"]
    assert cursor == _cursor(len(_bytes(new)), before=f"{new[-1]}\n")


def test_a_full_read_stops_only_the_live_files_copy_at_the_live_read_end_not_a_part_with_a_line_alike_there(
    fetch, no_remote
):
    older, old = _long_lines("o0", "o1", "o2", "o3"), _long_lines("n0", "n1", "n2", second=20)
    # The live read sees n0 n1; the file then gets n2 and is rotated to part 2, stored before the store is listed
    # again. Part 1, an older file, has a line as long, ending alike, at the live read's end.
    fetch.side_effect = lambda url, path, **_: _live(*old[:2]) if path == _LIVE else _response(404, "")
    listings = iter([{}, {_part(1): older, _part(2): old}])
    no_remote.side_effect = lambda prefix, tail_lines: _remote(next(listings))(prefix, tail_lines)

    messages, _ = read_trigger_logs_with_cursor(
        _trigger(7, (3, "trig-a")), tail_lines=10, session=mock.Mock(spec=Session)
    )

    assert _events(messages) == ["o0", "o1", "o2", "o3", "n0", "n1"]


@pytest.mark.parametrize(
    ("stored", "shown"),
    [
        pytest.param({_part(2): _MIDDLE}, ["m0", "m1"], id="older-file-gone"),
        pytest.param({}, [], id="nothing-stored"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_a_rotation_says_lines_may_be_missing_when_it_finds_no_line_it_showed(
    _, fetch, no_remote, stored, shown
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = _remote(stored)

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == [trigger_log_reader._ROTATED_LINES_NOT_FOUND, *shown, "n0", "n1"]


def _streamed(lines, *, to_the_millisecond=False):
    """``lines`` as a streaming store gives them back: written again, and CloudWatch keeps their time to the ms."""
    for line in lines:
        fields = json.loads(line)
        if to_the_millisecond:
            fields["timestamp"] = datetime.datetime.fromisoformat(fields["timestamp"]).isoformat()
        yield json.dumps(dict(sorted(fields.items())), indent=None, separators=(", ", ": "))


def _stream_store(lines, asked=None):
    """Answer a stream's newest ``tail_lines`` of ``lines``, as Cloud Logging and CloudWatch do."""

    def answer(path, tail_lines):
        if asked is not None:
            asked.append(tail_lines)
        # A watcher's listing finds job 3's one stream, named after its live file.
        stream = f"{_dir(3)}/trigger.log" if path.endswith("/") else path
        return [f"Reading remote log for {stream}"], [iter(list(lines)[-tail_lines:])]

    return answer


_GONE = _lines("g0", "g1", second=5)


@pytest.mark.parametrize("to_the_millisecond", [False, True], ids=["cloud-logging", "cloudwatch"])
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_reads_the_files_a_rotation_took_off_the_triggerer_from_a_streaming_store(
    _, fetch, no_remote, to_the_millisecond
):
    # Rotated twice since the last read: only the newest rotated file is still on the triggerer.
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    stored = [*_OLD, *_GONE, *_MIDDLE, *_NEW[:1]]
    no_remote.side_effect = _stream_store(list(_streamed(stored, to_the_millisecond=to_the_millisecond)))

    lines, cursor, more = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == ["o2", "o3", "g0", "g1", "m0", "m1", "n0", "n1"]
    assert cursor == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")
    assert not more


@mock.patch.object(trigger_log_reader, "STREAM_READ_FIRST_LINES", 2)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_asks_a_streaming_store_for_more_lines_until_it_finds_the_one_it_showed(
    _, fetch, no_remote
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    asked: list[int] = []
    no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_GONE, *_MIDDLE])), asked)

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == ["o2", "o3", "g0", "g1", "m0", "m1", "n0", "n1"]
    assert asked == [2, 8]


@pytest.mark.parametrize(
    "stored",
    [
        pytest.param([*_OLD[2:], *_GONE, *_MIDDLE], id="line-shown-no-longer-in-the-store"),
        pytest.param([*_GONE, *_MIDDLE], id="nothing-of-the-file-in-the-store"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_says_lines_may_be_missing_when_a_streaming_store_lacks_the_line_it_showed(
    _, fetch, no_remote, stored
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = _stream_store(list(_streamed(stored)))

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == [trigger_log_reader._ROTATED_LINES_NOT_FOUND, "m0", "m1", "n0", "n1"]


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(OSError("refused"), id="store-fails"),
        pytest.param(([f"Could not read {_LIVE}: refused"], []), id="store-could-not-read"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_says_lines_may_be_missing_when_a_streaming_store_fails(
    _, fetch, no_remote, answer
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = [answer]

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == [trigger_log_reader._ROTATED_LINES_NOT_FOUND, "m0", "m1", "n0", "n1"]


@mock.patch.object(trigger_log_reader, "STREAM_LAG_MAX_SECONDS", 10**10)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_waits_for_a_streaming_store_behind_the_triggerer_and_reads_on_once_it_has_caught_up(
    _, fetch, no_remote
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    # The store does not have g1 yet, nor the first line of the rotated file still on the triggerer, until the third.
    no_remote.side_effect = _stream_reads([*_OLD, *_GONE[:1]], [*_OLD, *_GONE[:1]], [*_OLD, *_GONE, *_MIDDLE])
    trigger = _trigger(7, (3, "trig-a"))

    reads = [read_trigger_logs_since(trigger, _AFTER_O1)]
    reads += [read_trigger_logs_since(trigger, reads[-1][1]) for _ in range(2)]

    assert [[m.event for m in read[0]] for read in reads] == [
        [],
        [],
        ["o2", "o3", "g0", "g1", "m0", "m1", "n0", "n1"],
    ]
    assert reads[1] == ([], reads[0][1], False)


@mock.patch.object(trigger_log_reader, "STREAM_LAG_MAX_SECONDS", 10**10)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_before_its_files_waits_for_a_streaming_store_behind_their_first_and_reads_on(
    _, fetch, no_remote
):
    # Rotated faster than the store catches up: it never has yet the first line of the oldest file on the triggerer.
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    stored = [*_OLD, *_GONE[:1]]
    no_remote.side_effect = lambda path, tail_lines: _stream_store(list(_streamed(stored)))(path, tail_lines)
    trigger = _trigger(7, (3, "trig-a"))

    first, cursor, _ = read_trigger_logs_since(trigger, _start_cursor(3))
    stored[:] = [*_OLD, *_GONE, *_MIDDLE]
    rest = []
    while True:
        lines, cursor, more = read_trigger_logs_since(trigger, cursor)
        rest += [m.event for m in lines]
        if not more:
            break

    assert ([m.event for m in first], rest) == (
        [],
        ["o0", "o1", "o2", "o3", "g0", "g1", "m0", "m1", "n0", "n1"],
    )


@pytest.mark.parametrize(
    ("start", "before"),
    [
        pytest.param(True, ["o0", "o1", "o2", "o3", "g0", "g1"], id="from-their-start"),
        pytest.param(False, ["o2", "o3", "g0", "g1"], id="from-a-rotated-file"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_never_reads_past_the_files_on_the_triggerer_in_a_streaming_store_without_their_first(
    _, fetch, no_remote, start, before
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    # The store never got the first line of the oldest file still on the triggerer, only the lines after it.
    no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_GONE, *_MIDDLE[1:], *_NEW])))
    trigger = _trigger(7, (3, "trig-a"))

    with mock.patch.object(trigger_log_reader, "STREAM_LAG_MAX_SECONDS", 10**10):
        first, cursor, _ = read_trigger_logs_since(trigger, _start_cursor(3) if start else _AFTER_O1)
        waiting = read_trigger_logs_since(trigger, cursor)
    with mock.patch.object(trigger_log_reader, "STREAM_LAG_MAX_SECONDS", 0):
        rest, _, _ = read_trigger_logs_since(trigger, cursor)

    assert (first, waiting) == ([], ([], cursor, False))
    assert [m.event for m in rest] == [
        *before,
        trigger_log_reader._ROTATED_LINES_NOT_FOUND,
        "m0",
        "m1",
        "n0",
        "n1",
    ]


@mock.patch.object(trigger_log_reader, "STREAM_LAG_MAX_SECONDS", 15)
@mock.patch.object(trigger_log_reader, "time", autospec=True)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_waits_for_a_streaming_store_behind_the_triggerer_from_when_a_read_first_found_it_so(
    _, time_mock, fetch, no_remote
):
    time_mock.monotonic.return_value = 0
    trigger = _trigger(7, (3, "trig-a"))
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_GONE])))
    time_mock.time.return_value = _at(21).timestamp()
    first, cursor, _ = read_trigger_logs_since(trigger, _AFTER_O1)
    # Rotated again before the store had m0, which it never gets: the files here start with a line just logged.
    fetch.side_effect = _log_server_files({_LIVE: _lines("q0", "q1", second=30), _ROTATED: _NEW})
    no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_GONE, *_MIDDLE[1:]])))
    time_mock.time.return_value = _at(35).timestamp()
    waiting, cursor, _ = read_trigger_logs_since(trigger, cursor)
    time_mock.time.return_value = _at(36).timestamp()
    rest, _, _ = read_trigger_logs_since(trigger, cursor)

    assert (first, waiting) == ([], [])
    assert [m.event for m in rest] == [
        "o2",
        "o3",
        "g0",
        "g1",
        "m1",
        trigger_log_reader._ROTATED_LINES_NOT_FOUND,
        "n0",
        "n1",
        "q0",
        "q1",
    ]


# How far this clock is past the triggerer's, whose clock the lines' times are on.
_SKEWS = [
    pytest.param(90, id="triggerer-90s-behind"),
    pytest.param(30, id="triggerer-30s-behind"),
    pytest.param(0, id="in-sync"),
    pytest.param(-90, id="triggerer-90s-ahead"),
]


def _ms(at: datetime.datetime) -> int:
    return int(at.timestamp() * 1000)


@pytest.mark.parametrize("skew", _SKEWS)
@mock.patch.object(trigger_log_reader, "time", autospec=True)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_waits_for_a_streaming_store_behind_the_triggerer_whatever_its_clock_says(
    _, time_mock, fetch, no_remote, skew
):
    time_mock.monotonic.return_value = 0
    trigger = _trigger(7, (3, "trig-a"))
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    # The store does not have g1 yet, nor the first line of the rotated file still on the triggerer.
    stored = [*_OLD, *_GONE[:1]]
    no_remote.side_effect = lambda path, tail_lines: _stream_store(list(_streamed(stored)))(path, tail_lines)
    found_behind = _at(21) + datetime.timedelta(seconds=skew)

    reads = []
    for seconds in (0, 59):
        time_mock.time.return_value = (found_behind + datetime.timedelta(seconds=seconds)).timestamp()
        reads.append(read_trigger_logs_since(trigger, reads[-1][1] if reads else _AFTER_O1))
    stored[:] = [*_OLD, *_GONE, *_MIDDLE]
    caught_up, _, _ = read_trigger_logs_since(trigger, reads[-1][1])

    assert reads == [([], {**_AFTER_O1, "behind": _ms(found_behind)}, False)] * 2
    assert [m.event for m in caught_up] == ["o2", "o3", "g0", "g1", "m0", "m1", "n0", "n1"]


@pytest.mark.parametrize("skew", _SKEWS)
@mock.patch.object(trigger_log_reader, "time", autospec=True)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_says_lines_may_be_missing_once_a_streaming_store_stayed_behind_a_while_by_this_clock(
    _, time_mock, fetch, no_remote, skew
):
    time_mock.monotonic.return_value = 0
    trigger = _trigger(7, (3, "trig-a"))
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_GONE[:1]])))
    found_behind = _at(21) + datetime.timedelta(seconds=skew)

    time_mock.time.return_value = found_behind.timestamp()
    first, cursor, _ = read_trigger_logs_since(trigger, _AFTER_O1)
    time_mock.time.return_value = (found_behind + datetime.timedelta(seconds=60)).timestamp()
    rest, _, _ = read_trigger_logs_since(trigger, cursor)

    assert first == []
    assert [m.event for m in rest] == [
        "o2",
        "o3",
        "g0",
        trigger_log_reader._ROTATED_LINES_NOT_FOUND,
        "m0",
        "m1",
        "n0",
        "n1",
    ]


@mock.patch.object(trigger_log_reader, "time", autospec=True)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_waiting_from_later_than_now_waits_for_a_streaming_store_from_now(
    _, time_mock, fetch, no_remote
):
    # As a cursor that counted its wait from a line's time, on a triggerer's clock ahead of this one.
    time_mock.monotonic.return_value = 0
    trigger = _trigger(7, (3, "trig-a"))
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_GONE[:1]])))
    now = _at(21)
    cursor = {**_AFTER_O1, "behind": _ms(now + datetime.timedelta(seconds=90))}

    time_mock.time.return_value = now.timestamp()
    waiting = read_trigger_logs_since(trigger, cursor)
    time_mock.time.return_value = (now + datetime.timedelta(seconds=60)).timestamp()
    rest, _, _ = read_trigger_logs_since(trigger, waiting[1])

    assert waiting == ([], {**_AFTER_O1, "behind": _ms(now)}, False)
    assert trigger_log_reader._ROTATED_LINES_NOT_FOUND in [m.event for m in rest]


@mock.patch.object(trigger_log_reader, "STREAM_LAG_MAX_SECONDS", 0)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_says_lines_may_be_missing_once_a_streaming_store_stays_behind_the_triggerer(
    _, fetch, no_remote
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_GONE[:1]])))

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == [
        "o2",
        "o3",
        "g0",
        trigger_log_reader._ROTATED_LINES_NOT_FOUND,
        "m0",
        "m1",
        "n0",
        "n1",
    ]


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_waits_for_a_line_in_the_new_live_file_to_read_a_streaming_store_up_to_it(
    _, fetch, no_remote
):
    fetch.side_effect = _log_server_files({_LIVE: []})
    no_remote.side_effect = _stream_store(list(_streamed(_OLD)))

    assert read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1) == ([], _AFTER_O1, False)
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = _stream_store(list(_streamed([*_OLD, *_NEW])))
    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == ["o2", "o3", "n0", "n1"]


def _stream_reads(*answers, to_the_millisecond=False):
    """Answer each read of a stream with the next of ``answers``, as a streaming store that gets more lines."""
    reads = iter(answers)
    # The watcher's listing finds the job's one stream, named after its live file; a read again asks for it by name.
    return lambda path, tail_lines: (
        [f"Reading remote log for {f'{_dir(3)}/trigger.log' if path.endswith('/') else path}"],
        [iter(list(_streamed(next(reads), to_the_millisecond=to_the_millisecond))[-tail_lines:])],
    )


def _on_owner(files):
    return lambda url, path, **_: _live(*files[path]) if path in files else _response(404, "")


@pytest.mark.parametrize("to_the_millisecond", [False, True], ids=["cloud-logging", "cloudwatch"])
@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_reads_a_streaming_store_again_for_the_lines_rotated_off_the_triggerer_meanwhile(
    _, fetch, no_remote, to_the_millisecond
):
    fetch.side_effect = _on_owner({_LIVE: _NEW, _ROTATED: _MIDDLE})
    # Read before the triggerer, which rotated g0 g1 off since; read again, the store has them, and a newer line.
    no_remote.side_effect = _stream_reads(
        _OLD, [*_OLD, *_GONE, *_MIDDLE, *_NEW, _line(22, "n2")], to_the_millisecond=to_the_millisecond
    )

    messages, cursor = _read((3, "trig-a"), 20, read=read_trigger_logs_with_cursor)

    assert _events(messages) == ["o0", "o1", "o2", "o3", "g0", "g1", "m0", "m1", "n0", "n1"]
    assert cursor == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")
    assert no_remote.call_count == 2


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_keeps_the_first_streaming_store_read_when_the_second_starts_later(
    _, fetch, no_remote
):
    fetch.side_effect = _on_owner({_LIVE: _NEW, _ROTATED: _MIDDLE})
    # Read again, the store's newest lines start in the first read's: together they join the triggerer's.
    no_remote.side_effect = _stream_reads(_OLD, [*_OLD[2:], *_GONE, *_MIDDLE, *_NEW, _line(22, "n2")])

    assert _events(_read((3, "trig-a"), 20)) == ["o0", "o1", "o2", "o3", "g0", "g1", "m0", "m1", "n0", "n1"]


@pytest.mark.parametrize(
    ("again", "shown"),
    [
        pytest.param(_OLD, [], id="store-has-nothing-newer"),
        pytest.param([*_OLD, *_GONE[:1]], ["g0"], id="store-still-behind"),
        # A newest-lines read of a store that got more lines since starts after them: none before them, none lost.
        pytest.param([*_MIDDLE[1:], *_NEW, _line(22, "n2")], [], id="store-moved-past-them"),
        # It starts with them: it doesn't have the lines between the first read's and them.
        pytest.param([*_MIDDLE, *_NEW, _line(22, "n2")], [], id="store-moved-to-them"),
    ],
)
@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_says_lines_may_be_missing_when_a_streaming_store_still_lacks_them(
    _, fetch, no_remote, again, shown
):
    fetch.side_effect = _on_owner({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = _stream_reads(_OLD, again)

    lines = ["o0", "o1", "o2", "o3", *shown, "m0", "m1", "n0", "n1"]
    assert _events(_read((3, "trig-a"), 20)) == [*lines, trigger_log_reader._ROTATED_OFF_NOT_STORED]


@pytest.mark.parametrize(
    ("again", "shown"),
    [
        pytest.param(
            [*_GONE, *_MIDDLE, *_NEW], ["g0", "g1", "m0", "m1", "n0", "n1"], id="store-has-them-now"
        ),
        pytest.param(
            [],
            ["m0", "m1", "n0", "n1", trigger_log_reader._ROTATED_OFF_NOT_STORED],
            id="store-still-has-none",
        ),
    ],
)
@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_reads_a_streaming_store_again_when_it_had_no_line_of_the_job_yet(
    _, fetch, no_remote, again, shown
):
    fetch.side_effect = _on_owner({_LIVE: _NEW, _ROTATED: _MIDDLE})
    # A new job: the store had none of its lines yet when g0 g1 rotated off the triggerer.
    no_remote.side_effect = _stream_reads([], again)

    assert _events(_read((3, "trig-a"), 20)) == shown
    assert no_remote.call_count == 2


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_of_only_its_live_file_does_not_say_lines_may_be_missing_from_a_streaming_store(
    _, fetch, no_remote
):
    # A new triggerer job, which sends its lines to the store a while after it logs them: nothing rotated yet.
    fetch.side_effect = _on_owner({_LIVE: _NEW})
    no_remote.side_effect = _stream_reads([], [])

    assert _events(_read((3, "trig-a"), 20)) == ["n0", "n1"]
    assert no_remote.call_count == 1


@pytest.mark.parametrize(
    ("again", "shown"),
    [
        pytest.param([*_OLD, *_MIDDLE, *_NEW, _line(22, "n2")], ["m0", "m1"], id="store-has-them-now"),
        pytest.param(_OLD, [], id="store-still-behind"),
    ],
)
@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_reads_a_streaming_store_again_when_it_has_lines_before_the_live_file_only(
    _, fetch, no_remote, again, shown
):
    # The rotated file was removed once uploaded, as with delete_local_logs, before the store had m0 m1.
    fetch.side_effect = _on_owner({_LIVE: _NEW})
    no_remote.side_effect = _stream_reads(_OLD, again)

    notice = [] if shown else [trigger_log_reader._ROTATED_OFF_NOT_STORED]
    assert _events(_read((3, "trig-a"), 20)) == ["o0", "o1", "o2", "o3", *shown, "n0", "n1", *notice]
    assert no_remote.call_count == 2


@pytest.mark.parametrize(
    ("again", "shown"),
    [
        pytest.param([*_MIDDLE, *_NEW], ["m0", "m1", "n0", "n1"], id="store-has-them-now"),
        pytest.param([], ["n0", "n1", trigger_log_reader._ROTATED_OFF_NOT_STORED], id="store-still-has-none"),
    ],
)
@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_of_a_new_job_whose_rotated_file_is_gone_reads_a_streaming_store_again(
    _, fetch, no_remote, again, shown
):
    # The store had none of the job's lines yet; the rotated file was removed once uploaded, its rotation marked.
    fetch.side_effect = _on_owner({_LIVE: _NEW, get_trigger_log_rotated_mark_path(_LIVE): []})
    no_remote.side_effect = _stream_reads([], again)

    assert _events(_read((3, "trig-a"), 20)) == shown
    assert no_remote.call_count == 2


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_does_not_read_a_streaming_store_again_once_it_could_not_be_read(
    _, fetch, no_remote
):
    fetch.side_effect = _on_owner({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = RuntimeError("403 GET newest")

    assert _events(_read((3, "trig-a"), 20)) == [
        "m0",
        "m1",
        "n0",
        "n1",
        "Could not read remote logs: 403 GET newest",
    ]
    assert no_remote.call_count == 1


@pytest.mark.parametrize(
    ("stored", "tail_lines", "shown"),
    [
        pytest.param(
            [*_OLD, *_GONE, *_MIDDLE],
            20,
            ["o0", "o1", "o2", "o3", "g0", "g1"],
            id="store-has-the-files-lines",
        ),
        pytest.param(_OLD, 4, [], id="files-have-enough-lines"),
    ],
)
@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_full_read_reads_a_streaming_store_once_when_it_joins_the_triggerers_files(
    _, fetch, no_remote, stored, tail_lines, shown
):
    fetch.side_effect = _on_owner({_LIVE: _NEW, _ROTATED: _MIDDLE})
    no_remote.side_effect = _stream_reads(stored)

    assert _events(_read((3, "trig-a"), tail_lines)) == [*shown, "m0", "m1", "n0", "n1"]
    assert no_remote.call_count == 1


@pytest.mark.parametrize(
    ("stream", "first", "before"),
    [
        pytest.param(
            [_line(4, "s4"), _MIDDLE[0], _line(10, "another line of that second")],
            _MIDDLE[0],
            ([_line(4, "s4")], True),
            id="ends-at-that-line-not-one-of-the-same-time",
        ),
        pytest.param(_MIDDLE, _MIDDLE[0], ([], True), id="starts-there"),
        pytest.param([_line(4, "s4"), *_NEW], _MIDDLE[0], ([_line(4, "s4")], True), id="before-and-after"),
        pytest.param(_NEW, _MIDDLE[0], ([], False), id="starts-after"),
        pytest.param(
            [_line(4, "s4"), "a line with no time"],
            _MIDDLE[0],
            ([_line(4, "s4"), "a line with no time"], False),
            id="ends-before",
        ),
        pytest.param(
            [_line(4, "s4")], "a line with no time", ([_line(4, "s4")], True), id="no-time-to-look-for"
        ),
    ],
)
def test_a_streams_lines_before_the_oldest_file_on_the_triggerer_are_those_before_its_first_line(
    stream, first, before
):
    assert trigger_log_reader._get_lines_before(stream, first) == before


@pytest.mark.parametrize("live", [pytest.param([], id="emptied"), pytest.param(None, id="removed")])
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_during_its_triggerers_stop_reads_on_in_the_stored_live_file(
    _, fetch, no_remote, live
):
    # The stopping triggerer stored the live file, then emptied or removed it.
    fetch.side_effect = _log_server_files({} if live is None else {_LIVE: live})
    no_remote.side_effect = _remote({_LIVE: _OLD})

    lines, cursor, more = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)
    # Then lines are logged to the live file again.
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    newer, cursor, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor)
    again, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor)

    assert [m.event for m in lines] == ["o2", "o3"]
    assert not more
    assert [m.event for m in newer] == ["n0", "n1"]
    assert again == []


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_a_rotation_says_lines_may_be_missing_when_the_store_fails(
    _, fetch, no_remote
):
    def failing():
        raise OSError("refused")
        yield

    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = lambda prefix, tail_lines: ([f"s3://b/{_part(1)}"], [failing()])

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == [trigger_log_reader._ROTATED_LINES_NOT_FOUND, "n0", "n1"]


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_a_rotation_to_a_file_with_no_line_yet_follows_the_next_rotation(
    _, fetch, no_remote
):
    fetch.side_effect = _log_server_files({})
    no_remote.side_effect = _remote({_part(1): _OLD})
    first = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)
    # That file filled up and was rotated too before the next read.
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = _remote({_part(1): _OLD, _part(2): _MIDDLE})
    second = read_trigger_logs_since(_trigger(7, (3, "trig-a")), first[1])

    assert [m.event for m in first[0]] == ["o2", "o3"]
    assert [m.event for m in second[0]] == ["m0", "m1", "n0", "n1"]


_BIG = _lines(*(f"b{i}" for i in range(40)))
# Room for about five lines of _BIG a read.
_READ = 500


def _events_read_on(cursor):
    reads = _read_on(cursor)
    return reads, [m.event for read in reads for m in read[0]]


@pytest.mark.parametrize("shown", [2, 30], ids=["near-its-start", "past-the-most-a-request-keeps"])
@pytest.mark.parametrize("where", ["rotated", "uploading", "stored"])
@mock.patch.object(trigger_log_reader, "READ_MAX_BYTES", 2000)
@mock.patch.object(trigger_log_reader, "CURSOR_READ_MAX_BYTES", _READ)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_a_rotation_pages_through_a_rotated_file_longer_than_a_read(
    _, fetch, no_remote, where, shown
):
    served = {"rotated": {_ROTATED: _BIG}, "uploading": {_part(1): _BIG}, "stored": {}}[where]
    fetch.side_effect = _log_server_files({_LIVE: _NEW, **served})
    no_remote.side_effect = _remote({_part(1): _BIG} if where == "stored" else {})

    reads, events = _events_read_on(_cursor(len(_bytes(_BIG[:shown])), before=f"{_BIG[shown - 1]}\n"))

    assert events == [f"b{i}" for i in range(shown, 40)] + ["n0", "n1"]
    assert max(len(read[0]) for read in reads) <= _READ // len(_bytes(_BIG[:1]))
    assert reads[-1][1] == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")


@mock.patch.object(trigger_log_reader, "CURSOR_READ_MAX_BYTES", _READ)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_in_a_rotated_file_reads_on_in_it_once_it_is_numbered_and_stored(
    _, fetch, no_remote
):
    served = {_LIVE: _NEW, _ROTATED: _BIG}
    fetch.side_effect = _log_server_files(served)
    first = read_trigger_logs_since(
        _trigger(7, (3, "trig-a")), _cursor(len(_bytes(_BIG[:2])), before=f"{_BIG[1]}\n")
    )
    # Uploaded as part 1 and removed from the triggerer before the next read.
    del served[_ROTATED]
    no_remote.side_effect = _remote({_part(1): _BIG})

    reads, events = _events_read_on(first[1])

    assert first[2]
    assert [m.event for m in first[0]] + events == [f"b{i}" for i in range(2, 40)] + ["n0", "n1"]


@mock.patch.object(trigger_log_reader, "READ_MAX_BYTES", 100)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_many_rotations_looks_for_its_file_over_several_answers(
    _, fetch, no_remote
):
    newer = {_part(n): _lines(f"p{n}", second=10 * n) for n in range(2, 6)}
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = _remote({_part(1): _OLD, **newer})

    reads, events = _events_read_on(_AFTER_O1)

    assert events == ["o2", "o3", "p2", "p3", "p4", "p5", "n0", "n1"]
    assert not reads[0][0]
    assert reads[0][2]


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_says_lines_may_be_missing_when_the_next_rotated_file_is_gone(
    _, fetch, no_remote
):
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = _remote({_part(1): _OLD, _part(3): _MIDDLE})

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), {**_AFTER_O1, "part": 1})

    assert [m.event for m in lines] == [
        "o2",
        "o3",
        trigger_log_reader._ROTATED_LINES_NOT_FOUND,
        "m0",
        "m1",
        "n0",
        "n1",
    ]


def _within_a_second(count, second, prefix):
    """``count`` lines logged a millisecond apart within ``second``."""
    return [
        json.dumps(
            {"timestamp": f"2026-10-21T12:00:{second:02d}.{i:03d}Z", "event": f"{prefix}{i}", "trigger_id": 7}
        )
        for i in range(count)
    ]


def _assert_each_read_keeps_at_most_a_read(reads, *lines):
    sizes = {json.loads(line)["event"]: len(_bytes([line])) for line in lines}
    assert len(reads) > 2
    for read in reads:
        assert sum(sizes[m.event] for m in read[0]) <= _READ


_MANY_GONE = _within_a_second(30, 5, "g")


@mock.patch.object(trigger_log_reader, "CURSOR_READ_MAX_BYTES", _READ)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_pages_through_a_streaming_stores_lines_longer_than_a_read(_, fetch, no_remote):
    # Rotated twice since the last read, after logging more than a read keeps: only the store has those lines.
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    stored = [*_OLD, *_MANY_GONE, *_MIDDLE, *_NEW[:1]]
    no_remote.side_effect = _stream_store(list(_streamed(stored)))

    reads, events = _events_read_on(_AFTER_O1)

    assert events == ["o2", "o3", *(f"g{i}" for i in range(30)), "m0", "m1", "n0", "n1"]
    _assert_each_read_keeps_at_most_a_read(reads, *stored, *_NEW)
    assert reads[-1][1] == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")


@mock.patch.object(trigger_log_reader, "STREAM_READ_FIRST_LINES", 4)
@mock.patch.object(trigger_log_reader, "CURSOR_READ_MAX_BYTES", _READ)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_finds_its_line_past_newer_streamed_lines_longer_than_a_read(
    _, fetch, no_remote
):
    # The store's newest lines that don't have the tab's line already hold more than a read keeps.
    fetch.side_effect = _log_server_files({_LIVE: _NEW, _ROTATED: _MIDDLE})
    stored = [*_OLD, *_MANY_GONE, *_MIDDLE, *_NEW[:1]]
    asked: list[int] = []
    no_remote.side_effect = _stream_store(list(_streamed(stored)), asked)

    reads, events = _events_read_on(_AFTER_O1)

    assert events == ["o2", "o3", *(f"g{i}" for i in range(30)), "m0", "m1", "n0", "n1"]
    _assert_each_read_keeps_at_most_a_read(reads, *stored, *_NEW)
    assert asked[:3] == [4, 16, 64]


@mock.patch.object(trigger_log_reader, "CURSOR_READ_MAX_BYTES", _READ)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_skips_a_rotated_line_longer_than_a_read_and_says_so_once(_, fetch, no_remote):
    long = json.dumps({"timestamp": "2026-10-21T12:00:02Z", "event": "x" * 1200})
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = _remote({_part(1): [*_OLD[:2], long, _OLD[3]]})

    _, events = _events_read_on(_AFTER_O1)

    assert events == [trigger_log_reader._LINE_PAST_CURSOR_READ, "o3", "n0", "n1"]


def _cut_off():
    """A log server's answer that stops after its headers, as when its file moved before it was opened."""

    def stop():
        raise requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead")
        yield

    response = _response(206, "", "bytes 0-99/100")
    response.iter_content.side_effect = lambda chunk_size: stop()
    return response


@pytest.mark.parametrize(
    ("moved", "before", "after", "stored"),
    [
        pytest.param(
            _ROTATED, {_LIVE: _NEW, _ROTATED: _OLD}, {_LIVE: _NEW}, {_part(1): _OLD}, id="rotated-file-stored"
        ),
        pytest.param(_LIVE, {_LIVE: _OLD}, {_LIVE: _NEW, _ROTATED: _OLD}, {}, id="live-file-rotated"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_reads_on_when_a_file_moves_while_the_log_server_answers(
    _, fetch, no_remote, moved, before, after, stored
):
    served = [before]

    def answer(url, path, headers):
        if path == moved and served[0] is before:
            served[0] = after
            return _cut_off()
        return _log_server_files(served[0])(url, path, headers)

    fetch.side_effect = answer
    no_remote.side_effect = _remote(stored)

    lines, cursor, more = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == ["o2", "o3", "n0", "n1"]
    assert cursor == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")
    assert not more


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(requests.ConnectionError("refused"), id="unreachable"),
        pytest.param(requests.ReadTimeout("timed out"), id="timed-out"),
        pytest.param(_response(500, "error"), id="error"),
    ],
)
def test_a_watcher_cursor_read_asks_a_log_server_once_when_its_answer_was_not_cut_off(
    fetch, no_remote, answer
):
    fetch.side_effect = [answer]

    lines, cursor, more = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == [trigger_log_reader._LOG_SERVER_NOT_READ]
    assert (cursor, more) == ({**_AFTER_O1, "slow": True}, False)
    fetch.assert_called_once()


@pytest.mark.parametrize(
    ("cursor", "live", "rotated"),
    [
        pytest.param({**_AFTER_O1, "part": 1}, None, _part(1), id="in-a-rotated-file"),
        pytest.param(_AFTER_O1, _response(404, ""), _ROTATED, id="across-a-rotation"),
        pytest.param(_AFTER_O1, None, _ROTATED, id="in-the-live-file"),
    ],
)
def test_a_watcher_cursor_read_keeps_its_place_and_says_so_while_the_log_server_fails(
    fetch, no_remote, cursor, live, rotated
):
    def answer(url, path, headers):
        if path == _LIVE and live is not None:
            return live
        raise requests.ConnectionError("refused")

    fetch.side_effect = answer
    failed = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor)
    failed_again = read_trigger_logs_since(_trigger(7, (3, "trig-a")), failed[1])
    fetch.side_effect = _log_server_files({_LIVE: _NEW, rotated: _OLD})
    lines, after, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), failed_again[1])

    assert [m.event for m in failed[0]] == [trigger_log_reader._LOG_SERVER_NOT_READ]
    assert failed[1:] == ({**cursor, "slow": True}, False)
    assert failed_again == ([], failed[1], False)
    assert [m.event for m in lines] == ["o2", "o3", "n0", "n1"]
    assert after == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")


@mock.patch.object(trigger_log_reader, "time", autospec=True)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_a_rotation_reads_the_store_for_at_most_the_remote_read_deadline(
    _, time_mock, fetch, no_remote
):
    clock = [0]
    time_mock.monotonic.side_effect = lambda: clock[0]

    def still_sending():
        yield _OLD[0]
        clock[0] += 40
        yield from _OLD[1:]

    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = lambda prefix, tail_lines: ([f"s3://b/{_part(1)}"], [still_sending()])
    stopped = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)
    stopped_again = read_trigger_logs_since(_trigger(7, (3, "trig-a")), stopped[1])
    no_remote.side_effect = _remote({_part(1): _OLD})
    lines, cursor, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), stopped_again[1])

    assert [m.event for m in stopped[0]] == [trigger_log_reader._ROTATED_READ_TIMED_OUT]
    assert stopped[1:] == ({**_AFTER_O1, "search": 1, "slow": True}, False)
    assert stopped_again == ([], stopped[1], False)
    assert [m.event for m in lines] == ["o2", "o3", "n0", "n1"]
    assert cursor == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")


@mock.patch.object(trigger_log_reader, "time", autospec=True)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_across_many_rotations_looks_on_from_where_the_remote_read_deadline_stopped_it(
    _, time_mock, fetch, no_remote
):
    # Each stored part takes 8 s to start: finding the tab's part, the oldest, takes several answers.
    clock = [0]
    time_mock.monotonic.side_effect = lambda: clock[0]
    stored = {_part(1): _OLD, **{_part(n): _lines(f"p{n}", second=5 + n) for n in range(2, 11)}}

    def slow(path):
        clock[0] += 8
        yield from stored[path]

    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = lambda prefix, tail_lines: (
        [f"s3://b/{path}" for path in stored if path.startswith(prefix)],
        [slow(path) for path in stored if path.startswith(prefix)],
    )
    cursor, events = _AFTER_O1, []
    for _ in range(10):
        lines, cursor, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor)
        events += [m.event for m in lines]
        if "n1" in events:
            break

    assert events == [
        trigger_log_reader._ROTATED_READ_TIMED_OUT,
        "o2",
        "o3",
        *(f"p{n}" for n in range(2, 11)),
        "n0",
        "n1",
    ]


def _refused():
    raise OSError("503 SlowDown")
    yield


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_stops_asking_the_store_for_older_files_once_it_could_not_read_a_few(
    _, fetch, no_remote
):
    # As S3 answers a file it may not read: a line saying so, not an error.
    asked = []

    def refused(path):
        asked.append(path)
        yield f"Could not read logs from s3://b/{path} with error: An error occurred (403) when calling GetObject"

    parts = [_part(n) for n in range(1, 11)]
    fetch.side_effect = _log_server_files({_LIVE: _NEW})
    no_remote.side_effect = lambda prefix, tail_lines: (
        [f"s3://b/{path}" for path in parts if path.startswith(prefix)],
        [refused(path) for path in parts if path.startswith(prefix)],
    )

    lines, cursor, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), _AFTER_O1)

    assert [m.event for m in lines] == [trigger_log_reader._ROTATED_LINES_NOT_FOUND, "n0", "n1"]
    assert len(asked) <= trigger_log_reader.READ_MAX_UNREADABLE_FILES + 1
    assert cursor == _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n")


@pytest.mark.parametrize("refused", ["part", "listing"])
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_says_lines_may_be_missing_when_the_store_fails_to_give_the_next_rotated_file(
    _, fetch, no_remote, refused
):
    if refused == "part":
        # Part 2 is listed, but the store does not give it.
        fetch.side_effect = _log_server_files({_LIVE: _NEW})
        no_remote.side_effect = lambda prefix, tail_lines: (
            [f"s3://b/{_part(1)}", f"s3://b/{_part(2)}"][-2 if prefix.endswith("/") else -1 :],
            [(line for line in _OLD), _refused()][-2 if prefix.endswith("/") else -1 :],
        )
    else:
        # The triggerer still serves part 1 until part 2 is stored; the store does not list them.
        fetch.side_effect = _log_server_files({_LIVE: _NEW, _part(1): _OLD})
        no_remote.side_effect = OSError("503 SlowDown")

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), {**_AFTER_O1, "part": 1})

    assert [m.event for m in lines] == ["o2", "o3", trigger_log_reader._ROTATED_LINES_NOT_FOUND, "n0", "n1"]


@pytest.mark.parametrize(
    ("answer", "missing"),
    [
        (["No logs found on hdfs for ti=None"], False),
        ([f"{_dir(3)}/"], False),
        ([], False),
        (["Could not list OSS objects under the prefix: 403"], True),
        (["tried listing blobs with prefix=the prefix", "could not list blobs 403"], True),
    ],
    ids=["hdfs-nothing", "oss-nothing", "nothing", "oss-refused", "wasb-refused"],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_says_lines_may_be_missing_only_when_the_store_could_not_list(
    _, fetch, no_remote, answer, missing
):
    # The tab is in part 1, still on the triggerer; nothing is stored yet, or the store could not say.
    fetch.side_effect = _log_server_files({_part(1): _OLD, _ROTATED: _MIDDLE, _LIVE: _NEW})
    no_remote.return_value = (answer, [])

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), {**_AFTER_O1, "part": 1})

    notice = [trigger_log_reader._ROTATED_LINES_NOT_FOUND] if missing else []
    assert [m.event for m in lines] == ["o2", "o3", *notice, "m0", "m1", "n0", "n1"]


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_reads_a_part_stored_after_its_listing_from_a_store_that_names_no_file(
    _, fetch, no_remote
):
    # Part 2 was stored, and its triggerer copy removed, after the answer listed the store. HDFS reads a file at
    # its exact path without naming it.
    fetch.side_effect = _log_server_files({_part(1): _OLD, _ROTATED: _lines("r0", second=15), _LIVE: _NEW})
    no_remote.side_effect = lambda prefix, tail_lines: (
        ([f"hdfs://b/{_part(1)}"], [(line for line in _OLD)])
        if prefix.endswith("/")
        else ([], [(line for line in _MIDDLE)] if prefix == _part(2) else [])
    )

    lines, _, _ = read_trigger_logs_since(_trigger(7, (3, "trig-a")), {**_AFTER_O1, "part": 1})

    assert [m.event for m in lines] == ["o2", "o3", "m0", "m1", "r0", "n0", "n1"]


def _job_file(job_id, part=None):
    """A watcher's live file on triggerer job ``job_id``, or its rotated file number ``part``."""
    return f"{_dir(job_id)}/trigger.log" if part is None else f"{_dir(job_id)}/rotated/trigger.{part:06d}.log"


def _log_servers(files, down=()):
    """Answer as the log servers of the hosts in ``files`` (host: path: lines) do; refuse those ``down``."""

    def answer(url, path, headers, **_):
        host = url.removeprefix("http://").partition(":")[0]
        if host in down:
            raise requests.exceptions.ConnectionError("refused")
        return _log_server_files(files.get(host, {}))(url, path, headers)

    return answer


def _session(hostnames):
    """A session that finds the host of each triggerer job in ``hostnames`` (job id: hostname)."""
    session = mock.Mock(spec=Session, new=(), dirty=(), deleted=())
    session.in_transaction.return_value = False
    session.scalar.side_effect = lambda query: hostnames.get(query.compile().params["id_1"])
    return session


def _start_cursor(job_id):
    return {**_cursor(0, job_id=job_id), "part": 0}


_NEW_PART = _lines("p0", "p1", second=30)
_NEW_LIVE = _lines("q0", "q1", second=40)


@pytest.mark.parametrize(
    ("servers", "down", "stored", "moved_to", "shown", "watched"),
    [
        pytest.param(
            {},
            ["trig-a"],
            {_job_file(3): _OLD},
            (4, "trig-a"),
            ["o2", "o3"],
            _OLD,
            id="restarted-on-its-host",
        ),
        pytest.param(
            {}, ["trig-a"], {_job_file(3): _OLD}, (4, "trig-b"), ["o2", "o3"], _OLD, id="taken-over"
        ),
        pytest.param(
            {"trig-a": {_job_file(3): _OLD}},
            [],
            {},
            (4, "trig-a"),
            ["o2", "o3"],
            _OLD,
            id="killed-and-restarted",
        ),
        pytest.param(
            {"trig-a": {_job_file(3): []}},
            [],
            {_job_file(3): _OLD},
            (4, "trig-a"),
            ["o2", "o3"],
            _OLD,
            id="its-live-file-emptied-once-stored",
        ),
        pytest.param(
            {},
            ["trig-a"],
            {_job_file(3, 1): _OLD, _job_file(3): _MIDDLE},
            (4, "trig-b"),
            ["o2", "o3", "m0", "m1"],
            _MIDDLE,
            id="rotated-before-it-stopped",
        ),
        pytest.param(
            {},
            ["trig-a"],
            {_job_file(3, 1): _OLD},
            (4, "trig-b"),
            ["o2", "o3", trigger_log_reader._ROTATED_LINES_NOT_FOUND],
            (_OLD, 1),
            id="killed-just-after-a-rotation",
        ),
        pytest.param(
            {},
            ["trig-a"],
            {_job_file(3, 1): _OLD, _job_file(3): []},
            (4, "trig-b"),
            ["o2", "o3"],
            (_OLD, 1),
            id="stopped-just-after-a-rotation",
        ),
        pytest.param(
            {"trig-a": {_job_file(3): []}},
            [],
            {_job_file(3, 1): _OLD},
            (4, "trig-a"),
            ["o2", "o3"],
            (_OLD, 1),
            id="restarted-just-after-a-rotation",
        ),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_after_it_moved_reads_on_where_it_was_then_from_the_start_where_it_is(
    _, fetch, no_remote, servers, down, stored, moved_to, shown, watched
):
    # The tab last read up to and with o1 on job 3; the watcher is now on job 4.
    new_host = moved_to[1]
    servers = {**servers, new_host: {**servers.get(new_host, {}), _job_file(4): _NEW_LIVE}}
    fetch.side_effect = _log_servers(servers, down=[host for host in down if host != new_host])
    no_remote.side_effect = _remote({**stored, _job_file(4, 1): _NEW_PART})
    trigger = _trigger(7, moved_to)
    session = _session({3: "trig-a"})

    lines, cursor, more = read_trigger_logs_since(trigger, _AFTER_O1, session=session)
    newer, cursor_after, more_after = read_trigger_logs_since(trigger, cursor, session=session)

    # The file it left stays watched, from where this read ended in it, while its host serves it; past the file
    # before a live file with no line yet.
    read_up_to, part = watched if isinstance(watched, tuple) else (watched, None)
    left = {**_watched("trig-a", _job_file(3), read_up_to), **({} if part is None else {"part": part})}
    assert ([m.event for m in lines], cursor, more) == (shown, {**_start_cursor(4), "others": [left]}, False)
    assert [m.event for m in newer] == ["p0", "p1", "q0", "q1"]
    assert cursor_after == _cursor(len(_bytes(_NEW_LIVE)), job_id=4, before=f"{_NEW_LIVE[-1]}\n")
    assert not more_after


@pytest.mark.parametrize("frozen", [False, True], ids=["stalled", "frozen-with-its-log-server"])
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_tab_shows_what_the_triggerer_it_moved_off_logs_once_it_resumes(
    _, fetch, no_remote, served_jobs, frozen
):
    # Job 3 on trig-a stalled and lost the watcher to job 4 on trig-b; the tab last read up to and with o1.
    servers = {"trig-a": {_job_file(3): _OLD}, "trig-b": {_job_file(4): _NEW_LIVE}}
    fetch.side_effect = _log_servers(servers, down=["trig-a"] if frozen else [])
    trigger = _trigger(7, (4, "trig-b"))
    session = _session({3: "trig-a"})

    lines, cursor, _ = read_trigger_logs_since(trigger, _AFTER_O1, session=session)
    # It resumes, and logs a last line before it drops the watcher.
    servers["trig-a"][_job_file(3)] = [*_OLD, _line(50, "r0")]
    fetch.side_effect = _log_servers(servers)
    served_jobs.return_value = {3: ("trig-a", False), 4: ("trig-b", False)}
    newer, cursor, _ = read_trigger_logs_since(trigger, cursor, session=session)
    again, _, _ = read_trigger_logs_since(trigger, cursor, session=session)

    assert [m.event for m in lines] == (
        [trigger_log_reader._ROTATED_LINES_NOT_FOUND] if frozen else ["o2", "o3"]
    )
    assert [m.event for m in newer] == [*(["o2", "o3"] if frozen else []), "q0", "q1", "r0"]
    assert again == []


_RESUMED_LINES = [*_OLD, _line(50, "r0")]


@pytest.mark.parametrize(
    ("servers", "stored", "shown", "watched"),
    [
        pytest.param(
            {get_trigger_log_rotated_path(_job_file(3)): _RESUMED_LINES},
            {},
            ["q1", "r0"],
            [],
            id="moved-aside",
        ),
        pytest.param({}, {_job_file(3, 1): _RESUMED_LINES}, ["q1", "r0"], [], id="moved-into-a-stored-part"),
        pytest.param(
            {},
            {
                _job_file(3, 1): _RESUMED_LINES,
                _job_file(3, 2): [_line(51, "r1")],
                _job_file(3, 3): [_line(52, "r2")],
            },
            ["q1", "r0", "r1", "r2"],
            [],
            id="rotated-on-into-stored-parts",
        ),
        pytest.param(
            {get_trigger_log_rotated_path(_job_file(3)): _RESUMED_LINES, _job_file(3): [_line(51, "r1")]},
            {},
            ["q1", "r0", "r1"],
            [_watched("trig-a", _job_file(3), [_line(51, "r1")])],
            id="rotated",
        ),
        pytest.param({}, {}, [trigger_log_reader._MOVED_LINES_NOT_FOUND, "q1"], [], id="not-found"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_an_open_tab_reads_on_where_another_jobs_file_went_and_keeps_its_place_in_the_others(
    _, fetch, no_remote, served_jobs, servers, stored, shown, watched
):
    # The tab read job 3's file on trig-a, which lost the watcher to job 4 on trig-b, up to o3; trig-a resumed, logged
    # r0, and moved the file from where it was read.
    fetch.side_effect = _log_servers({"trig-a": servers, "trig-b": {_job_file(4): _NEW_LIVE}})
    no_remote.side_effect = _remote(stored)
    served_jobs.return_value = {3: ("trig-a", False), 4: ("trig-b", False)}
    trigger = _trigger(7, (4, "trig-b"))
    own = _cursor(len(_bytes(_NEW_LIVE[:1])), job_id=4, before=f"{_NEW_LIVE[0]}\n")
    cursor = {**own, "others": [_watched("trig-a", _job_file(3), _OLD)]}

    lines, after, more = read_trigger_logs_since(trigger, cursor, session=_session({3: "trig-a"}))

    assert [m.event for m in lines] == shown
    own_after = _cursor(len(_bytes(_NEW_LIVE)), job_id=4, before=f"{_NEW_LIVE[-1]}\n")
    assert (after, more) == ({**own_after, "others": watched} if watched else own_after, False)


@pytest.mark.parametrize(
    ("live", "watched"),
    [
        pytest.param([], [{**_watched("trig-a", _job_file(3), _NEW), "part": "rotated"}], id="rotated-twice"),
        pytest.param(None, [], id="moved-aside-after-rotating-twice"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_an_open_tab_reads_another_jobs_lines_rotated_off_its_host_from_a_streaming_store(
    _, fetch, no_remote, served_jobs, live, watched
):
    # The tab read job 3's file on trig-a up to o1; trig-a rotated it twice since, and kept the newest rotated file.
    on_trig_a = {
        get_trigger_log_rotated_path(_job_file(3)): _NEW,
        **({} if live is None else {_job_file(3): live}),
    }
    fetch.side_effect = _log_servers({"trig-a": on_trig_a, "trig-b": {_job_file(4): _NEW_LIVE}})
    streams = {_job_file(3): list(_streamed([*_OLD, *_MIDDLE, *_NEW]))}
    no_remote.side_effect = lambda path, tail_lines: _stream_store(streams.get(path, []))(path, tail_lines)
    served_jobs.return_value = {3: ("trig-a", False), 4: ("trig-b", False)}
    own = _cursor(len(_bytes(_NEW_LIVE[:1])), job_id=4, before=f"{_NEW_LIVE[0]}\n")
    cursor = {**own, "others": [_watched("trig-a", _job_file(3), _OLD[:2])]}

    lines, after, more = read_trigger_logs_since(_trigger(7, (4, "trig-b")), cursor, session=_session({}))

    assert [m.event for m in lines] == ["o2", "o3", "m0", "m1", "n0", "n1", "q1"]
    own_after = _cursor(len(_bytes(_NEW_LIVE)), job_id=4, before=f"{_NEW_LIVE[-1]}\n")
    assert (after, more) == ({**own_after, "others": watched} if watched else own_after, False)


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_tab_shows_what_the_triggerer_it_moved_off_logs_after_a_rotation_left_its_live_file_empty(
    _, fetch, no_remote, served_jobs
):
    # Job 3 on trig-a stalled just after a rotation and lost the watcher to job 4 on trig-b; the tab last read up to
    # and with o1, in the file the live file was rotated to.
    rotated = get_trigger_log_rotated_path(_job_file(3))
    servers = {"trig-a": {rotated: _OLD, _job_file(3): []}, "trig-b": {_job_file(4): _NEW_LIVE}}
    fetch.side_effect = _log_servers(servers)
    trigger = _trigger(7, (4, "trig-b"))
    session = _session({3: "trig-a"})

    lines, cursor, _ = read_trigger_logs_since(trigger, {**_AFTER_O1, "part": "rotated"}, session=session)
    # It resumes, logs r0, rotates, logs r1, and moves its file aside as it drops the watcher.
    servers["trig-a"] = {rotated: [_line(51, "r1")]}
    no_remote.side_effect = _remote({_job_file(3, 1): _RESUMED_LINES})
    served_jobs.return_value = {3: ("trig-a", False), 4: ("trig-b", False)}
    newer, cursor, _ = read_trigger_logs_since(trigger, cursor, session=session)

    assert [m.event for m in lines] == ["o2", "o3"]
    assert [m.event for m in newer] == ["q0", "q1", "r0", "r1"]
    assert "others" not in cursor


@pytest.mark.parametrize(
    ("moved_to", "after"),
    [
        pytest.param(
            (4, "trig-b"),
            {**_start_cursor(4), "others": [_watched("trig-a", _job_file(3), _NEW)]},
            id="taken-over",
        ),
        pytest.param(None, _cursor(len(_bytes(_NEW)), before=f"{_NEW[-1]}\n"), id="none-took-it-over"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_after_its_triggerer_froze_reads_its_newest_file_there_past_a_streaming_store(
    _, fetch, no_remote, moved_to, after
):
    # The tab read up to o1 on job 3. Its live file rotated, the rotated file was removed once in the store, and the
    # triggerer froze before sending the store more than the new live file's first line.
    fetch.side_effect = _log_servers({"trig-a": {_job_file(3): _NEW}, "trig-b": {_job_file(4): _NEW_LIVE}})
    streams = {_job_file(3): list(_streamed([*_OLD, *_MIDDLE, *_NEW[:1]]))}
    no_remote.side_effect = lambda path, tail_lines: _stream_store(streams.get(path, []))(path, tail_lines)

    lines, cursor, more = read_trigger_logs_since(
        _trigger(7, moved_to), _AFTER_O1, session=_session({3: "trig-a"})
    )

    assert ([m.event for m in lines], cursor, more) == (["o2", "o3", "m0", "m1", "n0", "n1"], after, False)


@pytest.mark.usefixtures("base_log_folder", "no_remote")
def test_a_watcher_cursor_reads_on_in_another_jobs_files_after_the_file_before_its_live_file_with_no_line(
    fetch, served_jobs
):
    # Job 3 on trig-a lost the watcher to job 4 on trig-b just after a rotation: its live file has no line yet.
    served_jobs.return_value = {4: ("trig-b", False), 3: ("trig-a", False)}
    rotated = get_trigger_log_rotated_path(_job_file(3))
    on_hosts = {"trig-a": {_job_file(3): [], rotated: _OLD}, "trig-b": {_job_file(4): _NEW_LIVE}}

    def answer(url, path, headers, **_):
        files = on_hosts[url.removeprefix("http://").partition(":")[0]]
        if path not in files:
            return _response(404, "")
        if headers["Range"].startswith("bytes=-"):
            return _live(*files[path])
        return _log_server(_bytes(files[path]))(url, path, headers)

    fetch.side_effect = answer
    trigger = _trigger(7, (4, "trig-b"))
    session = _session({3: "trig-a"})
    messages, cursor = read_trigger_logs_with_cursor(trigger, tail_lines=10, session=session)
    # It resumes, logs r0, and moves its file aside as it drops the watcher.
    on_hosts["trig-a"] = {rotated: _RESUMED_LINES}
    lines, after, _ = read_trigger_logs_since(trigger, cursor, session=session)

    assert _events(messages) == ["o0", "o1", "o2", "o3", "q0", "q1"]
    assert cursor["others"] == [{**_watched("trig-a", _job_file(3), _OLD), "part": "rotated"}]
    assert ([m.event for m in lines], "others" in after) == (["r0"], False)


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_after_it_moved_back_reads_on_where_the_tab_read_up_to_on_that_triggerer(
    _, fetch, no_remote, served_jobs
):
    # The tab read job 4's file on trig-b up to q0 before the watcher moved back there from job 3 on trig-a.
    fetch.side_effect = _log_servers({"trig-a": {_job_file(3): _OLD}, "trig-b": {_job_file(4): _NEW_LIVE}})
    served_jobs.return_value = {3: ("trig-a", False), 4: ("trig-b", False)}
    trigger = _trigger(7, (4, "trig-b"))
    session = _session({3: "trig-a"})
    cursor = {**_AFTER_O1, "others": [_watched("trig-b", _job_file(4), _NEW_LIVE[:1])]}

    lines, cursor, _ = read_trigger_logs_since(trigger, cursor, session=session)
    again = read_trigger_logs_since(trigger, cursor, session=session)

    assert [m.event for m in lines] == ["o2", "o3", "q1"]
    assert cursor == {
        **_cursor(len(_bytes(_NEW_LIVE)), job_id=4, before=f"{_NEW_LIVE[-1]}\n"),
        "others": [_watched("trig-a", _job_file(3), _OLD)],
    }
    assert again == ([], cursor, False)


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_after_it_moved_reads_a_streaming_stores_lines_of_the_files_off_both_triggerers(
    _, fetch, no_remote
):
    # The triggerer it left stopped and removed its files; on the one it is on now, its first file rotated away.
    fetch.side_effect = _log_servers({"trig-b": {_job_file(4): _NEW_LIVE}}, down=["trig-a"])
    streams = {_job_file(3): list(_streamed(_OLD)), _job_file(4): list(_streamed([*_NEW_PART, *_NEW_LIVE]))}
    no_remote.side_effect = lambda path, tail_lines: _stream_store(streams[path])(path, tail_lines)
    trigger = _trigger(7, (4, "trig-b"))
    session = _session({3: "trig-a"})

    lines, cursor, _ = read_trigger_logs_since(trigger, _AFTER_O1, session=session)
    newer, _, _ = read_trigger_logs_since(trigger, cursor, session=session)

    assert ([m.event for m in lines], cursor) == (
        ["o2", "o3"],
        {**_start_cursor(4), "others": [_watched_at(_AFTER_O1)]},
    )
    assert [m.event for m in newer] == ["p0", "p1", "q0", "q1"]


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_reads_on_in_a_streaming_store_when_its_triggerer_stopped_and_none_took_it_over(
    _, fetch, no_remote
):
    # The triggerer stopped and removed its files; the store has every line it logged, and no triggerer has it yet.
    fetch.side_effect = _log_servers({}, down=["trig-a"])
    streams = {_job_file(3): list(_streamed(_OLD))}
    no_remote.side_effect = lambda path, tail_lines: _stream_store(streams[path])(path, tail_lines)
    session = _session({3: "trig-a"})

    lines, cursor, more = read_trigger_logs_since(_trigger(7, None), _AFTER_O1, session=session)
    again = read_trigger_logs_since(_trigger(7, None), cursor, session=session)

    assert ([m.event for m in lines], more) == (["o2", "o3"], False)
    assert again == ([], cursor, False)


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
@pytest.mark.parametrize("stored", [3, 1], ids=["has-the-line-read-up-to", "not-yet-that-line"])
def test_a_watcher_cursor_read_after_it_moved_waits_for_a_streaming_store_behind_on_the_job_it_left(
    _, fetch, no_remote, stored
):
    # Restarted in place: the old job's files were stored and removed, and the store does not have its last line yet.
    now = datetime.datetime.now(datetime.UTC)
    logged = [
        json.dumps(
            {
                "timestamp": (now - datetime.timedelta(seconds=9 - i)).isoformat(),
                "event": f"o{i}",
                "trigger_id": 7,
            }
        )
        for i in range(4)
    ]
    fetch.side_effect = _log_servers({"trig-a": {}})
    store = {_job_file(3): list(_streamed(logged[:stored]))}
    no_remote.side_effect = lambda path, tail_lines: (
        _stream_store(store[path])(path, tail_lines) if path in store else ([], [])
    )
    session = _session({3: "trig-a", 4: "trig-a"})
    after_o1 = _cursor(len(_bytes(logged[:2])), before=f"{logged[1]}\n")

    behind, cursor, _ = read_trigger_logs_since(_trigger(7, (4, "trig-a")), after_o1, session=session)
    store[_job_file(3)] = list(_streamed(logged))
    caught_up, cursor, _ = read_trigger_logs_since(_trigger(7, (4, "trig-a")), cursor, session=session)

    assert [m.event for m in behind + caught_up] == ["o2", "o3"]
    assert cursor["job_id"] == 3


@mock.patch.object(trigger_log_reader, "time", autospec=True)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_after_it_moved_waits_for_a_streaming_store_on_the_job_it_left_a_while_by_this_clock(
    _, time_mock, fetch, no_remote
):
    # Restarted in place by a triggerer whose clock is 90 s ahead: its old job's files were stored and removed.
    time_mock.monotonic.return_value = 0
    fetch.side_effect = _log_servers({"trig-a": {}})
    store = {_job_file(3): list(_streamed(_OLD))}
    no_remote.side_effect = lambda path, tail_lines: (
        _stream_store(store[path])(path, tail_lines) if path in store else ([], [])
    )
    session = _session({3: "trig-a", 4: "trig-a"})
    trigger = _trigger(7, (4, "trig-a"))
    first_read = _at(3) - datetime.timedelta(seconds=89)

    reads, cursor = [], _AFTER_O1
    for seconds in (0, 1, 60, 61):
        time_mock.time.return_value = (first_read + datetime.timedelta(seconds=seconds)).timestamp()
        reads.append(read := read_trigger_logs_since(trigger, cursor, session=session))
        cursor = read[1]

    assert [[m.event for m in read[0]] for read in reads] == [["o2", "o3"], [], [], []]
    assert [read[1]["job_id"] for read in reads] == [3, 3, 3, 4]
    assert reads[2][1]["behind"] == _ms(first_read + datetime.timedelta(seconds=1))


@mock.patch.object(trigger_log_reader, "CURSOR_READ_MAX_BYTES", _READ)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_cursor_read_after_it_moved_pages_through_a_streaming_stores_lines_longer_than_a_read(
    _, fetch, no_remote
):
    # As above, each triggerer having logged more than a read keeps in the files that are only in the store now.
    fetch.side_effect = _log_servers({"trig-b": {_job_file(4): _NEW_LIVE}}, down=["trig-a"])
    left, gone = [*_OLD, *_MANY_GONE], _within_a_second(30, 35, "p")
    streams = {_job_file(3): list(_streamed(left)), _job_file(4): list(_streamed([*gone, *_NEW_LIVE]))}
    no_remote.side_effect = lambda path, tail_lines: _stream_store(streams[path])(path, tail_lines)
    trigger = _trigger(7, (4, "trig-b"))
    session = _session({3: "trig-a"})
    end = _cursor(len(_bytes(_NEW_LIVE)), job_id=4, before=f"{_NEW_LIVE[-1]}\n")

    reads, cursor = [], _AFTER_O1
    while cursor != end and len(reads) < 100:
        reads.append(read := read_trigger_logs_since(trigger, cursor, session=session))
        cursor = read[1]

    assert [m.event for read in reads for m in read[0]] == [
        "o2",
        "o3",
        *(f"g{i}" for i in range(30)),
        *(f"p{i}" for i in range(30)),
        "q0",
        "q1",
    ]
    _assert_each_read_keeps_at_most_a_read(reads, *left, *gone, *_NEW_LIVE)
    assert not reads[-1][2]


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_keeps_its_place_on_the_triggerer_it_left_until_the_watcher_is_on_another(
    _, fetch, no_remote
):
    # The triggerer stopped and stored the live file; no triggerer has the watcher yet.
    fetch.side_effect = _log_servers({}, down=["trig-a"])
    no_remote.side_effect = _remote({_job_file(3): _OLD})
    session = _session({3: "trig-a"})

    lines, cursor, more = read_trigger_logs_since(_trigger(7, None), _AFTER_O1, session=session)
    again = read_trigger_logs_since(_trigger(7, None), cursor, session=session)
    picked_up = read_trigger_logs_since(_trigger(7, (4, "trig-b")), cursor, session=session)

    assert ([m.event for m in lines], more) == (["o2", "o3"], False)
    assert cursor == _cursor(len(_bytes(_OLD)), before=f"{_OLD[-1]}\n")
    assert again == ([], cursor, False)
    # Its log server can answer again: read on there from where the store's copy ended.
    assert picked_up == ([], {**_start_cursor(4), "others": [_watched("trig-a", _job_file(3), _OLD)]}, False)


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_reads_on_from_a_late_triggerers_log_server(_, fetch, no_remote):
    # Killed: its heartbeat is late, and its files are still on its host, whose log server answers.
    fetch.side_effect = _log_servers({"trig-a": {_job_file(3): [*_OLD, _line(9, "o4")]}})
    trigger = _trigger(7, (3, "trig-a"))
    trigger.is_owner_alive.return_value = False

    lines, cursor, more = read_trigger_logs_since(trigger, _AFTER_O1)

    assert ([m.event for m in lines], more) == (["o2", "o3", "o4"], False)
    assert cursor == _cursor(len(_bytes([*_OLD, _line(9, "o4")])), before=f"{_line(9, 'o4')}\n")
    for call in fetch.call_args_list:
        assert call.kwargs["timeout"] == trigger_log_reader.LATE_OWNER_TIMEOUT


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_on_a_stopped_triggerer_whose_host_hangs_asks_it_once(_, fetch, no_remote):
    # It stopped and stored its files; its host now times out, which each request to it would wait for.
    stored = {_job_file(3, 1): _OLD, _job_file(3): _lines("last", second=55)}
    stored |= {_job_file(3, part): _lines(f"p{part}", second=10 + part) for part in range(2, 21)}
    fetch.side_effect = requests.exceptions.ConnectTimeout("timed out")
    no_remote.side_effect = _remote(stored)

    lines, _, more = read_trigger_logs_since(_trigger(7, None), _AFTER_O1, session=_session({3: "trig-a"}))

    assert ([m.event for m in lines], more) == (
        ["o2", "o3", *(f"p{part}" for part in range(2, 21)), "last"],
        False,
    )
    fetch.assert_called_once()


@pytest.mark.parametrize(
    ("failure", "asked"),
    [
        pytest.param(requests.exceptions.ConnectTimeout("timed out"), [1, 1, 2], id="hangs"),
        pytest.param(requests.exceptions.ConnectionError("refused"), [1, 2, 3], id="refuses"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_does_not_wait_again_for_a_stopped_triggerer_whose_host_hangs_for_a_while(
    _, fetch, no_remote, failure, asked
):
    # Each refresh of a tab still on it would wait out the timeout; one that refuses at once is asked each time.
    fetch.side_effect = failure
    no_remote.side_effect = _remote({_job_file(3, 1): _OLD, _job_file(3): _lines("last", second=55)})
    session = _session({3: "trig-a"})
    counts, reads = [], []
    for expired in (False, False, True):
        if expired:
            trigger_log_reader._log_servers_gone.update(
                dict.fromkeys(trigger_log_reader._log_servers_gone, 0.0)
            )
        reads.append(read_trigger_logs_since(_trigger(7, None), _AFTER_O1, session=session))
        counts.append(fetch.call_count)

    assert counts == asked
    assert reads[0] == reads[1] == reads[2]
    assert [m.event for m in reads[0][0]] == ["o2", "o3", "last"]


@pytest.mark.parametrize(
    ("moved_to", "expected"),
    [
        pytest.param(
            (4, "trig-b"),
            (
                [trigger_log_reader._ROTATED_LINES_NOT_FOUND],
                {**_start_cursor(4), "others": [_watched_at(_AFTER_O1)]},
                False,
            ),
            id="on-another-triggerer",
        ),
        pytest.param(None, ([], _AFTER_O1, False), id="on-none-yet"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_after_it_moved_says_lines_may_be_missing_when_its_files_there_are_gone(
    _, fetch, no_remote, moved_to, expected
):
    # Killed with its host: nothing answers for its files, and none was stored.
    fetch.side_effect = _log_servers({}, down=["trig-a"])

    lines, cursor, more = read_trigger_logs_since(
        _trigger(7, moved_to), _AFTER_O1, session=_session({3: "trig-a"})
    )

    assert ([m.event for m in lines], cursor, more) == expected


@pytest.mark.parametrize(
    ("stored", "served", "expected"),
    [
        pytest.param({}, {}, ([], _start_cursor(4), False), id="nothing-logged-yet"),
        pytest.param(
            {_job_file(4, 2): _NEW_PART},
            {_job_file(4): _NEW_LIVE},
            [trigger_log_reader._ROTATED_LINES_NOT_FOUND, "p0", "p1", "q0", "q1"],
            id="its-first-rotated-file-gone",
        ),
        pytest.param({}, {_job_file(4): _NEW_LIVE}, ["q0", "q1"], id="not-rotated-yet"),
    ],
)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_before_its_files_on_a_triggerer_reads_them_from_their_start(
    _, fetch, no_remote, stored, served, expected
):
    fetch.side_effect = _log_servers({"trig-b": served})
    no_remote.side_effect = _remote(stored)

    read = read_trigger_logs_since(_trigger(7, (4, "trig-b")), _start_cursor(4))

    assert (read if isinstance(expected, tuple) else [m.event for m in read[0]]) == expected


@pytest.mark.parametrize("kind", [TriggerKind.CALLBACK, TriggerKind.TASK], ids=["callback", "task"])
@pytest.mark.parametrize("moved_to", [(4, "trig-b"), None], ids=["on-another-triggerer", "on-none"])
def test_a_cursor_read_of_another_kinds_trigger_that_left_its_triggerer_reads_nothing(fetch, kind, moved_to):
    trigger = _trigger(7, moved_to, kind=kind)

    assert read_trigger_logs_since(trigger, _cursor(100), session=_session({3: "trig-a"})) is None
    fetch.assert_not_called()


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_read_after_it_moved_reads_the_stored_file_when_the_log_server_answers_otherwise(
    _, fetch, no_remote
):
    # As a server that does not serve ranges answers.
    fetch.side_effect = lambda url, path, **_: _response(200, "anything")
    no_remote.side_effect = _remote({_job_file(3): _OLD})

    lines, cursor, _ = read_trigger_logs_since(_trigger(7, None), _AFTER_O1, session=_session({3: "trig-a"}))

    assert ([m.event for m in lines], cursor) == (
        ["o2", "o3"],
        _cursor(len(_bytes(_OLD)), before=f"{_OLD[-1]}\n"),
    )


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=False)
def test_a_watcher_cursor_from_before_it_logged_on_the_triggerer_it_left_reads_its_files_from_their_start(
    _, fetch, no_remote
):
    fetch.side_effect = _log_servers({}, down=["trig-a"])
    no_remote.side_effect = _remote({_job_file(3): _OLD})
    session = _session({3: "trig-a"})

    lines, cursor, _ = read_trigger_logs_since(_trigger(7, (4, "trig-b")), _cursor(0), session=session)
    no_remote.side_effect = _remote({})
    nothing = read_trigger_logs_since(_trigger(7, (4, "trig-b")), _cursor(0), session=session)

    assert ([m.event for m in lines], cursor) == (
        ["o0", "o1", "o2", "o3"],
        {**_start_cursor(4), "others": [_watched("trig-a", _job_file(3), _OLD)]},
    )
    assert nothing == ([], _start_cursor(4), False)


@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
@pytest.mark.parametrize("down", [(), ("trig-a",)], ids=["files-removed", "log-server-gone"])
def test_a_watcher_cursor_from_before_it_logged_on_the_triggerer_it_left_reads_its_stream_with_no_file_left_there(
    _, fetch, no_remote, down
):
    # The watcher left before the tab read a line of it there, and its files there are gone: only the store has them.
    fetch.side_effect = _log_servers({"trig-a": {}}, down=down)
    streams = {_job_file(3): list(_streamed(_OLD))}
    no_remote.side_effect = lambda path, tail_lines: _stream_store(streams.get(path, []))(path, tail_lines)
    trigger = _trigger(7, (4, "trig-b"))

    lines, cursor, more = read_trigger_logs_since(trigger, _start_cursor(3), session=_session({3: "trig-a"}))

    assert ([m.event for m in lines], cursor, more) == (["o0", "o1", "o2", "o3"], _start_cursor(4), False)


@pytest.mark.parametrize(
    ("cursor", "session"),
    [
        pytest.param(
            {**_AFTER_O1, "path": f"{_dir(3)}/other.log"}, _session({3: "trig-a"}), id="not-a-watchers-file"
        ),
        pytest.param(_AFTER_O1, None, id="no-session-to-find-its-host"),
    ],
)
def test_a_watcher_cursor_read_after_it_moved_reads_nothing_without_its_file_or_host(fetch, cursor, session):
    assert read_trigger_logs_since(_trigger(7, (4, "trig-b")), cursor, session=session) is None
    fetch.assert_not_called()


def test_a_watcher_cursor_in_a_file_that_is_not_its_live_file_reads_nothing_once_that_file_is_replaced(fetch):
    fetch.side_effect = _log_server_files({})

    assert read_trigger_logs_since(_trigger(7, (3, "trig-a")), {**_AFTER_O1, "path": "x/trigger.log"}) is None


def test_a_watcher_cursor_read_in_a_rotated_file_keeps_its_place_when_its_log_server_answers_otherwise(fetch):
    # As a server that does not serve ranges answers.
    fetch.side_effect = lambda url, path, **_: _response(200, "anything")
    cursor = {**_AFTER_O1, "part": 1}

    assert read_trigger_logs_since(_trigger(7, (3, "trig-a")), cursor) == (
        [mock.ANY],
        {**cursor, "slow": True},
        False,
    )


@pytest.mark.db_test
@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_JOBS", 2)
def test_a_watcher_reads_older_and_clock_skewed_jobs_past_many_unrelated_triggerers(
    no_remote, triggerer_jobs, session
):
    created = timezone.utcnow()
    skewed_job = Job(
        job_type="TriggererJob",
        latest_heartbeat=created - datetime.timedelta(seconds=30),
        state=JobState.SUCCESS,
    )
    session.add(skewed_job)
    unrelated_jobs = [
        Job(
            job_type="TriggererJob",
            latest_heartbeat=created + datetime.timedelta(seconds=i + 1),
            state=JobState.RUNNING,
        )
        for i in range(4)
    ]
    session.add_all(unrelated_jobs)
    session.flush()

    newest_job = unrelated_jobs[-1]
    no_remote.side_effect = _remote(
        {
            f"{_dir(skewed_job.id)}/trigger.log": [_line(1, "clock skewed older job")],
            f"{_dir(newest_job.id)}/trigger.log": [_line(2, "latest job")],
        }
    )
    trigger = _trigger(7, None, created_date=created)

    messages = read_trigger_logs(trigger, tail_lines=10, session=session)
    session.rollback()

    triggerer_jobs.assert_not_called()
    no_remote.assert_called_once_with(f"{_dir()}/", tail_lines=10)
    assert _events(messages) == ["clock skewed older job", "latest job"]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_JOBS", 2)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_streaming_task_trigger_reads_older_jobs_past_max_unrelated_triggerers(
    _, task_trigger, no_remote, triggerer_jobs
):
    triggerer_jobs.return_value = [104, 103, 102]
    no_remote.side_effect = _remote(
        {
            f"{TRY_LOG}.trigger.104.log": [_task_line(2, "job 104")],
            f"{TRY_LOG}.trigger.5.log": [_task_line(1, "job 5")],
        }
    )

    messages = _read(trigger=task_trigger(None))

    triggerer_jobs.assert_not_called()
    no_remote.assert_called_once_with(f"{TRY_LOG}.trigger.", tail_lines=10)
    assert _events(messages) == ["job 5", "job 104"]


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_JOBS", 2)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_streaming_handlers_task_trigger_falls_back_when_listing_denied_and_notes_skipped(
    _, task_trigger, no_remote, triggerer_jobs
):
    triggerer_jobs.return_value = [10, 9, 8]
    by_name = _remote(
        {
            f"{TRY_LOG}.trigger.10.log": [_task_line(2, "job 10")],
            f"{TRY_LOG}.trigger.9.log": [_task_line(1, "job 9")],
        }
    )

    def answer(path, tail_lines):
        if path == f"{TRY_LOG}.trigger.":
            raise PermissionError("not authorized to perform: logs:DescribeLogStreams")
        return by_name(path, tail_lines)

    no_remote.side_effect = answer

    messages = _read(trigger=task_trigger(None))

    assert _events(messages) == ["job 9", "job 10"]
    assert messages[0].sources[0] == (
        "Could not list remote logs: not authorized to perform: logs:DescribeLogStreams"
    )
    assert messages[0].sources[-1] == "Logs of triggerer jobs before 9 were not looked for."


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_JOBS", 2)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_task_trigger_on_streaming_handler_reports_when_older_jobs_skipped_by_max_jobs(
    _, task_trigger, no_remote
):
    read: list[str] = []
    no_remote.side_effect = _remote(
        {f"{TRY_LOG}.trigger.{job}.log": [_task_line(job, f"job {job}")] for job in (4, 3, 2, 1)},
        read,
    )

    messages = _read(trigger=task_trigger(None))

    assert read == [f"{TRY_LOG}.trigger.4.log", f"{TRY_LOG}.trigger.3.log"]
    assert _events(messages) == ["job 3", "job 4"]
    assert messages[0].sources[-1] == "Older logs, of triggerer jobs 1 to 2, were not read."


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_JOBS", 2)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
def test_a_watcher_falls_back_when_listing_denied_and_notes_skipped(_, no_remote, triggerer_jobs):
    triggerer_jobs.return_value = [10, 9, 8]
    by_name = _remote(
        {f"{_dir(10)}/trigger.log": [_line(2, "job 10")], f"{_dir(9)}/trigger.log": [_line(1, "job 9")]}
    )

    def answer(path, tail_lines):
        if path.endswith("/"):
            raise PermissionError("not authorized to perform: logs:DescribeLogStreams")
        return by_name(path, tail_lines)

    no_remote.side_effect = answer

    messages = _read()

    assert _events(messages) == ["job 9", "job 10"]
    assert messages[0].sources[0] == (
        "Could not list remote logs: not authorized to perform: logs:DescribeLogStreams"
    )
    assert messages[0].sources[-1] == "Logs of triggerer jobs before 9 were not looked for."


@pytest.mark.db_test
@pytest.mark.usefixtures("base_log_folder")
def test_a_watcher_orders_discovered_jobs_by_heartbeat_and_finds_dead_jobs_without_limit(no_remote, session):
    now = timezone.utcnow()
    lower_newer = Job(
        job_type="TriggererJob", hostname="trig-a", latest_heartbeat=now - datetime.timedelta(seconds=5)
    )
    higher_older = Job(
        job_type="TriggererJob", hostname="trig-b", latest_heartbeat=now - datetime.timedelta(seconds=20)
    )
    session.add_all([lower_newer, higher_older])
    session.flush()

    read: list[str] = []
    no_remote.side_effect = _remote(
        {
            f"{_dir(lower_newer.id)}/trigger.log": [_line(2, "newer")],
            f"{_dir(higher_older.id)}/trigger.log": [_line(1, "older")],
        },
        read,
    )

    messages = read_trigger_logs(_trigger(7, None), tail_lines=1, session=session)
    session.rollback()

    assert read == [f"{_dir(lower_newer.id)}/trigger.log"]
    assert _events(messages) == ["newer"]
    assert messages[0].sources[-1] == f"Older logs, of triggerer job {higher_older.id}, were not read."


_COLON_TRY = "dag_id=d/run_id=manual__2026-12-07T08:21:03.751037+00:00/task_id=t/attempt=2.log"


@pytest.mark.usefixtures("base_log_folder")
@mock.patch.object(trigger_log_reader, "READ_MAX_JOBS", 2)
@mock.patch.object(trigger_log_reader, "_is_remote_handler_streaming", autospec=True, return_value=True)
@pytest.mark.parametrize(
    "cw_prefix",
    [
        pytest.param(f"{_COLON_TRY.replace(':', '_')}.trigger.", id="colons-replaced"),
        pytest.param(f"{_COLON_TRY.replace(':', '%3A')}.trigger.", id="colons-encoded"),
        pytest.param(f"dag_id=d/run_id={'r' * 430}_0123456789abcdef.trigger.", id="hashed"),
    ],
)
def test_a_task_trigger_matches_cloudwatch_stream_names_to_their_jobs(
    _, cw_prefix, task_trigger, no_remote, fetch
):
    colon_try = _COLON_TRY
    read: list[str] = []

    def stream(path: str):
        read.append(path)
        job_num = int(path.removeprefix(cw_prefix).removesuffix(".log"))
        yield _task_line(job_num, f"job {job_num}")

    no_remote.side_effect = lambda prefix, tail_lines: (
        [
            f"Reading remote log from Cloudwatch log_group: g log_stream: {cw_prefix}{job}.log"
            for job in (1, 2, 3, 4)
        ],
        [stream(f"{cw_prefix}{job}.log") for job in (1, 2, 3, 4)],
    )
    fetch.return_value = _response(404, "")

    trigger_log_reader.render_task_log_filename.return_value = colon_try
    messages = _read(trigger=task_trigger((2, "trig-a")))

    no_remote.assert_called_once_with(f"{colon_try}.trigger.", tail_lines=10)
    assert read == [f"{cw_prefix}2.log", f"{cw_prefix}4.log"]
    assert _events(messages) == ["job 2", "job 4"]
    assert messages[0].sources[-1] == "Older logs, of triggerer jobs 1 to 3, were not read."


@pytest.mark.db_test
def test_jobs_on_live_hosts_since_a_time_keep_only_the_newest_dead_job_per_host(session):
    now = timezone.utcnow()

    def add_job(hostname, seconds_ago, state=JobState.RUNNING):
        job = Job(job_type="TriggererJob", hostname=hostname, state=state)
        job.latest_heartbeat = now - datetime.timedelta(seconds=seconds_ago)
        session.add(job)
        session.flush()
        return job

    live_a = add_job("trig-a", 0)
    newest_dead = add_job("trig-a", 60)
    add_job("trig-a", 120, state=JobState.SUCCESS)
    add_job("trig-b", 600)
    live_b = add_job("trig-b", 0)

    assert _get_jobs_on_live_hosts(since=now - datetime.timedelta(seconds=300), session=session) == {
        live_a.id: "trig-a",
        newest_dead.id: "trig-a",
        live_b.id: "trig-b",
    }
    session.rollback()
