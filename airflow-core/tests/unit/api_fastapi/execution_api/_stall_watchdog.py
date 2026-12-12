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
DIAGNOSTIC ONLY, NOT FOR MERGE: report SQL statements and commits that stall.

When a statement or a session commit runs longer than LIMIT seconds, print every thread's stack to
the real stderr (bypassing pytest capture) so the CI log shows what the stalled thread waits on and
what the other threads hold at that moment.
"""

from __future__ import annotations

import sqlite3
import sys
import threading
import time
import traceback

from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

LIMIT = 1.5
_inflight: dict[tuple[int, str], tuple[float, str]] = {}
_reported: set[tuple[int, float]] = set()
_state = {"test": "?", "started": False}


def _emit(text: str) -> None:
    if stream := sys.__stderr__:
        stream.write(text)
        stream.flush()


def _watch() -> None:
    while True:
        time.sleep(0.2)
        now = time.monotonic()
        for (tid, kind), (started, what) in list(_inflight.items()):
            if now - started <= LIMIT or (tid, started) in _reported:
                continue
            _reported.add((tid, started))
            names = {thread.ident: thread.name for thread in threading.enumerate()}
            lines = [
                f"\n##### STALLWATCH {now - started:.2f}s {kind} test={_state['test']} "
                f"thread={names.get(tid)} {what}\n"
            ]
            for frame_tid, frame in sys._current_frames().items():
                marker = " <== STALLED" if frame_tid == tid else ""
                lines.append(f"----- thread {names.get(frame_tid)} ({frame_tid}){marker}\n")
                lines.extend(traceback.format_stack(frame)[-16:])
            lines.append("##### END STALLWATCH\n")
            _emit("".join(lines))


def _begin(kind: str, what: str) -> None:
    _inflight[(threading.get_ident(), kind)] = (time.monotonic(), what)


def _end(kind: str):
    def end(*args, **kwargs):
        entry = _inflight.pop((threading.get_ident(), kind), None)
        if entry and (elapsed := time.monotonic() - entry[0]) > 0.5:
            _emit(f"\n##### STALLWATCH slow {kind} {elapsed:.2f}s test={_state['test']} {entry[1]}\n")

    return end


def start(test_name: str) -> None:
    _state["test"] = test_name
    if _state["started"]:
        return
    _state["started"] = True
    _emit(
        f"\n##### STALLWATCH python={sys.version.split()[0]} sqlite={sqlite3.sqlite_version} limit={LIMIT}s\n"
    )
    event.listen(
        Engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *args: _begin("sql", " ".join(statement.split())[:200]),
    )
    event.listen(Engine, "after_cursor_execute", _end("sql"))
    event.listen(Engine, "handle_error", _end("sql"))
    event.listen(Session, "before_commit", lambda session: _begin("commit", "COMMIT"), insert=True)
    event.listen(Session, "after_commit", _end("commit"))
    event.listen(Session, "after_rollback", _end("commit"))
    threading.Thread(target=_watch, name="stallwatch", daemon=True).start()
