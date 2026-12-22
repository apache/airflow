#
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
"""Where a trigger's log lives, relative to the local and remote log folders."""

from __future__ import annotations

import posixpath
import re
from typing import TYPE_CHECKING
from uuid import UUID

if TYPE_CHECKING:
    from pathlib import Path

    from airflow.models.callback import Callback

TRIGGER_LOG_ROOT = "triggers"
# key=value directory names, as in the default task log path: "=" is in no Dag id or default-pattern run id,
# so a custom log_filename_template can't put a task's log where the orphan scan looks.
TRIGGER_ID_KEY = "trigger_id"
TRIGGERER_JOB_ID_KEY = "triggerer_job_id"
TRIGGER_LOG_FILE_NAME = "trigger.log"
CALLBACK_LOG_ROOT = "triggerer_callbacks"
CALLBACK_LOG_FILE_NAME = "callback.log"
_TASK_TRIGGER_LOG_RE = re.compile(r"^.+\.trigger\.(\d+)\.log$")

# Older lines moved aside by the local size cap. Their own directory, because remote handlers with
# ``delete_local_logs`` delete the uploaded file's parent directory.
TRIGGER_LOG_ROTATED_DIR = "rotated"
# A released watcher's live file, until its upload: a watcher back here meanwhile writes a new live file.
TRIGGER_LOG_HELD_FILE_NAME = "trigger.held.log"
# Left empty next to the live file once older lines were moved aside for a remote handler that keeps no copy of
# a file, which can remove it once uploaded: the live file is then not all the watcher logged on that triggerer.
TRIGGER_LOG_ROTATED_MARK_FILE_NAME = "trigger.rotated"


def get_trigger_log_dir(trigger_id: int, producer_id: int | UUID | None = None) -> str:
    """Return a trigger's log directory, or with ``producer_id`` its directory on one triggerer."""
    trigger_dir = posixpath.join(TRIGGER_LOG_ROOT, f"{TRIGGER_ID_KEY}={trigger_id}")
    if producer_id is None:
        return trigger_dir
    return posixpath.join(trigger_dir, f"{TRIGGERER_JOB_ID_KEY}={producer_id}")


def parse_trigger_log_dir_id(key: str, dir_name: str) -> int | None:
    """Return the id in a ``<key>=<id>`` directory name, or None if it isn't one with a numeric id."""
    value = dir_name.removeprefix(f"{key}=")
    return int(value) if value != dir_name and value.isdigit() else None


def parse_task_trigger_log_job_id(file_name: str) -> int | None:
    """Return the triggerer job id in ``<try log>.trigger.<job id>.log``, or None if it does not match."""
    if match := _TASK_TRIGGER_LOG_RE.fullmatch(file_name):
        return int(match.group(1))
    return None


def parse_callback_log_id(callback_dir: Path) -> UUID | None:
    """Return the callback UUID from a callback log directory name, or None if invalid."""
    try:
        return UUID(callback_dir.name)
    except ValueError:
        return None


def get_trigger_log_relative_path(trigger_id: int, producer_id: int | UUID) -> str:
    """
    Return a trigger's own log file on one triggerer.

    ``producer_id`` is the triggerer's job id (or its supervisor id without a job). One directory per
    triggerer, so uploading one triggerer's file never deletes another's.
    """
    return posixpath.join(get_trigger_log_dir(trigger_id, producer_id), TRIGGER_LOG_FILE_NAME)


def get_trigger_log_rotated_path(log_path: str) -> str:
    """Return where the local size cap moves the older lines of ``log_path``."""
    head, name = posixpath.split(log_path)
    return posixpath.join(head, TRIGGER_LOG_ROTATED_DIR, name)


def get_trigger_log_held_path(log_path: str) -> str:
    """Return where a release holds the lines of ``log_path`` until they are uploaded."""
    return posixpath.join(posixpath.dirname(log_path), TRIGGER_LOG_HELD_FILE_NAME)


def get_trigger_log_rotated_mark_path(log_path: str) -> str:
    """Return the file that says older lines of ``log_path`` were moved aside, even once they are removed."""
    return posixpath.join(posixpath.dirname(log_path), TRIGGER_LOG_ROTATED_MARK_FILE_NAME)


def get_trigger_log_part_path(log_path: str, part: int) -> str:
    """
    Return where a remote handler that stores files uploads rotated file number ``part`` of ``log_path`` from.

    Each is its own remote object: to append to one, S3, GCS and WASB download and upload all of it again, and
    HDFS replaces it. Zero-padded, so name order, the order object stores list them in, is age order.
    """
    stem, ext = posixpath.splitext(get_trigger_log_rotated_path(log_path))
    return f"{stem}.{part:06d}{ext}"


def list_trigger_log_files(producer_dir: Path) -> list[Path]:
    """Return a watcher's files on one triggerer, oldest first: the rotated ones in name order, the held, the live."""
    return [
        *sorted((producer_dir / TRIGGER_LOG_ROTATED_DIR).glob("*.log")),
        producer_dir / TRIGGER_LOG_HELD_FILE_NAME,
        producer_dir / TRIGGER_LOG_FILE_NAME,
    ]


def get_callback_log_relative_path(dag_id: str, run_id: str, callback_id: UUID | str) -> str:
    """
    Return the path of the log of a callback run by the triggerer, which its trigger writes.

    One directory per callback: with ``delete_local_logs``, remote handlers delete the log file's parent
    directory after upload, which must not hold other callbacks' logs.
    """
    return f"{CALLBACK_LOG_ROOT}/{dag_id}/{run_id}/{callback_id}/{CALLBACK_LOG_FILE_NAME}"


def get_callback_trigger_log_relative_path(callback: Callback) -> str:
    """Return the log a callback's trigger writes, under ``unknown`` for a Dag or run its context lacks."""
    from airflow.executors.workloads.callback import DEADLINE_CONTEXT_KEY

    data = callback.data or {}
    dag_run = ((data.get("kwargs") or {}).get("context") or {}).get("dag_run") or {}
    dag_id = data.get("dag_id") or dag_run.get("dag_id") or "unknown"
    run_id = (data.get(DEADLINE_CONTEXT_KEY) or {}).get("run_id") or dag_run.get("dag_run_id") or "unknown"
    return get_callback_log_relative_path(dag_id, run_id, callback.id)
