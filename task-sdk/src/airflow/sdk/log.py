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
from __future__ import annotations

import sys
from contextlib import suppress
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO, TextIO, cast

import structlog
import structlog.processors

# We have to import this here, as it is used in the type annotations at runtime even if it seems it is
# not used in the code. This is because Pydantic uses type at runtime to validate the types of the fields.
from pydantic import JsonValue  # noqa: TC002

if TYPE_CHECKING:
    from structlog.typing import EventDict, FilteringBoundLogger, Processor

    from airflow.sdk._shared.logging.remote import RemoteLogIO
    from airflow.sdk.execution_time.comms import CommsDecoder, ToSupervisor, ToTask
    from airflow.sdk.types import Logger, RuntimeTaskInstanceProtocol as RuntimeTI


from airflow.sdk._shared.secrets_masker import _secrets_masker, redact


class _ActiveLoggingConfig:
    """Internal class to track active logging configuration."""

    logging_config_loaded = False
    remote_task_log: RemoteLogIO | None = None
    default_remote_conn_id: str | None = None

    @classmethod
    def set(cls, remote_task_log: RemoteLogIO | None, default_remote_conn_id: str | None) -> None:
        """Set remote logging configuration."""
        cls.remote_task_log = remote_task_log
        cls.default_remote_conn_id = default_remote_conn_id
        cls.logging_config_loaded = True


def mask_logs(logger: Any, method_name: str, event_dict: EventDict) -> EventDict:
    event_dict = redact(event_dict)  # type: ignore[assignment]
    return event_dict


def get_masked_logger(logger_name: str) -> FilteringBoundLogger:
    """Return a structlog logger guaranteed to mask Task SDK secrets before rendering."""
    procs = list(structlog.get_config()["processors"])
    if mask_logs in procs:
        return cast("FilteringBoundLogger", structlog.get_logger(logger_name=logger_name).bind())
    procs.insert(-1, mask_logs)
    return cast(
        "FilteringBoundLogger",
        structlog.wrap_logger(None, processors=procs, logger_name=logger_name).bind(),
    )


@cache
def logging_processors(
    json_output: bool,
    log_format: str = "",
    colors: bool = True,
    sending_to_supervisor: bool = False,
) -> tuple[Processor, ...]:
    from airflow.sdk._shared.logging.structlog import structlog_processors

    extra_processors: tuple[Processor, ...] = ()

    mask_secrets = not sending_to_supervisor
    if mask_secrets:
        extra_processors += (mask_logs,)

    if (remote := load_remote_log_handler()) and (remote_processors := getattr(remote, "processors", None)):
        extra_processors += remote_processors

    procs, _, final_writer = structlog_processors(
        json_output=json_output, log_format=log_format, colors=colors
    )
    return tuple(procs) + extra_processors + (final_writer,)


@cache
def configure_logging(
    json_output: bool = False,
    log_level: str = "DEFAULT",
    output: BinaryIO | TextIO | None = None,
    cache_logger_on_first_use: bool = True,
    sending_to_supervisor: bool = False,
    colored_console_log: bool | None = None,
):
    """Set up struct logging and stdlib logging config."""
    from airflow.sdk.configuration import conf

    if log_level == "DEFAULT":
        log_level = "INFO"

        log_level = conf.get("logging", "logging_level", fallback="INFO")

    # If colored_console_log is not explicitly set, read from configuration
    if colored_console_log is None:
        colored_console_log = conf.getboolean("logging", "colored_console_log", fallback=True)

    namespace_log_levels = conf.get("logging", "namespace_levels", fallback=None)

    from airflow.sdk._shared.logging import configure_logging, translate_config_values

    log_fmt, callsite_params = translate_config_values(
        log_format=conf.get("logging", "log_format"),
        callsite_params=conf.getlist("logging", "callsite_parameters", fallback=[]),
    )

    mask_secrets = not sending_to_supervisor
    extra_processors: tuple[Processor, ...] = ()

    if mask_secrets:
        extra_processors += (mask_logs,)

    configure_logging(
        json_output=json_output,
        log_level=log_level,
        namespace_log_levels=namespace_log_levels,
        log_format=log_fmt,
        output=output,
        cache_logger_on_first_use=cache_logger_on_first_use,
        colors=colored_console_log,
        extra_processors=extra_processors,
        callsite_parameters=callsite_params,
    )

    # Build the remote handler after dictConfig(), which closes every previously registered handler.
    if (
        not sending_to_supervisor
        and (remote := load_remote_log_handler())
        and (remote_processors := getattr(remote, "processors", None))
    ):
        current_processors = list(structlog.get_config()["processors"])
        updated_processors = current_processors[:-1] + list(remote_processors) + [current_processors[-1]]
        structlog.configure(processors=updated_processors)


def logger_at_level(name: str, level: int) -> Logger:
    """Create a new logger at the given level."""
    from airflow.sdk._shared.logging.structlog import LEVEL_TO_FILTERING_LOGGER

    return structlog.wrap_logger(
        None, wrapper_class=LEVEL_TO_FILTERING_LOGGER[level], logger_factory_args=(name)
    )


def init_log_file(local_relative_path: str) -> Path:
    """
    Ensure log file and parent directories are created.

    Any directories that are missing are created with the right permission bits.
    """
    from airflow.sdk._shared.logging import init_log_file
    from airflow.sdk.configuration import conf

    new_file_permissions = int(
        conf.get("logging", "file_task_handler_new_file_permissions", fallback="0o664"),
        8,
    )
    new_folder_permissions = int(
        conf.get("logging", "file_task_handler_new_folder_permissions", fallback="0o775"),
        8,
    )

    base_log_folder = conf.get("logging", "base_log_folder")

    return init_log_file(
        base_log_folder,
        local_relative_path,
        new_folder_permissions=new_folder_permissions,
        new_file_permissions=new_file_permissions,
    )


def _load_logging_config() -> None:
    """
    Load and cache the remote logging configuration from SDK config.

    SDK mirror of :func:`airflow.logging_config.load_logging_config` — see that
    function for the ``logging_config_class`` / ``REMOTE_TASK_LOG`` contract.
    """
    from airflow.sdk._shared.logging.factory import resolve_remote_task_log
    from airflow.sdk._shared.module_loading import import_string
    from airflow.sdk.configuration import conf
    from airflow.sdk.providers_manager_runtime import ProvidersManagerTaskRuntime

    remote_task_log, default_remote_conn_id = resolve_remote_task_log(
        conf=conf,
        providers_manager=ProvidersManagerTaskRuntime(),
        import_string=import_string,
    )
    _ActiveLoggingConfig.set(remote_task_log, default_remote_conn_id)


def load_remote_log_handler() -> RemoteLogIO | None:
    if not _ActiveLoggingConfig.logging_config_loaded:
        _load_logging_config()
    return _ActiveLoggingConfig.remote_task_log


def load_remote_conn_id() -> str | None:
    from airflow.sdk.configuration import conf

    if conn_id := conf.get("logging", "remote_log_conn_id", fallback=None):
        return conn_id

    if not _ActiveLoggingConfig.logging_config_loaded:
        _load_logging_config()
    return _ActiveLoggingConfig.default_remote_conn_id


def relative_path_from_logger(logger) -> Path | None:
    if not logger:
        return None
    if not hasattr(logger, "_file"):
        logger.warning("Unable to find log file, logger was of unexpected type", type=type(logger))
        return None

    fh = logger._file
    fname = fh.name

    if fh.fileno() == 1 or not isinstance(fname, str):
        # Logging to stdout, or something odd about this logger, don't try to upload!
        return None

    from airflow.sdk.configuration import conf

    base_log_folder = conf.get("logging", "base_log_folder")
    path = Path(fname)
    if not path.is_relative_to(base_log_folder):
        # Files outside base_log_folder (or non-file names like '<stderr>') are kept local, not uploaded.
        return None
    return path.relative_to(base_log_folder)


def upload_to_remote(logger: FilteringBoundLogger, ti: RuntimeTI | None = None):
    raw_logger = getattr(logger, "_logger")

    handler = load_remote_log_handler()
    if not handler:
        return

    try:
        relative_path = relative_path_from_logger(raw_logger)
    except Exception:
        return
    if not relative_path:
        return

    log_relative_path = relative_path.as_posix()
    handler.upload(log_relative_path, ti)


def _supervisor_comms() -> CommsDecoder[ToTask, ToSupervisor] | None:
    """
    Return the supervisor comms channel if this is a task execution context, else None.

    Every process that sets ``SUPERVISOR_COMMS`` has already imported ``task_runner``, so it is read
    from ``sys.modules`` rather than imported: importing it here would load the whole task runtime
    into every other process (CLI, scheduler, API server) that masks a config value at startup.
    Asked through ``task_runner.get_supervisor_comms()``, which also answers ``None`` where the comms
    are hidden.
    """
    task_runner = sys.modules.get("airflow.sdk.execution_time.task_runner")
    # ``task_runner`` may still be importing and not define the function yet.
    get_supervisor_comms = getattr(task_runner, "get_supervisor_comms", None)
    if get_supervisor_comms is None:
        return None
    return get_supervisor_comms()


def mask_secret(secret: JsonValue, name: str | None = None) -> None:
    """
    Mask a secret in both task process and supervisor process.

    For secrets loaded from backends (Vault, env vars, etc.), this ensures
    they're masked in both the task subprocess AND supervisor's log output.
    Works safely in both sync and async contexts.
    """
    _secrets_masker().add_mask(secret, name)

    if comms := _supervisor_comms():
        with suppress(Exception):
            # Imported here because comms (and the msgspec/pydantic models it pulls in) is only
            # loaded in task execution, where task_runner has already imported it.
            from airflow.sdk.execution_time.comms import MaskSecret

            comms.send(MaskSecret(value=secret, name=name))


async def amask_secret(secret: JsonValue, name: str | None = None) -> None:
    """
    Async version of mask_secret for use in async contexts.

    Uses asend() instead of send() to avoid deadlock when called from within
    an async task that already has an asend() in flight.
    """
    _secrets_masker().add_mask(secret, name)

    if comms := _supervisor_comms():
        with suppress(Exception):
            # Imported here for the same reason as in ``mask_secret``.
            from airflow.sdk.execution_time.comms import MaskSecret

            await comms.asend(MaskSecret(value=secret, name=name))


def reset_logging():
    """
    Convince for testing. Not for production use.

    :meta private:
    """
    from airflow.sdk._shared.logging.structlog import _WarningsInterceptor, structlog_processors

    _WarningsInterceptor.reset()
    structlog_processors.cache_clear()
    logging_processors.cache_clear()
