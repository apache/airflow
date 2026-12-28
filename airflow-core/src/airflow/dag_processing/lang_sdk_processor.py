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
"""Parse a native Lang-SDK Dag file with the runtime of the coordinator whose Dag importer claims it."""

from __future__ import annotations

import functools
import os
import selectors
import signal
import time
from contextlib import suppress
from pathlib import Path
from socket import socket
from typing import TYPE_CHECKING, Annotated, ClassVar, Literal, cast

import attrs
import msgspec
import psutil
from pydantic import BaseModel, Field, TypeAdapter
from uuid6 import uuid7

from airflow import settings
from airflow.configuration import conf
from airflow.dag_processing.bundles.base import BundleParseContext  # noqa: TC001
from airflow.dag_processing.importer_routing import get_claiming_importer
from airflow.dag_processing.post_parse import (
    POST_VALIDATE_STEPS,
    PRE_VALIDATE_STEPS,
    PostParseContext,
    SidecarBatch,
    collect_requests,
)
from airflow.dag_processing.processor import (
    BaseDagFileProcessorProcess,
    DagFileParseRequest,
    DagFileParsingResult,
    ToManagerMessage,
)
from airflow.exceptions import DeserializationError
from airflow.sdk._shared.secrets_masker import redact  # noqa: SDK001
from airflow.sdk.coordinators._sidecar.comms import SidecarCallFailed
from airflow.sdk.coordinators._sidecar.jobs.parse import ResolvedPythonValues, ResolvePythonValues
from airflow.sdk.coordinators._sidecar.parse import (
    ParseSidecarClient,
    build_parse_sidecar_app,
    run_parse_sidecar,
)
from airflow.sdk.coordinators._subprocess import _is_connection_from_pid, _start_server
from airflow.sdk.execution_time import supervisor
from airflow.sdk.execution_time.comms import CommsDecoder, ErrorResponse, _RequestFrame
from airflow.sdk.execution_time.supervisor import (
    ResponseSent,
    length_prefixed_frame_reader,
    make_buffered_socket_reader,
    process_log_messages_from_subprocess,
    register_request_method,
)
from airflow.sdk.importers import DagImporterRegistry, DagSourceCode, FilesystemDagDefinition
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.coordinators._sidecar.jobs.parse import RequestError, SidecarReply
    from airflow.sdk.execution_time.supervisor import RequestHandler, RequestResult
    from airflow.typing_compat import Self

# How long a runtime may keep running after its parse result, as Node does while a handle stays open.
_EXIT_GRACE_PERIOD = 5.0

_IMPORT_TIMEOUT_SETTING = "[core] dagbag_import_timeout or the get_dagbag_import_timeout policy"
_PROCESSOR_TIMEOUT_SETTING = "[dag_processor] dag_file_processor_timeout"


# StartLangSDKRuntime and LangSDKRuntimeSchemaVersion pass only between the manager and its forked
# child before the exec, so they are not part of the supervisor schema the runtimes speak.


class StartLangSDKRuntime(BaseModel):
    """Ask the parse child to exec the runtime that parses *file*."""

    file: str
    bundle_path: Path
    bundle_name: str
    dag_file_rel_path: str
    bundle_config: BundleParseContext | None = None
    comm_address: tuple[str, int]
    logs_address: tuple[str, int]
    type: Literal["StartLangSDKRuntime"] = "StartLangSDKRuntime"


class LangSDKRuntimeSchemaVersion(BaseModel):
    """The schema version and the import timeout of the runtime the parse child is about to exec."""

    schema_version: str | None
    import_timeout: float | None = None
    """Seconds from the start of the parse; ``None`` means no timeout."""
    type: Literal["LangSDKRuntimeSchemaVersion"] = "LangSDKRuntimeSchemaVersion"


LangSDKToManager = Annotated[LangSDKRuntimeSchemaVersion | ToManagerMessage, Field(discriminator="type")]


def _get_import_timeout(path: str) -> float | None:
    """Return the ``get_dagbag_import_timeout`` policy's timeout for *path*; ``None`` means none."""
    timeout = settings.get_dagbag_import_timeout(path)
    if not isinstance(timeout, (int, float)):
        raise TypeError(f"Value ({timeout}) from get_dagbag_import_timeout must be int or float")
    return timeout if timeout > 0 else None


def _get_exchange_timeout_message(timeout: float | None, setting: str) -> str:
    return f"The parse-time Python sidecar did not answer within {timeout}s, the limit set by {setting}"


def _start_runtime_entrypoint(*, importer_registry: DagImporterRegistry | None = None) -> None:
    """Exec the runtime that parses the file named by the start request, or report why it cannot start."""
    os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "client"
    # fd 0 becomes the runtime's stdin, so the request channel moves to a close-on-exec copy.
    comms = CommsDecoder[StartLangSDKRuntime, LangSDKRuntimeSchemaVersion | DagFileParsingResult](
        socket=socket(fileno=os.dup(0)),
        body_decoder=TypeAdapter(StartLangSDKRuntime),
    )
    devnull = os.open(os.devnull, os.O_RDONLY)
    os.dup2(devnull, 0)
    os.close(devnull)

    msg = comms._get_response()
    if not isinstance(msg, StartLangSDKRuntime):
        raise RuntimeError(f"Required first message to be a StartLangSDKRuntime, it was {msg}")

    def report_schema_version(schema_version: str | None) -> None:
        comms.send(LangSDKRuntimeSchemaVersion(schema_version=schema_version, import_timeout=import_timeout))

    try:
        # The policy is user code: it runs in this child, where a failure is only this file's import error.
        import_timeout = _get_import_timeout(msg.file)
        if msg.bundle_config is not None and importer_registry is None:
            importer_registry = DagImporterRegistry.from_config(
                bundle_name=msg.bundle_name, bundle_importers=msg.bundle_config.importers
            )
        if (importer := get_claiming_importer(msg.file, msg.bundle_name, registry=importer_registry)) is None:
            raise RuntimeError(f"No coordinator Dag importer claims {msg.file}")
        importer.get_parsing_coordinator().parse_dag(
            path=Path(msg.file),
            bundle_path=msg.bundle_path,
            comm_address=msg.comm_address,
            logs_address=msg.logs_address,
            report_schema_version=report_schema_version,
        )
    except Exception as e:
        comms.send(
            DagFileParsingResult(
                fileloc=msg.file,
                serialized_dags=[],
                import_errors={
                    msg.dag_file_rel_path: f"Cannot start the Lang-SDK runtime: {type(e).__name__}: {e}"
                },
            )
        )


_Channel = Literal["comm", "logs"]


@attrs.define
class _ParseExchange:
    """The one call to the parse-time Python sidecar that a Dag file needs, from its start to its outcome."""

    parsed: DagFileParsingResult
    ctx: PostParseContext
    batch: SidecarBatch
    deadline: float | None
    """The ``time.monotonic()`` by which the sidecar must have answered, or None for no limit."""
    outcome: ResolvedPythonValues | SidecarCallFailed | None = None

    def finish(self, outcome: ResolvedPythonValues | SidecarCallFailed) -> None:
        self.outcome = outcome


@attrs.define(kw_only=True)
class LangSDKDagFileProcessorProcess(BaseDagFileProcessorProcess):
    """
    Parse a native Lang-SDK Dag file with its coordinator's runtime.

    The forked parse child finds the coordinator, reports the runtime's schema version and execs the
    runtime. The runtime connects back to two listeners this process owns and answers the
    ``DagFileParseRequest`` itself, so the request is sent once it has connected.

    When a step of the parse result needs a value that only Python can resolve, this process sends the
    requests of the whole file to a Python sidecar in one call and keeps servicing its selector, so other files
    keep parsing. The file is ready once the runtime has exited and the exchange has finished.
    """

    decoder: ClassVar[TypeAdapter[LangSDKToManager]] = TypeAdapter[LangSDKToManager](LangSDKToManager)

    bundle_config: BundleParseContext | None = None
    importer_registry: DagImporterRegistry | None = None

    _listeners: dict[_Channel, socket]
    _parse_request: DagFileParseRequest
    _runtime_schema_version: str | None = attrs.field(default=None, init=False)
    _import_timeout: float | None = attrs.field(default=None, init=False)
    _schema_version_reported: bool = attrs.field(default=False, init=False)
    _parsing_result_monotonic: float | None = attrs.field(default=None, init=False)
    _parse_exchange: _ParseExchange | None = attrs.field(default=None, init=False)
    _sidecar_client: ParseSidecarClient | None = attrs.field(default=None, init=False)
    _unverified_connections: list[tuple[socket, _Channel]] = attrs.field(factory=list, init=False)
    _group_killed: bool = attrs.field(default=False, init=False)

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        path: str | os.PathLike[str],
        bundle_path: Path,
        bundle_name: str,
        dag_file_rel_path: str,
        bundle_config: BundleParseContext | None = None,
        importer_registry: DagImporterRegistry | None = None,
        **kwargs,
    ) -> Self:
        listeners: dict[_Channel, socket] = {"comm": _start_server(), "logs": _start_server()}
        try:
            for listener in listeners.values():
                listener.setblocking(False)
            parse_request = DagFileParseRequest(
                file=os.fspath(path), bundle_path=bundle_path, bundle_name=bundle_name
            )
            use_exec = supervisor._should_use_exec()
            target: Callable[[], None] = _start_runtime_entrypoint
            if importer_registry is not None and not use_exec:
                target = functools.partial(_start_runtime_entrypoint, importer_registry=importer_registry)
            proc = super().start(
                target=target,
                use_exec=use_exec,
                new_process_group=True,
                bundle_name=bundle_name,
                dag_file_rel_path=dag_file_rel_path,
                listeners=listeners,
                parse_request=parse_request,
                bundle_config=bundle_config,
                importer_registry=importer_registry,
                **kwargs,
            )
        except BaseException:
            for listener in listeners.values():
                listener.close()
            raise
        for channel, listener in listeners.items():
            proc._open_sockets[listener] = f"{channel}-listener"
            proc.selector.register(
                listener,
                selectors.EVENT_READ,
                (functools.partial(proc._accept_connection, channel=channel), proc._on_socket_closed),
            )
        proc.send_msg(
            StartLangSDKRuntime(
                file=parse_request.file,
                bundle_path=bundle_path,
                bundle_name=bundle_name,
                dag_file_rel_path=dag_file_rel_path,
                bundle_config=bundle_config,
                comm_address=listeners["comm"].getsockname()[:2],
                logs_address=listeners["logs"].getsockname()[:2],
            ),
            request_id=0,
        )
        return proc

    @classmethod
    def run(
        cls,
        *,
        path: str | os.PathLike[str],
        bundle_path: Path,
        bundle_name: str,
        dag_file_rel_path: str,
        logger: FilteringBoundLogger,
    ) -> DagFileParsingResult:
        """
        Parse *path* outside the Dag processor and wait for the result.

        There is no API client, so each request of the runtime that needs one gets an error. The file's import
        timeout bounds the parse. ``[dag_processor] dag_file_processor_timeout`` does until the parse child
        reports it, and while the Python sidecar answers when the file has no import timeout.
        """
        processor_timeout = conf.getfloat("dag_processor", "dag_file_processor_timeout")
        with selectors.DefaultSelector() as selector:
            proc = cls.start(
                id=uuid7(),
                path=path,
                bundle_path=bundle_path,
                bundle_name=bundle_name,
                dag_file_rel_path=dag_file_rel_path,
                selector=selector,
                logger=logger,
            )
            try:
                while not proc.is_ready:
                    timeout, setting = proc._import_timeout, _IMPORT_TIMEOUT_SETTING
                    if not proc._schema_version_reported or (
                        timeout is None and proc._parse_exchange is not None
                    ):
                        timeout, setting = processor_timeout, _PROCESSOR_TIMEOUT_SETTING
                    if timeout is not None and time.monotonic() - proc.start_time > timeout:
                        # Unlike is_ready, this does not wait for an exited runtime's leftover processes,
                        # which can hold its sockets open. close() closes them.
                        proc._time_out(timeout, setting)
                        break
                    proc._service_subprocess(max_wait_time=0.1)
            except BaseException:
                proc._kill_runtime()
                raise
            finally:
                proc.close()
        return cast("DagFileParsingResult", proc.parsing_result)

    def _accept_connection(self, listener: socket, *, channel: _Channel) -> bool:
        try:
            conn, _ = listener.accept()
        except (BlockingIOError, InterruptedError):
            return True
        conn.setblocking(True)
        self._unverified_connections.append((conn, channel))
        self._verify_connections()
        return True

    def _verify_connections(self) -> None:
        """
        Use each accepted connection once it is confirmed to come from the runtime.

        A connection that is not visible yet stays pending and is checked again on the next
        ``is_ready`` poll, so the caller's loop never waits here.
        """
        pending = []
        for conn, channel in self._unverified_connections:
            if channel not in self._listeners:
                # The runtime already connected this channel.
                conn.close()
                continue
            try:
                owned = _is_connection_from_pid(conn, self.pid)
            except OSError:
                conn.close()
                continue
            if not owned:
                pending.append((conn, channel))
                continue
            self._close_listener(channel)
            if channel == "comm":
                self._register_comm(conn)
            else:
                self._register_logs(conn)
        self._unverified_connections = pending

    def _close_listener(self, channel: _Channel) -> None:
        if (listener := self._listeners.pop(channel, None)) is not None:
            self._on_socket_closed(listener)
            listener.close()

    def _close_listeners(self) -> None:
        """Close the listeners of a runtime that did not connect, and connections never verified."""
        for channel in list(self._listeners):
            self._close_listener(channel)
        for conn, _ in self._unverified_connections:
            conn.close()
        self._unverified_connections = []

    def _register_comm(self, conn: socket) -> None:
        self.stdin = conn
        self._open_sockets[conn] = "requests"
        read_frame, on_close = length_prefixed_frame_reader(
            self._handle_valid_requests(), on_close=self._on_socket_closed
        )

        def read_valid_frame(sock: socket) -> bool:
            # A frame that does not decode would otherwise escape the Dag processor's selector loop.
            try:
                return read_frame(sock)
            except msgspec.DecodeError as e:
                self._fail_on_invalid_message(f"The Lang-SDK runtime sent an invalid frame: {e}")
                return False

        self.selector.register(conn, selectors.EVENT_READ, (read_valid_frame, on_close))
        # The parse child reports the version and waits for the reply before it execs the runtime,
        # so the version is known here. It is set only now, so the child's messages are not migrated.
        self._subprocess_schema_version = self._runtime_schema_version
        try:
            self.send_msg(self._parse_request, request_id=0)
        except (BrokenPipeError, ConnectionResetError):
            # The runtime can die after connecting but before this send; `_check_subprocess_exit`
            # reports why on the next `is_ready` poll, once the process has actually exited.
            self._on_socket_closed(conn)
            conn.close()

    def _handle_valid_requests(self) -> Generator[None, _RequestFrame, None]:
        """
        Pass each request on to ``handle_requests``, or kill the runtime at one that does not validate.

        ``handle_requests`` would only log such a request, and the runtime would wait for a reply.
        """
        requests = self.handle_requests(self.process_log)
        next(requests)
        while True:
            frame = yield
            try:
                self.decoder.validate_python(self._deserialize_request(frame.body))
            except ValueError as e:
                self._fail_on_invalid_message(
                    f"The Lang-SDK runtime sent a message that does not validate: {e}"
                )
                return
            requests.send(frame)

    def _fail_on_invalid_message(self, message: str) -> None:
        """Kill the runtime; *message* is the import error unless a parse result was already received."""
        if self._awaiting_parse_result:
            self._set_import_error(message)
        else:
            self.process_log.warning(
                "Ignoring an invalid message from the Lang-SDK runtime after its parse result", error=message
            )
        self._kill_runtime()

    def _register_logs(self, conn: socket) -> None:
        self._open_sockets[conn] = "logs"
        self.selector.register(
            conn,
            selectors.EVENT_READ,
            make_buffered_socket_reader(
                process_log_messages_from_subprocess(self._get_target_loggers()),
                on_close=self._on_socket_closed,
            ),
        )

    @property
    def _awaiting_parse_result(self) -> bool:
        """Whether the runtime has not sent its parse result yet, which the import timeout still bounds."""
        return self.parsing_result is None and self._parse_exchange is None

    def _set_import_error(self, message: str) -> None:
        self.parsing_result = DagFileParsingResult(
            fileloc=self._parse_request.file,
            serialized_dags=[],
            import_errors={self.dag_file_rel_path: message},
        )

    def _handle_runtime_schema_version(
        self, msg: LangSDKRuntimeSchemaVersion, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        if self._schema_version_reported:
            self._reject_request(msg, log, req_id)
            return ResponseSent.ALREADY_SENT
        self._runtime_schema_version = msg.schema_version
        self._import_timeout = msg.import_timeout
        self._schema_version_reported = True
        return None, {}

    def _handle_parsing_result(
        self, msg: DagFileParsingResult, log: FilteringBoundLogger, req_id: int
    ) -> RequestResult | ResponseSent:
        if self.parsing_result is not None or self._parse_exchange is not None:
            log.warning("Ignoring another parse result from the Lang-SDK runtime", fileloc=msg.fileloc)
            self.send_msg(
                None,
                request_id=req_id,
                error=ErrorResponse(detail={"message": "A parse result was already received"}),
            )
            return ResponseSent.ALREADY_SENT
        self._parsing_result_monotonic = time.monotonic()
        ctx = PostParseContext(
            bundle_name=self.bundle_name,
            dag_file_rel_path=self.dag_file_rel_path,
            bundle_config=self.bundle_config,
        )
        batch = collect_requests(msg.serialized_dags, PRE_VALIDATE_STEPS)
        if not batch.requests:
            self._finish_parse(msg, ctx, batch, [])
            return None, {}
        timeout = self._import_timeout
        deadline = None if timeout is None else self.start_time + timeout
        if timeout is not None and deadline is not None and time.monotonic() >= deadline:
            # A result read late may have been sent in time, so only the sidecar work left is refused.
            self._time_out(timeout, _IMPORT_TIMEOUT_SETTING)
            return ResponseSent.ALREADY_SENT
        self._start_exchange(msg, ctx, batch, deadline)
        return None, {}

    def _finish_parse(
        self,
        msg: DagFileParsingResult,
        file_ctx: PostParseContext,
        batch: SidecarBatch,
        results: list[SidecarReply | RequestError],
    ) -> None:
        """
        Run the steps on each Dag of *msg*, and keep the result as the one of the file.

        *results* are the answers of the sidecar to the requests of *batch*.
        """
        import_errors = dict(msg.import_errors or {})
        serialized_dags = []
        for position, dag in enumerate(msg.serialized_dags):
            try:
                ctx = attrs.evolve(file_ctx, sidecar_results=batch.get_dag_results(position, results))
                for raw_step in PRE_VALIDATE_STEPS:
                    raw_step.apply(dag.data, ctx)
                deserialized = DagSerialization.validate_serialized_dag(dag.data)
                for step in POST_VALIDATE_STEPS:
                    step.apply(dag.data, deserialized, ctx)
            except DeserializationError as e:
                message = f"Cannot load the serialized Dag: {e}"
            except Exception as e:
                message = f"{type(e).__name__}: {e}"
            else:
                serialized_dags.append(dag)
                continue
            self.process_log.warning(message)
            previous = import_errors.get(self.dag_file_rel_path)
            import_errors[self.dag_file_rel_path] = f"{previous}\n{message}" if previous else message
        self.parsing_result = msg.model_copy(
            update={
                "serialized_dags": serialized_dags,
                # The runtime reads connections and variables through this process, which registers them.
                "import_errors": {path: str(redact(error)) for path, error in import_errors.items()} or None,
                "dag_source_codes": self._read_dag_source_codes(serialized_dags),
            }
        )

    def _start_exchange(
        self, msg: DagFileParsingResult, ctx: PostParseContext, batch: SidecarBatch, deadline: float | None
    ) -> None:
        """
        Send the requests of the file to a new Python sidecar; ``is_ready`` takes the outcome.

        *deadline* is the ``time.monotonic()`` at which the import timeout of the file passes, if it has one.
        """
        remaining = None if deadline is None else deadline - time.monotonic()
        exchange = _ParseExchange(parsed=msg, ctx=ctx, batch=batch, deadline=deadline)
        self._parse_exchange = exchange
        try:
            self._sidecar_client = ParseSidecarClient(
                id=self.id,
                logger=self.process_log,
                selector=self.selector,
                app=build_parse_sidecar_app(),
                target=run_parse_sidecar,
            )
            self._sidecar_client.call(
                ResolvePythonValues(requests=batch.requests, timeout=remaining), exchange.finish
            )
        except Exception as e:
            self.process_log.exception("Failed to start the parse-time Python sidecar")
            self._fail_exchange(f"The parse-time Python sidecar failed: {type(e).__name__}: {e}")

    def _poll_exchange(self) -> None:
        """Take the outcome of the exchange once it has one, and stop it at its deadline."""
        if (exchange := self._parse_exchange) is None:
            return
        if exchange.outcome is None and self._sidecar_client is not None:
            try:
                self._sidecar_client.check_deadlines()
            except Exception as e:
                self.process_log.exception("Failed to check the deadlines of the parse-time Python sidecar")
                self._fail_exchange(f"The parse-time Python sidecar failed: {type(e).__name__}: {e}")
                return
        outcome = exchange.outcome
        if isinstance(outcome, ResolvedPythonValues):
            self._complete_exchange(exchange, outcome.results)
        elif exchange.deadline is not None and time.monotonic() >= exchange.deadline:
            self._kill_sidecar()
            self._fail_exchange(_get_exchange_timeout_message(self._import_timeout, _IMPORT_TIMEOUT_SETTING))
        elif isinstance(outcome, SidecarCallFailed):
            self._fail_exchange(f"The parse-time Python sidecar failed: {outcome.error}")

    def _complete_exchange(
        self, exchange: _ParseExchange, results: list[SidecarReply | RequestError]
    ) -> None:
        if len(results) != (asked := len(exchange.batch.requests)):
            self._fail_exchange(
                f"The parse-time Python sidecar failed: Got {len(results)} results for {asked} requests"
            )
            return
        self._parse_exchange = None
        self._finish_parse(exchange.parsed, exchange.ctx, exchange.batch, results)
        self._close_sidecar()

    def _fail_exchange(self, message: str) -> None:
        """Stop the sidecar, and make *message* the import error of the file."""
        self._parse_exchange = None
        self._set_import_error(message)
        self._close_sidecar()

    def _close_sidecar(self) -> None:
        """
        Stop the sidecar once it has no call to answer, and read its last logs.

        This does not wait for the sidecar to exit, which would stall the loop of the caller that serves
        every file. ``is_ready`` calls this again until the sidecar has exited.
        """
        if (client := self._sidecar_client) is None:
            return
        try:
            stopped = client.try_close()
        except Exception:
            self.process_log.exception("Failed to stop the parse-time Python sidecar")
            self._kill_sidecar()
            return
        if stopped:
            self._sidecar_client = None

    def _kill_sidecar(self) -> None:
        """Stop the sidecar without waiting for a call that it may be stuck in, which would stall the caller."""
        client, self._sidecar_client = self._sidecar_client, None
        if client is None:
            return
        try:
            client.kill()
        except Exception:
            self.process_log.exception("Failed to stop the parse-time Python sidecar")

    def _read_dag_source_codes(self, serialized_dags: list[LazyDeserializedDAG]) -> dict[str, DagSourceCode]:
        """
        Read each Dag's own source with its Dag importer, keyed by dag_id.

        A binary artifact cannot be read as text, so a source that cannot be read is a placeholder.
        """
        if not serialized_dags:
            return {}
        file = self._parse_request.file
        try:
            if (
                importer := get_claiming_importer(file, self.bundle_name, registry=self.importer_registry)
            ) is None:
                raise RuntimeError(f"No coordinator Dag importer claims {file}")
        except Exception as e:
            self.process_log.warning("Cannot read the Dag source", fileloc=file, error=str(e))
            placeholder = DagSourceCode(f"Cannot read the source of {self.dag_file_rel_path}: {e}", "text")
            return dict.fromkeys((dag.dag_id for dag in serialized_dags), placeholder)

        sources: dict[str, DagSourceCode] = {}
        for dag in serialized_dags:
            try:
                sources[dag.dag_id] = importer.get_source_code(
                    FilesystemDagDefinition(Path(file)), dag.dag_id
                )
            except Exception as e:
                self.process_log.warning(
                    "Cannot read the Dag source", fileloc=file, dag_id=dag.dag_id, error=str(e)
                )
                sources[dag.dag_id] = DagSourceCode(
                    f"Cannot read the source of {self.dag_file_rel_path}: {e}", "text"
                )
        return sources

    _request_handlers: ClassVar[dict[type[BaseModel], RequestHandler[LangSDKDagFileProcessorProcess]]] = {
        **BaseDagFileProcessorProcess._common_request_handlers,
        **dict([register_request_method(LangSDKRuntimeSchemaVersion, _handle_runtime_schema_version)]),
    }

    @property
    def is_ready(self) -> bool:
        self._verify_connections()
        self._poll_exchange()
        if self._parse_exchange is None:
            self._close_sidecar()
        if (
            self._parsing_result_monotonic is not None
            and time.monotonic() - self._parsing_result_monotonic > _EXIT_GRACE_PERIOD
        ):
            if self._exit_code is None:
                self.process_log.warning(
                    "The Lang-SDK runtime did not exit after its parse result; killing it"
                )
            elif not self._group_killed:
                self.process_log.warning(
                    "The Lang-SDK runtime left processes holding its output after its parse result; "
                    "killing them"
                )
            self._kill_runtime()
        if (
            self._import_timeout is not None
            and self._awaiting_parse_result
            and self._exit_code is None
            and time.monotonic() - self.start_time > self._import_timeout
        ):
            self._time_out(self._import_timeout, _IMPORT_TIMEOUT_SETTING)
        if self._check_subprocess_exit() is None:
            return False
        self._close_listeners()
        if not super().is_ready or self._parse_exchange is not None or self._sidecar_client is not None:
            return False
        if self.parsing_result is None:
            self._set_import_error(
                f"The Lang-SDK runtime exited with code {self._exit_code} without a parse result"
            )
        return True

    def _time_out(self, timeout: float, setting: str) -> None:
        """Kill the runtime; unless a parse result was received, the import error names *setting*."""
        if self._parse_exchange is not None:
            self._kill_sidecar()
            self._fail_exchange(_get_exchange_timeout_message(timeout, setting))
        elif self.parsing_result is None:
            self._set_import_error(
                f"The Lang-SDK runtime did not parse {self._parse_request.file} within {timeout}s, "
                f"the limit set by {setting}"
            )
        self._kill_runtime()

    def _kill_runtime(self) -> None:
        """
        Kill the runtime's process group and wait for the runtime, without servicing its sockets.

        Their handler may have failed. The wait is bounded so that a runtime stuck in the kernel does not
        stall the caller's loop; ``is_ready`` sees it exit later.
        """
        if self._exit_code is not None:
            self._kill_leftovers()
            return
        try:
            self._signal_subprocess(signal.SIGKILL)
            self._group_killed = True
            self._exit_code = self._process.wait(timeout=_EXIT_GRACE_PERIOD)
        except (self._process.ProcessNotFound, ProcessLookupError):
            self._exit_code = -1
        except self._process.TimeoutExpired:
            self.process_log.warning("The Lang-SDK runtime did not exit after SIGKILL", pid=self.pid)

    def _kill_leftovers(self) -> None:
        """
        Kill the processes an exited runtime left in its process group, which can keep its sockets open.

        The group is killed once, and not when another process has reused the runtime's pid, since the
        group could then be that process's.
        """
        if self._exit_code is None or self._group_killed or not self._new_process_group:
            return
        self._group_killed = True
        if psutil.pid_exists(self.pid):
            return
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(self.pid, signal.SIGKILL)

    def kill(
        self,
        signal_to_send: signal.Signals = signal.SIGINT,
        escalation_delay: float = 5.0,
        force: bool = False,
    ) -> None:
        """Stop the parse sidecar, which can still run once the runtime has exited, then the runtime."""
        self._kill_sidecar()
        super().kill(signal_to_send, escalation_delay, force)

    def close(self) -> None:
        self._kill_sidecar()
        # A listener has nothing to drain, and cleanup would call its accept handler forever.
        self._close_listeners()
        self._kill_leftovers()
        super().close()
