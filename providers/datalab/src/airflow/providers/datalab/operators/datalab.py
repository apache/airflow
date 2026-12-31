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
"""Operators that run Datalab document requests and pipelines."""

from __future__ import annotations

import dataclasses
import json
import math
import os
import shutil
import tempfile
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import timedelta
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

from datalab_sdk import (
    ConversionResult,
    ConvertOptions,
    DatalabAPIError,
    DatalabError,
    DatalabNotFoundError,
    DatalabPollingTimeoutError,
    DatalabProcessingError,
    DatalabTransferTimeoutError,
    DatalabValidationError,
    ExtractOptions,
    FileResult,
    PipelineExecution,
    SegmentOptions,
    SubmittedRequest,
)

from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowFailException,
    AirflowTaskTimeout,
    BaseOperator,
    ObjectStoragePath,
    ResumableJobMixin,
    conf,
)
from airflow.providers.datalab.exceptions import (
    DatalabRequestFailedError,
    DatalabResultNotFoundError,
    DatalabWaitTimeoutError,
)
from airflow.providers.datalab.hooks.datalab import DatalabHook
from airflow.providers.datalab.triggers.datalab import (
    TERMINAL_PIPELINE_STATUSES,
    DatalabPipelineTrigger,
    DatalabRequestTrigger,
)

if TYPE_CHECKING:
    from datalab_sdk import DatalabClient

    from airflow.providers.common.compat.sdk import Context
    from airflow.triggers.base import BaseTrigger

DEFAULT_MAX_XCOM_CONTENT_BYTES = 64 * 1024
"""Largest result content, serialized as JSON, that an operator pushes to XCom."""

DEFAULT_POLL_INTERVAL = 5
DEFAULT_WAIT_TIMEOUT = 24 * 60 * 60

_NOT_FOUND = "not_found"
_UPLOAD_KEY = "datalab_upload"
_DEFERRAL_TIMEOUT_MARGIN = timedelta(hours=1)
# The error Airflow resumes a task with when its deferral timeout passes: "Trigger timeout" on Airflow 3,
# "Trigger/execution timeout" on 2.11, which raises it as a plain TaskDeferralError.
_DEFERRAL_TIMEOUT_ERRORS = ("Trigger timeout", "Trigger/execution timeout")
_FINAL_EVENT_STATUSES = ("done", "failed", _NOT_FOUND)
# Errors that say the job has finished: it failed, its result is gone, or its result timed out while
# it downloaded.
_FINISHED_JOB_ERRORS = (DatalabProcessingError, DatalabNotFoundError, DatalabTransferTimeoutError)


def _is_rejected(error: DatalabError) -> bool:
    """
    Return whether nothing was accepted: the SDK refused the call before sending it, or the API answered 4xx.

    A 408 or 409 may come after the API acted on the call, so neither counts.
    """
    if isinstance(error, DatalabValidationError):
        return True
    status = error.status_code if isinstance(error, DatalabAPIError) else None
    return status is not None and 400 <= status < 500 and status not in (408, 409)


_SUCCEEDED_PIPELINE_STATUSES = ("completed", "needs_review")


class _DatalabJobOperator(ResumableJobMixin, BaseOperator):
    """
    Submit one Datalab job, wait for it on the worker or in the triggerer, and build the XCom output.

    A retried task reconnects to the job it already submitted instead of submitting the document
    again (Airflow 3.3+; on older versions every try submits a new job).

    A ``file_path`` input is uploaded to Datalab storage first, and submitted as the stored file's
    ``datalab://`` reference, when ``processing_location`` is set or the connection turns on
    ``direct_upload``: the API refuses documents sent with the request in both cases for teams
    with a data residency region. The task deletes the stored file once the job has finished.
    """

    datalab_conn_id: str
    file_url: str | None
    file_path: str | os.PathLike | ObjectStoragePath | None
    output_path: str | ObjectStoragePath | None
    poll_interval: int
    wait_timeout: int
    deferrable: bool

    @staticmethod
    def _check_wait(poll_interval: int, wait_timeout: int) -> None:
        if poll_interval < 1:
            raise ValueError(f"poll_interval must be 1 second or more; got {poll_interval!r}")
        if wait_timeout < poll_interval:
            raise ValueError(
                f"wait_timeout ({wait_timeout!r}) must be at least poll_interval ({poll_interval!r})"
            )

    @cached_property
    def hook(self) -> DatalabHook:
        return DatalabHook(datalab_conn_id=self.datalab_conn_id)

    @property
    def client(self) -> DatalabClient:
        return self.hook.get_conn()

    @property
    def max_polls(self) -> int:
        return max(1, math.ceil(self.wait_timeout / self.poll_interval))

    def _check_one_input(self) -> None:
        if bool(self.file_url) == bool(self.file_path):
            raise ValueError("Pass exactly one of file_url and file_path.")

    _uploaded_file_id: int | None = None
    # The task state store, when a retry can reconnect to the job: it also keeps the job's upload.
    _state_store: Any = None
    _job_submitted: bool = False
    # A submission can reach Datalab before the SDK returns an ID for Airflow to store.
    _timeout_would_resubmit: bool = False
    _job_finished: bool = False

    def get_processing_location(self) -> str | None:
        """Return the residency region the job is processed in, or ``None`` for the team's default."""
        raise NotImplementedError

    def _is_direct_upload_needed(self) -> bool:
        return bool(self.get_processing_location()) or self.hook.settings.direct_upload

    @contextmanager
    def _prepare_submission_input(self) -> Iterator[tuple[str | None, str | None]]:
        """
        Yield the ``file_path`` and ``file_url`` to submit the job with.

        When the job needs a direct upload, the local file is uploaded to Datalab storage in the
        job's region first and replaced with its ``datalab://`` reference.
        """
        with self._local_input() as local:
            if local is None or not self._is_direct_upload_needed():
                yield local, self.file_url
                return
            location = self.get_processing_location()
            try:
                uploaded = self.client.upload_files(local, processing_location=location)
            except DatalabError as e:
                # The SDK tries to delete the record of a failed upload, and names it when the delete
                # was not confirmed.
                partial_file_id = getattr(e, "undeleted_file_id", None)
                if partial_file_id is not None:
                    self.log.warning(
                        "Uploading %s left file %s in Datalab storage, and Datalab could not delete "
                        "it. Delete it with the SDK's delete_file(%s).",
                        Path(local).name,
                        partial_file_id,
                        partial_file_id,
                    )
                raise
            self._uploaded_file_id = uploaded.file_id
            self.log.info(
                "Uploaded %s to Datalab storage as file %s (%s)",
                Path(local).name,
                uploaded.file_id,
                uploaded.reference,
            )
            try:
                yield None, uploaded.reference
            except BaseException as e:
                # The API did not accept the job, so nothing refers to the file.
                if isinstance(e, DatalabError) and (e.retryable or _is_rejected(e)):
                    self._delete_upload()
                else:
                    self._keep_upload("the Datalab API may have accepted the job that uses it")
                raise

    def _attach_state_store(self, context: Context) -> None:
        self._state_store = context.get("task_state_store") if self.durable else None

    def _restore_upload(self) -> None:
        """Take over the file an earlier try uploaded for the job it stored."""
        if self._state_store is None:
            return
        stored = self._state_store.get(_UPLOAD_KEY)
        if not stored:
            return
        self._uploaded_file_id = stored["file_id"]
        # The upload is stored before the job's ID, so an earlier try that stopped between the two
        # leaves the upload of a job this try doesn't know, which may still be running.
        if stored["external_id"] != self._state_store.get(self.external_id_key):
            self._keep_upload("an earlier try may have submitted a Datalab job that uses it")

    def _store_upload(self, external_id: str) -> None:
        """Store the submitted job's upload, so a retry that reconnects to the job can delete it."""
        if self._state_store is None or self._uploaded_file_id is None:
            return
        try:
            self._state_store.set(
                _UPLOAD_KEY, {"external_id": external_id, "file_id": self._uploaded_file_id}
            )
        except Exception as e:
            # Failing here would skip storing the job's ID, and the next try would submit it again.
            self.log.warning(
                "Could not store file %s, which the task uploaded, in the task state store: %s. A retry "
                "won't delete it; delete it with the SDK's delete_file(%s) once the job has finished.",
                self._uploaded_file_id,
                e,
                self._uploaded_file_id,
            )

    def _forget_stored_upload(self) -> None:
        if self._state_store is None:
            return
        try:
            self._state_store.delete(_UPLOAD_KEY)
        except Exception as e:
            # A retry then tries to delete the file again, which only logs a warning.
            self.log.warning("Could not remove the deleted file's ID from the task state store: %s", e)

    def _delete_upload(self) -> None:
        file_id, self._uploaded_file_id = self._uploaded_file_id, None
        if file_id is None:
            return
        try:
            self._delete_file(file_id)
        finally:
            self._forget_stored_upload()

    def _delete_file(self, file_id: int) -> None:
        try:
            response = self.client.delete_file(file_id)
        # Cleanup never fails the task, even on a response the SDK cannot read.
        except Exception as e:
            reason: Any = e
        else:
            if response.get("success") is not False:
                self.log.info("Deleted file %s from Datalab storage", file_id)
                return
            reason = response.get("message") or "Datalab reported that the delete did not succeed"
        self.log.warning(
            "Could not delete file %s, which the task uploaded, from Datalab storage: %s. "
            "Datalab keeps it until it is deleted; delete it with the SDK's delete_file(%s).",
            file_id,
            reason,
            file_id,
        )

    def _keep_upload(self, reason: str) -> None:
        file_id, self._uploaded_file_id = self._uploaded_file_id, None
        if file_id is None:
            return
        self.log.warning(
            "Leaving file %s, which the task uploaded, in Datalab storage, because %s. Datalab keeps "
            "it until it is deleted; delete it with the SDK's delete_file(%s) once the job has finished.",
            file_id,
            reason,
            file_id,
        )

    @contextmanager
    def _delete_upload_once_final(self) -> Iterator[None]:
        """Delete the task's upload once the job has finished; keep it while the job may still run."""
        try:
            yield
        except BaseException as e:
            if self._job_finished or isinstance(e, _FINISHED_JOB_ERRORS):
                self._delete_upload()
            else:
                self._keep_upload("the Datalab job may still be running")
            raise
        else:
            self._delete_upload()

    @contextmanager
    def _local_input(self) -> Iterator[str | None]:
        """
        Yield the input as a local path, downloading it first when it lives in object storage.

        The download keeps the file name, because the Datalab API detects the file type from it.
        """
        if not self.file_path:
            yield None
            return
        source = self.file_path
        if not isinstance(source, ObjectStoragePath):
            text = os.fspath(source)
            if "://" not in text or text.startswith("file://"):
                yield text.removeprefix("file://")
                return
            source = ObjectStoragePath(text)
        if source.protocol in ("file", "local"):
            yield source.path
            return
        with tempfile.TemporaryDirectory(prefix="datalab-") as tmp:
            local = Path(tmp) / source.name
            with source.open("rb") as src, local.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            yield str(local)

    @staticmethod
    def _write_output(local: Path, output_path: str | ObjectStoragePath) -> str:
        destination = (
            output_path if isinstance(output_path, ObjectStoragePath) else ObjectStoragePath(output_path)
        )
        # A bare path such as /tmp/out.json has an empty protocol.
        if destination.protocol in ("", "file", "local"):
            # Object stores have no directories to create, and creating one in s3fs can create a bucket.
            destination.parent.mkdir(parents=True, exist_ok=True)
        with local.open("rb") as src, destination.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        return str(destination)

    @contextmanager
    def _fail_fast_on_write_errors(
        self, errors: type[Exception] | tuple[type[Exception], ...]
    ) -> Iterator[None]:
        """Fail without retrying when writing the job's result fails and a retry would submit it again."""
        try:
            yield
        except errors as e:
            # A retry that reconnects takes the finished job's result again.
            if self.durable:
                raise
            raise AirflowFailException(f"Writing the Datalab result failed: {type(e).__name__}: {e}") from e

    def _write_finished_result(self, local: Path, output_path: str | ObjectStoragePath) -> str:
        # Object stores raise their own errors, not only OSError.
        with self._fail_fast_on_write_errors(Exception):
            return self._write_output(local, output_path)

    _output: dict[str, Any] | None

    def require_output(self) -> dict[str, Any]:
        """
        Return the output a poll or a result lookup built.

        ``ResumableJobMixin`` returns the poll's return value on a reconnect and ``get_job_result``'s
        otherwise, so both store the output here and ``execute`` returns it from one place.
        """
        if self._output is None:
            raise RuntimeError("The Datalab job finished without an output; this is a bug in the operator.")
        return self._output

    @contextmanager
    def _fail_fast_on_final_errors(self) -> Iterator[None]:
        """Fail without retrying on permanent errors or when retrying could duplicate a job."""
        try:
            yield
        except AirflowTaskTimeout as e:
            if not self._timeout_would_resubmit:
                raise
            raise AirflowFailException(
                "The task exceeded execution_timeout and retrying could submit the Datalab job again."
            ) from e
        except DatalabPollingTimeoutError as e:
            raise self._build_wait_timeout_error(str(e)) from e
        except DatalabError as e:
            # Once the job is submitted, only a retry that reconnects to it may handle the error.
            if not e.retryable or (self._job_submitted and not self.durable):
                raise AirflowFailException(f"{type(e).__name__}: {e}") from e
            raise

    def _build_wait_timeout_error(self, message: str) -> Exception:
        """Let the task's retries handle a wait timeout only when a retry reconnects to the job."""
        if self.durable:
            return DatalabWaitTimeoutError(message)
        return AirflowFailException(message)

    def execute(self, context: Context) -> dict[str, Any]:
        self._check_one_input()
        self._attach_state_store(context)
        self._restore_upload()
        with self._fail_fast_on_final_errors():
            if self.deferrable:
                self.submit_and_defer(context)
            else:
                # Cleanup must see the SDK's own error before it becomes AirflowFailException.
                with self._delete_upload_once_final():
                    self.execute_resumable(context)
            return self.require_output()

    def submit_and_defer(self, context: Context) -> None:
        """Reconnect to the job a previous try stored, or submit one, then defer until it finishes."""
        try:
            decision = self.get_resume_decision(context)
        except _FINISHED_JOB_ERRORS:
            # The stored job has ended, so nothing uses its upload.
            self._delete_upload()
            raise
        action = decision.action
        # This operator's check URL or execution ID, typed by the mixin as any JSON value.
        external_id: Any = decision.external_id
        if action == "already_succeeded":
            with self._delete_upload_once_final():
                self._output = self.complete(external_id)
            return
        if action != "reconnect":
            external_id = self.submit_job(context)
            try:
                self.persist_job_id(context, external_id)
            except BaseException:
                self._keep_upload("the Datalab job may still be running")
                raise
        self._timeout_would_resubmit = self._state_store is None
        self.defer(
            trigger=self.build_trigger(external_id, end_time=time.time() + self.wait_timeout),
            method_name="execute_complete",
            # The worker that resumes the task is a new operator instance.
            kwargs={"uploaded_file_id": self._uploaded_file_id} if self._uploaded_file_id else None,
            # The trigger enforces wait_timeout; this only stops a wait the triggerer cannot finish.
            timeout=timedelta(seconds=self.wait_timeout) + _DEFERRAL_TIMEOUT_MARGIN,
        )

    def execute_complete(
        self, context: Context, event: dict[str, Any], uploaded_file_id: int | None = None
    ) -> dict[str, Any]:
        """Fetch the finished job's result on the worker, after the trigger fires."""
        self._uploaded_file_id = uploaded_file_id
        self._attach_state_store(context)
        self._job_submitted = True
        self._timeout_would_resubmit = self._state_store is None
        with self._fail_fast_on_final_errors():
            try:
                return self._complete_from_event(event)
            finally:
                if event["status"] in _FINAL_EVENT_STATUSES:
                    self._delete_upload()
                else:
                    self._keep_upload("the Datalab job may still be running")

    def resume_execution(self, next_method: str, next_kwargs: dict[str, Any] | None, context: Context) -> Any:
        if next_method != "__fail__":
            return super().resume_execution(next_method, next_kwargs, context)
        # Airflow's deferral timeout, a backstop for a trigger that could not fire its own timeout.
        error = (next_kwargs or {}).get("error")
        if error in _DEFERRAL_TIMEOUT_ERRORS:
            raise self._build_wait_timeout_error(
                f"The Datalab job was still running when Airflow's deferral timeout fired: {error}"
            )
        # The trigger itself failed. The base class logs its traceback and raises TaskDeferralError.
        try:
            return super().resume_execution(next_method, next_kwargs, context)
        except (AirflowException, AirflowTaskTimeout) as e:
            if self.durable:
                raise
            raise AirflowFailException(f"The trigger waiting for the Datalab job failed: {e}") from e

    def _complete_from_event(self, event: dict[str, Any]) -> dict[str, Any]:
        status, message = event["status"], event["message"]
        if status == "failed":
            raise DatalabRequestFailedError(message)
        if status == "timeout":
            raise self._build_wait_timeout_error(message)
        if status == _NOT_FOUND:
            raise DatalabResultNotFoundError(f"{message}. Clear the task to submit the document again.")
        if status != "done":
            raise AirflowFailException(message)
        self._output = self.complete(event["external_id"])
        return self.require_output()

    def build_trigger(self, external_id: str, end_time: float) -> BaseTrigger:
        raise NotImplementedError

    def complete(self, external_id: str) -> dict[str, Any]:
        """Return the output of a job that has finished, failing the task if the job did not succeed."""
        raise NotImplementedError

    def get_job_result(self, external_id: Any, context: Context) -> dict[str, Any]:
        if self._output is None:
            self._output = self.complete(external_id)
        return self._output


class _DatalabDocumentOperator(_DatalabJobOperator):
    """
    Submit one Datalab document request, wait for it, and push a small summary to XCom.

    A retried task reconnects to the request it already submitted instead of submitting the
    document again (Airflow 3.3+; on older versions every try submits a new request).
    """

    endpoint: ClassVar[str]
    options_class: ClassVar[type]

    template_fields: Sequence[str] = ("file_url", "file_path", "options", "output_path", "datalab_conn_id")
    external_id_key = "datalab_check_url"

    def __init__(
        self,
        *,
        file_url: str | None = None,
        file_path: str | os.PathLike | ObjectStoragePath | None = None,
        options: Any = None,
        output_path: str | ObjectStoragePath | None = None,
        max_xcom_content_bytes: int = DEFAULT_MAX_XCOM_CONTENT_BYTES,
        datalab_conn_id: str = DatalabHook.default_conn_name,
        poll_interval: int = DEFAULT_POLL_INTERVAL,
        wait_timeout: int = DEFAULT_WAIT_TIMEOUT,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._check_wait(poll_interval, wait_timeout)
        self.datalab_conn_id = datalab_conn_id
        self.file_url = file_url
        self.file_path = file_path
        self.output_path = output_path
        self.poll_interval = poll_interval
        self.wait_timeout = wait_timeout
        self.deferrable = deferrable
        if max_xcom_content_bytes < 0:
            raise ValueError(f"max_xcom_content_bytes must be 0 or more; got {max_xcom_content_bytes!r}")
        self.options = options
        self.max_xcom_content_bytes = max_xcom_content_bytes
        self._output: dict[str, Any] | None = None

    def _check_one_input(self) -> None:
        if not any(f.name == "checkpoint_id" for f in dataclasses.fields(self.options_class)):
            super()._check_one_input()
            return
        # The API takes a checkpoint instead of a file, never alongside one.
        inputs = (self.file_url, self.file_path, self.resolved_options().checkpoint_id)
        if sum(bool(i) for i in inputs) != 1:
            raise ValueError("Pass exactly one of file_url, file_path and options.checkpoint_id.")

    def resolved_options(self) -> Any:
        if self.options is None:
            return self.options_class()
        if isinstance(self.options, self.options_class):
            return self.options
        if not isinstance(self.options, Mapping):
            raise TypeError(
                f"options must be a {self.options_class.__name__} or a dict; got {type(self.options).__name__}"
            )
        try:
            return self.options_class(**self.options)
        except TypeError as e:
            raise ValueError(f"Invalid {self.options_class.__name__}: {e}") from e

    def get_processing_location(self) -> str | None:
        return getattr(self.resolved_options(), "processing_location", None)

    def submit(self, client: DatalabClient, file_path: str | None, file_url: str | None) -> SubmittedRequest:
        submit = getattr(client, f"submit_{self.endpoint}")
        options = self.resolved_options()
        self._timeout_would_resubmit = True
        return submit(file_path=file_path, file_url=file_url, options=options)

    # ResumableJobMixin

    def submit_job(self, context: Context) -> str:
        # A try submits again only when the stored job has ended, so nothing uses its upload.
        self._delete_upload()
        with self._prepare_submission_input() as (file_path, file_url):
            submitted = self.submit(self.client, file_path, file_url)
        self._job_submitted = True
        self._store_upload(submitted.check_url)
        self.log.info(
            "Submitted Datalab %s request %s (check URL %s)",
            self.endpoint,
            submitted.request_id,
            submitted.check_url,
        )
        return submitted.check_url

    def get_job_status(self, external_id: Any, context: Context) -> str:
        try:
            status = self.client.check_status(external_id)
        except DatalabNotFoundError:
            return _NOT_FOUND
        if not status.done:
            return status.status
        return "failed" if status.success is False else "succeeded"

    def is_job_active(self, status: str) -> bool:
        return status not in ("succeeded", "failed", _NOT_FOUND)

    def is_job_succeeded(self, status: str) -> bool:
        return status == "succeeded"

    def poll_until_complete(self, external_id: Any, context: Context) -> None:
        self._timeout_would_resubmit = self._state_store is None
        self._output = self.fetch_output(external_id)

    def build_trigger(self, external_id: str, end_time: float) -> BaseTrigger:
        return DatalabRequestTrigger(
            check_url=external_id,
            datalab_conn_id=self.datalab_conn_id,
            poll_interval=self.poll_interval,
            end_time=end_time,
        )

    def complete(self, external_id: str) -> dict[str, Any]:
        return self.fetch_output(external_id)

    # Result handling

    def fetch_output(self, check_url: str) -> dict[str, Any]:
        """Wait for the request, download its result once, and build the XCom output."""
        wait = {"max_polls": self.max_polls, "poll_interval": self.poll_interval}
        if not self.output_path:
            result = self.client.get_result(check_url, **wait)
            self._job_finished = True
            self.raise_for_failure(result, check_url)
            data = self.summarize(result)
            return self.build_output(data, check_url, content=self.extract_content(data))
        # The SDK raises network errors as DatalabError, so an OSError is the worker's disk.
        with self._fail_fast_on_write_errors(OSError), tempfile.TemporaryDirectory(prefix="datalab-") as tmp:
            local = Path(tmp) / "result.json"
            result = self.client.get_result(check_url, stream_response_to=local, **wait)
            self._job_finished = True
            self.raise_for_failure(result, check_url)
            written = self._write_finished_result(local, self.output_path)
        return self.build_output(self.summarize(result), check_url, content=None, output_path=written)

    def raise_for_failure(self, result: ConversionResult | FileResult, check_url: str) -> None:
        if result.success is not False:
            return
        raise DatalabRequestFailedError(
            f"Datalab {self.endpoint} request {check_url} failed: {result.error or 'unknown error'}"
        )

    @staticmethod
    def summarize(result: ConversionResult | FileResult) -> dict[str, Any]:
        """
        Return the result as a JSON-safe dict without its base64 data.

        Besides the result's own images, this drops the images inside the blocks of ``json`` and
        ``chunks``, and turns NaN scores into ``None``, which a JSON XCom column would reject.
        """
        return result.to_dict(exclude_base64=True)

    def extract_content(self, data: dict[str, Any]) -> Any:
        """Return the part of the summarized result that is the document's content."""
        raise NotImplementedError

    def output_format(self) -> str | None:
        return getattr(self.resolved_options(), "output_format", None)

    def build_output(
        self,
        data: dict[str, Any],
        check_url: str,
        *,
        content: Any,
        output_path: str | None = None,
    ) -> dict[str, Any]:
        content_omitted = False
        if content is not None:
            size = len(json.dumps(content).encode())
            if size > self.max_xcom_content_bytes:
                self.log.info(
                    "Result content is %d bytes, over max_xcom_content_bytes (%d); not pushing it to "
                    "XCom. Set output_path to keep the full result.",
                    size,
                    self.max_xcom_content_bytes,
                )
                content, content_omitted = None, True
        return {
            "request_id": data.get("request_id"),
            "check_url": check_url,
            "status": data.get("status"),
            "success": data.get("success"),
            "output_format": self.output_format(),
            "page_count": data.get("page_count"),
            "parse_quality_score": data.get("parse_quality_score"),
            "cost_breakdown": data.get("cost_breakdown"),
            "checkpoint_id": data.get("checkpoint_id"),
            "content": content,
            "content_omitted": content_omitted,
            "output_path": output_path,
        }


class DatalabConvertOperator(_DatalabDocumentOperator):
    """
    Convert a document to markdown, HTML, JSON or chunks with Datalab.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatalabConvertOperator`

    Returns a JSON-safe dict for XCom: ``request_id``, ``check_url``, ``status``, ``success``,
    ``output_format``, ``page_count``, ``parse_quality_score``, ``cost_breakdown``,
    ``checkpoint_id``, ``content``, ``content_omitted`` and ``output_path``. ``content`` holds the
    converted document in the requested format, or a dict of formats when several are requested,
    unless it is larger than ``max_xcom_content_bytes``; images, including those inside
    the blocks of ``json`` and ``chunks``, are never pushed to XCom.

    :param file_url: URL of the document: ``http(s)://`` or a ``datalab://file-...`` reference.
        Exactly one of ``file_url`` and ``file_path`` is required.
    :param file_path: The document as a local path, an object storage URI such as
        ``s3://bucket/report.pdf``, or an :class:`~airflow.sdk.ObjectStoragePath`. A file in object
        storage is downloaded to the worker first. When ``options`` sets ``processing_location``
        or the connection turns on ``direct_upload``, the file is uploaded to Datalab storage
        before the request and deleted once the request has finished; see
        :ref:`howto/operator:datalab-data-residency`.
    :param options: A :class:`datalab_sdk.ConvertOptions`, or a dict of its fields.
    :param output_path: Where to write the full result JSON, for example
        ``s3://bucket/results/report.json``. The result is streamed to the worker's disk, not held
        in memory, and ``content`` is then left out of XCom.
    :param max_xcom_content_bytes: Largest ``content``, as JSON, to push to XCom. Larger content is
        left out and ``content_omitted`` is ``True``. ``0`` never pushes content.
    :param datalab_conn_id: :ref:`Datalab connection id <howto/connection:datalab>`.
    :param poll_interval: Seconds between checks while the request runs.
    :param wait_timeout: How long to wait between status checks, in seconds, in total. The time the
        checks take comes on top, and a request that the last check finds finished is used. On a
        worker it is rounded up to a multiple of ``poll_interval``. Set ``execution_timeout`` for a
        hard limit. When deferred, it runs from when the task defers, and the time the checks take
        counts against it.
    :param deferrable: Wait in the triggerer instead of on a worker. The worker fetches the result
        once the request finishes. Defaults to the ``[operators] default_deferrable`` option.
    """

    endpoint = "convert"
    options_class = ConvertOptions

    def extract_content(self, data: dict[str, Any]) -> Any:
        formats = [f.strip() for f in (self.output_format() or "markdown").split(",") if f.strip()]
        by_format = {f: data.get(f) for f in formats}
        return by_format[formats[0]] if len(formats) == 1 else by_format


class DatalabExtractOperator(_DatalabDocumentOperator):
    """
    Extract structured data from a document with a JSON schema, using Datalab.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatalabExtractOperator`

    Takes the same arguments as :class:`DatalabConvertOperator`, with ``options`` a
    :class:`datalab_sdk.ExtractOptions` (or a dict of its fields) that sets ``page_schema`` or
    ``schema_id``. To reuse the parse of an earlier convert that set ``save_checkpoint``, set
    ``checkpoint_id`` in the options from the convert task's output instead of passing
    ``file_url`` or ``file_path``. ``content`` holds the extracted data.
    """

    endpoint = "extract"
    options_class = ExtractOptions

    def extract_content(self, data: dict[str, Any]) -> Any:
        extracted = data.get("extraction_schema_json")
        if isinstance(extracted, str):
            try:
                return json.loads(extracted)
            except ValueError:
                return extracted
        return extracted


class DatalabSegmentOperator(_DatalabDocumentOperator):
    """
    Split a document into named segments with Datalab.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatalabSegmentOperator`

    Takes the same arguments as :class:`DatalabConvertOperator`, with ``options`` a
    :class:`datalab_sdk.SegmentOptions` (or a dict of its fields) that sets
    ``segmentation_schema``. Like extract, it takes ``checkpoint_id`` in the options instead of a
    file. ``content`` holds the segmentation results.
    """

    endpoint = "segment"
    options_class = SegmentOptions

    def extract_content(self, data: dict[str, Any]) -> Any:
        return data.get("segmentation_results")


class DatalabRunPipelineOperator(_DatalabJobOperator):
    """
    Run a saved Datalab pipeline on a document and wait for it to finish.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatalabRunPipelineOperator`

    A retried task reconnects to the execution it already started instead of running the pipeline
    again (Airflow 3.3+). The task fails when the execution ends ``failed`` or
    ``completed_with_errors``; ``needs_review`` counts as finished, because its output is ready.

    Returns a JSON-safe dict for XCom: ``execution_id``, ``pipeline_id``, ``pipeline_version``,
    ``status``, ``steps`` (each step's ``step_index``, ``step_type``, ``status``,
    ``checkpoint_id`` and ``error_message``) and ``output_path``.

    :param pipeline_id: The pipeline to run (``pl_...``).
    :param file_url: URL of the document. Exactly one of ``file_url`` and ``file_path`` is required.
    :param file_path: The document as a local path, an object storage URI or an
        :class:`~airflow.sdk.ObjectStoragePath`.
    :param version: Pipeline version to run. ``None`` runs the active version, ``0`` the draft.
    :param page_range: Pages to process, for example ``"0,2-4"``.
    :param output_format: Output format of the pipeline's result.
    :param checkpoint_id: Checkpoint from an earlier run's convert step, to skip parsing again.
    :param processing_location: Residency region to run the pipeline in, for example ``"eu"``.
        ``None`` uses the team's region. A ``file_path`` input is then uploaded to Datalab storage
        in that region before the pipeline starts.
    :param output_path: Where to write the result of the pipeline's last step as JSON.
    :param datalab_conn_id: :ref:`Datalab connection id <howto/connection:datalab>`.
    :param poll_interval: Seconds between checks while the execution runs.
    :param wait_timeout: How long to wait between status checks, in seconds, in total. The time the
        checks take comes on top, and an execution that the last check finds finished is used. When
        deferred, it runs from when the task defers, and the time the checks take counts against it.
    :param deferrable: Wait in the triggerer instead of on a worker. Defaults to the
        ``[operators] default_deferrable`` option.
    """

    template_fields: Sequence[str] = (
        "pipeline_id",
        "file_url",
        "file_path",
        "page_range",
        "checkpoint_id",
        "processing_location",
        "output_path",
        "datalab_conn_id",
    )
    external_id_key = "datalab_pipeline_execution_id"

    def __init__(
        self,
        *,
        pipeline_id: str,
        file_url: str | None = None,
        file_path: str | os.PathLike | ObjectStoragePath | None = None,
        version: int | None = None,
        page_range: str | None = None,
        output_format: str | None = None,
        checkpoint_id: str | None = None,
        processing_location: str | None = None,
        output_path: str | ObjectStoragePath | None = None,
        datalab_conn_id: str = DatalabHook.default_conn_name,
        poll_interval: int = DEFAULT_POLL_INTERVAL,
        wait_timeout: int = DEFAULT_WAIT_TIMEOUT,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._check_wait(poll_interval, wait_timeout)
        self.datalab_conn_id = datalab_conn_id
        self.file_url = file_url
        self.file_path = file_path
        self.output_path = output_path
        self.poll_interval = poll_interval
        self.wait_timeout = wait_timeout
        self.deferrable = deferrable
        self.pipeline_id = pipeline_id
        self.version = version
        self.page_range = page_range
        self.output_format = output_format
        self.checkpoint_id = checkpoint_id
        self.processing_location = processing_location
        self._output: dict[str, Any] | None = None

    def get_processing_location(self) -> str | None:
        # A templated value can render to "".
        return self.processing_location or None

    # ResumableJobMixin

    def submit_job(self, context: Context) -> str:
        # A try submits again only when the stored job has ended, so nothing uses its upload.
        self._delete_upload()
        with self._prepare_submission_input() as (file_path, file_url):
            client = self.client
            location = self.get_processing_location()
            self._timeout_would_resubmit = True
            execution = client.run_pipeline(
                self.pipeline_id,
                file_path=file_path,
                file_url=file_url,
                page_range=self.page_range,
                output_format=self.output_format,
                version=self.version,
                checkpoint_id=self.checkpoint_id,
                processing_location=location,
                max_polls=1,
            )
        self._job_submitted = True
        self._store_upload(execution.execution_id)
        self.log.info("Started Datalab pipeline %s execution %s", self.pipeline_id, execution.execution_id)
        return execution.execution_id

    def get_job_status(self, external_id: Any, context: Context) -> str:
        try:
            return self.client.get_pipeline_execution(external_id).status
        except DatalabNotFoundError:
            return _NOT_FOUND

    def is_job_active(self, status: str) -> bool:
        return status not in TERMINAL_PIPELINE_STATUSES and status != _NOT_FOUND

    def is_job_succeeded(self, status: str) -> bool:
        return status in _SUCCEEDED_PIPELINE_STATUSES

    def poll_until_complete(self, external_id: Any, context: Context) -> None:
        self._timeout_would_resubmit = self._state_store is None
        # The SDK neither retries a failed check nor waits before its first one, so the operator polls:
        # like the trigger, it checks again after a transient error, and its sleeps add up to
        # wait_timeout, as the SDK's do for documents.
        slept = 0.0
        while True:
            try:
                execution = self.client.get_pipeline_execution(external_id)
            except DatalabError as e:
                if not e.retryable or slept >= self.wait_timeout:
                    raise
                self.log.warning("Checking %s failed, trying again: %s", external_id, e)
            else:
                if execution.status in TERMINAL_PIPELINE_STATUSES or slept >= self.wait_timeout:
                    break
            delay = min(self.poll_interval, self.wait_timeout - slept)
            time.sleep(delay)
            slept += delay
        self._output = self.finish(execution)

    def build_trigger(self, external_id: str, end_time: float) -> BaseTrigger:
        return DatalabPipelineTrigger(
            execution_id=external_id,
            datalab_conn_id=self.datalab_conn_id,
            poll_interval=self.poll_interval,
            end_time=end_time,
        )

    def complete(self, external_id: str) -> dict[str, Any]:
        return self.finish(self.client.get_pipeline_execution(external_id))

    # Result handling

    def finish(self, execution: PipelineExecution) -> dict[str, Any]:
        """Fail on an unfinished or failed execution; otherwise write the result and build the output."""
        if execution.status not in TERMINAL_PIPELINE_STATUSES:
            raise self._build_wait_timeout_error(
                f"Datalab pipeline execution {execution.execution_id} is still {execution.status} "
                f"after wait_timeout ({self.wait_timeout} s)."
            )
        self._job_finished = True
        if execution.status not in _SUCCEEDED_PIPELINE_STATUSES:
            errors = "; ".join(
                f"step {s.step_index} ({s.step_type}): {s.error_message}"
                for s in execution.steps
                if s.error_message
            )
            raise DatalabRequestFailedError(
                f"Datalab pipeline execution {execution.execution_id} ended {execution.status}"
                + (f": {errors}" if errors else "")
            )
        written = self.write_last_step_result(execution, self.output_path) if self.output_path else None
        return {
            "execution_id": execution.execution_id,
            "pipeline_id": execution.pipeline_id,
            "pipeline_version": execution.pipeline_version,
            "status": execution.status,
            "steps": [
                {
                    "step_index": s.step_index,
                    "step_type": s.step_type,
                    "status": s.status,
                    "checkpoint_id": s.checkpoint_id,
                    "error_message": s.error_message,
                }
                for s in execution.steps
            ],
            "output_path": written,
        }

    def write_last_step_result(
        self, execution: PipelineExecution, output_path: str | ObjectStoragePath
    ) -> str:
        if not execution.steps:
            raise DatalabRequestFailedError(
                f"Datalab pipeline execution {execution.execution_id} has no steps to write."
            )
        last = max(execution.steps, key=lambda s: s.step_index)
        result = self.client.get_step_result(execution.execution_id, last.step_index)
        with self._fail_fast_on_write_errors(OSError), tempfile.TemporaryDirectory(prefix="datalab-") as tmp:
            local = Path(tmp) / "result.json"
            local.write_text(json.dumps(result))
            return self._write_finished_result(local, output_path)
