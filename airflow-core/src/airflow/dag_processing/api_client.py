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
"""Execution API client owned by a standalone Dag processor's manager loop."""

from __future__ import annotations

import math
from collections.abc import Collection, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from time import monotonic
from typing import Any, Literal
from urllib.parse import quote
from uuid import UUID

import httpx2
import structlog
from pydantic import TypeAdapter, ValidationError
from uuid6 import uuid7

from airflow.api_fastapi.execution_api.datamodels.bundle import (
    BundleManifestPutBody,
    BundleManifestPutResponse,
    BundleRefPutBody,
    BundleRefResponse,
)
from airflow.api_fastapi.execution_api.datamodels.dag_parsing import (
    MAX_PROCESSOR_WORK_CLAIM_BUNDLES,
    MAX_PROCESSOR_WORK_CLAIM_LIMIT,
    DagBundleInventoryBody,
    DagBundleInventoryResponse,
    DagBundleStateResponse,
    DagParseResultBody,
    DagParseResultResponse,
    ProcessorWorkAckBody,
    ProcessorWorkClaimBody,
    ProcessorWorkItem,
)
from airflow.api_fastapi.execution_api.datamodels.job import (
    DagParseTokenBody,
    DagParseTokenResponse,
    JobCompleteBody,
    JobHeartbeatResponse,
    JobRegisterBody,
    JobRegisterResponse,
    JobState,
    TerminalJobState,
)
from airflow.api_fastapi.execution_api.versions import bundle
from airflow.dag_processing import DagProcessorRegistrationRetired as DagProcessorRegistrationRetired
from airflow.dag_processing.timeouts import get_job_heartbeat_timeout
from airflow.sdk.api.client import BearerAuth, BundleOperations, Client, ServerResponseError
from airflow.sdk.exceptions import ErrorType  # noqa: SDK001
from airflow.sdk.execution_time.comms import (
    BundleManifestPutResult,
    BundleRefResult,
    ErrorResponse,
    GetBundleManifest,
    GetBundleRef,
    GetConnection,
    GetVariable,
    MaskSecret,
    PutBundleManifest,
    PutBundleRef,
)
from airflow.sdk.execution_time.request_handlers import (
    handle_get_bundle_manifest,
    handle_get_connection,
    handle_get_variable,
)

log = structlog.get_logger(__name__)


@dataclass
class DagParseContext:
    """Credential cache owned by one parsing subprocess's supervisor."""

    request: DagParseTokenBody
    token: str | None = field(default=None, repr=False)
    expires_at: float = 0.0
    renew_at: float = 0.0


# Core owns the control contracts, so it speaks the version its datamodels match, as the Task SDK does
# for its own; runtime requests keep the SDK's negotiated version.
_JOB_API_HEADERS = {"Airflow-API-Version": bundle.version_values[0]}
_RAW_WORK_ITEMS = TypeAdapter(list[dict[str, Any]])
_MAX_CLAIM_DECODE_FAILURES = 3


@dataclass
class _PendingWorkClaim:
    body: ProcessorWorkClaimBody
    outcome_unknown: bool = False
    decode_failures: int = 0
    drain_attempts: int = 0
    drain_deadline: float | None = None


def _decode_work_item(
    kind: Literal["callbacks", "priority"], item: dict[str, Any], *, claim_id: UUID
) -> ProcessorWorkItem:
    try:
        work = ProcessorWorkItem.model_validate(item)
    except ValidationError:
        if kind != "callbacks" or item.get("callback") is None:
            raise
        # With a valid envelope, the rest of the batch is still delivered while this callback stays claimed.
        work = ProcessorWorkItem.model_validate({**item, "callback": None})
    if work.claim_id != claim_id:
        raise ValueError("Work item belongs to a different claim")
    if kind == "callbacks":
        # Callback acknowledgments take UUIDs. Priority requests have string keys.
        UUID(work.id)
    return work


class DagProcessorJobAlreadyRunning(RuntimeError):
    """The session's previous Job has not completed or stopped heartbeating yet."""


def get_error_reason(error: httpx2.HTTPStatusError) -> str | None:
    try:
        payload = error.response.json()
    except (ValueError, httpx2.ResponseNotRead):
        return None
    detail = payload.get("detail") if isinstance(payload, dict) else None
    return detail.get("reason") if isinstance(detail, dict) else None


def get_status_code(error: httpx2.HTTPError) -> int | None:
    return error.response.status_code if isinstance(error, httpx2.HTTPStatusError) else None


def is_transient_api_error(error: BaseException) -> bool:
    """Whether resending a failed Execution API request may succeed: no response, or 408, 429 or 5xx."""
    if isinstance(error, httpx2.HTTPStatusError):
        status_code = error.response.status_code
        return status_code in (408, 429) or status_code >= 500
    return isinstance(error, httpx2.RequestError)


def _is_retryable_at_once(error: BaseException) -> bool:
    """Whether the Task SDK would retry the failure, unless it timed out, which a resend at once would repeat."""
    if isinstance(error, httpx2.HTTPStatusError):
        return error.response.status_code >= 500
    return isinstance(error, httpx2.RequestError) and not isinstance(error, httpx2.TimeoutException)


class DagProcessorBundleOperations(BundleOperations):
    """
    Read and publish the manifests and release references of the bundles a Dag processor serves.

    The routes sit under the processor's registered Job, which the API server checks on every request.
    """

    __slots__ = ("_processor",)

    def __init__(self, client: DagProcessorAPIClient):
        super().__init__(client)
        self._processor = client

    def _get_path(self, bundle_name: str, *tail: str) -> str:
        return f"jobs/{self._processor._require_job_id()}/{super()._get_path(bundle_name, *tail)}"

    def put_manifest(
        self, bundle_name: str, version: str, manifest: dict[str, Any]
    ) -> BundleManifestPutResponse | ErrorResponse:
        """Publish the manifest of a bundle version, or get back the one already published for it."""
        body = BundleManifestPutBody(manifest=manifest)
        try:
            response = self.client.put(
                self._get_path(bundle_name, "manifests", version),
                content=body.model_dump_json(),
                headers=_JOB_API_HEADERS,
            )
        except ServerResponseError as e:
            if error := self._get_error_response(e, {"bundle_name": bundle_name, "version": version}):
                return error
            raise
        return BundleManifestPutResponse.model_validate_json(response.read())

    def get_ref(self, bundle_name: str) -> BundleRefResponse | ErrorResponse:
        """Get a bundle's release reference and its revision."""
        try:
            response = self.client.get(self._get_path(bundle_name, "ref"), headers=_JOB_API_HEADERS)
        except ServerResponseError as e:
            if error := self._get_error_response(
                e, {"bundle_name": bundle_name}, not_found=ErrorType.BUNDLE_REF_NOT_FOUND
            ):
                return error
            raise
        return BundleRefResponse.model_validate_json(response.read())

    def put_ref(
        self, bundle_name: str, payload: dict[str, Any], expected_revision: int | None
    ) -> BundleRefResponse | ErrorResponse:
        """Replace a bundle's release reference if it is still at ``expected_revision``."""
        body = BundleRefPutBody(payload=payload, expected_revision=expected_revision)
        try:
            response = self.client.put(
                self._get_path(bundle_name, "ref"), content=body.model_dump_json(), headers=_JOB_API_HEADERS
            )
        except ServerResponseError as e:
            if error := self._get_error_response(
                e,
                {"bundle_name": bundle_name},
                not_found=ErrorType.BUNDLE_MANIFEST_NOT_FOUND,
                conflict=ErrorType.BUNDLE_REF_CONFLICT,
            ):
                return error
            raise
        return BundleRefResponse.model_validate_json(response.read())


class DagProcessorAPIClient(Client):
    """
    Register one processor process and use its Job token for subsequent API requests.

    Create one client per process start. Token rotation and registration retries retain that process's
    registration ID. Heartbeats return the server's Job state so the manager can stop its importers on
    ``RESTARTING``. Closing this client closes the HTTP connection pool; call ``complete_job`` explicitly
    to record the outcome before closing it.

    Wrap subprocess requests in ``use_parse`` and manager secret lookups in ``use_bundle``. Early renewal is
    best effort; ``restart_required`` tells the manager to drain and restart after registration retirement,
    or once a request finds the Job completed or replaced, which raises ``DagProcessorRegistrationRetired``.
    The existing token remains usable until expiry, subject to the API's ownership checks.

    After completion is attempted, only retries of that same completion are allowed. An expired token
    can be renewed if the Job is still open. Retirement raises ``DagProcessorRegistrationRetired``;
    it does not confirm which outcome was saved or whether another process replaced the Job.
    """

    def __init__(
        self,
        *,
        base_url: str,
        token_file: str | Path,
        hostname: str,
        unixname: str | None = None,
        bundle_names: list[str] | None = None,
        token_reload_interval: float = 30.0,
        **kwargs: Any,
    ):
        if not math.isfinite(token_reload_interval) or token_reload_interval < 0:
            raise ValueError("token_reload_interval must be finite and nonnegative")
        self._registration = JobRegisterBody(
            registration_id=uuid7(),
            hostname=hostname,
            unixname=unixname,
            bundle_names=bundle_names,
        )
        self._token_file = Path(token_file)
        self._token_reload_interval = token_reload_interval
        self._session_token: str | None = None
        self._reload_at = 0.0
        self._registered_with: str | None = None
        self._renew_at = 0.0
        self._expires_at = 0.0
        self._retry_renewal_at = 0.0
        self._restart_required = False
        self._bundle_context: ContextVar[str | None] = ContextVar("dag_processor_bundle", default=None)
        self._parse_context: ContextVar[DagParseContext | None] = ContextVar("dag_parse", default=None)
        self._retry_without_waiting: ContextVar[bool] = ContextVar("dag_processor_retry", default=False)
        self._job_id: int | None = None
        self._completion_state: TerminalJobState | None = None
        self._completed = False
        self._pending_claims: dict[str, _PendingWorkClaim] = {}
        self._claim_sequences: dict[str, int] = {}
        self._claim_group_starts: dict[str, int] = {}
        super().__init__(base_url=base_url, token="", **kwargs)

    @property
    def registration_id(self) -> UUID:
        return self._registration.registration_id

    @property
    def job_id(self) -> int | None:
        return self._job_id

    @property
    def bundles(self) -> DagProcessorBundleOperations:  # type: ignore[override]
        """Operations on the manifests of the bundles this processor serves."""
        return DagProcessorBundleOperations(self)

    @property
    def restart_required(self) -> bool:
        return self._restart_required

    @contextmanager
    def use_bundle(self, bundle_name: str) -> Iterator[DagProcessorAPIClient]:
        """Select the bundle for one subprocess request, restoring the previous context afterwards."""
        if not bundle_name:
            raise ValueError("A Dag processor request needs a nonempty bundle name")
        context = self._bundle_context.set(bundle_name)
        try:
            with self.propagate_registration_retirement():
                yield self
        finally:
            self._bundle_context.reset(context)

    @contextmanager
    def propagate_registration_retirement(self) -> Iterator[None]:
        """Surface an unhandled failure as retirement while allowing work with a still-valid Job token."""
        try:
            yield
        except DagProcessorRegistrationRetired:
            raise
        except Exception as error:
            # A bundle provider can wrap the original registration error.
            if self.restart_required:
                raise DagProcessorRegistrationRetired(
                    "The Dag processor registration has ended; restart required"
                ) from error
            raise

    @contextmanager
    def use_parse(self, context: DagParseContext) -> Iterator[DagProcessorAPIClient]:
        """Answer a subprocess with its own credential; restore the manager context afterwards."""
        selected = self._parse_context.set(context)
        try:
            yield self
        finally:
            self._parse_context.reset(selected)

    @contextmanager
    def use_immediate_retries(self) -> Iterator[DagProcessorAPIClient]:
        """
        Replace the Task SDK's waiting retries for manager requests with one immediate retry.

        A timed-out request is not retried, so a hanging API holds the caller for one timeout.
        """
        selected = self._retry_without_waiting.set(True)
        try:
            yield self
        finally:
            self._retry_without_waiting.reset(selected)

    def _get_parse_token(self, context: DagParseContext, *, retry: bool, timeout: httpx2.Timeout) -> str:
        if context.token is not None and monotonic() < context.expires_at:
            if monotonic() < context.renew_at:
                return context.token
            try:
                self._exchange_parse_token(context, retry=False, timeout=self._get_bounded_timeout())
            except (httpx2.HTTPError, ValueError) as error:
                if isinstance(error, httpx2.HTTPStatusError) and not is_transient_api_error(error):
                    raise
                context.renew_at = monotonic() + 30
                log.warning(
                    "Unable to renew Dag parsing token",
                    job_id=self._job_id,
                    attempt_id=str(context.request.attempt_id),
                    error_type=type(error).__name__,
                )
            if monotonic() < context.expires_at:
                return context.token
        return self._exchange_parse_token(context, retry=retry, timeout=timeout)

    def _exchange_parse_token(
        self, context: DagParseContext, *, retry: bool, timeout: httpx2.Timeout | None = None
    ) -> str:
        self._ensure_job_token(retry=retry, timeout=timeout)
        started_at = monotonic()
        response = super().request(
            "POST",
            f"jobs/{self._require_job_id()}/parse-token",
            json=context.request.model_dump(mode="json"),
            retry=retry,
            headers=_JOB_API_HEADERS,
            timeout=timeout or self.timeout,
        )
        parsed = DagParseTokenResponse.model_validate_json(response.content)
        lifetime = parsed.expires_in
        context.token = parsed.token
        context.expires_at = started_at + lifetime
        context.renew_at = started_at + lifetime * 0.8
        return parsed.token

    def _update_auth(self, response: httpx2.Response) -> None:
        # Task-token refresh headers cannot replace a provisioned or Job-bound credential.
        pass

    def _read_session_token(self, *, force: bool = False) -> str:
        now = monotonic()
        if self._session_token is None or force or now >= self._reload_at:
            token = self._token_file.read_text().strip()
            if not token:
                raise ValueError(f"Dag processor token file is empty: {self._token_file}")
            self._session_token = token
            self._reload_at = now + self._token_reload_interval
        return self._session_token

    def _check_can_run(self) -> None:
        if self._completion_state is not None:
            raise RuntimeError("The Dag processor Job is completing; only completion retries are allowed")

    def _require_job_id(self) -> int:
        if self._job_id is None:
            raise RuntimeError("Register the Dag processor Job before making API requests")
        return self._job_id

    def register_job(self, *, retry: bool = True) -> int:
        """
        Register this process, recover its registration, or renew its Job token.

        While the session's previous Job is still alive, raise ``DagProcessorJobAlreadyRunning``.
        Retrying with this client retains the registration ID.
        """
        self._check_can_run()
        try:
            return self._register_job(retry=retry)
        except httpx2.HTTPStatusError as error:
            if error.response.status_code == 409 and get_error_reason(error) == "job_running":
                raise DagProcessorJobAlreadyRunning(
                    "The previous Dag processor Job is still alive"
                ) from error
            raise

    def _register_job(self, *, retry: bool, timeout: httpx2.Timeout | None = None) -> int:
        if self.restart_required:
            raise DagProcessorRegistrationRetired(
                "The Dag processor registration has ended; restart required"
            )
        session_token = self._read_session_token(force=True)
        started_at = monotonic()
        body = self._registration.model_dump(mode="json")
        retried_auth = False
        while True:
            try:
                response = super().request(
                    "POST",
                    "jobs",
                    json=body,
                    auth=BearerAuth(session_token),
                    retry=retry,
                    headers=_JOB_API_HEADERS,
                    timeout=timeout or self.timeout,
                )
                break
            except httpx2.HTTPStatusError as error:
                if error.response.status_code == 409 and get_error_reason(error) == "registration_retired":
                    self._restart_required = True
                    raise DagProcessorRegistrationRetired(
                        "The Dag processor registration has ended; restart required"
                    ) from error
                if error.response.status_code not in (401, 403) or retried_auth:
                    raise
                rotated = self._read_session_token(force=True)
                if rotated == session_token:
                    raise
                session_token = rotated
                retried_auth = True

        registered = JobRegisterResponse.model_validate_json(response.content)
        if self._job_id is not None and self._job_id != registered.job_id:
            raise RuntimeError("Registration returned a different Dag processor Job")
        lifetime = registered.expires_in

        self._job_id = registered.job_id
        self.auth = BearerAuth(registered.token)
        self._registered_with = session_token
        self._renew_at = started_at + lifetime * 0.8
        self._expires_at = started_at + lifetime
        self._retry_renewal_at = 0.0
        return registered.job_id

    def _get_bounded_timeout(self) -> httpx2.Timeout:
        return httpx2.Timeout(
            **{
                key: min(value if value is not None else 1.0, 1.0)
                for key, value in self.timeout.as_dict().items()
            }
        )

    def _get_response_timeout(self) -> httpx2.Timeout:
        """Fail fast while the API is unreachable, but let a slow read or write complete."""
        bounded = self._get_bounded_timeout()
        return httpx2.Timeout(
            connect=bounded.connect, read=self.timeout.read, write=self.timeout.write, pool=bounded.pool
        )

    def _ensure_job_token(self, *, retry: bool, timeout: httpx2.Timeout | None = None) -> None:
        self._require_job_id()
        timeout = timeout or (None if retry else self._get_bounded_timeout())
        if monotonic() >= self._expires_at:
            self._register_job(retry=retry, timeout=timeout)
            return
        if self.restart_required or monotonic() < self._retry_renewal_at:
            return
        try:
            if self._read_session_token() != self._registered_with or monotonic() >= self._renew_at:
                # Do not spend the runtime request's retry budget on an optional early renewal.
                self._register_job(retry=False, timeout=self._get_bounded_timeout())
        except (httpx2.HTTPError, OSError, ValueError, DagProcessorRegistrationRetired) as error:
            self._retry_renewal_at = monotonic() + 30
            log.warning(
                "Unable to renew Dag processor Job token",
                job_id=self._job_id,
                error_type=type(error).__name__,
                restart_required=self.restart_required,
            )
        if monotonic() >= self._expires_at:
            self._register_job(retry=retry, timeout=timeout)

    def request(self, *args, retry: bool = True, **kwargs) -> httpx2.Response:
        """Use a parsing credential for subprocess requests, and the Job credential for manager work."""
        self._check_can_run()
        retry_at_once = retry and self._retry_without_waiting.get()
        retry = retry and not retry_at_once
        try:
            headers = httpx2.Headers(kwargs.get("headers"))
            if context := self._parse_context.get():
                # Avoid retry sleeps on the manager loop; required credentials use the runtime request's timeout.
                retry = retry_at_once = False
                timeout = kwargs.get("timeout", httpx2.USE_CLIENT_DEFAULT)
                timeout = self.timeout if timeout is httpx2.USE_CLIENT_DEFAULT else httpx2.Timeout(timeout)
                kwargs["auth"] = BearerAuth(self._get_parse_token(context, retry=retry, timeout=timeout))
                headers["Airflow-Dag-Bundle"] = context.request.bundle_name
            else:
                self._ensure_job_token(retry=retry)
                if bundle_name := self._bundle_context.get():
                    headers["Airflow-Dag-Bundle"] = bundle_name
            if kwargs.get("content") is not None:
                headers.setdefault("Content-Type", "application/json")
            kwargs["headers"] = headers
            if not retry_at_once:
                return super().request(*args, retry=retry, **kwargs)
            try:
                return super().request(*args, retry=False, **kwargs)
            except httpx2.HTTPError as error:
                if not _is_retryable_at_once(error):
                    raise
                log.warning("Retrying a failed Execution API request", error_type=type(error).__name__)
            return super().request(*args, retry=False, **kwargs)
        except httpx2.HTTPStatusError as error:
            if error.response.status_code == 403 and get_error_reason(error) == "job_closed":
                self._restart_required = True
                raise DagProcessorRegistrationRetired(
                    "The Dag processor Job has completed or been replaced; restart required"
                ) from error
            raise

    def heartbeat(self) -> JobState:
        """Heartbeat once; the manager's next iteration retries transport failures."""
        job_id = self._require_job_id()
        response = self.request("POST", f"jobs/{job_id}/heartbeat", retry=False, headers=_JOB_API_HEADERS)
        return JobHeartbeatResponse.model_validate_json(response.content).state

    def publish_parse_result(self, body: DagParseResultBody) -> DagParseResultResponse:
        """Publish once; the manager retains the request and schedules acknowledgment recovery."""
        response = self.request(
            "POST",
            f"jobs/{self._require_job_id()}/parse-results",
            content=body.model_dump_json(),
            headers=_JOB_API_HEADERS,
            retry=False,
            timeout=self._get_response_timeout(),
        )
        return DagParseResultResponse.model_validate_json(response.content)

    def get_bundles(self, *, retry: bool = False) -> list[DagBundleStateResponse]:
        """Read the bundle catalog once, or with the Task SDK's retries where waiting is acceptable."""
        response = self.request(
            "GET",
            f"jobs/{self._require_job_id()}/bundles",
            headers=_JOB_API_HEADERS,
            retry=retry,
            timeout=self._get_response_timeout(),
        )
        return [DagBundleStateResponse.model_validate(item) for item in response.json()]

    @property
    def pending_claim_kinds(self) -> Collection[str]:
        """Work types whose last claim has no definitive response."""
        return self._pending_claims.keys()

    def claim_work(
        self, kind: Literal["callbacks", "priority"], bundle_names: list[str], limit: int
    ) -> list[ProcessorWorkItem]:
        if not bundle_names:
            return []
        # A lost response can leave the claim committed. Replay its original bundles and limit.
        pending = self._pending_claims.get(kind)
        if pending is None:
            group = self._rotate_claim_bundles(kind, bundle_names)
            body = ProcessorWorkClaimBody(
                claim_id=uuid7(),
                claim_sequence=self._claim_sequences.get(kind, 0) + 1,
                bundle_names=group,
                limit=min(limit, MAX_PROCESSOR_WORK_CLAIM_LIMIT),
            )
            pending = self._pending_claims[kind] = _PendingWorkClaim(body)
        try:
            return self._send_work_claim(kind, pending, replay_only=False)
        except httpx2.HTTPError as error:
            if is_transient_api_error(error):
                pending.outcome_unknown = True
            elif isinstance(error, httpx2.HTTPStatusError):
                if pending.outcome_unknown or error.response.status_code == 409:
                    raise RuntimeError(
                        f"Unable to resolve previously sent {kind} claim {pending.body.claim_id}"
                    ) from error
                self._close_claim(kind, pending.body)
            raise

    def replay_pending_claim(self, kind: Literal["callbacks", "priority"]) -> list[ProcessorWorkItem]:
        """Resolve the last claim during a finite drain, failing the Job if its outcome stays unknown."""
        pending = self._pending_claims.get(kind)
        if pending is None:
            return []
        pending.drain_attempts += 1
        if pending.drain_deadline is None:
            # Replays run about once per loop pass, so a count would give up during a short API restart.
            pending.drain_deadline = monotonic() + get_job_heartbeat_timeout()
        try:
            return self._send_work_claim(kind, pending, replay_only=True)
        except httpx2.HTTPError as error:
            if is_transient_api_error(error) and monotonic() < pending.drain_deadline:
                raise
            raise RuntimeError(
                f"Unable to resolve {kind} claim {pending.body.claim_id} while draining the Dag processor "
                f"after {pending.drain_attempts} replay attempt(s): {type(error).__name__}"
            ) from None

    def _send_work_claim(
        self, kind: Literal["callbacks", "priority"], pending: _PendingWorkClaim, *, replay_only: bool
    ) -> list[ProcessorWorkItem]:
        body = pending.body.model_copy(update={"replay_only": True}) if replay_only else pending.body
        response = self.request(
            "POST",
            f"jobs/{self._require_job_id()}/requested-work/{kind}/claim",
            content=body.model_dump_json(),
            headers=_JOB_API_HEADERS,
            retry=False,
            timeout=self._get_response_timeout(),
        )
        try:
            items = _RAW_WORK_ITEMS.validate_json(response.content)
            work = [_decode_work_item(kind, item, claim_id=body.claim_id) for item in items]
        except ValueError as error:
            pending.decode_failures += 1
            if pending.decode_failures >= _MAX_CLAIM_DECODE_FAILURES:
                log.error(
                    "Repeated requested-work claim responses cannot be decoded",
                    kind=kind,
                    claim_id=str(body.claim_id),
                    attempts=pending.decode_failures,
                    # Validation messages quote the response, which can carry user-supplied run conf.
                    error_type=type(error).__name__,
                )
                raise RuntimeError(
                    f"Unable to decode {kind} claim {body.claim_id}; ending the Dag processor Job"
                ) from None
            raise httpx2.DecodingError("Invalid requested-work response", request=response.request) from error
        self._close_claim(kind, body)
        return work

    def _rotate_claim_bundles(self, kind: str, bundle_names: list[str]) -> list[str]:
        """Return the bundles for a new claim, rotating through more bundles than one claim may name."""
        if len(bundle_names) <= MAX_PROCESSOR_WORK_CLAIM_BUNDLES:
            return bundle_names
        start = self._claim_group_starts.get(kind, 0) % len(bundle_names)
        group = (bundle_names[start:] + bundle_names[:start])[:MAX_PROCESSOR_WORK_CLAIM_BUNDLES]
        self._claim_group_starts[kind] = start + len(group)
        return group

    def _close_claim(self, kind: str, body: ProcessorWorkClaimBody) -> None:
        self._claim_sequences[kind] = body.claim_sequence
        del self._pending_claims[kind]

    def acknowledge_work(self, kind: Literal["callbacks", "priority"], work: ProcessorWorkItem) -> None:
        body = ProcessorWorkAckBody(claim_id=work.claim_id)
        self.request(
            "POST",
            f"jobs/{self._require_job_id()}/requested-work/{kind}/{work.id}/ack",
            content=body.model_dump_json(),
            headers=_JOB_API_HEADERS,
            retry=False,
            timeout=self._get_response_timeout(),
        )

    def publish_inventory(self, bundle_name: str, body: DagBundleInventoryBody) -> DagBundleInventoryResponse:
        response = self.request(
            "POST",
            f"jobs/{self._require_job_id()}/bundles/{quote(bundle_name, safe='')}/inventory",
            content=body.model_dump_json(),
            headers=_JOB_API_HEADERS,
            retry=False,
            timeout=self._get_response_timeout(),
        )
        return DagBundleInventoryResponse.model_validate_json(response.content)

    def complete_job(self, state: TerminalJobState) -> None:
        """Complete this Job, retaining its identity and outcome across lost acknowledgments."""
        body = JobCompleteBody(state=state)
        job_id = self._require_job_id()
        if self._completion_state is not None and self._completion_state != body.state:
            raise ValueError("A Dag processor completion retry must keep the original outcome")
        if self._completed:
            return
        self._completion_state = body.state
        # A still-valid token can replay completion even after the Job closes; renewal cannot.
        retried_expiry = False
        while True:
            if monotonic() >= self._expires_at:
                self._register_job(retry=True)
            try:
                super().request(
                    "POST",
                    f"jobs/{job_id}/complete",
                    json=body.model_dump(mode="json"),
                    headers=_JOB_API_HEADERS,
                )
            except httpx2.HTTPStatusError as error:
                if (
                    retried_expiry
                    or error.response.status_code not in (401, 403)
                    or monotonic() < self._expires_at
                ):
                    raise
                retried_expiry = True
            else:
                self._completed = True
                return


def _handle_put_bundle_manifest(client: DagProcessorAPIClient, msg: PutBundleManifest) -> Any:
    stored = client.bundles.put_manifest(msg.bundle_name, msg.version, msg.manifest)
    if isinstance(stored, BundleManifestPutResponse):
        return BundleManifestPutResult(manifest=stored.manifest, created=stored.created)
    return stored


def _handle_get_bundle_ref(client: DagProcessorAPIClient, msg: GetBundleRef) -> Any:
    ref = client.bundles.get_ref(msg.bundle_name)
    if isinstance(ref, BundleRefResponse):
        return BundleRefResult(payload=ref.payload, revision=ref.revision)
    return ref


def _handle_put_bundle_ref(client: DagProcessorAPIClient, msg: PutBundleRef) -> Any:
    ref = client.bundles.put_ref(msg.bundle_name, msg.payload, msg.expected_revision)
    if isinstance(ref, BundleRefResponse):
        return BundleRefResult(payload=ref.payload, revision=ref.revision)
    return ref


class DagProcessorSecretsComms:
    """
    Stand-in for ``SUPERVISOR_COMMS`` in the Dag processor manager process.

    Installed as ``task_runner.SUPERVISOR_COMMS``, it makes ``ensure_secrets_backend_loaded()`` choose
    ``ExecutionAPISecretsBackend``, whose connection and variable lookups it answers through the manager's
    client for the bundle selected with ``DagProcessorAPIClient.use_bundle``. It answers the manifest and
    release reference requests of a bundle's artifact store the same way.
    """

    def __init__(self, client: DagProcessorAPIClient) -> None:
        self._client = client

    def send(self, msg: Any, **kwargs: Any) -> Any:
        if isinstance(msg, GetConnection):
            return handle_get_connection(self._client, msg)[0]
        if isinstance(msg, GetVariable):
            return handle_get_variable(self._client, msg)[0]
        if isinstance(msg, GetBundleManifest):
            return handle_get_bundle_manifest(self._client, msg)[0]
        if isinstance(msg, PutBundleManifest):
            return _handle_put_bundle_manifest(self._client, msg)
        if isinstance(msg, GetBundleRef):
            return _handle_get_bundle_ref(self._client, msg)
        if isinstance(msg, PutBundleRef):
            return _handle_put_bundle_ref(self._client, msg)
        if isinstance(msg, MaskSecret):
            # mask_secret has already masked the value in this process.
            return None
        raise TypeError(f"{type(msg).__name__} is not answered in the Dag processor manager process")

    async def asend(self, msg: Any, **kwargs: Any) -> Any:
        # The manager runs no other coroutines, so a blocking lookup delays nothing else.
        return self.send(msg, **kwargs)
