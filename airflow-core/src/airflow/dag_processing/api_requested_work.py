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
"""Claim and acknowledgment lifecycle for Dag processor work from the Execution API."""

from __future__ import annotations

import time
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import attrs
import httpx2

from airflow.dag_processing.api_client import get_status_code, is_transient_api_error
from airflow.dag_processing.collection import is_source_discovery_failed
from airflow.dag_processing.requested_work import RequestedWorkSource, get_callback_target
from airflow.dag_processing.timeouts import API_SEND_BUDGET_SECONDS, get_job_heartbeat_timeout
from airflow.utils.file import find_enclosing_file
from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence
    from uuid import UUID

    from airflow.api_fastapi.execution_api.datamodels.dag_parsing import ProcessorWorkItem
    from airflow.callbacks.callback_requests import CallbackRequest
    from airflow.dag_processing.api_client import DagProcessorAPIClient
    from airflow.dag_processing.bundles.base import BaseDagBundle
    from airflow.dag_processing.manager import DagFileInfo

_MAX_CALLBACK_RETRY_DELAY = 60.0


@attrs.define
class DeferredCallback:
    """A claimed callback that could not be prepared or run, retried until it expires."""

    expires_at: float
    attempts: int = 0
    next_attempt_time: float = 0.0


@attrs.define
class PriorityParseClaim:
    """A priority request served only after an inventory captured following the claim."""

    work: ProcessorWorkItem
    inventory_sequence: int
    attempt_id: UUID | None = None


@attrs.define
class ExecutionAPIWorkSource(RequestedWorkSource, LoggingMixin):
    """Retain claimed work until its terminal outcome can be acknowledged by the API."""

    client: DagProcessorAPIClient
    _callback_claims: dict[int, ProcessorWorkItem] = attrs.field(factory=dict, init=False)
    _deferred_api_callbacks: list[CallbackRequest] = attrs.field(factory=list, init=False)
    _deferred_callback_retries: dict[int, DeferredCallback] = attrs.field(factory=dict, init=False)
    _interrupted_callback_retries: dict[str, DeferredCallback] = attrs.field(factory=dict, init=False)
    """Retries carried across a callback's attempts, by work ID, so they share the expiry of its first failure."""
    _callback_attempts: dict[UUID, dict[int, ProcessorWorkItem]] = attrs.field(factory=dict, init=False)
    """Unsettled claims of each callback process, by their position in its batch."""
    _priority_claims: dict[tuple[str, UUID], PriorityParseClaim] = attrs.field(factory=dict, init=False)
    _requested_bundle_refreshes: set[str] = attrs.field(factory=set, init=False)
    _pending_work_acks: list[tuple[Literal["callbacks", "priority"], ProcessorWorkItem]] = attrs.field(
        factory=list, init=False
    )
    _draining: bool = attrs.field(default=False, init=False)
    _drain_ack_deadline: float | None = attrs.field(default=None, init=False)
    """When a draining run stops waiting for acknowledgments, cleared whenever one is delivered."""

    def claim_priority_files(
        self,
        bundles: Collection[BaseDagBundle],
        *,
        capacity: int,
        unavailable_bundles: Collection[str],
        active_attempts: Collection[UUID],
        inventory_sequence: int,
    ) -> list[DagFileInfo]:
        """Claim priority files within the capacity left by active and retained work."""
        # Manager imports stay local: the manager imports this module.
        from airflow.dag_processing.manager import DagFileInfo

        bundles_by_name = {bundle.name: bundle for bundle in bundles}
        unavailable = set(unavailable_bundles)
        available = (
            capacity
            - sum(
                claim.attempt_id in active_attempts or claim.work.bundle_name not in unavailable
                for claim in self._priority_claims.values()
            )
            - sum(kind == "priority" for kind, _ in self._pending_work_acks)
        )
        if capacity and available <= 0:
            return []
        # Retain failed-bundle claims for recovery without letting them consume healthy bundles' capacity.
        # Excluding those bundles from new claims also bounds the suspended backlog.
        eligible_bundles = [name for name in bundles_by_name if name not in unavailable]
        try:
            if capacity:
                work = self.client.claim_work("priority", eligible_bundles, available)
            else:
                work = self._replay_pending_claim("priority")
        except httpx2.HTTPError as error:
            self.log.warning(
                "Unable to claim priority parses; retrying on a later loop",
                error_type=type(error).__name__,
                status_code=get_status_code(error),
            )
            return []
        files = []
        for item in work:
            self._priority_claims[item.id, item.claim_id] = PriorityParseClaim(
                work=item, inventory_sequence=inventory_sequence
            )
            if item.relative_fileloc is None:
                self._requested_bundle_refreshes.add(item.bundle_name)
                continue
            bundle = bundles_by_name[item.bundle_name]
            try:
                path = find_enclosing_file(bundle.path / item.relative_fileloc)
            except OSError as error:
                # The next inventory acknowledges the claim if the bundle listing cannot see the file either.
                self.log.warning(
                    "Unable to resolve priority parse %s in bundle %s: %s",
                    item.relative_fileloc,
                    bundle.name,
                    error,
                )
                path = None
            files.append(
                DagFileInfo(
                    rel_path=path.relative_to(bundle.path) if path else Path(item.relative_fileloc),
                    bundle_name=bundle.name,
                    bundle_path=bundle.path,
                )
            )
        return files

    def take_bundle_refreshes(self) -> set[str]:
        requested, self._requested_bundle_refreshes = self._requested_bundle_refreshes, set()
        return requested

    def fetch_callbacks(self, bundles: Collection[BaseDagBundle], *, limit: int) -> list[CallbackRequest]:
        """Claim callbacks for ready bundles and include requests awaiting bundle preparation."""
        # Callbacks waiting for a retry take no capacity from other bundles. Their bundle stops claiming
        # only once it holds a full batch, so one unavailable version does not block the rest.
        offered = dict.fromkeys(bundle.name for bundle in bundles if bundle.is_initialized)
        deferred: Counter[str] = Counter()
        queued = 0
        for key, item in self._callback_claims.items():
            if item.bundle_name not in offered:
                continue
            if key in self._deferred_callback_retries:
                deferred[item.bundle_name] += 1
            else:
                queued += 1
        available = (
            limit
            - queued
            - sum(len(work) for work in self._callback_attempts.values())
            - sum(kind == "callbacks" for kind, _ in self._pending_work_acks)
        )
        if limit and available <= 0:
            return list(self._deferred_api_callbacks)
        eligible_bundles = [name for name in offered if deferred[name] < limit]
        try:
            if limit:
                work = self.client.claim_work("callbacks", eligible_bundles, available)
            else:
                work = self._replay_pending_claim("callbacks")
        except httpx2.HTTPError as error:
            self.log.warning(
                "Unable to claim callbacks; retrying on a later loop",
                error_type=type(error).__name__,
                status_code=get_status_code(error),
            )
            return list(self._deferred_api_callbacks)
        for item in work:
            self._retain_callback_claim(item)
        return list(self._deferred_api_callbacks)

    def drain_started(self) -> None:
        self._draining = True

    def _replay_pending_claim(self, kind: Literal["callbacks", "priority"]) -> list[ProcessorWorkItem]:
        """Resolve the last claim, failing a draining Job once its acknowledgments stop making progress."""
        if self._draining and self._pending_work_acks:
            if self._drain_ack_deadline is None:
                self._drain_ack_deadline = time.monotonic() + get_job_heartbeat_timeout()
            elif time.monotonic() >= self._drain_ack_deadline:
                # Each flush gets a fresh budget, so the run would otherwise wait for as long as delivery fails.
                raise RuntimeError(
                    f"Unable to acknowledge {len(self._pending_work_acks)} requested work item(s) while "
                    "draining the Dag processor; the API server offers them again once this Job ends"
                )
        return self.client.replay_pending_claim(kind)

    def _retain_callback_claim(self, item: ProcessorWorkItem) -> CallbackRequest | None:
        if item.callback is None:
            # Another Airflow version may have written it, so acknowledging it away could lose a valid callback.
            # Left unacknowledged, the claim holds it until this Job ends, when it is offered again.
            self.log.error(
                "Withholding a callback this processor cannot decode until its Job ends",
                work_id=item.id,
                claim_id=str(item.claim_id),
                bundle_name=item.bundle_name,
            )
            return None
        # Each claim needs its own identity, even when a client reuses an equal callback object.
        request = item.callback.model_copy(deep=True)
        self._callback_claims[id(request)] = item
        self._deferred_api_callbacks.append(request)
        return request

    def callbacks_started(self, attempt_id: UUID, callbacks: Sequence[CallbackRequest]) -> None:
        """Associate a callback process with the claims it will execute, by their position in its batch."""
        claims = {
            position: self._callback_claims.pop(id(request))
            for position, request in enumerate(callbacks)
            if id(request) in self._callback_claims
        }
        if claims:
            self._callback_attempts[attempt_id] = claims

    def parse_started(self, file: DagFileInfo, attempt_id: UUID) -> None:
        """Associate an ordinary parse with the priority requests it will satisfy."""
        for claim in self._get_priority_claims(file):
            claim.attempt_id = attempt_id

    def attempt_finished(self, attempt_id: UUID) -> None:
        """Queue acknowledgments only for priority claims assigned to this terminal attempt."""
        for key, claim in list(self._priority_claims.items()):
            if claim.attempt_id == attempt_id:
                self._pending_work_acks.append(("priority", claim.work))
                del self._priority_claims[key]

    def callbacks_settled(self, attempt_id: UUID, positions: Collection[int]) -> None:
        """Queue acknowledgments for the attempt's callbacks that started or had nothing to run."""
        claims = self._callback_attempts.get(attempt_id, {})
        for position in sorted(positions):
            if item := claims.pop(position, None):
                self._interrupted_callback_retries.pop(item.id, None)
                self._pending_work_acks.append(("callbacks", item))
        if not claims:
            self._callback_attempts.pop(attempt_id, None)

    def callbacks_interrupted(self, attempt_id: UUID) -> bool:
        """Retry an attempt's unsettled callbacks with backoff until the expiry set by their first failure."""
        retained = False
        for item in self._callback_attempts.pop(attempt_id, {}).values():
            request = self._retain_callback_claim(item)
            if request is None:
                continue
            if retry := self._interrupted_callback_retries.get(item.id):
                self._deferred_callback_retries[id(request)] = retry
            self.callback_deferred(request)
            if retry := self._deferred_callback_retries.get(id(request)):
                self._interrupted_callback_retries[item.id] = retry
                retained = True
        return retained

    def flush(self, *, deadline: float | None = None) -> None:
        """Try each queued claim once within the deadline, rotating transient failures to the back."""
        if deadline is None:
            deadline = time.monotonic() + API_SEND_BUDGET_SECONDS
        with self.client.propagate_registration_retirement():
            for _ in range(len(self._pending_work_acks)):
                if time.monotonic() >= deadline:
                    break
                kind, item = self._pending_work_acks[0]
                try:
                    self.client.acknowledge_work(kind, item)
                except httpx2.HTTPError as error:
                    status_code = get_status_code(error)
                    if is_transient_api_error(error):
                        self.log.warning(
                            "Unable to acknowledge requested work; retaining the claim",
                            error_type=type(error).__name__,
                            status_code=status_code,
                        )
                        self._pending_work_acks.append(self._pending_work_acks.pop(0))
                        continue
                    if status_code != 409:
                        # Retrying cannot succeed; the server releases the claim when this Job ends.
                        self.log.warning(
                            "The API refused to acknowledge %s work %s (HTTP %s)",
                            kind,
                            item.id,
                            status_code,
                        )
                self._pending_work_acks.pop(0)
                self._drain_ack_deadline = None

    def has_outstanding_work(self) -> bool:
        return bool(
            self._pending_work_acks
            or self._callback_claims
            or self._callback_attempts
            or self._priority_claims
            or any(self.client.pending_claim_kinds)
        )

    def _get_priority_claims(self, file: DagFileInfo) -> list[PriorityParseClaim]:
        if file.bundle_version is not None:
            return []
        return [
            claim
            for claim in self._priority_claims.values()
            if claim.work.bundle_name == file.bundle_name
            and claim.work.relative_fileloc is not None
            and (
                claim.work.relative_fileloc == str(file.rel_path)
                or claim.work.relative_fileloc.startswith(str(file.rel_path) + "/")
            )
        ]

    def is_priority_ready(self, file: DagFileInfo, inventory_sequence: int) -> bool:
        return all(
            inventory_sequence >= claim.inventory_sequence for claim in self._get_priority_claims(file)
        )

    def has_priority_request(self, file: DagFileInfo) -> bool:
        return bool(self._get_priority_claims(file))

    def has_callback_claim(self, request: CallbackRequest) -> bool:
        return id(request) in self._callback_claims

    def has_callback_attempt(self, attempt_id: UUID) -> bool:
        return attempt_id in self._callback_attempts

    def is_callback_preparation_ready(self, request: CallbackRequest) -> bool:
        retry = self._deferred_callback_retries.get(id(request))
        return retry is None or time.monotonic() >= retry.next_attempt_time

    def callback_queued(self, request: CallbackRequest) -> None:
        """Stop retrying preparation while retaining the queued callback's claim."""
        if item := self._callback_claims.get(id(request)):
            if retry := self._deferred_callback_retries.get(id(request)):
                # An interruption after preparation succeeds retries toward the same expiry.
                self._interrupted_callback_retries[item.id] = retry
            self._remove_deferred_callback(request)

    def callback_discarded(self, request: CallbackRequest) -> None:
        """Acknowledge a claimed callback that cannot execute."""
        self._settle_callback(request, acknowledge=True)

    def callback_released(self, request: CallbackRequest) -> None:
        self._settle_callback(request, acknowledge=False)

    def _settle_callback(self, request: CallbackRequest, *, acknowledge: bool) -> None:
        if item := self._callback_claims.pop(id(request), None):
            self._interrupted_callback_retries.pop(item.id, None)
            if acknowledge:
                self._pending_work_acks.append(("callbacks", item))
            self._remove_deferred_callback(request)

    def _remove_deferred_callback(self, request: CallbackRequest) -> None:
        # Equal callback payloads can belong to different claims.
        self._deferred_api_callbacks = [
            deferred for deferred in self._deferred_api_callbacks if deferred is not request
        ]
        self._deferred_callback_retries.pop(id(request), None)

    def callback_deferred(self, request: CallbackRequest) -> None:
        """Retry a claimed callback with backoff, then withhold it until this Job ends if retries time out."""
        if not self.has_callback_claim(request):
            return
        now = time.monotonic()
        timeout = get_job_heartbeat_timeout()
        retry = self._deferred_callback_retries.setdefault(id(request), DeferredCallback(now + timeout))
        if now >= retry.expires_at:
            # Left unacknowledged, the claim is offered to another processor once this Job ends.
            self.log.warning(
                "Withholding callback until this Job ends after local retries timed out",
                callback_type=type(request).__name__,
                filepath=request.filepath,
                bundle_name=request.bundle_name,
                bundle_version=request.bundle_version,
                target=get_callback_target(request),
                timeout=timeout,
                timeout_setting="[dag_processor] job_heartbeat_timeout",
            )
            self._settle_callback(request, acknowledge=False)
            return
        retry.attempts += 1
        retry.next_attempt_time = min(
            now + min(2 ** (retry.attempts - 1), _MAX_CALLBACK_RETRY_DELAY), retry.expires_at
        )

    def inventory_published(
        self,
        bundle_name: str,
        *,
        sequence: int,
        files: Collection[str],
        failed_sources: Collection[str],
        parse_files: Collection[DagFileInfo] = (),
    ) -> list[DagFileInfo]:
        """Acknowledge bundle requests and missing files after an authoritative inventory newer than their claims."""
        failed = set(failed_sources)
        for key, claim in list(self._priority_claims.items()):
            item = claim.work
            if (
                item.bundle_name == bundle_name
                and sequence >= claim.inventory_sequence
                and (
                    item.relative_fileloc is None
                    or (
                        item.relative_fileloc not in files
                        and not is_source_discovery_failed(item.relative_fileloc, failed)
                    )
                )
            ):
                self._pending_work_acks.append(("priority", item))
                del self._priority_claims[key]

        unassigned = {
            claim.work.relative_fileloc
            for claim in self._priority_claims.values()
            if claim.work.bundle_name == bundle_name
            and claim.work.relative_fileloc is not None
            and claim.attempt_id is None
            and sequence >= claim.inventory_sequence
        }
        if not unassigned:
            return []
        # A claim can precede the download of its archive. Resolve it from the refreshed inventory.
        # Match enclosing paths even when discovery could not read the archive's members.
        containers = {parent for location in unassigned for parent in Path(location).parents}
        return [file for file in parse_files if file.rel_path in containers]

    def bundle_unusable(
        self, bundle_name: str, *, active_attempts: Collection[UUID], acknowledge: bool = True
    ) -> None:
        """Release unusable-bundle requests except those still assigned to active attempts."""
        for key, claim in list(self._priority_claims.items()):
            if claim.work.bundle_name == bundle_name and claim.attempt_id not in active_attempts:
                if acknowledge:
                    self._pending_work_acks.append(("priority", claim.work))
                del self._priority_claims[key]
