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
In-process bidirectional migration for supervisor schema bodies.

:class:`SchemaVersionMigrator` migrates bodies with Cadwyn's
:func:`~cadwyn_core.migrate_response` and :func:`~cadwyn_core.migrate_request`,
so the supervisor can downgrade outgoing bodies and upgrade incoming bodies
without an HTTP round-trip.

A reply can be converted for the request it answers through a reply envelope:
a ``RootModel`` over the bodies that answer one request, which names that
request in a ``reply_to`` class variable. A Cadwyn schema converter keyed by
the envelope runs only for replies to that request. The migrator finds
envelopes from the converters in the bundle, and migrates replies to their
requests with its own loop, because ``migrate_response()`` does not run the
converters of a union's members.
"""

from __future__ import annotations

import functools
from types import UnionType
from typing import TYPE_CHECKING, Annotated, Any, get_args, get_origin

import attrs
from pydantic import BaseModel, RootModel, ValidationError

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from cadwyn_core import VersionBundle, VersionChange


@attrs.define
class _BodyInfo:
    """
    Stand-in for Cadwyn's ``ResponseInfo``.

    It has only ``body``, so a converter run through an envelope can't read ``status_code`` or ``headers``.
    """

    body: Any


def _iter_model_types(t: object) -> Iterable[type[BaseModel]]:
    """Generate BaseModel subclass included in type."""
    origin = get_origin(t)
    if origin is Annotated:
        yield from _iter_model_types(get_args(t)[0])
    elif origin is UnionType:
        for member in get_args(t):
            yield from _iter_model_types(member)
    elif isinstance(t, type) and issubclass(t, BaseModel):
        yield t


@functools.cache
def _get_envelope_members_by_type(envelope: type[RootModel]) -> dict[str, type[BaseModel]]:
    members = _iter_model_types(envelope.model_fields["root"].annotation)
    return {member.model_fields["type"].default: member for member in members}


def _resolve_envelope_member(envelope: type[RootModel], body: Any) -> type[BaseModel] | None:
    """Resolve a wire-body dict's ``type`` discriminator to a member of *envelope*'s union."""
    if not isinstance(body, dict) or not isinstance(name := body.get("type"), str):
        return None
    return _get_envelope_members_by_type(envelope).get(name)


def _iter_reply_envelopes(bundle: VersionBundle) -> Iterator[tuple[type[BaseModel], type[RootModel]]]:
    """Generate ``(request, envelope)`` for each reply envelope in *bundle*."""
    for version in bundle.versions:
        for change in version.changes:
            for key in change.alter_response_by_schema_instructions:
                if not isinstance(key, type) or not issubclass(key, RootModel):
                    continue
                if (request := getattr(key, "reply_to", None)) is None:
                    continue
                yield request, key


def _validate_schema_version(instance: SchemaVersionMigrator, _, value: str) -> str:
    return instance.resolve_version(value)


@attrs.define(kw_only=True)
class SchemaVersionMigrator:
    """
    Bidirectional in-process migrator for supervisor schema bodies.

    Each foreign runtime is pinned to a specific dated lang-SDK supervisor
    schema version; this class migrates bodies along Cadwyn's ``VersionChange``
    chain to bridge the two::

        head shape  --- downgrade(msg, lang_sdk) --->  lang-SDK wire
        head shape  <-- upgrade(msg, lang_sdk)   ---   lang-SDK wire

    *supervisor_version* is fixed at construction time.

    note::
        Use ``bundle.versions[0].value`` to get the latest dated entry. Cadwyn
        keeps versions in newest-to-oldest order.
    """

    _bundle: VersionBundle
    _supervisor_version: str = attrs.field(validator=_validate_schema_version)

    def resolve_version(self, v: str) -> str:
        """Validate *v* is present in the bundle."""
        if v not in self._bundle.version_values:
            raise ValueError(f"Version {v!r} not found in supervisor schema bundle")
        return v

    def get_change_version(self, change: type[VersionChange]) -> str:
        """Return the version that introduces *change*."""
        for version in self._bundle.versions:
            if change in version.changes:
                return version.value
        raise ValueError(f"{change.__name__} is not in the supervisor schema bundle")

    def handles(self, version: str, change: type[VersionChange]) -> bool:
        """Whether a runtime at supervisor schema *version* handles *change*."""
        return self.resolve_version(version) >= self.get_change_version(change)

    def downgrade(
        self,
        msg: BaseModel,
        target_version: str,
        *,
        request: type[BaseModel] | None = None,
        **dump_opts,
    ) -> BaseModel:
        """
        Downgrade *msg* from server to *target_version*.

        Used on the supervisor -> foreign-runtime path: *msg* is a head-shape
        Pydantic instance, and the returned dict matches the target.

        :param msg: A Pydantic instance shaped according to the head
            (latest) version of the bundle.
        :param target_version: Dated supervisor schema version string in
            ``YYYY-MM-DD`` format.
        :param request: The type of the request *msg* answers. If it has a reply
            envelope, *msg* is migrated as that envelope.
        :param dump_opts: Forwarded to ``model_dump`` when dumping *msg* for
            migration. The mode is already set to ``json`` so datetime/UUID/Path
            etc. serialize to primitives the versioned-model validators inside
            the chain accept.
        :returns: A Pydantic instance shaped to the target version. The type
            of this object is dynamically generated by Cadwyn.
        """
        if (target_version := self.resolve_version(target_version)) == self._supervisor_version:
            return msg

        if (envelope := self._reply_envelopes.get(request)) is not None:
            return self._downgrade_enveloped(msg, envelope, target_version, **dump_opts)

        # Imported here so importing this module does not import cadwyn_core.
        from cadwyn_core import migrate_response

        return migrate_response(
            self._bundle,
            type(msg),
            body=msg.model_dump(**dump_opts, mode="json"),
            version=target_version,
            from_version=self._supervisor_version,
        ).body

    @functools.cached_property
    def _reply_envelopes(self) -> dict[type[BaseModel] | None, type[RootModel]]:
        """Map each request to the envelope that a converter in the bundle is keyed by."""
        pairs = set(_iter_reply_envelopes(self._bundle))
        envelopes: dict[type[BaseModel] | None, type[RootModel]] = dict(pairs)
        if len(envelopes) < len(pairs):  # Ensure no conflicting values to a key.
            request = next(request for request, envelope in pairs if envelopes[request] is not envelope)
            names = sorted(envelope.__name__ for r, envelope in pairs if r is request)
            raise TypeError(f"{request.__name__} has more than one reply envelope: {', '.join(names)}")
        return envelopes

    def _downgrade_enveloped(
        self,
        msg: BaseModel,
        envelope: type[RootModel],
        target_version: str,
        **dump_opts,
    ) -> BaseModel:
        """
        Downgrade *msg* as a member of *envelope*.

        In each version change, the converters of the body's member run first,
        then the converters of the envelope, as Cadwyn runs a route's
        schema converters before its path converters. The member is resolved
        again from ``body["type"]`` for each change, so once a converter turns
        the body into another member, older versions migrate it as that member.

        Cadwyn's routes differ: they skip the members' converters in a change
        that has converters for the union, and pick the member once, from the
        head object.
        """
        # Imported here so importing this module does not import cadwyn_core.
        from cadwyn_core import generate_versioned_models

        info = _BodyInfo(msg.model_dump(**dump_opts, mode="json"))
        values = self._bundle.version_values
        start, end = values.index(self._supervisor_version), values.index(target_version)
        for version in self._bundle.versions[start:end]:
            for change in version.changes:
                if (member := _resolve_envelope_member(envelope, info.body)) is None:
                    raise ValueError(
                        f"A reply migrated as {envelope.__name__} for version {version.value} is not "
                        f"one of its members: {info.body!r}"
                    )
                instructions = change.alter_response_by_schema_instructions
                for instruction in (*instructions.get(member, ()), *instructions.get(envelope, ())):
                    instruction(info)  # type: ignore[arg-type]
        return generate_versioned_models(self._bundle)[target_version][envelope].model_validate(info.body)

    def upgrade(
        self,
        body: dict[str, Any],
        model: type[BaseModel],
        source_version: str,
    ) -> dict[str, Any]:
        """
        Upgrade *body* from *source_version* to the supervisor's shape.

        Used on the foreign-runtime -> supervisor path: *body* is the
        already-deserialized payload off the wire (still in the lang-SDK's
        schema), and the returned dict is shaped for ``model_validate``
        against the head Pydantic class.

        *model* must be supplied because a dict carries no Python type
        information; the caller resolves it from the discriminator
        (``body["type"]``) and the registered-models index.

        :param body: The wire payload as a dict.
        :param model: The server-side Pydantic class *body* should validate
            against after migration.
        :param source_version: Dated supervisor schema version *body* is
            in. This should be a string in ``YYYY-MM-DD`` format.
        :returns: An upgraded version of *body* in the current supervisor shape.
        """
        if (source_version := self.resolve_version(source_version)) == self._supervisor_version:
            return model.model_validate(body).model_dump()

        # Imported here so importing this module does not import cadwyn_core.
        from cadwyn_core import migrate_request
        from cadwyn_core.exceptions import CadwynHeadRequestValidationError

        try:
            migrated = migrate_request(
                self._bundle,
                model,
                body=body,
                version=source_version,
                to_version=self._supervisor_version,
            )
        except CadwynHeadRequestValidationError as exc:  # A version can drop a value without a converter.
            raise ValidationError.from_exception_data(model.__name__, exc.errors) from exc
        return migrated.body.model_dump()


@functools.cache
def get_schema_version_migrator() -> SchemaVersionMigrator:
    """
    Return the process-wide :class:`SchemaVersionMigrator` bound to the supervisor bundle.

    Cached so the bundle is bound once per process. The migrator holds
    no per-call state, so concurrent callers can share a single
    instance safely.
    """
    from airflow.sdk.execution_time.schema.versions import get_bundle

    bundle = get_bundle()
    return SchemaVersionMigrator(bundle=bundle, supervisor_version=bundle.versions[0].value)


__all__ = ["SchemaVersionMigrator", "get_schema_version_migrator"]
