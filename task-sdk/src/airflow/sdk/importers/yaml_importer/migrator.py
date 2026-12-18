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
Schema version resolution and forward migration to the head shape.

A document with an older ``$schema`` is migrated to the head shape with
Cadwyn's :func:`~cadwyn_core.migrate_request`. The document is validated
against its own version's ``DagDocument``, each newer ``VersionChange``'s
forward request converters
(``@convert_request_to_next_version_for(DagDocument)``) run oldest to newest,
and the result is validated against the head ``DagDocument``.

Version changes may declare older schemas, and convert requests only on
``DagDocument``; a bundle carrying any other cadwyn instruction is rejected at
construction rather than migrating a document with half its changes applied.
(See documentation on
:meth:`DagDocumentMigrator._reject_unsupported_instructions` for rationale.)
"""

from __future__ import annotations

import functools
import re
from typing import TYPE_CHECKING, Any

import attrs
from pydantic import ValidationError

from airflow.sdk.importers.yaml_importer.models import DagDocument
from airflow.sdk.importers.yaml_importer.versions import get_bundle

if TYPE_CHECKING:
    from cadwyn_core import VersionBundle

_SCHEMA_URL = "https://airflow.apache.org/schemas/dag/{date}.json"
_SCHEMA_URL_RE = re.compile(r"https://airflow\.apache\.org/schemas/dag/(\d{4}-\d{2}-\d{2})\.json")

DAG_SCHEMA_PREFIX = _SCHEMA_URL.partition("{date}")[0]


def schema_from_version(date: str) -> str:
    """Build the canonical ``$schema`` URL for a published version *date*."""
    return _SCHEMA_URL.format(date=date)


def version_from_schema(schema: str) -> str | None:
    """Read the version (``YYYY-MM-DD``) out of a canonical ``$schema`` URL, or ``None``."""
    match = _SCHEMA_URL_RE.fullmatch(schema)
    return match.group(1) if match else None


@attrs.define
class DagDocumentMigrator:
    """YAML Dag document migrator; pins each document to its ``$schema`` version."""

    _bundle: VersionBundle

    def __attrs_post_init__(self) -> None:
        self._reject_unsupported_instructions()

    def _reject_unsupported_instructions(self) -> None:
        """
        Fail if the bundle carries unsupported migrations.

        Version changes may declare older schemas, but only forward request
        converters keyed on :class:`DagDocument` may run. Cadwyn does not run
        converters keyed on nested models, and things like templates and XCom
        can present in nested locations inside task arguments. Technically we
        could just ban model-level migration only for them, but that's
        considered unnecessarily complicated since you can already do all
        per-model-level changes on :class:`DagDocument`. We can relax this
        restriction in the future if the ergonomics prove to be suboptimal.
        """
        unsupported = (
            "alter_endpoint_instructions",
            "alter_enum_instructions",
            "alter_request_by_path_instructions",
            "alter_response_by_path_instructions",
            "alter_response_by_schema_instructions",
        )
        for version in self._bundle.versions:
            for change in version.changes:
                name = change.__name__
                other_models = set(change.alter_request_by_schema_instructions) - {DagDocument}
                if other_models:
                    raise RuntimeError(
                        f"{name}: request converters for {sorted(m.__name__ for m in other_models)} "
                        f"are not applied; only whole-document {DagDocument.__name__} converters "
                        f"are supported"
                    )
                if used := [b for b in unsupported if getattr(change, b, None)]:
                    raise RuntimeError(
                        f"{name}: unsupported cadwyn instructions {used}; only "
                        f"{DagDocument.__name__} request converters are applied"
                    )

    def resolve_version(self, version: str | None) -> str:
        """Validate *version* is a published version in the bundle."""
        if version is None or version not in self._bundle.version_values:
            raise ValueError(f"$schema version {version!r} is not valid")
        return version

    def resolve_and_migrate(self, body: dict[str, Any]) -> DagDocument:
        """
        Resolve *body*'s ``$schema`` version and migrate it to the head shape.

        The version token is read from the ``$schema`` URL. Every valid
        (published) version stays in the bundle and is migrated forward. An
        unknown version is rejected.

        :raises ValueError: if the ``$schema`` version is not valid.
        :raises ValidationError: if *body* is invalid for its version, or the
            migrated document is invalid for head.
        :return: The document validated against the head ``DagDocument``.
            *body* is not mutated.
        """
        if (schema_version := version_from_schema(raw_schema := body["$schema"])) is None:
            raise ValueError(
                f"$schema {raw_schema!r} is not a canonical schema URL "
                f"(expected {_SCHEMA_URL.format(date='YYYY-MM-DD')!r})"
            )
        if (source_version := self.resolve_version(schema_version)) == self._bundle.versions[0].value:
            return DagDocument.model_validate(body)

        # Imported here so importing this module does not import cadwyn_core.
        from cadwyn_core import migrate_request
        from cadwyn_core.exceptions import CadwynHeadRequestValidationError

        try:
            return migrate_request(self._bundle, DagDocument, body=body, version=source_version).body
        except CadwynHeadRequestValidationError as exc:
            # Older versions can skip some of HEAD's checks; report what HEAD rejects as any other error.
            raise ValidationError.from_exception_data(DagDocument.__name__, exc.errors) from exc


@functools.cache
def get_migrator() -> DagDocumentMigrator:
    """Get the process-wide migrator bound to the format's version bundle."""
    return DagDocumentMigrator(get_bundle())
