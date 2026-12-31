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
"""Abstract base class for DAG importers."""

from __future__ import annotations

import contextlib
import functools
import logging
import os
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from airflow.sdk._shared.module_loading.file_discovery import find_path_from_directory
from airflow.sdk.configuration import conf
from airflow.sdk.definitions._internal.types import NOTSET, is_arg_set
from airflow.sdk.exceptions import AirflowConfigException
from airflow.sdk.execution_time.coordinator import get_coordinator_manager

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Iterator
    from typing import Protocol, Self

    from airflow.dag_processing.bundles.base import BaseDagBundle  # noqa: SDK002
    from airflow.sdk import DAG

    class _SiblingResource(Protocol):
        """A readable handle to a resource, e.g. a :class:`pathlib.Path` or :class:`zipfile.Path`."""

        def read_bytes(self) -> bytes: ...


log = logging.getLogger(__name__)

DefT = TypeVar("DefT", bound="DagDefinition")


class DagDefinition(ABC):
    """Abstract base class for a DAG source definition."""

    @property
    @abstractmethod
    def freshness_token(self) -> str:
        """Opaque, generalized token representing the current state of the source."""

    @abstractmethod
    def get_relative_loc(self, root: Path | None = None) -> str:
        """Get relative location of the definition to a root directory."""

    @abstractmethod
    def read_bytes(self) -> bytes:
        """Read and return the content of the resource as bytes."""

    def read_text(self, encoding: str = "utf-8") -> str:
        """Read and return the content of the resource as a string."""
        return self.read_bytes().decode(encoding)

    def sibling(self, relpath: str) -> _SiblingResource:
        """
        Return a readable handle to a resource stored next to this definition.

        The handle supports ``read_bytes()``. Resolution is relative to the
        directory of the definition's own file and raises if *relpath* escapes
        it. This is close to a Python Dag's default Jinja search path, but
        stricter: a path escaping via a symlink is rejected (Jinja's
        ``FileSystemLoader`` would allow it), and a Dag-level
        ``template_searchpath`` is not consulted.

        The base cannot locate siblings; a definition type that can hold them
        overrides this.
        """
        raise NotImplementedError(f"{type(self).__name__} cannot resolve sibling resources")

    @abstractmethod
    def as_file(self) -> contextlib.AbstractContextManager[Path]:
        """
        Return a context manager yielding a Path pointing to a local file.

        For file-backed resources, this is the actual file path.
        For others, a temp file is created and cleaned up.
        """

    @abstractmethod
    def __repr__(self) -> str:
        """Return string representation used by import error and warning objects."""


class FileDagDefinition(DagDefinition):
    """
    A DAG definition backed by a named, file-like resource.

    Adds a filename ``suffix`` to the base content interface -- the trait that makes a
    source routable by file extension -- so extension-based importers can work against
    any file-like definition (a real file, an archive member, or a future variant)
    without recognizing concrete types.
    """

    @property
    @abstractmethod
    def suffix(self) -> str:
        """Lowercased file extension including the leading dot (for example ``.py``)."""

    def import_context(self) -> contextlib.AbstractContextManager[None]:
        """
        Prepare the environment needed to import this definition, then restore it.

        The default does nothing. A definition that needs setup -- e.g. an archive member
        placing its archive on ``sys.path`` for cross-member imports -- overrides this, so any
        importer can load it without knowing where the definition came from.
        """
        return contextlib.nullcontext()


@dataclass
class FilesystemDagDefinition(FileDagDefinition):
    """A DAG definition backed by a file on the local filesystem."""

    path: Path

    @property
    def freshness_token(self) -> str:
        try:
            stat = self.path.stat()
            return f"{stat.st_mtime_ns}-{stat.st_size}"
        except OSError:
            return ""

    def get_relative_loc(self, root: Path | None = None) -> str:
        if root is None:
            return str(self.path)
        try:
            return str(self.path.relative_to(root))
        except ValueError:
            return str(self.path)

    @property
    def suffix(self) -> str:
        return self.path.suffix.lower()

    def read_bytes(self) -> bytes:
        return self.path.read_bytes()

    def sibling(self, relpath: str) -> Path:
        base = self.path.parent.resolve()
        target = base.joinpath(relpath).resolve()
        if not target.is_relative_to(base):
            raise ValueError(f"{relpath!r} resolves outside the Dag file's directory {str(base)!r}")
        return target

    @contextlib.contextmanager
    def as_file(self) -> Generator[Path, None, None]:
        yield self.path

    def __repr__(self) -> str:
        return str(self.path)


@dataclass
class DagImportError:
    """Structured error information for DAG import failures."""

    source_reference: str
    message: str
    error_type: str = "import"
    line_number: int | None = None
    column_number: int | None = None
    context: str | None = None
    suggestion: str | None = None
    stacktrace: str | None = None

    def format_message(self) -> str:
        """Format the error as a human-readable single-line string."""
        loc_parts = []
        if self.line_number is not None:
            loc_parts.append(f"line {self.line_number}")
            if self.column_number is not None:
                loc_parts.append(f"column {self.column_number}")
        loc_str = f" ({', '.join(loc_parts)})" if loc_parts else ""

        parts = [f"Error in {self.source_reference}{loc_str} [{self.error_type}]: {self.message.strip()}"]
        if self.context:
            parts.append(f"Context: {' '.join(self.context.split())}")
        if self.suggestion:
            parts.append(f"Suggestion: {self.suggestion.strip()}")
        return "; ".join(parts)


@dataclass
class DagImportWarning:
    """Warning information for non-fatal issues during DAG import."""

    source_reference: str
    message: str
    warning_type: str = "import"
    line_number: int | None = None
    context: dict[str, Any] | None = None


@dataclass
class DagImportResult:
    """Result of importing DAGs from a definition."""

    definition: DagDefinition | None = None
    dags: list[DAG] = field(default_factory=list)
    errors: list[DagImportError] = field(default_factory=list)
    skipped_definitions: list[DagDefinition] = field(default_factory=list)
    warnings: list[DagImportWarning] = field(default_factory=list)
    dependencies: list[DagDefinition] = field(default_factory=list)

    @property
    def success(self) -> bool:
        """Return True if no fatal errors occurred."""
        return not self.errors


@dataclass
class DagSourceCode:
    """Raw source code and its language identifier for a DAG definition."""

    source_code: str
    language: str


def _normalize_extensions(extensions: Iterable[str]) -> list[str]:
    """Normalize file extensions to lowercase with leading dot."""
    return [ext.lower() if ext.startswith(".") else f".{ext.lower()}" for ext in extensions]


def _get_importer_extensions(importer: AbstractDagImporter) -> list[str]:
    """Extract supported extensions from an importer via duck typing."""
    exts = getattr(importer, "supported_extensions", None)
    if callable(exts):
        return _normalize_extensions(exts())
    if exts is not None:
        return _normalize_extensions(exts)
    return []


class AbstractDagImporter(ABC, Generic[DefT]):
    """
    Abstract base for DAG importers, generic over the definition type it emits.

    :meth:`.list_dag_definitions` yields definitions of :class:`DagDefinition`
    subtypes, and those same objects are fed back to :meth:`import_definition`,
    so a concrete importer only ever deals with its own definition type.

    .. note:: |experimental|
    """

    @abstractmethod
    def can_handle(self, definition: DagDefinition | str | Path) -> bool:
        """Check if this importer can handle the given definition."""

    @abstractmethod
    def list_dag_definitions(
        self,
        bundle: BaseDagBundle,
        *,
        safe_mode: bool = True,
    ) -> Iterator[DefT | DagImportError]:
        """
        List Dag definitions in a bundle that this importer can handle.

        Apply :meth:`might_contain_dag` to each definition before yielding it; nothing
        applies it after listing. A definition that cannot be read is yielded as a
        :class:`DagImportError` rather than raised, so the rest of the bundle is still
        listed. A yielded :class:`DagImportError` reports a discovery-time failure for the
        caller to forward to a :class:`DagImportResult`; it is not a source to import.
        """

    @abstractmethod
    def import_definition(
        self,
        definition: DefT,
        bundle: BaseDagBundle,
    ) -> DagImportResult:
        """Import DAGs from a DAG definition."""

    @abstractmethod
    def get_source_code(self, definition: DagDefinition, dag_id: str | None = None) -> DagSourceCode:
        """
        Retrieve the raw source code and its language identifier for the specified DAG definition.

        :param dag_id: The DAG whose own source is wanted, when *definition* may hold more than one.
            An importer that cannot distinguish between the DAGs of one definition ignores it.
        """

    def might_contain_dag(self, definition: DagDefinition, safe_mode: bool) -> bool:
        """
        Cheap, optional pre-check for whether a definition may contain a Dag.

        The default returns True (keep the definition): an importer that can only tell by
        attempting the import leaves this as-is. An importer with a cheap content heuristic
        overrides it and applies it in :meth:`list_dag_definitions`, so obvious non-Dag
        sources never get a parse process.
        """
        return True


def get_file_suffix(definition: DagDefinition | str | Path) -> str | None:
    """Extract the lowercase file suffix from a file-like definition, path, or filename."""
    match definition:
        case Path():
            return definition.suffix.lower()
        case str():
            return os.path.splitext(definition)[-1].lower()
        case FileDagDefinition():
            return definition.suffix
    return None


def find_file_dag_definitions(
    root: Path,
    supported_extensions: Iterable[str],
) -> Iterator[FilesystemDagDefinition]:
    """
    Discover file Dag definitions under ``root`` by *identity* alone.

    ``root`` is normally a bundle directory; it may also be a single file, which scopes
    discovery to that file (a zip archive is still yielded for its importer to expand).

    This walk decides purely from the file's name and path: the suffix,
    ``.airflowignore``, and the Python source/bytecode pairing. It never reads
    any file content. Deciding whether a discovered file actually contains a DAG
    belongs to :meth:`AbstractDagImporter.import_definition`, so importers whose
    validity can only be determined by attempting the import behave the same way.
    """
    supported_exts = _normalize_extensions(supported_extensions)

    def _is_candidate(path: Path) -> bool:
        return path.is_file() and path.suffix.lower() in supported_exts and "__pycache__" not in path.parts

    def _iter_candidates() -> Iterator[Path]:
        if root.is_file():
            # Scoped to one artefact. ``.airflowignore`` is not re-applied: whoever
            # narrowed discovery to this path already walked the bundle and honoured it.
            if _is_candidate(root):
                yield root
            return
        ignore_file_syntax = conf.get_mandatory_value("core", "DAG_IGNORE_FILE_SYNTAX", fallback="glob")
        for file_path in find_path_from_directory(root, ".airflowignore", ignore_file_syntax):
            path = Path(file_path)
            if _is_candidate(path):
                yield path

    candidates = list(_iter_candidates())

    # A .pyc is discovered only when no matching .py survived the same filtering
    # (a genuinely sourceless module), so an ignored or unsupported .py sibling
    # never suppresses it. Sources are keyed by (directory, stem) so the .py/.pyc
    # pairing matches case-insensitively on the extension, and candidates keep the
    # walk's order.
    source_keys = {(path.parent, path.stem) for path in candidates if path.suffix.lower() == ".py"}
    for path in candidates:
        if path.suffix.lower() == ".pyc" and (path.parent, path.stem) in source_keys:
            continue
        yield FilesystemDagDefinition(path=path)


@dataclass(frozen=True)
class _ImporterSpec:
    """Declarative specification for a DAG importer."""

    classpath: str
    kwargs: dict[str, Any] = field(default_factory=dict)
    extensions: list[str] | None = None
    context: str = "importer configuration"


def _parse_importer_specs(configs: Any, context: str) -> list[_ImporterSpec]:
    if not isinstance(configs, list):
        raise AirflowConfigException(
            f"Invalid importer configuration for {context}: expected a list of entries."
        )
    specs: list[_ImporterSpec] = []
    for item in configs:
        # A bare classpath string is shorthand for {"classpath": ...}; the importer
        # class then declares its own extensions and takes no kwargs.
        entry = {"classpath": item} if isinstance(item, str) else item
        if not isinstance(entry, dict):
            raise AirflowConfigException(
                f"Invalid importer configuration for {context}: "
                "each entry must be a dictionary or a classpath string."
            )
        classpath = entry.get("classpath")
        if not classpath:
            raise AirflowConfigException(
                f"Missing required 'classpath' in importer configuration for {context}."
            )
        kwargs = entry.get("kwargs", {})
        if not isinstance(kwargs, dict):
            raise AirflowConfigException(
                f"Field 'kwargs' must be a dictionary in importer configuration for {context}."
            )
        extensions = entry.get("extensions")
        if extensions is not None:
            if not isinstance(extensions, list) or any(not isinstance(ext, str) for ext in extensions):
                raise AirflowConfigException(
                    f"Field 'extensions' must be a list of strings in importer configuration for {context}."
                )
            extensions = _normalize_extensions(extensions)
        specs.append(
            _ImporterSpec(
                classpath=classpath,
                kwargs=kwargs,
                extensions=extensions,
                context=context,
            )
        )
    return specs


class DagImporterRegistry:
    """
    Registry for DAG importers. Manages importers by file extension and generic definition.

    Each file extension can only be handled by one importer at a time. If multiple
    importers claim the same extension, the last registered one wins and a warning
    is logged. The built-in PythonDagImporter handles .py and ZipImporter handles .zip files.
    """

    _extension_importers: dict[str, AbstractDagImporter[Any]]
    _extension_specs: dict[str, _ImporterSpec]
    _ordered_importers: list[AbstractDagImporter[Any]]

    coordinator_importer_error: Exception | None
    """The error that kept the bundle's coordinator Dag importers from being built, if any."""

    def __init__(self, register_defaults: bool = True) -> None:
        self._extension_importers = {}
        self._extension_specs = {}
        self._ordered_importers = []
        self.coordinator_importer_error = None
        if register_defaults:
            self._register_default_importers()

    @classmethod
    def from_config(cls, bundle_name: str | None = None, *, bundle_importers: Any = NOTSET) -> Self:
        """
        Create and configure a DagImporterRegistry.

        Importers are registered in this order, a later one taking over an extension from an
        earlier one: the defaults, the Dag importers of the runtimes that have a configured
        coordinator, the global ``dag_importer_configs``, then the bundle's own ``importers``.
        Explicit ``bundle_importers``, including None, bypasses the bundle configuration lookup.
        """
        registry = cls(register_defaults=True)
        if bundle_name:
            registry._register_coordinator_importers(bundle_name)

        global_importers = conf.getjson("dag_processor", "dag_importer_configs", fallback=None)
        if global_importers:
            if not isinstance(global_importers, list):
                raise AirflowConfigException(
                    "Section `dag_processor` key `dag_importer_configs` must be a list "
                    f"but got {global_importers.__class__.__name__}"
                )
            registry.register_specs(global_importers, context="global configuration")

        if bundle_name:
            if not is_arg_set(bundle_importers):
                bundle_importers = cls._get_bundle_importers_config(bundle_name)
            if bundle_importers:
                registry.register_specs(bundle_importers, context=f"bundle '{bundle_name}'")

        return registry

    def _register_coordinator_importers(self, bundle_name: str) -> None:
        """
        Register the Dag importer of each runtime that has a coordinator in ``[sdk] coordinators``.

        A coordinator configuration that cannot be loaded registers no coordinator importers, so
        the bundle's other importers keep working. Any other error is kept in
        :attr:`coordinator_importer_error`, which ``find_claiming_importer`` raises.
        """
        # circular: coordinators._dag_importer imports this module at load time
        from airflow.sdk.coordinators._dag_importer import build_coordinator_dag_importers

        try:
            manager = get_coordinator_manager()
        except Exception:
            log.exception(
                "Cannot load the [sdk] coordinators configuration; Dag bundle %r gets no coordinator "
                "Dag importers",
                bundle_name,
            )
            return
        try:
            importers = build_coordinator_dag_importers(manager, bundle_name)
        except Exception as e:
            log.exception("Cannot build the coordinator Dag importers of Dag bundle %r", bundle_name)
            self.coordinator_importer_error = e
            return
        for importer in importers:
            self.register(importer)

    def register(self, importer: AbstractDagImporter[Any], extensions: list[str] | None = None) -> None:
        """
        Register an importer.

        Each extension can only have one importer. If an extension is already registered,
        the new importer will override it and a warning will be logged.
        """
        if extensions is None:
            extensions = _get_importer_extensions(importer)

        if extensions:
            normalized_extensions = _normalize_extensions(extensions)
            if hasattr(importer, "supported_extensions"):
                with contextlib.suppress(AttributeError, TypeError):
                    importer.supported_extensions = normalized_extensions
            for ext_lower in normalized_extensions:
                self._warn_and_evict_extension(ext_lower, type(importer).__name__)
                self._extension_importers[ext_lower] = importer

        if importer not in self._ordered_importers:
            self._ordered_importers.append(importer)

    def register_specs(self, configs: list[dict[str, Any]], context: str) -> None:
        """Register importer specifications from configuration dictionaries."""
        for spec in _parse_importer_specs(configs, context=context):
            if spec.extensions is None:
                self.register(self._instantiate_spec(spec))
                continue

            for ext_lower in spec.extensions:
                self._warn_and_evict_extension(ext_lower, spec.classpath)
                self._extension_specs[ext_lower] = spec

    def get_importer(self, definition: DagDefinition | str | Path) -> AbstractDagImporter[Any] | None:
        """Get the appropriate importer for a definition or file, or None if unsupported."""
        suffix = get_file_suffix(definition)
        if suffix:
            if suffix in self._extension_importers:
                return self._extension_importers[suffix]
            if suffix in self._extension_specs:
                return self._materialise_spec(self._extension_specs[suffix])

        for importer in reversed(self._ordered_importers):
            if importer.can_handle(definition):
                return importer
        return None

    def get_path_importer(self, path: Path) -> AbstractDagImporter[Any] | None:
        """
        Get the importer that imports the file at *path*, or the archive member *path* names.

        A member is named by the archive's path joined with its name, as in ``dags.zip/dag.py``; the
        archive's importer picks the member's importer by name, without opening the archive. ``None`` if
        no file on disk matches or no importer handles it.
        """
        # Not at module level: zip_importer imports this module.
        from airflow.sdk.importers.zip_importer import ZipImporter

        container = next((p for p in (path, *path.parents) if p.is_file()), None)
        if container is None:
            return None
        importer = self.get_importer(container)
        if container == path:
            return importer
        if not isinstance(importer, ZipImporter):
            return None
        return importer.get_member_importer(path.relative_to(container).as_posix())

    def can_handle(self, definition: DagDefinition | str | Path) -> bool:
        """Check if any registered importer can handle this definition/file."""
        suffix = get_file_suffix(definition)
        if suffix and (suffix in self._extension_importers or suffix in self._extension_specs):
            return True
        return any(importer.can_handle(definition) for importer in reversed(self._ordered_importers))

    def supported_extensions(self) -> list[str]:
        """Return all registered file extensions."""
        return sorted(set(self._extension_importers) | set(self._extension_specs))

    def list_dag_definitions(
        self,
        bundle: BaseDagBundle,
        *,
        safe_mode: bool = True,
    ) -> Iterator[tuple[AbstractDagImporter[Any], DagDefinition | DagImportError]]:
        """
        List Dag definitions in a bundle across all registered importers.

        Each item is paired with the importer that listed it, which is the one to import it
        with: a composite importer lists definitions no extension lookup would route back to
        it, such as the members of an archive. A :class:`DagImportError` item is a
        discovery-time failure rather than a source to import.
        """
        self.warm_importers()

        for importer in self._ordered_importers:
            for item in importer.list_dag_definitions(bundle, safe_mode=safe_mode):
                # A file whose extension was claimed by a later registration belongs to that
                # importer; yielding it here as well would import it twice.
                if (
                    isinstance(item, FilesystemDagDefinition)
                    and self._extension_importers.get(item.suffix, importer) is not importer
                ):
                    continue
                yield importer, item

    def warm_importers(self) -> None:
        """
        Instantiate every configured importer that has not been instantiated yet.

        The Dag processor calls this before freezing its heap, so forked parse processes
        share the importers instead of building them.
        """
        # A spec registered for several extensions appears once per extension, and
        # materialising it drops all of them, so take one pending spec at a time.
        while self._extension_specs:
            self._materialise_spec(next(iter(self._extension_specs.values())))

    def _materialise_spec(self, spec: _ImporterSpec) -> AbstractDagImporter[Any]:
        """Instantiate a configured spec and take over every extension it was registered for."""
        importer = self._instantiate_spec(spec)
        for ext, registered in list(self._extension_specs.items()):
            if registered is spec:
                self._extension_importers[ext] = importer
                del self._extension_specs[ext]
        if importer not in self._ordered_importers:
            self._ordered_importers.append(importer)
        return importer

    @classmethod
    def reset(cls) -> None:
        """Reset the cached importer registries (for testing)."""
        reset_importer_registry()

    def _register_default_importers(self) -> None:
        from airflow.sdk.importers.python_importer import PythonDagImporter
        from airflow.sdk.importers.zip_importer import ZipImporter

        self.register(PythonDagImporter())
        self.register(ZipImporter())

    @staticmethod
    def _instantiate_spec(spec: _ImporterSpec) -> AbstractDagImporter[Any]:
        from airflow.sdk._shared.module_loading import import_string

        try:
            importer_class = import_string(spec.classpath)
            importer = importer_class(**spec.kwargs)
        except Exception as err:
            raise AirflowConfigException(
                f"Failed to load DAG importer '{spec.classpath}' for {spec.context}: {err}"
            ) from err

        if not isinstance(importer, AbstractDagImporter):
            raise AirflowConfigException(
                f"Configured DAG importer {type(importer).__module__}."
                f"{type(importer).__qualname__} for {spec.context} must inherit "
                "from AbstractDagImporter."
            )

        if spec.extensions is not None and hasattr(importer, "supported_extensions"):
            with contextlib.suppress(AttributeError, TypeError):
                importer.supported_extensions = spec.extensions
        return importer

    def _warn_and_evict_extension(self, ext: str, new_name: str) -> None:
        if ext in self._extension_importers or ext in self._extension_specs:
            existing = self._extension_importers.get(ext)
            existing_name = type(existing).__name__ if existing else self._extension_specs[ext].classpath
            log.warning(
                "Extension '%s' already registered by %s, overriding with %s",
                ext,
                existing_name,
                new_name,
            )
            evicted = self._extension_importers.pop(ext, None)
            self._extension_specs.pop(ext, None)
            # An importer left with no extension would still list, and duplicate, the new owner's
            # definitions: a composite's members are not filtered by extension ownership.
            if evicted in self._ordered_importers and evicted not in self._extension_importers.values():
                self._ordered_importers.remove(evicted)

    @staticmethod
    def _get_bundle_importers_config(bundle_name: str) -> list[dict[str, Any]] | None:
        """Retrieve importer configs for a specific bundle from configuration."""
        bundle_config_list = conf.getjson("dag_processor", "dag_bundle_config_list", fallback=None)
        if isinstance(bundle_config_list, list):
            for item in bundle_config_list:
                if isinstance(item, dict) and item.get("name") == bundle_name:
                    return item.get("importers")
        return None


@functools.cache
def get_importer_registry(bundle_name: str | None = None) -> DagImporterRegistry:
    """Get the cached DagImporterRegistry instance for global or bundle scope."""
    return DagImporterRegistry.from_config(bundle_name=bundle_name)


def reset_importer_registry() -> None:
    """
    Reset cached importer registries.

    The coordinator manager decides which Dag importers a registry holds, so it is cleared as well.
    """
    get_importer_registry.cache_clear()
    get_coordinator_manager.cache_clear()
