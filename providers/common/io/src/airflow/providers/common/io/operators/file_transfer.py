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

import time
import warnings
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, final

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.io.path_copy import (
    DEFAULT_CHUNK_SIZE,
    copy_object,
    copy_prefix,
    resolve_filesystems,
    validate_if_exists,
)
from airflow.providers.common.io.transfer_stats import (
    TransferCounts,
    TransferStats,
    build_lineage,
    build_transfer_stats,
    publish_transfer_stats,
)
from airflow.providers.common.io.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.providers.common.compat.openlineage.facet import Dataset
    from airflow.providers.common.io.path_copy import CopyItem, IfExists
    from airflow.providers.openlineage.extractors import OperatorLineage
    from airflow.sdk import Context

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import BaseOperator, ObjectStoragePath
else:
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]
    from airflow.models import BaseOperator

# fsspec protocols whose OpenLineage namespace uses another scheme: GCS is always ``gs://``,
# ``s3a`` is S3, and a path without a scheme is a local file.
_OPENLINEAGE_SCHEMES = {"gcs": "gs", "s3a": "s3", "": "file"}


class _CopyResult(NamedTuple):
    """What one copy returns from ``execute`` and moved; ``size`` is ``None`` when unknown."""

    result: list[str] | None
    files: int
    size: int | None


class FileTransferOperator(BaseOperator):
    """
    Copies a file, or every object under a prefix, from a source to a destination.

    This streams the file from the source to the destination if required
    , so it does not need to fit into memory.

    When ``src`` is a directory or prefix (a string ending in ``/``, or a path
    for which ``is_dir()`` is true), every object under it is copied through the
    common.io prefix-copy helpers (``airflow.providers.common.io.path_copy``):
    the source is listed once, keys already present at the destination are
    handled by ``if_exists``, and nothing is copied if two keys would be written
    to the same destination key. The operator holds no copy logic of its own.

    The return value (pushed to XCom by default) is the list of destination URIs
    copied for a prefix, as plain strings; skipped keys are not in it. A single
    file returns ``None``, as it always has, so existing tasks push no new XCom.
    A richer copied-keys report can be added later next to this list (for example
    as an extra XCom key) without changing what the return value is.

    What was copied is also published as
    :class:`~airflow.providers.common.io.transfer_stats.TransferStats` (the
    ``transfer_stats`` XCom and ``transfer.*`` metrics): the number of files and
    their bytes, with skipped keys counted as neither, and whether the copy
    failed. The bytes of a prefix copy come from the source listing, so they are
    unknown when the listing gives no size. A failed copy reports no counts,
    because part of it may have been written.

    A single file copied to an exact key goes through
    :func:`~airflow.providers.common.io.path_copy.copy_object`, so a failed copy
    never leaves a partial object at ``dst``: it is either absent or still the
    object that was there before. When ``dst`` names a directory (a string ending
    in ``/``, a bucket root, or an existing directory) and no storage options are
    given, the file is copied into it with ``ObjectStoragePath.copy`` as before.

    ``execute`` is final. A subclass, such as a deprecated pair operator wrapped
    over this one, maps its own arguments onto ``src``, ``dst`` and the other
    parameters in :meth:`prepare_transfer`, which runs after templating, so it sees
    rendered values, and before the copy and the OpenLineage start facets. For one
    release, it may run its previous code path instead, through
    :meth:`keep_previous_transfer`.

    :param src: The source file path or ObjectStoragePath object.
    :param dst: The destination file path or ObjectStoragePath object.
    :param source_conn_id: The optional source connection id.
    :param dest_conn_id: The optional destination connection id.
    :param if_exists: What to do when a destination already exists: ``"skip"``
        leaves it unchanged, ``"overwrite"`` replaces it, ``"fail"`` fails the task
        (for a prefix, before anything is copied). When neither ``if_exists`` nor
        ``overwrite`` is given, a single file uses ``"fail"`` (unchanged) and a
        prefix uses ``"skip"``, so a re-run only copies what is missing.
    :param overwrite: Backward-compatible alias: ``True`` means
        ``if_exists="overwrite"`` and ``False`` means ``if_exists="fail"``. Passing
        both with different meanings is an error.
    :param match_glob: Prefix only. Copy only keys whose path relative to ``src``
        matches this glob, in the fsspec / GCS ``match_glob`` style: ``*`` stays
        within one path component, ``**`` crosses ``/`` (``"**/*.csv"`` matches at
        any depth).
    :param keep_structure: Prefix only. Keep the relative key under ``dst``
        (default), or write every object directly under ``dst``.
    :param chunk_size: Bytes per chunk when the common.io helpers stream an object
        between two different stores (prefix copies, and single files copied to an
        exact key).
    :param source_storage_options: Per-task options for the source filesystem, passed
        to the provider's ``get_fs(conn_id, storage_options)``. Templated.
    :param destination_storage_options: Per-task options for the destination
        filesystem, for example server-side encryption settings. Templated. A side
        with options gets a filesystem of its own for this task, never the store
        shared by other tasks on the same connection.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:FileTransferOperator`
    """

    template_fields: Sequence[str] = (
        "src",
        "dst",
        "source_conn_id",
        "match_glob",
        "source_storage_options",
        "destination_storage_options",
    )

    def __init__(
        self,
        *,
        src: str | ObjectStoragePath,
        dst: str | ObjectStoragePath,
        source_conn_id: str | None = None,
        dest_conn_id: str | None = None,
        overwrite: bool | None = None,
        if_exists: IfExists | None = None,
        match_glob: str | None = None,
        keep_structure: bool = True,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        source_storage_options: Mapping[str, Any] | None = None,
        destination_storage_options: Mapping[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)

        if chunk_size <= 0:
            raise ValueError(f"chunk_size must be positive, got {chunk_size}")

        self.src = src
        self.dst = dst
        self.source_conn_id = source_conn_id
        self.dst_conn_id = dest_conn_id
        self.if_exists = self._resolve_if_exists(overwrite, if_exists)
        self.overwrite = self.if_exists == "overwrite"
        self.match_glob = match_glob
        self.keep_structure = keep_structure
        self.chunk_size = chunk_size
        self.source_storage_options = source_storage_options
        self.destination_storage_options = destination_storage_options
        self._copied: list[CopyItem] | None = None
        self._stats: TransferStats | None = None
        self._previous_transfer: tuple[Callable[[Context], Any], str] | None = None

    @staticmethod
    def _resolve_if_exists(overwrite: bool | None, if_exists: str | None) -> IfExists | None:
        """Return the explicit policy, or ``None`` to use the default for a file or a prefix."""
        from_overwrite: IfExists | None = None
        if overwrite is not None:
            from_overwrite = "overwrite" if overwrite else "fail"
        if if_exists is None:
            return from_overwrite
        validate_if_exists(if_exists)
        if from_overwrite is not None and from_overwrite != if_exists:
            raise ValueError(
                f"overwrite={overwrite} conflicts with if_exists={if_exists!r}; pass only if_exists"
            )
        return if_exists  # type: ignore[return-value]

    def prepare_transfer(self) -> None:
        """
        Map a subclass's own arguments onto this operator's parameters.

        Runs after the templated fields are rendered, before the copy, and again for the
        OpenLineage start facets, so lineage names the paths that are actually copied. The
        start event may run in a forked process or in a thread, so this can run more than
        once per task instance, and a value it sets there may never reach ``execute``. Keep
        it deterministic and free of side effects: read the rendered fields and set ``src``,
        ``dst``, ``if_exists`` and the other parameters on ``self``, nothing else. Fields
        read here are already rendered (an ``XComArg`` is resolved, ``"{{ ds }}"`` is a
        date), unlike in ``__init__``, which runs at parse time. The copy then runs as for
        this operator, unless :meth:`keep_previous_transfer` is called. Does nothing by
        default.
        """

    def keep_previous_transfer(
        self, transfer: Callable[[Context], Any], *, reason: str, removal_release: str
    ) -> None:
        """
        Run a deprecated wrapper's previous transfer instead of the copy, for one release.

        Only for a deprecated wrapper whose argument, or missing optional dependency, has no
        equivalent in this operator or in the common.io helpers (AIP-132). Call it from
        :meth:`prepare_transfer`. ``execute`` then raises an
        ``AirflowProviderDeprecationWarning`` built from ``reason``, which names the argument
        or what to install, and ``removal_release``, logs it, and calls ``transfer(context)``
        instead of copying. The OpenLineage start facets of such a run are empty. List every
        use in the provider's migration guide.

        :raises ValueError: if ``reason`` or ``removal_release`` is empty.
        """
        if not reason or not removal_release:
            raise ValueError("keep_previous_transfer needs a reason and a removal release")
        message = (
            f"{reason}, so {type(self).__name__} runs its previous transfer. "
            f"That code path is removed in {removal_release}."
        )
        self._previous_transfer = (transfer, message)

    @final
    def execute(self, context: Context) -> list[str] | None:
        self._previous_transfer = None
        self.prepare_transfer()
        if self._previous_transfer is not None:
            transfer, message = self._previous_transfer
            warnings.warn(message, AirflowProviderDeprecationWarning, stacklevel=2)
            self.log.warning("%s", message)
            transfer(context)
            return None
        started_at = datetime.now(UTC)
        start = time.monotonic()
        try:
            copied = self._transfer(context)
        except BaseException:
            # A task timeout or termination is not an ``Exception``.
            self._publish_stats(context, started_at, start, status="failed")
            raise
        counts: TransferCounts = {"files_read": copied.files, "files_written": copied.files}
        if copied.size is not None:
            counts.update({"bytes_read": copied.size, "bytes_written": copied.size})
        self._publish_stats(context, started_at, start, status="success", counts=counts)
        return copied.result

    def _transfer(self, context: Context) -> _CopyResult:
        """Copy, and return what ``execute`` returns and reports."""
        src: ObjectStoragePath = self._get_path(self.src, self.source_conn_id)
        dst: ObjectStoragePath = self._get_path(self.dst, self.dst_conn_id)

        if self._is_prefix(src):
            self._copied = copy_prefix(
                src,
                dst,
                match_glob=self.match_glob,
                if_exists=self.if_exists or "skip",
                keep_structure=self.keep_structure,
                chunk_size=self.chunk_size,
                source_storage_options=self.source_storage_options,
                destination_storage_options=self.destination_storage_options,
            )
            self.log.info("Copied %d object(s) from %s to %s", len(self._copied), src, dst)
            sizes = [item.size for item in self._copied]
            total = None if None in sizes else sum(sizes)  # type: ignore[arg-type]
            return _CopyResult(
                result=[str(item.destination) for item in self._copied], files=len(self._copied), size=total
            )

        if self.match_glob is not None or not self.keep_structure:
            raise ValueError("match_glob and keep_structure only apply when src is a directory or prefix")

        source_fs, destination_fs = resolve_filesystems(
            src,
            dst,
            source_storage_options=self.source_storage_options,
            destination_storage_options=self.destination_storage_options,
        )
        has_options = source_fs is not None or destination_fs is not None
        if has_options and self._names_directory(dst, destination_fs or dst.fs):
            # As ``src.copy`` does, a directory receives the file under its own name.
            dst = dst / src.name
        if_exists = self.if_exists or "fail"
        if if_exists != "overwrite":
            if destination_fs is None:
                exists = dst.exists() and dst.is_file()
            else:
                exists = destination_fs.exists(dst.path) and destination_fs.isfile(dst.path)
            if exists:
                if if_exists == "skip":
                    self.log.info("Destination %s already exists; skipping", dst)
                    return _CopyResult(result=None, files=0, size=0)
                raise ValueError(f"Destination {dst} already exists")

        if not has_options and self._names_directory(dst, dst.fs):
            # ``ObjectStoragePath.copy`` picks the key inside the directory per backend.
            src.copy(dst)
            return _CopyResult(result=None, files=1, size=self._get_size(src, source_fs))
        # ``ObjectStoragePath.copy`` reported these to the hook lineage collector; keep doing so.
        from airflow.providers.common.compat.lineage.hook import get_hook_lineage_collector

        collector = get_hook_lineage_collector()
        collector.add_input_asset(context=src, uri=str(src))
        collector.add_output_asset(context=dst, uri=str(dst))
        copy_object(src, dst, chunk_size=self.chunk_size, source_fs=source_fs, destination_fs=destination_fs)
        return _CopyResult(result=None, files=1, size=self._get_size(src, source_fs))

    def _get_size(self, src: ObjectStoragePath, source_fs: Any) -> int | None:
        """Return the size of the copied file, or ``None``: the stats never fail the copy."""
        try:
            size = (source_fs or src.fs).size(src.path)
        except Exception:
            self.log.warning("Could not read the size of %s for its transfer stats", src, exc_info=True)
            return None
        return size if type(size) is int and size >= 0 else None

    def _publish_stats(
        self,
        context: Context,
        started_at: datetime,
        start: float,
        *,
        status: Literal["success", "failed"],
        counts: TransferCounts | None = None,
    ) -> None:
        self._stats = build_transfer_stats(
            counts,
            source_uri=str(self.src),
            destination_uri=str(self.dst),
            started_at=started_at.isoformat(),
            ended_at=datetime.now(UTC).isoformat(),
            duration_s=time.monotonic() - start,
            status=status,
        )
        publish_transfer_stats(context, [self._stats])

    @staticmethod
    def _prepare_ol_dataset(path: ObjectStoragePath) -> Dataset:
        from airflow.providers.common.compat.openlineage.facet import Dataset

        # Names follow https://openlineage.io/docs/spec/naming/, as the provider-specific
        # transfer operators do, so the same object gets the same dataset whichever
        # operator touched it.
        scheme = _OPENLINEAGE_SCHEMES.get(path.protocol, path.protocol)
        key = path.key.strip(path.sep)
        namespace = f"{scheme}://{path.bucket}" if path.bucket else scheme
        if scheme == "file":
            # The absolute path, as common.io's ``file`` asset converter names it.
            return Dataset(namespace=namespace, name=f"{path.sep}{key}")
        # A prefix is named without its trailing separator, and the bucket root is "/".
        return Dataset(namespace=namespace, name=key or path.sep)

    def get_openlineage_facets_on_start(self) -> OperatorLineage:
        from airflow.providers.openlineage.extractors import OperatorLineage

        self.prepare_transfer()
        if self._previous_transfer is not None:
            return OperatorLineage()
        src: ObjectStoragePath = self._get_path(self.src, self.source_conn_id)
        dst: ObjectStoragePath = self._get_path(self.dst, self.dst_conn_id)

        input_dataset = self._prepare_ol_dataset(src)
        output_dataset = self._prepare_ol_dataset(dst)

        return OperatorLineage(
            inputs=[input_dataset],
            outputs=[output_dataset],
        )

    def get_openlineage_facets_on_complete(self, task_instance) -> OperatorLineage:
        """
        Name every copied object for a prefix copy; a single file keeps the start datasets.

        The transfer stats are attached as statistics facets when one object was copied.
        """
        from airflow.providers.openlineage.extractors import OperatorLineage

        if self._copied is None:
            lineage = self.get_openlineage_facets_on_start()
        else:
            lineage = OperatorLineage(
                inputs=[self._prepare_ol_dataset(item.source) for item in self._copied],
                outputs=[self._prepare_ol_dataset(item.destination) for item in self._copied],
            )
        if self._stats is None:
            return lineage
        return build_lineage(self._stats, lineage.inputs, lineage.outputs)

    def _names_directory(self, dst: ObjectStoragePath, fs: Any) -> bool:
        """Whether ``dst`` is a directory: a string ending in ``/``, a bucket root, or an existing one."""
        if isinstance(self.dst, str) and self.dst.endswith("/"):
            return True
        if not dst.key or dst.key.endswith(dst.sep):
            return True
        return bool(fs.isdir(dst.path))

    def _is_prefix(self, src: ObjectStoragePath) -> bool:
        if isinstance(self.src, str) and self.src.endswith("/"):
            return True
        return bool(src.is_dir())

    @staticmethod
    def _get_path(path: str | ObjectStoragePath, conn_id: str | None) -> ObjectStoragePath:
        if isinstance(path, str):
            return ObjectStoragePath(path, conn_id=conn_id)
        return path
