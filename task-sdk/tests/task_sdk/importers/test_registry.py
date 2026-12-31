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
"""Tests for the DagImporterRegistry."""

from __future__ import annotations

import json
import logging
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

from airflow.sdk._shared.module_loading import import_string
from airflow.sdk.coordinators._dag_importer import CoordinatorDagImporter
from airflow.sdk.exceptions import AirflowConfigException
from airflow.sdk.execution_time.coordinator import BaseCoordinator, get_coordinator_manager
from airflow.sdk.importers import (
    AbstractDagImporter,
    DagDefinition,
    DagImporterRegistry,
    DagImportError,
    DagImportResult,
    DagSourceCode,
    FilesystemDagDefinition,
    PythonDagImporter,
    ZipImporter,
    ZipMemberDagDefinition,
    find_file_dag_definitions,
    get_file_suffix,
    get_importer_registry,
    reset_importer_registry,
)

from tests_common.test_utils.config import conf_vars


def _bundle(path: Path) -> SimpleNamespace:
    return SimpleNamespace(name="test", path=path)


class GlobalDagImporter(PythonDagImporter):
    pass


class BundleDagImporter(PythonDagImporter):
    pass


class CustomBundleNonExtensionImporter(AbstractDagImporter):
    """A non-extension custom importer that routes by URI prefix."""

    def can_handle(self, definition: DagDefinition | str | Path) -> bool:
        return isinstance(definition, str) and definition.startswith("custom://")

    def list_dag_definitions(self, bundle, **kwargs):
        return iter([])

    def import_definition(self, definition, bundle=None, **kwargs):
        return DagImportResult()

    def get_source_code(self, definition):
        return DagSourceCode(source_code="", language="text")


class LazyTestImporter(PythonDagImporter):
    instances = 0

    def __init__(self, **kwargs):
        super().__init__()
        self.kwargs = kwargs
        LazyTestImporter.instances += 1


class NativeCoordinator(BaseCoordinator):
    pass


class OtherCoordinator(BaseCoordinator):
    pass


class NativeDagImporter(CoordinatorDagImporter):
    """The Dag importer of the runtime that ``NativeCoordinator`` runs."""

    coordinator_classpath = f"{__name__}.NativeCoordinator"
    artifact_suffix = ".native"
    supported_extensions = [".native"]

    def import_definition(self, definition, bundle=None, **kwargs):
        return DagImportResult()

    def get_source_code(self, definition):
        return DagSourceCode(source_code="", language="text")


def _coordinators(**coordinator_classes: str) -> dict[tuple[str, str], str]:
    specs = {key: {"classpath": f"{__name__}.{cls}"} for key, cls in coordinator_classes.items()}
    return {("sdk", "coordinators"): json.dumps(specs)}


class JobsMemberImporter(PythonDagImporter):
    """Imports archive members under ``jobs/``, whatever their extension."""

    supported_extensions: list[str] = []

    def can_handle(self, definition):
        return str(definition).startswith("jobs/")


class TestDagImporterRegistry:
    """Test the DagImporterRegistry."""

    @pytest.fixture(autouse=True)
    def _clean_registry(self):
        """Reset the registry before and after each test."""
        reset_importer_registry()
        yield
        reset_importer_registry()

    def test_singleton_pattern(self):
        """Registry should return the same instance."""
        registry1 = get_importer_registry()
        registry2 = get_importer_registry()
        assert registry1 is registry2

    def test_default_importers_registered(self):
        """Registry should have Python importer by default."""
        registry = get_importer_registry()
        extensions = registry.supported_extensions()

        assert ".py" in extensions
        assert ".zip" in extensions

    def test_get_importer_for_python(self):
        """Should return PythonDagImporter for .py files."""
        registry = get_importer_registry()
        importer = registry.get_importer("test.py")

        assert importer is not None
        assert isinstance(importer, PythonDagImporter)

    def test_get_importer_for_zip(self):
        """Should return ZipImporter for .zip files."""
        registry = get_importer_registry()
        importer = registry.get_importer("test.zip")

        assert importer is not None
        assert isinstance(importer, ZipImporter)

    def test_get_importer_for_unknown(self):
        """Should return None for unknown file types."""
        registry = get_importer_registry()
        importer = registry.get_importer("test.txt")

        assert importer is None

    def test_get_path_importer_for_file(self, tmp_path):
        tmp_path.joinpath("dag.py").touch()

        assert isinstance(DagImporterRegistry().get_path_importer(tmp_path / "dag.py"), PythonDagImporter)

    def test_get_path_importer_routes_zip_member_by_member_name(self, tmp_path):
        with zipfile.ZipFile(tmp_path / "dags.zip", "w") as archive:
            archive.writestr("jobs/dag", "")
        registry = DagImporterRegistry()
        registry.register(ZipImporter(internal_importers=[{"classpath": f"{__name__}.JobsMemberImporter"}]))

        importer = registry.get_path_importer(tmp_path / "dags.zip" / "jobs" / "dag")

        assert isinstance(importer, JobsMemberImporter)

    @pytest.mark.parametrize(
        "relative_path",
        ["missing.py", "dags.zip/dag.py", "dag.py/member.py"],
        ids=["missing", "missing_archive", "nested_in_non_archive"],
    )
    def test_get_path_importer_returns_none_without_an_importing_file(self, tmp_path, relative_path):
        tmp_path.joinpath("dag.py").touch()

        assert DagImporterRegistry().get_path_importer(tmp_path / relative_path) is None

    def test_can_handle_supported_files(self):
        """can_handle should return True for supported file types."""
        registry = get_importer_registry()

        assert registry.can_handle("dag.py")
        assert registry.can_handle(Path("subdir/dag.py"))

    def test_can_handle_unsupported_files(self):
        """can_handle should return False for unsupported file types."""
        registry = get_importer_registry()

        assert not registry.can_handle("readme.txt")
        assert not registry.can_handle("config.json")
        assert not registry.can_handle("script.sh")

    def test_case_insensitive_extension_matching(self):
        """Extension matching should be case-insensitive."""
        registry = get_importer_registry()

        # All these should be handled
        assert registry.can_handle("dag.PY")
        assert registry.can_handle("dag.Py")

    def test_reset_clears_singleton(self):
        """reset() should clear the singleton instance."""
        registry1 = get_importer_registry()
        DagImporterRegistry.reset()
        registry2 = get_importer_registry()

        # Should be different instances after reset
        assert registry1 is not registry2

    def test_custom_importer_without_extensions(self):
        """Registry should resolve non-file-based importers via can_handle."""
        registry = get_importer_registry()
        importer = CustomBundleNonExtensionImporter()
        registry.register(importer)

        assert registry.can_handle("custom://dags/sample")
        assert registry.get_importer("custom://dags/sample") is importer
        assert not registry.can_handle("other://dags/sample")

    def test_abstract_dag_importer_has_no_extension_attributes(self):
        """AbstractDagImporter must not define file-extension attributes."""
        assert not hasattr(AbstractDagImporter, "supported_extensions")

    def test_might_contain_dag_defaults_to_true(self):
        """An importer with no cheap heuristic inherits the base default and keeps everything."""

        class _Bare(AbstractDagImporter):
            def can_handle(self, definition):
                return True

            def list_dag_definitions(self, bundle, *, safe_mode=True):
                return iter(())

            def import_definition(self, definition, bundle):
                raise NotImplementedError

            def get_source_code(self, definition):
                raise NotImplementedError

        assert _Bare().might_contain_dag(object(), safe_mode=True) is True

    def test_custom_importer_file_pattern_can_handle(self):
        """Registry resolves file definitions via can_handle when importer has no supported_extensions."""

        class PatternDagImporter(PythonDagImporter):
            def can_handle(self, definition: DagDefinition | str | Path) -> bool:
                return "special_dag_" in str(definition) and str(definition).endswith(".json")

        registry = get_importer_registry()
        importer = PatternDagImporter()
        registry.register(importer)

        assert registry.can_handle("special_dag_1.json")
        assert registry.get_importer("special_dag_1.json") is importer
        assert not registry.can_handle("normal_dag.json")
        assert registry.get_importer("normal_dag.json") is None

    def test_override_importer_for_extension(self, caplog):
        """Registering an importer for an existing extension logs a warning and evicts the previous importer."""
        registry = DagImporterRegistry(register_defaults=True)
        custom_importer = GlobalDagImporter()

        with caplog.at_level(logging.WARNING):
            registry.register(custom_importer, extensions=[".py"])

        assert registry.get_importer("test.py") is custom_importer
        assert any(
            record.levelno == logging.WARNING and "already registered" in record.message
            for record in caplog.records
        )

    def test_list_dag_definitions_with_configured_extensions(self, tmp_path):
        """Discovery only yields files matching the explicitly configured extensions."""
        dag_file = tmp_path / "valid_dag.custom"
        dag_file.write_text("from airflow.sdk import DAG\n")
        (tmp_path / "ignored.py").write_text("from airflow.sdk import DAG\n")
        (tmp_path / "notes.txt").write_text("not a dag")

        registry = DagImporterRegistry(register_defaults=False)
        registry.register(PythonDagImporter(), extensions=[".custom"])

        assert [str(d.path) for _, d in registry.list_dag_definitions(_bundle(tmp_path))] == [str(dag_file)]

    def test_list_dag_definitions_routes_to_overriding_importer(self, tmp_path):
        """A discovered file is routed to the importer that overrode its extension."""
        py_file = tmp_path / "dag.py"
        py_file.write_text("from airflow.sdk import DAG\n")

        registry = DagImporterRegistry(register_defaults=True)
        overriding_importer = GlobalDagImporter()
        registry.register(overriding_importer, extensions=[".py"])

        assert list(registry.list_dag_definitions(_bundle(tmp_path))) == [
            (overriding_importer, FilesystemDagDefinition(path=py_file))
        ]

    def test_list_dag_definitions_partial_override_is_listed_once(self, tmp_path):
        """An importer overriding only some of another importer's extensions takes just those files."""
        py_file = tmp_path / "dag.py"
        pyc_file = tmp_path / "compiled.pyc"
        py_file.write_text("from airflow.sdk import DAG\n")
        pyc_file.write_bytes(b"compiled")

        registry = DagImporterRegistry(register_defaults=False)
        python_importer = PythonDagImporter()
        registry.register(python_importer, extensions=[".py", ".pyc"])
        pyc_importer = GlobalDagImporter()
        registry.register(pyc_importer, extensions=[".pyc"])

        assert sorted(
            (type(importer).__name__, d.path.name)
            for importer, d in registry.list_dag_definitions(_bundle(tmp_path), safe_mode=False)
        ) == [("GlobalDagImporter", "compiled.pyc"), ("PythonDagImporter", "dag.py")]

    def test_list_dag_definitions_yields_members_of_a_composite_importer(self, tmp_path):
        """A member discovered by ZipImporter is yielded even though it imports via PythonDagImporter."""
        archive = tmp_path / "archive.zip"
        with zipfile.ZipFile(archive, "w") as zf:
            zf.writestr("member_dag.py", "from airflow.sdk import DAG\n")

        registry = DagImporterRegistry(register_defaults=True)

        [(importer, definition)] = registry.list_dag_definitions(_bundle(tmp_path))

        assert repr(definition) == str(archive / "member_dag.py")
        assert isinstance(importer, ZipImporter)

    def test_list_dag_definitions_materialises_a_multi_extension_spec_once(self, tmp_path):
        archive = tmp_path / "archive.zip"
        with zipfile.ZipFile(archive, "w") as zf:
            zf.writestr("member_dag.py", "from airflow.sdk import DAG\n")
        registry = DagImporterRegistry(register_defaults=False)
        registry.register_specs(
            [{"classpath": "airflow.sdk.importers.ZipImporter", "extensions": [".zip", ".zipx"]}],
            context="test",
        )

        [(importer, definition)] = registry.list_dag_definitions(_bundle(tmp_path))

        assert repr(definition) == str(archive / "member_dag.py")
        assert registry.get_importer("dags.zipx") is importer

    def test_warm_importers_instantiates_pending_specs(self):
        LazyTestImporter.instances = 0
        reg = DagImporterRegistry(register_defaults=False)
        reg.register_specs(
            [{"classpath": f"{__name__}.LazyTestImporter", "extensions": [".lazy", ".lazy2"]}],
            context="test",
        )

        reg.warm_importers()

        assert LazyTestImporter.instances == 1
        assert reg.get_importer("file.lazy") is reg.get_importer("file.lazy2")
        assert LazyTestImporter.instances == 1

    def test_lazy_importer_instantiation(self):
        """Importer classes are not imported or instantiated until get_importer is called."""
        LazyTestImporter.instances = 0
        reg = DagImporterRegistry(register_defaults=False)
        reg.register_specs(
            [
                {
                    "classpath": f"{__name__}.LazyTestImporter",
                    "extensions": [".lazy", ".lazy2"],
                    "kwargs": {"param": "value"},
                }
            ],
            context="test",
        )

        assert LazyTestImporter.instances == 0
        assert reg.can_handle("file.lazy")
        assert reg.can_handle("file.lazy2")
        assert LazyTestImporter.instances == 0
        assert set(reg.supported_extensions()) == {".lazy", ".lazy2"}
        assert LazyTestImporter.instances == 0

        importer1 = reg.get_importer("file.lazy")
        assert LazyTestImporter.instances == 1
        assert isinstance(importer1, LazyTestImporter)
        assert importer1.kwargs == {"param": "value"}

        importer2 = reg.get_importer("file.lazy2")
        assert importer2 is importer1
        assert LazyTestImporter.instances == 1

    @pytest.mark.parametrize(
        "bundle_importers",
        [
            None,
            [],
            [{"classpath": "airflow.sdk.importers.PythonDagImporter", "extensions": [".custom"]}],
        ],
    )
    @mock.patch.object(DagImporterRegistry, "_get_bundle_importers_config", autospec=True)
    def test_from_config_explicit_settings_bypass_bundle_lookup(self, mock_lookup, bundle_importers):
        mock_lookup.side_effect = AssertionError("bundle configuration must not be read again")
        registry = DagImporterRegistry.from_config("test_bundle", bundle_importers=bundle_importers)
        assert isinstance(registry.get_importer("dag.py"), PythonDagImporter)
        assert isinstance(registry.get_importer("dag.custom"), PythonDagImporter) is bool(bundle_importers)
        mock_lookup.assert_not_called()

    def test_from_config_three_tier_precedence(self):
        """Bundle config overrides global config, which overrides defaults."""
        global_config = [
            {
                "classpath": f"{__name__}.GlobalDagImporter",
                "extensions": [".py", ".custom"],
            }
        ]
        bundle_config_list = [
            {
                "name": "test_bundle",
                "importers": [
                    {
                        "classpath": f"{__name__}.BundleDagImporter",
                        "extensions": [".custom"],
                    }
                ],
            }
        ]

        with conf_vars(
            {
                ("dag_processor", "dag_importer_configs"): json.dumps(global_config),
                ("dag_processor", "dag_bundle_config_list"): json.dumps(bundle_config_list),
            }
        ):
            global_reg = DagImporterRegistry.from_config()
            assert isinstance(global_reg.get_importer("dag.py"), GlobalDagImporter)
            assert isinstance(global_reg.get_importer("dag.custom"), GlobalDagImporter)

            bundle_reg = DagImporterRegistry.from_config("test_bundle")
            assert isinstance(bundle_reg.get_importer("dag.py"), GlobalDagImporter)
            assert isinstance(bundle_reg.get_importer("dag.custom"), BundleDagImporter)

    @conf_vars(
        {
            ("dag_processor", "dag_bundle_config_list"): json.dumps(
                [
                    {
                        "name": "test_bundle",
                        "importers": [
                            {"classpath": "airflow.sdk.importers.ZipImporter", "extensions": [".zip"]}
                        ],
                    }
                ]
            )
        }
    )
    def test_from_config_bundle_override_of_zip_lists_members_once(self, tmp_path):
        with zipfile.ZipFile(tmp_path / "dags.zip", "w") as zf:
            zf.writestr("member.py", "from airflow.sdk import DAG\n")
        registry = DagImporterRegistry.from_config("test_bundle")

        [(importer, definition)] = registry.list_dag_definitions(_bundle(tmp_path))

        assert repr(definition) == str(tmp_path / "dags.zip" / "member.py")
        assert importer is registry.get_importer("dags.zip")

    @conf_vars({("dag_processor", "dag_importer_configs"): json.dumps([f"{__name__}.GlobalDagImporter"])})
    def test_from_config_accepts_a_bare_classpath_string(self):
        """An importer that needs no extensions or kwargs can be configured as a plain string."""
        registry = DagImporterRegistry.from_config()

        assert isinstance(registry.get_importer("dag.py"), GlobalDagImporter)

    @pytest.mark.parametrize(
        ("global_cfg", "bundle_cfg", "match"),
        [
            (json.dumps({"invalid": "object"}), None, "key `dag_importer_configs` must be a list"),
            (None, [{"extensions": [".py"]}], "Missing required 'classpath'"),
            (None, [{"classpath": "invalid.path"}], "Failed to load DAG importer"),
            (
                None,
                [{"classpath": "builtins.dict"}],
                r"Configured DAG importer builtins\.dict for bundle 'test_bundle' must inherit from AbstractDagImporter\.",
            ),
            (
                json.dumps([{"classpath": "builtins.dict"}]),
                None,
                r"Configured DAG importer builtins\.dict for global configuration must inherit from AbstractDagImporter\.",
            ),
        ],
    )
    def test_from_config_invalid_configs(self, global_cfg, bundle_cfg, match):
        """Invalid configurations raise AirflowConfigException."""
        overrides = {}
        if global_cfg:
            overrides[("dag_processor", "dag_importer_configs")] = global_cfg
        if bundle_cfg:
            overrides[("dag_processor", "dag_bundle_config_list")] = json.dumps(
                [
                    {
                        "name": "test_bundle",
                        "importers": bundle_cfg,
                    }
                ]
            )

        with conf_vars(overrides), pytest.raises(AirflowConfigException, match=match):
            DagImporterRegistry.from_config("test_bundle" if bundle_cfg else None)

    def test_get_importer_registry_caching_and_isolation(self):
        """get_importer_registry caches instances per bundle name and clears on reset."""
        reg1 = get_importer_registry()
        reg2 = get_importer_registry()
        assert reg1 is reg2

        bundle_a = get_importer_registry("bundle_a")
        bundle_a2 = get_importer_registry("bundle_a")
        bundle_b = get_importer_registry("bundle_b")

        assert bundle_a is bundle_a2
        assert bundle_a is not bundle_b
        assert bundle_a is not reg1

        reset_importer_registry()
        new_reg = get_importer_registry()
        new_bundle_a = get_importer_registry("bundle_a")
        assert new_reg is not reg1
        assert new_bundle_a is not bundle_a

    def test_bundle_config_with_extensions_and_non_extension_importers(self):
        """Verify bundle config with extensions, non-extension importers, and archive importer."""
        bundle_config_list = [
            {
                "name": "dags-folder",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {},
                "importers": [
                    {
                        "classpath": "airflow.sdk.importers.python_importer.PythonDagImporter",
                        "extensions": [".py"],
                    },
                    {
                        "classpath": f"{__name__}.CustomBundleNonExtensionImporter",
                    },
                    {
                        "classpath": "airflow.sdk.importers.zip_importer.ZipImporter",
                        "extensions": [".zip"],
                        "kwargs": {
                            "internal_importers": [
                                {
                                    "classpath": "airflow.sdk.importers.python_importer.PythonDagImporter",
                                    "extensions": [".py"],
                                }
                            ]
                        },
                    },
                ],
            }
        ]

        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(bundle_config_list)}):
            registry = DagImporterRegistry.from_config("dags-folder")

            # 1. Importer with extensions (.py)
            assert registry.can_handle("sample_dag.py")
            py_importer = registry.get_importer("sample_dag.py")
            assert isinstance(py_importer, PythonDagImporter)

            # 2. Non-extension importer (custom://)
            assert registry.can_handle("custom://my-pipeline-1")
            custom_importer = registry.get_importer("custom://my-pipeline-1")
            assert isinstance(custom_importer, CustomBundleNonExtensionImporter)

            # 3. Archive importer (.zip) with internal_importers
            assert registry.can_handle("bundle.zip")
            zip_importer = registry.get_importer("bundle.zip")
            assert isinstance(zip_importer, ZipImporter)
            assert ".py" in zip_importer._internal_extension_importers

    @pytest.mark.parametrize(
        ("input_val", "expected"),
        [
            ("foo.py", ".py"),
            ("path/to/FOO.PY", ".py"),
            (Path("archive.ZIP"), ".zip"),
            ("no_extension", ""),
            (FilesystemDagDefinition(path=Path("my_dag.py")), ".py"),
            (ZipMemberDagDefinition(zip_path=Path("a.zip"), file_path="nested/workflow.py"), ".py"),
            (None, None),
        ],
    )
    def test_get_file_suffix(self, input_val, expected):
        assert get_file_suffix(input_val) == expected

    @pytest.mark.parametrize(
        ("error", "expected"),
        [
            (
                DagImportError(
                    source_reference="dag.py",
                    message="syntax error",
                    error_type="syntax",
                ),
                "Error in dag.py [syntax]: syntax error",
            ),
            (
                DagImportError(
                    source_reference="dag.py",
                    message="unexpected token",
                    error_type="syntax",
                    line_number=10,
                    column_number=5,
                    context="def broken(\n",
                    suggestion="close the parenthesis",
                ),
                "Error in dag.py (line 10, column 5) [syntax]: unexpected token; Context: def broken(; Suggestion: close the parenthesis",
            ),
        ],
    )
    def test_dag_import_error_format_message(self, error, expected):
        assert error.format_message() == expected

    def test_find_file_dag_definitions_is_identity_only(self, tmp_path):
        # Discovery matches on extension alone and never reads file contents, so a .py with no
        # DAG (script.py) is returned just like a real DAG file; only the .csv is filtered out
        # (wrong extension). Content-based filtering happens later at import_definition.
        (tmp_path / "workflow.py").write_text("from airflow.sdk import DAG\n")
        (tmp_path / "script.py").write_text("print('hello')\n")
        (tmp_path / "data.csv").write_text("a,b,c\n")

        definitions = list(find_file_dag_definitions(tmp_path, [".py"]))
        assert {d.path.name for d in definitions} == {"workflow.py", "script.py"}

    def test_find_file_dag_definitions_pyc_dedup_over_discovered_set(self, tmp_path):
        # The .py-over-.pyc preference is decided over what discovery yields, not a raw
        # filesystem stat. Here the .py is not a supported extension, so it is never a
        # discovery candidate and must not suppress the sourceless .pyc beside it.
        (tmp_path / "sourceless.py").write_text("from airflow.sdk import DAG\n")
        (tmp_path / "sourceless.pyc").write_bytes(b"compiled")

        definitions = list(find_file_dag_definitions(tmp_path, [".pyc"]))
        assert {d.path.name for d in definitions} == {"sourceless.pyc"}

    def test_find_file_dag_definitions_pyc_dedup_case_insensitive_extension(self, tmp_path):
        # The source file's extension may be any case; the .pyc beside it is still deduped.
        (tmp_path / "workflow.PY").write_text("from airflow.sdk import DAG\n")
        (tmp_path / "workflow.pyc").write_bytes(b"compiled")

        definitions = list(find_file_dag_definitions(tmp_path, [".py", ".pyc"]))
        assert {d.path.name for d in definitions} == {"workflow.PY"}

    @pytest.mark.parametrize(
        ("filename", "expected"),
        [("workflow.py", ["workflow.py"]), ("notes.txt", [])],
    )
    def test_find_file_dag_definitions_bundle_pointing_at_a_single_file(self, tmp_path, filename, expected):
        single_file = tmp_path / filename
        single_file.write_text("from airflow.sdk import DAG\n")

        definitions = list(find_file_dag_definitions(single_file, [".py"]))
        assert [d.path.name for d in definitions] == expected

    @pytest.mark.parametrize(("safe_mode", "expected"), [(True, []), (False, ["no_markers.py"])])
    def test_list_dag_definitions_forwards_safe_mode(self, tmp_path, safe_mode, expected):
        (tmp_path / "no_markers.py").write_text("print('hello')\n")

        registry = DagImporterRegistry(register_defaults=False)
        registry.register(PythonDagImporter())

        definitions = registry.list_dag_definitions(_bundle(tmp_path), safe_mode=safe_mode)
        assert [d.path.name for _, d in definitions] == expected

    def test_list_dag_definitions_passes_discovery_errors_through(self, tmp_path):
        (tmp_path / "corrupt.zip").write_bytes(b"not a zip")

        registry = DagImporterRegistry(register_defaults=False)
        registry.register(ZipImporter())

        items = [item for _, item in registry.list_dag_definitions(_bundle(tmp_path))]
        assert [type(item) for item in items] == [DagImportError]
        assert items[0].error_type == "zip_read_error"


class TestCoordinatorDagImporters:
    @pytest.fixture(autouse=True)
    def _clean_registry(self):
        reset_importer_registry()
        with mock.patch(
            "airflow.sdk.coordinators._dag_importer.COORDINATOR_DAG_IMPORTERS",
            (f"{__name__}.NativeDagImporter",),
        ):
            yield
        reset_importer_registry()

    def test_registers_the_importer_of_a_runtime_with_a_coordinator(self):
        with conf_vars(_coordinators(native="NativeCoordinator")):
            registry = DagImporterRegistry.from_config("test_bundle")
            importer = registry.get_importer("dag.native")

            assert isinstance(importer, NativeDagImporter)
            assert importer.bundle_name == "test_bundle"
            assert registry.coordinator_importer_error is None
            assert get_coordinator_manager()._created_coordinators == {}

    @pytest.mark.parametrize(
        "coordinators",
        [
            pytest.param({}, id="no-coordinators"),
            pytest.param({"other": "OtherCoordinator"}, id="coordinator-of-another-runtime"),
        ],
    )
    def test_skips_a_runtime_without_a_coordinator(self, coordinators):
        with conf_vars(_coordinators(**coordinators)):
            registry = DagImporterRegistry.from_config("test_bundle")

        assert registry.get_importer("dag.native") is None
        assert registry.coordinator_importer_error is None

    def test_registers_no_coordinator_importer_without_a_bundle(self):
        with conf_vars(_coordinators(native="NativeCoordinator")):
            registry = DagImporterRegistry.from_config(None)

        assert registry.get_importer("dag.native") is None

    def test_registers_one_importer_for_several_coordinators_of_a_runtime(self):
        with conf_vars(_coordinators(jdk11="NativeCoordinator", jdk17="NativeCoordinator")):
            registry = DagImporterRegistry.from_config("test_bundle")

        assert isinstance(registry.get_importer("dag.native"), NativeDagImporter)
        assert registry.coordinator_importer_error is None

    def test_importer_configs_override_a_coordinator_importer(self):
        with conf_vars(
            {
                **_coordinators(native="NativeCoordinator"),
                ("dag_processor", "dag_importer_configs"): json.dumps(
                    [{"classpath": f"{__name__}.GlobalDagImporter", "extensions": [".native"]}]
                ),
            }
        ):
            importer = DagImporterRegistry.from_config("test_bundle").get_importer("dag.native")

        assert isinstance(importer, GlobalDagImporter)

    def test_a_broken_coordinator_configuration_keeps_the_other_importers(self, caplog):
        config = {
            **_coordinators(native="NativeCoordinator"),
            ("sdk", "queue_to_coordinator"): json.dumps({"java": "missing"}),
            ("dag_processor", "dag_importer_configs"): json.dumps(
                [{"classpath": f"{__name__}.GlobalDagImporter", "extensions": [".custom"]}]
            ),
        }
        with conf_vars(config), caplog.at_level(logging.ERROR, logger="airflow.sdk.importers.base"):
            registry = DagImporterRegistry.from_config("test_bundle")

        assert isinstance(registry.get_importer("dag.custom"), GlobalDagImporter)
        assert registry.get_importer("dag.native") is None
        assert registry.coordinator_importer_error is None
        assert [r.getMessage() for r in caplog.records if r.name == "airflow.sdk.importers.base"] == [
            "Cannot load the [sdk] coordinators configuration; Dag bundle 'test_bundle' gets no "
            "coordinator Dag importers"
        ]

    @mock.patch(
        "airflow.sdk.coordinators._dag_importer.COORDINATOR_DAG_IMPORTERS", ("nonexistent.module.Importer",)
    )
    def test_an_error_building_the_importers_is_kept_and_the_other_importers_stay(self):
        config = {
            **_coordinators(native="NativeCoordinator"),
            ("dag_processor", "dag_importer_configs"): json.dumps(
                [{"classpath": f"{__name__}.GlobalDagImporter", "extensions": [".custom"]}]
            ),
        }
        with conf_vars(config):
            registry = DagImporterRegistry.from_config("test_bundle")

        assert isinstance(registry.coordinator_importer_error, ImportError)
        assert isinstance(registry.get_importer("dag.custom"), GlobalDagImporter)
        assert isinstance(registry.get_importer("dag.py"), PythonDagImporter)

    @mock.patch(
        "airflow.sdk.coordinators._dag_importer.import_string", autospec=True, side_effect=import_string
    )
    def test_imports_no_importer_without_coordinators(self, mock_import_string):
        with conf_vars(_coordinators()):
            DagImporterRegistry.from_config("test_bundle")

        mock_import_string.assert_not_called()
