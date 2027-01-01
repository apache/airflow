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

import logging
import os
import warnings
from pathlib import Path

import pytest

from airflow_shared.module_loading import find_path_from_directory


class TestFindPathFromDirectory:
    @pytest.fixture
    def test_dir(self, tmp_path):
        # create test tree with symlinks
        source = os.path.join(tmp_path, "folder")
        target = os.path.join(tmp_path, "symlink")
        py_file = os.path.join(source, "hello_world.py")
        ignore_file = os.path.join(tmp_path, ".airflowignore")
        os.mkdir(source)
        os.symlink(source, target)
        # write ignore files
        with open(ignore_file, "w") as f:
            f.write("folder")
        # write sample pyfile
        with open(py_file, "w") as f:
            f.write("print('hello world')")
        return tmp_path

    def test_find_path_from_directory_respects_symlinks_regexp_ignore(self, test_dir):
        ignore_list_file = ".airflowignore"
        found = list(find_path_from_directory(test_dir, ignore_list_file, "regexp"))

        assert os.path.join(test_dir, "symlink", "hello_world.py") in found
        assert os.path.join(test_dir, "folder", "hello_world.py") not in found

    def test_find_path_from_directory_respects_symlinks_glob_ignore(self, test_dir):
        ignore_list_file = ".airflowignore"
        found = list(find_path_from_directory(test_dir, ignore_list_file, ignore_file_syntax="glob"))

        assert os.path.join(test_dir, "symlink", "hello_world.py") in found
        assert os.path.join(test_dir, "folder", "hello_world.py") not in found

    def test_find_path_from_directory_fails_on_recursive_link(self, test_dir):
        # add a recursive link
        recursing_src = os.path.join(test_dir, "folder2", "recursor")
        recursing_tgt = os.path.join(test_dir, "folder2")
        os.mkdir(recursing_tgt)
        os.symlink(recursing_tgt, recursing_src)

        ignore_list_file = ".airflowignore"

        error_message = (
            f"Detected recursive loop when walking DAG directory {test_dir}: "
            f"{Path(recursing_tgt).resolve()} has appeared more than once."
        )
        with pytest.raises(RuntimeError, match=error_message):
            list(find_path_from_directory(test_dir, ignore_list_file, ignore_file_syntax="glob"))

    @pytest.mark.parametrize("ignore_file_syntax", ["glob", "regexp"])
    def test_find_path_from_directory_skips_kubernetes_volume_internals(self, tmp_path, ignore_file_syntax):
        """Files of a Kubernetes ConfigMap or Secret volume are found once, via their visible symlinks."""
        # the kubelet keeps the files in a timestamped directory, linked as "..data"
        timestamped_dir = tmp_path / "..2026_10_31_12_00_00.123456789"
        (timestamped_dir / "subdir").mkdir(parents=True)
        (timestamped_dir / ".airflowignore").write_text("ignored.py")
        for name in ("plugin.py", "ignored.py", "subdir/nested.py"):
            (timestamped_dir / name).touch()
        (tmp_path / "..data").symlink_to(timestamped_dir.name)
        for name in (".airflowignore", "plugin.py", "ignored.py", "subdir"):
            (tmp_path / name).symlink_to(Path("..data", name))

        found = sorted(find_path_from_directory(tmp_path, ".airflowignore", ignore_file_syntax))

        assert found == [str(tmp_path / "plugin.py"), str(tmp_path / "subdir" / "nested.py")]

    def test_find_path_from_directory_keeps_inherited_rules_on_symlink_switch(self, tmp_path):
        """Ignore rules inherited by a subdirectory still apply if the Dag folder symlink is switched mid-walk."""
        for revision in ("rev1", "rev2"):
            (tmp_path / revision / "tests").mkdir(parents=True)
            (tmp_path / revision / ".airflowignore").write_text("tests/")
            (tmp_path / revision / "dag.py").touch()
            (tmp_path / revision / "tests" / "test_dag.py").touch()
        dags_folder = tmp_path / "dags"
        dags_folder.symlink_to(tmp_path / "rev1")

        paths = find_path_from_directory(dags_folder, ".airflowignore", "regexp")
        found = [next(paths)]
        (tmp_path / "replacement").symlink_to(tmp_path / "rev2")
        os.replace(tmp_path / "replacement", dags_folder)
        found.extend(paths)

        assert found == [os.path.join(dags_folder, "dag.py")]

    def test_airflowignore_negation_unignore_subfolder_file_glob(self, tmp_path):
        """Ensure negation rules can unignore a subfolder and a file inside it when using glob syntax.

        Patterns:
          *                     -> ignore everything
          !subfolder/           -> unignore the subfolder (must match directory rule)
          !subfolder/keep.py    -> unignore a specific file inside the subfolder
        """
        dags_root = tmp_path / "dags"
        (dags_root / "subfolder").mkdir(parents=True)
        # files
        (dags_root / "drop.py").write_text("raise Exception('ignored')\n")
        (dags_root / "subfolder" / "keep.py").write_text("# should be discovered\n")
        (dags_root / "subfolder" / "drop.py").write_text("raise Exception('ignored')\n")

        (dags_root / ".airflowignore").write_text(
            "\n".join(
                [
                    "*",
                    "!subfolder/",
                    "!subfolder/keep.py",
                ]
            )
        )

        detected = set()
        for raw in find_path_from_directory(dags_root, ".airflowignore", "glob"):
            p = Path(raw)
            if p.is_file() and p.suffix == ".py":
                detected.add(p.relative_to(dags_root).as_posix())

        assert detected == {"subfolder/keep.py"}

    def test_airflowignore_negation_nested_with_globstar(self, tmp_path):
        """Negation with ** should work for nested subfolders."""
        dags_root = tmp_path / "dags"
        nested = dags_root / "a" / "b" / "subfolder"
        nested.mkdir(parents=True)

        # files
        (dags_root / "ignore_top.py").write_text("raise Exception('ignored')\n")
        (nested / "keep.py").write_text("# should be discovered\n")
        (nested / "drop.py").write_text("raise Exception('ignored')\n")

        (dags_root / ".airflowignore").write_text(
            "\n".join(
                [
                    "*",
                    "!a/",
                    "!a/b/",
                    "!**/subfolder/",
                    "!**/subfolder/keep.py",
                    "drop.py",
                ]
            )
        )

        detected = set()
        for raw in find_path_from_directory(dags_root, ".airflowignore", "glob"):
            p = Path(raw)
            if p.is_file() and p.suffix == ".py":
                detected.add(p.relative_to(dags_root).as_posix())

        assert detected == {"a/b/subfolder/keep.py"}

    def test_airflowignore_negation_directory_only_patterns_do_not_unignore_files(self, tmp_path):
        """Directory-only negation patterns should only unignore directories, not files inside them.

        Regression test for https://github.com/apache/airflow/issues/62716

        Patterns:
          *                     -> ignore everything
          !abc/                 -> unignore abc dir (for traversal), NOT its contents
          !abc/def/             -> unignore abc/def dir (for traversal), NOT its contents
          !abc/def/xyz/         -> unignore abc/def/xyz dir (for traversal), NOT its contents
          !abc/def/xyz/*        -> unignore contents of abc/def/xyz
        """
        dags_root = tmp_path / "dags"
        (dags_root / "abc" / "def" / "xyz").mkdir(parents=True)

        # files at various levels – only xyz_dag.py should be discovered
        (dags_root / "root_dag.py").write_text("raise Exception('ignored')\n")
        (dags_root / "abc" / "abc_dag.py").write_text("raise Exception('ignored')\n")
        (dags_root / "abc" / "def" / "def_dag.py").write_text("raise Exception('ignored')\n")
        (dags_root / "abc" / "def" / "xyz" / "xyz_dag.py").write_text("# should be discovered\n")

        (dags_root / ".airflowignore").write_text(
            "\n".join(
                [
                    "*",
                    "!abc/",
                    "!abc/def/",
                    "!abc/def/xyz/",
                    "!abc/def/xyz/*",
                ]
            )
        )

        detected = set()
        for raw in find_path_from_directory(dags_root, ".airflowignore", "glob"):
            p = Path(raw)
            if p.is_file() and p.suffix == ".py":
                detected.add(p.relative_to(dags_root).as_posix())

        assert detected == {"abc/def/xyz/xyz_dag.py"}

    @pytest.mark.parametrize("ignore_file_syntax", ["glob", "regexp"])
    def test_airflowignore_hash_inside_pattern_is_not_a_comment(self, tmp_path, ignore_file_syntax):
        """A "#" inside a pattern is part of the pattern, not a comment.

        Full-line comments and trailing comments preceded by whitespace
        are still stripped.
        """
        (tmp_path / "keep.py").write_text("")
        (tmp_path / "dag#1.py").write_text("")
        (tmp_path / "skip_me.py").write_text("")
        (tmp_path / ".airflowignore").write_text(
            "# a comment line\ndag#1.py\nskip_me.py  # trailing comment\n"
        )

        detected = {
            Path(p).name
            for p in find_path_from_directory(tmp_path, ".airflowignore", ignore_file_syntax)
        }

        assert detected == {"keep.py"}

    def test_glob_ignore_does_not_emit_deprecation_warning(self, tmp_path):
        (tmp_path / "keep.py").write_text("")
        (tmp_path / "skip.py").write_text("")
        (tmp_path / ".airflowignore").write_text("skip.py\n")

        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            detected = {Path(p).name for p in find_path_from_directory(tmp_path, ".airflowignore", "glob")}

        assert detected == {"keep.py"}

    @pytest.mark.parametrize("bad_pattern", ["!", "dags_old\\"])
    def test_glob_ignore_skips_invalid_pattern_with_warning(self, tmp_path, caplog, bad_pattern):
        (tmp_path / "keep.py").write_text("")
        (tmp_path / "skip.py").write_text("")
        (tmp_path / ".airflowignore").write_text(f"{bad_pattern}\nskip.py\n")

        with caplog.at_level("WARNING"):
            detected = {Path(p).name for p in find_path_from_directory(tmp_path, ".airflowignore", "glob")}

        assert detected == {"keep.py"}
        assert any(
            r.levelno == logging.WARNING and r.msg.startswith("Ignoring invalid glob pattern")
            for r in caplog.records
        )
