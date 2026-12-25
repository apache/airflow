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

import contextlib
import json
import os
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from traceback import format_exception
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import patch

import pytest
from sqlalchemy import event, func, select, text, update

from airflow._shared.configuration.parser import run_command
from airflow.configuration import conf
from airflow.dag_processing.bundles.base import BaseDagBundle, BundleParseContext
from airflow.dag_processing.bundles.manager import (
    DagBundlesManager,
    _get_bundle_config_source,
    _guess_best_bundle_for_fileloc,
    _ReloadingBundleLifecycle,
    _StaticBundleLifecycle,
    get_configured_bundle_names,
    get_configured_bundle_team_names,
)
from airflow.dag_processing.manager import DagFileProcessorManager
from airflow.exceptions import AirflowConfigException
from airflow.models.connection import Connection
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagbundle import DagBundleModel
from airflow.models.errors import ParseImportError
from airflow.models.team import Team, dag_bundle_team_association_table
from airflow.sdk.importers import PythonDagImporter, get_importer_registry
from airflow.utils.session import create_session

from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_connections,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_import_errors,
    clear_db_teams,
)

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(None, {"dags-folder"}, id="default"),
        pytest.param("{}", set(), id="empty dict"),
        pytest.param(
            "[]",
            set(),
            id="empty list",
        ),
        pytest.param(
            json.dumps(
                [
                    {
                        "name": "my-bundle",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {"path": "/tmp/hihi", "refresh_interval": 1},
                    }
                ]
            ),
            {"my-bundle"},
            id="remove_dags_folder_default_add_bundle",
        ),
        pytest.param(
            json.dumps(
                [
                    {
                        "name": "my-bundle",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {"path": "/tmp/hihi", "refresh_interval": 1},
                        "team_name": "test",
                    }
                ]
            ),
            "cannot have a team name when multi-team mode is disabled.",
            id="add_bundle_with_team",
        ),
        pytest.param(
            "[]",
            set(),
            id="remove_dags_folder_default",
        ),
        pytest.param("1", "key `dag_bundle_config_list` must be list", id="int"),
        pytest.param("abc", "Unable to parse .* as valid json", id="not_json"),
    ],
)
def test_parse_bundle_config(value, expected):
    """Test that bundle_configs are read from configuration."""
    envs = {"AIRFLOW__CORE__LOAD_EXAMPLES": "False"}
    if value:
        envs["AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"] = value
    cm = nullcontext()
    exp_fail = False
    if isinstance(expected, str):
        exp_fail = True
        cm = pytest.raises(AirflowConfigException, match=expected)

    with patch.dict(os.environ, envs), cm:
        bundle_manager = DagBundlesManager()
        names = set(x.name for x in bundle_manager.get_all_dag_bundles())

    if not exp_fail:
        assert names == expected


class BasicBundle(BaseDagBundle):
    def refresh(self):
        pass

    def get_current_version(self):
        pass

    @property
    def path(self) -> Path:
        return Path("/__basic_bundle_unmatched__")


BASIC_BUNDLE_CONFIG = [
    {
        "name": "my-test-bundle",
        "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BasicBundle",
        "kwargs": {"refresh_interval": 1},
    }
]
SECOND_BUNDLE_CONFIG = [
    {
        "name": "second-bundle",
        "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BasicBundle",
        "kwargs": {"refresh_interval": 1},
    }
]

OTHER_BUNDLE_CONFIG = [
    {
        "name": "other-test-bundle",
        "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BasicBundle",
        "kwargs": {"refresh_interval": 1},
    }
]

TEAM_BUNDLE_CONFIG = [
    {
        "name": "team-bundle",
        "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BasicBundle",
        "kwargs": {"refresh_interval": 1},
        "team_name": "team-a",
    },
    {
        "name": "unscoped-bundle",
        "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BasicBundle",
        "kwargs": {"refresh_interval": 1},
    },
]


@pytest.mark.parametrize("load_examples", ["False", "True"])
def test_get_configured_bundle_team_names(load_examples):
    with conf_vars(
        {
            ("core", "load_examples"): load_examples,
            ("core", "multi_team"): "True",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(TEAM_BUNDLE_CONFIG),
        }
    ):
        expected = {"team-bundle": "team-a", "unscoped-bundle": None}
        assert get_configured_bundle_team_names() == expected
        assert _get_bundle_config_source().get_bundle_teams() == expected


@conf_vars(
    {
        ("core", "load_examples"): "False",
        ("dag_processor", "dag_bundle_config_list"): json.dumps(TEAM_BUNDLE_CONFIG),
    }
)
def test_get_configured_bundle_names():
    _get_bundle_config_source.cache_clear()
    try:
        assert get_configured_bundle_names() == {"team-bundle", "unscoped-bundle"}
    finally:
        _get_bundle_config_source.cache_clear()


@conf_vars({("dag_processor", "dag_bundle_config_list"): "[]"})
def test_get_configured_bundle_team_names_without_config():
    assert get_configured_bundle_team_names() == {}


def test_get_bundle():
    """Test that get_bundle builds and returns a bundle."""
    with patch.dict(
        os.environ, {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(BASIC_BUNDLE_CONFIG)}
    ):
        bundle_manager = DagBundlesManager()

        with pytest.raises(ValueError, match="'bundle-that-doesn't-exist' is not configured"):
            bundle_manager.get_bundle(name="bundle-that-doesn't-exist", version="hello")
        bundle = bundle_manager.get_bundle(name="my-test-bundle", version="hello")
    assert isinstance(bundle, BasicBundle)
    assert bundle.name == "my-test-bundle"
    assert bundle.version == "hello"
    assert bundle.refresh_interval == 1

    # And none for version also works!
    with patch.dict(
        os.environ, {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(BASIC_BUNDLE_CONFIG)}
    ):
        bundle = bundle_manager.get_bundle(name="my-test-bundle")
    assert isinstance(bundle, BasicBundle)
    assert bundle.name == "my-test-bundle"
    assert bundle.version is None


@pytest.fixture(autouse=True)
def _clear_bundle_config_snapshot_cache():
    _get_bundle_config_source.cache_clear()
    yield
    _get_bundle_config_source.cache_clear()


def _bundle_config_env(config) -> dict[str, str]:
    return {
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config),
    }


def test_is_bundle_configured():
    """is_bundle_configured reports membership without constructing the bundle."""
    with patch.dict(os.environ, _bundle_config_env(BASIC_BUNDLE_CONFIG)):
        assert DagBundlesManager.is_bundle_configured("my-test-bundle") is True
        assert DagBundlesManager.is_bundle_configured("bundle-that-doesn't-exist") is False


def test_is_bundle_configured_does_not_import_bundle_class():
    """A validly-named bundle whose class is unimportable is still reported as configured.

    The check reads names only; the class is imported lazily at materialization,
    so an unimportable classpath must not make a coordinator fail at construction.
    """
    config = [{"name": "artifacts", "classpath": "does.not.exist.Bundle", "kwargs": {}}]
    with patch.dict(os.environ, _bundle_config_env(config)):
        assert DagBundlesManager.is_bundle_configured("artifacts") is True


def test_is_bundle_configured_empty_config():
    with patch.dict(os.environ, _bundle_config_env([])):
        assert DagBundlesManager.is_bundle_configured("anything") is False


def test_is_bundle_configured_sees_implicitly_added_bundles():
    """Bundles parse_config adds implicitly are configured for the name check too."""
    with patch.dict(
        os.environ,
        {
            "AIRFLOW__CORE__LOAD_EXAMPLES": "True",
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(BASIC_BUNDLE_CONFIG),
        },
    ):
        assert DagBundlesManager.is_bundle_configured("example_dags") is True


@pytest.fixture
def clear_db():
    clear_db_dag_bundles()
    yield
    clear_db_dag_bundles()


@pytest.fixture
def clear_db_with_teams():
    clear_db_dag_bundles()
    clear_db_teams()
    yield
    clear_db_dag_bundles()
    clear_db_teams()


@pytest.mark.parametrize("operation", ["get", "list", "sync", "sync_loaded"])
@pytest.mark.db_test
@conf_vars({("core", "load_examples"): "False"})
def test_bundle_construction_and_url_resolution_use_the_bundle_context(clear_db, operation):
    active = []
    seen = []

    @contextlib.contextmanager
    def bundle_context(name):
        active.append(name)
        try:
            yield
        finally:
            active.pop()

    def read_secret(*args, **kwargs):
        seen.append(active[-1])

    config = [*BASIC_BUNDLE_CONFIG, {"name": "excluded", "classpath": "missing.Bundle", "kwargs": {}}]
    with (
        conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(config)}),
        patch.object(BasicBundle, "__init__", autospec=True, side_effect=read_secret),
        patch.object(BasicBundle, "view_url_template", autospec=True, side_effect=read_secret),
    ):
        manager = DagBundlesManager(bundle_names=["my-test-bundle"], bundle_context=bundle_context)
        if operation == "get":
            manager.get_bundle("my-test-bundle")
            with pytest.raises(ValueError, match="not configured"):
                manager.get_bundle("excluded")
        elif operation == "list":
            list(manager.get_all_dag_bundles())
        else:
            instances = (
                {"my-test-bundle": manager.get_bundle("my-test-bundle")}
                if operation == "sync_loaded"
                else None
            )
            manager.sync_bundles_to_db(deactivate_missing=False, bundle_instances=instances)
    assert seen
    assert set(seen) == {"my-test-bundle"}
    assert active == []


@pytest.mark.db_test
@conf_vars({("core", "LOAD_EXAMPLES"): "False"})
def test_sync_bundles_to_db(clear_db, session):
    def _get_bundle_names_and_active():
        return session.execute(
            select(DagBundleModel.name, DagBundleModel.active).order_by(DagBundleModel.name)
        ).all()

    # Initial add
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG)}):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()
    assert _get_bundle_names_and_active() == [("my-test-bundle", True)]

    session.add(
        ParseImportError(
            bundle_name="my-test-bundle",  # simulate import error for this bundle
            filename="some_file.py",
            stacktrace="some error",
        )
    )
    session.flush()

    # simulate bundle config change (now 'dags-folder' is active, 'my-test-bundle' becomes inactive)
    manager = DagBundlesManager()
    manager.sync_bundles_to_db()
    assert _get_bundle_names_and_active() == [
        ("dags-folder", True),
        ("my-test-bundle", False),
    ]
    # Since my-test-bundle is inactive, the associated import errors should be deleted
    assert session.scalar(select(func.count(ParseImportError.id))) == 0

    # Another processor may publish an error after deactivation.
    session.add(
        ParseImportError(
            bundle_name="my-test-bundle", filename="late_error.py", stacktrace="Late parse result"
        )
    )
    session.flush()
    manager.sync_bundles_to_db(session=session)
    assert session.scalar(select(func.count(ParseImportError.id))) == 0

    # Re-enable one that reappears in config
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG)}):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()
    assert _get_bundle_names_and_active() == [
        ("dags-folder", False),
        ("my-test-bundle", True),
    ]


@pytest.mark.db_test
@conf_vars({("core", "LOAD_EXAMPLES"): "False"})
def test_sync_bundles_to_db_does_not_log_removing_none_team(clear_db, caplog):
    with patch.dict(
        os.environ, {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(BASIC_BUNDLE_CONFIG)}
    ):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()

        caplog.clear()
        caplog.set_level("WARNING")

        manager = DagBundlesManager()
        manager.sync_bundles_to_db()

    assert "Removing ownership of team 'None'" not in caplog.text


@pytest.mark.db_test
@conf_vars({("core", "LOAD_EXAMPLES"): "False"})
def test_sync_bundles_to_db_partial_config_does_not_disable_other_bundles(clear_db, session):
    """
    Multiple dag-processors, each configured with only its own bundle, must not
    disable each other's bundles.

    Each processor is started with ``--bundle-name`` (``bundle_names_to_parse``)
    and a ``dag_bundle_config_list`` containing only the bundle it owns. When
    ``sync_bundles_to_db`` is told it only owns a subset (``deactivate_missing=False``),
    it must leave bundles it does not know about untouched instead of marking them
    inactive. Otherwise processor A disables B's bundle, B disables A's, and neither
    ever makes progress.
    """

    def _get_bundle_names_and_active():
        return session.execute(
            select(DagBundleModel.name, DagBundleModel.active).order_by(DagBundleModel.name)
        ).all()

    # Processor A: only knows "my-test-bundle".
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG)}):
        DagBundlesManager().sync_bundles_to_db(deactivate_missing=False)
    assert _get_bundle_names_and_active() == [("my-test-bundle", True)]

    # Processor B: only knows "other-test-bundle". It must not touch A's bundle.
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(OTHER_BUNDLE_CONFIG)}):
        DagBundlesManager().sync_bundles_to_db(deactivate_missing=False)
    assert _get_bundle_names_and_active() == [
        ("my-test-bundle", True),
        ("other-test-bundle", True),
    ]

    # Processor A runs again: still must not disable B's bundle.
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG)}):
        DagBundlesManager().sync_bundles_to_db(deactivate_missing=False)
    assert _get_bundle_names_and_active() == [
        ("my-test-bundle", True),
        ("other-test-bundle", True),
    ]


@pytest.mark.db_test
@conf_vars(
    {
        ("core", "LOAD_EXAMPLES"): "False",
        ("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG),
    }
)
def test_sync_bundles_to_db_when_another_processor_inserts_the_bundle_first(clear_db):
    """Another Dag processor commits the same new bundle after this one first reads the bundles."""
    with create_session() as session:
        scalars = session.scalars
        other_processor_ran = False

        def _scalars_then_other_processor_commits(*args, **kwargs):
            nonlocal other_processor_ran
            result = scalars(*args, **kwargs)
            if not other_processor_ran:
                other_processor_ran = True
                # Not the scoped session: that is this same session, and committing it would end its transaction.
                with create_session(scoped=False) as other_session:
                    other_session.add(DagBundleModel(name="my-test-bundle"))
            return result

        with patch.object(
            session, "scalars", autospec=True, side_effect=_scalars_then_other_processor_commits
        ):
            DagBundlesManager().sync_bundles_to_db(session=session)

    with create_session() as session:
        assert session.execute(
            select(DagBundleModel.name, DagBundleModel.active, DagBundleModel.template_params)
        ).all() == [("my-test-bundle", True, {})]


@pytest.fixture
def clear_db_with_import_errors():
    clear_db_dag_bundles()
    clear_db_import_errors()
    yield
    clear_db_dag_bundles()
    clear_db_import_errors()


@pytest.mark.db_test
@pytest.mark.backend("mysql")
@pytest.mark.parametrize(
    "classpath",
    [
        pytest.param("unit.dag_processing.bundles.test_dag_bundle_manager.BasicBundle", id="template_works"),
        pytest.param(
            "unit.dag_processing.bundles.test_dag_bundle_manager.FailingBundle", id="template_fails"
        ),
    ],
)
def test_sync_bundles_to_db_rejects_name_matching_stored_bundle_with_trailing_space(
    clear_db_with_import_errors, session, classpath
):
    """
    Sync fails and keeps the stored bundle active with its import errors.

    MySQL compares names ignoring trailing spaces, so the configured name has no row of its own.
    """
    session.add_all(
        [
            DagBundleModel(name="my-test-bundle"),
            ParseImportError(bundle_name="my-test-bundle", filename="dag.py", stacktrace="error"),
        ]
    )
    session.commit()

    config = [{"name": "my-test-bundle ", "classpath": classpath, "kwargs": {"refresh_interval": 1}}]
    with conf_vars(
        {("core", "LOAD_EXAMPLES"): "False", ("dag_processor", "dag_bundle_config_list"): json.dumps(config)}
    ):
        with pytest.raises(AirflowConfigException, match="treats as equal to the stored Dag bundles"):
            DagBundlesManager().sync_bundles_to_db()

    session.expire_all()
    assert session.execute(select(DagBundleModel.name, DagBundleModel.active)).all() == [
        ("my-test-bundle", True)
    ]
    assert session.scalar(select(func.count(ParseImportError.id))) == 1


def _store_bundles_with_teams(bundle_teams: dict[str, str | None]) -> None:
    with create_session() as session:
        teams = {name: Team(name=name) for name in ("team-a", "team-b")}
        session.add_all(teams.values())
        for bundle_name, team_name in bundle_teams.items():
            bundle = DagBundleModel(name=bundle_name)
            bundle.teams = [teams[team_name]] if team_name else []
            session.add(bundle)


@contextlib.contextmanager
def _change_team_after_session_loads_it(session: Session, bundle_name: str, team_name: str | None):
    """Once ``session`` has loaded the bundles' teams, commit ``team_name`` for ``bundle_name`` from another session."""
    changed = False

    def _load_then_change_team(orm_execute_state):
        nonlocal changed
        if changed or not (orm_execute_state.is_select and orm_execute_state.is_relationship_load):
            return None
        if Team not in {desc["entity"] for desc in orm_execute_state.statement.column_descriptions}:
            return None
        changed = True
        result = orm_execute_state.invoke_statement().freeze()
        with create_session(scoped=False) as other_session:
            bundle = other_session.get(DagBundleModel, bundle_name)
            bundle.teams = [other_session.get(Team, team_name)] if team_name else []
        return result()

    event.listen(session, "do_orm_execute", _load_then_change_team)
    try:
        yield
    finally:
        event.remove(session, "do_orm_execute", _load_then_change_team)


@pytest.mark.db_test
@pytest.mark.parametrize(
    ("stored_team", "configured_team"),
    [
        pytest.param(None, "team-a", id="assign_team"),
        pytest.param("team-a", "team-b", id="change_team"),
        pytest.param("team-a", None, id="remove_team"),
    ],
)
def test_sync_bundles_to_db_when_another_processor_changes_the_team_first(
    clear_db_with_teams, stored_team, configured_team
):
    """Another Dag processor commits the same team change after this one read the bundle's team."""
    _store_bundles_with_teams({"my-test-bundle": stored_team})

    config = [{**BASIC_BUNDLE_CONFIG[0], "team_name": configured_team}]
    with conf_vars(
        {
            ("core", "LOAD_EXAMPLES"): "False",
            ("core", "multi_team"): "True",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(config),
        }
    ):
        with create_session() as session:
            with _change_team_after_session_loads_it(session, "my-test-bundle", configured_team):
                DagBundlesManager().sync_bundles_to_db(session=session)

    with create_session() as session:
        assert session.execute(select(dag_bundle_team_association_table)).all() == (
            [("my-test-bundle", configured_team)] if configured_team else []
        )


@pytest.mark.db_test
@conf_vars(
    {
        ("core", "LOAD_EXAMPLES"): "False",
        ("dag_processor", "dag_bundle_config_list"): json.dumps(
            BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG + OTHER_BUNDLE_CONFIG
        ),
    }
)
def test_sync_bundles_to_db_loads_teams_of_all_bundles_in_one_query(clear_db):
    with capture_orm_selects("team") as statements:
        DagBundlesManager().sync_bundles_to_db()

    assert len(statements) == 1


@pytest.mark.db_test
@conf_vars(
    {
        ("core", "LOAD_EXAMPLES"): "False",
        ("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG),
    }
)
@pytest.mark.parametrize(
    ("stored_team", "other_processor_team"),
    [
        pytest.param("team-a", None, id="other_removes_team"),
        pytest.param(None, "team-a", id="other_adds_team"),
    ],
)
def test_sync_bundles_to_db_when_another_processor_changes_the_team_of_a_removed_bundle(
    clear_db_with_teams, stored_team, other_processor_team
):
    """Another Dag processor changes the team of a bundle left out of the config after this one read it."""
    _store_bundles_with_teams({"my-test-bundle": None, "removed-bundle": stored_team})

    with create_session() as session:
        with _change_team_after_session_loads_it(session, "removed-bundle", other_processor_team):
            DagBundlesManager().sync_bundles_to_db(session=session)

    with create_session() as session:
        assert session.execute(select(dag_bundle_team_association_table)).all() == []
        assert session.get(DagBundleModel, "removed-bundle").active is False


@pytest.mark.db_test
@pytest.mark.backend("mysql")
@conf_vars(
    {
        ("core", "LOAD_EXAMPLES"): "False",
        ("core", "multi_team"): "True",
        ("dag_processor", "dag_bundle_config_list"): json.dumps(
            [{**BASIC_BUNDLE_CONFIG[0], "team_name": "team-a"}]
        ),
    }
)
def test_sync_bundles_to_db_when_processors_reactivate_a_bundle_and_set_its_team_together(
    clear_db_with_teams,
):
    """
    Two Dag processors reactivate the same bundle and give it a team at the same time.

    The second goes on once the first starts changing the team, removes other teams before the
    first inserts the team, and the first commits only once the second waits on a lock it holds.
    """
    _store_bundles_with_teams({"my-test-bundle": None})
    with create_session() as session:
        session.execute(update(DagBundleModel).values(active=False))

    first_changing_team = threading.Event()
    second_deleted = threading.Event()
    first_inserted_team = threading.Event()
    errors: dict[str, BaseException] = {}

    def _another_transaction_waits_on_a_lock() -> bool:
        # information_schema.innodb_trx does not always report an insert waiting on a duplicate key.
        with create_session(scoped=False) as probe:
            return bool(
                probe.scalar(
                    text(
                        "SELECT COUNT(*) FROM information_schema.processlist "
                        "WHERE ID != CONNECTION_ID() AND COMMAND = 'Query' AND TIME >= 1 "
                        "AND (INFO LIKE 'INSERT INTO dag_bundle_team %' OR INFO LIKE 'UPDATE dag_bundle %')"
                    )
                )
            )

    def _wait_until(condition, what: str) -> None:
        deadline = time.monotonic() + 30
        while not condition():
            if time.monotonic() > deadline:
                raise TimeoutError(f"Timed out waiting until {what}")
            time.sleep(0.05)

    def _sync(first: bool):
        def _pause(orm_execute_state):
            statement = orm_execute_state.statement
            if orm_execute_state.is_select and orm_execute_state.is_relationship_load:
                if Team not in {d["entity"] for d in statement.column_descriptions}:
                    return None
                result = orm_execute_state.invoke_statement().freeze()
                if not first:
                    first_changing_team.wait(30)
                return result()
            if getattr(statement, "table", None) is not dag_bundle_team_association_table:
                return None
            if orm_execute_state.is_delete:
                if first:
                    first_changing_team.set()
                result = orm_execute_state.invoke_statement()
                if first:
                    # The second may instead be waiting on a lock this one holds, before its delete.
                    _wait_until(
                        lambda: second_deleted.is_set() or _another_transaction_waits_on_a_lock(),
                        "the second Dag processor removed other teams or waits on a lock",
                    )
                else:
                    second_deleted.set()
                    first_inserted_team.wait(30)
                return result
            if first and orm_execute_state.is_insert:
                result = orm_execute_state.invoke_statement()
                first_inserted_team.set()
                return result
            return None

        try:
            with create_session(scoped=False) as session:
                event.listen(session, "do_orm_execute", _pause)
                if first:
                    event.listen(
                        session,
                        "before_commit",
                        lambda _: _wait_until(
                            _another_transaction_waits_on_a_lock, "the second Dag processor waits on a lock"
                        ),
                    )
                DagBundlesManager().sync_bundles_to_db(session=session)
        except BaseException as e:
            errors["first" if first else "second"] = e
            first_changing_team.set()
            first_inserted_team.set()

    threads = [threading.Thread(target=_sync, args=(first,)) for first in (True, False)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    assert not any(thread.is_alive() for thread in threads)
    assert errors == {}
    with create_session() as session:
        assert session.execute(select(dag_bundle_team_association_table)).all() == [
            ("my-test-bundle", "team-a")
        ]
        assert session.get(DagBundleModel, "my-test-bundle").active is True


@conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG)})
@pytest.mark.parametrize("version", [None, "hello"])
def test_view_url(version):
    """Test that view_url calls the bundle's view_url method."""
    bundle_manager = DagBundlesManager()
    with patch.object(BaseDagBundle, "view_url") as view_url_mock:
        # Test that deprecation warning is raised
        with pytest.warns(DeprecationWarning, match="'view_url' method is deprecated"):
            bundle_manager.view_url("my-test-bundle", version=version)
    view_url_mock.assert_called_once_with(version=version)


class BundleWithTemplate(BaseDagBundle):
    """Test bundle that provides a URL template."""

    def __init__(self, *, subdir: str | None = None, **kwargs):
        super().__init__(**kwargs)
        self.subdir = subdir

    def refresh(self):
        pass

    def get_current_version(self):
        return "v1.0"

    @property
    def path(self):
        return "/tmp/test"


TEMPLATE_BUNDLE_CONFIG = [
    {
        "name": "template-bundle",
        "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BundleWithTemplate",
        "kwargs": {
            "view_url_template": "https://github.com/example/repo/tree/{version}/{subdir}",
            "subdir": "dags",
            "refresh_interval": 1,
        },
    }
]


@pytest.mark.db_test
@conf_vars({("core", "LOAD_EXAMPLES"): "False"})
def test_sync_bundles_to_db_with_template(clear_db, session):
    """Test that URL templates and parameters are stored in the database during sync."""
    with patch.dict(
        os.environ, {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(TEMPLATE_BUNDLE_CONFIG)}
    ):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()

    # Check that the template and parameters were stored
    bundle_model = session.scalars(select(DagBundleModel).filter_by(name="template-bundle").limit(1)).first()

    session.merge(bundle_model)

    assert bundle_model is not None
    assert bundle_model.render_url(version="v1.0") == "https://github.com/example/repo/tree/v1.0/dags"
    assert bundle_model.template_params == {"subdir": "dags"}
    assert bundle_model.active is True


@pytest.mark.db_test
@conf_vars({("core", "LOAD_EXAMPLES"): "False"})
def test_bundle_model_render_url(clear_db, session):
    """Test the DagBundleModel render_url method."""
    with patch.dict(
        os.environ, {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(TEMPLATE_BUNDLE_CONFIG)}
    ):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()
        bundle_model = session.scalars(
            select(DagBundleModel).filter_by(name="template-bundle").limit(1)
        ).first()

        session.merge(bundle_model)
        assert bundle_model is not None

        url = bundle_model.render_url(version="main")
        assert url == "https://github.com/example/repo/tree/main/dags"
        # With no version there is nothing to interpolate, and rendering anyway would put the
        # literal string "None" in the url.
        assert bundle_model.render_url() is None


@pytest.mark.db_test
@conf_vars({("core", "LOAD_EXAMPLES"): "False"})
def test_template_params_update_on_sync(clear_db, session):
    """Test that template parameters are updated when bundle configuration changes."""
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(TEMPLATE_BUNDLE_CONFIG)}):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()

    # Verify initial template and parameters
    bundle_model = session.scalars(select(DagBundleModel).filter_by(name="template-bundle").limit(1)).first()
    url = bundle_model._unsign_url()
    assert url == "https://github.com/example/repo/tree/{version}/{subdir}"
    assert bundle_model.template_params == {"subdir": "dags"}

    # Update the bundle config with different parameters
    updated_config = [
        {
            "name": "template-bundle",
            "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BundleWithTemplate",
            "kwargs": {
                "view_url_template": "https://gitlab.com/example/repo/-/tree/{version}/{subdir}",
                "subdir": "workflows",
                "refresh_interval": 1,
            },
        }
    ]

    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(updated_config)}):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()

    # Verify the template and parameters were updated
    bundle_model = session.scalars(select(DagBundleModel).filter_by(name="template-bundle").limit(1)).first()
    url = bundle_model._unsign_url()
    assert url == "https://gitlab.com/example/repo/-/tree/{version}/{subdir}"
    assert bundle_model.template_params == {"subdir": "workflows"}
    assert bundle_model.render_url(version="v1") == "https://gitlab.com/example/repo/-/tree/v1/workflows"


@pytest.mark.db_test
@conf_vars({("core", "LOAD_EXAMPLES"): "False"})
def test_template_update_on_sync(clear_db, session):
    """Test that templates are updated when bundle configuration changes."""
    # First, sync with initial template
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(TEMPLATE_BUNDLE_CONFIG)}):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()

    # Verify initial template
    bundle_model = session.scalars(select(DagBundleModel).filter_by(name="template-bundle").limit(1)).first()
    url = bundle_model._unsign_url()
    assert url == "https://github.com/example/repo/tree/{version}/{subdir}"
    assert bundle_model.render_url(version="v1") == "https://github.com/example/repo/tree/v1/dags"

    # Update the bundle config with a different template
    updated_config = [
        {
            "name": "template-bundle",
            "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BundleWithTemplate",
            "kwargs": {
                "view_url_template": "https://gitlab.com/example/repo/-/tree/{version}/{subdir}",
                "subdir": "dags",
                "refresh_interval": 1,
            },
        }
    ]

    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(updated_config)}):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db()

    # Verify the template was updated
    bundle_model = session.scalars(select(DagBundleModel).filter_by(name="template-bundle").limit(1)).first()
    url = bundle_model._unsign_url()
    assert url == "https://gitlab.com/example/repo/-/tree/{version}/{subdir}"
    assert bundle_model.render_url("v1") == "https://gitlab.com/example/repo/-/tree/v1/dags"


def test_dag_bundle_model_render_url_with_invalid_template():
    """Test that DagBundleModel.render_url handles invalid templates gracefully."""
    bundle_model = DagBundleModel(name="test-bundle")
    bundle_model.signed_url_template = "https://github.com/example/repo/tree/{invalid_placeholder}"
    bundle_model.template_params = {"subdir": "dags"}

    # Should return None if rendering fails
    url = bundle_model.render_url("v1")
    assert url is None


def test_example_dags_bundle_added():
    manager = DagBundlesManager()
    manager.parse_config()
    assert "example_dags" in manager._bundle_config

    with conf_vars({("core", "LOAD_EXAMPLES"): "False"}):
        manager = DagBundlesManager()
        manager.parse_config()
        assert "example_dags" not in manager._bundle_config


def test_example_dags_name_is_reserved():
    reserved_name_config = [{"name": "example_dags", "classpath": "yo face", "kwargs": {}}]
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(reserved_name_config)}):
        with pytest.raises(AirflowConfigException, match="Bundle name 'example_dags' is a reserved name."):
            DagBundlesManager().parse_config()


class FailingBundle(BaseDagBundle):
    """Test bundle that raises an exception during initialization."""

    def __init__(self, *, should_fail: bool = True, **kwargs):
        super().__init__(**kwargs)
        if should_fail:
            raise ValueError("Bundle creation failed for testing")

    def refresh(self):
        pass

    def get_current_version(self):
        return None

    @property
    def path(self):
        return "/tmp/failing"


FAILING_BUNDLE_CONFIG = [
    {
        "name": "failing-bundle",
        "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.FailingBundle",
        "kwargs": {"should_fail": True, "refresh_interval": 1},
    }
]


@conf_vars({("core", "LOAD_EXAMPLES"): "False"})
@pytest.mark.db_test
def test_multiple_bundles_one_fails(clear_db, session):
    """Test that when one bundle fails to create, other bundles still load successfully."""
    mix_config = BASIC_BUNDLE_CONFIG + FAILING_BUNDLE_CONFIG

    with patch.dict(os.environ, {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(mix_config)}):
        manager = DagBundlesManager()

        bundles = list(manager.get_all_dag_bundles())
        assert len(bundles) == 1
        assert bundles[0].name == "my-test-bundle"
        assert isinstance(bundles[0], BasicBundle)

        manager.sync_bundles_to_db()
        bundle_names = {b.name for b in session.scalars(select(DagBundleModel)).all()}
        assert bundle_names == {"my-test-bundle"}


@pytest.mark.db_test
@conf_vars(
    {
        ("core", "LOAD_EXAMPLES"): "False",
        ("dag_processor", "dag_bundle_config_list"): json.dumps(FAILING_BUNDLE_CONFIG),
    }
)
def test_sync_bundles_to_db_when_another_processor_inserts_a_bundle_whose_template_fails_here(clear_db):
    """Another Dag processor commits the bundle after this one, which cannot create it, read the bundles."""
    with create_session() as session:
        scalars = session.scalars
        calls = 0

        def _scalars_then_other_processor_commits(*args, **kwargs):
            nonlocal calls
            result = scalars(*args, **kwargs)
            calls += 1
            # The second read loads the stored bundles; the name check comes after it.
            if calls == 2:
                with create_session(scoped=False) as other_session:
                    other_session.add(DagBundleModel(name="failing-bundle"))
            return result

        with patch.object(
            session, "scalars", autospec=True, side_effect=_scalars_then_other_processor_commits
        ):
            DagBundlesManager().sync_bundles_to_db(session=session)

    with create_session() as session:
        assert session.execute(select(DagBundleModel.name, DagBundleModel.active)).all() == [
            ("failing-bundle", True)
        ]


class BundleReadingConnection(BasicBundle):
    """Read a connection during construction or URL-template generation."""

    def __init__(self, *, conn_id: str, subdir: str, read_in_constructor: bool = False, **kwargs):
        super().__init__(**kwargs)
        self.conn_id = conn_id
        self.subdir = subdir
        self.host = self._read_host() if read_in_constructor else None

    def _read_host(self) -> str | None:
        return Connection.get_connection_from_secrets(self.conn_id).host

    def view_url_template(self) -> str | None:
        return f"https://{self.host or self._read_host()}/tree/{{version}}/{{subdir}}"


CONNECTION_BUNDLE_CONFIG = {
    "name": "connection-bundle",
    "classpath": "unit.dag_processing.bundles.test_dag_bundle_manager.BundleReadingConnection",
    "kwargs": {"conn_id": "bundle_conn", "subdir": "connection_dags", "refresh_interval": 1},
}


def _clear_db_for_connection_bundles():
    clear_db_dag_bundles()
    clear_db_teams()
    clear_db_connections()
    clear_db_import_errors()


@pytest.fixture
def clean_db_with_connection():
    _clear_db_for_connection_bundles()
    with create_session() as session:
        session.add(Connection(conn_id="bundle_conn", conn_type="generic", host="bundles.example.com"))
    yield
    _clear_db_for_connection_bundles()


@pytest.mark.db_test
@pytest.mark.parametrize(
    "read_in_constructor", [True, False], ids=["read_in_constructor", "read_in_template"]
)
def test_sync_bundles_to_db_updates_stored_bundles_when_one_reads_connection(
    clean_db_with_connection, session, read_in_constructor
):
    for name in ("connection-bundle", "template-bundle"):
        stored = DagBundleModel(name=name)
        stored.active = False
        session.add(stored)
    session.commit()

    connection_config = {
        **CONNECTION_BUNDLE_CONFIG,
        "kwargs": {**CONNECTION_BUNDLE_CONFIG["kwargs"], "read_in_constructor": read_in_constructor},
    }
    with conf_vars(
        {
            ("core", "LOAD_EXAMPLES"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(
                [connection_config, *TEMPLATE_BUNDLE_CONFIG]
            ),
        }
    ):
        DagBundlesManager().sync_bundles_to_db()

    session.expire_all()
    bundle = session.get(DagBundleModel, "connection-bundle")
    assert bundle.active is True
    assert bundle._unsign_url() == "https://bundles.example.com/tree/{version}/{subdir}"
    assert bundle.template_params == {"subdir": "connection_dags"}
    bundle = session.get(DagBundleModel, "template-bundle")
    assert bundle.active is True
    assert bundle._unsign_url() == "https://github.com/example/repo/tree/{version}/{subdir}"
    assert bundle.template_params == {"subdir": "dags"}


@pytest.mark.db_test
@pytest.mark.parametrize(
    ("stored_team", "configured_team"),
    [
        pytest.param(None, "team-a", id="assign_team"),
        pytest.param("team-a", "team-b", id="change_team"),
        pytest.param("team-a", None, id="remove_team"),
    ],
)
def test_sync_bundles_to_db_updates_team_of_stored_bundle_that_reads_connection(
    clean_db_with_connection, session, stored_team, configured_team
):
    teams = {name: Team(name=name) for name in ("team-a", "team-b")}
    stored = DagBundleModel(name="connection-bundle")
    if stored_team:
        stored.teams = [teams[stored_team]]
    session.add_all([*teams.values(), stored])
    session.commit()

    config = {**CONNECTION_BUNDLE_CONFIG, "team_name": configured_team}
    with conf_vars(
        {
            ("core", "LOAD_EXAMPLES"): "False",
            ("core", "multi_team"): "True",
            ("dag_processor", "dag_bundle_config_list"): json.dumps([config]),
        }
    ):
        DagBundlesManager().sync_bundles_to_db()

    session.expire_all()
    assert session.get(DagBundleModel, "connection-bundle").team_name == configured_team


@pytest.mark.db_test
@conf_vars(
    {
        ("core", "LOAD_EXAMPLES"): "False",
        ("dag_processor", "dag_bundle_config_list"): json.dumps([CONNECTION_BUNDLE_CONFIG]),
    }
)
def test_sync_bundles_to_db_disables_bundle_left_out_of_config_when_another_reads_connection(
    clean_db_with_connection, session
):
    removed = DagBundleModel(name="removed-bundle")
    removed.teams = [Team(name="team-a")]
    session.add_all(
        [removed, ParseImportError(bundle_name="removed-bundle", filename="dag.py", stacktrace="error")]
    )
    session.commit()

    DagBundlesManager().sync_bundles_to_db()

    session.expire_all()
    bundle = session.get(DagBundleModel, "removed-bundle")
    assert bundle.active is False
    assert bundle.teams == []
    assert session.scalar(select(func.count(ParseImportError.id))) == 0


@pytest.mark.db_test
@pytest.mark.parametrize(
    "failing_config",
    [
        pytest.param(FAILING_BUNDLE_CONFIG[0], id="fails_before_reading_the_db"),
        pytest.param(
            {
                **CONNECTION_BUNDLE_CONFIG,
                "name": "failing-bundle",
                "kwargs": {"conn_id": "missing_conn", "subdir": "dags", "refresh_interval": 1},
            },
            id="fails_after_reading_the_db",
        ),
    ],
)
@pytest.mark.parametrize(
    ("stored_active", "stored_team", "configured_team"),
    [
        pytest.param(True, "team-a", "team-b", id="active_row_changes_team"),
        pytest.param(False, None, None, id="inactive_row_without_team"),
    ],
)
def test_sync_bundles_to_db_keeps_configured_bundle_active_when_template_fails(
    clean_db_with_connection, session, failing_config, stored_active, stored_team, configured_team
):
    teams = {name: Team(name=name) for name in ("team-a", "team-b")}
    failing = DagBundleModel(name="failing-bundle", version="v1")
    failing.active = stored_active
    failing.signed_url_template = "stored-url"
    failing.template_params = {"subdir": "stored"}
    if stored_team:
        failing.teams = [teams[stored_team]]
    other = DagBundleModel(name="template-bundle")
    other.active = False
    session.add_all(
        [
            *teams.values(),
            failing,
            other,
            ParseImportError(bundle_name="failing-bundle", filename="dag.py", stacktrace="error"),
        ]
    )
    session.commit()

    config = {**failing_config, "team_name": configured_team}
    with conf_vars(
        {
            ("core", "LOAD_EXAMPLES"): "False",
            ("core", "multi_team"): "True",
            ("dag_processor", "dag_bundle_config_list"): json.dumps([config, *TEMPLATE_BUNDLE_CONFIG]),
        }
    ):
        DagBundlesManager().sync_bundles_to_db()

    session.expire_all()
    bundle = session.get(DagBundleModel, "failing-bundle")
    assert bundle.active is True
    assert bundle.team_name == configured_team
    assert bundle.signed_url_template == "stored-url"
    assert bundle.template_params == {"subdir": "stored"}
    assert bundle.version == "v1"
    assert session.scalar(select(func.count(ParseImportError.id))) == 1
    bundle = session.get(DagBundleModel, "template-bundle")
    assert bundle.active is True
    assert bundle._unsign_url() == "https://github.com/example/repo/tree/{version}/{subdir}"


def test_get_all_bundle_names():
    bundle_names = DagBundlesManager().get_all_bundle_names()
    # Built-in bundles are always present.
    assert "dags-folder" in bundle_names
    assert "example_dags" in bundle_names
    # Any other bundle exposed here comes from a provider's example_dags
    # folder discovered via ProvidersManager. Their presence depends on
    # which providers are installed in the environment, so we only check
    # the naming suffix instead of pinning an exact list.
    extra = [n for n in bundle_names if n not in {"dags-folder", "example_dags"}]
    assert all(n.endswith("-example-dags") for n in extra)


@pytest.fixture
def clear_dags_and_bundles():
    clear_db_dags()
    clear_db_dag_bundles()
    yield
    clear_db_dags()
    clear_db_dag_bundles()


def _add_dag(session, dag_id: str, bundle_name: str) -> DagModel:
    dag = DagModel(dag_id=dag_id, bundle_name=bundle_name, fileloc=f"/tmp/{dag_id}.py")
    session.add(dag)
    session.flush()
    return dag


class TestGuessBestBundleForFileloc:
    """Tests for ``_guess_best_bundle_for_fileloc`` path matching."""

    @pytest.mark.parametrize(
        ("fileloc", "bundle_paths", "expected"),
        [
            pytest.param(
                "/dags/team_x/dag.py",
                {"team-x": Path("/dags/team_x")},
                ("team-x", "dag.py"),
                id="match",
            ),
            pytest.param("/elsewhere/dag.py", {"team-x": Path("/dags/team_x")}, None, id="no_match"),
            pytest.param("/dags/dag.py", {}, None, id="empty_paths"),
            pytest.param(
                # ``Path`` itself collapses ``//`` and ``.`` segments on construction,
                # so the helper matches without any explicit normalization.
                "/dags//team_x/./dag.py",
                {"team-x": Path("/dags/team_x")},
                ("team-x", "dag.py"),
                id="redundant_separators_and_dots",
            ),
        ],
    )
    def test_guess_best_bundle_for_fileloc(self, fileloc, bundle_paths, expected) -> None:
        assert _guess_best_bundle_for_fileloc(fileloc, bundle_paths) == expected


@pytest.mark.db_test
class TestReassignDagsWithUnconfiguredBundles:
    """Tests for DagBundlesManager.reassign_dags_with_unconfigured_bundles."""

    def _manager_with_bundle_names(self, names: list[str]) -> DagBundlesManager:
        """Return a manager whose ``_resolve_active_bundle_paths`` reports *names* with non-matching paths.

        The fake paths are absolute roots that cannot contain any
        ``/tmp/{dag_id}.py`` test fileloc, so rows are routed as unmatched
        unless a test explicitly arranges otherwise.
        """
        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(BASIC_BUNDLE_CONFIG)},
        ):
            manager = DagBundlesManager()
        paths = {name: Path(f"/__unmatched_for_test__/{name}") for name in names}
        manager._resolve_active_bundle_paths = lambda *, session: paths  # type: ignore[method-assign]
        return manager

    def test_no_configured_bundles_is_noop(self, clear_dags_and_bundles, session):
        """Return 0 without raising when no bundles are configured."""
        manager = self._manager_with_bundle_names([])
        assert manager.reassign_dags_with_unconfigured_bundles() == 0

    def test_already_configured_is_noop(self, clear_dags_and_bundles, session) -> None:
        """No reassignment when every Dag already points at a configured bundle."""
        bundle = DagBundleModel(name="bundle-a")
        bundle.active = True
        session.add(bundle)
        session.flush()
        _add_dag(session, "dag-1", "bundle-a")
        session.commit()

        manager = self._manager_with_bundle_names(["bundle-a"])
        assert manager.reassign_dags_with_unconfigured_bundles() == 0
        assert session.get(DagModel, "dag-1").bundle_name == "bundle-a"

    def test_unmatched_fileloc_leaves_row_untouched(self, clear_dags_and_bundles, session, caplog) -> None:
        """Rows whose fileloc has no configured bundle path keep their original bundle.

        The fallback that wrote ``bundle_name`` without a verified
        ``relative_fileloc`` produced active-but-un-runnable rows, so the
        helper now leaves such rows on their unconfigured bundle and emits a
        single warning naming the count.
        """
        active = DagBundleModel(name="active")
        active.active = True
        removed = DagBundleModel(name="removed-bundle")
        removed.active = False
        session.add(active)
        session.add(removed)
        session.flush()
        _add_dag(session, "dag-1", "removed-bundle")
        _add_dag(session, "dag-2", "removed-bundle")
        session.commit()

        manager = self._manager_with_bundle_names(["active"])
        with caplog.at_level("WARNING", logger="airflow.dag_processing.bundles.manager.DagBundlesManager"):
            assert manager.reassign_dags_with_unconfigured_bundles() == 0

        session.expire_all()
        for dag_id in ("dag-1", "dag-2"):
            row = session.get(DagModel, dag_id)
            assert row.bundle_name == "removed-bundle"
            assert row.relative_fileloc is None
        assert any("Skipped 2 legacy Dag(s)" in record.message for record in caplog.records)

    def test_row_with_populated_relative_fileloc_is_left_alone(self, clear_dags_and_bundles, session) -> None:
        """A 3.x row whose bundle is no longer configured must keep its bundle assignment.

        Only rows the 0082 migration touched (``relative_fileloc IS NULL``) are
        candidates for reassignment. Rows that already carry a relative path
        were written by 3.x serialization and must be left on their bundle so
        the regular stale-Dag deactivation path can handle a removed bundle.
        """
        active_bundle = DagBundleModel(name="active")
        active_bundle.active = True
        removed_bundle = DagBundleModel(name="removed-bundle")
        removed_bundle.active = False
        session.add(active_bundle)
        session.add(removed_bundle)
        session.flush()

        dag = DagModel(
            dag_id="dag-1",
            bundle_name="removed-bundle",
            fileloc="/tmp/dag-1.py",
        )
        dag.relative_fileloc = "dag-1.py"
        dag.bundle_version = "abc123"
        session.add(dag)
        session.flush()
        session.commit()

        manager = self._manager_with_bundle_names(["active"])
        assert manager.reassign_dags_with_unconfigured_bundles() == 0

        session.expire_all()
        refreshed = session.get(DagModel, "dag-1")
        assert refreshed.bundle_name == "removed-bundle"
        assert refreshed.relative_fileloc == "dag-1.py"
        assert refreshed.bundle_version == "abc123"

    def test_row_with_existing_dag_version_is_left_alone(self, clear_dags_and_bundles, session) -> None:
        """A Dag with any DagVersion row must not be reassigned.

        Defended at two layers: (1) the global DagVersion-existence fast-skip
        short-circuits before any work, and (2) the per-row predicate
        ``NOT EXISTS DagVersion`` excludes the row even if the fast-skip is
        bypassed. The parse path is the source of truth for any Dag with a
        DagVersion -- touching only the DagModel would leave the DagVersion
        stale, and scheduler/executor paths prefer DagVersion.bundle_name
        when building task workloads.
        """
        active = DagBundleModel(name="active")
        active.active = True
        removed = DagBundleModel(name="removed-bundle")
        removed.active = False
        session.add(active)
        session.add(removed)
        session.flush()

        # NULL relative_fileloc would normally make this a repair candidate;
        # the DagVersion row should exclude it from the predicate.
        dag = DagModel(
            dag_id="versioned",
            bundle_name="removed-bundle",
            fileloc="/tmp/versioned.py",
        )
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()

        version = DagVersion(
            dag_id="versioned",
            version_number=1,
            bundle_name="removed-bundle",
            bundle_version="v1",
        )
        session.add(version)
        session.flush()
        session.commit()

        manager = self._manager_with_bundle_names(["active"])
        assert manager.reassign_dags_with_unconfigured_bundles() == 0

        session.expire_all()
        refreshed = session.get(DagModel, "versioned")
        assert refreshed.bundle_name == "removed-bundle"
        assert refreshed.relative_fileloc is None
        refreshed_version = session.get(DagVersion, version.id)
        assert refreshed_version.bundle_name == "removed-bundle"
        assert refreshed_version.bundle_version == "v1"

    @conf_vars({("core", "multi_team"): "True"})
    def test_runs_under_multi_team_mode(self, clear_dags_and_bundles, session, tmp_path) -> None:
        """Multi-team mode still repairs legacy rows.

        Each team's bundle owns a distinct on-disk path, so routing a legacy
        row to the most-specific bundle whose path contains its ``fileloc``
        cannot cross a team boundary. The repair therefore runs unchanged
        under ``core.multi_team`` and must not blanket-skip rows that have a
        safe target.
        """
        bundle_dir = tmp_path / "team_x"
        bundle_dir.mkdir()
        legacy_file = bundle_dir / "legacy.py"
        legacy_file.write_text("# legacy dag")

        config = [
            {
                "name": "team-x-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        active_bundle = DagBundleModel(name="team-x-bundle")
        active_bundle.active = True
        removed_bundle = DagBundleModel(name="removed-bundle")
        removed_bundle.active = False
        session.add(active_bundle)
        session.add(removed_bundle)
        session.flush()

        dag = DagModel(dag_id="legacy", bundle_name="removed-bundle", fileloc=str(legacy_file))
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()
        session.commit()

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            count = DagBundlesManager().reassign_dags_with_unconfigured_bundles()

        assert count == 1
        session.expire_all()
        refreshed = session.get(DagModel, "legacy")
        assert refreshed.bundle_name == "team-x-bundle"
        assert refreshed.relative_fileloc == "legacy.py"


@pytest.mark.db_test
class TestBackfillRelativeFileloc:
    """Tests for the legacy ``relative_fileloc`` backfill triggered by reassignment."""

    @pytest.mark.parametrize(
        ("fileloc_under_bundle", "expected_bundle_name", "expected_relative_fileloc"),
        [
            pytest.param(True, "my-bundle", "legacy.py", id="fileloc_under_bundle_path_is_backfilled"),
            pytest.param(False, "orphan-bundle", None, id="fileloc_outside_bundle_path_is_left_alone"),
        ],
    )
    def test_backfill_behavior(
        self,
        clear_dags_and_bundles,
        session,
        tmp_path,
        fileloc_under_bundle: bool,
        expected_bundle_name: str,
        expected_relative_fileloc: str | None,
    ) -> None:
        """Reassignment only happens when ``fileloc`` lies under a configured bundle path.

        When the fileloc matches, both ``bundle_name`` and ``relative_fileloc``
        are written atomically. When it does not match, the row is left on its
        unconfigured bundle so it cannot become an active-but-un-runnable row.

        :param fileloc_under_bundle: Whether the legacy Dag's absolute ``fileloc`` lies under
            the configured bundle's path.
        :param expected_bundle_name: Expected ``bundle_name`` after reassignment.
        :param expected_relative_fileloc: Expected ``relative_fileloc`` after reassignment.
        """
        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        legacy_file_under_bundle = bundle_dir / "legacy.py"
        legacy_file_under_bundle.write_text("# legacy dag")
        legacy_fileloc = str(legacy_file_under_bundle) if fileloc_under_bundle else "/elsewhere/foo.py"

        config = [
            {
                "name": "my-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        active_bundle = DagBundleModel(name="my-bundle")
        active_bundle.active = True
        orphan_bundle = DagBundleModel(name="orphan-bundle")
        orphan_bundle.active = False
        session.add(active_bundle)
        session.add(orphan_bundle)
        session.flush()

        dag = DagModel(dag_id="legacy", bundle_name="orphan-bundle", fileloc=legacy_fileloc)
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()
        session.commit()

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            manager.reassign_dags_with_unconfigured_bundles()

        session.expire_all()
        refreshed = session.get(DagModel, "legacy")
        assert refreshed.bundle_name == expected_bundle_name
        assert refreshed.relative_fileloc == expected_relative_fileloc

    def test_post_2x_to_3x_migration_with_renamed_bundle(
        self, clear_dags_and_bundles, session, tmp_path
    ) -> None:
        """End-to-end: 2.x→3.x upgrade where the operator's bundle is not named ``dags-folder``.

        Reproduces the original incident: the migration sets ``bundle_name='dags-folder'`` on
        legacy Dag rows and leaves ``relative_fileloc`` NULL, but the operator has configured a
        single LocalDagBundle named ``custom-bundle`` pointing at the same on-disk dags folder.
        After ``reassign_dags_with_unconfigured_bundles`` runs at DFP startup, the legacy Dags
        should be:

        1. Reassigned to ``custom-bundle`` so triggering DagRuns no longer fails with
           "Requested bundle 'dags-folder' is not configured."
        2. Have ``relative_fileloc`` backfilled from ``fileloc`` so the standard fileloc-based
           stale-detection path can later detect real deletions.
        """
        dags_folder = tmp_path / "dags"
        dags_folder.mkdir()
        legacy_file = dags_folder / "my_dag.py"
        legacy_file.write_text("# 2.x dag")

        config = [
            {
                "name": "custom-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(dags_folder), "refresh_interval": 1},
            }
        ]
        # State right after the 0082 migration: ``dags-folder`` row exists in dag_bundle (added
        # by migration backfill) but is not in the user's config; the user's ``custom-bundle``
        # has not been registered yet (sync_bundles_to_db does that on startup).
        legacy_default_bundle = DagBundleModel(name="dags-folder")
        legacy_default_bundle.active = True
        session.add(legacy_default_bundle)
        session.flush()

        legacy_dag = DagModel(
            dag_id="legacy_dag",
            bundle_name="dags-folder",
            fileloc=str(legacy_file),
        )
        legacy_dag.relative_fileloc = None
        session.add(legacy_dag)
        session.flush()
        session.commit()

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            # DFP startup order: register configured bundles, then reassign.
            manager.sync_bundles_to_db(session=session)
            session.commit()
            count = manager.reassign_dags_with_unconfigured_bundles()

        assert count == 1
        session.expire_all()
        refreshed = session.get(DagModel, "legacy_dag")
        assert refreshed.bundle_name == "custom-bundle"
        assert refreshed.relative_fileloc == "my_dag.py"

    def test_backfill_commits_between_chunks(
        self, clear_dags_and_bundles, session, tmp_path, monkeypatch
    ) -> None:
        """The legacy backfill chunks and commits like the reassignment loop.

        Without chunked commits, a deployment where every legacy Dag is
        already on a configured bundle would still UPDATE the whole set in
        one transaction, holding row locks on the dag table for the full
        DFP startup.
        """
        from airflow.dag_processing.bundles import manager as bundles_manager_mod

        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        for i in range(5):
            (bundle_dir / f"legacy_{i}.py").write_text(f"# legacy {i}")

        config = [
            {
                "name": "my-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        active_bundle = DagBundleModel(name="my-bundle")
        active_bundle.active = True
        session.add(active_bundle)
        session.flush()

        for i in range(5):
            dag = DagModel(
                dag_id=f"legacy_{i}",
                bundle_name="my-bundle",
                fileloc=str(bundle_dir / f"legacy_{i}.py"),
            )
            dag.relative_fileloc = None
            session.add(dag)
        session.flush()
        session.commit()

        monkeypatch.setattr(bundles_manager_mod, "_REASSIGN_BATCH_SIZE", 2)
        # Each chunk opens its own ``create_session`` (which commits on exit),
        # so counting context-manager entries equals counting batch commits.
        session_open_count = [0]
        real_create_session = bundles_manager_mod.create_session

        @contextlib.contextmanager
        def _counting_create_session(*args, **kwargs):
            session_open_count[0] += 1
            with real_create_session(*args, **kwargs) as s:
                yield s

        monkeypatch.setattr(bundles_manager_mod, "create_session", _counting_create_session)

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            # No unconfigured rows exist, so the reassignment loop returns
            # immediately and the helper drives the chunking we are testing.
            manager.reassign_dags_with_unconfigured_bundles()

        # 1 initial session (DagVersion probe + active-bundle read), then per loop:
        # 5 rows / batch size 2 => SELECT chunks of 2, 2, 1, plus one empty chunk that
        # terminates the loop (4 SELECT sessions), and one UPDATE session per non-empty
        # chunk (3). Total: 1 + 4 + 3 = 8.
        assert session_open_count[0] == 8

        session.expire_all()
        for i in range(5):
            refreshed = session.get(DagModel, f"legacy_{i}")
            assert refreshed.relative_fileloc == f"legacy_{i}.py"

    def test_backfill_does_not_overwrite_concurrent_parser_write(
        self, clear_dags_and_bundles, session, tmp_path, monkeypatch
    ) -> None:
        """A concurrent parser write between SELECT and UPDATE keeps its value.

        Mirrors the race-safety regression on the reassignment UPDATE; the
        backfill UPDATE re-asserts ``relative_fileloc IS NULL`` so the
        parser's write is authoritative.
        """
        from airflow.dag_processing.bundles import manager as bundles_manager_mod

        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        legacy_file = bundle_dir / "legacy.py"
        legacy_file.write_text("# legacy")

        config = [
            {
                "name": "my-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        active_bundle = DagBundleModel(name="my-bundle")
        active_bundle.active = True
        session.add(active_bundle)
        session.flush()

        dag = DagModel(
            dag_id="legacy",
            bundle_name="my-bundle",
            fileloc=str(legacy_file),
        )
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()
        session.commit()

        # Drive the race: the helper invokes ``Path(fileloc)`` and then
        # ``.relative_to(bundle_path)``. Wrap the Path constructor so the
        # returned object commits a parser write before delegating to the
        # real ``relative_to``.
        original_path_cls = bundles_manager_mod.Path

        def _racey_path_factory(arg):
            real_path = original_path_cls(arg)

            def _racey_relative_to(*args, **kwargs):
                with create_session() as racer:
                    racer.execute(
                        update(DagModel)
                        .where(DagModel.dag_id == "legacy")
                        .values(relative_fileloc="parser_wrote_this.py")
                    )
                return type(real_path).relative_to(real_path, *args, **kwargs)

            patcher = mock.MagicMock(wraps=real_path)
            patcher.relative_to = _racey_relative_to
            return patcher

        monkeypatch.setattr(bundles_manager_mod, "Path", _racey_path_factory)

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            manager.reassign_dags_with_unconfigured_bundles()

        session.expire_all()
        refreshed = session.get(DagModel, "legacy")
        assert refreshed.relative_fileloc == "parser_wrote_this.py"


@pytest.mark.db_test
class TestSmarterRouting:
    """Tests for per-row best-bundle routing in ``reassign_dags_with_unconfigured_bundles``."""

    def test_routes_to_bundle_whose_path_contains_fileloc(
        self, clear_dags_and_bundles, session, tmp_path
    ) -> None:
        """When multiple bundles are configured, route each Dag to the bundle whose path matches."""
        bundle_a_dir = tmp_path / "bundle_a"
        bundle_b_dir = tmp_path / "bundle_b"
        bundle_a_dir.mkdir()
        bundle_b_dir.mkdir()
        dag_a_file = bundle_a_dir / "dag_a.py"
        dag_b_file = bundle_b_dir / "dag_b.py"
        dag_a_file.write_text("# a")
        dag_b_file.write_text("# b")

        config = [
            {
                "name": "bundle-a",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_a_dir), "refresh_interval": 1},
            },
            {
                "name": "bundle-b",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_b_dir), "refresh_interval": 1},
            },
        ]
        for name, active in [("bundle-a", True), ("bundle-b", True), ("orphan", False)]:
            b = DagBundleModel(name=name)
            b.active = active
            session.add(b)
        session.flush()

        for dag_id, fileloc in [("dag-a", str(dag_a_file)), ("dag-b", str(dag_b_file))]:
            dag = DagModel(dag_id=dag_id, bundle_name="orphan", fileloc=fileloc)
            dag.relative_fileloc = None
            session.add(dag)
        session.flush()
        session.commit()

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            count = manager.reassign_dags_with_unconfigured_bundles()

        assert count == 2
        session.expire_all()
        # Each Dag goes to the bundle whose path contains its fileloc, not just the first one.
        a = session.get(DagModel, "dag-a")
        assert a.bundle_name == "bundle-a"
        assert a.relative_fileloc == "dag_a.py"
        b = session.get(DagModel, "dag-b")
        assert b.bundle_name == "bundle-b"
        assert b.relative_fileloc == "dag_b.py"

    def test_longest_matching_path_wins_for_overlapping_bundles(
        self, clear_dags_and_bundles, session, tmp_path
    ) -> None:
        """When bundle paths nest, route to the most-specific bundle."""
        outer_dir = tmp_path / "outer"
        inner_dir = outer_dir / "team_x"
        inner_dir.mkdir(parents=True)
        dag_file = inner_dir / "deep_dag.py"
        dag_file.write_text("# deep")

        config = [
            {
                "name": "outer-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(outer_dir), "refresh_interval": 1},
            },
            {
                "name": "team-x-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(inner_dir), "refresh_interval": 1},
            },
        ]
        for name in ("outer-bundle", "team-x-bundle"):
            b = DagBundleModel(name=name)
            b.active = True
            session.add(b)
        orphan = DagBundleModel(name="orphan")
        orphan.active = False
        session.add(orphan)
        session.flush()

        dag = DagModel(dag_id="deep", bundle_name="orphan", fileloc=str(dag_file))
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()
        session.commit()

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            manager.reassign_dags_with_unconfigured_bundles()

        session.expire_all()
        refreshed = session.get(DagModel, "deep")
        # Most-specific (deeper) bundle wins.
        assert refreshed.bundle_name == "team-x-bundle"
        assert refreshed.relative_fileloc == "deep_dag.py"

    def test_no_path_match_leaves_row_unchanged(
        self, clear_dags_and_bundles, session, tmp_path, caplog
    ) -> None:
        """A Dag whose fileloc is outside every configured bundle is left untouched.

        Writing ``bundle_name`` without a verified ``relative_fileloc`` would
        produce an active row that task workloads cannot execute (no
        ``dag_rel_path``). The row stays on its unconfigured bundle so the
        existing "Requested bundle '{name}' is not configured." error at
        trigger time gives the operator an actionable signal.
        """
        bundle_dir = tmp_path / "configured"
        bundle_dir.mkdir()

        config = [
            {
                "name": "configured-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        configured = DagBundleModel(name="configured-bundle")
        configured.active = True
        session.add(configured)
        orphan = DagBundleModel(name="orphan")
        orphan.active = False
        session.add(orphan)
        session.flush()

        dag = DagModel(dag_id="elsewhere", bundle_name="orphan", fileloc="/somewhere/else/dag.py")
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()
        session.commit()

        with (
            patch.dict(
                os.environ,
                {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
            ),
            caplog.at_level("WARNING", logger="airflow.dag_processing.bundles.manager.DagBundlesManager"),
        ):
            manager = DagBundlesManager()
            assert manager.reassign_dags_with_unconfigured_bundles() == 0

        session.expire_all()
        refreshed = session.get(DagModel, "elsewhere")
        assert refreshed.bundle_name == "orphan"
        assert refreshed.relative_fileloc is None
        assert any("Skipped 1 legacy Dag(s)" in record.message for record in caplog.records)

    def test_legacy_row_on_active_default_routed_to_better_match(
        self, clear_dags_and_bundles, session, tmp_path
    ) -> None:
        """Migration-assigned ``dags-folder`` rows are re-routed when another bundle owns the file.

        Migration 0082 assigns every legacy 2.x row to ``dags-folder`` by
        default. An operator that keeps a configured ``dags-folder`` bundle
        alongside another bundle whose path contains the Dag's ``fileloc``
        must see the Dag reassigned to the better-matching bundle -- not
        stranded on ``dags-folder`` just because that name is still active.
        """
        dags_folder_dir = tmp_path / "dags-folder"
        team_x_dir = tmp_path / "team_x"
        dags_folder_dir.mkdir()
        team_x_dir.mkdir()
        team_x_file = team_x_dir / "team_x_dag.py"
        team_x_file.write_text("# team-x dag")

        config = [
            {
                "name": "dags-folder",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(dags_folder_dir), "refresh_interval": 1},
            },
            {
                "name": "team-x-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(team_x_dir), "refresh_interval": 1},
            },
        ]
        for name in ("dags-folder", "team-x-bundle"):
            bundle = DagBundleModel(name=name)
            bundle.active = True
            session.add(bundle)
        session.flush()

        # Migration state: bundle_name set to ``dags-folder`` (still in the
        # active config!) but fileloc actually lives under ``team-x-bundle``.
        dag = DagModel(dag_id="team_x_dag", bundle_name="dags-folder", fileloc=str(team_x_file))
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()
        session.commit()

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            count = DagBundlesManager().reassign_dags_with_unconfigured_bundles()

        assert count == 1
        session.expire_all()
        refreshed = session.get(DagModel, "team_x_dag")
        assert refreshed.bundle_name == "team-x-bundle"
        assert refreshed.relative_fileloc == "team_x_dag.py"

    def test_legacy_row_on_correct_bundle_only_backfills_relative_fileloc(
        self, clear_dags_and_bundles, session, tmp_path
    ) -> None:
        """A legacy row whose ``fileloc`` matches its current bundle keeps the bundle.

        The repair must not rewrite ``bundle_name`` when the best match is
        the same bundle the row already points at; it only needs to fill in
        the missing ``relative_fileloc``.
        """
        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        legacy_file = bundle_dir / "legacy.py"
        legacy_file.write_text("# legacy")

        config = [
            {
                "name": "configured-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        configured = DagBundleModel(name="configured-bundle")
        configured.active = True
        session.add(configured)
        session.flush()

        dag = DagModel(dag_id="legacy", bundle_name="configured-bundle", fileloc=str(legacy_file))
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()
        session.commit()

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            # The reassignment counter only includes rows whose bundle_name
            # changed; a same-bundle backfill is not counted as a reassignment.
            count = DagBundlesManager().reassign_dags_with_unconfigured_bundles()

        assert count == 0
        session.expire_all()
        refreshed = session.get(DagModel, "legacy")
        assert refreshed.bundle_name == "configured-bundle"
        assert refreshed.relative_fileloc == "legacy.py"


@pytest.mark.db_test
class TestBatching:
    """Tests for the chunked-commit pattern in ``reassign_dags_with_unconfigured_bundles``."""

    def test_repair_commits_between_chunks(
        self, clear_dags_and_bundles, session, tmp_path, monkeypatch
    ) -> None:
        """All matched rows are repaired and the loop commits between chunks.

        Each ``session.commit()`` bounds the row-lock window to one chunk,
        which is the load-bearing property on a large 2.x-upgraded
        deployment.
        """
        from airflow.dag_processing.bundles import manager as bundles_manager_mod

        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        dag_files = []
        for i in range(5):
            dag_file = bundle_dir / f"dag_{i}.py"
            dag_file.write_text(f"# dag {i}")
            dag_files.append(dag_file)

        config = [
            {
                "name": "configured-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        configured = DagBundleModel(name="configured-bundle")
        configured.active = True
        orphan = DagBundleModel(name="orphan")
        orphan.active = False
        session.add(configured)
        session.add(orphan)
        session.flush()

        for i, dag_file in enumerate(dag_files):
            dag = DagModel(
                dag_id=f"dag_{i}",
                bundle_name="orphan",
                fileloc=str(dag_file),
            )
            dag.relative_fileloc = None
            session.add(dag)
        session.flush()
        session.commit()  # baseline state visible to the repair's own commits

        monkeypatch.setattr(bundles_manager_mod, "_REASSIGN_BATCH_SIZE", 2)
        # Each chunk opens its own ``create_session`` (which commits on exit),
        # so counting context-manager entries equals counting batch commits.
        session_open_count = [0]
        real_create_session = bundles_manager_mod.create_session

        @contextlib.contextmanager
        def _counting_create_session(*args, **kwargs):
            session_open_count[0] += 1
            with real_create_session(*args, **kwargs) as s:
                yield s

        monkeypatch.setattr(bundles_manager_mod, "create_session", _counting_create_session)

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            count = manager.reassign_dags_with_unconfigured_bundles()

        assert count == 5
        # 1 session for the active-bundle read + 5 rows / batch size 2
        # = chunks of 2, 2, 1, then an empty chunk that terminates the loop.
        assert session_open_count[0] >= 4

        session.expire_all()
        for i in range(5):
            refreshed = session.get(DagModel, f"dag_{i}")
            assert refreshed.bundle_name == "configured-bundle"
            assert refreshed.relative_fileloc == f"dag_{i}.py"


@pytest.mark.db_test
class TestRaceSafety:
    """Tests that the repair UPDATE does not overwrite concurrent parser writes."""

    def test_concurrent_parse_between_select_and_update_wins(
        self, clear_dags_and_bundles, session, tmp_path, monkeypatch
    ) -> None:
        """A parser that lands a write between our SELECT and UPDATE keeps its values.

        The repair's UPDATE re-asserts ``relative_fileloc IS NULL`` (and the
        DagVersion absence) so SQL evaluates against committed state when the
        UPDATE runs. A concurrent parse that wrote the real values first
        makes our UPDATE match zero rows; we must not overwrite it.
        """
        from airflow.dag_processing.bundles import manager as bundles_manager_mod

        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        dag_file = bundle_dir / "raced.py"
        dag_file.write_text("# raced")

        config = [
            {
                "name": "configured-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        configured = DagBundleModel(name="configured-bundle")
        configured.active = True
        orphan = DagBundleModel(name="orphan")
        orphan.active = False
        session.add(configured)
        session.add(orphan)
        session.flush()

        dag = DagModel(dag_id="raced", bundle_name="orphan", fileloc=str(dag_file))
        dag.relative_fileloc = None
        session.add(dag)
        session.flush()
        session.commit()

        # Drive the race: before _guess_best_bundle_for_fileloc returns (which
        # sits between the chunk SELECT and the per-row UPDATE), simulate a
        # concurrent parser that has already committed the real values.
        original = bundles_manager_mod._guess_best_bundle_for_fileloc

        def _racey_match(fileloc, active_bundle_paths):
            with create_session() as racer:
                racer.execute(
                    update(DagModel)
                    .where(DagModel.dag_id == "raced")
                    .values(
                        bundle_name="configured-bundle",
                        relative_fileloc="parser_wrote_this.py",
                    )
                )
            return original(fileloc, active_bundle_paths)

        monkeypatch.setattr(bundles_manager_mod, "_guess_best_bundle_for_fileloc", _racey_match)

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            count = manager.reassign_dags_with_unconfigured_bundles()

        # CAS guard prevents the repair from clobbering the parser write.
        assert count == 0
        session.expire_all()
        refreshed = session.get(DagModel, "raced")
        assert refreshed.bundle_name == "configured-bundle"
        assert refreshed.relative_fileloc == "parser_wrote_this.py"


@pytest.mark.db_test
class TestHighAvailabilityStartup:
    """Two DFPs entering the repair path concurrently must converge safely."""

    def _build_dataset(self, session, bundle_dir):
        """Insert one reassignment-eligible row and one backfill-eligible row."""
        reassign_file = bundle_dir / "reassign.py"
        backfill_file = bundle_dir / "backfill.py"
        reassign_file.write_text("# reassign")
        backfill_file.write_text("# backfill")

        configured = DagBundleModel(name="configured-bundle")
        configured.active = True
        orphan = DagBundleModel(name="orphan")
        orphan.active = False
        session.add(configured)
        session.add(orphan)
        session.flush()

        # Hits the reassignment branch: bundle is unconfigured, fileloc lies
        # under a configured bundle's path.
        reassign_dag = DagModel(dag_id="reassign", bundle_name="orphan", fileloc=str(reassign_file))
        reassign_dag.relative_fileloc = None
        session.add(reassign_dag)

        # Hits the backfill branch: bundle is already configured, but
        # relative_fileloc is NULL (legacy row).
        backfill_dag = DagModel(
            dag_id="backfill", bundle_name="configured-bundle", fileloc=str(backfill_file)
        )
        backfill_dag.relative_fileloc = None
        session.add(backfill_dag)
        session.flush()
        session.commit()

    def test_sequential_repeat_is_idempotent(self, clear_dags_and_bundles, session, tmp_path) -> None:
        """Running the full repair twice over the same dataset must be a no-op the second pass.

        Simulates two DFPs starting up one after the other (or the same DFP
        restarting): the second pass's SELECT must find an empty set because
        the first pass either repaired the row (now non-NULL
        relative_fileloc) or skipped it (cursor advances past on the first
        pass alone, but the second pass's predicate would also exclude
        repaired rows directly).
        """
        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        self._build_dataset(session, bundle_dir)

        config = [
            {
                "name": "configured-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]

        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            first_count = DagBundlesManager().reassign_dags_with_unconfigured_bundles()
            session.expire_all()
            after_first = {
                row.dag_id: (row.bundle_name, row.relative_fileloc)
                for row in session.execute(select(DagModel)).scalars()
            }

            second_count = DagBundlesManager().reassign_dags_with_unconfigured_bundles()
            session.expire_all()
            after_second = {
                row.dag_id: (row.bundle_name, row.relative_fileloc)
                for row in session.execute(select(DagModel)).scalars()
            }

        assert first_count == 1  # one reassignment fires on pass 1
        assert second_count == 0  # nothing to do on pass 2
        assert after_first == after_second
        assert after_first["reassign"] == ("configured-bundle", "reassign.py")
        assert after_first["backfill"] == ("configured-bundle", "backfill.py")

    def test_interleaved_dfps_do_not_overwrite_each_other(
        self, clear_dags_and_bundles, session, tmp_path
    ) -> None:
        """Two DFPs both SELECT the same row; the second to UPDATE must no-op.

        Mirrors a multi-DFP startup where both processes hit the repair at
        the same time. The CAS guards on the UPDATE statements ensure that
        whichever transaction commits second sees zero rows match its
        WHERE clause, leaving the first commit authoritative.
        """
        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        self._build_dataset(session, bundle_dir)

        config = [
            {
                "name": "configured-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]

        # Hand-driven interleaving: simulate DFP A and DFP B both observing
        # the unrepaired state, then DFP A commits first, then DFP B's
        # UPDATEs run against committed state with the CAS guards in place.
        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            # DFP B reads the legacy state first (still NULL relative_fileloc).
            with create_session() as session_b:
                pre_b = session_b.execute(
                    select(DagModel.dag_id, DagModel.relative_fileloc).order_by(DagModel.dag_id)
                ).all()
            assert [r[1] for r in pre_b] == [None, None]

            # DFP A runs the full repair (commits internally per chunk).
            DagBundlesManager().reassign_dags_with_unconfigured_bundles()

            # DFP B now runs its repair against the post-A committed state.
            # The CAS guards (relative_fileloc IS NULL) make every UPDATE a
            # no-op because A has already filled in the values.
            b_count = DagBundlesManager().reassign_dags_with_unconfigured_bundles()
            assert b_count == 0

        session.expire_all()
        reassign_row = session.get(DagModel, "reassign")
        backfill_row = session.get(DagModel, "backfill")
        assert reassign_row.bundle_name == "configured-bundle"
        assert reassign_row.relative_fileloc == "reassign.py"
        assert backfill_row.bundle_name == "configured-bundle"
        assert backfill_row.relative_fileloc == "backfill.py"


@pytest.mark.db_test
class TestSyncAndReassign:
    """Tests for sync_bundles_to_db followed by reassign_dags_with_unconfigured_bundles."""

    def _sync_and_reassign(self, config: list[dict], session) -> None:
        """Sync bundles to DB and reassign DAGs with unconfigured bundles.

        :param config: Bundle config list to use for this sync cycle.
        :param session: SQLAlchemy session.
        """
        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            manager.sync_bundles_to_db(session=session)
            session.commit()
            manager.reassign_dags_with_unconfigured_bundles()

    @conf_vars({("core", "LOAD_EXAMPLES"): "False"})
    @pytest.mark.parametrize(
        "second_config",
        [
            pytest.param(SECOND_BUNDLE_CONFIG, id="bundle_removed_no_path_match"),
            pytest.param(BASIC_BUNDLE_CONFIG, id="bundle_active_dag_unchanged"),
        ],
    )
    def test_sync_preserves_dag_bundle_without_path_match(
        self,
        clear_dags_and_bundles,
        session,
        second_config: list[dict],
    ) -> None:
        """Sync + reassign keeps the original bundle when no configured path matches the fileloc.

        Both parameter cases insert a Dag whose ``fileloc`` is ``/tmp/dag-1.py``,
        which is not under any test bundle's path (``BasicBundle.path`` is a
        no-op). When the original bundle is removed from config the helper used
        to silently rewrite ``bundle_name`` to the first configured bundle even
        with no path match; it now leaves the row alone so the row never
        becomes active-but-un-runnable. When the bundle is still configured the
        row is untouched as before.

        :param second_config: Bundle config for the second sync cycle.
        """
        self._sync_and_reassign(BASIC_BUNDLE_CONFIG, session)

        _add_dag(session, "dag-1", "my-test-bundle")
        session.commit()

        self._sync_and_reassign(second_config, session)

        dag = session.get(DagModel, "dag-1")
        assert dag.bundle_name == "my-test-bundle"


@pytest.mark.db_test
class TestSkippedRowLifecycle:
    """End-to-end coverage for the sync -> repair skip -> stale-scan -> re-parse path.

    A legacy 2.x row with an unconfigured bundle and a fileloc outside every
    configured bundle is intentionally left untouched by the repair. The
    scheduler's ``cleanup_processor_metadata`` then marks it stale,
    and a later successful parse from a now-configured bundle must restore it
    end-to-end. Each unit-level test exercises one stage of this lifecycle;
    this test pins the whole sequence so a future refactor can't silently
    break the recovery contract.
    """

    def test_skipped_row_is_recoverable_after_operator_fix(
        self, clear_dags_and_bundles, session, tmp_path
    ) -> None:
        from airflow.dag_processing.collection import update_dag_parsing_results_in_db
        from airflow.dag_processing.maintenance import cleanup_processor_metadata
        from airflow.sdk import DAG
        from airflow.serialization.serialized_objects import LazyDeserializedDAG

        bundle_dir = tmp_path / "dags"
        bundle_dir.mkdir()
        legacy_file = bundle_dir / "legacy.py"
        legacy_file.write_text("# legacy dag")

        # Pre-sync state: legacy row points at the orphan bundle, fileloc is
        # outside any configured bundle path, relative_fileloc is NULL.
        orphan = DagBundleModel(name="orphan")
        orphan.active = True
        session.add(orphan)
        session.flush()
        legacy = DagModel(
            dag_id="legacy_dag",
            bundle_name="orphan",
            fileloc="/elsewhere/legacy.py",
            last_parsed_time=None,
        )
        legacy.relative_fileloc = None
        legacy.is_stale = False
        session.add(legacy)
        session.commit()

        # Operator removes the orphan bundle and configures a different one
        # whose path doesn't contain the legacy fileloc.
        config = [
            {
                "name": "configured-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_dir), "refresh_interval": 1},
            }
        ]
        with patch.dict(
            os.environ,
            {"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(config)},
        ):
            manager = DagBundlesManager()
            manager.sync_bundles_to_db(session=session)
            session.commit()
            # Orphan bundle is now inactive; legacy row's bundle_name still points at it.
            assert session.get(DagBundleModel, "orphan").active is False

            # Repair skips the row -- no fileloc match means no atomic
            # bundle_name + relative_fileloc write is possible.
            reassigned = manager.reassign_dags_with_unconfigured_bundles()
            assert reassigned == 0
            session.expire_all()
            refreshed = session.get(DagModel, "legacy_dag")
            assert refreshed.bundle_name == "orphan"
            assert refreshed.relative_fileloc is None
            assert refreshed.is_stale is False

            # Scheduler maintenance deactivates the row because its bundle is inactive.
            cleanup_processor_metadata()
            session.expire_all()
            stale_row = session.get(DagModel, "legacy_dag")
            assert stale_row.is_stale is True

            # Operator fix: the legacy file is now inside the configured
            # bundle's path. The parser re-parses it and the standard
            # collection write resets is_stale, bundle_name, and
            # relative_fileloc in a single transaction.
            recovered_dag = DAG(dag_id="legacy_dag")
            recovered_dag.fileloc = str(legacy_file)
            recovered_dag.relative_fileloc = "legacy.py"
            update_dag_parsing_results_in_db(
                "configured-bundle",
                None,
                [LazyDeserializedDAG.from_dag(recovered_dag)],
                {},
                None,
                set(),
                session=session,
            )
            session.commit()

        session.expire_all()
        restored = session.get(DagModel, "legacy_dag")
        assert restored.is_stale is False
        assert restored.bundle_name == "configured-bundle"
        assert restored.relative_fileloc == "legacy.py"


@pytest.fixture
def dynamic_bundle_config(tmp_path):
    config_file = tmp_path / "bundles.json"
    config_file.write_text(json.dumps(BASIC_BUNDLE_CONFIG))
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): None,
            ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
            ("dag_processor", "bundle_refresh_check_interval"): "5",
        }
    ):
        yield config_file


def _expire_bundle_config_snapshot():
    _get_bundle_config_source()._last_read = float("-inf")


@pytest.mark.parametrize(
    ("payload", "expected_names"),
    [
        (json.dumps(BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG), ["my-test-bundle", "second-bundle"]),
        (json.dumps(SECOND_BUNDLE_CONFIG), ["second-bundle"]),
        ("[]", []),
        ("invalid json", ["my-test-bundle"]),
    ],
)
@mock.patch.object(BasicBundle, "__init__", autospec=True, side_effect=RuntimeError("unavailable"))
def test_refresh_updates_existing_manager(mock_init, dynamic_bundle_config, payload, expected_names):
    manager = DagBundlesManager()
    assert manager.get_all_bundle_names() == ["my-test-bundle"]
    dynamic_bundle_config.write_text(payload)
    _expire_bundle_config_snapshot()
    assert manager.get_all_bundle_names() == ["my-test-bundle"]

    manager.refresh()

    assert manager.get_all_bundle_names() == expected_names
    assert DagBundlesManager.is_bundle_configured("my-test-bundle") == ("my-test-bundle" in expected_names)
    mock_init.assert_not_called()


@pytest.mark.parametrize(
    "payload",
    ["invalid json", "", " ", "null", "{}", "1", '[{"name":"incomplete"}]', None],
)
def test_command_reload_keeps_last_snapshot_on_failed_or_blank_read(dynamic_bundle_config, payload):
    assert get_configured_bundle_names() == {"my-test-bundle"}
    if payload is None:
        dynamic_bundle_config.unlink()
    else:
        dynamic_bundle_config.write_text(payload)
    _expire_bundle_config_snapshot()
    _get_bundle_config_source().refresh()
    assert set(DagBundlesManager().get_all_bundle_names()) == {"my-test-bundle"}
    assert get_configured_bundle_team_names() == {"my-test-bundle": None}


@pytest.mark.parametrize("change_existing", [False, True])
def test_invalid_classpath_reload_keeps_last_snapshot(dynamic_bundle_config, change_existing):
    assert get_configured_bundle_names() == {"my-test-bundle"}
    invalid = {
        "name": "my-test-bundle" if change_existing else "invalid-bundle",
        "classpath": "does.not.exist.Bundle",
        "kwargs": {},
    }
    dynamic_bundle_config.write_text(json.dumps([invalid]))
    _expire_bundle_config_snapshot()
    _get_bundle_config_source().refresh()
    assert set(DagBundlesManager().get_all_bundle_names()) == {"my-test-bundle"}


@pytest.mark.parametrize("restart", [False, True], ids=["corrected-list", "restart"])
def test_changed_bundle_rejects_whole_list_until_corrected_or_restarted(
    dynamic_bundle_config, caplog, restart
):
    dynamic_bundle_config.write_text(json.dumps(BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG))
    manager = DagBundlesManager()
    assert manager.get_all_bundle_names() == ["my-test-bundle", "second-bundle"]

    changed_bundle = {**BASIC_BUNDLE_CONFIG[0], "kwargs": {"refresh_interval": 2}}
    dynamic_bundle_config.write_text(json.dumps([*OTHER_BUNDLE_CONFIG, changed_bundle]))
    for _ in range(2):
        _expire_bundle_config_snapshot()
        manager.refresh()
        assert manager.get_all_bundle_names() == ["my-test-bundle", "second-bundle"]
        assert manager.get_bundle("my-test-bundle").refresh_interval == 1

    error = next(
        event["exc_info"][1]
        for event in caplog
        if event["event"] == "Could not reload Dag bundle configuration; keeping the last accepted list"
    )
    assert (
        "Configuration for bundle 'my-test-bundle' has changed. Rejecting the entire configuration list"
        in str(error)
    )

    if restart:
        _get_bundle_config_source.cache_clear()
        manager = DagBundlesManager()
    else:
        dynamic_bundle_config.write_text(json.dumps(BASIC_BUNDLE_CONFIG + OTHER_BUNDLE_CONFIG))
        _expire_bundle_config_snapshot()
        manager.refresh()

    assert manager.get_all_bundle_names() == ["my-test-bundle", "other-test-bundle"]
    assert manager.get_bundle("my-test-bundle").refresh_interval == (2 if restart else 1)


@mock.patch("airflow.dag_processing.bundles.manager.time.monotonic", autospec=True)
@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
def test_command_reads_shared_between_managers_and_rate_limited(
    mock_command, mock_clock, dynamic_bundle_config
):
    mock_command.reset_mock()
    mock_clock.return_value = 100.0
    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
    assert get_configured_bundle_names() == {"my-test-bundle"}
    DagBundlesManager()
    get_configured_bundle_team_names()
    assert mock_command.call_count == 1
    mock_clock.return_value = 104.0
    mock_command.return_value = json.dumps(SECOND_BUNDLE_CONFIG)
    assert get_configured_bundle_names() == {"my-test-bundle"}
    DagBundlesManager()
    assert mock_command.call_count == 1
    mock_clock.return_value = 105.0
    assert set(DagBundlesManager()._bundle_config) == {"my-test-bundle"}
    assert mock_command.call_count == 1
    assert get_configured_bundle_names() == {"second-bundle"}
    assert mock_command.call_count == 2


@mock.patch("airflow.configuration.AirflowConfigParser._get_config_value_from_secret_backend", autospec=True)
@pytest.mark.parametrize("unavailable", [None, "", " "])
def test_secret_reload_does_not_fall_back_to_default_bundle(mock_secret, unavailable):
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): None,
            ("dag_processor", "dag_bundle_config_list_secret"): "bundles/config",
        }
    ):
        mock_secret.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
        assert get_configured_bundle_names() == {"my-test-bundle"}
        mock_secret.return_value = unavailable
        _expire_bundle_config_snapshot()
        _get_bundle_config_source().refresh()
        assert set(DagBundlesManager().get_all_bundle_names()) == {"my-test-bundle"}
        mock_secret.return_value = json.dumps(SECOND_BUNDLE_CONFIG)
        _expire_bundle_config_snapshot()
        assert get_configured_bundle_names() == {"second-bundle"}


@mock.patch("airflow.configuration.AirflowConfigParser._get_config_value_from_secret_backend", autospec=True)
@pytest.mark.parametrize("source_kind", ["cmd", "secret"])
@pytest.mark.parametrize("load_examples", [False, True])
def test_dynamic_list_can_remove_and_restore_all_bundles(
    mock_secret, dynamic_bundle_config, source_kind, load_examples
):
    with conf_vars(
        {
            ("core", "load_examples"): str(load_examples),
            ("dag_processor", "dag_bundle_config_list_cmd"): (
                f"cat {dynamic_bundle_config}" if source_kind == "cmd" else None
            ),
            ("dag_processor", "dag_bundle_config_list_secret"): (
                "bundles/config" if source_kind == "secret" else None
            ),
        }
    ):
        mock_secret.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
        assert "my-test-bundle" in get_configured_bundle_names()

        dynamic_bundle_config.write_text("[]")
        mock_secret.return_value = "[]"
        _expire_bundle_config_snapshot()
        _get_bundle_config_source().refresh()
        assert DagBundlesManager().get_all_bundle_names() == []
        assert get_configured_bundle_team_names() == {}

        _get_bundle_config_source.cache_clear()
        assert DagBundlesManager().get_all_bundle_names() == []

        dynamic_bundle_config.write_text(json.dumps(BASIC_BUNDLE_CONFIG))
        mock_secret.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
        _expire_bundle_config_snapshot()
        assert "my-test-bundle" in get_configured_bundle_names()


@mock.patch("airflow.configuration.AirflowConfigParser._get_config_value_from_secret_backend", autospec=True)
@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
@pytest.mark.parametrize("source_kind", ["cmd", "secret"])
@pytest.mark.parametrize("source_location", ["environment", "config"])
def test_dynamic_source_preserves_command_and_secret_values(
    mock_command, mock_secret, monkeypatch, source_kind, source_location
):
    value = (
        "fetch '$BUNDLE_CONFIG_ROOT/~/bundles'" if source_kind == "cmd" else "$BUNDLE_CONFIG_ROOT/~/bundles"
    )
    monkeypatch.setenv("BUNDLE_CONFIG_ROOT", "/expanded")
    mock_command.return_value = mock_secret.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): None,
            ("dag_processor", "dag_bundle_config_list_cmd"): None,
            ("dag_processor", "dag_bundle_config_list_secret"): None,
            ("dag_processor", "bundle_refresh_check_interval"): "5",
        }
    ):
        if source_location == "environment":
            monkeypatch.setenv(f"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST_{source_kind.upper()}", value)
        else:
            conf.set("dag_processor", f"dag_bundle_config_list_{source_kind}", value)
        assert get_configured_bundle_names() == {"my-test-bundle"}
    if source_kind == "cmd":
        mock_command.assert_called_once_with(value, redact=True)
        mock_secret.assert_not_called()
    else:
        mock_secret.assert_called_once_with(conf, value)
        mock_command.assert_not_called()


@mock.patch("airflow.configuration.AirflowConfigParser._get_config_value_from_secret_backend", autospec=True)
@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
def test_literal_configuration_does_not_reload(mock_command, mock_secret):
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG),
        }
    ):
        source = _get_bundle_config_source()
        assert source.lifecycle_class is _StaticBundleLifecycle
        assert source.parse_context("my-test-bundle") is None
        manager = DagBundlesManager()
        assert manager.get_bundle_parse_context("my-test-bundle") is None
        assert get_configured_bundle_names() == {"my-test-bundle"}
        conf.set("dag_processor", "dag_bundle_config_list", json.dumps(SECOND_BUNDLE_CONFIG))
        _expire_bundle_config_snapshot()
        manager.refresh()
        assert set(DagBundlesManager().get_all_bundle_names()) == {"my-test-bundle"}
        assert manager.get_all_bundle_names() == ["my-test-bundle"]
        assert [bundle.name for bundle in manager.get_all_dag_bundles()] == ["my-test-bundle"]
        assert manager.get_bundle("my-test-bundle").name == "my-test-bundle"
        with pytest.raises(ValueError, match="Requested bundle 'second-bundle' is not configured"):
            manager.get_bundle("second-bundle")
    mock_command.assert_not_called()
    mock_secret.assert_not_called()


@pytest.mark.parametrize("literal_location", ["environment", "config"])
def test_literal_config_takes_precedence_over_command(dynamic_bundle_config, monkeypatch, literal_location):
    if literal_location == "environment":
        monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", json.dumps(SECOND_BUNDLE_CONFIG))
    else:
        conf.set("dag_processor", "dag_bundle_config_list", json.dumps(SECOND_BUNDLE_CONFIG))
    assert get_configured_bundle_names() == {"second-bundle"}


@pytest.mark.db_test
@mock.patch.object(DagBundlesManager, "get_bundle", autospec=True)
def test_sync_existing_bundle_skips_construction_and_preserves_template(mock_get_bundle, clear_db, session):
    existing = DagBundleModel(name="my-test-bundle")
    existing.signed_url_template = "previous-template"
    existing.template_params = {"subdir": "dags"}
    session.add(existing)
    session.flush()
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG),
        }
    ):
        manager = DagBundlesManager()
        manager.sync_bundles_to_db(bundle_instances={}, session=session)
    mock_get_bundle.assert_not_called()
    session.flush()
    assert existing.active is True
    assert existing.signed_url_template == "previous-template"
    assert existing.template_params == {"subdir": "dags"}


@pytest.mark.db_test
@pytest.mark.parametrize("constructed", [False, True])
def test_periodic_sync_stores_a_new_bundle_whether_or_not_constructed(clear_db, session, constructed):
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG),
        }
    ):
        manager = DagBundlesManager()
        instances = {"my-test-bundle": manager.get_bundle("my-test-bundle")} if constructed else {}
        manager.sync_bundles_to_db(bundle_instances=instances, session=session)
    session.flush()
    assert session.get(DagBundleModel, "my-test-bundle").active is True


@pytest.mark.db_test
@mock.patch.object(DagBundlesManager, "get_bundle", autospec=True, side_effect=RuntimeError("unavailable"))
def test_sync_load_failure_keeps_existing_bundle_active(mock_get_bundle, clear_db, session):
    existing = DagBundleModel(name="my-test-bundle")
    existing.signed_url_template = "previous-template"
    session.add(existing)
    session.flush()
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG),
        }
    ):
        DagBundlesManager().sync_bundles_to_db(session=session)
    assert existing.active is True
    assert existing.signed_url_template == "previous-template"


@pytest.mark.parametrize("payload", ["null", "{}", "", "invalid JSON"])
def test_dynamic_startup_requires_valid_list(dynamic_bundle_config, payload):
    dynamic_bundle_config.write_text(payload)
    with pytest.raises(AirflowConfigException):
        DagBundlesManager()


@pytest.mark.db_test
@mock.patch("airflow.dag_processing.bundles.manager.ProvidersManager", autospec=True)
def test_reloaded_bundle_teams_exclude_example_bundles(
    mock_providers_manager, dynamic_bundle_config, clear_db
):
    mock_providers_manager.return_value.providers = {"apache-airflow-providers-demo": mock.ANY}
    with create_session() as session:
        session.add_all(
            DagBundleModel(name=name)
            for name in ("my-test-bundle", "example_dags", "apache-airflow-providers-demo-example-dags")
        )
    with conf_vars({("core", "load_examples"): "True"}):
        assert _get_bundle_config_source().get_bundle_teams() == {"my-test-bundle": None}


@pytest.mark.db_test
@pytest.mark.parametrize("bundle_count", [1, 8])
def test_periodic_sync_batches_bundle_team_queries(clear_db, session, bundle_count):
    configs = []
    for index in range(bundle_count):
        name = f"query-count-bundle-{index}"
        team = Team(name=f"query-count-team-{index}")
        bundle = DagBundleModel(name=name)
        bundle.teams = [team]
        session.add_all([team, bundle])
        configs.append({**BASIC_BUNDLE_CONFIG[0], "name": name, "team_name": team.name})
    session.flush()
    session.expire_all()
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("core", "multi_team"): "True",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(configs),
        }
    ):
        manager = DagBundlesManager()
        with assert_queries_count(4, session=session):
            manager.sync_bundles_to_db(bundle_instances={}, session=session)


@pytest.mark.db_test
@conf_vars({("dag_processor", "dag_bundle_config_list"): "[]"})
def test_periodic_removal_deactivates_bundle_with_null_activity(clear_db, session):
    session.execute(DagBundleModel.__table__.insert().values(name="removed", active=None))

    assert DagBundlesManager().sync_bundles_to_db(bundle_instances={}, session=session)
    session.flush()
    assert session.get(DagBundleModel, "removed").active is False


@pytest.mark.db_test
@conf_vars({("core", "load_examples"): "False"})
def test_periodic_removal_cleans_errors_in_committed_pages(clear_db_with_import_errors):
    active = BASIC_BUNDLE_CONFIG[0]["name"]
    with create_session() as session:
        session.add_all(DagBundleModel(name=name) for name in (active, "removed", "restored"))
        session.add_all(
            ParseImportError(bundle_name=name, filename="dag.py", stacktrace="error")
            for name in ("restored", active, "removed", "removed")
        )
    with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(BASIC_BUNDLE_CONFIG)}):
        manager = DagBundlesManager()
        assert manager.sync_bundles_to_db(bundle_instances={})
        assert not manager.sync_bundles_to_db(bundle_instances={})

    clear_batch = _ReloadingBundleLifecycle._clear_inactive_import_error_batch
    cursor = clear_batch(None, batch_size=2)
    assert cursor is not None
    with create_session() as session:
        assert session.scalars(select(ParseImportError.bundle_name).order_by(ParseImportError.id)).all() == [
            "restored",
            active,
        ]
        session.get(DagBundleModel, "restored").active = True
    cursor = clear_batch(cursor, batch_size=2)
    assert cursor is not None
    assert clear_batch(cursor, batch_size=2) is None
    with create_session() as session:
        assert set(session.scalars(select(ParseImportError.bundle_name))) == {active, "restored"}


@mock.patch.object(_ReloadingBundleLifecycle, "_clear_inactive_import_error_batch", autospec=True)
def test_removal_starts_one_cleanup_pass_and_retries_interrupted_pages(clear):
    processor = mock.create_autospec(DagFileProcessorManager, instance=True)
    processor._reconcile_bundles.side_effect = [False, True, True, False, False, False]
    clear.side_effect = [10, RuntimeError("database unavailable"), None, None]
    lifecycle = _ReloadingBundleLifecycle(processor)
    for _ in range(6):
        lifecycle.reconcile({})
    assert clear.call_args_list == [mock.call(None), mock.call(10), mock.call(10), mock.call(None)]


@pytest.mark.parametrize(
    ("lifecycle_class", "reconciled"),
    [(_ReloadingBundleLifecycle, True), (_StaticBundleLifecycle, False)],
    ids=["reloading", "static"],
)
def test_lifecycle_reconciles_only_when_reloading(lifecycle_class, reconciled):
    processor = mock.create_autospec(DagFileProcessorManager, instance=True)
    processor._reconcile_bundles.return_value = False
    lifecycle = lifecycle_class(processor)

    lifecycle.reconcile(mock.sentinel.known_files)

    assert processor._reconcile_bundles.mock_calls == (
        [mock.call(mock.sentinel.known_files)] if reconciled else []
    )


@pytest.mark.parametrize(
    ("lifecycle_class", "api_client", "scoped"),
    [
        (_ReloadingBundleLifecycle, None, True),
        (_StaticBundleLifecycle, None, False),
        (_StaticBundleLifecycle, mock.sentinel.api_client, True),
    ],
    ids=["reloading", "static", "static-http"],
)
@mock.patch("airflow.dag_processing.bundles.manager.BundleUsageTrackingManager", autospec=True)
def test_lifecycle_removes_stale_versions_of_loaded_bundles_when_scoped(
    tracking_manager, lifecycle_class, api_client, scoped
):
    versioned = mock.create_autospec(BaseDagBundle, instance=True, supports_versioning=True)
    versioned.name = "versioned"
    plain = mock.create_autospec(BaseDagBundle, instance=True, supports_versioning=False)
    processor = mock.create_autospec(DagFileProcessorManager, instance=True)
    processor.api_client = api_client
    processor._dag_bundles = [versioned, plain]

    lifecycle_class(processor).remove_stale_bundle_versions()

    tracking = tracking_manager.return_value
    if scoped:
        tracking.remove_stale_bundle_versions_for_bundle.assert_called_once_with("versioned")
        tracking.remove_stale_bundle_versions.assert_not_called()
    else:
        tracking.remove_stale_bundle_versions.assert_called_once_with()
        tracking.remove_stale_bundle_versions_for_bundle.assert_not_called()


@pytest.mark.parametrize("command_failed", [False, True], ids=["invalid-entry", "command-error"])
@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
def test_reload_error_does_not_log_sensitive_config(
    mock_command, dynamic_bundle_config, caplog, command_failed
):
    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
    manager = DagBundlesManager()
    value = "fake-reload-credential"
    if command_failed:
        failing = f"sh -c 'echo {value}; echo {value} >&2; exit 3'"
        mock_command.side_effect = lambda command, **kwargs: run_command(failing, **kwargs)
    else:
        mock_command.return_value = json.dumps([{"name": "broken", "kwargs": {"password": value}}])
    _expire_bundle_config_snapshot()
    manager.refresh()

    assert list(manager.get_all_bundle_names()) == [BASIC_BUNDLE_CONFIG[0]["name"]]
    error = next(
        event["exc_info"][1]
        for event in caplog
        if event["event"] == "Could not reload Dag bundle configuration; keeping the last accepted list"
    )
    logged = "".join(format_exception(error))
    assert value not in logged
    if command_failed:
        assert "The configured command exited with status 3" in logged


@pytest.mark.parametrize("poll_due", [False, True])
def test_refresh_rejects_cached_candidate_that_changes_adopted_bundle(dynamic_bundle_config, poll_due):
    adopted = DagBundlesManager()
    dynamic_bundle_config.write_text("[]")
    _expire_bundle_config_snapshot()
    _get_bundle_config_source().refresh()
    observer = DagBundlesManager()
    assert list(observer.get_all_bundle_names()) == []

    changed = {**BASIC_BUNDLE_CONFIG[0], "kwargs": {"refresh_interval": 2}}
    dynamic_bundle_config.write_text(json.dumps([changed, *SECOND_BUNDLE_CONFIG]))
    _expire_bundle_config_snapshot()
    observer.refresh()
    assert observer.get_bundle(changed["name"]).refresh_interval == 2
    if poll_due:
        _expire_bundle_config_snapshot()
    adopted.refresh()

    assert list(adopted.get_all_bundle_names()) == [changed["name"]]
    assert adopted.get_bundle(changed["name"]).refresh_interval == 1


@pytest.mark.parametrize("multi_team", [False, True])
@pytest.mark.parametrize("lookup", [get_configured_bundle_names, get_configured_bundle_team_names])
@mock.patch(
    "airflow.dag_processing.bundles.manager.import_string",
    autospec=True,
    side_effect=ImportError("Bundle class is not installed"),
)
def test_metadata_refresh_does_not_require_bundle_classes(
    mock_import, dynamic_bundle_config, lookup, multi_team
):
    with conf_vars({("core", "multi_team"): str(multi_team)}):
        assert "my-test-bundle" in lookup()
        config = {**SECOND_BUNDLE_CONFIG[0], "classpath": "not.installed.Bundle", "team_name": "team-b"}
        dynamic_bundle_config.write_text(json.dumps([config]))
        _expire_bundle_config_snapshot()

        assert "second-bundle" in lookup()
        assert DagBundlesManager.is_bundle_configured("second-bundle")
        assert get_configured_bundle_team_names() == {"second-bundle": "team-b"}
        mock_import.assert_not_called()

        assert _get_bundle_config_source().loadable().names == {"my-test-bundle"}


@mock.patch("airflow.dag_processing.bundles.manager.time.monotonic", autospec=True)
@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
@pytest.mark.parametrize("reuse_manager", [False, True])
def test_bundle_lookup_refreshes_distinct_missing_names_before_interval(
    mock_command, mock_clock, dynamic_bundle_config, reuse_manager
):
    mock_clock.return_value = 100.0
    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
    manager = DagBundlesManager()
    with pytest.raises(ValueError, match="Requested bundle 'missing' is not configured"):
        manager.get_bundle("missing")
    assert mock_command.call_count == 2

    mock_clock.return_value = 101.0
    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG)
    if not reuse_manager:
        manager = DagBundlesManager()
    assert manager.get_bundle("second-bundle").name == "second-bundle"
    assert mock_command.call_count == 3

    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG + OTHER_BUNDLE_CONFIG)
    assert manager.get_bundle("other-test-bundle").name == "other-test-bundle"
    assert mock_command.call_count == 4
    assert manager.get_bundle("my-test-bundle").name == "my-test-bundle"
    assert mock_command.call_count == 4


@pytest.mark.parametrize("remove_bundle", [False, True])
@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
def test_bundle_lookup_keeps_manager_configuration_until_refresh(
    mock_command, dynamic_bundle_config, remove_bundle
):
    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
    manager = DagBundlesManager()
    configs = [] if remove_bundle else BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG
    mock_command.return_value = json.dumps(configs)
    _expire_bundle_config_snapshot()
    fresh_manager = DagBundlesManager()
    fresh_manager.refresh()
    assert fresh_manager.get_all_bundle_names() == sorted(config["name"] for config in configs)
    mock_command.reset_mock()

    if remove_bundle:
        assert manager.get_bundle("my-test-bundle").name == "my-test-bundle"
        mock_command.assert_not_called()
        assert manager.get_all_bundle_names() == ["my-test-bundle"]
        manager.refresh()
        assert manager.get_all_bundle_names() == []
        with pytest.raises(ValueError, match="Requested bundle 'my-test-bundle' is not configured"):
            manager.get_bundle("my-test-bundle")
        mock_command.assert_called_once()
    else:
        assert manager.get_bundle("second-bundle").name == "second-bundle"
        mock_command.assert_not_called()


@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
@mock.patch("airflow.dag_processing.bundles.manager.time.monotonic", autospec=True)
@pytest.mark.parametrize(
    "payload",
    ["[]", "", "{invalid", json.dumps(BASIC_BUNDLE_CONFIG), OSError("Configuration source unavailable")],
)
@pytest.mark.parametrize("reuse_manager", [True, False])
def test_missing_bundle_lookup_limits_repeated_reads_for_each_name(
    mock_clock, mock_command, dynamic_bundle_config, payload, reuse_manager
):
    mock_clock.return_value = 100.0
    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
    manager = DagBundlesManager()
    if isinstance(payload, Exception):
        mock_command.side_effect = payload
    else:
        mock_command.return_value = payload
    mock_command.reset_mock()

    def lookup(name):
        with pytest.raises(ValueError, match=f"Requested bundle '{name}' is not configured"):
            (manager if reuse_manager else DagBundlesManager()).get_bundle(name)

    for name in ("missing", "another-missing"):
        for _ in range(2):
            lookup(name)
    assert mock_command.call_count == 2
    assert manager.get_bundle("my-test-bundle").name == "my-test-bundle"
    assert mock_command.call_count == 2

    mock_clock.return_value = 104.9
    lookup("missing")
    assert mock_command.call_count == 2

    mock_clock.return_value = 105.0
    lookup("missing")
    assert mock_command.call_count == 3


@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
@mock.patch("airflow.dag_processing.bundles.manager.time.monotonic", autospec=True)
def test_missing_bundle_lookup_accepts_corrected_classpath(mock_clock, mock_command, dynamic_bundle_config):
    mock_clock.return_value = 100.0
    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
    manager = DagBundlesManager()
    invalid = {**SECOND_BUNDLE_CONFIG[0], "classpath": "does.not.exist.Bundle"}
    mock_command.return_value = json.dumps([*BASIC_BUNDLE_CONFIG, invalid])
    with pytest.raises(ValueError, match="Requested bundle 'second-bundle' is not configured"):
        manager.get_bundle("second-bundle")

    mock_clock.return_value = 105.0
    mock_command.return_value = json.dumps(BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG)
    assert manager.get_bundle("second-bundle").name == "second-bundle"


@mock.patch("airflow.configuration.AirflowConfigParser._get_config_value_from_secret_backend", autospec=True)
@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
@mock.patch("airflow.dag_processing.bundles.manager.time.monotonic", autospec=True)
@pytest.mark.parametrize("source_kind", ["cmd", "secret"])
@pytest.mark.parametrize("recovery", ["refreshed-snapshot", "expired-miss"])
@pytest.mark.parametrize("lookup", ["get_bundle", "parse_context"])
def test_missing_bundle_lookup_recovers(
    mock_clock, mock_command, mock_secret, dynamic_bundle_config, source_kind, recovery, lookup
):
    source_read = mock_command if source_kind == "cmd" else mock_secret
    with conf_vars(
        {
            ("dag_processor", "dag_bundle_config_list_cmd"): "read-bundles" if source_kind == "cmd" else None,
            ("dag_processor", "dag_bundle_config_list_secret"): "bundles/config"
            if source_kind == "secret"
            else None,
        }
    ):
        mock_clock.return_value = 100.0
        source_read.return_value = json.dumps(BASIC_BUNDLE_CONFIG)
        manager = DagBundlesManager()

        def do_lookup(current: DagBundlesManager, name: str):
            if lookup == "get_bundle":
                return current.get_bundle(name)
            return _get_bundle_config_source().parse_context(name)

        with pytest.raises(ValueError, match="Requested bundle 'second-bundle' is not configured"):
            do_lookup(manager, "second-bundle")
        assert source_read.call_count == 2

        mock_clock.return_value = 101.0
        source_read.return_value = json.dumps(BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG)
        if recovery == "refreshed-snapshot":
            _expire_bundle_config_snapshot()
            _get_bundle_config_source().refresh()
        else:
            mock_clock.return_value = 105.0

        for current in (manager, DagBundlesManager()):
            result = do_lookup(current, "second-bundle")
            if lookup == "get_bundle":
                assert result.name == "second-bundle"
            else:
                assert result == BundleParseContext()
        assert source_read.call_count == 3


@pytest.mark.db_test
@pytest.mark.parametrize(
    ("lookup_before_reconcile", "revert_before_correction"), [(False, False), (True, False), (True, True)]
)
@conf_vars({("core", "multi_team"): "True"})
@mock.patch.object(DagFileProcessorManager, "handle_removed_files", autospec=True)
def test_reconcile_rejects_missing_team_and_accepts_correction(
    mock_removed,
    dynamic_bundle_config,
    clear_db,
    testing_team,
    session,
    lookup_before_reconcile,
    revert_before_correction,
):
    processor = DagFileProcessorManager(max_runs=1)
    processor.prepare_bundles()
    retained = processor._dag_bundles[0]
    known_files = {retained.name: set()}
    config = {**SECOND_BUNDLE_CONFIG[0], "team_name": "reload-missing-team"}
    dynamic_bundle_config.write_text(json.dumps([config]))
    _expire_bundle_config_snapshot()

    if lookup_before_reconcile:
        processor._dag_bundle_manager.get_bundle("second-bundle")
    processor._reconcile_bundles(known_files=known_files)

    assert processor._dag_bundles == [retained]
    assert set(processor._dag_bundle_manager._bundle_config) == {retained.name}
    assert processor._dag_bundle_manager.get_bundle_parse_context(retained.name) == BundleParseContext()
    assert known_files == {retained.name: set()}
    mock_removed.assert_not_called()
    session.expire_all()
    assert session.get(DagBundleModel, retained.name).active is True
    assert session.get(DagBundleModel, "second-bundle") is None

    if revert_before_correction:
        dynamic_bundle_config.write_text(json.dumps(BASIC_BUNDLE_CONFIG))
        _expire_bundle_config_snapshot()
        processor._reconcile_bundles(known_files=known_files)
        assert _get_bundle_config_source().current().names == {retained.name}
        mock_removed.assert_not_called()

    config["team_name"] = testing_team.name
    dynamic_bundle_config.write_text(json.dumps([config]))
    _expire_bundle_config_snapshot()
    processor._reconcile_bundles(known_files=known_files)

    assert [bundle.name for bundle in processor._dag_bundles] == ["second-bundle"]
    assert known_files == {}
    mock_removed.assert_called_once_with(processor, known_files=known_files)
    session.expire_all()
    assert session.get(DagBundleModel, retained.name).active is False
    added = session.get(DagBundleModel, "second-bundle")
    assert added.active is True
    assert [owner.name for owner in added.teams] == [testing_team.name]


@pytest.mark.db_test
@pytest.mark.parametrize("retry_sync_fails", [False, True])
@pytest.mark.parametrize("existing_template", [None, "previous-template"])
@pytest.mark.parametrize("template", [None, "https://example.com/repo/{version}"])
@mock.patch.object(BasicBundle, "view_url_template", autospec=True)
def test_reconcile_retries_failed_template_update(
    mock_template, dynamic_bundle_config, clear_db, session, template, existing_template, retry_sync_fails
):
    mock_template.return_value = None
    processor = DagFileProcessorManager(max_runs=1)
    processor.prepare_bundles()
    if existing_template:
        existing = DagBundleModel(name="second-bundle")
        existing.active = False
        existing.signed_url_template = existing_template
        existing.template_params = {"subdir": "previous"}
        session.add(existing)
        session.commit()
    dynamic_bundle_config.write_text(json.dumps(BASIC_BUNDLE_CONFIG + SECOND_BUNDLE_CONFIG))
    _expire_bundle_config_snapshot()
    mock_template.side_effect = RuntimeError("template temporarily unavailable")
    processor._reconcile_bundles(known_files={})

    assert {bundle.name for bundle in processor._dag_bundles} == {"my-test-bundle", "second-bundle"}
    session.expire_all()
    added = session.get(DagBundleModel, "second-bundle")
    assert added.active is True
    assert added.signed_url_template == existing_template
    assert added.template_params == ({"subdir": "previous"} if existing_template else None)
    bundle_instance = next(bundle for bundle in processor._dag_bundles if bundle.name == "second-bundle")

    mock_template.side_effect = None
    mock_template.return_value = template
    mock_template.reset_mock()
    processor._force_refresh_bundles.clear()
    if retry_sync_fails:

        def fail_commit(session):
            raise RuntimeError("database temporarily unavailable")

        event.listen(type(session), "before_commit", fail_commit)
        try:
            processor._reconcile_bundles(known_files={})
        finally:
            event.remove(type(session), "before_commit", fail_commit)
        session.expire_all()
        added = session.get(DagBundleModel, "second-bundle")
        assert added.signed_url_template == existing_template
        assert added.template_params == ({"subdir": "previous"} if existing_template else None)
    processor._reconcile_bundles(known_files={})

    session.expire_all()
    added = session.get(DagBundleModel, "second-bundle")
    assert added.active is True
    assert added.template_params == {}
    assert added.render_url(version="v1") == (template.format(version="v1") if template else None)
    assert processor._force_refresh_bundles == set()
    assert mock_template.call_args_list == [mock.call(bundle_instance)] * (4 if retry_sync_fails else 2)
    mock_template.reset_mock()
    processor._reconcile_bundles(known_files={})
    mock_template.assert_not_called()


@pytest.mark.db_test
@pytest.mark.parametrize("failure", ["construction", "template"])
@mock.patch.object(BasicBundle, "view_url_template", autospec=True)
@mock.patch.object(DagBundlesManager, "get_bundle", autospec=True, side_effect=DagBundlesManager.get_bundle)
def test_reconcile_retries_startup_template_failure(
    mock_get_bundle, mock_template, dynamic_bundle_config, clear_db, session, failure
):
    get_bundle = mock_get_bundle.side_effect
    processor = DagFileProcessorManager(max_runs=1)
    if failure == "construction":
        mock_get_bundle.side_effect = RuntimeError("bundle temporarily unavailable")
    else:
        mock_template.side_effect = RuntimeError("template temporarily unavailable")
    processor.prepare_bundles()
    bundle_instance = processor._dag_bundles[0]

    mock_get_bundle.side_effect = get_bundle
    mock_template.side_effect = None
    mock_template.return_value = "https://example.com/repo/{version}"
    processor._reconcile_bundles(known_files={})

    session.expire_all()
    bundle = session.get(DagBundleModel, bundle_instance.name)
    assert bundle.active is True
    assert bundle.render_url(version="v1") == "https://example.com/repo/v1"
    assert processor._dag_bundles == [bundle_instance]
    mock_template.reset_mock()
    processor._reconcile_bundles(known_files={})
    mock_template.assert_not_called()


@pytest.mark.parametrize("bare_classpath", [False, True])
def test_dynamic_importers_use_accepted_configuration(dynamic_bundle_config, tmp_path, bare_classpath):
    manager = DagBundlesManager()
    sdk_registry = get_importer_registry("second-bundle")
    assert sdk_registry.get_importer("dag.custom") is None
    config = {
        "name": "second-bundle",
        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
        "kwargs": {"path": str(tmp_path)},
        "importers": (
            ["airflow.sdk.importers.PythonDagImporter"]
            if bare_classpath
            else [{"classpath": "airflow.sdk.importers.PythonDagImporter", "extensions": [".custom"]}]
        ),
    }
    dynamic_bundle_config.write_text(json.dumps([*BASIC_BUNDLE_CONFIG, config]))
    _expire_bundle_config_snapshot()
    manager.refresh()
    assert "second-bundle" in manager.get_all_bundle_names()
    dynamic_bundle_config.write_text("[]")
    processor = DagFileProcessorManager(max_runs=1)
    processor.load_dag_bundles()
    bundle = next(bundle for bundle in processor._dag_bundles if bundle.name == "second-bundle")
    processor._find_files_in_bundle(bundle)
    registry = processor._get_importer_registry("second-bundle")
    assert isinstance(registry.get_importer("dag.py" if bare_classpath else "dag.custom"), PythonDagImporter)
    dynamic_bundle_config.write_text("invalid JSON")
    assert processor._get_importer_registry("second-bundle") is registry
    assert get_importer_registry("second-bundle") is sdk_registry


def test_bundle_configuration_preserves_importer_settings_without_validating_them(dynamic_bundle_config):
    config = {**BASIC_BUNDLE_CONFIG[0], "importers": {"invalid": "importer settings"}}
    dynamic_bundle_config.write_text(json.dumps([config]))
    manager = DagBundlesManager()
    assert manager.get_all_bundle_names() == ["my-test-bundle"]
    parse_context = manager.get_bundle_parse_context(config["name"])
    assert parse_context == BundleParseContext(importers=config["importers"])


@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
@pytest.mark.parametrize(
    "importers", [None, [], [{"classpath": "airflow.sdk.importers.PythonDagImporter", "kwargs": {}}]]
)
def test_parse_context_retains_accepted_data_without_refresh(mock_command, dynamic_bundle_config, importers):
    mock_command.return_value = json.dumps([{**BASIC_BUNDLE_CONFIG[0], "importers": importers}])
    manager = DagBundlesManager()
    mock_command.side_effect = OSError("configuration source unavailable")

    accepted_context = manager.get_bundle_parse_context("my-test-bundle")
    assert accepted_context == BundleParseContext(importers=importers)
    assert accepted_context is not None
    accepted_importers = accepted_context.importers
    if isinstance(accepted_importers, list):
        if accepted_importers:
            accepted_importers[0]["kwargs"]["changed_by_caller"] = True
        accepted_importers.append({"classpath": "changed.by.caller"})
    assert manager.get_bundle_parse_context("my-test-bundle") == BundleParseContext(importers=importers)
    mock_command.assert_called_once()
    with pytest.raises(ValueError, match="Requested bundle 'missing' is not configured"):
        manager.get_bundle_parse_context("missing")
    mock_command.assert_called_once()


@mock.patch("airflow._shared.configuration.parser.run_command", autospec=True)
def test_reloading_source_parse_context_without_manager(mock_command, dynamic_bundle_config):
    importers = [{"classpath": "airflow.sdk.importers.PythonDagImporter", "kwargs": {}}]
    mock_command.return_value = json.dumps([{**BASIC_BUNDLE_CONFIG[0], "importers": importers}])
    source = _get_bundle_config_source()
    assert source.lifecycle_class is _ReloadingBundleLifecycle

    context = source.parse_context("my-test-bundle")
    assert context == BundleParseContext(importers=importers)
    mock_command.assert_called_once()

    mock_command.return_value = json.dumps(
        [{**BASIC_BUNDLE_CONFIG[0], "importers": importers}, *SECOND_BUNDLE_CONFIG]
    )
    assert source.parse_context("second-bundle") == BundleParseContext()
    assert mock_command.call_count == 2

    with pytest.raises(ValueError, match="Requested bundle 'missing' is not configured"):
        source.parse_context("missing")
    assert mock_command.call_count == 3
