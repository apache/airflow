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

import copy
import os
import re
import subprocess
import sys
import textwrap
import warnings
from collections.abc import Callable
from io import StringIO
from unittest import mock
from unittest.mock import patch

import pytest

from airflow.configuration import (
    SECRET_KEY,
    AirflowConfigException,
    AirflowConfigParser,
    ConfigModifications,
    conf,
    ensure_secrets_loaded,
    expand_env_var,
    get_airflow_config,
    get_airflow_home,
    get_all_expansion_variables,
    initialize_secrets_backends,
    run_command,
    write_default_airflow_configuration_if_needed,
)
from airflow.providers_manager import ProvidersManager
from airflow.sdk.execution_time.secrets import DEFAULT_SECRETS_SEARCH_PATH_WORKERS

from tests_common.test_utils.config import (
    CFG_FALLBACK_CONFIG_OPTIONS,
    PROVIDER_METADATA_CONFIG_OPTIONS,
    PROVIDER_METADATA_OVERRIDES_CFG_FALLBACK,
    conf_vars,
    create_fresh_airflow_config,
)
from tests_common.test_utils.fake_secrets_backend import (
    FAKE_BACKEND_PATH,
    FAKE_CONFIG_BACKEND_PATH,
    FAKE_UNREACHABLE_BACKEND_PATH,
)
from tests_common.test_utils.markers import skip_if_force_lowest_dependencies_marker
from tests_common.test_utils.reset_warning_registry import reset_warning_registry
from unit.utils.test_config import (
    remove_all_configurations,
    set_deprecated_options,
    set_sensitive_config_values,
    use_config,
)

HOME_DIR = os.path.expanduser("~")

# The conf has been updated with deactivate_stale_dags_interval to test the
# functionality of deprecated options support.
conf.deprecated_options[("scheduler", "parsing_cleanup_interval")] = (
    "scheduler",
    "deactivate_stale_dags_interval",
    "2.5.0",
)
# Invalidate cached properties that depend on deprecated_options, since they may have been
# computed during airflow initialization before the entries above were added.
conf.invalidate_cache()


@pytest.fixture(scope="module", autouse=True)
def restore_env():
    with mock.patch.dict("os.environ"):
        yield


@pytest.fixture(scope="module", autouse=True)
def restore_providers_manager_configuration():
    yield
    ProvidersManager().initialize_providers_configuration()


def parameterized_config(template) -> str:
    """
    Generates configuration from provided template & variables defined in current scope.

    :param template: a config content templated with {{variables}}
    """
    all_vars = get_all_expansion_variables()
    return template.format(**all_vars)


@mock.patch.dict(
    "os.environ",
    {
        "AIRFLOW__TESTSECTION__TESTKEY": "testvalue",
        "AIRFLOW__CORE__FERNET_KEY": "testvalue",
        "AIRFLOW__TESTSECTION__TESTPERCENT": "with%percent",
        "AIRFLOW__TESTCMDENV__ITSACOMMAND_CMD": 'echo -n "OK"',
        "AIRFLOW__TESTCMDENV__NOTACOMMAND_CMD": 'echo -n "NOT OK"',
        # also set minimum conf values required to pass validation
        "AIRFLOW__SCHEDULER__MAX_TIS_PER_QUERY": "16",
        "AIRFLOW__CORE__PARALLELISM": "32",
    },
)
class TestConf:
    def test_airflow_home_default(self):
        with mock.patch.dict("os.environ"):
            if "AIRFLOW_HOME" in os.environ:
                del os.environ["AIRFLOW_HOME"]
            assert get_airflow_home() == expand_env_var("~/airflow")

    def test_airflow_home_override(self):
        with mock.patch.dict("os.environ", AIRFLOW_HOME="/path/to/airflow"):
            assert get_airflow_home() == "/path/to/airflow"

    def test_airflow_config_default(self):
        with mock.patch.dict("os.environ"):
            if "AIRFLOW_CONFIG" in os.environ:
                del os.environ["AIRFLOW_CONFIG"]
            assert get_airflow_config("/home/airflow") == expand_env_var("/home/airflow/airflow.cfg")

    def test_airflow_config_override(self):
        with mock.patch.dict("os.environ", AIRFLOW_CONFIG="/path/to/airflow/airflow.cfg"):
            assert get_airflow_config("/home//airflow") == "/path/to/airflow/airflow.cfg"

    @conf_vars({("core", "percent"): "with%%inside"})
    def test_case_sensitivity(self):
        # section and key are case insensitive for get method
        # note: this is not the case for as_dict method
        assert conf.get("core", "percent") == "with%inside"
        assert conf.get("core", "PERCENT") == "with%inside"
        assert conf.get("CORE", "PERCENT") == "with%inside"

    @conf_vars({("core", "key"): "test_value"})
    def test_set_and_get_with_upper_case(self):
        # both get and set should be case insensitive
        assert conf.get("Core", "Key") == "test_value"
        conf.set("Core", "Key", "new_test_value")
        assert conf.get("Core", "Key") == "new_test_value"

    def test_config_as_dict(self):
        """
        Test that getting config as dict works even if
        environment has non-legal env vars
        """
        with mock.patch.dict("os.environ"):
            os.environ["AIRFLOW__VAR__broken"] = "not_ok"
            asdict = conf.as_dict(raw=True, display_sensitive=True)
        assert asdict.get("VAR") is None
        assert asdict["testsection"]["testkey"] == "testvalue"

    def test_env_var_config(self):
        opt = conf.get("testsection", "testkey")
        assert opt == "testvalue"

        opt = conf.get("testsection", "testpercent")
        assert opt == "with%percent"

        assert conf.has_option("testsection", "testkey")

    def test_env_team(self):
        with patch(
            "os.environ",
            {
                "AIRFLOW__CELERY__RESULT_BACKEND": "FOO",
                "AIRFLOW__UNIT_TEST_TEAM___CELERY__RESULT_BACKEND": "BAR",
            },
        ):
            assert conf.get("celery", "result_backend") == "FOO"
            assert conf.get("celery", "result_backend", team_name="unit_test_team") == "BAR"

    def test_team_config_file(self):
        """Test team_name parameter with config file sections, following test_env_team pattern."""
        test_config = textwrap.dedent(
            """
            [celery]
            result_backend = FOO

            [unit_test_team=celery]
            result_backend = BAR
            """
        )

        test_conf = AirflowConfigParser()
        test_conf.read_string(test_config)

        # To prevent the real environment variables from overriding the config
        with patch("os.environ", {}):
            assert test_conf.get("celery", "result_backend") == "FOO"
            assert test_conf.get("celery", "result_backend", team_name="unit_test_team") == "BAR"

    def test_getsection_with_team_name(self):
        """Test getsection with team_name parameter."""
        test_config = textwrap.dedent(
            """
            [celery]
            result_backend = FOO
            worker_concurrency = 16

            [unit_test_team=celery]
            result_backend = BAR
            worker_concurrency = 32
            """
        )

        test_conf = AirflowConfigParser()
        test_conf.read_string(test_config)

        # To prevent the real environment variables from overriding the config
        with patch("os.environ", {}):
            default_section = test_conf.getsection("celery")
            assert default_section["result_backend"] == "FOO"
            assert default_section["worker_concurrency"] == 16

            team_section = test_conf.getsection("celery", team_name="unit_test_team")
            assert team_section["result_backend"] == "BAR"
            assert team_section["worker_concurrency"] == 32

    def test_getsection_with_team_name_env_var(self):
        """Test getsection with team_name parameter respects environment variables."""
        test_config = textwrap.dedent(
            """
            [celery]
            result_backend = FOO

            [unit_test_team=celery]
            result_backend = BAR
            """
        )

        test_conf = AirflowConfigParser()
        test_conf.read_string(test_config)

        with patch(
            "os.environ",
            {
                "AIRFLOW__CELERY__WORKER_CONCURRENCY": "99",
                "AIRFLOW__UNIT_TEST_TEAM___CELERY__WORKER_CONCURRENCY": "88",
            },
        ):
            default_section = test_conf.getsection("celery")
            # TODO: here and below, should we also assert the expected result_backend? To ensure the values were merged together? Do we even expect that?
            assert default_section["worker_concurrency"] == 99
            assert default_section["result_backend"] == "FOO"

            team_section = test_conf.getsection("celery", team_name="unit_test_team")
            assert team_section["worker_concurrency"] == 88
            assert team_section["result_backend"] == "BAR"

    def test_has_option_with_team_name(self):
        """Test has_option with team_name parameter."""
        test_config = textwrap.dedent(
            """
            [celery]
            result_backend = FOO

            [unit_test_team=celery]
            result_backend = BAR
            team_specific_option = VALUE
            """
        )

        test_conf = AirflowConfigParser()
        test_conf.read_string(test_config)

        # To prevent the real environment variables from overriding the config
        with patch("os.environ", {}):
            assert test_conf.has_option("celery", "result_backend")
            assert test_conf.has_option("celery", "result_backend", team_name="unit_test_team")

            # team_specific_option only exists in team config
            assert not test_conf.has_option("celery", "team_specific_option")
            assert test_conf.has_option("celery", "team_specific_option", team_name="unit_test_team")

    def test_has_option_with_team_name_env_var(self):
        """Test has_option with team_name parameter respects environment variables."""
        test_conf = AirflowConfigParser()

        with patch(
            "os.environ",
            {
                "AIRFLOW__CELERY__ENV_OPTION": "default_value",
                "AIRFLOW__UNIT_TEST_TEAM___CELERY__ENV_OPTION": "team_value",
            },
        ):
            # Without team_name, should find the default env var
            assert test_conf.has_option("celery", "env_option")

            # With team_name, should find the team-specific env var
            assert test_conf.has_option("celery", "env_option", team_name="unit_test_team")

    @conf_vars({("core", "percent"): "with%%inside"})
    def test_conf_as_dict(self):
        cfg_dict = conf.as_dict()

        # test that configs are picked up
        assert cfg_dict["core"]["unit_test_mode"] == "True"
        assert cfg_dict["core"]["percent"] == "with%inside"

        # test env vars
        assert cfg_dict["testsection"]["testkey"] == "testvalue"

    def test_conf_as_dict_source(self):
        # test display_source
        cfg_dict = conf.as_dict(display_source=True)
        assert cfg_dict["core"]["load_examples"][1] == "airflow.cfg"
        assert cfg_dict["testsection"]["testkey"] == ("testvalue", "env var")
        assert cfg_dict["core"]["fernet_key"] == ("< hidden >", "env var")

    def test_conf_as_dict_sensitive(self):
        # test display_sensitive
        cfg_dict = conf.as_dict(display_sensitive=True)
        assert cfg_dict["testsection"]["testkey"] == "testvalue"
        assert cfg_dict["testsection"]["testpercent"] == "with%percent"

        # test display_source and display_sensitive
        cfg_dict = conf.as_dict(display_sensitive=True, display_source=True)
        assert cfg_dict["testsection"]["testkey"] == ("testvalue", "env var")

    @conf_vars({("core", "percent"): "with%%inside"})
    def test_conf_as_dict_raw(self):
        # test display_sensitive
        cfg_dict = conf.as_dict(raw=True, display_sensitive=True)
        assert cfg_dict["testsection"]["testkey"] == "testvalue"

        # Values with '%' in them should be escaped
        assert cfg_dict["testsection"]["testpercent"] == "with%%percent"
        assert cfg_dict["core"]["percent"] == "with%%inside"

    def test_conf_as_dict_exclude_env(self):
        # test display_sensitive
        cfg_dict = conf.as_dict(include_env=False, display_sensitive=True)

        # Since testsection is only created from env vars, it shouldn't be
        # present at all if we don't ask for env vars to be included.
        assert "testsection" not in cfg_dict

    def test_command_precedence(self):
        test_config = textwrap.dedent(
            """
            [test]
            key1 = hello
            key2_cmd = printf cmd_result
            key3 = airflow
            key4_cmd = printf key4_result
            """
        )
        test_config_default = textwrap.dedent(
            """
            [test]
            key1 = awesome
            key2 = airflow

            [another]
            key6 = value6
            """
        )

        test_conf = AirflowConfigParser(default_config=parameterized_config(test_config_default))
        test_conf.read_string(test_config)
        test_conf.sensitive_config_values = test_conf.sensitive_config_values | {
            ("test", "key2"),
            ("test", "key4"),
        }
        assert test_conf.get("test", "key1") == "hello"
        assert test_conf.get("test", "key2") == "cmd_result"
        assert test_conf.get("test", "key3") == "airflow"
        assert test_conf.get("test", "key4") == "key4_result"
        assert test_conf.get("another", "key6") == "value6"

        assert test_conf.get("test", "key1", fallback="fb") == "hello"
        assert test_conf.get("another", "key6", fallback="fb") == "value6"
        assert test_conf.get("another", "key7", fallback="fb") == "fb"
        assert test_conf.getboolean("another", "key8_boolean", fallback="True") is True
        assert test_conf.getint("another", "key8_int", fallback="10") == 10
        assert test_conf.getfloat("another", "key8_float", fallback="1") == 1.0

        assert test_conf.has_option("test", "key1")
        assert test_conf.has_option("test", "key2")
        assert test_conf.has_option("test", "key3")
        assert test_conf.has_option("test", "key4")
        assert not test_conf.has_option("test", "key5")
        assert test_conf.has_option("another", "key6")

        cfg_dict = test_conf.as_dict(display_sensitive=True)
        assert cfg_dict["test"]["key2"] == "cmd_result"
        assert "key2_cmd" not in cfg_dict["test"]

        # If we exclude _cmds then we should still see the commands to run, not
        # their values
        cfg_dict = test_conf.as_dict(include_cmds=False, display_sensitive=True)
        assert "key4" not in cfg_dict["test"]
        assert cfg_dict["test"]["key4_cmd"] == "printf key4_result"

    def test_can_read_dot_section(self):
        test_config = textwrap.dedent(
            """
            [test.abc]
            key1 = true
            """
        )
        test_conf = AirflowConfigParser()
        test_conf.read_string(test_config)
        section = "test.abc"
        key = "key1"
        assert test_conf.getboolean(section, key) is True

        with mock.patch.dict(
            "os.environ",
            {
                "AIRFLOW__TEST_ABC__KEY1": "false",  # note that the '.' is converted to '_'
            },
        ):
            assert test_conf.getboolean(section, key) is False

    @conf_vars(
        {
            ("secrets", "backend"): FAKE_CONFIG_BACKEND_PATH,
            ("secrets", "backend_kwargs"): (
                '{"config_values": {"sql_alchemy_conn": "sqlite:////Users/airflow/airflow/airflow.db"}}'
            ),
        }
    )
    def test_config_from_secret_backend(self):
        """Get Config Value from a Secret Backend"""
        test_config = textwrap.dedent(
            """
            [test]
            sql_alchemy_conn_secret = sql_alchemy_conn
            """
        )
        test_config_default = textwrap.dedent(
            """
            [test]
            sql_alchemy_conn = airflow
            """
        )

        test_conf = AirflowConfigParser(default_config=parameterized_config(test_config_default))
        test_conf.read_string(test_config)
        test_conf.sensitive_config_values = test_conf.sensitive_config_values | {
            ("test", "sql_alchemy_conn"),
        }

        assert test_conf.get("test", "sql_alchemy_conn") == "sqlite:////Users/airflow/airflow/airflow.db"

    def test_hidding_of_sensitive_config_values(self):
        test_config = textwrap.dedent(
            """
            [test]
            sql_alchemy_conn_secret = sql_alchemy_conn
            """
        )
        test_config_default = textwrap.dedent(
            """
            [test]
            sql_alchemy_conn = airflow
            """
        )
        test_conf = AirflowConfigParser(default_config=parameterized_config(test_config_default))
        test_conf.read_string(test_config)
        test_conf.sensitive_config_values = test_conf.sensitive_config_values | {
            ("test", "sql_alchemy_conn"),
        }

        assert test_conf.get("test", "sql_alchemy_conn") == "airflow"
        # Hide sensitive fields
        asdict = test_conf.as_dict(display_sensitive=False)
        assert asdict["test"]["sql_alchemy_conn"] == "< hidden >"
        # If display_sensitive is false, then include_cmd, include_env,include_secrets must all be True
        # This ensures that cmd and secrets env are hidden at the appropriate method and no surprises
        with pytest.raises(
            ValueError,
            match="If display_sensitive is false, then include_env, include_cmds, include_secret must all be set as True",
        ):
            test_conf.as_dict(display_sensitive=False, include_cmds=False)
        # Test that one of include_cmds, include_env, include_secret can be false when display_sensitive
        # is True
        assert test_conf.as_dict(display_sensitive=True, include_cmds=False)

    @conf_vars({("secrets", "backend"): FAKE_UNREACHABLE_BACKEND_PATH})
    def test_config_raise_exception_from_secret_backend_connection_error(self):
        """Get Config Value from a Secret Backend"""
        test_config = textwrap.dedent(
            """
            [test]
            sql_alchemy_conn_secret = sql_alchemy_conn
            """
        )
        test_config_default = textwrap.dedent(
            """
            [test]
            sql_alchemy_conn = airflow
            """
        )
        test_conf = AirflowConfigParser(default_config=parameterized_config(test_config_default))
        # Configure secrets backend on test_conf itself
        test_conf.read_string(test_config)
        test_conf.sensitive_config_values = test_conf.sensitive_config_values | {
            ("test", "sql_alchemy_conn"),
        }

        with pytest.raises(
            AirflowConfigException,
            match=re.escape(
                "Cannot retrieve config from alternative secrets backend. "
                "Make sure it is configured properly and that the Backend "
                "is accessible."
            ),
        ):
            test_conf.get("test", "sql_alchemy_conn")

    def test_getsection(self):
        test_config = textwrap.dedent(
            """
            [test]
            key1 = hello
            [new_section]
            key = value
            """
        )
        test_config_default = textwrap.dedent(
            """
            [test]
            key1 = awesome
            key2 = airflow

            [testsection]
            key3 = value3
            """
        )
        test_conf = AirflowConfigParser(default_config=parameterized_config(test_config_default))
        test_conf.read_string(test_config)

        assert test_conf.getsection("test") == {"key1": "hello", "key2": "airflow"}
        assert test_conf.getsection("testsection") == {
            "key3": "value3",
            "testkey": "testvalue",
            "testpercent": "with%percent",
        }

        assert test_conf.getsection("new_section") == {"key": "value"}

        assert test_conf.getsection("non_existent_section") is None

    def test_get_section_should_respect_cmd_env_variable(self, tmp_path, monkeypatch):
        cmd_file = tmp_path / "testfile.sh"
        cmd_file.write_text("#!/usr/bin/env bash\necho -n difficult_unpredictable_cat_password\n")
        cmd_file.chmod(0o0555)

        monkeypatch.setenv("AIRFLOW__API__SECRET_KEY_CMD", str(cmd_file))
        content = conf.getsection("api")
        assert content["secret_key"] == "difficult_unpredictable_cat_password"

    @pytest.mark.parametrize(
        ("key", "type"),
        [
            ("string_value", int),  # Coercion happens here
            ("only_bool_value", bool),
            ("only_float_value", float),
            ("only_integer_value", int),
            ("only_string_value", str),
        ],
    )
    def test_config_value_types(self, key, type):
        section_dict = conf.getsection("example_section")
        assert isinstance(section_dict[key], type)

    def test_command_from_env(self):
        test_cmdenv_config = textwrap.dedent(
            """\
            [testcmdenv]
            itsacommand=NOT OK
            notacommand=OK
        """
        )
        test_cmdenv_conf = AirflowConfigParser()
        test_cmdenv_conf.read_string(test_cmdenv_config)
        test_cmdenv_conf.sensitive_config_values.add(("testcmdenv", "itsacommand"))
        with mock.patch.dict("os.environ"):
            # AIRFLOW__TESTCMDENV__ITSACOMMAND_CMD maps to ('testcmdenv', 'itsacommand') in
            # sensitive_config_values and therefore should return 'OK' from the environment variable's
            # echo command, and must not return 'NOT OK' from the configuration
            assert test_cmdenv_conf.get("testcmdenv", "itsacommand") == "OK"
            # AIRFLOW__TESTCMDENV__NOTACOMMAND_CMD maps to no entry in sensitive_config_values and therefore
            # the option should return 'OK' from the configuration, and must not return 'NOT OK' from
            # the environment variable's echo command
            assert test_cmdenv_conf.get("testcmdenv", "notacommand") == "OK"

    @pytest.mark.parametrize(("display_sensitive", "result"), [(True, "OK"), (False, "< hidden >")])
    def test_as_dict_display_sensitivewith_command_from_env(self, display_sensitive, result):
        test_cmdenv_conf = AirflowConfigParser()
        test_cmdenv_conf.sensitive_config_values.add(("testcmdenv", "itsacommand"))
        with mock.patch.dict("os.environ"):
            asdict = test_cmdenv_conf.as_dict(True, display_sensitive)
            assert asdict["testcmdenv"]["itsacommand"] == (result, "cmd")

    def test_parameterized_config_gen(self):
        config = textwrap.dedent(
            """
            [core]
            dags_folder = {AIRFLOW_HOME}/dags
            sql_alchemy_conn = sqlite:///{AIRFLOW_HOME}/airflow.db
            parallelism = 32
            fernet_key = {FERNET_KEY}
        """
        )

        cfg = parameterized_config(config)

        # making sure some basic building blocks are present:
        assert "[core]" in cfg
        assert "dags_folder" in cfg
        assert "sql_alchemy_conn" in cfg
        assert "fernet_key" in cfg

        # making sure replacement actually happened
        assert "{AIRFLOW_HOME}" not in cfg
        assert "{FERNET_KEY}" not in cfg

    def test_config_use_original_when_original_and_fallback_are_present(self):
        assert conf.has_option("core", "FERNET_KEY")
        assert not conf.has_option("core", "FERNET_KEY_CMD")

        fernet_key = conf.get("core", "FERNET_KEY")

        with conf_vars({("core", "FERNET_KEY_CMD"): "printf HELLO"}):
            fallback_fernet_key = conf.get("core", "FERNET_KEY")

        assert fernet_key == fallback_fernet_key

    def test_config_throw_error_when_original_and_fallback_is_absent(self):
        assert conf.has_option("core", "FERNET_KEY")
        assert not conf.has_option("core", "FERNET_KEY_CMD")

        with conf_vars({("core", "fernet_key"): None}):
            with pytest.raises(AirflowConfigException) as ctx:
                conf.get("core", "FERNET_KEY")

        exception = str(ctx.value)
        message = "section/key [core/fernet_key] not found in config"
        assert message == exception

    @patch("airflow.configuration.conf", new_callable=AirflowConfigParser)
    def test_conf_vars_restores_bundle_config_and_its_default(self, parser):
        option = ("dag_processor", "dag_bundle_config_list")
        default = parser.get_default_value(*option)
        assert default is not None

        with conf_vars({option: "[]"}):
            with conf_vars({option: None}):
                assert not parser.has_option(*option)
            assert parser.get(*option) == "[]"
            assert parser.get_default_value(*option) == default

        # A default restored as an explicit value would take precedence over the command.
        parser.set("dag_processor", "dag_bundle_config_list_cmd", "echo []")
        assert parser.getjson(*option) == []

    def test_config_override_original_when_non_empty_envvar_is_provided(self):
        key = "AIRFLOW__CORE__FERNET_KEY"
        value = "some value"

        with mock.patch.dict("os.environ", {key: value}):
            fernet_key = conf.get("core", "FERNET_KEY")

        assert value == fernet_key

    def test_config_override_original_when_empty_envvar_is_provided(self):
        key = "AIRFLOW__CORE__FERNET_KEY"
        value = "some value"

        with mock.patch.dict("os.environ", {key: value}):
            fernet_key = conf.get("core", "FERNET_KEY")

        assert value == fernet_key

    @mock.patch.dict("os.environ", {"AIRFLOW__CORE__DAGS_FOLDER": "/tmp/test_folder"})
    def test_write_should_respect_env_variable(self):
        parser = AirflowConfigParser()
        with StringIO() as string_file:
            parser.write(string_file, show_values=True)
            content = string_file.getvalue()
        assert "dags_folder = /tmp/test_folder" in content

    @mock.patch.dict("os.environ", {"AIRFLOW__CORE__DAGS_FOLDER": "/tmp/test_folder"})
    def test_write_with_only_defaults_should_not_respect_env_variable(self):
        parser = AirflowConfigParser()
        with StringIO() as string_file:
            parser.write(string_file, only_defaults=True)
            content = string_file.getvalue()
        assert "dags_folder = /tmp/test_folder" not in content

    def test_run_command(self):
        write = r'sys.stdout.buffer.write("\u1000foo".encode("utf8"))'

        cmd = f"import sys; {write}; sys.stdout.flush()"

        assert run_command(f"python -c '{cmd}'") == "\u1000foo"

        assert run_command('echo "foo bar"') == "foo bar\n"
        with pytest.raises(AirflowConfigException):
            run_command('bash -c "exit 1"')

    def test_confirm_unittest_mod(self):
        assert conf.getboolean("core", "unit_test_mode")

    def test_enum_default_task_weight_rule_from_conf(self):
        test_conf = AirflowConfigParser(default_config="")
        test_conf.read_dict({"core": {"default_task_weight_rule": "sidestream"}})
        with pytest.raises(AirflowConfigException) as ctx:
            test_conf.validate()
        exception = str(ctx.value)
        message = (
            "`[core] default_task_weight_rule` should not be 'sidestream'. Possible values: "
            "absolute, downstream, upstream."
        )
        assert message == exception

    def test_enum_logging_levels(self):
        test_conf = AirflowConfigParser(default_config="")
        test_conf.read_dict({"logging": {"logging_level": "XXX"}})
        with pytest.raises(AirflowConfigException) as ctx:
            test_conf.validate()
        exception = str(ctx.value)
        message = (
            "`[logging] logging_level` should not be 'XXX'. Possible values: "
            "CRITICAL, FATAL, ERROR, WARN, WARNING, INFO, DEBUG."
        )
        assert message == exception

    def test_as_dict_works_without_sensitive_cmds(self):
        conf_materialize_cmds = conf.as_dict(display_sensitive=True, raw=True, include_cmds=True)
        conf_maintain_cmds = conf.as_dict(display_sensitive=True, raw=True, include_cmds=False)

        assert "sql_alchemy_conn" in conf_materialize_cmds["database"]
        assert "sql_alchemy_conn_cmd" not in conf_materialize_cmds["database"]

        assert "sql_alchemy_conn" in conf_maintain_cmds["database"]
        assert "sql_alchemy_conn_cmd" not in conf_maintain_cmds["database"]

        assert (
            conf_materialize_cmds["database"]["sql_alchemy_conn"]
            == conf_maintain_cmds["database"]["sql_alchemy_conn"]
        )

    def test_as_dict_respects_sensitive_cmds(self):
        conf_conn = conf["database"]["sql_alchemy_conn"]
        test_conf = copy.deepcopy(conf)
        test_conf.read_string(
            textwrap.dedent(
                """
                [database]
                sql_alchemy_conn_cmd = echo -n my-super-secret-conn
                """
            )
        )

        conf_materialize_cmds = test_conf.as_dict(display_sensitive=True, raw=True, include_cmds=True)
        conf_maintain_cmds = test_conf.as_dict(display_sensitive=True, raw=True, include_cmds=False)

        assert "sql_alchemy_conn" in conf_materialize_cmds["database"]
        assert "sql_alchemy_conn_cmd" not in conf_materialize_cmds["database"]

        if conf_conn == test_conf._default_values["database"]["sql_alchemy_conn"]:
            assert conf_materialize_cmds["database"]["sql_alchemy_conn"] == "my-super-secret-conn"

        assert "sql_alchemy_conn_cmd" in conf_maintain_cmds["database"]
        assert conf_maintain_cmds["database"]["sql_alchemy_conn_cmd"] == "echo -n my-super-secret-conn"

        if conf_conn == test_conf._default_values["database"]["sql_alchemy_conn"]:
            assert "sql_alchemy_conn" not in conf_maintain_cmds["database"]
        else:
            assert "sql_alchemy_conn" in conf_maintain_cmds["database"]
            assert conf_maintain_cmds["database"]["sql_alchemy_conn"] == conf_conn

    @mock.patch.dict(
        "os.environ",
        {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD": "echo -n 'postgresql+psycopg2://'"},
        clear=True,
    )
    def test_as_dict_respects_sensitive_cmds_from_env(self):
        test_conf = copy.deepcopy(conf)
        test_conf.read_string("")

        conf_materialize_cmds = test_conf.as_dict(display_sensitive=True, raw=True, include_cmds=True)

        assert "sql_alchemy_conn" in conf_materialize_cmds["database"]
        assert "sql_alchemy_conn_cmd" not in conf_materialize_cmds["database"]

        assert conf_materialize_cmds["database"]["sql_alchemy_conn"] == "postgresql+psycopg2://"

    @conf_vars(
        {
            ("workers", "secrets_backend"): FAKE_BACKEND_PATH,
            ("workers", "secrets_backend_kwargs"): '{"connections_prefix": "/airflow"}',
        }
    )
    def test_initialize_secrets_backends_on_workers(self):
        """Tests if secrets backend and default backends are loaded correctly for workers."""
        backends = initialize_secrets_backends(DEFAULT_SECRETS_SEARCH_PATH_WORKERS)
        backend_classes = [backend.__class__.__name__ for backend in backends]

        assert len(backends) == 3
        assert "FakeSecretsBackend" in backend_classes
        assert "EnvironmentVariablesBackend" in backend_classes
        assert "ExecutionAPISecretsBackend" in backend_classes

    @conf_vars(
        {
            ("workers", "secrets_backend"): FAKE_BACKEND_PATH,
            ("workers", "secrets_backend_kwargs"): '{"use_ssl": false}',
        }
    )
    def test_secrets_backends_kwargs_on_workers(self):
        """Tests if secrets backend kwargs are loaded correctly for workers."""
        backends = initialize_secrets_backends(DEFAULT_SECRETS_SEARCH_PATH_WORKERS)
        fake_backend = next(
            backend for backend in backends if backend.__class__.__name__ == "FakeSecretsBackend"
        )
        assert fake_backend.kwargs == {}
        assert fake_backend.use_ssl is False

    @pytest.mark.parametrize(
        (
            "secrets_backend",
            "secrets_backend_kwargs",
            "backend",
            "backend_kwargs",
            "expected_backend",
            "expected_backend_kwargs",
        ),
        [
            # pick right backend and kwargs
            pytest.param(
                FAKE_BACKEND_PATH,
                '{"connections_prefix": "/airflow", "variables_prefix": null}',
                "airflow.secrets.local_filesystem.LocalFilesystemBackend",
                '{"connections_file_path": "/files/conn.json", "variables_file_path": "/files/var.json"}',
                FAKE_BACKEND_PATH,
                {"connections_prefix": "/airflow", "variables_prefix": None},
                id="both-defined",
            ),
            # do not pick kwargs of secrets backend when not defined for worker
            pytest.param(
                FAKE_BACKEND_PATH,
                "",
                "airflow.secrets.local_filesystem.LocalFilesystemBackend",
                '{"connections_file_path": "/files/conn.json", "variables_file_path": "/files/var.json"}',
                FAKE_BACKEND_PATH,
                {},
                id="worker-backend-defined-not-kwargs",
            ),
            # pick config of secrets backend
            pytest.param(
                "",
                "",
                "airflow.secrets.local_filesystem.LocalFilesystemBackend",
                '{"connections_file_path": "/files/conn.json", "variables_file_path": "/files/var.json"}',
                "airflow.secrets.local_filesystem.LocalFilesystemBackend",
                {"connections_file": "/files/conn.json", "variables_file": "/files/var.json"},
                id="worker-backend-and-kwargs-not-defined",
            ),
        ],
    )
    def test_order_of_secrets_backends_and_kwargs_on_workers(
        self,
        secrets_backend,
        secrets_backend_kwargs,
        backend,
        backend_kwargs,
        expected_backend,
        expected_backend_kwargs,
    ):
        """
        Tests if secrets backend and default backends are loaded correctly for workers in order of priority.

        If not defined for worker, it should rightly fall back to that defined for secrets backend.
        """
        with conf_vars(
            {
                (
                    "workers",
                    "secrets_backend",
                ): secrets_backend,
                ("workers", "secrets_backend_kwargs"): secrets_backend_kwargs,
                (
                    "secrets",
                    "backend",
                ): backend,
                ("secrets", "backend_kwargs"): backend_kwargs,
            }
        ):
            backends = ensure_secrets_loaded(DEFAULT_SECRETS_SEARCH_PATH_WORKERS)
            secrets_backend = backends[0]
            assert secrets_backend.__class__.__name__ in expected_backend

            # Verify kwargs are properly applied to the backend instance
            for key, value in expected_backend_kwargs.items():
                assert getattr(secrets_backend, key) == value

    def test_build_kwarg_env_prefix(self):
        """Test that _build_kwarg_env_prefix generates the correct prefixes."""
        from airflow._shared.configuration.parser import _build_kwarg_env_prefix

        assert _build_kwarg_env_prefix("secrets", "backend_kwargs") == "AIRFLOW__SECRETS__BACKEND_KWARG__"
        assert (
            _build_kwarg_env_prefix("workers", "secrets_backend_kwargs")
            == "AIRFLOW__WORKERS__SECRETS_BACKEND_KWARG__"
        )

    @mock.patch.dict(
        "os.environ",
        {
            "AIRFLOW__SECRETS__BACKEND_KWARG__ROLE_ID": "abc",
            "AIRFLOW__SECRETS__BACKEND_KWARG__": "ignored",  # empty key — must be ignored
            "OTHER_VAR": "irrelevant",
        },
    )
    def test_collect_kwarg_env_vars(self):
        """Test that _collect_kwarg_env_vars collects matching vars and ignores empty keys."""
        from airflow._shared.configuration.parser import _collect_kwarg_env_vars

        result = _collect_kwarg_env_vars("AIRFLOW__SECRETS__BACKEND_KWARG__")
        assert result == {"role_id": "abc"}

    @conf_vars({("workers", "secrets_backend"): FAKE_BACKEND_PATH})
    @mock.patch.dict(
        "os.environ",
        {"AIRFLOW__WORKERS__SECRETS_BACKEND_KWARG__CONNECTIONS_PREFIX": "/worker/connections"},
    )
    def test_worker_backend_kwarg_env_vars(self):
        """Per-key env var is picked up for the workers secrets backend."""
        backends = ensure_secrets_loaded(DEFAULT_SECRETS_SEARCH_PATH_WORKERS)
        secrets_backend = backends[0]
        assert secrets_backend.__class__.__name__ == "FakeSecretsBackend"
        assert secrets_backend.connections_prefix == "/worker/connections"

    @mock.patch("airflow._shared.secrets_masker.mask_secret")
    @mock.patch("airflow.sdk.log.mask_secret")
    @mock.patch.dict(
        "os.environ",
        {"AIRFLOW__SECRETS__BACKEND_KWARG__ROLE_ID": "super-secret-role"},
    )
    def test_mask_secrets_includes_backend_kwarg_env_vars(self, mock_sdk_mask, mock_core_mask):
        """Per-key BACKEND_KWARG__* env var values are registered with the masker at startup."""
        conf.mask_secrets()
        all_core_masked = [call.args[0] for call in mock_core_mask.call_args_list]
        assert "super-secret-role" in all_core_masked

    def test_lookup_sequence_override_excludes_env_vars(self, monkeypatch):
        """Test that overriding lookup sequence to exclude env vars means env vars are not respected."""

        class CustomConfigParser(AirflowConfigParser):
            @property
            def _lookup_sequence(self) -> list[Callable]:
                return [
                    self._get_option_from_config_file,
                    self._get_option_from_defaults,
                ]

        test_conf = CustomConfigParser()
        monkeypatch.setenv("AIRFLOW__TEST__KEY", "env_value")
        # Even though env var is set, it will NOT be used because _get_environment_variables is not in the lookup sequence
        result = test_conf.get("test", "key", fallback="default_value")
        assert result == "default_value"

    def test_validate_sets_is_validated_flag(self):
        """Test that validate() sets is_validated to True."""
        test_conf = AirflowConfigParser(default_config="")
        assert test_conf.is_validated is False
        test_conf.validate()
        assert test_conf.is_validated is True

    def test_validators_can_be_overridden_in_subclass(self):
        """Test that subclasses can override _validators to customize validation."""

        class CustomConfigParser(AirflowConfigParser):
            @property
            def _validators(self):
                return [self._validate_enums]

        test_conf = CustomConfigParser(default_config="")
        validators = test_conf._validators
        assert len(validators) == 1
        assert validators[0].__name__ == "_validate_enums"

    def test_validate_exception_is_handled(self):
        """Test that exceptions from validators bubble up and is_validated remains False."""

        class FailingValidatorsParser(AirflowConfigParser):
            def failing_validator(self):
                raise AirflowConfigException("Test validator failure")

            @property
            def _validators(self):
                return [self.failing_validator]

        failing_conf = FailingValidatorsParser(default_config="")
        assert failing_conf.is_validated is False

        with pytest.raises(AirflowConfigException, match="Test validator failure"):
            failing_conf.validate()
        assert failing_conf.is_validated is False

    def test_validate_is_idempotent(self):
        """Test that running validate() multiple times is idempotent."""
        test_conf = AirflowConfigParser(default_config="")

        test_conf.deprecated_values = {
            "core": {"executor": (re.compile(re.escape("SequentialExecutor")), "LocalExecutor")},
        }
        test_conf.read_dict({"core": {"executor": "SequentialExecutor"}})

        # first pass at validation
        test_conf.validate()
        assert test_conf.is_validated is True
        first_upgraded_values = dict(test_conf.upgraded_values)

        # deprecated value should be upgraded
        assert ("core", "executor") in first_upgraded_values
        assert first_upgraded_values[("core", "executor")] == "SequentialExecutor"

        # second pass at validation
        test_conf.validate()
        assert test_conf.is_validated is True

        # previously upgraded values should remain the same, no re-upgrade
        second_upgraded_values = dict(test_conf.upgraded_values)
        assert first_upgraded_values == second_upgraded_values

        assert test_conf.get("core", "executor") == "LocalExecutor"

    def test_write_pretty_prints_multiline_json(self):
        """
        Tests that the `write` method correctly pretty-prints
        a config value that is a valid multi-line JSON string.
        """
        json_string = '[\n{\n"name": "dags-folder",\n"classpath": "test.class"\n}\n]'

        test_conf = AirflowConfigParser()
        test_conf.add_section("test_json")
        test_conf.set("test_json", "my_json_config", json_string)

        with StringIO() as string_file:
            test_conf.write(string_file, include_descriptions=False, include_env_vars=False, show_values=True)
            content = string_file.getvalue()

        expected_formatted_string = (
            "my_json_config = [\n"
            "        {\n"
            '            "name": "dags-folder",\n'
            '            "classpath": "test.class"\n'
            "        }\n"
            "    ]\n"
        )

        assert expected_formatted_string in content
        assert json_string not in content

    def test_write_handles_multiline_non_json_string(self):
        """
        Tests that `write` does not crash when encountering a multi-line string
        that is NOT valid JSON.
        """
        multiline_string = "This is the first line.\nThis is the second line."

        test_conf = AirflowConfigParser()
        test_conf.add_section("test_multiline")
        test_conf.set("test_multiline", "my_string_config", multiline_string)

        with StringIO() as string_file:
            test_conf.write(string_file, include_descriptions=False, include_env_vars=False, show_values=True)
            content = string_file.getvalue()

        expected_raw_output = "my_string_config = This is the first line.\nThis is the second line.\n"

        assert expected_raw_output in content

    @pytest.mark.parametrize(
        "value_equals_default",
        [
            pytest.param(False, id="changed-value-written-as-option"),
            pytest.param(True, id="default-value-written-as-comment"),
        ],
    )
    def test_write_custom_config_keeps_multiline_values_readable(self, value_equals_default):
        test_conf = AirflowConfigParser()
        test_conf.read_string(
            textwrap.dedent(
                """\
                [dag_processor]
                refresh_interval = 30
                dag_bundle_config_list = [
                        {
                            "name": "dags-folder",
                            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                            "kwargs": {}
                        }
                    ]
                """
            )
        )
        if value_equals_default:
            test_conf.set(
                "dag_processor",
                "dag_bundle_config_list",
                test_conf.get_default_value("dag_processor", "dag_bundle_config_list"),
            )

        with StringIO() as string_file:
            test_conf.write_custom_config(string_file)
            content = string_file.getvalue()

        written_conf = AirflowConfigParser()
        written_conf.read_string(content)
        for option in ("refresh_interval", "dag_bundle_config_list"):
            assert written_conf.get("dag_processor", option) == test_conf.get("dag_processor", option)
        assert written_conf.getjson("dag_processor", "dag_bundle_config_list") == [
            {
                "name": "dags-folder",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {},
            }
        ]

    def test_write_custom_config_comments_every_line_of_multiline_default_update_note(self):
        test_conf = AirflowConfigParser()
        test_conf.read_string(
            textwrap.dedent(
                """\
                [dag_processor]
                refresh_interval = 30
                dag_bundle_config_list = [
                        {
                            "name": "dags-folder",
                            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                            "kwargs": {}
                        }
                    ]
                """
            )
        )
        modifications = ConfigModifications()
        modifications.add_default_update("dag_processor", "dag_bundle_config_list", "[]")

        with StringIO() as string_file:
            test_conf.write_custom_config(
                string_file, comment_out_defaults=False, modifications=modifications
            )
            content = string_file.getvalue()

        written_conf = AirflowConfigParser()
        written_conf.read_string(content)
        assert written_conf.get("dag_processor", "refresh_interval") == "30"
        assert written_conf.get("dag_processor", "dag_bundle_config_list") == "[]"

    @pytest.mark.parametrize(
        ("input_scheme", "expected_scheme"),
        [
            pytest.param(
                "postgres://user:pass@host/db", "postgresql+psycopg://user:pass@host/db", id="postgres"
            ),
            pytest.param(
                "postgres+psycopg2://user:pass@host/db",
                "postgresql+psycopg://user:pass@host/db",
                id="postgres+psycopg2",
            ),
            pytest.param(
                "postgresql://user:pass@host/db",
                "postgresql+psycopg://user:pass@host/db",
                id="postgresql-bare",
            ),
            pytest.param(
                "postgresql+psycopg2://user:pass@host/db",
                "postgresql+psycopg2://user:pass@host/db",
                id="postgresql+psycopg2-noop",
            ),
            pytest.param("mysql://user:pass@host/db", "mysql://user:pass@host/db", id="mysql-untouched"),
        ],
    )
    @mock.patch.dict("os.environ", {}, clear=False)
    @mock.patch("airflow.configuration.find_spec", return_value=object())
    def test_upgrade_postgres_metastore_conn(self, mock_find_spec, input_scheme, expected_scheme):
        """Assumes psycopg (v3) is installed; see the sibling ``_without_psycopg3`` test for the
        fallback, since whether psycopg3 is actually present varies across CI environments
        (e.g. a lowest-dependencies job that doesn't install it)."""
        os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = input_scheme
        test_conf = AirflowConfigParser()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", FutureWarning)
            test_conf._upgrade_postgres_metastore_conn()
        assert test_conf.get("database", "sql_alchemy_conn") == expected_scheme

    @pytest.mark.parametrize(
        ("input_url", "should_warn"),
        [
            pytest.param("postgres://user:pass@host/db", True, id="postgres"),
            pytest.param("postgres+psycopg2://user:pass@host/db", True, id="postgres+psycopg2"),
            pytest.param("postgresql://user:pass@host/db", False, id="postgresql-bare"),
        ],
    )
    @mock.patch.dict("os.environ", {}, clear=False)
    @mock.patch("airflow.configuration.find_spec", return_value=object())
    def test_upgrade_postgres_metastore_conn_warning(self, mock_find_spec, input_url, should_warn):
        """Only the really unsupported ``postgres`` schemes warn; bare ``postgresql`` is valid."""
        os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = input_url
        test_conf = AirflowConfigParser()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            test_conf._upgrade_postgres_metastore_conn()
        future = [w for w in caught if issubclass(w.category, FutureWarning)]
        if should_warn:
            assert len(future) == 1
            assert "Unsupported scheme" in str(future[0].message)
        else:
            assert future == []

    @pytest.mark.parametrize(
        ("input_scheme", "expected_scheme"),
        [
            pytest.param(
                "postgres://user:pass@host/db", "postgresql+psycopg2://user:pass@host/db", id="postgres"
            ),
            pytest.param(
                "postgresql+psycopg2://user:pass@host/db",
                "postgresql+psycopg2://user:pass@host/db",
                id="postgresql+psycopg2-noop",
            ),
        ],
    )
    @mock.patch.dict("os.environ", {}, clear=False)
    @mock.patch("airflow.configuration.find_spec", return_value=None)
    def test_upgrade_postgres_metastore_conn_without_psycopg3(
        self, mock_find_spec, input_scheme, expected_scheme
    ):
        """Falls back to psycopg2 when the psycopg (v3) package isn't installed."""
        os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = input_scheme
        test_conf = AirflowConfigParser()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", FutureWarning)
            test_conf._upgrade_postgres_metastore_conn()
        assert test_conf.get("database", "sql_alchemy_conn") == expected_scheme


@mock.patch.dict(
    "os.environ",
    {
        # set minimum conf values required to pass validation
        "AIRFLOW__SCHEDULER__MAX_TIS_PER_QUERY": "16",
        "AIRFLOW__CORE__PARALLELISM": "32",
    },
)
class TestDeprecatedConf:
    @conf_vars(
        {
            ("celery", "worker_concurrency"): None,
            ("celery", "celeryd_concurrency"): None,
        }
    )
    def test_deprecated_options(self):
        # Guarantee we have a deprecated setting, so we test the deprecation
        # lookup even if we remove this explicit fallback
        with set_deprecated_options(
            deprecated_options={("celery", "worker_concurrency"): ("celery", "celeryd_concurrency", "2.0.0")}
        ):
            # Remove it so we are sure we use the right setting
            conf.remove_option("celery", "worker_concurrency")

            with pytest.warns(DeprecationWarning, match="celeryd_concurrency"):
                with mock.patch.dict("os.environ", AIRFLOW__CELERY__CELERYD_CONCURRENCY="99"):
                    assert conf.getint("celery", "worker_concurrency") == 99

            with (
                pytest.warns(DeprecationWarning, match="celeryd_concurrency"),
                conf_vars({("celery", "celeryd_concurrency"): "99"}),
            ):
                assert conf.getint("celery", "worker_concurrency") == 99

    @pytest.mark.parametrize(
        ("deprecated_options_dict", "kwargs", "new_section_expected_value", "old_section_expected_value"),
        [
            pytest.param(
                {("old_section", "old_key"): ("new_section", "new_key", "2.0.0")},
                {"fallback": None},
                None,
                "value",
                id="deprecated_in_different_section_lookup_enabled",
            ),
            pytest.param(
                {("old_section", "old_key"): ("new_section", "new_key", "2.0.0")},
                {"fallback": None, "lookup_from_deprecated": False},
                None,
                None,
                id="deprecated_in_different_section_lookup_disabled",
            ),
            pytest.param(
                {("new_section", "old_key"): ("new_section", "new_key", "2.0.0")},
                {"fallback": None},
                "value",
                None,
                id="deprecated_in_same_section_lookup_enabled",
            ),
            pytest.param(
                {("new_section", "old_key"): ("new_section", "new_key", "2.0.0")},
                {"fallback": None, "lookup_from_deprecated": False},
                None,
                None,
                id="deprecated_in_same_section_lookup_disabled",
            ),
        ],
    )
    def test_deprecated_options_with_lookup_from_deprecated(
        self, deprecated_options_dict, kwargs, new_section_expected_value, old_section_expected_value
    ):
        with conf_vars({("new_section", "new_key"): "value"}):
            with set_deprecated_options(deprecated_options=deprecated_options_dict):
                assert conf.get("new_section", "old_key", **kwargs) == new_section_expected_value

                assert conf.get("old_section", "old_key", **kwargs) == old_section_expected_value

    @conf_vars(
        {
            ("celery", "result_backend"): None,
            ("celery", "celery_result_backend"): None,
            ("celery", "celery_result_backend_cmd"): None,
        }
    )
    def test_deprecated_options_cmd(self):
        # Guarantee we have a deprecated setting, so we test the deprecation
        # lookup even if we remove this explicit fallback
        with (
            set_deprecated_options(
                deprecated_options={
                    ("celery", "result_backend"): ("celery", "celery_result_backend", "2.0.0")
                }
            ),
            set_sensitive_config_values(sensitive_config_values={("celery", "celery_result_backend")}),
        ):
            conf.remove_option("celery", "result_backend")
            with conf_vars({("celery", "celery_result_backend_cmd"): "/bin/echo 99"}):
                tmp = None
                if "AIRFLOW__CELERY__RESULT_BACKEND" in os.environ:
                    tmp = os.environ.pop("AIRFLOW__CELERY__RESULT_BACKEND")
                with pytest.warns(DeprecationWarning, match="result_backend"):
                    assert conf.getint("celery", "result_backend") == 99
                if tmp:
                    os.environ["AIRFLOW__CELERY__RESULT_BACKEND"] = tmp

    def test_deprecated_values_from_conf(self):
        test_conf = AirflowConfigParser(
            default_config="""
[core]
executor=LocalExecutor
[database]
sql_alchemy_conn=sqlite://test
"""
        )
        # Guarantee we have deprecated settings, so we test the deprecation
        # lookup even if we remove this explicit fallback
        test_conf.deprecated_values = {
            "core": {"hostname_callable": (re.compile(r":"), r".")},
        }
        test_conf.read_dict({"core": {"hostname_callable": "airflow.utils.net:getfqdn"}})

        with pytest.warns(FutureWarning):
            test_conf.validate()
        assert test_conf.get("core", "hostname_callable") == "airflow.utils.net.getfqdn"

    @pytest.mark.parametrize(
        ("old", "new"),
        [
            (
                ("webserver", "secret_key", "test_secret_value"),
                ("api", "secret_key", "test_secret_value"),
            ),
        ],
    )
    def test_deprecated_env_vars_lookup(self, old, new):
        test_conf = AirflowConfigParser()
        old_section, old_key, old_value = old
        new_section, new_key, new_value = new
        old_env_var = test_conf._env_var_name(old_section, old_key)
        new_env_var = test_conf._env_var_name(new_section, new_key)

        env_patch = {old_env_var: old_value}
        with mock.patch.dict("os.environ", env_patch):
            # Can't start with the new env var existing...
            os.environ.pop(new_env_var, None)

            with pytest.warns(DeprecationWarning, match="the old setting has been used"):
                assert test_conf.get(new_section, new_key) == new_value

    @pytest.mark.parametrize(
        "conf_dict",
        [
            {},  # Even if the section is absent from config file, environ still needs replacing.
            {"core": {"hostname_callable": "airflow.utils.net.getfqdn"}},
        ],
    )
    def test_deprecated_values_from_environ(self, conf_dict):
        def make_config():
            test_conf = AirflowConfigParser(
                default_config="""
[core]
executor=LocalExecutor
[database]
sql_alchemy_conn=sqlite://test
"""
            )
            # Guarantee we have a deprecated setting, so we test the deprecation
            # lookup even if we remove this explicit fallback
            test_conf.deprecated_values = {
                "core": {"hostname_callable": (re.compile(r":"), r".")},
            }
            test_conf.read_dict(conf_dict)
            test_conf.validate()
            return test_conf

        with mock.patch.dict("os.environ", AIRFLOW__CORE__HOSTNAME_CALLABLE="airflow.utils.net:getfqdn"):
            with pytest.warns(FutureWarning):
                test_conf = make_config()
            assert test_conf.get("core", "hostname_callable") == "airflow.utils.net.getfqdn"

        with reset_warning_registry():
            with warnings.catch_warnings(record=True) as warning:
                with mock.patch.dict(
                    "os.environ",
                    AIRFLOW__CORE__HOSTNAME_CALLABLE="CarrierPigeon",
                ):
                    test_conf = make_config()
                    assert test_conf.get("core", "hostname_callable") == "CarrierPigeon"
                    assert warning == []

    @pytest.mark.parametrize(
        ("conf_dict", "environ", "expected"),
        [
            pytest.param({"old_section": {"val": "old_val"}}, None, "old_val", id="old_config"),
            pytest.param(
                {"old_section": {"val": "old_val"}},
                ("AIRFLOW__OLD_SECTION__VAL", "old_env"),
                "old_env",
                id="old_config_old_env",
            ),
            pytest.param(
                {},
                ("AIRFLOW__OLD_SECTION__VAL", "old_env"),
                "old_env",
                id="old_env",
            ),
            pytest.param(
                {"new_section": {"val": "val2"}},
                ("AIRFLOW__OLD_SECTION__VAL", "old_env"),
                "old_env",
                id="new_config_old_env",
            ),
        ],
    )
    def test_deprecated_sections(self, conf_dict, environ, expected, monkeypatch):
        def make_config():
            test_conf = AirflowConfigParser(
                default_config=textwrap.dedent(
                    """
                    [new_section]
                    val=new
                    """
                )
            )
            # Guarantee we have a deprecated setting, so we test the deprecation
            # lookup even if we remove this explicit fallback
            test_conf.deprecated_sections = {
                "new_section": ("old_section", "2.1"),
            }
            test_conf.read_dict(conf_dict)
            test_conf.validate()
            return test_conf

        if environ:
            monkeypatch.setenv(*environ)

        test_conf = make_config()
        with pytest.warns(
            DeprecationWarning,
            match=r"\[old_section\] has been moved to the val option in \[new_section\].*update your config",
        ):
            # Test when you've _set_ the old value that we warn you need to update your config
            assert test_conf.get("new_section", "val") == expected
        with pytest.warns(
            FutureWarning,
            match=r"\[old_section\] has been renamed to \[new_section\].*update your `conf.get",
        ):
            # Test when you read using the old section you get told to change your `conf.get` call
            assert test_conf.get("old_section", "val") == expected

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {}, clear=True)
    def test_conf_as_dict_when_deprecated_value_in_config(self, display_source: bool):
        with use_config(config="deprecated.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=False,
                include_cmds=False,
            )
            assert cfg_dict["webserver"].get("secret_key") == (
                ("my_secret_key", "airflow.cfg") if display_source else "my_secret_key"
            )
            # api should be None because the deprecated value is set in config
            assert cfg_dict["api"].get("secret_key") is None
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == "my_secret_key"

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {"AIRFLOW__WEBSERVER__SECRET_KEY": "env_secret_key"}, clear=True)
    def test_conf_as_dict_when_deprecated_value_in_both_env_and_config(self, display_source: bool):
        with use_config(config="deprecated.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=True,
                include_cmds=False,
            )
            assert cfg_dict["webserver"].get("secret_key") == (
                ("env_secret_key", "env var") if display_source else "env_secret_key"
            )
            # api should be None because the deprecated value is set in env value
            assert cfg_dict["api"].get("secret_key") is None
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == "env_secret_key"

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {"AIRFLOW__WEBSERVER__SECRET_KEY": "env_secret_key"}, clear=True)
    def test_conf_as_dict_when_deprecated_value_in_both_env_and_config_exclude_env(
        self, display_source: bool
    ):
        with use_config(config="deprecated.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=False,
                include_cmds=False,
            )
            assert cfg_dict["webserver"].get("secret_key") == (
                ("my_secret_key", "airflow.cfg") if display_source else "my_secret_key"
            )
            # api should be None because the deprecated value is set in config (env excluded)
            assert cfg_dict["api"].get("secret_key") is None
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == "my_secret_key"

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {"AIRFLOW__WEBSERVER__SECRET_KEY": "env_secret_key"}, clear=True)
    def test_conf_as_dict_when_deprecated_value_in_env(self, display_source: bool):
        with use_config(config="empty.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source, raw=True, display_sensitive=True, include_env=True
            )
            assert cfg_dict["webserver"].get("secret_key") == (
                ("env_secret_key", "env var") if display_source else "env_secret_key"
            )
            # api should be None because the deprecated value is set in env value
            assert cfg_dict["api"].get("secret_key") is None
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == "env_secret_key"

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {}, clear=True)
    def test_conf_as_dict_when_both_conf_and_env_are_empty(self, display_source: bool):
        default_secret_key = conf.get_default_value("api", "secret_key")
        with use_config(config="empty.cfg"):
            cfg_dict = conf.as_dict(display_source=display_source, raw=True, display_sensitive=True)
            assert cfg_dict.get("webserver", {}).get("secret_key") is None
            # api should be taken from default because the deprecated value is missing in config
            assert cfg_dict["api"].get("secret_key") == (
                (default_secret_key, "default") if display_source else default_secret_key
            )
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == default_secret_key

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {}, clear=True)
    def test_conf_as_dict_when_deprecated_value_in_cmd_config(self, display_source: bool):
        with use_config(config="deprecated_cmd.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=True,
                include_cmds=True,
            )
            assert cfg_dict["webserver"].get("secret_key") == (
                ("test_secret_key", "cmd") if display_source else "test_secret_key"
            )
            # api should be None because the deprecated value is set in cmd
            assert cfg_dict["api"].get("secret_key") is None
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == "test_secret_key"

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict(
        "os.environ", {"AIRFLOW__WEBSERVER__SECRET_KEY_CMD": "echo -n 'test_secret_key'"}, clear=True
    )
    def test_conf_as_dict_when_deprecated_value_in_cmd_env(self, display_source: bool):
        with use_config(config="empty.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=True,
                include_cmds=True,
            )
            assert cfg_dict["webserver"].get("secret_key") == (
                ("test_secret_key", "cmd") if display_source else "test_secret_key"
            )
            # api should be None because the deprecated value is set in cmd env
            assert cfg_dict["api"].get("secret_key") is None
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == "test_secret_key"

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict(
        "os.environ", {"AIRFLOW__WEBSERVER__SECRET_KEY_CMD": "echo -n 'test_secret_key'"}, clear=True
    )
    def test_conf_as_dict_when_deprecated_value_in_cmd_disabled_env(self, display_source: bool):
        default_secret_key = conf.get_default_value("api", "secret_key")
        with use_config(config="empty.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=True,
                include_cmds=False,
            )
            assert cfg_dict.get("webserver", {}).get("secret_key") is None
            assert cfg_dict["api"].get("secret_key") == (
                (default_secret_key, "default") if display_source else default_secret_key
            )
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == default_secret_key

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {}, clear=True)
    def test_conf_as_dict_when_deprecated_value_in_cmd_disabled_config(self, display_source: bool):
        default_secret_key = conf.get_default_value("api", "secret_key")
        with use_config(config="deprecated_cmd.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=True,
                include_cmds=False,
            )
            assert cfg_dict.get("webserver", {}).get("secret_key") is None
            assert cfg_dict["api"].get("secret_key") == (
                (default_secret_key, "default") if display_source else default_secret_key
            )
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == default_secret_key

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {"AIRFLOW__WEBSERVER__SECRET_KEY_SECRET": "secret_path"}, clear=True)
    @mock.patch("airflow.configuration.get_custom_secret_backend")
    def test_conf_as_dict_when_deprecated_value_in_secrets(
        self, get_custom_secret_backend, display_source: bool
    ):
        get_custom_secret_backend.return_value.get_config.return_value = "secret_from_backend"
        with use_config(config="empty.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=True,
                include_secret=True,
            )
            assert cfg_dict["webserver"].get("secret_key") == (
                ("secret_from_backend", "secret") if display_source else "secret_from_backend"
            )
            # api should be None because the deprecated value is set in secret
            assert cfg_dict["api"].get("secret_key") is None
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == "secret_from_backend"

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch.dict("os.environ", {"AIRFLOW__WEBSERVER__SECRET_KEY_SECRET": "secret_path"}, clear=True)
    @mock.patch("airflow.configuration.get_custom_secret_backend")
    def test_conf_as_dict_when_deprecated_value_in_secrets_disabled_env(
        self, get_custom_secret_backend, display_source: bool
    ):
        default_secret_key = conf.get_default_value("api", "secret_key")
        get_custom_secret_backend.return_value.get_config.return_value = "secret_from_backend"
        with use_config(config="empty.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=True,
                include_secret=False,
            )
            assert cfg_dict.get("webserver", {}).get("secret_key") is None
            assert cfg_dict["api"].get("secret_key") == (
                (default_secret_key, "default") if display_source else default_secret_key
            )
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == default_secret_key

    @pytest.mark.parametrize("display_source", [True, False])
    @mock.patch("airflow.configuration.get_custom_secret_backend")
    @mock.patch.dict("os.environ", {}, clear=True)
    def test_conf_as_dict_when_deprecated_value_in_secrets_disabled_config(
        self, get_custom_secret_backend, display_source: bool
    ):
        default_secret_key = conf.get_default_value("api", "secret_key")
        get_custom_secret_backend.return_value.get_config.return_value = "secret_from_backend"
        with use_config(config="deprecated_secret.cfg"):
            cfg_dict = conf.as_dict(
                display_source=display_source,
                raw=True,
                display_sensitive=True,
                include_env=True,
                include_secret=False,
            )
            assert cfg_dict.get("webserver", {}).get("secret_key") is None
            assert cfg_dict["api"].get("secret_key") == (
                (default_secret_key, "default") if display_source else default_secret_key
            )
            if not display_source:
                remove_all_configurations()
                conf.read_dict(dictionary=cfg_dict)
                os.environ.clear()
                assert conf.get("api", "secret_key") == default_secret_key

    def test_as_dict_should_not_falsely_emit_future_warning(self):
        from airflow.configuration import AirflowConfigParser

        test_conf = AirflowConfigParser()
        test_conf.read_dict({"scheduler": {"deactivate_stale_dags_interval": 60}})

        with warnings.catch_warnings(record=True) as captured:
            test_conf.as_dict()
        for w in captured:  # only one expected
            assert "deactivate_stale_dags_interval option in [scheduler] has been renamed" in str(w.message)

    def test_suppress_future_warnings_no_future_warning(self):
        from airflow.configuration import AirflowConfigParser

        test_conf = AirflowConfigParser()
        test_conf.read_dict({"scheduler": {"deactivate_stale_dags_interval": 60}})
        with warnings.catch_warnings(record=True) as captured:
            test_conf.items("scheduler")
        assert len(captured) == 1
        c = captured[0]
        assert c.category is FutureWarning
        assert (
            "you should use[scheduler/parsing_cleanup_interval] "
            "instead. Please update your `conf.get*`" in str(c.message)
        )
        with warnings.catch_warnings(record=True) as captured:
            with test_conf.suppress_future_warnings():
                test_conf.items("scheduler")
        assert len(captured) == 1
        c = captured[0]
        assert c.category is DeprecationWarning
        assert (
            "deactivate_stale_dags_interval option in [scheduler] "
            "has been renamed to parsing_cleanup_interval" in str(c.message)
        )

    @pytest.mark.parametrize(
        "key",
        [
            pytest.param("deactivate_stale_dags_interval", id="old"),
            pytest.param("parsing_cleanup_interval", id="new"),
        ],
    )
    def test_future_warning_only_for_code_ref(self, key):
        from airflow.configuration import AirflowConfigParser

        old_val = "deactivate_stale_dags_interval"
        test_conf = AirflowConfigParser()
        test_conf.read_dict({"scheduler": {old_val: 60}})  # config has old value
        with warnings.catch_warnings(record=True) as captured:
            test_conf.get("scheduler", str(key))  # could be old or new value

        w = captured.pop()
        assert "the old setting has been used, but please update" in str(w.message)
        assert w.category is DeprecationWarning
        # only if we use old value, do we also get a warning about code update
        if key == old_val:
            w = captured.pop()
            assert "your `conf.get*` call to use the new name" in str(w.message)
            assert w.category is FutureWarning

    def test_as_dict_raw(self):
        test_conf = AirflowConfigParser()
        raw_dict = test_conf.as_dict(raw=True)
        assert "%%" in raw_dict["logging"]["simple_log_format"]

    def test_as_dict_not_raw(self):
        test_conf = AirflowConfigParser()
        raw_dict = test_conf.as_dict(raw=False)
        assert "%%" not in raw_dict["logging"]["simple_log_format"]

    def test_default_value_raw(self):
        test_conf = AirflowConfigParser()
        log_format = test_conf.get_default_value("logging", "simple_log_format", raw=True)
        assert "%%" in log_format

    def test_default_value_not_raw(self):
        test_conf = AirflowConfigParser()
        log_format = test_conf.get_default_value("logging", "simple_log_format", raw=False)
        assert "%%" not in log_format

    def test_default_value_raw_with_fallback(self):
        test_conf = AirflowConfigParser()
        log_format = test_conf.get_default_value("logging", "missing", fallback="aa %%", raw=True)
        assert "%%" in log_format

    def test_default_value_not_raw_with_fallback(self):
        test_conf = AirflowConfigParser()
        log_format = test_conf.get_default_value("logging", "missing", fallback="aa %%", raw=False)
        # Note that fallback is never interpolated so we expect the value passed as-is
        assert "%%" in log_format

    def test_written_defaults_are_raw_for_defaults(self):
        test_conf = AirflowConfigParser()
        with StringIO() as f:
            test_conf.write(f, only_defaults=True)
            string_written = f.getvalue()
        assert "%%(asctime)s" in string_written

    def test_written_defaults_are_raw_for_non_defaults(self):
        test_conf = AirflowConfigParser()
        with StringIO() as f:
            test_conf.write(f)
            string_written = f.getvalue()
        assert "%%(asctime)s" in string_written

    def test_get_sections_including_defaults(self):
        airflow_cfg = AirflowConfigParser()
        airflow_cfg.remove_all_read_configurations()
        default_sections = airflow_cfg.get_sections_including_defaults()
        assert "core" in default_sections
        assert "test-section" not in default_sections
        airflow_cfg.add_section("test-section")
        airflow_cfg.set("test-section", "test-key", "test-value")
        all_sections_including_defaults = airflow_cfg.get_sections_including_defaults()
        assert "core" in all_sections_including_defaults
        assert "test-section" in all_sections_including_defaults
        airflow_cfg.add_section("core")
        airflow_cfg.set("core", "new-test-key", "test-value")
        all_sections_including_defaults = airflow_cfg.get_sections_including_defaults()
        assert "core" in all_sections_including_defaults
        assert "test-section" in all_sections_including_defaults
        assert sum(1 for section in all_sections_including_defaults if section == "core") == 1

    def test_get_options_including_defaults(self):
        airflow_cfg = AirflowConfigParser()
        airflow_cfg.remove_all_read_configurations()
        default_options = airflow_cfg.get_options_including_defaults("core")
        assert "hostname_callable" in default_options
        assert airflow_cfg.get("core", "hostname_callable") == "airflow.utils.net.getfqdn"
        assert "test-key" not in default_options
        no_options = airflow_cfg.get_options_including_defaults("test-section")
        assert no_options == []
        airflow_cfg.add_section("test-section")
        airflow_cfg.set("test-section", "test-key", "test-value")
        test_section_options = airflow_cfg.get_options_including_defaults("test-section")
        assert "test-key" in test_section_options
        assert airflow_cfg.get("core", "hostname_callable") == "airflow.utils.net.getfqdn"
        airflow_cfg.add_section("core")
        airflow_cfg.set("core", "new-test-key", "test-value")
        airflow_cfg.set("core", "hostname_callable", "test-fn")
        all_core_options_including_defaults = airflow_cfg.get_options_including_defaults("core")
        assert "new-test-key" in all_core_options_including_defaults
        assert "dags_folder" in all_core_options_including_defaults
        assert airflow_cfg.get("core", "new-test-key") == "test-value"
        assert airflow_cfg.get("core", "hostname_callable") == "test-fn"
        assert sum(1 for option in all_core_options_including_defaults if option == "hostname_callable") == 1

    def test_get_options_including_deprecated_defaults_should_skip(self, tmp_path):
        # 1. Import the real function before patching
        from airflow.configuration import _default_config_file_path as real_default_config_file_path

        config_yaml_with_deprecated = textwrap.dedent(
            """
        test_deprecated_section:
          description: Test section with deprecated options
          options:
            key_without_deprecation:
              type: string
              default: value1
            key_with_version_deprecated:
              type: string
              default: value2
              version_deprecated: 3.0.0
            key_with_deprecation_reason:
              type: string
              default: value3
              deprecation_reason: This key is deprecated.
            key_with_both_deprecation:
              type: string
              default: value4
              version_deprecated: 3.0.0
              deprecation_reason: This key is deprecated.
        """
        )

        # mock _default_config_file_path with tmp file containing above yaml
        config_file = tmp_path / "config.yml"
        config_file.write_text(config_yaml_with_deprecated)

        # 2. Define the side effect using the captured 'real' function
        def custom_default_config_file_path(file_name):
            if file_name == "config.yml":
                return os.fspath(config_file)
            return real_default_config_file_path(file_name)

        # 3. Apply the patch via context manager using the side_effect
        with mock.patch(
            "airflow.configuration._default_config_file_path", side_effect=custom_default_config_file_path
        ):
            # act
            airflow_cfg = AirflowConfigParser()

            assert airflow_cfg.has_option("test_deprecated_section", "key_without_deprecation")
            for deprecated_key in [
                "key_with_version_deprecated",
                "key_with_deprecation_reason",
                "key_with_both_deprecation",
            ]:
                assert not airflow_cfg.has_option("test_deprecated_section", deprecated_key)


def test_airflow_deprecation_warnings_attributed_to_dag_file_are_shown():
    """Runs in a subprocess because pytest replaces the warning filters a process starts with."""
    script = textwrap.dedent(
        """
        import warnings

        from airflow.exceptions import AirflowProviderDeprecationWarning, RemovedInAirflow4Warning

        with warnings.catch_warnings(record=True) as shown:
            for category in (DeprecationWarning, AirflowProviderDeprecationWarning, RemovedInAirflow4Warning):
                warnings.warn_explicit(
                    "deprecated",
                    category,
                    filename="/dags/my_dag.py",
                    lineno=1,
                    module="unusual_prefix_0123_my_dag",
                )
        print(",".join(w.category.__name__ for w in shown))
        """
    )
    env = {key: value for key, value in os.environ.items() if key != "PYTHONWARNINGS"}

    result = subprocess.run(
        [sys.executable, "-c", script], env=env, capture_output=True, text=True, check=True
    )

    assert result.stdout.splitlines()[-1].split(",") == [
        "AirflowProviderDeprecationWarning",
        "RemovedInAirflow4Warning",
    ]


@skip_if_force_lowest_dependencies_marker
def test_sensitive_values():
    from airflow.settings import conf

    # this list was hardcoded prior to 2.6.2
    # included here to avoid regression in refactor
    # inclusion of keys ending in "password" or "kwargs" is automated from 2.6.2
    # items not matching this pattern must be added here manually
    sensitive_values = {
        ("database", "sql_alchemy_conn"),
        ("database", "sql_alchemy_conn_async"),
        ("core", "fernet_key"),
        ("core", "sql_alchemy_conn"),  # NOTE: Added for 3.2.1
        ("dag_processor", "dag_bundle_config_list"),
        ("api_auth", "jwt_secret"),
        ("api", "secret_key"),
        ("secrets", "backend_kwargs"),
        ("sentry", "sentry_dsn"),
        ("database", "sql_alchemy_engine_args"),
        ("keycloak_auth_manager", "client_secret"),
        ("celery_broker_transport_options", "sentinel_kwargs"),
        ("celery", "broker_url"),
        ("celery", "flower_basic_auth"),
        ("celery", "result_backend"),
        ("elasticsearch", "host"),
        ("elasticsearch_configs", "api_key"),
        ("elasticsearch_configs", "basic_auth"),
        ("elasticsearch_configs", "bearer_auth"),
        ("elasticsearch_configs", "http_auth"),
        ("opensearch", "username"),
        ("opensearch", "password"),
        ("opensearch_configs", "http_auth"),
        ("webserver", "secret_key"),
    }
    all_keys = {(s, k) for s, v in conf.configuration_description.items() for k in v["options"]}
    suspected_sensitive = {(s, k) for (s, k) in all_keys if k.endswith(("password", "kwargs"))}
    exclude_list = {
        ("aws_batch_executor", "submit_job_kwargs"),
        ("kubernetes_executor", "delete_option_kwargs"),
        ("aws_ecs_executor", "run_task_kwargs"),  # Only a constrained set of values, none are sensitive
    }
    suspected_sensitive -= exclude_list
    sensitive_values.update(suspected_sensitive)
    assert sensitive_values == conf.sensitive_config_values


@skip_if_force_lowest_dependencies_marker
def test_provider_configuration_toggle_with_context_manager():
    """Test that make_sure_configuration_loaded toggles provider config on/off."""
    from airflow.settings import conf

    assert conf._use_providers_configuration is True
    # With providers enabled, the provider value is returned via the fallback lookup chain.
    assert conf.get("celery", "celery_app_name") == "airflow.providers.celery.executors.celery_executor"

    with conf.make_sure_configuration_loaded(with_providers=False):
        assert conf._use_providers_configuration is False
        with pytest.raises(
            AirflowConfigException,
            match=re.escape("section/key [celery/celery_app_name] not found in config"),
        ):
            conf.get("celery", "celery_app_name")
    # After the context manager exits, provider config is restored.
    assert conf._use_providers_configuration is True
    assert conf.get("celery", "celery_app_name") == "airflow.providers.celery.executors.celery_executor"


@skip_if_force_lowest_dependencies_marker
def test_provider_sections_do_not_overlap_with_core():
    """Test that provider config sections don't overlap with core configuration sections."""
    from airflow.settings import conf

    core_sections = set(conf._configuration_description.keys())
    provider_sections = set(conf._provider_metadata_configuration_description.keys())
    overlap = core_sections & provider_sections
    assert not overlap, (
        f"Provider configuration sections overlap with core sections: {overlap}. "
        "Providers must only add new sections, not contribute to existing ones."
    )


@pytest.mark.parametrize(
    ("sqlite_version_info", "expect_error"),
    [
        ((3, 15, 0), False),
        ((3, 14, 9), True),
    ],
)
def test_validate_sqlite3_version(sqlite_version_info, expect_error, monkeypatch):
    """_validate_sqlite3_version compares against sqlite3.sqlite_version_info, not a parsed string."""
    monkeypatch.setenv("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "sqlite:////tmp/airflow.db")
    test_conf = AirflowConfigParser()
    with mock.patch("sqlite3.sqlite_version_info", sqlite_version_info):
        if expect_error:
            with pytest.raises(AirflowConfigException, match="SQLite C library too old"):
                test_conf._validate_sqlite3_version()
        else:
            test_conf._validate_sqlite3_version()


@skip_if_force_lowest_dependencies_marker
class TestProviderConfigPriority:
    """Tests that conf.get and conf.has_option respect provider metadata and cfg fallbacks with correct priority."""

    @pytest.mark.parametrize(
        ("section", "option", "expected"),
        PROVIDER_METADATA_CONFIG_OPTIONS,
        ids=[f"{s}.{o}" for s, o, _ in PROVIDER_METADATA_CONFIG_OPTIONS],
    )
    def test_get_returns_provider_metadata_value(self, section, option, expected):
        """conf.get returns provider metadata (provider.yaml) values."""
        from airflow.settings import conf

        assert conf.get(section, option) == expected

    @pytest.mark.parametrize(
        ("section", "option", "expected"),
        CFG_FALLBACK_CONFIG_OPTIONS,
        ids=[f"{s}.{o}" for s, o, _ in CFG_FALLBACK_CONFIG_OPTIONS],
    )
    def test_cfg_fallback_has_expected_value(self, section, option, expected):
        """provider_config_fallback_defaults.cfg contains expected default values."""
        from airflow.settings import conf

        assert conf.get_from_provider_cfg_config_fallback_defaults(section, option) == expected

    @pytest.mark.parametrize(
        ("section", "option", "expected"),
        PROVIDER_METADATA_CONFIG_OPTIONS,
        ids=[f"{s}.{o}" for s, o, _ in PROVIDER_METADATA_CONFIG_OPTIONS],
    )
    def test_has_option_true_for_provider_metadata(self, section, option, expected):
        """conf.has_option returns True for options defined in provider metadata."""
        from airflow.settings import conf

        assert conf.has_option(section, option) is True

    @pytest.mark.parametrize(
        ("section", "option", "expected"),
        CFG_FALLBACK_CONFIG_OPTIONS,
        ids=[f"{s}.{o}" for s, o, _ in CFG_FALLBACK_CONFIG_OPTIONS],
    )
    def test_has_option_true_for_cfg_fallback(self, section, option, expected):
        """conf.has_option returns True for options in provider_config_fallback_defaults.cfg."""
        from airflow.settings import conf

        assert conf.has_option(section, option) is True

    def test_has_option_false_for_nonexistent_option(self):
        """conf.has_option returns False for options not in any source."""
        from airflow.settings import conf

        assert conf.has_option("celery", "totally_nonexistent_option_xyz") is False

    @pytest.mark.parametrize(
        ("section", "option", "metadata_value", "cfg_value"),
        PROVIDER_METADATA_OVERRIDES_CFG_FALLBACK,
        ids=[f"{s}.{o}" for s, o, _, _ in PROVIDER_METADATA_OVERRIDES_CFG_FALLBACK],
    )
    def test_provider_metadata_overrides_cfg_fallback(self, section, option, metadata_value, cfg_value):
        """Provider metadata values take priority over provider_config_fallback_defaults.cfg values."""
        from airflow.settings import conf

        assert conf.get(section, option) == metadata_value
        assert conf.get_from_provider_cfg_config_fallback_defaults(section, option) == cfg_value

    @pytest.mark.parametrize(
        ("section", "option", "metadata_value", "cfg_value"),
        PROVIDER_METADATA_OVERRIDES_CFG_FALLBACK,
        ids=[f"{s}.{o}" for s, o, _, _ in PROVIDER_METADATA_OVERRIDES_CFG_FALLBACK],
    )
    def test_get_default_value_priority(self, section, option, metadata_value, cfg_value):
        """get_default_value checks provider metadata before cfg fallback."""
        from airflow.settings import conf

        assert conf.get_default_value(section, option) == metadata_value

    @pytest.mark.parametrize(
        ("section", "option", "expected"),
        CFG_FALLBACK_CONFIG_OPTIONS + PROVIDER_METADATA_CONFIG_OPTIONS,
        ids=[f"{s}.{o}" for s, o, _ in CFG_FALLBACK_CONFIG_OPTIONS + PROVIDER_METADATA_CONFIG_OPTIONS],
    )
    def test_providers_disabled_dont_get_cfg_defaults_or_provider_metadata(self, section, option, expected):
        """With providers disabled, conf.get raises for provider-only options."""
        test_conf = create_fresh_airflow_config()
        with test_conf.make_sure_configuration_loaded(with_providers=False):
            with pytest.raises(
                AirflowConfigException,
                match=re.escape(f"section/key [{section}/{option}] not found in config"),
            ):
                test_conf.get(section, option)

    def test_provider_section_absent_when_providers_disabled(self):
        """Provider-contributed sections are excluded from configuration_description when providers disabled."""
        test_conf = create_fresh_airflow_config()
        with test_conf.make_sure_configuration_loaded(with_providers=False):
            desc = test_conf.configuration_description
            provider_only_sections = set(test_conf._provider_metadata_configuration_description.keys())
            for section in provider_only_sections:
                if section not in test_conf._configuration_description:
                    assert section not in desc

    @pytest.mark.parametrize(
        ("section", "option", "expected"),
        CFG_FALLBACK_CONFIG_OPTIONS,
        ids=[f"{s}.{o}" for s, o, _ in CFG_FALLBACK_CONFIG_OPTIONS],
    )
    def test_has_option_returns_false_for_cfg_fallback_when_providers_disabled(
        self, section, option, expected
    ):
        """With providers disabled, conf.has_option returns False for cfg-fallback-only options."""
        test_conf = create_fresh_airflow_config()
        with test_conf.make_sure_configuration_loaded(with_providers=False):
            assert test_conf.has_option(section, option) is False

    @pytest.mark.parametrize(
        ("section", "option", "expected"),
        PROVIDER_METADATA_CONFIG_OPTIONS,
        ids=[f"{s}.{o}" for s, o, _ in PROVIDER_METADATA_CONFIG_OPTIONS],
    )
    def test_has_option_returns_false_for_provider_metadata_when_providers_disabled(
        self, section, option, expected
    ):
        """With providers disabled, conf.has_option returns False for provider-metadata-only options."""
        test_conf = create_fresh_airflow_config()
        with test_conf.make_sure_configuration_loaded(with_providers=False):
            assert test_conf.has_option(section, option) is False

    def test_env_var_overrides_provider_values(self):
        """Environment variables override both provider metadata and cfg fallback values."""
        from airflow.settings import conf

        with mock.patch.dict("os.environ", {"AIRFLOW__CELERY__CELERY_APP_NAME": "env_override"}):
            assert conf.get("celery", "celery_app_name") == "env_override"

    def test_user_config_overrides_provider_values(self):
        """User-set config values (airflow.cfg) override provider defaults."""
        from airflow.settings import conf

        custom_value = "my_custom.celery_executor"
        with conf_vars({("celery", "celery_app_name"): custom_value}):
            assert conf.get("celery", "celery_app_name") == custom_value

    def test_getsection_returns_env_var_only_provider_section(self, monkeypatch):
        """Env vars are picked up for a provider section whose keys all default to None."""
        from airflow.settings import conf

        monkeypatch.setenv("AIRFLOW__CELERY_BROKER_TRANSPORT_OPTIONS__VISIBILITY_TIMEOUT", "21600")
        monkeypatch.setenv("AIRFLOW__CELERY_BROKER_TRANSPORT_OPTIONS__MASTER_NAME", "mymaster")

        section = conf.getsection("celery_broker_transport_options")

        assert section is not None
        assert section["visibility_timeout"] == 21600
        assert section["master_name"] == "mymaster"

    def test_getsection_returns_env_var_only_provider_section_via_cfg_fallback(self, monkeypatch):
        """Env vars are picked up for a section that lives only in provider cfg fallback defaults."""
        from airflow.settings import conf

        monkeypatch.setenv("AIRFLOW__ELASTICSEARCH__END_OF_LOG_MARK", "env_override_mark")

        section = conf.getsection("elasticsearch")

        assert section is not None
        assert section["end_of_log_mark"] == "env_override_mark"

    def test_getsection_returns_none_for_truly_unknown_section(self):
        """Sections not declared anywhere and with no env vars still return None."""
        from airflow.settings import conf

        assert conf.getsection("section_that_does_not_exist_anywhere") is None


# Technically it's not a DB test, but we want to make sure it's not interfering with xdist non-db tests
# Because the `_cleanup` method might cause side-effect for parallel-run tests
@pytest.mark.db_test
class TestWriteDefaultAirflowConfigurationIfNeeded:
    @pytest.fixture(autouse=True)
    def setup_test_cases(self, tmp_path_factory):
        self.test_airflow_home = tmp_path_factory.mktemp("airflow_home")
        self.test_airflow_config = self.test_airflow_home / "airflow.cfg"
        self.test_non_relative_path = tmp_path_factory.mktemp("other")

        with pytest.MonkeyPatch.context() as monkeypatch_ctx:
            self.monkeypatch = monkeypatch_ctx
            self.patch_airflow_home(self.test_airflow_home)
            self.patch_airflow_config(self.test_airflow_config)
            yield
            # make sure any side effects of "write_default_airflow_configuration_if_needed" are removed
            ProvidersManager()._cleanup()

    def patch_airflow_home(self, airflow_home):
        self.monkeypatch.setattr("airflow.configuration.AIRFLOW_HOME", os.fspath(airflow_home))

    def patch_airflow_config(self, airflow_config):
        self.monkeypatch.setattr("airflow.configuration.AIRFLOW_CONFIG", os.fspath(airflow_config))

    def test_default(self):
        """Test write default config in `${AIRFLOW_HOME}/airflow.cfg`."""
        assert not self.test_airflow_config.exists()
        try:
            write_default_airflow_configuration_if_needed()
            assert self.test_airflow_config.exists()
        finally:
            self.test_airflow_config.unlink()

    @pytest.mark.parametrize(
        "relative_to_airflow_home",
        [
            pytest.param(True, id="relative-to-airflow-home"),
            pytest.param(False, id="non-relative-to-airflow-home"),
        ],
    )
    def test_config_already_created(self, relative_to_airflow_home):
        if relative_to_airflow_home:
            test_airflow_config = self.test_airflow_home / "test-existed-config"
        else:
            test_airflow_config = self.test_non_relative_path / "test-existed-config"

        test_airflow_config.write_text("foo=bar")
        write_default_airflow_configuration_if_needed()
        assert test_airflow_config.read_text() == "foo=bar"

    def test_config_path_relative(self):
        """Test write default config in path relative to ${AIRFLOW_HOME}."""
        test_airflow_config_parent = self.test_airflow_home / "config"
        test_airflow_config = test_airflow_config_parent / "test-airflow.config"
        self.patch_airflow_config(test_airflow_config)

        assert not test_airflow_config_parent.exists()
        assert not test_airflow_config.exists()
        write_default_airflow_configuration_if_needed()
        assert test_airflow_config.exists()

    def test_config_path_non_relative_directory_exists(self):
        """Test write default config in path non-relative to ${AIRFLOW_HOME} and directory exists."""
        test_airflow_config_parent = self.test_non_relative_path
        test_airflow_config = test_airflow_config_parent / "test-airflow.cfg"
        self.patch_airflow_config(test_airflow_config)

        assert test_airflow_config_parent.exists()
        assert not test_airflow_config.exists()
        write_default_airflow_configuration_if_needed()
        assert test_airflow_config.exists()

    def test_config_path_non_relative_directory_not_exists(self):
        """Test raise an error if path to config non-relative to ${AIRFLOW_HOME} and directory not exists."""
        test_airflow_config_parent = self.test_non_relative_path / "config"
        test_airflow_config = test_airflow_config_parent / "test-airflow.cfg"
        self.patch_airflow_config(test_airflow_config)

        assert not test_airflow_config_parent.exists()
        assert not test_airflow_config.exists()
        with pytest.raises(FileNotFoundError, match="not exists and it is not relative to"):
            write_default_airflow_configuration_if_needed()
        assert not test_airflow_config.exists()
        assert not test_airflow_config_parent.exists()

    def test_config_paths_is_directory(self):
        """Test raise an error if AIRFLOW_CONFIG is a directory."""
        test_airflow_config = self.test_airflow_home / "config-dir"
        test_airflow_config.mkdir()
        self.patch_airflow_config(test_airflow_config)

        with pytest.raises(IsADirectoryError, match="configuration file, but got a directory"):
            write_default_airflow_configuration_if_needed()

    @conf_vars({("mysection1", "mykey1"): "supersecret1", ("mysection2", "mykey2"): "supersecret2"})
    @patch.object(
        conf,
        "sensitive_config_values",
        new_callable=lambda: [("mysection1", "mykey1"), ("mysection2", "mykey2")],
    )
    def test_mask_conf_values(self, mock_sensitive_config_values):
        with (
            patch("airflow._shared.secrets_masker.mask_secret") as mock_mask_secret_core,
            patch("airflow.sdk.log.mask_secret") as mock_mask_secret_sdk,
        ):
            conf.mask_secrets()

            mock_mask_secret_core.assert_any_call("supersecret1")
            mock_mask_secret_core.assert_any_call("supersecret2")
            assert mock_mask_secret_core.call_count == 2

            mock_mask_secret_sdk.assert_any_call("supersecret1")
            mock_mask_secret_sdk.assert_any_call("supersecret2")
            assert mock_mask_secret_sdk.call_count == 2


@pytest.mark.parametrize("variant", ["core", "task-sdk"])
def test_mask_secrets_tolerates_a_missing_bundle_command_only(variant, monkeypatch, tmp_path):
    parser = create_fresh_airflow_config(variant)
    monkeypatch.delenv("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", raising=False)
    monkeypatch.setenv(
        "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST_CMD", str(tmp_path / "missing-bundles")
    )
    parser.mask_secrets()

    monkeypatch.delenv("AIRFLOW__CORE__FERNET_KEY", raising=False)
    monkeypatch.setenv("AIRFLOW__CORE__FERNET_KEY_CMD", str(tmp_path / "missing-fernet-key"))
    with pytest.raises(FileNotFoundError, match="missing-fernet-key"):
        parser.mask_secrets()


def test_default_api_secret_key_length():
    assert len(SECRET_KEY) >= 64


def test_load_test_config_generates_jwt_secret(monkeypatch):
    monkeypatch.setattr("airflow.configuration._SecretKeys.fernet_key", "")
    monkeypatch.setattr("airflow.configuration._SecretKeys.jwt_secret_key", "")
    test_conf = AirflowConfigParser()

    test_conf.load_test_config()

    assert len(test_conf.get("api_auth", "jwt_secret")) >= 64


@conf_vars({("core", "unit_test_mode"): "False"})
def test_write_default_config_contains_generated_secrets(tmp_path, monkeypatch):
    import airflow.configuration

    cfgpath = tmp_path / "airflow-gneerated.cfg"
    # Patch these globals so it gets reverted by monkeypath after this test is over.
    monkeypatch.setattr(airflow.configuration._SecretKeys, "fernet_key", "")
    monkeypatch.setattr(airflow.configuration._SecretKeys, "jwt_secret_key", "")
    monkeypatch.setattr(airflow.configuration, "AIRFLOW_CONFIG", str(cfgpath))

    # Create a new global conf object so our changes don't persist
    localconf: AirflowConfigParser = airflow.configuration.initialize_config()
    monkeypatch.setattr(airflow.configuration, "conf", localconf)

    airflow.configuration.write_default_airflow_configuration_if_needed()

    assert cfgpath.is_file()

    lines = cfgpath.read_text().splitlines()

    assert airflow.configuration._SecretKeys.fernet_key
    assert len(airflow.configuration._SecretKeys.jwt_secret_key) >= 64

    fernet_line = next(line for line in lines if line.startswith("fernet_key = "))
    jwt_secret_line = next(line for line in lines if line.startswith("jwt_secret = "))

    assert fernet_line == f"fernet_key = {airflow.configuration._SecretKeys.fernet_key}"
    assert jwt_secret_line == f"jwt_secret = {airflow.configuration._SecretKeys.jwt_secret_key}"


@conf_vars({("core", "fernet_key"): ""})
def test_ensure_fernet_is_generated(tmp_path, monkeypatch: pytest.MonkeyPatch):
    import airflow.configuration

    cfgpath = tmp_path / "airflow-not-existing.cfg"
    monkeypatch.setattr(airflow.configuration, "AIRFLOW_CONFIG", str(cfgpath))

    airflow.configuration.write_default_airflow_configuration_if_needed()

    assert airflow.configuration._SecretKeys.fernet_key
    assert airflow.configuration._SecretKeys.fernet_key != "None"
