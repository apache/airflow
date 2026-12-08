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

import importlib
import json
import sys
from unittest import mock

import pytest
from botocore.config import Config
from botocore.exceptions import EndpointConnectionError

from tests_common.test_utils.markers import skip_module_on_python_315_without

skip_module_on_python_315_without("duckdb")

import duckdb  # noqa: E402

from airflow.models.connection import Connection  # noqa: E402
from airflow.providers.amazon.aws.hooks.duckdb import AwsDuckDBHook  # noqa: E402
from airflow.providers.amazon.aws.utils.connection_wrapper import AwsConnectionWrapper  # noqa: E402
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException  # noqa: E402
from airflow.providers.duckdb.hooks.duckdb import DuckDBHook  # noqa: E402
from airflow.providers.duckdb.operators.duckdb import DuckDBExecuteQueryOperator  # noqa: E402

GET_CONNECTION = "airflow.providers.common.compat.sdk.BaseHook.get_connection"
AWS_BASE_HOOK = "airflow.providers.amazon.aws.hooks.duckdb.AwsBaseHook"
STS_HOOK = "airflow.providers.amazon.aws.hooks.duckdb.StsHook"
ARN = "arn:aws:sts::123456789012:assumed-role/airflow-worker/session"
S3_VPC_ENDPOINT = "https://bucket.vpce-1a2b3c4d-5e6f.s3.us-east-1.vpce.amazonaws.com"
AWS_KEYS = {"login": "AKIA", "password": "s"}

try:
    from airflow.sdk.exceptions import AirflowNotFoundException
except ImportError:
    from airflow.exceptions import AirflowNotFoundException  # type: ignore[no-redef]


@pytest.fixture
def aws_base_hook():
    """Patch AwsBaseHook so no AWS calls or connections are needed."""
    with mock.patch(AWS_BASE_HOOK, spec=True) as patched:
        instance = patched.return_value
        instance.region_name = "us-west-2"
        instance.conn_config = AwsConnectionWrapper(conn=None)
        credentials = instance.get_credentials.return_value
        credentials.access_key = "AKIAEXAMPLE"
        credentials.secret_key = "secret"
        credentials.token = None
        yield instance


@pytest.fixture
def no_duckdb_connection():
    with mock.patch(GET_CONNECTION, side_effect=AirflowNotFoundException("nope"), autospec=True) as patched:
        yield patched


def secret_statement(hook) -> str:
    """Run configure_secrets against a fake connection and return the statement it issued."""
    conn = mock.MagicMock()
    hook.configure_secrets(conn)
    if not conn.execute.call_args_list:
        return ""
    return conn.execute.call_args_list[-1].args[0]


class TestAwsDuckDBHookConnectionType:
    """The connection type is the integration point: it is how the generic operator reaches this hook."""

    def test_declares_its_own_connection_type(self):
        assert AwsDuckDBHook.conn_type == "duckdb_aws"
        assert AwsDuckDBHook.conn_type != DuckDBHook.conn_type
        assert AwsDuckDBHook.default_conn_name == "duckdb_aws_default"

    def test_reuses_the_duckdb_connection_id_attribute(self):
        """``Connection.get_hook`` passes the conn id under this name, so it has to keep matching."""
        assert AwsDuckDBHook.conn_name_attr == DuckDBHook.conn_name_attr

    def test_the_generic_operator_resolves_this_hook_from_the_connection(self):
        """
        The whole point of the connection type: no AWS-specific operator.

        A Dag author swaps from local DuckDB to DuckDB on S3 by pointing the same operator at a
        ``duckdb_aws`` connection.
        """
        connection = Connection(conn_id="aws_duck", conn_type=AwsDuckDBHook.conn_type)
        operator = DuckDBExecuteQueryOperator(task_id="t", sql="SELECT 1", conn_id="aws_duck")
        with (
            mock.patch(GET_CONNECTION, return_value=connection, autospec=True),
            mock.patch(
                "airflow.providers.common.compat.sdk.BaseHook.get_connection", return_value=connection
            ),
        ):
            hook = operator.get_db_hook()

        assert isinstance(hook, AwsDuckDBHook)
        assert hook.get_conn_id() == "aws_duck"

    def test_ui_hides_the_fields_it_does_not_use(self):
        behaviour = AwsDuckDBHook.get_ui_field_behaviour()
        assert set(behaviour["hidden_fields"]) == {"login", "password", "port", "schema"}
        assert behaviour["relabeling"] == {"host": "Database path"}


@pytest.mark.usefixtures("no_duckdb_connection")
class TestAwsDuckDBHookImport:
    def test_duckdb_is_not_imported_without_the_duckdb_provider(self):
        """Importing duckdb starts a thread pool that crashes forked processes, like gunicorn workers."""
        with mock.patch.dict(sys.modules, {"airflow.providers.duckdb.hooks.duckdb": None}):
            del sys.modules["duckdb"]
            del sys.modules["airflow.providers.amazon.aws.hooks.duckdb"]
            with pytest.raises(AirflowOptionalProviderFeatureException):
                importlib.import_module("airflow.providers.amazon.aws.hooks.duckdb")
            assert "duckdb" not in sys.modules


class TestAwsDuckDBHookExtensions:
    def test_httpfs_and_aws_extensions_are_required(self, aws_base_hook):
        assert AwsDuckDBHook().get_extensions() == ["httpfs", "aws"]

    def test_required_extensions_are_kept_when_more_are_requested(self, aws_base_hook):
        assert AwsDuckDBHook(extensions=["iceberg"]).get_extensions() == ["httpfs", "aws", "iceberg"]

    def test_extension_downloads_are_enabled_for_aws(self, aws_base_hook):
        """
        The AWS hook installs its required extensions, diverging from the generic hook's default.

        Reaching for this hook implies an AWS environment where httpfs and aws should just work.
        """
        config = AwsDuckDBHook().get_connect_config()
        assert config["autoinstall_known_extensions"] is True
        assert config["autoload_known_extensions"] is True

    def test_extension_downloads_can_still_be_forbidden(self, aws_base_hook):
        config = AwsDuckDBHook(autoinstall_extensions=False).get_connect_config()
        assert config["autoinstall_known_extensions"] is False


@pytest.mark.usefixtures("no_duckdb_connection")
class TestAwsDuckDBHookCredentials:
    def test_credential_chain_is_the_default(self, aws_base_hook):
        statement = secret_statement(AwsDuckDBHook())
        assert "PROVIDER credential_chain" in statement
        assert "KEY_ID" not in statement

    @pytest.mark.parametrize(
        ("aws_conn", "hook_kwargs", "warns"),
        [
            pytest.param(AWS_KEYS, {}, True, id="keys"),
            pytest.param({"extra": '{"aws_session_token": "t"}'}, {}, True, id="session-token"),
            pytest.param({"extra": '{"role_arn": "arn:aws:iam::1:role/r"}'}, {}, True, id="role"),
            pytest.param({"extra": '{"profile_name": "p"}'}, {}, True, id="profile"),
            pytest.param({"extra": '{"region_name": "eu-west-1"}'}, {}, False, id="no-credentials"),
            pytest.param(None, {}, False, id="missing-connection"),
            pytest.param(AWS_KEYS, {"aws_conn_id": None}, False, id="no-aws-conn"),
            pytest.param(AWS_KEYS, {"credential_strategy": "credential_chain"}, False, id="chain"),
            pytest.param(AWS_KEYS, {"credential_strategy": "config"}, False, id="config"),
        ],
    )
    def test_warns_when_the_aws_connection_credentials_are_not_used(
        self, aws_base_hook, aws_conn, hook_kwargs, warns
    ):
        conn = Connection(conn_id="aws_default", conn_type="aws", **aws_conn) if aws_conn else None
        aws_base_hook.conn_config = AwsConnectionWrapper(conn)
        hook = AwsDuckDBHook(**hook_kwargs)
        with mock.patch.object(AwsDuckDBHook, "log") as mock_log:
            statement = secret_statement(hook)
            secret_statement(hook)  # As a second get_conn() would: the warning is once per hook.
        assert mock_log.warning.call_args_list == ([mock.call(mock.ANY, "aws_default")] if warns else [])
        if "credential_strategy" not in hook_kwargs:  # The secret is the same as before the warning.
            assert statement == (
                "CREATE OR REPLACE SECRET airflow_aws "
                "(TYPE s3, PROVIDER credential_chain, REFRESH 'auto', REGION 'us-west-2');"
            )

    def test_credential_chain_does_not_resolve_credentials_itself(self, aws_base_hook):
        """The point of credential_chain: nothing secret is materialised into the SQL statement."""
        secret_statement(AwsDuckDBHook())
        aws_base_hook.get_credentials.assert_not_called()

    def test_credential_chain_secret_refreshes_expired_credentials(self, aws_base_hook):
        assert "REFRESH 'auto'" in secret_statement(AwsDuckDBHook())

    def test_explicit_chain_is_passed_through(self, aws_base_hook):
        statement = secret_statement(AwsDuckDBHook(credential_chain="env;instance"))
        assert "CHAIN 'env;instance'" in statement

    def test_config_strategy_writes_the_credentials_into_the_secret(self, aws_base_hook):
        statement = secret_statement(AwsDuckDBHook(credential_strategy="config"))
        assert "PROVIDER config" in statement
        assert "KEY_ID 'AKIAEXAMPLE'" in statement
        assert "SECRET 'secret'" in statement
        assert "SESSION_TOKEN" not in statement

    def test_config_strategy_includes_a_session_token_when_present(self, aws_base_hook):
        aws_base_hook.get_credentials.return_value.token = "token123"
        statement = secret_statement(AwsDuckDBHook(credential_strategy="config"))
        assert "SESSION_TOKEN 'token123'" in statement

    def test_quotes_in_credentials_cannot_break_out_of_the_literal(self, aws_base_hook):
        aws_base_hook.get_credentials.return_value.secret_key = "abc' OR '1'='1"
        statement = secret_statement(AwsDuckDBHook(credential_strategy="config"))
        assert "SECRET 'abc'' OR ''1''=''1'" in statement

    def test_strategy_none_creates_no_secret(self, aws_base_hook):
        assert secret_statement(AwsDuckDBHook(credential_strategy="none")) == ""

    def test_unknown_strategy_is_rejected(self, aws_base_hook):
        with pytest.raises(ValueError, match="Unknown credential_strategy"):
            secret_statement(AwsDuckDBHook(credential_strategy="magic"))

    def test_secret_name_is_validated(self, aws_base_hook):
        with pytest.raises(ValueError, match="Invalid DuckDB secret name"):
            secret_statement(AwsDuckDBHook(secret_name="a); DROP TABLE t; --"))

    def test_secret_name_is_used(self, aws_base_hook):
        statement = secret_statement(AwsDuckDBHook(secret_name="my_secret"))
        assert statement.startswith("CREATE OR REPLACE SECRET my_secret (")

    @pytest.mark.parametrize(
        ("strategy", "tolerated"),
        [
            pytest.param("credential_chain", True, id="chain-warns"),
            pytest.param("config", False, id="config-raises"),
        ],
    )
    def test_secret_creation_failure_depends_on_the_strategy(self, aws_base_hook, strategy, tolerated):
        """
        DuckDB 1.4+ resolves the credential chain when the secret is created, not when S3 is read.

        A chain that finds nothing is not a misconfiguration, so it must not stop the connection
        opening. Explicit keys failing is a misconfiguration and must.
        """
        conn = mock.MagicMock()
        conn.execute.side_effect = duckdb.Error("Secret Validation Failure")
        hook = AwsDuckDBHook(credential_strategy=strategy)
        with mock.patch.object(AwsDuckDBHook, "log") as mock_log:
            if tolerated:
                hook.configure_secrets(conn)
                mock_log.warning.assert_called_once()
            else:
                with pytest.raises(duckdb.Error):
                    hook.configure_secrets(conn)
                mock_log.warning.assert_not_called()


@pytest.mark.usefixtures("no_duckdb_connection")
class TestAwsDuckDBHookRegion:
    def test_region_comes_from_the_aws_connection_by_default(self, aws_base_hook):
        assert AwsDuckDBHook().get_region_name() == "us-west-2"
        assert "REGION 'us-west-2'" in secret_statement(AwsDuckDBHook())

    def test_region_argument_wins(self, aws_base_hook):
        assert AwsDuckDBHook(region_name="eu-central-1").get_region_name() == "eu-central-1"

    def test_no_region_clause_when_no_region_is_resolvable(self, aws_base_hook):
        aws_base_hook.region_name = None
        assert "REGION" not in secret_statement(AwsDuckDBHook())


class TestAwsDuckDBHookEndpoint:
    @pytest.mark.parametrize(
        ("endpoint_url", "expected_endpoint", "expects_plaintext"),
        [
            pytest.param("http://localhost:4566", "localhost:4566", True, id="http-with-port"),
            pytest.param(
                "https://s3.us-west-2.amazonaws.com", "s3.us-west-2.amazonaws.com", False, id="https"
            ),
            pytest.param("localhost:9000", "localhost:9000", False, id="bare-host-port"),
        ],
    )
    def test_endpoint_is_translated_into_secret_clauses(
        self, aws_base_hook, no_duckdb_connection, endpoint_url, expected_endpoint, expects_plaintext
    ):
        statement = secret_statement(AwsDuckDBHook(s3_endpoint_url=endpoint_url))
        assert f"ENDPOINT '{expected_endpoint}'" in statement
        assert "URL_STYLE 'path'" in statement
        assert ("USE_SSL false" in statement) is expects_plaintext

    def test_endpoint_falls_back_to_the_aws_connection(self, aws_base_hook, no_duckdb_connection):
        aws_base_hook.conn_config.endpoint_url = "http://localstack:4566"
        assert "ENDPOINT 'localstack:4566'" in secret_statement(AwsDuckDBHook())

    def test_no_endpoint_clauses_by_default(self, aws_base_hook, no_duckdb_connection):
        statement = secret_statement(AwsDuckDBHook())
        assert "ENDPOINT" not in statement
        assert "URL_STYLE" not in statement


class TestAwsDuckDBHookConnectionOverrides:
    """The DuckDB connection extra may override how AWS access is configured."""

    @staticmethod
    def duckdb_connection(**extra) -> Connection:
        return Connection(conn_id="duckdb_default", conn_type="duckdb", extra=json.dumps(extra))

    def test_credential_strategy_can_be_set_on_the_connection(self, aws_base_hook):
        with mock.patch(
            GET_CONNECTION, return_value=self.duckdb_connection(credential_strategy="none"), autospec=True
        ):
            assert secret_statement(AwsDuckDBHook()) == ""

    def test_credential_strategy_on_the_connection_silences_the_warning(self, aws_base_hook):
        aws_base_hook.conn_config = AwsConnectionWrapper(Connection(conn_type="aws", **AWS_KEYS))
        connection = self.duckdb_connection(credential_strategy="credential_chain")
        with (
            mock.patch(GET_CONNECTION, return_value=connection, autospec=True),
            mock.patch.object(AwsDuckDBHook, "log") as log,
        ):
            secret_statement(AwsDuckDBHook())
        log.warning.assert_not_called()

    def test_region_can_be_set_on_the_connection(self, aws_base_hook):
        with mock.patch(
            GET_CONNECTION, return_value=self.duckdb_connection(region_name="ap-south-1"), autospec=True
        ):
            assert AwsDuckDBHook().get_region_name() == "ap-south-1"

    def test_endpoint_can_be_set_on_the_connection(self, aws_base_hook):
        with mock.patch(
            GET_CONNECTION,
            return_value=self.duckdb_connection(endpoint_url="http://minio:9000"),
            autospec=True,
        ):
            assert "ENDPOINT 'minio:9000'" in secret_statement(AwsDuckDBHook())

    def test_secret_name_can_be_set_on_the_connection(self, aws_base_hook):
        with mock.patch(
            GET_CONNECTION, return_value=self.duckdb_connection(secret_name="from_extra"), autospec=True
        ):
            assert secret_statement(AwsDuckDBHook()).startswith("CREATE OR REPLACE SECRET from_extra (")

    def test_credential_chain_can_be_set_on_the_connection(self, aws_base_hook):
        with mock.patch(
            GET_CONNECTION,
            return_value=self.duckdb_connection(credential_chain="env;instance"),
            autospec=True,
        ):
            assert "CHAIN 'env;instance'" in secret_statement(AwsDuckDBHook())

    def test_aws_conn_id_defaults_to_aws_default(self, aws_base_hook, no_duckdb_connection):
        assert AwsDuckDBHook().aws_conn_id == "aws_default"

    def test_aws_conn_id_can_be_set_on_the_connection(self, aws_base_hook):
        with mock.patch(
            GET_CONNECTION, return_value=self.duckdb_connection(aws_conn_id="from_extra"), autospec=True
        ):
            assert AwsDuckDBHook().aws_conn_id == "from_extra"

    def test_aws_conn_id_null_on_the_connection_selects_the_ambient_environment(self, aws_base_hook):
        """
        ``None`` is a valid choice rather than the absence of one, so a null in the extra has to stick.

        Resolving it like the other parameters would read it as "not set" and quietly fall back to
        ``aws_default``, which is the opposite of what was asked for.
        """
        with mock.patch(GET_CONNECTION, return_value=self.duckdb_connection(aws_conn_id=None), autospec=True):
            assert AwsDuckDBHook().aws_conn_id is None

    @pytest.mark.parametrize("explicit", ["explicit_conn", None], ids=["a-name", "none"])
    def test_explicit_aws_conn_id_wins_over_the_connection(self, aws_base_hook, explicit):
        with mock.patch(
            GET_CONNECTION, return_value=self.duckdb_connection(aws_conn_id="from_extra"), autospec=True
        ):
            assert AwsDuckDBHook(aws_conn_id=explicit).aws_conn_id == explicit

    def test_s3_endpoint_url_can_be_set_on_the_connection(self, aws_base_hook):
        with mock.patch(
            GET_CONNECTION,
            return_value=self.duckdb_connection(s3_endpoint_url="http://minio:9000"),
            autospec=True,
        ):
            assert "ENDPOINT 'minio:9000'" in secret_statement(AwsDuckDBHook())

    def test_explicit_argument_wins_over_the_connection_extra(self, aws_base_hook):
        with mock.patch(
            GET_CONNECTION, return_value=self.duckdb_connection(secret_name="from_extra"), autospec=True
        ):
            statement = secret_statement(AwsDuckDBHook(secret_name="explicit"))
        assert statement.startswith("CREATE OR REPLACE SECRET explicit (")


class TestAwsDuckDBHookIdentityLookup:
    @pytest.mark.usefixtures("no_duckdb_connection")
    @pytest.mark.parametrize(
        ("hook_kwargs", "sts_conn_id"),
        [
            pytest.param({}, None, id="credential-chain"),
            pytest.param({"credential_strategy": "config"}, "aws_default", id="config"),
            pytest.param({"s3_endpoint_url": S3_VPC_ENDPOINT}, None, id="s3-vpc-endpoint"),
        ],
    )
    @mock.patch(STS_HOOK, autospec=True)
    def test_identity_is_logged(self, mock_sts_hook, aws_base_hook, hook_kwargs, sts_conn_id):
        aws_base_hook.config = Config(user_agent_extra="from-connection")
        mock_sts_hook.return_value.get_conn.return_value.get_caller_identity.return_value = {"Arn": ARN}

        with mock.patch.object(AwsDuckDBHook, "log") as mock_log:
            AwsDuckDBHook(**hook_kwargs).configure_secrets(mock.MagicMock(spec=duckdb.DuckDBPyConnection))

        mock_sts_hook.assert_called_once_with(
            aws_conn_id=sts_conn_id, region_name="us-west-2", config=mock.ANY
        )
        assert mock_sts_hook.call_args.kwargs["config"].user_agent_extra == "AwsDuckDBHook from-connection"
        mock_log.info.assert_any_call("AWS identity: %s", ARN)

    @pytest.mark.usefixtures("aws_base_hook", "no_duckdb_connection")
    @pytest.mark.parametrize(
        "hook_kwargs",
        [
            pytest.param({"credential_strategy": "none"}, id="no-s3-secret"),
            pytest.param({"s3_endpoint_url": "http://minio:9000"}, id="s3-compatible-endpoint"),
        ],
    )
    @mock.patch(STS_HOOK, autospec=True)
    def test_lookup_is_skipped_without_aws_s3(self, mock_sts_hook, hook_kwargs):
        AwsDuckDBHook(**hook_kwargs).configure_secrets(mock.MagicMock(spec=duckdb.DuckDBPyConnection))

        mock_sts_hook.assert_not_called()

    @pytest.mark.usefixtures("aws_base_hook", "no_duckdb_connection")
    @mock.patch(STS_HOOK, autospec=True)
    def test_lookup_is_tried_once_and_its_failure_is_ignored(self, mock_sts_hook):
        get_caller_identity = mock_sts_hook.return_value.get_conn.return_value.get_caller_identity
        get_caller_identity.side_effect = EndpointConnectionError(endpoint_url="https://sts.amazonaws.com")
        hook = AwsDuckDBHook()
        conn = mock.MagicMock(spec=duckdb.DuckDBPyConnection)

        hook.configure_secrets(conn)
        hook.configure_secrets(conn)

        get_caller_identity.assert_called_once_with()
