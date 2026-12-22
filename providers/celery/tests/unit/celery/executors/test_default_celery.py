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

import json
import os
import ssl
from importlib.util import find_spec
from unittest import mock

import pytest
from celery import Celery, current_app
from celery.contrib.testing.app import setup_default_app
from kombu import Connection
from sqlalchemy import event

from airflow.providers.celery.executors import default_celery
from airflow.providers.celery.executors.celery_executor_utils import create_celery_app
from airflow.providers.celery.executors.default_celery import (
    _broker_supports_visibility_timeout,
    _broker_transport_options,
    get_default_celery_config,
)
from airflow.providers.common.compat.sdk import AirflowException, conf

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS

if AIRFLOW_V_3_2_PLUS:
    from airflow.executors.base_executor import ExecutorConf

requires_psycopg3 = pytest.mark.skipif(
    not default_celery._USE_PSYCOPG3,
    reason="Psycopg3 result backends require psycopg and SQLAlchemy 2.0+",
)


class ConnectionAttemptIntercepted(Exception):
    pass


@pytest.fixture
def restore_current_celery_app():
    with setup_default_app(current_app._get_current_object()):
        yield


def get_backend_connect_kwargs(backend):
    engine = backend.session_manager.get_engine(backend.url, **backend.engine_options)
    connect_kwargs = {}

    @event.listens_for(engine, "do_connect")
    def capture_connect_kwargs(dialect, connection_record, args, kwargs):
        connect_kwargs.update(kwargs)
        raise ConnectionAttemptIntercepted

    try:
        with pytest.raises(ConnectionAttemptIntercepted):
            engine.connect()
        return engine.dialect.driver, connect_kwargs
    finally:
        engine.dispose()


@pytest.mark.usefixtures("restore_current_celery_app")
@pytest.mark.parametrize(
    ("result_backend", "expected_driver"),
    [
        pytest.param(None, "psycopg", marks=requires_psycopg3, id="derived-from-metadata"),
        pytest.param(
            "db+postgresql+psycopg://user:pass@host/db",
            "psycopg",
            marks=requires_psycopg3,
            id="explicit-psycopg",
        ),
        pytest.param(
            "db+postgresql://user:pass@host/db", "psycopg", marks=requires_psycopg3, id="explicit-driverless"
        ),
        pytest.param(
            "db+postgresql+psycopg2://user:pass@host/db",
            "psycopg2",
            marks=pytest.mark.skipif(find_spec("psycopg2") is None, reason="Psycopg 2 is not installed"),
            id="explicit-psycopg2",
        ),
    ],
)
@pytest.mark.parametrize(
    "engine_options",
    [
        pytest.param({}, id="default-options"),
        pytest.param({"pool_recycle": 1800, "connect_args": {"connect_timeout": 7}}, id="custom-options"),
    ],
)
def test_result_backend_disables_psycopg_preparation(result_backend, expected_driver, engine_options):
    expected_connect_args = {
        **({"prepare_threshold": None} if expected_driver == "psycopg" else {}),
        **engine_options.get("connect_args", {}),
    }
    expected_options = {**engine_options}
    if expected_connect_args:
        expected_options["connect_args"] = expected_connect_args

    with conf_vars(
        {
            # --skip-db-tests sets the deprecated [core] key, which takes precedence over [database].
            ("core", "sql_alchemy_conn"): None,
            ("database", "sql_alchemy_conn"): "postgresql://user:pass@host/db",
            ("celery", "result_backend"): result_backend,
            ("celery", "result_backend_sqlalchemy_engine_options"): json.dumps(engine_options),
            ("celery", "extra_celery_config"): '{"database_create_tables_at_setup": false}',
        }
    ):
        with create_celery_app(conf) as app:
            backend = app.backend
            driver, connect_kwargs = get_backend_connect_kwargs(backend)
            assert driver == expected_driver
            assert backend.engine_options == expected_options
            assert {key: connect_kwargs[key] for key in expected_connect_args} == expected_connect_args
            if expected_driver != "psycopg":
                assert "prepare_threshold" not in connect_kwargs


@requires_psycopg3
@pytest.mark.usefixtures("restore_current_celery_app")
@pytest.mark.parametrize("prepare_threshold", [None, 0, 5])
def test_result_backend_preserves_explicit_prepare_threshold(prepare_threshold):
    options = {
        "pool_recycle": 1800,
        "connect_args": {"prepare_threshold": prepare_threshold, "connect_timeout": 7},
    }
    with conf_vars(
        {
            ("celery", "result_backend"): "db+postgresql+psycopg://user:pass@host/db",
            ("celery", "result_backend_sqlalchemy_engine_options"): json.dumps(options),
            ("celery", "extra_celery_config"): '{"database_create_tables_at_setup": false}',
        }
    ):
        with create_celery_app(conf) as app:
            backend = app.backend
            driver, connect_kwargs = get_backend_connect_kwargs(backend)
            assert driver == "psycopg"
            assert backend.engine_options == options
            assert connect_kwargs["prepare_threshold"] == prepare_threshold
            assert connect_kwargs["connect_timeout"] == 7


@pytest.mark.usefixtures("restore_current_celery_app")
@conf_vars(
    {
        ("celery", "result_backend"): "db+sqlite:///:memory:",
        ("celery", "result_backend_sqlalchemy_engine_options"): "{}",
        ("celery", "extra_celery_config"): '{"database_create_tables_at_setup": false}',
    }
)
def test_result_backend_does_not_add_psycopg_options_to_sqlite():
    with create_celery_app(conf) as app:
        backend = app.backend
        driver, connect_kwargs = get_backend_connect_kwargs(backend)
        assert driver == "pysqlite"
        assert backend.engine_options == {}
        assert "prepare_threshold" not in connect_kwargs


@conf_vars(
    {
        ("celery", "result_backend"): "redis://redis:6379/0",
        ("celery", "result_backend_sqlalchemy_engine_options"): '{"pool_recycle": 1800}',
    }
)
def test_non_database_result_backend_keeps_engine_options():
    config = default_celery.get_default_celery_config(conf)
    assert config["result_backend"] == "redis://redis:6379/0"
    assert config["database_engine_options"] == {"pool_recycle": 1800}


@conf_vars(
    {
        ("celery", "result_backend"): "db+bad_schema:///",
        ("celery", "result_backend_sqlalchemy_engine_options"): '{"pool_recycle": 1800}',
    }
)
def test_unknown_database_dialect_keeps_engine_options():
    config = default_celery.get_default_celery_config(conf)
    assert config["result_backend"] == "db+bad_schema:///"
    assert config["database_engine_options"] == {"pool_recycle": 1800}


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("redis://localhost:6379/0", True),
        ("rediss://localhost:6379/0", True),
        ("sqs://", True),
        ("sentinel://localhost:26379", True),
        ("amqp://guest@rabbitmq:5672//", False),
        ("amqps://guest@rabbitmq:5671//", False),
        ("db+postgresql://airflow@postgres/airflow", False),
    ],
)
def test_broker_supports_visibility_timeout(url, expected):
    assert _broker_supports_visibility_timeout(url) is expected


_dict_options_test_cases: list[tuple[str, str, dict]] = [
    (
        "client-config",
        '{"connect_timeout": 5}',
        {
            "connect_timeout": 5,
        },
    ),
    (
        "fetch_message_attributes",
        """
            {
                "MessageSystemAttributeNames": ["SenderId", "SentTimestamp"],
                "MessageAttributeNames": ["S3MessageBodyKey"]
            }
        """,
        {
            "MessageSystemAttributeNames": ["SenderId", "SentTimestamp"],
            "MessageAttributeNames": ["S3MessageBodyKey"],
        },
    ),
    (
        "predefined_exchanges",
        """
            {
                "exchange-1": {
                    "arn": "arn:aws:sns:us-east-1:xxx:exchange-1",
                    "access_key_id": "a",
                    "secret_access_key": "b"
                },
                "exchange-2.fifo": {
                    "arn": "arn:aws:sns:us-east-1:xxx:exchange-2",
                    "access_key_id": "c",
                    "secret_access_key": "d"
                }
            }
        """,
        {
            "exchange-1": {
                "arn": "arn:aws:sns:us-east-1:xxx:exchange-1",
                "access_key_id": "a",
                "secret_access_key": "b",
            },
            "exchange-2.fifo": {
                "arn": "arn:aws:sns:us-east-1:xxx:exchange-2",
                "access_key_id": "c",
                "secret_access_key": "d",
            },
        },
    ),
    (
        "predefined_queues",
        """
        {
            "queue-1": {
                "url": "https://sqs.us-east-1.amazonaws.com/xxx/aaa",
                "access_key_id": "a",
                "secret_access_key": "b",
                "backoff_tasks": ["svc.tasks.tasks.task1"]
            },
            "queue-2.fifo": {
                "url": "https://sqs.us-east-1.amazonaws.com/xxx/bbb.fifo",
                "access_key_id": "c",
                "secret_access_key": "d"
            }
        }
        """,
        {
            "queue-1": {
                "url": "https://sqs.us-east-1.amazonaws.com/xxx/aaa",
                "access_key_id": "a",
                "secret_access_key": "b",
                "backoff_tasks": ["svc.tasks.tasks.task1"],
            },
            "queue-2.fifo": {
                "url": "https://sqs.us-east-1.amazonaws.com/xxx/bbb.fifo",
                "access_key_id": "c",
                "secret_access_key": "d",
            },
        },
    ),
    (
        "queue_tags",
        """
        {
                "Environment": "production",
                "Team": "backend"
        }
        """,
        {
            "Environment": "production",
            "Team": "backend",
        },
    ),
    (
        "sqs-creation-attributes",
        """
        {
            "KmsMasterKeyId": "alias/aws/sqs"
        }
        """,
        {
            "KmsMasterKeyId": "alias/aws/sqs",
        },
    ),
    (
        "kafka_admin_config",
        '{"sasl.username": "foo", "sasl.password": "bar"}',
        {"sasl.username": "foo", "sasl.password": "bar"},
    ),
    ("kafka_common_config", '{"compression.type": "zstd"}', {"compression.type": "zstd"}),
    (
        "kafka_consumer_config",
        '{"group.id": "myconsumer"}',
        {"group.id": "myconsumer"},
    ),
    (
        "kafka_producer_config",
        '{"ssl.certificate.location": "/foo/bar"}',
        {"ssl.certificate.location": "/foo/bar"},
    ),
    ("sentinel_kwargs", '{"service_name": "mymaster"}', {"service_name": "mymaster"}),
]


class TestBrokerTransportOptions:
    @mock.patch("airflow.providers.celery.executors.default_celery.log.warning", autospec=True)
    def test_default_visibility_timeout_added_with_warning_for_supporting_broker(self, mock_warning):
        options = _broker_transport_options("redis://localhost:6379/0", conf)

        assert options["visibility_timeout"] == 86400
        assert "No visibility_timeout configured" in mock_warning.call_args.args[0]

    def test_no_visibility_timeout_for_non_supporting_broker(self):
        options = _broker_transport_options("amqp://guest@rabbitmq:5672//", conf)

        assert "visibility_timeout" not in options

    @conf_vars({("celery_broker_transport_options", "visibility_timeout"): "21600"})
    @mock.patch("airflow.providers.celery.executors.default_celery.log.warning", autospec=True)
    def test_configured_visibility_timeout_is_kept_without_warning(self, mock_warning):
        options = _broker_transport_options("redis://localhost:6379/0", conf)

        assert options["visibility_timeout"] == 21600
        mock_warning.assert_not_called()

    @pytest.mark.parametrize(
        ("option", "value", "expected"),
        _dict_options_test_cases,
        ids=[case[0] for case in _dict_options_test_cases],
    )
    def test_dict_option_parsed_from_json_string(self, option, value, expected):
        with conf_vars({("celery_broker_transport_options", option): value}):
            options = _broker_transport_options("sentinel://localhost:26379", conf)

        assert options[option] == expected

    @pytest.mark.parametrize(
        "value",
        [
            "{not valid json",
            '["a", "list"]',
        ],
        ids=["invalid-json", "non-dict-json"],
    )
    def test_dict_option_with_bad_value_raises(self, value):
        with conf_vars({("celery_broker_transport_options", "sentinel_kwargs"): value}):
            with pytest.raises(ValueError, match="sentinel_kwargs.*correct JSON format"):
                _broker_transport_options("sentinel://localhost:26379", conf)


class TestGetDefaultCeleryConfig:
    def test_defaults(self):
        config = get_default_celery_config(conf)

        assert config["accept_content"] == ["json"]
        assert config["event_serializer"] == "json"
        assert config["worker_prefetch_multiplier"] == 1
        assert config["task_acks_late"] is True
        assert config["task_track_started"] is True
        assert config["worker_concurrency"] == 16
        assert config["worker_enable_remote_control"] is True
        assert config["task_default_queue"] == config["task_default_exchange"]

    @pytest.mark.parametrize(
        ("result_backend", "use_psycopg3", "expected"),
        [
            pytest.param(None, True, "db+postgresql+psycopg://user:pass@host/db", id="derived"),
            pytest.param(None, False, "db+postgresql+psycopg2://user:pass@host/db", id="derived-no-psycopg3"),
            pytest.param(
                "db+postgresql://user:pass@host/db",
                True,
                "db+postgresql+psycopg://user:pass@host/db",
                id="explicit-driverless",
            ),
            pytest.param(
                "db+postgresql://user:pass@host/db",
                False,
                "db+postgresql+psycopg2://user:pass@host/db",
                id="explicit-driverless-no-psycopg3",
            ),
            pytest.param(
                "db+postgresql+psycopg2://user:pass@host/db",
                True,
                "db+postgresql+psycopg2://user:pass@host/db",
                id="explicit-driver-kept",
            ),
        ],
    )
    def test_result_backend_postgres_driver(self, monkeypatch, result_backend, use_psycopg3, expected):
        monkeypatch.setattr(default_celery, "_USE_PSYCOPG3", use_psycopg3)
        with conf_vars(
            {
                ("core", "sql_alchemy_conn"): None,
                ("database", "sql_alchemy_conn"): "postgresql://user:pass@host/db",
                ("celery", "result_backend"): result_backend,
            }
        ):
            config = get_default_celery_config(conf)
        assert config["result_backend"] == expected

    @conf_vars(
        {
            ("core", "sql_alchemy_conn"): None,
            ("database", "sql_alchemy_conn"): "mysql://airflow@mysql/airflow",
            ("celery", "result_backend"): None,
        }
    )
    def test_result_backend_fallback_keeps_non_postgres_scheme(self):
        config = get_default_celery_config(conf)

        assert config["result_backend"] == "db+mysql://airflow@mysql/airflow"

    @conf_vars({("celery", "extra_celery_config"): '{"worker_concurrency": 42, "custom_key": "custom"}'})
    def test_extra_celery_config_overrides_and_extends(self):
        config = get_default_celery_config(conf)

        assert config["worker_concurrency"] == 42
        assert config["custom_key"] == "custom"

    @conf_vars(
        {
            ("celery", "result_backend"): "sentinel://sentinel1:26379;sentinel://sentinel2:26379",
            ("celery_result_backend_transport_options", "sentinel_kwargs"): '{"password": "redis_pass"}',
            ("celery_result_backend_transport_options", "master_name"): "mymaster",
        }
    )
    def test_result_backend_sentinel_configuration(self):
        config = get_default_celery_config(conf)

        assert config["result_backend"] == "sentinel://sentinel1:26379;sentinel://sentinel2:26379"
        assert config["result_backend_transport_options"] == {
            "sentinel_kwargs": {"password": "redis_pass"},
            "master_name": "mymaster",
        }

    @pytest.mark.parametrize("value", ["invalid_json", '"not_a_dict"'])
    def test_result_backend_sentinel_kwargs_invalid_raises(self, value):
        config = {("celery_result_backend_transport_options", "sentinel_kwargs"): value}

        with conf_vars(config):
            with pytest.raises(
                AirflowException, match="sentinel_kwargs.*should be written in the correct dictionary format"
            ):
                get_default_celery_config(conf)

    def test_falls_back_to_global_conf_without_getsection(self):
        config = get_default_celery_config(object())

        assert config["broker_url"] == conf.get("celery", "BROKER_URL", fallback="redis://redis:6379/0")

    @conf_vars({("celery", "task_acks_late"): "False"})
    def test_task_acks_late_loaded_from_string(self):
        config = get_default_celery_config(conf)

        assert config["task_acks_late"] is False

    @conf_vars(
        {
            ("celery", "result_backend"): "db+sqlite:///:memory:",
            ("celery", "result_backend_sqlalchemy_engine_options"): '{"pool_recycle": 1800}',
        }
    )
    def test_result_backend_sqlalchemy_engine_options(self):
        config = get_default_celery_config(conf)

        assert config["database_engine_options"] == {"pool_recycle": 1800}

    @conf_vars({("celery", "result_backend"): "rediss://test_user:test_password@localhost:6379/0"})
    @mock.patch("airflow.providers.celery.executors.default_celery.log.warning", autospec=True)
    def test_not_recommended_result_backend_warns_without_leaking_credentials(self, mock_warning):
        get_default_celery_config(conf)

        messages = [
            call.args[0] % tuple(call.args[1:]) if len(call.args) > 1 else call.args[0]
            for call in mock_warning.call_args_list
        ]
        assert any("highly recommended to use an alternative result_backend" in m for m in messages)
        assert all("test_password" not in m for m in messages)


class TestSslConfiguration:
    def test_ssl_inactive_by_default(self):
        config = get_default_celery_config(conf)

        assert "broker_use_ssl" not in config

    @conf_vars(
        {
            ("celery", "ssl_active"): "False",
            ("celery", "broker_url"): "amqps://guest@rabbitmq:5671//",
        }
    )
    def test_amqps_broker_gets_no_ssl_when_inactive(self):
        config = get_default_celery_config(conf)

        assert "broker_use_ssl" not in config

    @conf_vars({("celery", "ssl_active"): "yes"})
    def test_non_boolean_ssl_active_degrades_to_no_ssl(self):
        """A malformed [celery] ssl_active must degrade to a no-SSL config instead of raising."""
        config = get_default_celery_config(conf)

        assert "broker_use_ssl" not in config

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="ExecutorConf requires Airflow 3.2+")
    @conf_vars({("celery", "ssl_active"): "yes"})
    def test_non_boolean_ssl_active_degrades_to_no_ssl_for_executor_conf(self):
        config = get_default_celery_config(ExecutorConf(team_name=None))

        assert "broker_use_ssl" not in config

    @conf_vars(
        {
            ("celery", "ssl_active"): "True",
            ("celery", "broker_url"): "rediss://localhost:6379/0",
            ("celery", "ssl_key"): "/keys/client.key",
            ("celery", "ssl_cert"): "/keys/client.crt",
            ("celery", "ssl_cacert"): "/keys/ca.crt",
        }
    )
    def test_redis_broker_uses_redis_ssl_keys(self):
        config = get_default_celery_config(conf)

        assert config["broker_use_ssl"] == {
            "ssl_cert_reqs": ssl.CERT_REQUIRED,
            "ssl_ca_certs": "/keys/ca.crt",
            "ssl_keyfile": "/keys/client.key",
            "ssl_certfile": "/keys/client.crt",
            "ssl_check_hostname": True,
        }

    @pytest.mark.parametrize("broker_url", ["amqps://guest@rabbitmq:5671//", "amqp://guest@rabbitmq:5672//"])
    def test_amqp_broker_uses_amqp_ssl_keys(self, broker_url):
        with conf_vars(
            {
                ("celery", "ssl_active"): "True",
                ("celery", "broker_url"): broker_url,
                ("celery", "ssl_key"): "/keys/client.key",
                ("celery", "ssl_cert"): "/keys/client.crt",
                ("celery", "ssl_cacert"): "/keys/ca.crt",
            }
        ):
            config = get_default_celery_config(conf)

        assert config["broker_use_ssl"] == {
            "cert_reqs": ssl.CERT_REQUIRED,
            "ca_certs": "/keys/ca.crt",
            "keyfile": "/keys/client.key",
            "certfile": "/keys/client.crt",
            "server_hostname": None,
        }

    @conf_vars(
        {
            ("celery", "ssl_active"): "True",
            ("celery", "broker_url"): "amqps://guest@rabbitmq:5671//",
            ("celery", "ssl_mutual_tls"): "False",
            ("celery", "ssl_key"): "/keys/client.key",
            ("celery", "ssl_cert"): "/keys/client.crt",
            ("celery", "ssl_cacert"): "/keys/ca.crt",
        }
    )
    def test_amqp_one_way_tls_ignores_client_certificates(self):
        config = get_default_celery_config(conf)

        assert config["broker_use_ssl"] == {
            "cert_reqs": ssl.CERT_REQUIRED,
            "ca_certs": "/keys/ca.crt",
            "server_hostname": None,
        }

    @conf_vars(
        {
            ("celery", "ssl_active"): "True",
            ("celery", "broker_url"): "amqps://guest@rabbitmq:5671//",
            ("celery", "ssl_key"): "/keys/client.key",
            ("celery", "ssl_cert"): "/keys/client.crt",
            ("celery", "ssl_cacert"): "",
        }
    )
    def test_empty_cacert_falls_back_to_system_cas(self):
        config = get_default_celery_config(conf)

        assert "ca_certs" not in config["broker_use_ssl"]
        assert config["broker_use_ssl"]["cert_reqs"] == ssl.CERT_REQUIRED

    @conf_vars(
        {
            ("celery", "ssl_active"): "True",
            ("celery", "ssl_mutual_tls"): "False",
            ("celery", "broker_url"): "rediss://localhost:6379/0",
            ("celery", "ssl_key"): "",
            ("celery", "ssl_cert"): "",
            ("celery", "ssl_cacert"): "/keys/ca.crt",
        }
    )
    def test_one_way_tls_omits_client_certificates(self):
        config = get_default_celery_config(conf)

        assert config["broker_use_ssl"] == {
            "ssl_cert_reqs": ssl.CERT_REQUIRED,
            "ssl_ca_certs": "/keys/ca.crt",
            "ssl_check_hostname": True,
        }

    @conf_vars(
        {
            ("celery", "ssl_active"): "True",
            ("celery", "broker_url"): "rediss://localhost:6379/0",
            ("celery", "ssl_key"): "",
            ("celery", "ssl_cert"): "",
        }
    )
    def test_mutual_tls_without_client_certificates_raises(self):
        with pytest.raises(ValueError, match="SSL_MUTUAL_TLS is True"):
            get_default_celery_config(conf)

    @conf_vars(
        {
            ("celery", "ssl_active"): "True",
            ("celery", "broker_url"): "sqs://",
            ("celery", "ssl_key"): "/keys/client.key",
            ("celery", "ssl_cert"): "/keys/client.crt",
        }
    )
    def test_unsupported_broker_with_ssl_raises(self):
        with pytest.raises(ValueError, match="does not support SSL_ACTIVE"):
            get_default_celery_config(conf)


class TestBrokerHostnameCheck:
    @pytest.mark.parametrize(
        "broker_url",
        ["amqps://guest:guest@rabbitmq:5671//", "amqp://guest:guest@rabbitmq:5672//"],
    )
    def test_amqp_checks_broker_hostname_by_default(self, broker_url):
        """Test that the AMQP broker certificate is checked against the host of broker_url."""
        with conf_vars(
            {
                ("celery", "BROKER_URL"): broker_url,
                ("celery", "SSL_ACTIVE"): "True",
                ("celery", "SSL_MUTUAL_TLS"): "False",
                ("celery", "SSL_CACERT"): "/path/to/ca.pem",
            }
        ):
            broker_ssl = default_celery.get_default_celery_config(conf)["broker_use_ssl"]

        # ``None`` (not a missing key) makes kombu fill in the broker host name
        assert "server_hostname" in broker_ssl
        assert broker_ssl["server_hostname"] is None

        with mock.patch("kombu.transport.pyamqp.Transport.Connection", autospec=True) as mock_amqp_connection:
            Connection(broker_url, ssl=broker_ssl).connect()
        assert mock_amqp_connection.call_args.kwargs["ssl"]["server_hostname"] == "rabbitmq"

    @conf_vars(
        {
            ("celery", "BROKER_URL"): "amqps://guest:guest@rabbitmq:5671//",
            ("celery", "SSL_ACTIVE"): "True",
            ("celery", "SSL_MUTUAL_TLS"): "False",
            ("celery", "SSL_CACERT"): "/path/to/ca.pem",
            ("celery", "SSL_CHECK_HOSTNAME"): "False",
        }
    )
    def test_amqp_check_hostname_can_be_disabled(self):
        """Test that SSL_CHECK_HOSTNAME=False keeps certificate verification without the host name check."""
        broker_ssl = default_celery.get_default_celery_config(conf)["broker_use_ssl"]

        assert "server_hostname" not in broker_ssl
        assert broker_ssl["cert_reqs"] == ssl.CERT_REQUIRED
        assert broker_ssl["ca_certs"] == "/path/to/ca.pem"

    @pytest.mark.parametrize(
        "broker_url",
        [
            pytest.param("amqps://guest:guest@rabbitmq.example.com:5671//", id="host-name"),
            pytest.param("amqps://guest:guest@10.0.0.5:5671//", id="ip-address"),
            pytest.param("amqps://guest:guest@[2001:db8::1]:5671//", id="ipv6-address"),
        ],
    )
    def test_amqp_checks_hostname_for_single_remote_broker(self, broker_url):
        """Test that the host name check is enabled for a single broker that is not local."""
        with conf_vars(
            {
                ("celery", "BROKER_URL"): broker_url,
                ("celery", "SSL_ACTIVE"): "True",
                ("celery", "SSL_MUTUAL_TLS"): "False",
                ("celery", "SSL_CACERT"): "/path/to/ca.pem",
            }
        ):
            broker_ssl = default_celery.get_default_celery_config(conf)["broker_use_ssl"]

        assert "server_hostname" in broker_ssl
        assert broker_ssl["server_hostname"] is None

    @pytest.mark.parametrize(
        "broker_url",
        [
            pytest.param("amqps://guest:guest@localhost:5671//", id="localhost"),
            pytest.param("amqps://guest:guest@LocalHost:5671//", id="localhost-mixed-case"),
            pytest.param("amqps://guest:guest@127.0.0.1:5671//", id="127.0.0.1"),
            pytest.param("amqps://guest:guest@[::1]:5671//", id="ipv6-loopback"),
            pytest.param("amqps://guest:guest@:5671//", id="no-host"),
            pytest.param(
                "amqps://guest:guest@rabbitmq-1:5671//;amqps://guest:guest@rabbitmq-2:5671//",
                id="failover-list",
            ),
        ],
    )
    def test_amqp_hostname_not_checked_for_local_or_failover_brokers(self, broker_url):
        """Test that local brokers and ``;``-separated broker lists keep the SSL options without server_hostname."""
        with conf_vars(
            {
                ("celery", "BROKER_URL"): broker_url,
                ("celery", "SSL_ACTIVE"): "True",
                ("celery", "SSL_MUTUAL_TLS"): "False",
                ("celery", "SSL_CACERT"): "/path/to/ca.pem",
            }
        ):
            broker_ssl = default_celery.get_default_celery_config(conf)["broker_use_ssl"]

        assert broker_ssl == {"cert_reqs": ssl.CERT_REQUIRED, "ca_certs": "/path/to/ca.pem"}

    @pytest.mark.parametrize(
        ("extra_celery_config", "expect_check"),
        [
            pytest.param(
                '{"broker_read_url": "amqps://guest:guest@rabbitmq-read:5671//"}',
                False,
                id="read-url-other-host",
            ),
            pytest.param(
                '{"broker_write_url": "amqps://guest:guest@rabbitmq-write:5671//"}',
                False,
                id="write-url-other-host",
            ),
            pytest.param(
                '{"broker_read_url": "amqps://guest:guest@localhost:5671//"}',
                False,
                id="read-url-local",
            ),
            pytest.param(
                '{"broker_read_url": "amqps://reader:secret@RabbitMQ:5671//", '
                '"broker_write_url": "amqps://writer:secret@rabbitmq:5671//"}',
                True,
                id="read-write-same-host",
            ),
            pytest.param(
                '{"broker_read_url": ["amqps://guest:guest@rabbitmq-1:5671//", '
                '"amqps://guest:guest@rabbitmq-2:5671//"]}',
                False,
                id="read-url-list",
            ),
            pytest.param(
                '{"broker_write_url": ["amqps://guest:guest@rabbitmq:5671//"]}',
                True,
                id="write-url-single-item-list-same-host",
            ),
            pytest.param(
                '{"broker_url": "amqps://guest:guest@rabbitmq-1:5671//;amqps://guest:guest@rabbitmq-2:5671//"}',
                False,
                id="broker-url-overridden-with-failover-list",
            ),
            pytest.param(
                '{"broker_url": ["amqps://guest:guest@rabbitmq-1:5671//", "amqps://guest:guest@rabbitmq-2:5671//"]}',
                False,
                id="broker-url-overridden-with-list",
            ),
            pytest.param(
                '{"broker_url": "amqps://guest:guest@localhost:5671//"}',
                False,
                id="broker-url-overridden-with-local-host",
            ),
            pytest.param(
                '{"broker_url": null, "broker_read_url": "amqps://guest:guest@rabbitmq:5671//"}',
                False,
                id="broker-url-overridden-with-null",
            ),
        ],
    )
    def test_amqp_hostname_check_considers_read_and_write_broker_urls(
        self, extra_celery_config, expect_check
    ):
        """Test that read/write broker URLs on another host leave server_hostname unset, since they share broker_use_ssl."""
        with conf_vars(
            {
                ("celery", "BROKER_URL"): "amqps://guest:guest@rabbitmq:5671//",
                ("celery", "SSL_ACTIVE"): "True",
                ("celery", "SSL_MUTUAL_TLS"): "False",
                ("celery", "SSL_CACERT"): "/path/to/ca.pem",
                ("celery", "EXTRA_CELERY_CONFIG"): extra_celery_config,
            }
        ):
            broker_ssl = default_celery.get_default_celery_config(conf)["broker_use_ssl"]

        assert ("server_hostname" in broker_ssl) is expect_check

    @pytest.mark.parametrize(
        "env_var",
        ["CELERY_BROKER_URL", "CELERY_BROKER_READ_URL", "CELERY_BROKER_WRITE_URL"],
    )
    def test_amqp_hostname_check_considers_celery_broker_url_env_vars(self, env_var):
        """Test that Celery's broker URL environment variables, which take precedence, are considered."""
        with (
            conf_vars(
                {
                    ("celery", "BROKER_URL"): "amqps://guest:guest@rabbitmq:5671//",
                    ("celery", "SSL_ACTIVE"): "True",
                    ("celery", "SSL_MUTUAL_TLS"): "False",
                    ("celery", "SSL_CACERT"): "/path/to/ca.pem",
                }
            ),
            mock.patch.dict(
                os.environ,
                {env_var: "amqps://guest:guest@rabbitmq-1:5671//;amqps://guest:guest@rabbitmq-2:5671//"},
            ),
        ):
            broker_ssl = default_celery.get_default_celery_config(conf)["broker_use_ssl"]

        assert "server_hostname" not in broker_ssl

    @pytest.mark.parametrize(
        ("broker_url", "level", "reason"),
        [
            pytest.param("amqps://guest:guest@localhost:5671//", "info", "the broker is local", id="local"),
            pytest.param(
                "amqps://guest:guest@rabbitmq-1:5671//;amqps://guest:guest@rabbitmq-2:5671//",
                "warning",
                "the broker URLs list several brokers",
                id="failover-list",
            ),
        ],
    )
    @mock.patch.object(default_celery, "log", autospec=True)
    def test_amqp_skipped_hostname_check_is_logged(self, mock_log, broker_url, level, reason):
        """Test that a skipped check is a warning unless the broker is local, and names the reason."""
        with conf_vars(
            {
                ("celery", "BROKER_URL"): broker_url,
                ("celery", "SSL_ACTIVE"): "True",
                ("celery", "SSL_MUTUAL_TLS"): "False",
                ("celery", "SSL_CACERT"): "/path/to/ca.pem",
            }
        ):
            default_celery.get_default_celery_config(conf)

        message = "The broker certificate is not checked against the broker host name because %s."
        assert mock.call(message, reason) in getattr(mock_log, level).call_args_list
        other_level = "warning" if level == "info" else "info"
        assert mock.call(message, reason) not in getattr(mock_log, other_level).call_args_list

    @pytest.mark.parametrize(
        ("read_url", "reason"),
        [
            pytest.param(None, None, id="single-host"),
            pytest.param("amqps://guest:guest@rabbitmq:5671//", None, id="read-url-same-host"),
            pytest.param(
                "amqps://guest:guest@rabbitmq-read:5671//",
                "the broker URLs do not all use the same host",
                id="read-url-other-host",
            ),
            pytest.param(
                "amqps://guest:guest@[bad:5671//", "a broker URL could not be parsed", id="unparsable-url"
            ),
        ],
    )
    def test_find_why_amqp_host_name_is_unchecked(self, read_url, reason):
        assert (
            default_celery._find_why_amqp_host_name_is_unchecked(
                "amqps://guest:guest@rabbitmq:5671//", read_url=read_url, write_url=None
            )
            == reason
        )

    @pytest.mark.parametrize(
        "broker_url",
        [
            "rediss://redis:6380//",
            "redis://redis:6379//",
            "sentinel://sentinel:26379//",
            # kombu's Redis transport copies the SSL options per connection and keeps ``localhost``,
            # so the local and failover exceptions for RabbitMQ do not apply here.
            "rediss://localhost:6380//",
            "rediss://redis-1:6380//;rediss://redis-2:6380//",
        ],
    )
    @pytest.mark.parametrize(
        ("extra_conf", "expected"),
        [
            pytest.param({}, True, id="default"),
            pytest.param({("celery", "SSL_CHECK_HOSTNAME"): "False"}, False, id="disabled"),
        ],
    )
    def test_redis_check_hostname(self, broker_url, extra_conf, expected):
        """Test that the Redis host name check is set from SSL_CHECK_HOSTNAME, not left to redis-py."""
        with conf_vars(
            {
                ("celery", "BROKER_URL"): broker_url,
                ("celery", "SSL_ACTIVE"): "True",
                ("celery", "SSL_MUTUAL_TLS"): "False",
                ("celery", "SSL_CACERT"): "/path/to/ca.pem",
                **extra_conf,
            }
        ):
            broker_ssl = default_celery.get_default_celery_config(conf)["broker_use_ssl"]

        assert broker_ssl["ssl_check_hostname"] is expected
        assert "server_hostname" not in broker_ssl

    @pytest.mark.parametrize(("check_hostname", "expected"), [("True", True), ("False", False)])
    def test_redis_check_hostname_reaches_redis_connection(self, check_hostname, expected):
        """Test that kombu passes ssl_check_hostname on to the redis-py SSL connection."""
        with conf_vars(
            {
                ("celery", "BROKER_URL"): "rediss://redis:6380/0",
                ("celery", "SSL_ACTIVE"): "True",
                ("celery", "SSL_MUTUAL_TLS"): "False",
                ("celery", "SSL_CACERT"): "/path/to/ca.pem",
                ("celery", "SSL_CHECK_HOSTNAME"): check_hostname,
            }
        ):
            celery_config = default_celery.get_default_celery_config(conf)

        app = Celery(set_as_current=False)
        app.config_from_object(celery_config)
        with mock.patch("redis.Redis.ping", autospec=True), app.connection_for_write() as connection:
            pool = connection.default_channel.client.connection_pool
            redis_connection = pool.connection_class(**pool.connection_kwargs)

        assert redis_connection.check_hostname is expected

    @pytest.mark.parametrize(
        ("broker_url", "env_url", "check_hostname", "expected_warnings"),
        [
            pytest.param("rediss://redis:6380/0", None, "True", [], id="no-query"),
            pytest.param(
                "rediss://redis:6380/0",
                None,
                "False",
                ["_CHECK_HOSTNAME_OFF_WARNING"],
                id="no-query-check-off",
            ),
            pytest.param(
                "rediss://redis:6380/0?ssl_cert_reqs=required",
                None,
                "True",
                ["_REDIS_URL_SSL_OPTIONS_WARNING"],
                id="ssl-query",
            ),
            pytest.param(
                "rediss://redis:6380/0?ssl_cert_reqs=required&ssl_check_hostname=true",
                None,
                "True",
                ["_REDIS_URL_SSL_OPTIONS_WARNING"],
                id="ssl-query-with-check-hostname",
            ),
            pytest.param(
                "rediss://redis:6380/0?ssl_cert_reqs=required",
                None,
                "False",
                ["_REDIS_URL_SSL_OPTIONS_WARNING"],
                id="ssl-query-check-off",
            ),
            pytest.param(
                "rediss://a:6380/0;rediss://b:6380/0?ssl_ca_certs=/ca.pem",
                None,
                "True",
                ["_REDIS_URL_SSL_OPTIONS_WARNING"],
                id="failover",
            ),
            pytest.param(
                "rediss://redis:6380/0",
                "rediss://redis:6380/0?ssl_ca_certs=/ca.pem",
                "True",
                ["_REDIS_URL_SSL_OPTIONS_WARNING"],
                id="env-var-url",
            ),
        ],
    )
    @mock.patch.object(default_celery, "log", autospec=True)
    def test_redis_ssl_warnings(self, mock_log, broker_url, env_url, check_hostname, expected_warnings):
        """Test that ssl_* query parameters in the URL are reported as replacing the SSL options."""
        env = {"CELERY_BROKER_URL": env_url} if env_url else {}
        with (
            conf_vars(
                {
                    ("celery", "BROKER_URL"): broker_url,
                    ("celery", "SSL_ACTIVE"): "True",
                    ("celery", "SSL_MUTUAL_TLS"): "False",
                    ("celery", "SSL_CACERT"): "/path/to/ca.pem",
                    ("celery", "SSL_CHECK_HOSTNAME"): check_hostname,
                }
            ),
            mock.patch.dict(os.environ, env),
        ):
            default_celery.get_default_celery_config(conf)

        ssl_warnings = {
            default_celery._CHECK_HOSTNAME_OFF_WARNING: "_CHECK_HOSTNAME_OFF_WARNING",
            default_celery._REDIS_URL_SSL_OPTIONS_WARNING: "_REDIS_URL_SSL_OPTIONS_WARNING",
        }
        logged = [
            ssl_warnings[call.args[0]]
            for call in mock_log.warning.call_args_list
            if call.args and call.args[0] in ssl_warnings
        ]
        assert logged == expected_warnings


class TestDropUnverifiableAmqpServerHostname:
    BROKER_USE_SSL = {"cert_reqs": ssl.CERT_REQUIRED, "server_hostname": None}

    def test_removes_server_hostname_for_failover_list(self):
        """A ``celery_config_options`` module may set a failover list next to the default ``broker_use_ssl``."""
        config = {
            "broker_url": "amqps://guest:guest@rabbitmq-1:5671//;amqps://guest:guest@rabbitmq-2:5671//",
            "broker_use_ssl": self.BROKER_USE_SSL,
        }

        result = default_celery.drop_unverifiable_amqp_server_hostname(config)

        assert result["broker_use_ssl"] == {"cert_reqs": ssl.CERT_REQUIRED}
        assert config["broker_use_ssl"] == self.BROKER_USE_SSL

    @pytest.mark.parametrize(
        "config",
        [
            pytest.param(
                {"broker_url": "amqps://guest:guest@rabbitmq:5671//", "broker_use_ssl": BROKER_USE_SSL},
                id="single-host",
            ),
            pytest.param(
                {
                    "broker_url": "amqps://a:5671//;amqps://b:5671//",
                    "broker_use_ssl": {"cert_reqs": ssl.CERT_REQUIRED},
                },
                id="no-server-hostname",
            ),
            pytest.param(
                {
                    "broker_url": "amqps://a:5671//;amqps://b:5671//",
                    "broker_use_ssl": {"cert_reqs": ssl.CERT_REQUIRED, "server_hostname": "broker.example"},
                },
                id="explicit-server-hostname",
            ),
            pytest.param(
                {"broker_url": "rediss://a:6379/0;rediss://b:6379/0", "broker_use_ssl": BROKER_USE_SSL},
                id="not-amqp",
            ),
        ],
    )
    def test_keeps_config(self, config):
        assert default_celery.drop_unverifiable_amqp_server_hostname(config) is config
