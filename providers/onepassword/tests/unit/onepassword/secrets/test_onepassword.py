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
import logging
import os
import pickle
import sys
import threading

import pytest

from airflow.models.variable import Variable
from airflow.providers.onepassword.exceptions import (
    OnePasswordFallThrough,
    OnePasswordLookupError,
    OnePasswordUnavailableError,
)
from airflow.providers.onepassword.secrets import onepassword as module
from airflow.providers.onepassword.secrets.onepassword import OnePasswordSecretsBackend

from tests_common.test_utils.config import conf_vars

TOKEN = "ops_test-token"
AS_AIRFLOW_BACKEND = {
    (
        "secrets",
        "backend",
    ): f"{OnePasswordSecretsBackend.__module__}.{OnePasswordSecretsBackend.__qualname__}",
    ("secrets", "backend_kwargs"): '{"vault": "Airflow"}',
}

# A stand-in for ``_sdk_helper.py`` speaking the same protocol. It serves the vault in
# OP_FAKE_VAULT ({vault: {item: {field: value} | "errorType"}}); a ``null`` field is absent.
FAKE_HELPER = r"""
import json, os, sys, time
vault = json.loads(os.environ["OP_FAKE_VAULT"])
vault = {v.lower(): {i.lower(): f for i, f in items.items()} for v, items in vault.items()}
if os.environ["OP_SERVICE_ACCOUNT_TOKEN"] == "ops_bad":
    print(json.dumps({"error": "invalid service account token", "error_type": "Exception"}), flush=True)
    sys.exit(0)
fail = os.environ.get("OP_FAKE_FAIL_FILE")
if fail and os.path.exists(fail) and open(fail).read().startswith("start:"):
    print(json.dumps({"error": "boom", "error_type": open(fail).read().strip()[6:]}), flush=True)
    sys.exit(0)
print(json.dumps({"ready": True}), flush=True)
for line in sys.stdin:
    with open(os.environ["OP_FAKE_LOG"], "a") as f:
        f.write(line)
    fail = os.environ.get("OP_FAKE_FAIL_FILE")
    if fail and os.path.exists(fail):
        mode = open(fail).read().strip()
        if mode == "hang":
            time.sleep(60)
        if mode == "scalar":
            print("123", flush=True)
            continue
        if mode == "badvalue":
            print(json.dumps({"ok": {ref: None for ref in json.loads(line)}}), flush=True)
            continue
        if mode == "wrong":
            print(json.dumps({"ok": {"op://other/item/field": {"secret": "x"}}}), flush=True)
            continue
        print(json.dumps({"error": "boom", "error_type": mode}), flush=True)
        continue
    out = {}
    for ref in json.loads(line):
        v, item, field = ref[len("op://"):].split("/")
        if v.lower() not in vault:
            out[ref] = {"error": "vaultNotFound"}
            continue
        entry = vault[v.lower()].get(item.lower())
        if entry is None:
            out[ref] = {"error": "itemNotFound"}
        elif isinstance(entry, str):
            out[ref] = {"error": entry}
        elif entry.get(field) is None:
            out[ref] = {"error": "fieldNotFound"}
        else:
            out[ref] = {"secret": entry[field]}
    print(json.dumps({"ok": out}), flush=True)
"""


class Vault:
    """Controls for the fake helper: its contents, its request log and its failure mode."""

    def __init__(self, tmp_path, monkeypatch):
        self._log = tmp_path / "requests.log"
        self._fail = tmp_path / "fail"
        self._monkeypatch = monkeypatch
        monkeypatch.setenv("OP_FAKE_LOG", str(self._log))
        monkeypatch.setenv("OP_FAKE_FAIL_FILE", str(self._fail))
        self.set({})

    def set(self, items, vault="Airflow", **other_vaults):
        self._monkeypatch.setenv("OP_FAKE_VAULT", json.dumps({vault: items, **other_vaults}))

    @property
    def requests(self) -> int:
        return len(self._log.read_text().splitlines()) if self._log.exists() else 0

    def restart(self):
        """Start the fake helper afresh: it reads the vault given to ``set`` once, at its start."""
        for state in module._states.values():
            if state.helper is not None:
                state.helper.close()
                state.helper = None

    def fail_with(self, error_type: str | None):
        if error_type is None:
            self._fail.unlink(missing_ok=True)
        else:
            self._fail.write_text(error_type)


@pytest.fixture
def vault(tmp_path, monkeypatch):
    monkeypatch.setattr(module._Helper, "command", (sys.executable, "-c", FAKE_HELPER))
    monkeypatch.setattr(module, "_states", {})
    monkeypatch.setenv(module.TOKEN_ENV_VAR, TOKEN)
    yield Vault(tmp_path, monkeypatch)
    for state in module._states.values():
        if state.helper is not None:
            state.helper.close()


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(module, "monotonic", lambda: now[0])
    return now


def backend(**kwargs):
    return OnePasswordSecretsBackend(vault="Airflow", **kwargs)


class TestConnections:
    def test_uri_value(self, vault):
        vault.set({"airflow-connections-my_db": {"value": "postgresql://user:pw@host:5432/db"}})
        conn = backend().get_connection("my_db")
        assert (conn.conn_type, conn.host, conn.login, conn.password, conn.port, conn.schema) == (
            "postgres",
            "host",
            "user",
            "pw",
            5432,
            "db",
        )

    def test_json_value(self, vault):
        value = json.dumps({"conn_type": "http", "host": "example.com", "extra": {"a": 1}})
        vault.set({"airflow-connections-api": {"value": value}})
        conn = backend().get_connection("api")
        assert conn.conn_type == "http"
        assert conn.extra_dejson == {"a": 1}

    def test_database_item_fields(self, vault):
        vault.set(
            {
                "airflow-connections-my_db": {
                    "type": "PostgreSQL",
                    "server": "db.example.com",
                    "port": "5432",
                    "database": "analytics",
                    "username": "airflow",
                    "password": "s3cret",
                }
            }
        )
        assert json.loads(backend().get_conn_value("my_db")) == {
            "conn_type": "postgres",
            "host": "db.example.com",
            "port": 5432,
            "schema": "analytics",
            "login": "airflow",
            "password": "s3cret",
        }

    def test_one_request_per_connection(self, vault):
        vault.set({"airflow-connections-my_db": {"type": "mysql", "server": "h"}})
        backend().get_conn_value("my_db")
        assert vault.requests == 1

    def test_conn_type_field_wins_over_type(self, vault):
        vault.set({"airflow-connections-c": {"conn_type": "Snowflake", "type": "other", "server": "h"}})
        assert json.loads(backend().get_conn_value("c"))["conn_type"] == "snowflake"

    def test_value_wins_over_fields(self, vault):
        vault.set({"airflow-connections-c": {"value": "http://h", "type": "mysql", "server": "x"}})
        assert backend().get_conn_value("c") == "http://h"

    def test_blank_value_uses_fields(self, vault):
        vault.set({"airflow-connections-c": {"value": "  ", "type": "mysql", "server": "x"}})
        assert json.loads(backend().get_conn_value("c")) == {"conn_type": "mysql", "host": "x"}

    def test_item_without_type_fails(self, vault):
        # It holds credentials, so it is misconfigured, not absent: Airflow must not go on
        # to a connection of the same id in another backend.
        vault.set({"airflow-connections-site": {"username": "me", "password": "hunter2"}})
        with pytest.raises(OnePasswordLookupError, match="no 'value' field") as ctx:
            backend().get_conn_value("site")
        assert "hunter2" not in str(ctx.value)
        with pytest.raises(OnePasswordFallThrough):
            backend(fall_through_on_error=True).get_conn_value("site")

    @pytest.mark.parametrize("port", ["0", "65536", "abc", "²"])
    def test_invalid_port_is_dropped(self, vault, port):
        vault.set({"airflow-connections-c": {"type": "mysql", "server": "h", "port": port}})
        assert json.loads(backend().get_conn_value("c")) == {"conn_type": "mysql", "host": "h"}

    def test_password_whitespace_is_kept(self, vault):
        vault.set({"airflow-connections-c": {"type": " mysql ", "server": " h ", "password": " p w "}})
        assert json.loads(backend().get_conn_value("c")) == {
            "conn_type": "mysql",
            "host": "h",
            "password": " p w ",
        }

    def test_native_fields_disabled(self, vault):
        vault.set({"airflow-connections-c": {"type": "mysql", "server": "h"}})
        assert backend(native_connection_fields=False).get_conn_value("c") is None

    def test_missing_item(self, vault):
        assert backend().get_conn_value("nope") is None

    def test_unparsable_value_fails_without_echoing_it(self, vault, caplog):
        vault.set({"airflow-connections-bad": {"value": '{"conn_type": "http", "hunter2'}})
        with pytest.raises(OnePasswordLookupError) as ctx:
            backend().get_connection("bad")
        assert "hunter2" not in str(ctx.value)
        assert not any("hunter2" in record.getMessage() for record in caplog.records)
        assert ctx.value.__cause__ is None
        assert ctx.value.__context__ is None

    @pytest.mark.parametrize("conn_id", ["a/b", "a:b", "ünïcode", "", "my_db\n"])
    def test_ids_that_cannot_be_referenced_are_not_looked_up(self, vault, conn_id):
        assert backend().get_conn_value(conn_id) is None
        assert vault.requests == 0


class TestVariablesAndConfig:
    def test_variable(self, vault):
        vault.set({"airflow-variables-greeting": {"value": "hello"}})
        assert backend().get_variable("greeting") == "hello"
        assert backend().get_variable("missing") is None

    def test_config(self, vault):
        vault.set({"airflow-config-sql_alchemy_conn": {"value": "sqlite://"}})
        assert backend().get_config("sql_alchemy_conn") == "sqlite://"

    def test_names_are_case_insensitive(self, vault):
        vault.set({"Airflow-Variables-Greeting": {"value": "hello"}})
        assert backend().get_variable("greeting") == "hello"

    def test_custom_layout(self, vault):
        vault.set({"af.var.k": {"secret": "v"}})
        assert backend(variables_prefix="af.var", sep=".", value_field="secret").get_variable("k") == "v"

    @pytest.mark.parametrize("disabled", [None, "", "null", "None"])
    def test_disabled_prefix(self, vault, disabled):
        vault.set({"airflow-variables-k": {"value": "v"}})
        assert backend(variables_prefix=disabled).get_variable("k") is None
        assert vault.requests == 0


class TestFailures:
    @conf_vars(AS_AIRFLOW_BACKEND)
    def test_airflow_does_not_use_another_backend_when_the_lookup_fails(self, vault, monkeypatch):
        vault.set({"airflow-variables-dup": "tooManyItems"})
        monkeypatch.setenv("AIRFLOW_VAR_DUP", "stale copy")
        with pytest.raises(OnePasswordLookupError):
            Variable.get("dup")

    @conf_vars(AS_AIRFLOW_BACKEND)
    def test_airflow_uses_another_backend_when_the_item_is_absent(self, vault, monkeypatch):
        monkeypatch.setenv("AIRFLOW_VAR_ELSEWHERE", "from env")
        assert Variable.get("elsewhere") == "from env"

    @conf_vars(AS_AIRFLOW_BACKEND)
    def test_airflow_does_not_use_another_backend_when_the_helper_cannot_be_read(self, vault, monkeypatch):
        def unreadable(self, deadline):
            raise OSError(24, "Too many open files")

        monkeypatch.setattr(module._Helper, "_read", unreadable)
        monkeypatch.setenv("AIRFLOW_VAR_K", "stale copy")
        with pytest.raises(OnePasswordUnavailableError, match="Too many open files"):
            Variable.get("k")
        (state,) = module._states.values()
        assert state.helper is None

    def test_unforeseen_error_fails_the_lookup(self, vault, monkeypatch):
        def broken(self, *args):
            raise ValueError("a bug")

        monkeypatch.setattr(OnePasswordSecretsBackend, "_lookup", broken)
        with pytest.raises(OnePasswordUnavailableError, match="unexpected ValueError"):
            backend().get_variable("k")
        with pytest.raises(OnePasswordFallThrough):
            backend(fall_through_on_error=True).get_variable("k")

    def test_reply_with_malformed_values_is_rejected(self, vault):
        vault.fail_with("badvalue")
        with pytest.raises(OnePasswordUnavailableError, match="HelperProtocol"):
            backend().get_variable("k")

    @pytest.mark.parametrize("error_type", ["tooManyItems", "tooManyMatchingFields", "other"])
    def test_ambiguous_item(self, vault, error_type):
        vault.set({"airflow-variables-dup": error_type})
        with pytest.raises(OnePasswordLookupError, match=error_type):
            backend().get_variable("dup")

    def test_inaccessible_vault(self, vault):
        with pytest.raises(OnePasswordLookupError, match="vault 'Elsewhere' was not found"):
            OnePasswordSecretsBackend(vault="Elsewhere").get_variable("k")

    def test_no_token(self, vault, monkeypatch):
        monkeypatch.delenv(module.TOKEN_ENV_VAR)
        with pytest.raises(OnePasswordUnavailableError, match="OP_SERVICE_ACCOUNT_TOKEN"):
            backend().get_variable("k")

    def test_rejected_token(self, vault):
        with pytest.raises(OnePasswordUnavailableError, match="invalid service account token"):
            backend(service_account_token="ops_bad").get_variable("k")

    def test_fall_through_on_error(self, vault):
        vault.set({"airflow-variables-dup": "tooManyItems", "airflow-connections-bad": {"value": "{"}})
        lenient = backend(fall_through_on_error=True)
        with pytest.raises(OnePasswordFallThrough):
            lenient.get_variable("dup")
        with pytest.raises(OnePasswordFallThrough):
            lenient.get_connection("bad")

    def test_timeout_then_recovery(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}})
        assert backend(cache_ttl_seconds=0).get_variable("k") == "v"  # the helper is running
        vault.fail_with("hang")
        with pytest.raises(OnePasswordUnavailableError, match="Timeout"):
            backend(cache_ttl_seconds=0, timeout=0.2).get_variable("k")
        vault.fail_with(None)
        (state,) = module._states.values()
        assert state.helper is None
        state.failing_until = 0.0
        assert backend(cache_ttl_seconds=0).get_variable("k") == "v"

    def test_helper_that_cannot_start(self, vault, monkeypatch):
        monkeypatch.setattr(module._Helper, "command", ("/nonexistent/python",))
        with pytest.raises(OnePasswordUnavailableError, match="HelperNotStarted"):
            backend().get_variable("k")

    def test_reply_to_a_different_request_is_rejected(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}})
        vault.fail_with("wrong")
        with pytest.raises(OnePasswordUnavailableError, match="HelperProtocol"):
            backend().get_variable("k")

    def test_reply_that_is_not_an_object_is_rejected(self, vault):
        vault.fail_with("scalar")
        with pytest.raises(OnePasswordUnavailableError, match="HelperProtocol"):
            backend().get_variable("k")

    def test_interrupted_request_does_not_leave_its_reply_for_the_next_one(self, vault, monkeypatch):
        vault.set({"airflow-variables-a": {"value": "A"}, "airflow-variables-b": {"value": "B"}})
        b = backend(cache_ttl_seconds=0)
        assert b.get_variable("a") == "A"
        (state,) = module._states.values()

        def interrupted(self, deadline):
            raise KeyboardInterrupt  # what a task timeout raised from a signal handler looks like

        with monkeypatch.context() as patched:
            patched.setattr(module._Helper, "_read", interrupted)
            with pytest.raises(KeyboardInterrupt):
                b.get_variable("a")
        assert state.helper is None
        assert b.get_variable("b") == "B"

    def test_fails_fast_after_a_failure(self, vault, clock):
        vault.fail_with("RateLimitExceededException")
        for _ in range(3):
            with pytest.raises(OnePasswordUnavailableError, match="RateLimitExceededException"):
                backend().get_variable("k")
        assert vault.requests == 1
        clock[0] += module._FAIL_FAST_SECONDS
        with pytest.raises(OnePasswordUnavailableError):
            backend().get_variable("k")
        assert vault.requests == 2

    def test_fail_fast_window_starts_when_the_call_fails(self, vault, clock, monkeypatch):
        calls = []

        def times_out(self, *args):
            calls.append(args)
            clock[0] += 30  # longer than the window, as the default timeout is
            raise module._HelperError("1Password did not answer in time", "Timeout")

        monkeypatch.setattr(OnePasswordSecretsBackend, "_fetch", times_out)
        for _ in range(3):
            with pytest.raises(OnePasswordUnavailableError, match="Timeout"):
                backend().get_variable("k")
        assert len(calls) == 1

    def test_helper_survives_an_error_from_1password(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=0)
        b.get_variable("k")
        (state,) = module._states.values()
        helper = state.helper
        vault.fail_with("RateLimitExceededException")
        with pytest.raises(OnePasswordUnavailableError):
            b.get_variable("k")
        assert state.helper is helper

    def test_credential_does_not_print_or_pickle_the_token(self, vault):
        credential = backend()._credential()
        assert TOKEN not in repr(credential)
        with pytest.raises(TypeError):
            pickle.dumps(credential)

    def test_helper_restarts_after_it_dies(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}})
        assert backend(cache_ttl_seconds=0).get_variable("k") == "v"
        (state,) = module._states.values()
        state.helper._proc.kill()
        state.helper._proc.wait()
        with pytest.raises(OnePasswordUnavailableError, match="HelperExited"):
            backend(cache_ttl_seconds=0).get_variable("k")
        state.failing_until = 0.0
        assert backend(cache_ttl_seconds=0).get_variable("k") == "v"

    def test_token_reaches_the_helper_through_its_environment_only(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}})
        backend().get_variable("k")
        (state,) = module._states.values()
        assert TOKEN not in " ".join(map(str, state.helper._proc.args))


class TestCache:
    def test_hit_and_expiry(self, vault, clock):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=60)
        assert [b.get_variable("k"), b.get_variable("K")] == ["v", "v"]
        assert vault.requests == 1
        clock[0] += 61
        assert b.get_variable("k") == "v"
        assert vault.requests == 2

    def test_not_found_is_cached(self, vault):
        b = backend()
        assert [b.get_variable("k"), b.get_variable("k")] == [None, None]
        assert vault.requests == 1

    def test_disabled(self, vault):
        b = backend(cache_ttl_seconds=0)
        b.get_variable("k")
        b.get_variable("k")
        assert vault.requests == 2

    def test_instances_share_helper_and_cache(self, vault):
        vault.set({"airflow-config-k": {"value": "v"}})
        assert {backend().get_config("k") for _ in range(50)} == {"v"}
        assert vault.requests == 1
        assert len(module._states) == 1

    def test_stale_value_served_during_outage_for_a_bounded_time(self, vault, clock, caplog):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=60, max_stale_seconds=600)
        b.get_variable("k")
        vault.fail_with("RateLimitExceededException")
        clock[0] += 61
        with caplog.at_level(logging.WARNING, logger=module.__name__):
            assert b.get_variable("k") == "v"
        assert [record.levelname for record in caplog.records] == ["ERROR", "WARNING"]
        clock[0] += 600
        with pytest.raises(OnePasswordUnavailableError):
            b.get_variable("k")

    def test_absence_is_also_remembered_during_an_outage(self, vault, clock):
        b = backend(cache_ttl_seconds=60)
        assert b.get_variable("kept_elsewhere") is None
        vault.fail_with("RateLimitExceededException")
        clock[0] += 61
        assert b.get_variable("kept_elsewhere") is None

    @pytest.mark.parametrize(
        ("error_type", "served"), [("RateLimitExceededException", True), ("Exception", False)]
    )
    def test_stale_value_when_the_helper_cannot_log_in_again(self, vault, clock, error_type, served):
        # A new login that fails cannot be told from a rejected token, except for a rate limit.
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=60)
        b.get_variable("k")
        (state,) = module._states.values()
        state.helper.close()
        state.helper = None
        vault.fail_with(f"start:{error_type}")
        clock[0] += 61
        if served:
            assert b.get_variable("k") == "v"
        else:
            with pytest.raises(OnePasswordUnavailableError):
                b.get_variable("k")

    def test_instance_without_a_cache_gets_no_stale_value(self, vault, clock):
        vault.set({"airflow-variables-k": {"value": "v"}})
        backend(cache_ttl_seconds=60).get_variable("k")
        vault.fail_with("RateLimitExceededException")
        with pytest.raises(OnePasswordUnavailableError):
            backend(cache_ttl_seconds=0).get_variable("k")

    def test_no_stale_value_after_authentication_failure(self, vault, clock):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=60)
        b.get_variable("k")
        vault.fail_with("AuthExpiredException")
        clock[0] += 61
        for _ in range(2):  # the second call is answered from the fail-fast window
            with pytest.raises(OnePasswordUnavailableError, match="AuthExpiredException"):
                b.get_variable("k")

    def test_rejected_token_empties_the_cache(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}, "airflow-variables-other": {"value": "x"}})
        b = backend(cache_ttl_seconds=60)
        b.get_variable("k")
        vault.fail_with("AuthExpiredException")
        with pytest.raises(OnePasswordUnavailableError, match="AuthExpiredException"):
            b.get_variable("other")
        # Fetched a moment ago, but with a token that is no longer accepted.
        with pytest.raises(OnePasswordUnavailableError):
            b.get_variable("k")

    def test_rejected_token_is_not_forgotten_when_the_next_call_fails_differently(self, vault, clock):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=60)
        b.get_variable("k")
        clock[0] += 61
        vault.fail_with("AuthExpiredException")
        with pytest.raises(OnePasswordUnavailableError, match="AuthExpiredException"):
            b.get_variable("k")
        clock[0] += module._FAIL_FAST_SECONDS
        vault.fail_with("RateLimitExceededException")
        with pytest.raises(OnePasswordUnavailableError, match="RateLimitExceededException"):
            b.get_variable("k")

    def test_cached_value_is_dropped_once_the_item_is_ambiguous(self, vault, clock):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=60)
        b.get_variable("k")
        clock[0] += 61
        vault.set({"airflow-variables-k": "tooManyItems"})
        vault.restart()
        with pytest.raises(OnePasswordLookupError, match="tooManyItems"):
            b.get_variable("k")
        vault.fail_with("RateLimitExceededException")
        with pytest.raises(OnePasswordUnavailableError):
            b.get_variable("k")

    def test_cached_values_are_dropped_once_their_vault_is_unreadable(self, vault, clock):
        vault.set({"airflow-variables-k": {"value": "v"}, "airflow-variables-j": {"value": "w"}})
        b = backend(cache_ttl_seconds=60)
        b.get_variable("k")
        b.get_variable("j")
        clock[0] += 61
        vault.set({}, vault="Elsewhere")
        vault.restart()
        with pytest.raises(OnePasswordLookupError, match="vault 'Airflow' was not found"):
            b.get_variable("k")
        clock[0] += 61
        vault.fail_with("RateLimitExceededException")
        for key in ("k", "j"):
            with pytest.raises(OnePasswordUnavailableError):
                b.get_variable(key)

    def test_stale_limit_counts_the_time_the_failing_call_took(self, vault, clock, monkeypatch):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=60, max_stale_seconds=600)
        b.get_variable("k")
        clock[0] += 655  # five seconds short of the limit

        def times_out(self, *args):
            clock[0] += 30
            raise module._HelperError("1Password did not answer in time", "Timeout")

        monkeypatch.setattr(OnePasswordSecretsBackend, "_fetch", times_out)
        with pytest.raises(OnePasswordUnavailableError, match="Timeout"):
            b.get_variable("k")

    def test_expired_entries_are_evicted(self, vault, clock):
        b = backend(cache_ttl_seconds=60, max_stale_seconds=60)
        b.get_variable("a")
        clock[0] += 121
        b.get_variable("b")
        (state,) = module._states.values()
        assert [key[1] for key in state.cache] == ["airflow-variables-b"]

    def test_concurrent_first_reads_make_one_request(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}})
        results = []
        threads = [
            threading.Thread(target=lambda: results.append(backend().get_variable("k"))) for _ in range(20)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert results == ["v"] * 20
        assert vault.requests == 1


class TestTeams:
    def test_team_ignored_by_default(self, vault):
        vault.set(
            {"airflow-variables-k": {"value": "shared"}}, finance={"airflow-variables-k": {"value": "f"}}
        )
        assert backend().get_variable("k", team_name="finance") == "shared"

    def test_team_vault_first_then_shared(self, vault):
        vault.set(
            {"airflow-variables-k": {"value": "shared"}, "airflow-variables-only_shared": {"value": "s"}},
            **{"Airflow-finance": {"airflow-variables-k": {"value": "finance"}}},
        )
        b = backend(team_vault_template="Airflow-{team_name}")
        assert b.get_variable("k", team_name="finance") == "finance"
        assert b.get_variable("only_shared", team_name="finance") == "s"
        assert b.get_variable("k") == "shared"
        assert b.get_conn_value("k", team_name="finance") is None

    def test_team_without_a_vault_reads_shared(self, vault, caplog):
        vault.set({"airflow-variables-k": {"value": "shared"}, "airflow-variables-j": {"value": "too"}})
        b = backend(team_vault_template="Airflow-{team_name}")
        with caplog.at_level(logging.WARNING, logger=module.__name__):
            assert b.get_variable("k", team_name="marketing") == "shared"
            assert b.get_variable("k", team_name="marketing") == "shared"
            assert b.get_variable("j", team_name="marketing") == "too"
        # The missing vault is asked for once and reported once, as a warning.
        assert vault.requests == 3
        assert [record.levelname for record in caplog.records] == ["WARNING"]

    def test_team_vault_can_be_required(self, vault):
        vault.set({"airflow-variables-k": {"value": "shared"}})
        b = backend(team_vault_template="Airflow-{team_name}", require_team_vault=True)
        with pytest.raises(OnePasswordLookupError, match="vault 'Airflow-marketing' was not found"):
            b.get_variable("k", team_name="marketing")
        assert b.get_variable("k") == "shared"

    def test_ambiguous_item_in_team_vault_fails(self, vault):
        vault.set(
            {"airflow-variables-k": {"value": "shared"}},
            **{"Airflow-finance": {"airflow-variables-k": "tooManyItems"}},
        )
        with pytest.raises(OnePasswordLookupError, match="tooManyItems"):
            backend(team_vault_template="Airflow-{team_name}").get_variable("k", team_name="finance")

    def test_team_name_cannot_escape_into_another_vault(self, vault):
        vault.set({"airflow-variables-k": {"value": "shared"}}, Other={"x-k": {"value": "leak"}})
        b = backend(team_vault_template="Airflow-{team_name}")
        assert b.get_variable("k", team_name="../Other/x") == "shared"


class TestArguments:
    @pytest.mark.parametrize(
        "kwargs",
        [
            {"vault": "a/b"},
            {"vault": ""},
            {"vault": "Airflow", "sep": "/"},
            {"vault": "Airflow", "value_field": ""},
            {"vault": "Airflow", "connections_prefix": "a/b"},
            {"vault": "Airflow", "team_vault_template": "teams/{team_name}"},
            {"vault": "Airflow", "team_vault_template": "Teams"},
            {"vault": "Airflow", "cache_ttl_seconds": -1},
            {"vault": "Airflow", "cache_ttl_seconds": "soon"},
            {"vault": "Airflow", "timeout": 0},
            {"vault": "Airflow", "timeout": True},
            {"vault": "Airflow", "fall_through_on_error": "yes"},
            {"vault": "Airflow\n"},
            {"vault": "Airflow", "variables_prefix": "airflow"},
            {"vault": "Airflow", "connections_prefix": "AIRFLOW-config"},
        ],
    )
    def test_invalid(self, kwargs):
        with pytest.raises(ValueError, match=next(k for k in reversed(kwargs))):
            OnePasswordSecretsBackend(**kwargs)

    def test_string_forms_from_environment_variables(self):
        b = backend(
            cache_ttl_seconds="600",
            timeout="5",
            fall_through_on_error="True",
            native_connection_fields="false",
        )
        assert (b.cache_ttl_seconds, b.timeout, b.fall_through_on_error, b.native_connection_fields) == (
            600.0,
            5.0,
            True,
            False,
        )


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
class TestFork:
    @staticmethod
    def _in_child(function) -> str:
        read_fd, write_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            try:
                os.write(write_fd, str(function()).encode())
            finally:
                os._exit(0)
        os.close(write_fd)
        os.waitpid(pid, 0)
        with os.fdopen(read_fd) as f:
            return f.read()

    def test_child_gets_its_own_helper(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=0)
        assert b.get_variable("k") == "v"
        (state,) = module._states.values()
        parent_helper = state.helper._proc.pid

        def child():
            value = b.get_variable("k")
            (child_state,) = module._states.values()
            child_pid = child_state.helper._proc.pid
            child_state.helper.close()
            return f"{value} {child_pid != parent_helper}"

        assert self._in_child(child) == "v True"
        assert b.get_variable("k") == "v"
        assert state.helper._proc.pid == parent_helper

    def test_fork_while_another_thread_holds_the_lock(self, vault):
        vault.set({"airflow-variables-k": {"value": "v"}})
        b = backend(cache_ttl_seconds=0)
        b.get_variable("k")
        (state,) = module._states.values()

        def child():
            value = b.get_variable("k")
            next(iter(module._states.values())).helper.close()
            return value

        state.lock.acquire()
        try:
            assert self._in_child(child) == "v"
        finally:
            state.lock.release()
