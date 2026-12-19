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

import base64
import contextlib
import http.server
import os
import pathlib
import shlex
import socketserver
import subprocess
import tempfile
import threading
import warnings
from datetime import UTC, datetime, timedelta
from unittest import mock

import pytest
from git import Git, Repo

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import Connection
from airflow.providers.git.hooks.git import GitHook

from tests_common.test_utils.config import conf_vars


@pytest.fixture(autouse=True)
def bundle_temp_dir(tmp_path):
    with conf_vars({("dag_processor", "dag_bundle_storage_path"): str(tmp_path)}):
        yield tmp_path


GIT_DEFAULT_BRANCH = "main"

AIRFLOW_HTTPS_URL = "https://github.com/apache/airflow.git"
AIRFLOW_HTTP_URL = "http://github.com/apache/airflow.git"
AIRFLOW_GIT = "git@github.com:apache/airflow.git"
ACCESS_TOKEN = "my_access_token"
CONN_DEFAULT = "git_default"
CONN_HTTPS = "my_git_conn"
CONN_HTTP = "my_git_conn_http"
CONN_HTTP_NO_AUTH = "my_git_conn_http_no_auth"
CONN_ONLY_PATH = "my_git_conn_only_path"
CONN_ONLY_INLINE_KEY = "my_git_conn_only_inline_key"
CONN_BOTH_PATH_INLINE = "my_git_conn_both_path_inline"
CONN_NO_REPO_URL = "my_git_conn_no_repo_url"
CONN_APP_INLINE_KEY = "git_app_inline_key"
CONN_APP_ONLY_APP_ID = "git_app_only_app_id"
CONN_APP_ONLY_INSTALLATION_ID = "git_app_only_installation_id"
CONN_APP_NO_KEY = "git_app_no_key"
CONN_APP_INVALID_APP_ID = "git_app_invalid_app_id"
CONN_APP_INVALID_INSTALLATION_ID = "git_app_invalid_installation_id"


@contextlib.contextmanager
def recording_git_server(status: int = 401):
    """Serve ``status`` on loopback, recording every credential git sends."""
    received: list[str] = []

    class RecordingHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            header = self.headers.get("Authorization")
            if header and header.startswith("Basic "):
                received.append(base64.b64decode(header[6:]).decode())
            self.send_response(status)
            if status == 401:
                self.send_header("WWW-Authenticate", 'Basic realm="git"')
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = socketserver.TCPServer(("127.0.0.1", 0), RecordingHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield server.server_address[1], received
    finally:
        server.shutdown()
        server.server_close()


def helper_path_from(config_value: str) -> str:
    """Undo the ``!<quoted path>`` form git needs, the way a shell would."""
    assert config_value.startswith("!")
    return shlex.split(config_value[1:])[0]


def git_ls_remote(url: str, env: dict[str, str]) -> None:
    subprocess.run(
        ["git", "ls-remote", url],
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, **env},
    )


@pytest.fixture
def git_repo(tmp_path_factory):
    directory = tmp_path_factory.mktemp("repo")
    repo = Repo.init(directory)
    repo.git.symbolic_ref("HEAD", f"refs/heads/{GIT_DEFAULT_BRANCH}")
    file_path = directory / "test_dag.py"
    with open(file_path, "w") as f:
        f.write("hello world")
    repo.index.add([file_path])
    repo.index.commit("Initial commit")
    return (directory, repo)


class TestGitHook:
    @classmethod
    def teardown_class(cls) -> None:
        return

    # TODO: Potential performance issue, converted setup_class to a setup_connections function level fixture
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id=CONN_DEFAULT,
                host=AIRFLOW_GIT,
                conn_type="git",
                extra='{"key_file": "/files/pkey.pem"}',
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_HTTPS,
                host=AIRFLOW_HTTPS_URL,
                password=ACCESS_TOKEN,
                conn_type="git",
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_HTTP,
                host=AIRFLOW_HTTP_URL,
                password=ACCESS_TOKEN,
                conn_type="git",
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_HTTP_NO_AUTH,
                host=AIRFLOW_HTTP_URL,
                conn_type="git",
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_ONLY_PATH,
                host="path/to/repo",
                conn_type="git",
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_ONLY_INLINE_KEY,
                host="path/to/repo",
                conn_type="git",
                extra={
                    "private_key": "inline_key",
                },
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_BOTH_PATH_INLINE,
                host="path/to/repo",
                conn_type="git",
                extra={
                    "key_file": "path/to/key",
                    "private_key": "inline_key",
                },
            )
        )
        create_connection_without_db(
            Connection(
                conn_id="my_git_conn_strict",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra='{"key_file": "/files/pkey.pem", "strict_host_key_checking": "yes"}',
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_APP_INLINE_KEY,
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={
                    "github_app_id": "12345",
                    "github_installation_id": "67890",
                    "private_key": "inline_pem_key",
                },
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_APP_ONLY_APP_ID,
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={"github_app_id": "12345"},
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_APP_ONLY_INSTALLATION_ID,
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={"github_installation_id": "67890"},
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_APP_NO_KEY,
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={"github_app_id": "12345", "github_installation_id": "67890"},
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_APP_INVALID_APP_ID,
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={
                    "github_app_id": "not_an_int",
                    "github_installation_id": "67890",
                    "private_key": "inline_pem_key",
                },
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_APP_INVALID_INSTALLATION_ID,
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={
                    "github_app_id": "12345",
                    "github_installation_id": "not_an_int",
                    "private_key": "inline_pem_key",
                },
            )
        )

    @pytest.mark.parametrize(
        ("conn_id", "hook_kwargs", "expected_repo_url", "warns_on_default"),
        [
            (CONN_DEFAULT, {}, AIRFLOW_GIT, True),
            (CONN_HTTPS, {}, AIRFLOW_HTTPS_URL, False),
            (
                CONN_HTTPS,
                {"repo_url": "https://github.com/apache/zzzairflow"},
                "https://github.com/apache/zzzairflow",
                False,
            ),
            (
                CONN_HTTPS,
                {"repo_url": AIRFLOW_GIT},
                AIRFLOW_GIT,
                True,
            ),
            (CONN_HTTP, {}, AIRFLOW_HTTP_URL, False),
            (
                CONN_HTTP,
                {"repo_url": "http://github.com/apache/zzzairflow"},
                "http://github.com/apache/zzzairflow",
                False,
            ),
            (CONN_HTTP_NO_AUTH, {}, AIRFLOW_HTTP_URL, False),
            (
                CONN_HTTP_NO_AUTH,
                {"repo_url": "http://github.com/apache/zzzairflow"},
                "http://github.com/apache/zzzairflow",
                False,
            ),
            (CONN_ONLY_PATH, {}, "path/to/repo", False),
        ],
    )
    def test_correct_repo_urls(self, conn_id, hook_kwargs, expected_repo_url, warns_on_default):
        warning_context = (
            pytest.warns(AirflowProviderDeprecationWarning, match="accept-new")
            if warns_on_default
            else contextlib.nullcontext()
        )
        with warning_context:
            hook = GitHook(git_conn_id=conn_id, **hook_kwargs)
        assert hook.repo_url == expected_repo_url

    def test_repo_url_is_expanded_during_init(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_tilde_repo",
                host="~/repo.git",
                conn_type="git",
            )
        )

        hook = GitHook(git_conn_id="git_tilde_repo")
        assert hook.repo_url == os.path.expanduser("~/repo.git")

    def test_env_var_with_configure_hook_env(self, create_connection_without_db):
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            default_hook = GitHook(git_conn_id=CONN_DEFAULT)
        with default_hook.configure_hook_env():
            assert default_hook.env == {
                "GIT_SSH_COMMAND": "ssh -i /files/pkey.pem -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new"
            }
        create_connection_without_db(
            Connection(
                conn_id="my_git_conn_strict",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra='{"key_file": "/files/pkey.pem", "strict_host_key_checking": "yes"}',
            )
        )

        strict_default_hook = GitHook(git_conn_id="my_git_conn_strict")
        with strict_default_hook.configure_hook_env():
            assert strict_default_hook.env == {
                "GIT_SSH_COMMAND": "ssh -i /files/pkey.pem -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes"
            }

    def test_given_both_private_key_and_key_file(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id=CONN_BOTH_PATH_INLINE,
                host="path/to/repo",
                conn_type="git",
                extra={
                    "key_file": "path/to/key",
                    "private_key": "inline_key",
                },
            )
        )

        with pytest.raises(
            ValueError, match="Both 'key_file' and 'private_key' cannot be provided at the same time"
        ):
            GitHook(git_conn_id=CONN_BOTH_PATH_INLINE)

    def test_key_file_git_hook_has_env_with_configure_hook_env(self):
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_DEFAULT)

        assert hasattr(hook, "env")
        with hook.configure_hook_env():
            assert hook.env == {
                "GIT_SSH_COMMAND": "ssh -i /files/pkey.pem -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new"
            }

    def test_private_key_lazy_env_var(self):
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_ONLY_INLINE_KEY)
        assert hook.env == {}

        hook.set_git_env("dummy_inline_key")
        assert hook.env == {
            "GIT_SSH_COMMAND": "ssh -i dummy_inline_key -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new"
        }

    def test_configure_hook_env(self):
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_ONLY_INLINE_KEY)
        assert hasattr(hook, "private_key")

        hook.set_git_env("dummy_inline_key")

        with hook.configure_hook_env():
            command = hook.env.get("GIT_SSH_COMMAND")
            temp_key_path = command.split()[2]
            assert os.path.exists(temp_key_path)

        assert not os.path.exists(temp_key_path)

    def test_ssh_port(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_with_port",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={"key_file": "/files/pkey.pem", "ssh_port": "2222"},
            )
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_with_port")
        with hook.configure_hook_env():
            cmd = hook.env["GIT_SSH_COMMAND"]
            assert "-p 2222" in cmd

    def test_proxy_command(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_with_proxy",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={
                    "key_file": "/files/pkey.pem",
                    "host_proxy_cmd": "ssh -W %h:%p bastion.example.com",
                },
            )
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_with_proxy")
        with hook.configure_hook_env():
            cmd = hook.env["GIT_SSH_COMMAND"]
            assert "ProxyCommand='ssh -W %h:%p bastion.example.com'" in cmd

    def test_known_hosts_file(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_known_hosts",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={
                    "key_file": "/files/pkey.pem",
                    "strict_host_key_checking": "yes",
                    "known_hosts_file": "/etc/ssh/known_hosts",
                },
            )
        )
        hook = GitHook(git_conn_id="git_known_hosts")
        with hook.configure_hook_env():
            cmd = hook.env["GIT_SSH_COMMAND"]
            assert "-o StrictHostKeyChecking=yes" in cmd
            assert "-o UserKnownHostsFile=/etc/ssh/known_hosts" in cmd
            assert "/dev/null" not in cmd

    def test_ssh_config_file(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_ssh_config",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={
                    "key_file": "/files/pkey.pem",
                    "ssh_config_file": "/home/user/.ssh/config",
                },
            )
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_ssh_config")
        with hook.configure_hook_env():
            cmd = hook.env["GIT_SSH_COMMAND"]
            assert "-F /home/user/.ssh/config" in cmd

    def test_no_key_with_ssh_options_sets_env(self, create_connection_without_db):
        """SSH options without a key still produce GIT_SSH_COMMAND."""
        create_connection_without_db(
            Connection(
                conn_id="git_proxy_only",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={"host_proxy_cmd": "ssh -W %h:%p bastion"},
            )
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_proxy_only")
        assert hook.env == {}
        with hook.configure_hook_env():
            cmd = hook.env["GIT_SSH_COMMAND"]
            assert cmd.startswith("ssh ")
            assert "-i " not in cmd
            assert "ProxyCommand" in cmd

    def test_user_known_hosts_devnull_when_strict_checking_disabled(self, create_connection_without_db):
        """When strict_host_key_checking=no and no known_hosts_file, /dev/null is used."""
        create_connection_without_db(
            Connection(
                conn_id="git_strict_no",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={"key_file": "/files/pkey.pem", "strict_host_key_checking": "no"},
            )
        )
        hook = GitHook(git_conn_id="git_strict_no")
        with hook.configure_hook_env():
            cmd = hook.env["GIT_SSH_COMMAND"]
            assert "-o StrictHostKeyChecking=no" in cmd
            assert "-o UserKnownHostsFile=/dev/null" in cmd

    def test_default_strict_host_key_checking_is_accept_new(self):
        """Relying on the default verifies host keys (accept-new) and warns about the change."""
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_DEFAULT)
        assert hook.strict_host_key_checking == "accept-new"
        with hook.configure_hook_env():
            cmd = hook.env["GIT_SSH_COMMAND"]
            assert "-o StrictHostKeyChecking=accept-new" in cmd
            assert "/dev/null" not in cmd

    def test_explicit_strict_host_key_checking_does_not_warn(self, create_connection_without_db):
        """Setting strict_host_key_checking explicitly suppresses the deprecation warning."""
        create_connection_without_db(
            Connection(
                conn_id="git_strict_explicit",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={"key_file": "/files/pkey.pem", "strict_host_key_checking": "accept-new"},
            )
        )
        with warnings.catch_warnings():
            warnings.simplefilter("error", AirflowProviderDeprecationWarning)
            hook = GitHook(git_conn_id="git_strict_explicit")
        assert hook.strict_host_key_checking == "accept-new"

    def test_passphrase_sets_askpass_env(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_passphrase",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={
                    "key_file": "/files/pkey.pem",
                    "private_key_passphrase": "my_secret",
                },
            )
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_passphrase")
        with hook.configure_hook_env():
            assert "SSH_ASKPASS" in hook.env
            assert hook.env["SSH_ASKPASS_REQUIRE"] == "force"
            askpass_path = hook.env["SSH_ASKPASS"]
            assert os.path.exists(askpass_path)

    def test_passphrase_askpass_cleaned_up(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_passphrase_cleanup",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={
                    "private_key": "inline_key",
                    "private_key_passphrase": "my_secret",
                },
            )
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_passphrase_cleanup")
        askpass_path = None
        with hook.configure_hook_env():
            askpass_path = hook.env.get("SSH_ASKPASS")
            assert askpass_path is not None
            assert os.path.exists(askpass_path)
        # Both the askpass script and the temp key file should be cleaned up
        assert not os.path.exists(askpass_path)

    @pytest.mark.parametrize(
        ("host", "expected_url", "expected_user", "expected_token"),
        [
            pytest.param(
                "https://airflow_cen:CLEARTEXT_TOKEN@gitlab.example.com/pibi/dags.git",
                "https://gitlab.example.com/pibi/dags.git",
                "airflow_cen",
                "CLEARTEXT_TOKEN",
                id="user-and-password",
            ),
            pytest.param(
                "https://airflow_cen:tok%40en%2F1@gitlab.example.com/pibi/dags.git",
                "https://gitlab.example.com/pibi/dags.git",
                "airflow_cen",
                "tok@en/1",
                id="percent-encoded-password",
            ),
            pytest.param(
                "https://gitlab.example.com/pibi/dags.git",
                "https://gitlab.example.com/pibi/dags.git",
                "user",
                None,
                id="no-credentials",
            ),
            pytest.param(
                "https://airflow_cen@gitlab.example.com/pibi/dags.git",
                "https://airflow_cen@gitlab.example.com/pibi/dags.git",
                "user",
                None,
                id="username-only-is-left-alone",
            ),
            pytest.param(
                "https://gitlab.example.com/pibi/a@b/dags.git",
                "https://gitlab.example.com/pibi/a@b/dags.git",
                "user",
                None,
                id="at-sign-in-path",
            ),
        ],
    )
    def test_credentials_embedded_in_the_host_do_not_stay_in_the_url(
        self, host, expected_url, expected_user, expected_token, create_connection_without_db
    ):
        create_connection_without_db(
            Connection(conn_id="git_embedded_credentials", host=host, conn_type="git")
        )

        hook = GitHook(git_conn_id="git_embedded_credentials")

        assert hook.repo_url == expected_url
        assert hook.user_name == expected_user
        assert hook.auth_token == expected_token

    def test_connection_fields_win_over_credentials_embedded_in_the_host(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_embedded_and_explicit",
                host="https://embedded_user:embedded_token@gitlab.example.com/pibi/dags.git",
                login="explicit_user",
                password="explicit_token",
                conn_type="git",
            )
        )

        hook = GitHook(git_conn_id="git_embedded_and_explicit")

        assert hook.repo_url == "https://gitlab.example.com/pibi/dags.git"
        assert hook.user_name == "explicit_user"
        assert hook.auth_token == "explicit_token"

    def test_token_credential_env_and_cleanup(self, create_connection_without_db):
        token = "tok$with'quote"
        create_connection_without_db(
            Connection(
                conn_id="git_token_credential",
                host=AIRFLOW_HTTPS_URL,
                password=token,
                conn_type="git",
            )
        )
        hook = GitHook(git_conn_id="git_token_credential")
        helper_path = None

        with mock.patch.dict(os.environ, {"GIT_TERMINAL_PROMPT": "1"}, clear=False):
            with hook.configure_hook_env():
                assert hook.env["GIT_CONFIG_COUNT"] == "2"
                # Entry order is load-bearing: reset (index 0) must precede the helper (index 1).
                assert hook.env["GIT_CONFIG_KEY_0"] == "credential.https://github.com.helper"
                assert hook.env["GIT_CONFIG_VALUE_0"] == ""
                assert hook.env["GIT_CONFIG_KEY_1"] == "credential.https://github.com.helper"
                assert hook.env["GIT_TERMINAL_PROMPT"] == "0"
                helper_path = helper_path_from(hook.env["GIT_CONFIG_VALUE_1"])
                assert os.path.exists(helper_path)

                # The credential is passed in the environment, never written to the script
                assert token not in pathlib.Path(helper_path).read_text()
                assert os.environ["AIRFLOW_GIT_TOKEN"] == token

            assert os.environ["GIT_TERMINAL_PROMPT"] == "1"
            assert "AIRFLOW_GIT_TOKEN" not in os.environ
            assert "GIT_CONFIG_COUNT" not in hook.env

        assert not os.path.exists(helper_path)

    def test_token_credential_uses_connection_login(self, create_connection_without_db):
        username = "token_user"
        create_connection_without_db(
            Connection(
                conn_id="my_git_conn_https_with_login",
                host=AIRFLOW_HTTPS_URL,
                login=username,
                password=ACCESS_TOKEN,
                conn_type="git",
            )
        )
        hook = GitHook(git_conn_id="my_git_conn_https_with_login")

        with hook.configure_hook_env():
            assert hook.env["AIRFLOW_GIT_USER"] == username
            assert hook.env["AIRFLOW_GIT_TOKEN"] == ACCESS_TOKEN

    @pytest.mark.parametrize(
        "extra",
        [
            pytest.param({"key_file": "/files/pkey.pem"}, id="key_file"),
            pytest.param({"private_key": "inline_key"}, id="private_key"),
            pytest.param({"known_hosts_file": "/files/known_hosts"}, id="known_hosts_file"),
            pytest.param({"ssh_config_file": "/files/ssh_config"}, id="ssh_config_file"),
            pytest.param({"host_proxy_cmd": "nc %h %p"}, id="host_proxy_cmd"),
            pytest.param({"ssh_port": "2222"}, id="ssh_port"),
        ],
    )
    def test_token_credential_env_is_set_alongside_ssh_options(self, extra, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_token_with_ssh_options",
                host=AIRFLOW_HTTPS_URL,
                password=ACCESS_TOKEN,
                conn_type="git",
                extra={"strict_host_key_checking": "accept-new", **extra},
            )
        )
        hook = GitHook(git_conn_id="git_token_with_ssh_options")

        with hook.configure_hook_env():
            assert hook.env["AIRFLOW_GIT_TOKEN"] == ACCESS_TOKEN
            assert hook.env["GIT_TERMINAL_PROMPT"] == "0"

    def test_credential_helper_answers_only_the_repository_host(self, create_connection_without_db):
        """A submodule url that impersonates the repo host in its username gets nothing.

        git matches the configured credential scope against the url it parsed, so
        ``http://<repo host>'@evil/x.git`` — whose host is evil — never reaches the helper.
        """
        with recording_git_server() as (repo_port, repo_received):
            with recording_git_server() as (other_port, other_received):
                create_connection_without_db(
                    Connection(
                        conn_id="git_token_credential_scope",
                        host=f"http://127.0.0.1:{repo_port}/repo.git",
                        login="token_user",
                        password=ACCESS_TOKEN,
                        conn_type="git",
                    )
                )
                hook = GitHook(git_conn_id="git_token_credential_scope")

                with hook.configure_hook_env():
                    git_ls_remote(f"http://127.0.0.1:{repo_port}/repo.git", hook.env)
                    git_ls_remote(f"http://127.0.0.1:{repo_port}'@127.0.0.1:{other_port}/x.git", hook.env)
                    git_ls_remote(f"http://127.0.0.1:{other_port}/x.git", hook.env)

        assert repo_received == [f"token_user:{ACCESS_TOKEN}"]
        assert ACCESS_TOKEN not in "".join(other_received)

    def test_credential_helper_survives_a_temp_dir_containing_spaces(
        self, create_connection_without_db, monkeypatch, tmp_path
    ):
        """git runs the helper value through a shell, so an unquoted path would split on space."""
        spaced_tmp = tmp_path / "tmp dir with spaces"
        spaced_tmp.mkdir()
        # gettempdir() caches its answer, so TMPDIR alone would not be read by this point
        monkeypatch.setattr(tempfile, "tempdir", str(spaced_tmp))

        with recording_git_server() as (port, received):
            create_connection_without_db(
                Connection(
                    conn_id="git_spaced_tmpdir",
                    host=f"http://127.0.0.1:{port}/repo.git",
                    login="token_user",
                    password=ACCESS_TOKEN,
                    conn_type="git",
                )
            )
            hook = GitHook(git_conn_id="git_spaced_tmpdir")

            with hook.configure_hook_env():
                git_ls_remote(f"http://127.0.0.1:{port}/repo.git", hook.env)

        assert received == [f"token_user:{ACCESS_TOKEN}"]

    def test_token_credential_env_skipped_for_ssh_transport(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_ssh_with_password",
                host=AIRFLOW_GIT,
                password=ACCESS_TOKEN,
                conn_type="git",
                extra={"key_file": "/files/pkey.pem", "strict_host_key_checking": "accept-new"},
            )
        )
        hook = GitHook(git_conn_id="git_ssh_with_password")

        with hook.configure_hook_env():
            assert "GIT_CONFIG_COUNT" not in hook.env
            assert "AIRFLOW_GIT_TOKEN" not in hook.env

    def test_git_config_extra_sets_and_cleans_up_env(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_extra_config",
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={
                    "git_config": {
                        "http.proactiveAuth": "basic",
                        "http.sslVerify": True,
                        "http.followRedirects": False,
                        "http.lowSpeedLimit": 1000,
                        "http.lowSpeedTime": 1.5,
                        "http.extraHeader": "",
                    }
                },
            )
        )
        hook = GitHook(git_conn_id="git_extra_config")

        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("GIT_CONFIG_COUNT", None)
            with hook.configure_hook_env():
                expected = {
                    "GIT_CONFIG_COUNT": "6",
                    "GIT_CONFIG_KEY_0": "http.proactiveAuth",
                    "GIT_CONFIG_VALUE_0": "basic",
                    "GIT_CONFIG_KEY_1": "http.sslVerify",
                    "GIT_CONFIG_VALUE_1": "true",
                    "GIT_CONFIG_KEY_2": "http.followRedirects",
                    "GIT_CONFIG_VALUE_2": "false",
                    "GIT_CONFIG_KEY_3": "http.lowSpeedLimit",
                    "GIT_CONFIG_VALUE_3": "1000",
                    "GIT_CONFIG_KEY_4": "http.lowSpeedTime",
                    "GIT_CONFIG_VALUE_4": "1.5",
                    "GIT_CONFIG_KEY_5": "http.extraHeader",
                    "GIT_CONFIG_VALUE_5": "",
                }
                for key, val in expected.items():
                    assert hook.env[key] == val
                    assert os.environ[key] == val

            for key in expected:
                assert key not in hook.env
                assert key not in os.environ

    def test_git_config_extra_merges_with_existing_and_token_credential_env(
        self, create_connection_without_db
    ):
        create_connection_without_db(
            Connection(
                conn_id="git_extra_config_with_token",
                host=AIRFLOW_HTTPS_URL,
                login="token_user",
                password=ACCESS_TOKEN,
                conn_type="git",
                extra={
                    "git_config": {
                        "http.proactiveAuth": "basic",
                        "http.extraHeader": "X-Custom: 1",
                    }
                },
            )
        )
        hook = GitHook(git_conn_id="git_extra_config_with_token")
        pre_existing = {
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "core.autocrlf",
            "GIT_CONFIG_VALUE_0": "false",
        }

        with mock.patch.dict(os.environ, pre_existing, clear=False):
            with hook.configure_hook_env():
                # Pre-existing index 0 stays intact; git_config takes 1..2; token helper takes 3..4.
                assert os.environ["GIT_CONFIG_KEY_0"] == "core.autocrlf"
                assert os.environ["GIT_CONFIG_VALUE_0"] == "false"

                assert hook.env["GIT_CONFIG_COUNT"] == "5"
                assert os.environ["GIT_CONFIG_COUNT"] == "5"
                assert hook.env["GIT_CONFIG_KEY_1"] == "http.proactiveAuth"
                assert hook.env["GIT_CONFIG_VALUE_1"] == "basic"
                assert hook.env["GIT_CONFIG_KEY_2"] == "http.extraHeader"
                assert hook.env["GIT_CONFIG_VALUE_2"] == "X-Custom: 1"
                assert hook.env["GIT_CONFIG_KEY_3"] == "credential.https://github.com.helper"
                assert hook.env["GIT_CONFIG_VALUE_3"] == ""
                assert hook.env["GIT_CONFIG_KEY_4"] == "credential.https://github.com.helper"
                assert os.path.exists(helper_path_from(hook.env["GIT_CONFIG_VALUE_4"]))

            assert os.environ["GIT_CONFIG_COUNT"] == "1"
            assert os.environ["GIT_CONFIG_KEY_0"] == "core.autocrlf"
            assert os.environ["GIT_CONFIG_VALUE_0"] == "false"
            for idx in range(1, 5):
                assert f"GIT_CONFIG_KEY_{idx}" not in os.environ
                assert f"GIT_CONFIG_VALUE_{idx}" not in os.environ
                assert f"GIT_CONFIG_KEY_{idx}" not in hook.env
                assert f"GIT_CONFIG_VALUE_{idx}" not in hook.env
            assert "GIT_CONFIG_COUNT" not in hook.env

    def test_git_config_extra_ignores_invalid_existing_git_config_count(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_extra_config_bad_count",
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={"git_config": {"http.proactiveAuth": "basic"}},
            )
        )
        hook = GitHook(git_conn_id="git_extra_config_bad_count")

        with mock.patch.dict(os.environ, {"GIT_CONFIG_COUNT": "not-an-int"}, clear=False):
            with hook.configure_hook_env():
                assert hook.env["GIT_CONFIG_COUNT"] == "1"
                assert os.environ["GIT_CONFIG_COUNT"] == "1"
                assert hook.env["GIT_CONFIG_KEY_0"] == "http.proactiveAuth"
                assert hook.env["GIT_CONFIG_VALUE_0"] == "basic"

            assert os.environ["GIT_CONFIG_COUNT"] == "not-an-int"
            assert "GIT_CONFIG_COUNT" not in hook.env

    def test_git_config_extra_applies_with_github_app_auth(self, create_connection_without_db, monkeypatch):
        create_connection_without_db(
            Connection(
                conn_id="git_app_with_git_config",
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={
                    "github_app_id": "12345",
                    "github_installation_id": "67890",
                    "private_key": "inline_pem_key",
                    "git_config": {"http.proactiveAuth": "basic"},
                },
            )
        )
        monkeypatch.setattr(
            "airflow.providers.git.hooks.git.GitHook._get_github_app_token",
            lambda self: ("x-access-token", "ghs_test_token", datetime.now(UTC) + timedelta(hours=1)),
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_app_with_git_config")

        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("GIT_CONFIG_COUNT", None)
            with hook.configure_hook_env():
                assert hook.env["GIT_CONFIG_COUNT"] == "3"
                assert hook.env["GIT_CONFIG_KEY_0"] == "http.proactiveAuth"
                assert hook.env["GIT_CONFIG_VALUE_0"] == "basic"
                assert hook.env["GIT_CONFIG_KEY_1"] == "credential.https://github.com.helper"
                assert hook.env["GIT_CONFIG_VALUE_1"] == ""
                assert hook.env["GIT_CONFIG_KEY_2"] == "credential.https://github.com.helper"

            assert "GIT_CONFIG_COUNT" not in os.environ
            assert "GIT_CONFIG_COUNT" not in hook.env

    @pytest.mark.parametrize(
        ("git_config", "error_match"),
        [
            pytest.param("secret_string_not_a_dict", "must be a JSON object/dict", id="string"),
            pytest.param(["http.proactiveAuth"], "must be a JSON object/dict", id="list"),
            pytest.param(123, "must be a JSON object/dict", id="int"),
            pytest.param({"": "true"}, "Invalid key in 'git_config' extra", id="empty-key"),
            pytest.param({"   ": "true"}, "Invalid key in 'git_config' extra", id="whitespace-key"),
            pytest.param({"proactiveAuth": "true"}, "Invalid key in 'git_config' extra", id="missing-dot"),
            pytest.param({".proactiveAuth": "true"}, "Invalid key in 'git_config' extra", id="empty-section"),
            pytest.param({"http.": "true"}, "Invalid key in 'git_config' extra", id="empty-var"),
            pytest.param({"http.a\nb": "true"}, "Invalid key in 'git_config' extra", id="newline-key"),
            pytest.param({"http.a\x00b": "true"}, "Invalid key in 'git_config' extra", id="null-byte-key"),
            pytest.param(
                {"http.extraHeader": None},
                "Invalid value type for 'git_config' key 'http.extraHeader'",
                id="none-value",
            ),
            pytest.param(
                {"http.extraHeader": ["secret_token_value"]},
                "Invalid value type for 'git_config' key 'http.extraHeader'",
                id="list-value",
            ),
            pytest.param(
                {"http.extraHeader": {"nested": "secret_token_value"}},
                "Invalid value type for 'git_config' key 'http.extraHeader'",
                id="dict-value",
            ),
            pytest.param(
                {"http.extraHeader": "secret\x00value"},
                "Invalid null byte in 'git_config' value for key 'http.extraHeader'",
                id="null-byte-value",
            ),
        ],
    )
    def test_git_config_extra_invalid_raises(self, git_config, error_match, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_invalid_config",
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={"git_config": git_config},
            )
        )
        with pytest.raises(ValueError, match=error_match) as exc_info:
            GitHook(git_conn_id="git_invalid_config")
        assert "secret_token_value" not in str(exc_info.value)
        assert "secret_string_not_a_dict" not in str(exc_info.value)

    @pytest.mark.skipif(Git().version_info < (2, 46), reason="http.proactiveAuth requires git 2.46 or higher")
    @pytest.mark.parametrize(
        ("use_proactive_auth", "expect_token"),
        [
            pytest.param(False, False, id="default-anonymous"),
            pytest.param(True, True, id="proactive-auth"),
        ],
    )
    def test_git_config_extra_proactive_auth_without_401(
        self, use_proactive_auth, expect_token, create_connection_without_db
    ):
        with recording_git_server(status=404) as (port, received):
            url = f"http://127.0.0.1:{port}/repo.git"
            extra = (
                {"git_config": {f"http.http://127.0.0.1:{port}/.proactiveAuth": "basic"}}
                if use_proactive_auth
                else {}
            )
            create_connection_without_db(
                Connection(
                    conn_id=f"git_proactive_auth_{use_proactive_auth}",
                    host=url,
                    login="token_user",
                    password=ACCESS_TOKEN,
                    conn_type="git",
                    extra=extra,
                )
            )
            hook = GitHook(git_conn_id=f"git_proactive_auth_{use_proactive_auth}")

            with hook.configure_hook_env():
                git_ls_remote(url, hook.env)

        if expect_token:
            assert received
            assert set(received) == {f"token_user:{ACCESS_TOKEN}"}
        else:
            assert received == []

    def test_passphrase_askpass_script_is_executable(self, create_connection_without_db):
        """ssh must be able to exec the helper: it has to be closed before it runs (ETXTBSY on Linux)."""
        create_connection_without_db(
            Connection(
                conn_id="git_passphrase_exec",
                host=AIRFLOW_GIT,
                conn_type="git",
                extra={
                    "key_file": "/files/pkey.pem",
                    "private_key_passphrase": "my_secret",
                },
            )
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_passphrase_exec")
        with hook.configure_hook_env():
            result = subprocess.run([hook.env["SSH_ASKPASS"]], capture_output=True, text=True, check=True)
        assert result.stdout.strip() == "my_secret"

    # --- GitHub App auth tests ---

    def test_only_app_id_without_installation_id_raises(self):
        with pytest.raises(
            ValueError, match="Both 'github_app_id' and 'github_installation_id' must be provided"
        ):
            GitHook(git_conn_id=CONN_APP_ONLY_APP_ID)

    def test_only_installation_id_without_app_id_raises(self):
        with pytest.raises(
            ValueError,
            match="Both 'github_app_id' and 'github_installation_id' must be provided",
        ):
            GitHook(git_conn_id=CONN_APP_ONLY_INSTALLATION_ID)

    def test_app_id_and_installation_id_without_key_does_not_raise_on_init(self):
        hook = GitHook(git_conn_id=CONN_APP_NO_KEY)

        assert hook.github_app_id == "12345"
        assert hook.github_installation_id == "67890"
        assert hook.private_key is None

    @pytest.mark.parametrize(
        ("conn_id", "expected"),
        [
            pytest.param(CONN_APP_NO_KEY, True, id="github-app"),
            pytest.param(CONN_HTTPS, False, id="token"),
        ],
    )
    def test_uses_github_app_auth(self, conn_id, expected):
        assert GitHook(git_conn_id=conn_id).uses_github_app_auth is expected

    def test_app_auth_with_key_file_reads_file(self, create_connection_without_db, tmp_path, monkeypatch):
        key_file = tmp_path / "app_key.pem"
        key_file.write_text("file_pem_key_content")
        create_connection_without_db(
            Connection(
                conn_id="git_app_key_file",
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={
                    "github_app_id": "12345",
                    "github_installation_id": "67890",
                    "key_file": str(key_file),
                },
            )
        )
        from datetime import datetime, timedelta

        mock_expiry = datetime.now(UTC) + timedelta(hours=1)
        monkeypatch.setattr(
            "airflow.providers.git.hooks.git.GitHook._get_github_app_token",
            lambda self: ("x-access-token", "ghs_test_token", mock_expiry),
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_app_key_file")

        assert hook.private_key == "file_pem_key_content"

    def test_app_auth_with_missing_key_file_raises(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="git_app_missing_key_file",
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={
                    "github_app_id": "12345",
                    "github_installation_id": "67890",
                    "key_file": "/nonexistent/path/key.pem",
                },
            )
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            with pytest.raises(FileNotFoundError):
                GitHook(git_conn_id="git_app_missing_key_file")

    def test_app_auth_defers_token_fetch(self, monkeypatch):
        """GitHub App token is not fetched in __init__, only on configure_hook_env."""
        from datetime import datetime, timedelta

        mock_called = []

        def mock_get_token(self):
            mock_called.append(True)
            return ("x-access-token", "ghs_test_token", datetime.now(UTC) + timedelta(hours=1))

        monkeypatch.setattr(
            "airflow.providers.git.hooks.git.GitHook._get_github_app_token",
            mock_get_token,
        )
        # __init__ should NOT call _get_github_app_token
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_APP_INLINE_KEY)
        assert len(mock_called) == 0
        assert hook.auth_token is None
        assert hook.github_app_id == "12345"
        assert hook.github_installation_id == "67890"

        # First call to configure_hook_env should trigger the token fetch
        with hook.configure_hook_env():
            assert len(mock_called) == 1
            assert hook.auth_token == "ghs_test_token"
            assert hook.user_name == "x-access-token"

    def test_app_auth_success_stores_app_id_and_installation_id(self):
        """App ID and installation ID are stored at __init__ time."""
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_APP_INLINE_KEY)
        assert hook.github_app_id == "12345"
        assert hook.github_installation_id == "67890"

    @pytest.mark.parametrize(
        ("app_id", "installation_id"),
        [
            ("12345", "67890"),
            (12345, 67890),
        ],
    )
    def test_app_id_and_installation_id_are_stored_as_provided(
        self, app_id, installation_id, create_connection_without_db, monkeypatch
    ):
        from datetime import datetime, timedelta

        create_connection_without_db(
            Connection(
                conn_id="git_app_int_check",
                host=AIRFLOW_HTTPS_URL,
                conn_type="git",
                extra={
                    "github_app_id": app_id,
                    "github_installation_id": installation_id,
                    "private_key": "inline_pem_key",
                },
            )
        )
        monkeypatch.setattr(
            "airflow.providers.git.hooks.git.GitHook._get_github_app_token",
            lambda self: ("x-access-token", "token", datetime.now(UTC) + timedelta(hours=1)),
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id="git_app_int_check")
        assert hook.github_app_id == app_id
        assert hook.github_installation_id == installation_id

    def test_github_app_token_is_scoped_to_the_repository_host(self, monkeypatch):
        """The installation token goes through the same host-scoped helper as a connection token."""
        from datetime import datetime, timedelta

        monkeypatch.setattr(
            "airflow.providers.git.hooks.git.GitHook._get_github_app_token",
            lambda self: (
                "x-access-token",
                "ghs_installation_token",
                datetime.now(UTC) + timedelta(hours=1),
            ),
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_APP_INLINE_KEY)

        with hook.configure_hook_env():
            assert hook.env["GIT_CONFIG_KEY_0"] == "credential.https://github.com.helper"
            assert hook.env["GIT_CONFIG_VALUE_0"] == ""
            assert hook.env["GIT_CONFIG_KEY_1"] == "credential.https://github.com.helper"
            assert hook.env["AIRFLOW_GIT_USER"] == "x-access-token"
            assert hook.env["AIRFLOW_GIT_TOKEN"] == "ghs_installation_token"
            # Nothing sensitive reaches the script, and no prompt-matching remains
            helper_path = helper_path_from(hook.env["GIT_CONFIG_VALUE_1"])
            assert "ghs_installation_token" not in pathlib.Path(helper_path).read_text()
            assert "GIT_ASKPASS" not in hook.env

        assert "AIRFLOW_GIT_TOKEN" not in os.environ

    def test_github_app_token_refresh_near_expiry(self, monkeypatch):
        """Token is refreshed when near expiry during configure_hook_env."""
        from datetime import datetime, timedelta

        mock_get_token_call_count = [0]

        def mock_get_token(self):
            mock_get_token_call_count[0] += 1
            # First call returns token expiring in 3 minutes
            if mock_get_token_call_count[0] == 1:
                return (
                    "x-access-token",
                    f"token_{mock_get_token_call_count[0]}",
                    datetime.now(UTC) + timedelta(minutes=3),
                )
            # Second call (refresh) returns token expiring in 1 hour
            return (
                "x-access-token",
                f"token_{mock_get_token_call_count[0]}",
                datetime.now(UTC) + timedelta(hours=1),
            )

        monkeypatch.setattr(
            "airflow.providers.git.hooks.git.GitHook._get_github_app_token",
            mock_get_token,
        )
        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_APP_INLINE_KEY)
        assert mock_get_token_call_count[0] == 0  # No call in __init__

        # First configure_hook_env triggers first token fetch
        with hook.configure_hook_env():
            assert mock_get_token_call_count[0] == 1
            assert hook.auth_token == "token_1"

        # Second configure_hook_env triggers refresh (token near expiry)
        with hook.configure_hook_env():
            assert mock_get_token_call_count[0] == 2
            assert hook.auth_token == "token_2"

    def test_github_app_integration_call_shape(self, monkeypatch):
        """Verify GithubIntegration is called with correct arguments."""
        from datetime import datetime, timedelta
        from unittest import mock

        mock_integration = mock.MagicMock()
        mock_access_token = mock.MagicMock()
        mock_access_token.token = "ghs_test_token"
        mock_access_token.expires_at = datetime.now(UTC) + timedelta(hours=1)
        mock_integration.get_access_token.return_value = mock_access_token

        import sys
        from types import SimpleNamespace

        fake_github = SimpleNamespace(
            Auth=SimpleNamespace(AppAuth=lambda app_id, key: "auth"),
            GithubIntegration=lambda auth: mock_integration,
        )
        monkeypatch.setitem(sys.modules, "github", fake_github)

        with pytest.warns(AirflowProviderDeprecationWarning, match="accept-new"):
            hook = GitHook(git_conn_id=CONN_APP_INLINE_KEY)
        with hook.configure_hook_env():
            # Verify get_access_token was called with installation_id kwarg
            assert mock_integration.get_access_token.call_count == 1
            _, kwargs = mock_integration.get_access_token.call_args
            assert "installation_id" in kwargs
            assert str(kwargs["installation_id"]) == "67890"
