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
import tempfile
from unittest import mock
from unittest.mock import patch

import httpx
import pytest
import structlog
from keyring.errors import KeyringLocked, NoKeyringError, PasswordSetError

from airflowctl.api.client import Client, ClientKind
from airflowctl.api.datamodels.auth_generated import LoginResponse
from airflowctl.ctl import cli_parser
from airflowctl.ctl.commands import auth_command
from airflowctl.ctl.utils.browser_login import AuthorizationCode
from airflowctl.exceptions import AirflowCtlBrowserLoginException

SSO_METADATA = {
    "grant_types_supported": ["password", "refresh_token", "authorization_code"],
    "code_challenge_methods_supported": ["S256"],
    "authorization_endpoint": "/auth/login/cli",
    "device_authorization_endpoint": None,
    "token_endpoint": "/auth/token/cli",
}
DEVICE_CODE_METADATA = {
    "grant_types_supported": ["password", "refresh_token", "urn:ietf:params:oauth:grant-type:device_code"],
    "code_challenge_methods_supported": [],
    "authorization_endpoint": None,
    "device_authorization_endpoint": "/auth/token/cli/device",
    "token_endpoint": "/auth/token/cli",
}
DEVICE_AUTHORIZATION = {
    "device_code": "device-code",
    "user_code": "WDJB-MJHT",
    "verification_uri": "https://idp.example.com/device",
    "expires_in": 600,
    "interval": 5,
}
NOT_OFFERED = "http://localhost:8080 does not offer device code login (--device-code)."
AUTHORIZATION_CODE = AuthorizationCode(
    code="code", code_verifier="verifier", redirect_uri="http://127.0.0.1:1234/callback"
)


def _make_sso_api_client(metadata: dict) -> Client:
    def handle_request(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v2/auth/cli/metadata":
            return httpx.Response(200, json=metadata)
        assert str(request.url) == "http://localhost:8080/auth/token/cli"
        assert json.loads(request.content)["code_verifier"] == "verifier"
        return httpx.Response(201, json={"access_token": "SSO_TOKEN"})

    return Client(
        base_url="test://server",
        transport=httpx.MockTransport(handle_request),
        token="",
        kind=ClientKind.AUTH,
    )


def _make_device_code_api_client(metadata: dict, token_requests: list[dict]) -> Client:
    """Return a client whose token endpoint answers ``authorization_pending`` once, then a token."""

    def handle_request(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v2/auth/cli/metadata":
            return httpx.Response(200, json=metadata)
        if str(request.url) == "http://localhost:8080/auth/token/cli/device":
            return httpx.Response(200, json=DEVICE_AUTHORIZATION)
        assert str(request.url) == "http://localhost:8080/auth/token/cli"
        token_requests.append(json.loads(request.content))
        if len(token_requests) == 1:
            return httpx.Response(400, json={"detail": "authorization_pending"})
        return httpx.Response(201, json={"access_token": "DEVICE_TOKEN"})

    return Client(
        base_url="test://server",
        transport=httpx.MockTransport(handle_request),
        token="",
        kind=ClientKind.AUTH,
    )


class TestCliAuthCommands:
    parser = cli_parser.get_parser()
    login_response = LoginResponse(
        access_token="TEST_TOKEN",
    )

    @pytest.mark.parametrize(
        ("cli_args", "expected_api_url"),
        [
            ([], "http://localhost:18080"),
            (["--api-url", "http://localhost:19090"], "http://localhost:19090"),
        ],
    )
    @patch.dict(
        os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN", "AIRFLOW_CLI_API_URL": "http://localhost:18080"}
    )
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_AUTH_LOGIN_API_URL"})
    @patch("airflowctl.api.client.keyring")
    def test_login_api_url_resolution(self, mock_keyring, cli_args, expected_api_url, monkeypatch):
        with tempfile.TemporaryDirectory() as temp_airflow_home:
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)
            mock_keyring.get_password.return_value = None

            auth_command.login(
                self.parser.parse_args(["auth", "login", *cli_args]), api_client=mock.MagicMock()
            )

            with open(os.path.join(temp_airflow_home, "TEST_AUTH_LOGIN_API_URL.json")) as f:
                assert json.load(f) == {"api_url": expected_api_url}

    @pytest.mark.parametrize(
        ("cli_args", "expected_api_url"),
        [
            ([], "http://localhost:18080"),
            (["--api-url", "http://localhost:19090"], "http://localhost:19090"),
        ],
    )
    @patch.dict(os.environ, {"AIRFLOW_CLI_API_URL": "http://localhost:18080"})
    def test_get_token_api_url_resolution(self, cli_args, expected_api_url):
        api_client = mock.MagicMock()
        api_client.login.login_with_username_and_password.return_value = self.login_response

        auth_command.get_token(
            self.parser.parse_args(["auth", "token", "--username", "u", "--password", "p", *cli_args]),
            api_client=api_client,
        )

        api_client.refresh_base_url.assert_called_once_with(base_url=expected_api_url, kind=ClientKind.AUTH)

    @pytest.mark.parametrize("env_flag", ["--env", "-e"])
    def test_get_token_rejects_env_option(self, env_flag):
        with pytest.raises(SystemExit) as exc_info:
            self.parser.parse_args(["auth", "token", env_flag, "staging"])
        assert exc_info.value.code == 2

    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_AUTH_LOGIN"})
    @patch("airflowctl.api.client.keyring")
    @pytest.mark.flaky(reruns=3, reruns_delay=10)
    def test_login(self, mock_keyring, api_client_maker, monkeypatch):
        with tempfile.TemporaryDirectory() as temp_airflow_home:
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            api_client = api_client_maker(
                path="/auth/token/cli",
                response_json=self.login_response.model_dump(),
                expected_http_status_code=201,
                kind=ClientKind.AUTH,
            )

            mock_keyring.set_password = mock.MagicMock()
            mock_keyring.get_password.return_value = None
            env = "TEST_AUTH_LOGIN"

            auth_command.login(
                self.parser.parse_args(["auth", "login", "--api-url", "http://localhost:8080"]),
                api_client=api_client,
            )

            config_path = os.path.join(temp_airflow_home, f"{env}.json")
            assert os.path.exists(config_path)
            with open(config_path) as f:
                assert json.load(f) == {"api_url": "http://localhost:8080"}

            mock_keyring.set_password.assert_called_once_with(
                "airflowctl", "api_token_TEST_AUTH_LOGIN", "TEST_TOKEN"
            )

    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch("airflowctl.api.client.keyring")
    def test_login_with_skip_keyring(self, mock_keyring, api_client_maker):
        from keyring.errors import NoKeyringError

        api_client = api_client_maker(
            path="/auth/token/cli",
            response_json=self.login_response.model_dump(),
            expected_http_status_code=201,
            kind=ClientKind.AUTH,
        )

        mock_keyring.set_password.side_effect = NoKeyringError("no backend")
        auth_command.login(
            self.parser.parse_args(["auth", "login", "--skip-keyring", "--api-url", "http://localhost:8080"]),
            api_client=api_client,
        )

    @patch("airflowctl.api.client.keyring")
    def test_login_without_skip_keyring_raises_on_no_keyring(self, mock_keyring, api_client_maker):
        from keyring.errors import NoKeyringError

        api_client = api_client_maker(
            path="/auth/token/cli",
            response_json=self.login_response.model_dump(),
            expected_http_status_code=201,
            kind=ClientKind.AUTH,
        )

        mock_keyring.set_password.side_effect = NoKeyringError("no backend")
        non_tty_stdin = mock.MagicMock()
        non_tty_stdin.isatty.return_value = False
        with (
            patch("sys.stdin", non_tty_stdin),
            pytest.raises(SystemExit, match="1"),
        ):
            auth_command.login(
                self.parser.parse_args(["auth", "login", "--api-url", "http://localhost:8080"]),
                api_client=api_client,
            )

    # Test auth login with username and password
    @patch("airflowctl.api.client.keyring")
    def test_login_with_username_and_password(self, mock_keyring, api_client_maker):
        api_client = api_client_maker(
            path="/auth/token/cli",
            response_json=self.login_response.model_dump(),
            expected_http_status_code=201,
            kind=ClientKind.AUTH,
        )

        mock_keyring.set_password = mock.MagicMock()
        mock_keyring.get_password.return_value = None
        auth_command.login(
            self.parser.parse_args(
                [
                    "auth",
                    "login",
                    "--api-url",
                    "http://localhost:8080",
                    "--username",
                    "test_user",
                    "--password",
                    "test_password",
                ]
            ),
            api_client=api_client,
        )
        mock_keyring.set_password.assert_has_calls(
            [
                mock.call("airflowctl", "api_token_production", "TEST_TOKEN"),
            ]
        )

    @patch("airflowctl.api.client.keyring")
    def test_login_prompts_for_credentials_interactively(self, mock_keyring, api_client_maker):
        """Test that login prompts for username and password when no credentials are supplied on a TTY."""
        api_client = api_client_maker(
            path="/auth/token/cli",
            response_json=self.login_response.model_dump(),
            expected_http_status_code=201,
            kind=ClientKind.AUTH,
        )

        mock_keyring.set_password = mock.MagicMock()
        mock_keyring.get_password.return_value = None

        tty_stdin = mock.MagicMock()
        tty_stdin.isatty.return_value = True

        with (
            patch("sys.stdin", tty_stdin),
            patch("builtins.input", return_value="prompted_user"),
            patch("airflowctl.ctl.commands.auth_command.getpass.getpass", return_value="prompted_pass"),
        ):
            auth_command.login(
                self.parser.parse_args(
                    ["auth", "login", "--api-url", "http://localhost:8080", "--env", "staging"]
                ),
                api_client=api_client,
            )

        mock_keyring.set_password.assert_called_once_with("airflowctl", "api_token_staging", "TEST_TOKEN")

    @patch("airflowctl.api.client.keyring")
    def test_login_prompts_for_password_when_username_provided(self, mock_keyring, api_client_maker):
        """Test that login prompts only for password when --username is supplied but --password is not."""
        api_client = api_client_maker(
            path="/auth/token/cli",
            response_json=self.login_response.model_dump(),
            expected_http_status_code=201,
            kind=ClientKind.AUTH,
        )

        mock_keyring.set_password = mock.MagicMock()
        mock_keyring.get_password.return_value = None

        tty_stdin = mock.MagicMock()
        tty_stdin.isatty.return_value = True

        with (
            patch("sys.stdin", tty_stdin),
            patch("builtins.input") as mock_input,
            patch("airflowctl.ctl.commands.auth_command.getpass.getpass", return_value="prompted_pass"),
        ):
            auth_command.login(
                self.parser.parse_args(
                    ["auth", "login", "--api-url", "http://localhost:8080", "--username", "known_user"]
                ),
                api_client=api_client,
            )
            mock_input.assert_not_called()

        mock_keyring.set_password.assert_called_once_with("airflowctl", "api_token_production", "TEST_TOKEN")

    def test_login_no_credentials_non_interactive_exits(self, api_client_maker):
        """Test that login exits with an error when no credentials are supplied in a non-interactive context."""
        api_client = api_client_maker(
            path="/auth/token/cli",
            response_json=self.login_response.model_dump(),
            expected_http_status_code=201,
            kind=ClientKind.AUTH,
        )

        non_tty_stdin = mock.MagicMock()
        non_tty_stdin.isatty.return_value = False

        with (
            patch("sys.stdin", non_tty_stdin),
            pytest.raises(SystemExit, match="1"),
        ):
            auth_command.login(
                self.parser.parse_args(["auth", "login", "--api-url", "http://localhost:8080"]),
                api_client=api_client,
            )

    @patch("airflowctl.api.client.keyring")
    def test_login_with_username_and_password_no_keyring_backend(self, mock_keyring, api_client_maker):
        """Test that login fails when no keyring backend is available."""
        from keyring.errors import NoKeyringError

        api_client = api_client_maker(
            path="/auth/token/cli",
            response_json=self.login_response.model_dump(),
            expected_http_status_code=201,
            kind=ClientKind.AUTH,
        )

        mock_keyring.set_password.side_effect = NoKeyringError("no backend")
        with pytest.raises(SystemExit, match="1"):
            auth_command.login(
                self.parser.parse_args(
                    [
                        "auth",
                        "login",
                        "--api-url",
                        "http://localhost:8080",
                        "--username",
                        "test_user",
                        "--password",
                        "test_password",
                    ]
                ),
                api_client=api_client,
            )

    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    @patch("airflowctl.api.client.keyring")
    def test_login_with_sso(self, mock_keyring, mock_get_authorization_code, monkeypatch, tmp_path):
        monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
        mock_get_authorization_code.return_value = AUTHORIZATION_CODE
        mock_keyring.get_password.return_value = None

        auth_command.login(
            self.parser.parse_args(
                [
                    "auth",
                    "login",
                    "--api-url",
                    "http://localhost:8080",
                    "--sso",
                    "--no-browser",
                    "--timeout",
                    "30",
                ]
            ),
            api_client=_make_sso_api_client(SSO_METADATA),
        )

        mock_get_authorization_code.assert_called_once_with(
            authorization_url="http://localhost:8080/auth/login/cli",
            open_browser=False,
            timeout=30,
        )
        mock_keyring.set_password.assert_called_once_with("airflowctl", "api_token_production", "SSO_TOKEN")

    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    @patch("airflowctl.api.client.keyring")
    def test_login_with_sso_skip_keyring_prints_token(
        self, mock_keyring, mock_get_authorization_code, capsys, monkeypatch, tmp_path
    ):
        monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
        mock_get_authorization_code.return_value = AUTHORIZATION_CODE
        mock_keyring.get_password.return_value = None

        auth_command.login(
            self.parser.parse_args(
                ["auth", "login", "--api-url", "http://localhost:8080", "--sso", "--skip-keyring"]
            ),
            api_client=_make_sso_api_client(SSO_METADATA),
        )

        assert capsys.readouterr().out == "SSO_TOKEN\n"
        mock_keyring.set_password.assert_not_called()

    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    @patch("airflowctl.api.client.keyring", autospec=True)
    def test_login_with_sso_skip_keyring_in_debug_mode_reports_the_stored_token(
        self, mock_keyring, mock_get_authorization_code, capsys, monkeypatch, tmp_path
    ):
        monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
        monkeypatch.setenv("AIRFLOW_CLI_DEBUG_MODE", "true")
        mock_get_authorization_code.return_value = AUTHORIZATION_CODE

        auth_command.login(
            self.parser.parse_args(
                ["auth", "login", "--api-url", "http://localhost:8080", "--sso", "--skip-keyring"]
            ),
            api_client=_make_sso_api_client(SSO_METADATA),
        )

        captured = capsys.readouterr()
        assert "SSO_TOKEN" not in captured.out
        assert "Login successful!" in captured.out
        assert captured.err == ""
        debug_creds = json.loads((tmp_path / "debug_creds_production.json").read_text())
        assert debug_creds == {"api_token_production": "SSO_TOKEN"}

    @pytest.mark.parametrize(
        ("error", "expected_cause"),
        [
            pytest.param(
                NoKeyringError("no backend"),
                "Keyring backend is not available. Cannot save credentials.",
                id="no-keyring",
            ),
            pytest.param(
                KeyringLocked("Failed to unlock!"),
                "Cannot save credentials to the keyring: Failed to unlock!",
                id="locked",
            ),
            pytest.param(
                PasswordSetError(),
                "Cannot save credentials to the keyring: PasswordSetError",
                id="set-error",
            ),
            pytest.param(
                ValueError("Incorrect Password"),
                "Cannot save credentials to the keyring: Incorrect Password",
                id="wrong-password",
            ),
        ],
    )
    # structlog prints to stdout unless configured, which __main__ does but the tests don't.
    @patch("airflowctl.api.client.log", spec=structlog.stdlib.BoundLogger)
    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    @patch("airflowctl.api.client.keyring")
    def test_login_with_sso_keyring_failure_prints_token(
        self,
        mock_keyring,
        mock_get_authorization_code,
        mock_log,
        error,
        expected_cause,
        capsys,
        monkeypatch,
        tmp_path,
    ):
        monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
        mock_get_authorization_code.return_value = AUTHORIZATION_CODE
        mock_keyring.get_password.return_value = None
        mock_keyring.set_password.side_effect = error

        auth_command.login(
            self.parser.parse_args(["auth", "login", "--api-url", "http://localhost:8080", "--sso"]),
            api_client=_make_sso_api_client(SSO_METADATA),
        )

        captured = capsys.readouterr()
        assert captured.out == "SSO_TOKEN\n"
        assert captured.err.splitlines() == [
            expected_cause,
            "Set AIRFLOW_CLI_TOKEN to the printed token to use it.",
        ]

    @pytest.mark.parametrize(
        ("error", "expected_cause"),
        [
            pytest.param(
                PermissionError(13, "Permission denied"),
                "Could not save the credentials: [Errno 13] Permission denied",
                id="read-only-home",
            ),
            pytest.param(
                OSError(28, "No space left on device"),
                "Could not save the credentials: [Errno 28] No space left on device",
                id="disk-full",
            ),
            pytest.param(EOFError(), "Could not save the credentials: EOFError", id="no-tty-for-password"),
        ],
    )
    @patch("airflowctl.ctl.commands.auth_command.Credentials.save", autospec=True)
    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    def test_login_with_sso_save_failure_prints_token(
        self, mock_get_authorization_code, mock_save, error, expected_cause, capsys
    ):
        mock_get_authorization_code.return_value = AUTHORIZATION_CODE
        mock_save.side_effect = error

        auth_command.login(
            self.parser.parse_args(["auth", "login", "--api-url", "http://localhost:8080", "--sso"]),
            api_client=_make_sso_api_client(SSO_METADATA),
        )

        captured = capsys.readouterr()
        assert captured.out == "SSO_TOKEN\n"
        assert captured.err.splitlines() == [
            expected_cause,
            "Set AIRFLOW_CLI_TOKEN to the printed token to use it.",
        ]

    @pytest.mark.parametrize(
        "metadata",
        [
            pytest.param({**SSO_METADATA, "grant_types_supported": ["password"]}, id="no-authorization-code"),
            pytest.param({**SSO_METADATA, "code_challenge_methods_supported": ["plain"]}, id="no-s256"),
            pytest.param({**SSO_METADATA, "authorization_endpoint": None}, id="no-authorization-endpoint"),
            pytest.param(
                {**SSO_METADATA, "authorization_endpoint": "//evil.example.com/login"},
                id="foreign-authorization-endpoint",
            ),
            pytest.param(
                {**SSO_METADATA, "token_endpoint": "https://evil.example.com/token"},
                id="foreign-token-endpoint",
            ),
        ],
    )
    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    def test_login_with_sso_not_offered(self, mock_get_authorization_code, metadata):
        with pytest.raises(SystemExit):
            auth_command.login(
                self.parser.parse_args(["auth", "login", "--api-url", "http://localhost:8080", "--sso"]),
                api_client=_make_sso_api_client(metadata),
            )

        mock_get_authorization_code.assert_not_called()

    @pytest.mark.parametrize("sso_flag", ["--sso", "--device-code"])
    @pytest.mark.parametrize(
        "extra_args",
        [["--username", "user"], ["--password", "pass"], ["--api-token", "token"]],
    )
    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    def test_login_with_sso_incompatible_args(
        self, mock_get_authorization_code, extra_args, sso_flag, capsys
    ):
        with pytest.raises(SystemExit):
            auth_command.login(
                self.parser.parse_args(
                    ["auth", "login", "--api-url", "http://localhost:8080", sso_flag, *extra_args]
                ),
                api_client=_make_sso_api_client(SSO_METADATA),
            )

        mock_get_authorization_code.assert_not_called()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert f"{sso_flag} is not compatible" in captured.err

    @pytest.mark.parametrize("sso_flag", ["--sso", "--device-code"])
    @pytest.mark.parametrize("extra_args", [["--username", "user"], ["--password", "pass"]])
    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    def test_get_token_with_sso_incompatible_args(
        self, mock_get_authorization_code, extra_args, sso_flag, capsys
    ):
        with pytest.raises(SystemExit):
            auth_command.get_token(
                self.parser.parse_args(
                    ["auth", "token", "--api-url", "http://localhost:8080", sso_flag, *extra_args]
                ),
                api_client=_make_sso_api_client(SSO_METADATA),
            )

        mock_get_authorization_code.assert_not_called()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert f"{sso_flag} is not compatible" in captured.err

    @pytest.mark.parametrize(
        ("command", "subcommand"),
        [pytest.param(auth_command.login, "login", id="login"), (auth_command.get_token, "token")],
    )
    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    def test_sso_error_is_not_read_as_markup(self, mock_get_authorization_code, command, subcommand, capsys):
        mock_get_authorization_code.side_effect = AirflowCtlBrowserLoginException("refused [/oops]")

        with pytest.raises(SystemExit):
            command(
                self.parser.parse_args(["auth", subcommand, "--api-url", "http://localhost:8080", "--sso"]),
                api_client=_make_sso_api_client(SSO_METADATA),
            )

        captured = capsys.readouterr()
        assert captured.out == ""
        assert "refused [/oops]" in captured.err

    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    def test_get_token_with_sso(self, mock_get_authorization_code, capsys):
        mock_get_authorization_code.return_value = AUTHORIZATION_CODE

        auth_command.get_token(
            self.parser.parse_args(["auth", "token", "--api-url", "http://localhost:8080", "--sso"]),
            api_client=_make_sso_api_client(SSO_METADATA),
        )

        assert capsys.readouterr().out == "SSO_TOKEN\n"
        mock_get_authorization_code.assert_called_once_with(
            authorization_url="http://localhost:8080/auth/login/cli",
            open_browser=True,
            timeout=auth_command.DEFAULT_LOGIN_TIMEOUT,
        )

    @pytest.mark.parametrize(
        ("command", "args"),
        [
            pytest.param(auth_command.login, ["login", "--api-token", "token"], id="login"),
            pytest.param(auth_command.get_token, ["token", "--username", "u", "--password", "p"], id="token"),
        ],
    )
    @pytest.mark.parametrize(
        ("extra_args", "message"),
        [
            pytest.param(["--no-browser"], "--no-browser can only be used with --sso.", id="no-browser"),
            pytest.param(
                ["--timeout", "30"], "--timeout can only be used with --sso or --device-code.", id="timeout"
            ),
        ],
    )
    @patch("airflowctl.api.client.keyring")
    def test_sso_only_args_without_sso(self, mock_keyring, command, args, extra_args, message, capsys):
        api_client = mock.MagicMock()

        with pytest.raises(SystemExit):
            command(
                self.parser.parse_args(["auth", *args, "--api-url", "http://localhost:8080", *extra_args]),
                api_client=api_client,
            )

        api_client.login.login_with_username_and_password.assert_not_called()
        mock_keyring.set_password.assert_not_called()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert message in captured.err

    @patch("airflowctl.ctl.utils.device_login.time", autospec=True)
    @patch("airflowctl.api.client.keyring", autospec=True)
    def test_login_with_device_code(self, mock_keyring, mock_time, monkeypatch, tmp_path, capsys):
        monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
        mock_keyring.get_password.return_value = None
        mock_time.monotonic.return_value = 0.0
        token_requests: list[dict] = []

        auth_command.login(
            self.parser.parse_args(["auth", "login", "--api-url", "http://localhost:8080", "--device-code"]),
            api_client=_make_device_code_api_client(DEVICE_CODE_METADATA, token_requests),
        )

        assert (
            token_requests
            == [{"grant_type": "urn:ietf:params:oauth:grant-type:device_code", "device_code": "device-code"}]
            * 2
        )
        mock_keyring.set_password.assert_called_once_with(
            "airflowctl", "api_token_production", "DEVICE_TOKEN"
        )
        captured = capsys.readouterr()
        assert "https://idp.example.com/device and enter the code: WDJB-MJHT" in captured.err
        assert "Login successful" in captured.out

    @pytest.mark.parametrize(
        "sso_flags",
        [
            pytest.param(["--device-code"], id="device-code"),
            pytest.param(["--sso", "--device-code"], id="sso"),
        ],
    )
    @patch("airflowctl.ctl.utils.device_login.time", autospec=True)
    def test_get_token_with_device_code(self, mock_time, sso_flags, capsys):
        mock_time.monotonic.return_value = 0.0
        auth_command.get_token(
            self.parser.parse_args(["auth", "token", "--api-url", "http://localhost:8080", *sso_flags]),
            api_client=_make_device_code_api_client(DEVICE_CODE_METADATA, []),
        )

        captured = capsys.readouterr()
        assert captured.out == "DEVICE_TOKEN\n"
        assert "WDJB-MJHT" in captured.err

    @pytest.mark.parametrize(
        ("extra_args", "expected_timeout"),
        [([], auth_command.DEFAULT_LOGIN_TIMEOUT), (["--timeout", "30"], 30)],
    )
    @patch("airflowctl.ctl.commands.auth_command.wait_for_device_token", autospec=True)
    def test_device_code_timeout(self, mock_wait_for_device_token, extra_args, expected_timeout):
        mock_wait_for_device_token.return_value = "DEVICE_TOKEN"

        auth_command.get_token(
            self.parser.parse_args(
                ["auth", "token", "--api-url", "http://localhost:8080", "--device-code", *extra_args]
            ),
            api_client=_make_device_code_api_client(DEVICE_CODE_METADATA, []),
        )

        assert mock_wait_for_device_token.call_args.kwargs["timeout"] == expected_timeout

    @pytest.mark.parametrize(
        ("metadata", "message"),
        [
            pytest.param(
                {**DEVICE_CODE_METADATA, "grant_types_supported": ["password"]}, NOT_OFFERED, id="no-grant"
            ),
            pytest.param(
                {**DEVICE_CODE_METADATA, "device_authorization_endpoint": None}, NOT_OFFERED, id="no-endpoint"
            ),
            pytest.param(
                {**DEVICE_CODE_METADATA, "token_endpoint": None}, NOT_OFFERED, id="no-token-endpoint"
            ),
            pytest.param(
                {**DEVICE_CODE_METADATA, "device_authorization_endpoint": "https://evil.example.com/device"},
                "https://evil.example.com/device is not an endpoint of http://localhost:8080.",
                id="foreign-device-endpoint",
            ),
            pytest.param(
                {**SSO_METADATA, "code_challenge_methods_supported": []}, NOT_OFFERED, id="no-browser-login"
            ),
            pytest.param(
                SSO_METADATA, f"{NOT_OFFERED} Use --sso to log in with a browser instead.", id="browser-only"
            ),
        ],
    )
    def test_device_code_not_offered(self, metadata, message, capsys):
        token_requests: list[dict] = []

        with pytest.raises(SystemExit):
            auth_command.login(
                self.parser.parse_args(
                    ["auth", "login", "--api-url", "http://localhost:8080", "--device-code"]
                ),
                api_client=_make_device_code_api_client(metadata, token_requests),
            )

        assert token_requests == []
        err = capsys.readouterr().err
        # rich wraps long lines.
        assert " ".join(err.split()) == f"Login failed: {message}"

    @pytest.mark.parametrize(
        ("metadata", "hint"),
        [
            pytest.param(
                DEVICE_CODE_METADATA, " Use --device-code to log in with a code instead.", id="device-code"
            ),
            pytest.param(
                {**DEVICE_CODE_METADATA, "device_authorization_endpoint": None},
                "",
                id="no-device-code-endpoint",
            ),
        ],
    )
    @patch("airflowctl.ctl.commands.auth_command.get_authorization_code", autospec=True)
    def test_browser_login_not_offered_hint(self, mock_get_authorization_code, metadata, hint, capsys):
        with pytest.raises(SystemExit):
            auth_command.login(
                self.parser.parse_args(["auth", "login", "--api-url", "http://localhost:8080", "--sso"]),
                api_client=_make_device_code_api_client(metadata, []),
            )

        mock_get_authorization_code.assert_not_called()
        # rich wraps long lines.
        assert " ".join(capsys.readouterr().err.split()) == (
            f"Login failed: http://localhost:8080 does not offer browser login (--sso).{hint}"
        )

    @pytest.mark.parametrize(
        ("command", "subcommand"),
        [pytest.param(auth_command.login, "login", id="login"), (auth_command.get_token, "token")],
    )
    def test_device_code_with_no_browser(self, command, subcommand, capsys):
        token_requests: list[dict] = []

        with pytest.raises(SystemExit):
            command(
                self.parser.parse_args(
                    [
                        "auth",
                        subcommand,
                        "--api-url",
                        "http://localhost:8080",
                        "--device-code",
                        "--no-browser",
                    ]
                ),
                api_client=_make_device_code_api_client(DEVICE_CODE_METADATA, token_requests),
            )

        assert token_requests == []
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "--no-browser is not compatible with --device-code" in captured.err


class TestCliAuthToken:
    parser = cli_parser.get_parser()
    token_args = ["auth", "token", "--api-url", "http://localhost:8080"]

    @staticmethod
    def _stdin(is_tty: bool):
        stdin = mock.Mock(spec_set=["isatty"])
        stdin.isatty.return_value = is_tty
        return stdin

    def _api_client(self, api_client_maker, status_code: int = 201, response_json: dict | None = None):
        return api_client_maker(
            path="/auth/token/cli",
            response_json=response_json or LoginResponse(access_token="TEST_TOKEN").model_dump(),
            expected_http_status_code=status_code,
            kind=ClientKind.AUTH,
        )

    @patch("airflowctl.ctl.commands.auth_command.getpass.getpass", return_value="prompted_pass")
    @patch("builtins.input", return_value="prompted_user")
    def test_token_prompts_on_stderr_interactively(self, mock_input, mock_getpass, api_client_maker, capsys):
        with patch("sys.stdin", self._stdin(is_tty=True)):
            auth_command.get_token(
                self.parser.parse_args(self.token_args),
                api_client=self._api_client(api_client_maker),
            )

        mock_input.assert_called_once_with()
        mock_getpass.assert_called_once_with("Password: ")
        captured = capsys.readouterr()
        assert captured.out == "TEST_TOKEN\n"
        assert captured.err == "Username: "

    @pytest.mark.parametrize(
        "credential_args",
        [
            pytest.param([], id="no-credentials"),
            pytest.param(["--password", "pass"], id="password-only"),
        ],
    )
    @pytest.mark.parametrize("closed_stdin", [False, True], ids=["non-tty-stdin", "closed-stdin"])
    @patch("airflowctl.ctl.commands.auth_command.getpass.getpass")
    @patch("builtins.input")
    def test_token_missing_username_non_interactive_exits(
        self, mock_input, mock_getpass, closed_stdin, credential_args, api_client_maker, capsys
    ):
        stdin = None if closed_stdin else self._stdin(is_tty=False)
        with patch("sys.stdin", stdin), pytest.raises(SystemExit) as exc_info:
            auth_command.get_token(
                self.parser.parse_args([*self.token_args, *credential_args]),
                api_client=self._api_client(api_client_maker),
            )

        assert exc_info.value.code == 1
        mock_input.assert_not_called()
        mock_getpass.assert_not_called()
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "No username provided." in captured.err
        assert "--username" in captured.err

    @patch("airflowctl.ctl.commands.auth_command.getpass.getpass", return_value="piped_pass")
    def test_token_reads_piped_password_non_interactive(self, mock_getpass, api_client_maker, capsys):
        with patch("sys.stdin", self._stdin(is_tty=False)):
            auth_command.get_token(
                self.parser.parse_args([*self.token_args, "--username", "user"]),
                api_client=self._api_client(api_client_maker),
            )

        mock_getpass.assert_called_once_with("Password: ")
        assert capsys.readouterr().out == "TEST_TOKEN\n"

    @patch("airflowctl.ctl.commands.auth_command.getpass.getpass", side_effect=EOFError)
    def test_token_missing_password_non_interactive_exits(self, mock_getpass, api_client_maker, capsys):
        with patch("sys.stdin", self._stdin(is_tty=False)), pytest.raises(SystemExit) as exc_info:
            auth_command.get_token(
                self.parser.parse_args([*self.token_args, "--username", "user"]),
                api_client=self._api_client(api_client_maker),
            )

        assert exc_info.value.code == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "No password provided." in captured.err
        assert "--password" in captured.err

    def test_token_failure_reported_on_stderr(self, api_client_maker, capsys):
        with (
            patch("sys.stdin", self._stdin(is_tty=False)),
            pytest.raises(SystemExit) as exc_info,
        ):
            auth_command.get_token(
                self.parser.parse_args([*self.token_args, "--username", "user", "--password", "wrong"]),
                api_client=self._api_client(
                    api_client_maker, status_code=401, response_json={"detail": "Invalid credentials"}
                ),
            )

        assert exc_info.value.code == 1
        captured = capsys.readouterr()
        assert "Token generation failed" in captured.err
        assert "Token generation failed" not in captured.out


class TestListEnvs:
    parser = cli_parser.get_parser()

    def test_list_envs_empty_airflow_home(self, monkeypatch):
        """Test list-envs with no AIRFLOW_HOME directory."""
        with (
            tempfile.TemporaryDirectory() as temp_dir,
            patch("keyring.get_password"),
        ):
            non_existent_dir = os.path.join(temp_dir, "non_existent")
            monkeypatch.setenv("AIRFLOW_HOME", non_existent_dir)

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

    def test_list_envs_no_environments(self, monkeypatch):
        """Test list-envs with empty AIRFLOW_HOME."""
        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password"),
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

    def test_list_envs_single_authenticated(self, monkeypatch):
        """Test list-envs with a single authenticated environment."""
        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password") as mock_get_password,
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            # Create a config file
            config_path = os.path.join(temp_airflow_home, "production.json")
            with open(config_path, "w") as f:
                json.dump({"api_url": "http://localhost:8080"}, f)

            # Mock keyring to return a token
            mock_get_password.return_value = "test_token"

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

            mock_get_password.assert_called_once_with("airflowctl", "api_token_production")

    def test_list_envs_multiple_mixed_status(self, monkeypatch):
        """Test list-envs with multiple environments with different statuses."""
        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password") as mock_get_password,
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            # Create authenticated environment
            with open(os.path.join(temp_airflow_home, "production.json"), "w") as f:
                json.dump({"api_url": "http://localhost:8080"}, f)

            # Create not authenticated environment
            with open(os.path.join(temp_airflow_home, "staging.json"), "w") as f:
                json.dump({"api_url": "http://localhost:8081"}, f)

            # Mock keyring to return token only for production
            def mock_get_password_func(service, key):
                if key == "api_token_production":
                    return "prod_token"
                return None

            mock_get_password.side_effect = mock_get_password_func

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

    @pytest.mark.parametrize("output_format", ["json", "yaml", "plain"])
    def test_list_envs_output_format(self, monkeypatch, output_format):
        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password") as mock_get_password,
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            # Create a config file
            with open(os.path.join(temp_airflow_home, "production.json"), "w") as f:
                json.dump({"api_url": "http://localhost:8080"}, f)

            mock_get_password.return_value = "test_token"

            args = self.parser.parse_args(["auth", "list-envs", "--output", output_format])
            auth_command.list_envs(args)

    def test_list_envs_keyring_unavailable(self, monkeypatch):
        """Test list-envs when keyring is unavailable."""
        from keyring.errors import NoKeyringError

        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password") as mock_get_password,
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            # Create a config file
            with open(os.path.join(temp_airflow_home, "production.json"), "w") as f:
                json.dump({"api_url": "http://localhost:8080"}, f)

            mock_get_password.side_effect = NoKeyringError("no backend")

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

    def test_list_envs_keyring_error(self, monkeypatch):
        """Test list-envs when keyring has an error."""
        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password") as mock_get_password,
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            # Create a config file
            with open(os.path.join(temp_airflow_home, "production.json"), "w") as f:
                json.dump({"api_url": "http://localhost:8080"}, f)

            mock_get_password.side_effect = ValueError("incorrect password")

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

    def test_list_envs_corrupted_config(self, monkeypatch):
        """Test list-envs with corrupted config file."""
        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password"),
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            # Create a corrupted config file
            config_path = os.path.join(temp_airflow_home, "production.json")
            with open(config_path, "w") as f:
                f.write("invalid json content {{{")

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

    @pytest.mark.parametrize(
        ("contents", "expected"),
        [
            pytest.param(b"\xff\xfe", "codec can't decode", id="not-utf8"),
            pytest.param(b"[]", "not a JSON object", id="not-an-object"),
            pytest.param(b'{"api_url": null}', "does not contain an api_url", id="null-api-url"),
        ],
    )
    @patch("airflowctl.ctl.commands.auth_command.AirflowConsole", autospec=True)
    @patch("keyring.get_password")
    def test_list_envs_unusable_config(
        self, mock_get_password, mock_console, monkeypatch, tmp_path, contents, expected
    ):
        monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
        (tmp_path / "production.json").write_bytes(contents)

        auth_command.list_envs(self.parser.parse_args(["auth", "list-envs"]))

        [env] = mock_console.return_value.print_as.call_args.kwargs["data"]
        assert env["api_url"] == "error reading config"
        assert expected in env["status"]

    @patch("airflowctl.ctl.commands.auth_command.AirflowConsole", autospec=True)
    @patch("keyring.get_password", autospec=True, return_value="OLD_TOKEN")
    def test_list_envs_skips_keyring_when_token_is_not_in_keyring(
        self, mock_get_password, mock_console, monkeypatch, tmp_path
    ):
        monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
        (tmp_path / "production.json").write_text(
            json.dumps({"api_url": "http://new:8080", "token_in_keyring": False})
        )

        auth_command.list_envs(self.parser.parse_args(["auth", "list-envs"]))

        assert mock_console.return_value.print_as.call_args.kwargs["data"] == [
            {"environment": "production", "api_url": "http://new:8080", "status": "not authenticated"}
        ]
        mock_get_password.assert_not_called()

    def test_list_envs_debug_mode(self, monkeypatch):
        """Test list-envs in debug mode."""
        with tempfile.TemporaryDirectory() as temp_airflow_home:
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)
            monkeypatch.setenv("AIRFLOW_CLI_DEBUG_MODE", "true")

            # Create a config file
            with open(os.path.join(temp_airflow_home, "production.json"), "w") as f:
                json.dump({"api_url": "http://localhost:8080"}, f)

            # Create debug credentials file
            debug_creds_path = os.path.join(temp_airflow_home, "debug_creds_production.json")
            with open(debug_creds_path, "w") as f:
                json.dump({"api_token_production": "debug_token"}, f)

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

    def test_list_envs_filters_special_files(self, monkeypatch):
        """Test list-envs filters out special files."""
        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password") as mock_get_password,
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            # Create regular config
            with open(os.path.join(temp_airflow_home, "production.json"), "w") as f:
                json.dump({"api_url": "http://localhost:8080"}, f)

            # Create files that should be filtered out
            with open(os.path.join(temp_airflow_home, "debug_creds_production.json"), "w") as f:
                json.dump({"api_token_production": "token"}, f)

            with open(os.path.join(temp_airflow_home, "some_generated.json"), "w") as f:
                json.dump({"data": "generated"}, f)

            mock_get_password.return_value = "test_token"

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

            # Only production environment should be checked, not the special files
            mock_get_password.assert_called_once_with("airflowctl", "api_token_production")

    def test_list_envs_environment_name_with_json_substring(self, monkeypatch):
        """Test list-envs keeps '.json' substrings in environment name for key lookup."""
        with (
            tempfile.TemporaryDirectory() as temp_airflow_home,
            patch("keyring.get_password") as mock_get_password,
        ):
            monkeypatch.setenv("AIRFLOW_HOME", temp_airflow_home)

            with open(os.path.join(temp_airflow_home, "prod.json.region.json"), "w") as f:
                json.dump({"api_url": "http://localhost:8080"}, f)

            mock_get_password.return_value = "test_token"

            args = self.parser.parse_args(["auth", "list-envs"])
            auth_command.list_envs(args)

            mock_get_password.assert_called_once_with("airflowctl", "api_token_prod.json.region")


def test_login_prints_failure_containing_markup(capsys):
    api_client = mock.MagicMock(spec=Client)
    api_client.login.login_with_username_and_password.side_effect = RuntimeError("bad [/x]")

    with pytest.raises(SystemExit) as exc_info:
        auth_command.login(
            cli_parser.get_parser().parse_args(
                [
                    "auth",
                    "login",
                    "--api-url",
                    "http://localhost:8080",
                    "--username",
                    "user",
                    "--password",
                    "wrong",
                ]
            ),
            api_client=api_client,
        )

    assert exc_info.value.code == 1
    assert "bad [/x]" in capsys.readouterr().out


def test_token_prints_failure_containing_markup(capsys):
    api_client = mock.MagicMock(spec=Client)
    api_client.login.login_with_username_and_password.side_effect = RuntimeError("bad [/x]")

    with pytest.raises(SystemExit) as exc_info:
        auth_command.get_token(
            cli_parser.get_parser().parse_args(
                [
                    "auth",
                    "token",
                    "--api-url",
                    "http://localhost:8080",
                    "--username",
                    "user",
                    "--password",
                    "wrong",
                ]
            ),
            api_client=api_client,
        )

    assert exc_info.value.code == 1
    assert "bad [/x]" in capsys.readouterr().err
