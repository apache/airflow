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
import enum
import getpass
import json
import logging
import os
import sys
from collections.abc import Callable
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, ParamSpec, TypeVar, cast

import httpx
import keyring
import structlog
from httpx import URL
from keyring.errors import KeyringError, NoKeyringError
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_random_exponential,
)
from uuid6 import uuid7

from airflowctl import __version__ as version
from airflowctl.api.operations import (
    AssetsOperations,
    BackfillOperations,
    ConfigOperations,
    ConnectionsOperations,
    DagRunOperations,
    DagsOperations,
    JobsOperations,
    LoginOperations,
    PluginsOperations,
    PoolsOperations,
    ProvidersOperations,
    ServerResponseError,
    TaskInstancesOperations,
    TasksOperations,
    VariablesOperations,
    VersionOperations,
    XComOperations,
)
from airflowctl.exceptions import (
    AirflowCtlCredentialInvalidException,
    AirflowCtlCredentialNotFoundException,
    AirflowCtlException,
    AirflowCtlKeyringException,
)

if TYPE_CHECKING:
    # # methodtools doesn't have typestubs, so give a stub
    def lru_cache(maxsize: int | None = 128):
        def wrapper(f):
            return f

        return wrapper
else:
    from methodtools import lru_cache

log = structlog.get_logger(logger_name=__name__)

__all__ = [
    "Client",
    "Credentials",
    "provide_api_client",
    "NEW_API_CLIENT",
    "ClientKind",
    "ServerResponseError",
]

PS = ParamSpec("PS")
RT = TypeVar("RT")


class ClientKind(enum.Enum):
    """Client kind enum."""

    CLI = "cli"
    AUTH = "auth"
    NO_AUTH = "no_auth"


def add_correlation_id(request: httpx.Request):
    request.headers["correlation-id"] = str(uuid7())


def get_json_error(response: httpx.Response):
    """Raise a ServerResponseError if we can extract error info from the error."""
    err = ServerResponseError.from_response(response)
    if err:
        # This part is used in integration tests to verify the error message
        # If you are updating here don't forget to update the airflow-ctl-tests
        if not response.request.extensions.get("airflowctl_suppress_error_log"):
            detail = err.response.json()
            # ``extra`` needs a mapping, but a JSON error body can be any JSON value.
            log.warning("Server error ", extra=detail if isinstance(detail, dict) else {"detail": detail})
        raise err


def raise_on_4xx_5xx(response: httpx.Response):
    return get_json_error(response) or response.raise_for_status()


_KEYRING_PASSWORD_MAX_ATTEMPTS = 3


def _bounded_get_new_password() -> str:
    """
    Prompt for a new keyring password with a bounded retry limit.

    The upstream ``keyrings.alt`` EncryptedKeyring uses an unbounded
    ``while True`` loop in ``_get_new_password``.  This replacement is
    monkey-patched onto the backend instance in ``Credentials.save()``
    *before* ``keyring.set_password`` triggers initialization, so the
    rest of ``_init_file`` runs unchanged.
    """
    for _ in range(_KEYRING_PASSWORD_MAX_ATTEMPTS):
        password = getpass.getpass("Please set a password for your new keyring: ")
        confirm = getpass.getpass("Please confirm the password: ")
        if password != confirm:
            sys.stderr.write("Error: Your passwords didn't match.\n")
            continue
        if not password.strip():
            sys.stderr.write("Error: Blank passwords aren't allowed.\n")
            continue
        return password
    raise AirflowCtlKeyringException(
        f"Failed to set keyring password after {_KEYRING_PASSWORD_MAX_ATTEMPTS} attempts. Please try again."
    )


def _safe_path_under_airflow_home(airflow_home: str, filename: str) -> str:
    base = Path(airflow_home).resolve()
    target = (base / filename).resolve()
    if not target.is_relative_to(base):
        raise AirflowCtlException(
            f"Security Error: Path traversal detected in '{filename}'. "
            f"The resolved path must stay within AIRFLOW_HOME."
        )
    return str(target)


def _read_cli_config(path: str) -> dict:
    """Read a credentials file, so an unusable one reaches the user as a message and not a traceback."""
    try:
        with open(path, encoding="utf-8") as f:
            config = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        # Callers already treat an absent file and malformed JSON as missing credentials.
        raise
    except OSError as e:
        # `auth login` writes to the same path, so logging in again cannot fix this.
        raise AirflowCtlCredentialInvalidException(
            f"Credentials file {path} could not be read: {e}. Check its permissions."
        ) from e
    except ValueError as e:
        # Non-UTF-8 bytes; malformed JSON was re-raised above.
        raise AirflowCtlCredentialInvalidException(
            f"Credentials file {path} could not be read: {e}. Log in again to recreate it."
        ) from e
    if not isinstance(config, dict):
        raise AirflowCtlCredentialInvalidException(
            f"Credentials file {path} is not a JSON object. Log in again to recreate it."
        )
    return config


def _read_api_url(path: str) -> str:
    """Read the API URL from a credentials file; the debug-credentials file has none, so it is not in _read_cli_config."""
    api_url = _read_cli_config(path).get("api_url")
    if not isinstance(api_url, str):
        raise AirflowCtlCredentialInvalidException(
            f"Credentials file {path} does not contain an api_url. Log in again to recreate it."
        )
    return api_url


def _is_token_in_keyring(path: str) -> bool:
    return _read_cli_config(path).get("token_in_keyring") is not False


# Credentials for the API
class Credentials:
    """Credentials for the API."""

    api_url: str | None
    api_token: str | None
    api_environment: str

    def __init__(
        self,
        api_url: str | None = None,
        api_token: str | None = None,
        client_kind: ClientKind | None = None,
        api_environment: str = "production",
    ):
        self.api_url = api_url
        self.api_token = api_token
        self.client_kind = client_kind
        raw_env = os.getenv("AIRFLOW_CLI_ENVIRONMENT") or api_environment
        if "/" in raw_env or "\\" in raw_env or ".." in raw_env:
            raise AirflowCtlException(
                f"Invalid environment name: '{raw_env}'. "
                f"Environment names cannot contain path separators ('/', '\\') or '..'."
            )

        self.api_environment = raw_env

    @property
    def input_cli_config_file(self) -> str:
        """Generate path for the CLI config file."""
        return f"{self.api_environment}.json"

    @staticmethod
    def token_key_for_environment(api_environment: str) -> str:
        """Build the keyring/debug token key for a given environment name."""
        return f"api_token_{api_environment}"

    def save(self, skip_keyring: bool = False) -> bool:
        """
        Save the credentials to keyring and URL to disk as a file.

        Skip saving the token to keyring if skip_keyring is True.
        Return whether the token was stored, which debug mode does even with skip_keyring.

        The debug credentials file of an earlier login is removed first, and the
        config file records that the token is not in keyring until
        keyring.set_password succeeds. So a later command never reads a token
        that this login did not store.
        """
        default_config_dir = os.environ.get("AIRFLOW_HOME", os.path.expanduser("~/airflow"))
        os.makedirs(default_config_dir, exist_ok=True)
        config_path = _safe_path_under_airflow_home(default_config_dir, self.input_cli_config_file)
        debug_mode = os.getenv("AIRFLOW_CLI_DEBUG_MODE") == "true"
        debug_path = _safe_path_under_airflow_home(
            default_config_dir, f"debug_creds_{self.input_cli_config_file}"
        )
        with contextlib.suppress(FileNotFoundError):
            os.remove(debug_path)
        with open(config_path, "w") as f:
            json.dump({"api_url": self.api_url, "token_in_keyring": False}, f)

        try:
            if debug_mode:
                with open(debug_path, "w") as f:
                    json.dump({self.token_key_for_environment(self.api_environment): self.api_token}, f)
            else:
                if skip_keyring:
                    return False
                # Replace the upstream EncryptedKeyring's unbounded password
                # prompt with a bounded one before set_password can trigger it.
                # The active backend may be a ChainerBackend that delegates to
                # child backends, so walk into .backends if present.
                backend = keyring.get_keyring()
                candidates = [backend] + list(getattr(backend, "backends", []))
                for candidate in candidates:
                    if hasattr(candidate, "_get_new_password"):
                        candidate._get_new_password = _bounded_get_new_password
                if self.api_token is None:
                    raise AirflowCtlCredentialNotFoundException("No API token found. Please login first.")
                keyring.set_password(
                    "airflowctl",
                    self.token_key_for_environment(self.api_environment),
                    self.api_token,
                )
                with open(config_path, "w") as f:
                    json.dump({"api_url": self.api_url}, f)
        except (NoKeyringError, NotImplementedError) as e:
            log.error(e)
            raise AirflowCtlKeyringException(
                "Keyring backend is not available. Cannot save credentials.\n"
                "The api url config was saved and you can still use airflowctl "
                "by setting the AIRFLOW_CLI_TOKEN environment variable or passing "
                "the --api-token flag to any command.\n"
                "Use `airflowctl auth login --skip-keyring ...` to dismiss this error."
            ) from e
        except (KeyringError, ValueError) as e:
            # A wrong EncryptedKeyring password raises ValueError.
            raise AirflowCtlKeyringException(
                f"Cannot save credentials to the keyring: {str(e) or type(e).__name__}"
            ) from e
        return True

    def load(self) -> Credentials:
        """Load the credentials from keyring and URL from disk file."""
        default_config_dir = os.environ.get("AIRFLOW_HOME", os.path.expanduser("~/airflow"))
        config_path = _safe_path_under_airflow_home(default_config_dir, self.input_cli_config_file)
        try:
            self.api_url = _read_api_url(config_path)
            # Neither kind sends a token, so a locked or missing keyring must not block them.
            if self.client_kind in (ClientKind.AUTH, ClientKind.NO_AUTH):
                return self
            if self.api_token is not None:
                return self
            if os.getenv("AIRFLOW_CLI_DEBUG_MODE") == "true":
                debug_creds_path = _safe_path_under_airflow_home(
                    default_config_dir, f"debug_creds_{self.input_cli_config_file}"
                )
                try:
                    debug_credentials = _read_cli_config(debug_creds_path)
                    self.api_token = debug_credentials.get(
                        self.token_key_for_environment(self.api_environment)
                    )
                except FileNotFoundError as e:
                    if self.client_kind == ClientKind.CLI:
                        raise AirflowCtlCredentialNotFoundException(
                            f"Debug credentials file not found: {debug_creds_path}. "
                            "Set AIRFLOW_CLI_DEBUG_MODE=false or log in with debug mode enabled first."
                        ) from e
                    self.api_token = None
            elif _is_token_in_keyring(config_path):
                try:
                    self.api_token = keyring.get_password(
                        "airflowctl", self.token_key_for_environment(self.api_environment)
                    )
                except ValueError as e:
                    # Incorrect keyring password
                    log.warning("Could not access keyring for environment %s: %s", self.api_environment, e)
                    if self.client_kind == ClientKind.CLI:
                        raise AirflowCtlKeyringException(
                            f"Incorrect keyring password for environment {self.api_environment}"
                        ) from e
                    self.api_token = None
                except NoKeyringError as e:
                    # No keyring backend available
                    log.error("No keyring backend available: %s", e)
                    if self.client_kind == ClientKind.CLI:
                        raise AirflowCtlKeyringException("Keyring backend is not available") from e
                    self.api_token = None
        except (FileNotFoundError, json.JSONDecodeError):
            # This is expected during the auth login command.
            # Also allow token-only usage without local config (for commands like `version --remote`).
            # JSONDecodeError handles the case where the credentials file exists but is empty or corrupted.
            if self.client_kind not in (ClientKind.AUTH, ClientKind.NO_AUTH) and self.api_token is None:
                raise AirflowCtlCredentialNotFoundException("No credentials file found. Please login first.")
        except AirflowCtlCredentialInvalidException:
            # `auth login` has to be able to replace an unusable file, and it is the recovery the
            # message recommends. Every other kind would silently fall back to the default API URL.
            if self.client_kind != ClientKind.AUTH:
                raise

        return self


class BearerAuth(httpx.Auth):
    def __init__(self, token: str | None):
        self.token: str | None = token

    def auth_flow(self, request: httpx.Request):
        if self.token:
            request.headers["Authorization"] = "Bearer " + self.token
        yield request


_REPLAY_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


def _find_request(error: httpx.HTTPError) -> httpx.Request | None:
    """
    Return the request behind ``error``.

    httpx leaves ``.request`` unset for some errors and reading it then raises, so return None for those.
    """
    try:
        return error.request
    except RuntimeError:
        return None


def _request_method(error: httpx.HTTPError) -> str | None:
    """Return the method of the request behind ``error``."""
    request = _find_request(error)
    return request.method if request else None


def _should_retry_api_request(exception: BaseException) -> bool:
    """
    Determine if an API request can be sent again after it failed.

    A request that never reached the server can always be sent again. Otherwise the server may
    already have applied it, so only read-only methods are sent again.
    """
    if not isinstance(exception, (httpx.HTTPStatusError, httpx.RequestError)):
        return False
    request = _find_request(exception)
    if request and request.extensions.get("airflowctl_no_retry"):
        return False
    if isinstance(exception, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)):
        return True
    if isinstance(exception, httpx.HTTPStatusError) and exception.response.status_code < 500:
        return False
    return _request_method(exception) in _REPLAY_SAFE_METHODS


def _get_int_env(name: str, default: int, minimum: int = 0) -> int:
    """Read an integer tuning knob, keeping a bad value from taking the whole CLI down at import."""
    value = os.getenv(name)
    # Docker and Kubernetes spell "not configured" as an empty value, not an absent one.
    if not value:
        return default

    parsed: int | None
    try:
        parsed = int(value)
    except ValueError:
        parsed = None
    if parsed is not None and parsed >= minimum:
        return parsed

    # stderr, not the logger: logging is unconfigured at import and structlog would use stdout.
    sys.stderr.write(
        f"Warning: ignoring {name}={value!r}, expected an integer >= {minimum}; using {default}.\n"
    )
    return default


# API Client Retry Configuration
API_RETRIES = _get_int_env("AIRFLOW_CLI_API_RETRIES", 3, minimum=1)
API_RETRY_WAIT_MIN = _get_int_env("AIRFLOW_CLI_API_RETRY_WAIT_MIN", 1)
API_RETRY_WAIT_MAX = _get_int_env("AIRFLOW_CLI_API_RETRY_WAIT_MAX", 10)
API_TIMEOUT = _get_int_env("AIRFLOW_CLI_API_TIMEOUT", 30, minimum=1)


class Client(httpx.Client):
    """Client for the Airflow REST API."""

    def __init__(
        self,
        *,
        base_url: str,
        token: str | None = None,
        kind: Literal[ClientKind.CLI, ClientKind.AUTH, ClientKind.NO_AUTH] = ClientKind.CLI,
        **kwargs: Any,
    ) -> None:
        auth: httpx.Auth | None = None
        if kind == ClientKind.CLI:
            auth = BearerAuth(token)
        kwargs["base_url"] = self._get_base_url(base_url=base_url, kind=kind)
        # Connect stays short so an unreachable host fails fast; the rest is generous because
        # write requests are not retried after a timeout.
        kwargs.setdefault("timeout", httpx.Timeout(API_TIMEOUT, connect=5.0))
        pyver = f"{'.'.join(map(str, sys.version_info[:3]))}"
        super().__init__(
            auth=auth,
            headers={"user-agent": f"apache-airflow-ctl/{version} (Python/{pyver})"},
            event_hooks={"response": [raise_on_4xx_5xx], "request": [add_correlation_id]},
            **kwargs,
        )

    def refresh_base_url(
        self,
        base_url: str,
        kind: Literal[ClientKind.AUTH, ClientKind.CLI, ClientKind.NO_AUTH] = ClientKind.CLI,
    ):
        """Refresh the base URL of the client."""
        self.base_url = URL(self._get_base_url(base_url=base_url, kind=kind))

    @classmethod
    def _get_base_url(
        cls,
        base_url: str,
        kind: Literal[ClientKind.AUTH, ClientKind.CLI, ClientKind.NO_AUTH] = ClientKind.CLI,
    ) -> str:
        """Get the base URL of the client."""
        base_url = base_url.rstrip("/")
        if kind == ClientKind.AUTH:
            return f"{base_url}/auth"
        return f"{base_url}/api/v2"

    @retry(
        retry=retry_if_exception(_should_retry_api_request),
        stop=stop_after_attempt(API_RETRIES),
        wait=wait_random_exponential(min=API_RETRY_WAIT_MIN, max=API_RETRY_WAIT_MAX),
        before_sleep=before_sleep_log(log, logging.WARNING),
        reraise=True,
    )
    def request(self, *args, **kwargs):
        """Implement a convenience for httpx.Client.request with a retry layer."""
        # Set content type as convenience if not already set
        if kwargs.get("content", None) is not None and "content-type" not in (
            kwargs.get("headers", {}) or {}
        ):
            kwargs["headers"] = {"content-type": "application/json"}

        return super().request(*args, **kwargs)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def login(self):
        """Operations related to authentication."""
        return LoginOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def assets(self):
        """Operations related to assets."""
        return AssetsOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def backfills(self):
        """Operations related to backfills."""
        return BackfillOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def configs(self):
        """Operations related to configs."""
        return ConfigOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def connections(self):
        """Operations related to connections."""
        return ConnectionsOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def dags(self):
        """Operations related to Dags."""
        return DagsOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def dag_runs(self):
        """Operations related to Dag runs."""
        return DagRunOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def jobs(self):
        """Operations related to jobs."""
        return JobsOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def pools(self):
        """Operations related to pools."""
        return PoolsOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def providers(self):
        """Operations related to providers."""
        return ProvidersOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def task_instances(self):
        """Operations related to task instances."""
        return TaskInstancesOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def tasks(self):
        """Operations related to tasks."""
        return TasksOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def variables(self):
        """Operations related to variables."""
        return VariablesOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def version(self):
        """Get the version of the server."""
        return VersionOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def xcom(self):
        """Operations related to XComs."""
        return XComOperations(self)

    @lru_cache()  # type: ignore[prop-decorator]
    @property
    def plugins(self):
        """Operations related to plugins."""
        return PluginsOperations(self)


def get_default_api_url() -> str:
    return os.getenv("AIRFLOW_CLI_API_URL") or "http://localhost:8080"


# API Client Decorator for CLI Actions
@contextlib.contextmanager
def get_client(
    kind: Literal[ClientKind.CLI, ClientKind.AUTH, ClientKind.NO_AUTH] = ClientKind.CLI,
    api_token: str | None = None,
    api_environment: str = "production",
):
    """
    Get CLI API client.

    Don't call this method, please use @provide_api_client decorator instead.
    """
    api_client = None
    api_token = api_token or os.getenv("AIRFLOW_CLI_TOKEN", None)
    try:
        # The stored API URL wins; otherwise AIRFLOW_CLI_API_URL or the localhost default is used.
        # Save the URL with the credentials if you are using other than ClientKind.CLI
        if kind == ClientKind.NO_AUTH:
            credentials = Credentials(client_kind=kind, api_environment=api_environment).load()
            resolved_token = None
        else:
            credentials = Credentials(
                client_kind=kind, api_token=api_token, api_environment=api_environment
            ).load()
            resolved_token = api_token or credentials.api_token
        api_client = Client(
            base_url=credentials.api_url or get_default_api_url(),
            limits=httpx.Limits(max_keepalive_connections=1, max_connections=1),
            token=resolved_token,
            kind=kind,
        )
        yield api_client
    finally:
        if api_client:
            api_client.close()


def provide_api_client(
    kind: Literal[ClientKind.CLI, ClientKind.AUTH, ClientKind.NO_AUTH] = ClientKind.CLI,
) -> Callable[[Callable[PS, RT]], Callable[PS, RT]]:
    """
    Provide a CLI API Client to the decorated function.

    CLI API Client shouldn't be passed to the function when this wrapper is used
    if the purpose is not mocking or testing.
    If you want to reuse a CLI API Client or run the function as part of
    API call, you pass it to the function, if not this wrapper
    will create one and close it for you.
    """

    def decorator(func: Callable[PS, RT]) -> Callable[PS, RT]:
        @wraps(func)
        def wrapper(*args, **kwargs) -> RT:
            if "api_client" not in kwargs:
                api_token = getattr(args[0], "api_token", None) if args else None
                # ``env`` comes from ARG_AUTH_ENVIRONMENT on every command that
                # accepts ``--env``/``-e``; Credentials itself still honours
                # AIRFLOW_CLI_ENVIRONMENT over this value.
                api_environment = (getattr(args[0], "env", None) if args else None) or "production"
                with get_client(
                    kind=kind, api_token=api_token, api_environment=api_environment
                ) as api_client:
                    return func(*args, api_client=api_client, **kwargs)
            # The CLI API Client should be only passed for Mocking and Testing
            return func(*args, **kwargs)

        return wrapper

    return decorator


NEW_API_CLIENT: Client = cast("Client", None)
