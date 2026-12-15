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

import getpass
import glob
import json
import os
import sys
from typing import TYPE_CHECKING

import keyring
import rich
from keyring.errors import NoKeyringError
from rich.console import Console
from rich.markup import escape

from airflowctl.api.client import (
    NEW_API_CLIENT,
    Client,
    ClientKind,
    Credentials,
    _is_token_in_keyring,
    _read_api_url,
    get_default_api_url,
    provide_api_client,
)
from airflowctl.api.datamodels.auth_generated import LoginBody
from airflowctl.api.datamodels.device_authorization import DEVICE_CODE_GRANT_TYPE
from airflowctl.ctl.console_formatting import AirflowConsole
from airflowctl.ctl.utils.browser_login import get_authorization_code
from airflowctl.ctl.utils.device_login import wait_for_device_token
from airflowctl.ctl.utils.login import resolve_endpoint
from airflowctl.exceptions import (
    AirflowCtlBrowserLoginException,
    AirflowCtlCredentialInvalidException,
    AirflowCtlDeviceCodeLoginException,
    AirflowCtlKeyringException,
)

if TYPE_CHECKING:
    from airflowctl.api.datamodels.generated import CliLoginMetadataResponse

DEFAULT_LOGIN_TIMEOUT = 300


def _exit_on_idp_only_args(args) -> None:
    if args.no_browser and args.device_code:
        rich.print("[red]--no-browser is not compatible with --device-code.", file=sys.stderr)
        sys.exit(1)
    if args.no_browser and not args.sso:
        rich.print("[red]--no-browser can only be used with --sso.", file=sys.stderr)
        sys.exit(1)
    if args.timeout is not None and not (args.sso or args.device_code):
        rich.print("[red]--timeout can only be used with --sso or --device-code.", file=sys.stderr)
        sys.exit(1)


def _get_idp_flag(args) -> str:
    return "--device-code" if args.device_code else "--sso"


def _get_idp_token(args, api_client: Client, api_url: str) -> str:
    """Log in with the identity provider of the API server and return the CLI token."""
    metadata = api_client.login.get_cli_login_metadata(api_url)
    timeout = DEFAULT_LOGIN_TIMEOUT if args.timeout is None else args.timeout
    if args.device_code:
        return _get_token_with_device_code(metadata, api_client, api_url, timeout)
    return _get_token_with_browser(args, metadata, api_client, api_url, timeout)


def _find_device_code_endpoints(metadata: CliLoginMetadataResponse) -> tuple[str, str] | None:
    """Return the device authorization and token endpoints, or ``None`` if device code login is not offered."""
    if (
        DEVICE_CODE_GRANT_TYPE not in metadata.grant_types_supported
        or not metadata.device_authorization_endpoint
        or not metadata.token_endpoint
    ):
        return None
    return metadata.device_authorization_endpoint, metadata.token_endpoint


def _find_browser_login_endpoints(metadata: CliLoginMetadataResponse) -> tuple[str, str] | None:
    """Return the authorization and token endpoints, or ``None`` if browser login is not offered."""
    if (
        "authorization_code" not in metadata.grant_types_supported
        or "S256" not in metadata.code_challenge_methods_supported
        or not metadata.authorization_endpoint
        or not metadata.token_endpoint
    ):
        return None
    return metadata.authorization_endpoint, metadata.token_endpoint


def _get_token_with_device_code(
    metadata: CliLoginMetadataResponse, api_client: Client, api_url: str, timeout: float
) -> str:
    endpoints = _find_device_code_endpoints(metadata)
    if endpoints is None:
        hint = (
            " Use --sso to log in with a browser instead." if _find_browser_login_endpoints(metadata) else ""
        )
        raise AirflowCtlDeviceCodeLoginException(
            f"{api_url} does not offer device code login (--device-code).{hint}"
        )

    device_authorization_endpoint, token_endpoint = endpoints
    device_authorization_url = resolve_endpoint(api_url, device_authorization_endpoint)
    token_url = resolve_endpoint(api_url, token_endpoint)
    authorization = api_client.login.start_device_authorization(device_authorization_url)
    return wait_for_device_token(
        authorization=authorization,
        request_token=lambda request_timeout: (
            api_client.login.login_with_device_code(
                token_url, authorization.device_code, timeout=request_timeout
            ).access_token
        ),
        timeout=timeout,
    )


def _get_token_with_browser(
    args, metadata: CliLoginMetadataResponse, api_client: Client, api_url: str, timeout: float
) -> str:
    endpoints = _find_browser_login_endpoints(metadata)
    if endpoints is None:
        hint = (
            " Use --device-code to log in with a code instead."
            if _find_device_code_endpoints(metadata)
            else ""
        )
        raise AirflowCtlBrowserLoginException(f"{api_url} does not offer browser login (--sso).{hint}")

    authorization_endpoint, token_endpoint = endpoints
    authorization_url = resolve_endpoint(api_url, authorization_endpoint)
    token_url = resolve_endpoint(api_url, token_endpoint)
    authorization_code = get_authorization_code(
        authorization_url=authorization_url,
        open_browser=not args.no_browser,
        timeout=timeout,
    )
    return api_client.login.login_with_authorization_code(
        token_url,
        code=authorization_code.code,
        code_verifier=authorization_code.code_verifier,
        redirect_uri=authorization_code.redirect_uri,
    ).access_token


@provide_api_client(kind=ClientKind.AUTH)
def login(args, api_client=NEW_API_CLIENT) -> None:
    """Login to a provider."""
    success_message = "[green]Login successful! Welcome to airflowctl![/green]"

    api_url = args.api_url or get_default_api_url()
    username = args.username
    password = args.password
    token = args.api_token or os.environ.get("AIRFLOW_CLI_TOKEN")

    _exit_on_idp_only_args(args)
    if args.sso or args.device_code:
        if args.api_token or username or password:
            rich.print(
                f"[red]{_get_idp_flag(args)} is not compatible with --api-token, --username or --password.",
                file=sys.stderr,
            )
            sys.exit(1)
        try:
            api_token = _get_idp_token(args, api_client, api_url)
        except Exception as e:
            rich.print(f"[red]Login failed: {escape(str(e))}", file=sys.stderr)
            sys.exit(1)
        not_stored_reason = ""
        try:
            if not Credentials(
                api_url=api_url,
                api_token=api_token,
                api_environment=args.env,
                client_kind=ClientKind.AUTH,
            ).save(args.skip_keyring):
                not_stored_reason = "The token was not stored."
        except AirflowCtlKeyringException as e:
            not_stored_reason = escape(str(e).splitlines()[0])
        except (OSError, EOFError) as e:
            not_stored_reason = escape(
                f"Could not save the credentials: {str(e).splitlines()[0] if str(e) else type(e).__name__}"
            )
        if not_stored_reason:
            # Nothing stores the token, so this is the only way to use the login that just happened.
            print(api_token)
            Console(stderr=True).print(
                f"[yellow]{not_stored_reason}\nSet AIRFLOW_CLI_TOKEN to the printed token to use it.[/yellow]"
            )
            return
        rich.print(success_message)
        return

    # If credentials are incomplete, prompt interactively on a real terminal
    if not token and not (username and password):
        if not sys.stdin.isatty():
            rich.print("[red]No credentials provided.[/red]")
            rich.print(
                "[green]Please pass:[/green] [blue]--api-token[/blue] or set "
                "[blue]AIRFLOW_CLI_TOKEN[/blue] environment variable to login."
                "[blue] Alternatively, you can use --username and --password to login.[/blue]"
            )
            sys.exit(1)
        rich.print(f"[blue]Credentials for[/blue] [bold]{args.env}[/bold] [blue]({api_url})[/blue]")
        if not username:
            username = input(f"[{args.env}] Username: ")
        if not password:
            password = getpass.getpass(f"[{args.env}] Password: ")

    # Username + password login (from args or interactively prompted)
    if username and password:
        if args.skip_keyring:
            rich.print("[red]The --skip-keyring is not compatible with username and password login.")
            sys.exit(1)
        credentials = Credentials(
            api_url=api_url,
            api_token="",
            api_environment=args.env,
            client_kind=ClientKind.AUTH,
        )
        # After logging in, the token will be saved in the credentials file
        try:
            api_client.refresh_base_url(base_url=api_url, kind=ClientKind.AUTH)
            login_response = api_client.login.login_with_username_and_password(
                LoginBody(
                    username=username,
                    password=password,
                )
            )
            credentials.api_token = login_response.access_token
            credentials.save()
            rich.print(success_message)
            return
        except Exception as e:
            rich.print(f"[red]Login failed: {escape(str(e))}")
            sys.exit(1)

    # Token-based login
    if not token:
        rich.print("[red]No token found.")
        rich.print(
            "[green]Please pass:[/green] [blue]--api-token[/blue] or set "
            "[blue]AIRFLOW_CLI_TOKEN[/blue] environment variable to login."
            "[blue] Alternatively, you can use --username and --password to login.[/blue]"
        )
        sys.exit(1)

    Credentials(
        api_url=api_url,
        api_token=token,
        api_environment=args.env,
    ).save(args.skip_keyring)
    rich.print(success_message)


@provide_api_client(kind=ClientKind.AUTH)
def get_token(args, api_client=NEW_API_CLIENT) -> None:
    """Generate and print a JWT token for the given credentials to stdout."""
    api_url = args.api_url or get_default_api_url()

    _exit_on_idp_only_args(args)
    if args.sso or args.device_code:
        if args.username or args.password:
            rich.print(
                f"[red]{_get_idp_flag(args)} is not compatible with --username or --password.",
                file=sys.stderr,
            )
            sys.exit(1)
        try:
            print(_get_idp_token(args, api_client, api_url))
        except Exception as e:
            rich.print(f"[red]Token generation failed: {escape(str(e))}[/red]", file=sys.stderr)
            sys.exit(1)
        return

    username = args.username
    password = args.password

    # stdout is reserved for the token (e.g. TOKEN=$(airflowctl auth token)), so prompts
    # and errors go to stderr.
    if not username:
        if not (sys.stdin and sys.stdin.isatty()):
            rich.print("[red]No username provided.[/red]", file=sys.stderr)
            rich.print(
                "[green]Please pass:[/green] [blue]--username[/blue] "
                "to generate a token in a non-interactive context.",
                file=sys.stderr,
            )
            sys.exit(1)
        sys.stderr.write("Username: ")
        sys.stderr.flush()
        username = input()
    if not password:
        # getpass reads from /dev/tty when available and falls back to stdin, so the
        # password can still be piped in non-interactive runs instead of passed on argv.
        try:
            password = getpass.getpass("Password: ")
        except EOFError:
            rich.print("[red]No password provided.[/red]", file=sys.stderr)
            rich.print(
                "[green]Please pass:[/green] [blue]--password[/blue] or pipe the password on stdin "
                "to generate a token in a non-interactive context.",
                file=sys.stderr,
            )
            sys.exit(1)

    try:
        api_client.refresh_base_url(base_url=api_url, kind=ClientKind.AUTH)
        login_response = api_client.login.login_with_username_and_password(
            LoginBody(username=username, password=password)
        )
        print(login_response.access_token)
    except Exception as e:
        rich.print(f"[red]Token generation failed: {escape(str(e))}[/red]", file=sys.stderr)
        sys.exit(1)


def list_envs(args) -> None:
    """List all CLI environments that the user has logged into."""
    # Get AIRFLOW_HOME
    airflow_home = os.environ.get("AIRFLOW_HOME", os.path.expanduser("~/airflow"))

    # Check if directory exists
    if not os.path.isdir(airflow_home):
        rich.print(f"[yellow]No AIRFLOW_HOME directory found at {airflow_home}[/yellow]")
        AirflowConsole().print_as(data=[], output=args.output)
        return

    # Find all .json files
    config_files = glob.glob(os.path.join(airflow_home, "*.json"))

    environments = []

    for config_path in config_files:
        filename = os.path.basename(config_path)

        # Skip non-environment config files
        if filename.startswith("debug_creds_") or filename.endswith("_generated.json"):
            continue

        env_name, _ = os.path.splitext(filename)

        # Try to read config file
        api_url = None
        config_status = "ok"

        try:
            api_url = _read_api_url(config_path)
        except (OSError, ValueError, AirflowCtlCredentialInvalidException) as e:
            config_status = f"config error: {e}"
            api_url = "error reading config"

        # Try to get token from keyring
        token_status = "not authenticated"

        try:
            if os.getenv("AIRFLOW_CLI_DEBUG_MODE") == "true":
                # Check debug credentials file
                debug_path = os.path.join(airflow_home, f"debug_creds_{env_name}.json")
                if os.path.exists(debug_path):
                    with open(debug_path) as f:
                        debug_creds = json.load(f)
                        if Credentials.token_key_for_environment(env_name) in debug_creds:
                            token_status = "authenticated"
            elif _is_token_in_keyring(config_path):
                # Check keyring
                token = keyring.get_password("airflowctl", Credentials.token_key_for_environment(env_name))
                if token:
                    token_status = "authenticated"
        except NoKeyringError:
            token_status = "keyring unavailable"
        except ValueError:
            # Incorrect keyring password
            token_status = "keyring error"
        except Exception as e:
            token_status = f"error: {str(e)[:30]}"

        # If config is corrupted, override token status
        if config_status != "ok":
            token_status = config_status

        environments.append(
            {
                "environment": env_name,
                "api_url": api_url,
                "status": token_status,
            }
        )

    # Sort by environment name
    environments.sort(key=lambda x: x.get("environment", ""))

    # Display results
    if not environments:
        rich.print(f"[yellow]No environments found in {airflow_home}[/yellow]")

    AirflowConsole().print_as(data=environments, output=args.output)
