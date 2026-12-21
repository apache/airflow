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
"""Hook that resolves a ``modal`` connection to an authenticated Modal client."""

from __future__ import annotations

import asyncio
import os
import weakref
from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, Any

import modal
from packaging.version import Version

from airflow.providers.common.compat.connection import get_async_connection, get_async_extra_dejson
from airflow.providers.common.compat.sdk import AirflowNotFoundException, BaseHook
from airflow.providers.modal.exceptions import ModalConnectionError

if TYPE_CHECKING:
    from airflow.sdk import Connection

_OAUTH_REQUIRED_FIELDS = ("oauth_refresh_token", "oauth_client_id")
# Not Modal's own name ``oauth_jwt_key`` for the key: Airflow redacts extra values by key name,
# and ``private_key`` is on its sensitive list while ``jwt_key`` is not.
_OAUTH_CLIENT_AUTH_FIELDS = ("oauth_client_secret", "oauth_private_key")
_MODAL_WITH_OAUTH_JWT_KEY = Version("1.6.3")
_MODAL_WITHOUT_OAUTH_CLIENT_SECRET = Version("1.7.0")


@dataclass(frozen=True)
class ModalOAuthCredentials:
    """
    Modal OAuth client credentials, as ``modal.Client.from_oauth_credentials`` takes them.

    The client authenticates with exactly one of ``client_secret`` and ``private_key``.

    :param refresh_token: OAuth refresh token issued by Modal's token endpoint.
    :param client_id: Modal-issued OAuth client id (``oc-...``).
    :param client_secret: Modal-issued OAuth client secret (``ov-...``); modal < 1.7.0 only.
    :param private_key: PEM-encoded RSA private key of the OAuth client, which Modal takes as
        ``oauth_jwt_key``; modal >= 1.6.3 only.
    """

    refresh_token: str = field(repr=False)
    client_id: str
    client_secret: str | None = field(default=None, repr=False)
    private_key: str | None = field(default=None, repr=False)

    def get_client_kwargs(self) -> dict[str, str]:
        """Return the keyword arguments of ``modal.Client.from_oauth_credentials`` after the refresh token."""
        # A dict rather than literal keywords: modal >= 1.7.0 no longer declares
        # ``oauth_client_secret``, and modal < 1.6.3 does not declare ``oauth_jwt_key``.
        if self.private_key:
            return {"oauth_client_id": self.client_id, "oauth_jwt_key": self.private_key}
        return {"oauth_client_id": self.client_id, "oauth_client_secret": self.client_secret or ""}


# Async clients shared across hook instances in this process, keyed on (pid, credentials).
_async_clients: dict[tuple[int, tuple[str, str] | ModalOAuthCredentials], modal.Client] = {}
_async_client_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)


class ModalHook(BaseHook):
    """
    Hook for `Modal <https://modal.com/>`__.

    Turns an Airflow connection of type ``modal`` into a :class:`modal.Client`, so every piece
    of Airflow code that talks to Modal (operators, the Common AI sandbox toolset backend, a
    future executor) reads credentials the same way instead of each one reaching for the
    worker's environment.

    Connection fields:

    - **Login**: Modal token id (``ak-...``).
    - **Password**: Modal token secret (``as-...``).
    - **Extra** ``environment`` (optional): Modal environment name to scope app lookups and
      sandboxes to. When unset, the Modal SDK resolves it from ``MODAL_ENVIRONMENT`` or the
      active profile in ``~/.modal.toml``.
    - **Extra** ``oauth_refresh_token``, ``oauth_client_id`` and one of
      ``oauth_client_secret`` (modal < 1.7.0) or ``oauth_private_key`` (modal >= 1.6.3)
      (optional): Modal OAuth client credentials, used instead of an API token.

    Credential precedence:

    1. Token id and secret on the connection: the client is built from exactly those.
    2. The three OAuth fields in the extra, with login and password empty: the client is built
       with ``modal.Client.from_oauth_credentials``.
    3. A connection with **no** credential field set, or no connection at all for the default
       connection id: the Modal SDK's own resolution applies (``MODAL_TOKEN_ID`` /
       ``MODAL_TOKEN_SECRET`` or the ``MODAL_OAUTH_*`` variables, then ``~/.modal.toml``).
       This keeps a worker that already has ``modal token new`` run on it working without
       any Airflow configuration.
    4. Anything in between is an error: one of the two token fields, an incomplete set of
       OAuth fields, both a client secret and a private key, or a token field together with an
       OAuth field. A half-filled connection
       is a misconfiguration, and silently falling back to ambient credentials would hide it.

    Workspace is not a connection field because Modal derives it from the credentials.

    :param modal_conn_id: :ref:`Modal connection id <howto/connection:modal>`. Pass ``None``
        to skip connection lookup entirely and use ambient credentials.
    """

    conn_name_attr = "modal_conn_id"
    default_conn_name = "modal_default"
    conn_type = "modal"
    hook_name = "Modal"

    def __init__(self, modal_conn_id: str | None = default_conn_name, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.modal_conn_id = modal_conn_id
        self._client: modal.Client | None = None
        self._client_pid: int | None = None

    @cached_property
    def _connection(self) -> Connection | None:
        """
        The Airflow connection, or ``None`` when ambient credentials should be used.

        A missing *default* connection is not an error: most Modal installs already carry
        credentials on the host, and requiring an ``modal_default`` row just to relay them
        would be friction for no safety. A missing connection under any *other* id is an
        error, because the author named it on purpose.
        """
        if self.modal_conn_id is None:
            return None
        try:
            return self.get_connection(self.modal_conn_id)
        except AirflowNotFoundException as e:
            self._fall_back_to_ambient(e)
            return None

    def _fall_back_to_ambient(self, error: AirflowNotFoundException) -> None:
        """Accept a missing default connection, meaning "use ambient credentials"; re-raise any other."""
        if self.modal_conn_id != self.default_conn_name:
            raise error
        self.log.info(
            "Connection %r not found; using ambient Modal credentials (MODAL_TOKEN_ID / "
            "MODAL_TOKEN_SECRET or ~/.modal.toml).",
            self.modal_conn_id,
        )

    @cached_property
    def credentials(self) -> tuple[str, str] | ModalOAuthCredentials | None:
        """
        Credentials from the connection, or ``None`` to defer to the Modal SDK.

        A ``(token id, token secret)`` pair for an API token, or a
        :class:`ModalOAuthCredentials` for OAuth client credentials.
        """
        conn = self._connection
        if conn is None:
            return None
        return self._resolve_credentials(conn, conn.extra_dejson)

    def _resolve_credentials(
        self, conn: Connection, extra: dict[str, Any]
    ) -> tuple[str, str] | ModalOAuthCredentials | None:
        """
        Read and validate the credentials a connection carries.

        The extra is passed in so that async callers can read it without blocking the event
        loop: ``Connection.extra_dejson`` masks secrets with a synchronous supervisor call.
        """
        token_id, token_secret = conn.login or "", conn.password or ""
        oauth = {
            name: extra.get(name) or "" for name in (*_OAUTH_REQUIRED_FIELDS, *_OAUTH_CLIENT_AUTH_FIELDS)
        }
        if any(oauth.values()):
            if token_id or token_secret:
                raise ModalConnectionError(
                    f"Connection {self.modal_conn_id!r} sets both a Modal API token (login or password) "
                    "and OAuth client credentials (oauth_* in the extra). Modal accepts one or the "
                    "other: clear the one this connection should not use."
                )
            if oauth["oauth_client_secret"] and oauth["oauth_private_key"]:
                raise ModalConnectionError(
                    f"Connection {self.modal_conn_id!r} sets both oauth_client_secret and "
                    "oauth_private_key. A Modal OAuth client authenticates with one of them: clear "
                    "the one this connection should not use."
                )
            missing_oauth = [name for name in _OAUTH_REQUIRED_FIELDS if not oauth[name]]
            if not (oauth["oauth_client_secret"] or oauth["oauth_private_key"]):
                missing_oauth.append("oauth_client_secret or oauth_private_key")
            if missing_oauth:
                raise ModalConnectionError(
                    f"Connection {self.modal_conn_id!r} sets some Modal OAuth fields but not all: "
                    f"{', '.join(missing_oauth)} missing from the extra. Set oauth_refresh_token, "
                    "oauth_client_id and one of oauth_client_secret or oauth_private_key, or clear "
                    "them all."
                )
            credentials = ModalOAuthCredentials(
                refresh_token=oauth["oauth_refresh_token"],
                client_id=oauth["oauth_client_id"],
                client_secret=oauth["oauth_client_secret"] or None,
                private_key=oauth["oauth_private_key"] or None,
            )
            self._check_modal_supports_oauth_client_auth(credentials)
            return credentials
        if bool(token_id) != bool(token_secret):
            missing = "Token Secret (password)" if token_id else "Token ID (login)"
            raise ModalConnectionError(
                f"Connection {self.modal_conn_id!r} sets one Modal token field but not the other: "
                f"{missing} is empty. Set both, or clear both to use ambient credentials."
            )
        if not token_id:
            return None
        return token_id, token_secret

    def _check_modal_supports_oauth_client_auth(self, credentials: ModalOAuthCredentials) -> None:
        modal_version = Version(modal.__version__)
        if credentials.client_secret and modal_version >= _MODAL_WITHOUT_OAUTH_CLIENT_SECRET:
            raise ModalConnectionError(
                f"Connection {self.modal_conn_id!r} authenticates its Modal OAuth client with "
                f"oauth_client_secret, which modal {modal_version} no longer accepts: client-secret "
                f"OAuth needs modal < {_MODAL_WITHOUT_OAUTH_CLIENT_SECRET}. Set oauth_private_key "
                "(the OAuth client's RSA private key) instead."
            )
        if credentials.private_key and modal_version < _MODAL_WITH_OAUTH_JWT_KEY:
            raise ModalConnectionError(
                f"Connection {self.modal_conn_id!r} authenticates its Modal OAuth client with "
                f"oauth_private_key, which needs modal >= {_MODAL_WITH_OAUTH_JWT_KEY} (installed: "
                f"{modal_version}). Upgrade modal, or set oauth_client_secret instead."
            )

    @cached_property
    def environment_name(self) -> str | None:
        """Modal environment from the connection extra, or ``None`` to defer to the Modal SDK."""
        conn = self._connection
        if conn is None:
            return None
        environment = conn.extra_dejson.get("environment")
        return environment or None

    def _build_client(self) -> modal.Client:
        credentials = self.credentials
        if credentials is None:
            return modal.Client.from_env()
        if isinstance(credentials, ModalOAuthCredentials):
            return modal.Client.from_oauth_credentials(
                credentials.refresh_token,
                **credentials.get_client_kwargs(),
            )
        return modal.Client.from_credentials(*credentials)

    @property
    def client(self) -> modal.Client:
        """
        The Modal client, built once per hook instance and per process.

        A client owns a gRPC transport, and the Modal SDK documents its recovery of a client
        inherited across ``os.fork()`` as best-effort, recommending a fresh client instead. So
        the cache is keyed on the PID: a hook whose client was populated before a fork (for
        example one held by an executor or a long-lived plugin) rebuilds it on first use in the
        child instead of reusing the parent's transport.
        """
        pid = os.getpid()
        if self._client is None or self._client_pid != pid:
            self._client = self._build_client()
            self._client_pid = pid
        return self._client

    def get_conn(self) -> modal.Client:
        """Return the Modal client for this connection (same cached object as :attr:`client`)."""
        return self.client

    async def get_async_client(self) -> modal.Client:
        """
        Return a Modal client for async callers, such as a trigger, without blocking the event loop.

        The connection is looked up asynchronously, and the client is built with the Modal SDK's
        ``.aio`` constructors. Use it with the ``.aio`` form of SDK calls, for example
        ``await modal.Sandbox.from_id.aio(sandbox_id, client=client)``.

        Unlike :attr:`client`, which is cached per hook instance, async clients are shared per
        process and per set of credentials. The triggerer is long-lived and runs many triggers,
        the Modal SDK has no public way to close a client, and it shares its own ambient
        ``from_env`` client in the same way. The number of clients is bounded by the number of
        distinct Modal credentials the connections hold.
        """
        connection: Connection | None = None
        if self.modal_conn_id is not None:
            try:
                connection = await get_async_connection(self.modal_conn_id)
            except AirflowNotFoundException as e:
                self._fall_back_to_ambient(e)
        credentials = None
        if connection is not None:
            credentials = self._resolve_credentials(connection, await get_async_extra_dejson(connection))
        if credentials is None:
            return await modal.Client.from_env.aio()
        key = (os.getpid(), credentials)
        # One lock per event loop, held across construction: without it, triggers that start
        # together all miss the cache and each build a client that Modal keeps open until exit.
        loop = asyncio.get_running_loop()
        lock = _async_client_locks.setdefault(loop, asyncio.Lock())
        async with lock:
            client = _async_clients.get(key)
            if client is None or client.is_closed():
                if isinstance(credentials, ModalOAuthCredentials):
                    client = await modal.Client.from_oauth_credentials.aio(
                        credentials.refresh_token,
                        **credentials.get_client_kwargs(),
                    )
                else:
                    client = await modal.Client.from_credentials.aio(*credentials)
                _async_clients[key] = client
        return client

    async def aget_sandbox(self, sandbox_id: str) -> modal.Sandbox:
        """
        Reattach to an existing sandbox by id without blocking the event loop.

        The async counterpart of :meth:`get_sandbox`; call the ``.aio`` form of methods on the
        returned handle.

        :param sandbox_id: The ``sb-...`` id returned by ``Sandbox.object_id``.
        """
        client = await self.get_async_client()
        return await modal.Sandbox.from_id.aio(sandbox_id, client=client)

    @property
    def client_kwargs(self) -> dict[str, Any]:
        """
        Keyword arguments that route a Modal SDK call through this connection's credentials.

        For calls that also take ``environment_name`` (``Function.from_name``, ``Cls.from_name``,
        ``Secret.from_name``, ``Volume.from_name``, ``App.lookup``) prefer the matching hook
        method, which applies the connection's environment as well. Use this for calls that only
        take a client, such as ``modal.Sandbox.list(**hook.client_kwargs)``.
        """
        return {"client": self.client}

    def lookup_app(self, name: str, *, create_if_missing: bool = False) -> modal.App:
        """
        Look up a Modal app by name in the connection's environment.

        :param name: App name.
        :param create_if_missing: Create the app when it does not exist yet.
        """
        return modal.App.lookup(
            name,
            client=self.client,
            environment_name=self.environment_name,
            create_if_missing=create_if_missing,
        )

    def get_function(self, app_name: str, name: str, *, version: int | None = None) -> modal.Function:
        """
        Return a handle to a deployed Modal function in the connection's environment.

        Call ``.remote(...)``, ``.spawn(...)`` or ``.map(...)`` on the result as with any Modal
        function handle.

        :param app_name: Name of the deployed app.
        :param name: Function name within the app.
        :param version: Pin a specific deployment version; latest when omitted.
        """
        return modal.Function.from_name(
            app_name, name, version=version, environment_name=self.environment_name, client=self.client
        )

    def get_cls(self, app_name: str, name: str, *, version: int | None = None) -> modal.Cls:
        """
        Return a handle to a deployed Modal class in the connection's environment.

        :param app_name: Name of the deployed app.
        :param name: Class name within the app.
        :param version: Pin a specific deployment version; latest when omitted.
        """
        return modal.Cls.from_name(
            app_name, name, version=version, environment_name=self.environment_name, client=self.client
        )

    def get_secret(self, name: str, *, required_keys: list[str] | None = None) -> modal.Secret:
        """
        Return a named Modal secret from the connection's environment.

        :param name: Secret name.
        :param required_keys: Keys the secret must contain; the SDK raises when one is missing.
        """
        return modal.Secret.from_name(
            name,
            environment_name=self.environment_name,
            required_keys=required_keys or [],
            client=self.client,
        )

    def get_volume(self, name: str, *, create_if_missing: bool = False) -> modal.Volume:
        """
        Return a named Modal volume from the connection's environment.

        :param name: Volume name.
        :param create_if_missing: Create the volume when it does not exist yet.
        """
        return modal.Volume.from_name(
            name,
            environment_name=self.environment_name,
            create_if_missing=create_if_missing,
            client=self.client,
        )

    def create_sandbox(
        self,
        *entrypoint: str,
        app_name: str,
        create_app_if_missing: bool = False,
        image: modal.Image | None = None,
        **sandbox_kwargs: Any,
    ) -> modal.Sandbox:
        """
        Create a Modal sandbox under a named app, through this connection.

        The app is resolved with :meth:`lookup_app`, so the sandbox lands in the connection's
        environment (Modal derives a sandbox's environment from its app). The image is built
        under that app before the sandbox is created, so it resolves in the same environment.
        Remaining keyword arguments go to ``modal.Sandbox.create`` unchanged: ``gpu``, ``cpu``,
        ``memory``, ``timeout``, ``secrets``, ``volumes`` and so on. Get named secrets and
        volumes from :meth:`get_secret` and :meth:`get_volume`, which apply the environment.

        :param entrypoint: Command to run, as separate arguments.
        :param app_name: App the sandbox belongs to.
        :param create_app_if_missing: Create the app when it does not exist yet.
        :param image: Image to run. Default ``modal.Image.debian_slim()``, as in the Modal SDK.
        """
        app = self.lookup_app(app_name, create_if_missing=create_app_if_missing)
        if image is None:
            image = modal.Image.debian_slim()
        # Sandbox.create loads an unbuilt image in the SDK's default environment, whatever app
        # it is given, and a credential scoped to the connection's environment cannot read that
        # one. Building it here can go once Sandbox.create loads its dependencies in the app's
        # environment. Reading object_id on an unbuilt image raises AttributeError.
        if getattr(image, "object_id", None) is None:
            image.build(app)
        return modal.Sandbox.create(*entrypoint, app=app, client=self.client, image=image, **sandbox_kwargs)

    def get_sandbox(self, sandbox_id: str) -> modal.Sandbox:
        """
        Reattach to an existing sandbox by id, through this connection.

        :param sandbox_id: The ``sb-...`` id returned by ``Sandbox.object_id``.
        """
        return modal.Sandbox.from_id(sandbox_id, client=self.client)

    def test_connection(self) -> tuple[bool, str]:
        """
        Authenticate against Modal and report the outcome for the connection form.

        An API token is checked with :meth:`modal.Client.verify`, which opens a throwaway
        client, sends one ``ClientHello`` and closes it again, so repeated tests from the API
        server do not accumulate transports. The ambient path checks the SDK's shared
        ``from_env`` client, which the hook does not own and therefore does not close.

        ``verify`` takes only a token pair, and the Modal SDK has no public way to close a
        client before 1.6.4, so OAuth client credentials are checked on this hook's own client:
        each test of an OAuth connection leaves one transport open until the process exits.
        """
        try:
            credentials = self.credentials
            if credentials is None:
                modal.Client.from_env().hello()
            elif isinstance(credentials, ModalOAuthCredentials):
                self.client.hello()
            else:
                modal.Client.verify(modal.config.config.get("server_url"), credentials)
        except Exception as e:
            return False, str(e)
        return True, "Connection established!"
