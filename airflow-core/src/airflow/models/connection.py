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

import json
import logging
import re
import warnings
from contextlib import suppress
from json import JSONDecodeError
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, quote, unquote, urlencode, urlsplit

from sqlalchemy import ForeignKey, Integer, String, Text, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Mapped, mapped_column, reconstructor, validates

from airflow._shared.module_loading import import_string
from airflow._shared.secrets_backend.base import accepts_kwarg, call_secrets_backend_method
from airflow._shared.secrets_masker import mask_secret
from airflow.crypto import get_fernet
from airflow.exceptions import AirflowException, AirflowNotFoundException
from airflow.models.base import ID_LEN, Base
from airflow.models.crypto import FernetFieldsMixin
from airflow.process_context import should_use_task_sdk_api_path

# AirflowSecretsBackendAccessDenied was added to task-sdk in 1.2.2. When
# airflow-core is installed alongside an older published task-sdk (e.g. 1.2.1 or earlier),
# the import fails at module load time. The fallback class is never raised by
# old task-sdk, so the except clause below simply never fires — behaviour is
# identical to pre-1.2.2 task-sdk.
try:
    from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied
except ImportError:

    class AirflowSecretsBackendAccessDenied(PermissionError):  # type: ignore[no-redef]
        """Compat stub — never raised by task-sdk <1.2.2."""


from airflow.secrets.cache import SecretCache
from airflow.secrets.metastore import MetastoreBackend
from airflow.utils.helpers import prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.session import NEW_SESSION, provide_session

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

log = logging.getLogger(__name__)
# sanitize the `conn_id` pattern by allowing alphanumeric characters plus
# the symbols #,!,-,_,.,:,\,/ and () requiring at least one match.
#
# You can try the regex here: https://regex101.com/r/69033B/1
RE_SANITIZE_CONN_ID = re.compile(r"^[\w#!()\-.:/\\]{1,}$")
PORT_MIN = 0
PORT_MAX = 65535
# the conn ID max len should be 250
CONN_ID_MAX_LEN: int = 250


def sanitize_conn_id(conn_id: str | None, max_length=CONN_ID_MAX_LEN) -> str | None:
    r"""
    Sanitizes the connection id and allows only specific characters to be within.

    Namely, it allows alphanumeric characters plus the symbols #,!,-,_,.,:,\,/ and () from 1 and up to
    250 consecutive matches. If desired, the max length can be adjusted by setting `max_length`.

    You can try to play with the regex here: https://regex101.com/r/69033B/1

    The character selection is such that it prevents the injection of javascript or
    executable bits to avoid any awkward behaviour in the front-end.

    :param conn_id: The connection id to sanitize.
    :param max_length: The max length of the connection ID, by default it is 250.
    :return: the sanitized string, `None` otherwise.
    """
    # check if `conn_id` or our match group is `None` and the `conn_id` is within the specified length.
    if (not isinstance(conn_id, str) or len(conn_id) > max_length) or (
        res := re.match(RE_SANITIZE_CONN_ID, conn_id)
    ) is None:
        return None

    # if we reach here, then we matched something, return the first match
    return res.group(0)


def _parse_netloc_to_hostname(uri_parts):
    """
    Parse a URI string to get the correct Hostname.

    ``urlparse(...).hostname`` or ``urlsplit(...).hostname`` returns value into the lowercase in most cases,
    there are some exclusion exists for specific cases such as https://bugs.python.org/issue32323
    In case if expected to get a path as part of hostname path,
    then default behavior ``urlparse``/``urlsplit`` is unexpected.
    """
    hostname = unquote(uri_parts.hostname or "")
    if "/" in hostname:
        hostname = uri_parts.netloc
        if "@" in hostname:
            hostname = hostname.rsplit("@", 1)[1]
        if ":" in hostname:
            hostname = hostname.split(":", 1)[0]
        hostname = unquote(hostname)
    return hostname


class Connection(Base, FernetFieldsMixin, LoggingMixin):
    """
    Placeholder to store information about different database instances connection information.

    The idea here is that scripts use references to database instances (conn_id)
    instead of hard coding hostname, logins and passwords when using operators or hooks.

    .. seealso::
        For more information on how to use this class, see: :doc:`/howto/connection`

    :param conn_id: The connection ID.
    :param conn_type: The connection type.
    :param description: The connection description.
    :param host: The host.
    :param login: The login.
    :param password: The password.
    :param schema: The schema.
    :param port: The port number.
    :param extra: Extra metadata. Non-standard data such as private/SSH keys can be saved here. JSON
        encoded object.
    :param uri: URI address describing connection parameters.
    """

    EXTRA_KEY = "__extra__"

    __tablename__ = "connection"

    id: Mapped[int] = mapped_column(Integer(), primary_key=True)
    conn_id: Mapped[str] = mapped_column(String(ID_LEN), unique=True, nullable=False)
    conn_type: Mapped[str] = mapped_column(String(500), nullable=False)
    description: Mapped[str | None] = mapped_column(
        Text().with_variant(Text(5000), "mysql").with_variant(String(5000), "sqlite"), nullable=True
    )
    host: Mapped[str | None] = mapped_column(String(500), nullable=True)
    schema: Mapped[str | None] = mapped_column(String(500), nullable=True)
    login: Mapped[str | None] = mapped_column(Text(), nullable=True)
    port: Mapped[int | None] = mapped_column(Integer(), nullable=True)
    team_name: Mapped[str | None] = mapped_column(
        String(50),
        ForeignKey("team.name", ondelete="SET NULL"),
        nullable=True,
    )

    def __init__(
        self,
        conn_id: str | None = None,
        conn_type: str | None = None,
        description: str | None = None,
        host: str | None = None,
        login: str | None = None,
        password: str | None = None,
        schema: str | None = None,
        port: int | None = None,
        extra: str | dict | None = None,
        uri: str | None = None,
        team_name: str | None = None,
    ):
        super().__init__()
        self.description = description
        if extra and not isinstance(extra, str):
            extra = json.dumps(extra)
        if uri and (conn_type or host or login or password or schema or port is not None or extra):
            raise AirflowException(
                "You must create an object using the URI or individual values "
                "(conn_type, host, login, password, schema, port or extra)."
                "You can't mix these two ways to create this object."
            )
        if uri:
            self._parse_from_uri(uri)
        else:
            if conn_type is not None:
                self.conn_type = conn_type

            self.host = host
            self.login = login
            self.password = password
            self.schema = schema
            self.port = port
            self.extra = extra

        if conn_id is not None:
            sanitized_id = sanitize_conn_id(conn_id)
            if sanitized_id is not None:
                self.conn_id = sanitized_id
        if self.extra:
            self._validate_extra(self.extra, self.conn_id)

        if self.password:
            mask_secret(self.password)
            mask_secret(quote(self.password))
        self.team_name = team_name

    @staticmethod
    def _validate_extra(extra, conn_id) -> None:
        """Verify that ``extra`` is a JSON-encoded Python dict."""
        if extra is None:
            return None
        try:
            extra_parsed = json.loads(extra)
            if not isinstance(extra_parsed, dict):
                raise ValueError(
                    "Encountered JSON value in `extra` which does not parse as a dictionary in "
                    f"connection {conn_id!r}. The `extra` field must contain a JSON "
                    "representation of a Python dict."
                )
        except json.JSONDecodeError:
            raise ValueError(f"Encountered non-JSON in `extra` field for connection {conn_id!r}.")
        return None

    @staticmethod
    def _validate_port(port: int | None) -> int | None:
        if port is None:
            return None
        if type(port) is not int:
            raise ValueError(f"Expected integer value for `port`, but got {port!r} instead.")
        if not PORT_MIN <= port <= PORT_MAX:
            raise ValueError(
                f"Expected value for `port` in the range {PORT_MIN}-{PORT_MAX}, but got {port!r} instead."
            )
        return port

    @classmethod
    def _coerce_port(cls, port) -> int | None:
        if port is None or port == "":
            return None
        if isinstance(port, str):
            try:
                port = int(port)
            except ValueError:
                raise ValueError(f"Expected integer value for `port`, but got {port!r} instead.") from None
        return cls._validate_port(port)

    @validates("port")
    def _validate_port_assignment(self, _, port: int | str | None) -> int | None:
        # Callers commonly pass the port as a string (env vars, config, custom secrets backends);
        # accept those like ``from_json`` does rather than breaking them.
        return self._coerce_port(port)

    @reconstructor
    def on_db_load(self):
        if self.password:
            mask_secret(self.password)
            mask_secret(quote(self.password))

    @staticmethod
    def _normalize_conn_type(conn_type):
        if conn_type == "postgresql":
            conn_type = "postgres"
        elif "-" in conn_type:
            conn_type = conn_type.replace("-", "_")
        return conn_type

    def _parse_from_uri(self, uri: str):
        schemes_count_in_uri = uri.count("://")
        if schemes_count_in_uri > 2:
            raise AirflowException("Invalid connection string.")
        host_with_protocol = schemes_count_in_uri == 2
        uri_parts = urlsplit(uri)
        self._prenormalized_conn_type = uri_parts.scheme
        self.conn_type = self._normalize_conn_type(self._prenormalized_conn_type)
        rest_of_the_url = uri.replace(
            f"{self._prenormalized_conn_type}://", ("" if host_with_protocol else "//")
        )
        if host_with_protocol:
            uri_splits = rest_of_the_url.split("://", 1)
            if "@" in uri_splits[0] or ":" in uri_splits[0]:
                raise AirflowException("Invalid connection string.")
        uri_parts = urlsplit(rest_of_the_url)
        protocol = uri_parts.scheme if host_with_protocol else None
        host = _parse_netloc_to_hostname(uri_parts)
        self.host = self._create_host(protocol, host)
        quoted_schema = uri_parts.path[1:]
        self.schema = unquote(quoted_schema) if quoted_schema else quoted_schema
        self.login = unquote(uri_parts.username) if uri_parts.username else uri_parts.username
        self.password = unquote(uri_parts.password) if uri_parts.password else uri_parts.password
        self.port = uri_parts.port
        if uri_parts.query:
            query = dict(parse_qsl(uri_parts.query, keep_blank_values=True))
            if self.EXTRA_KEY in query:
                self.extra = query[self.EXTRA_KEY]
            else:
                for key, value in query.items():
                    try:
                        if value:
                            query[key] = json.loads(value)
                    except JSONDecodeError:
                        self.log.debug("Failed parsing the json for key %s", key, exc_info=True)
                self.extra = json.dumps(query)

    @staticmethod
    def _create_host(protocol, host) -> str | None:
        """Return the connection host with the protocol."""
        if not host:
            return host
        if protocol:
            return f"{protocol}://{host}"
        return host

    def get_uri(self) -> str:
        """
        Return the connection URI in Airflow format.

        The Airflow URI format examples: https://airflow.apache.org/docs/apache-airflow/stable/howto/connection.html#uri-format-example

        Note that the URI returned by this method is **not** SQLAlchemy-compatible, if you need a SQLAlchemy-compatible URI, use the :attr:`~airflow.providers.common.sql.hooks.sql.DbApiHook.sqlalchemy_url`
        """
        if self.conn_type:
            uri = f"{self.conn_type.lower().replace('_', '-')}://"
        else:
            uri = "//"

        host_to_use: str | None
        protocol_to_add: str | None

        if self.host and "://" in self.host:
            protocol, host = self.host.split("://", 1)
            # If the protocol in host matches the connection type, don't add it again
            if protocol == self.conn_type:
                host_to_use = self.host
                protocol_to_add = None
            else:
                # Different protocol, add it to the URI
                host_to_use = host
                protocol_to_add = protocol
        else:
            host_to_use = self.host
            protocol_to_add = None

        if protocol_to_add:
            uri += f"{protocol_to_add}://"

        authority_block = ""
        if self.login is not None:
            authority_block += quote(self.login, safe="")

        if self.password is not None:
            authority_block += ":" + quote(self.password, safe="")

        if authority_block > "":
            authority_block += "@"

            uri += authority_block

        host_block = ""
        if host_to_use:
            host_block += quote(host_to_use, safe="")

        if self.port is not None:
            if host_block == "" and authority_block == "":
                host_block += f"@:{self.port}"
            else:
                host_block += f":{self.port}"

        if self.schema:
            host_block += f"/{quote(self.schema, safe='')}"

        uri += host_block

        if self.extra:
            extra_dict = self.extra_dejson
            can_flatten = True
            for value in extra_dict.values():
                if not isinstance(value, str):
                    can_flatten = False
                    break

            try:
                query: str | None = urlencode(extra_dict)
            except TypeError:
                query = None

            if can_flatten and query and extra_dict == dict(parse_qsl(query, keep_blank_values=True)):
                uri += ("?" if self.schema else "/?") + query
            else:
                uri += ("?" if self.schema else "/?") + urlencode({self.EXTRA_KEY: self.extra})
        return uri

    def get_extra(self) -> str | None:
        """Return decrypted extra-data, validating its JSON shape."""
        extra_val = super().get_extra()
        if extra_val:
            self._validate_extra(extra_val, self.conn_id)
        return extra_val

    def set_extra(self, value: str | None):
        """Validate JSON shape, then delegate encrypt-and-store to the mixin."""
        if value:
            self._validate_extra(value, self.conn_id)
        super().set_extra(value)

    def rotate_fernet_key(self):
        """Encrypts data with a new key. See: :ref:`security/fernet`."""
        fernet = get_fernet()
        if self._password and self.is_encrypted:
            self._password = fernet.rotate(self._password.encode("utf-8")).decode()
        if self._extra and self.is_extra_encrypted:
            self._extra = fernet.rotate(self._extra.encode("utf-8")).decode()

    def get_hook(self, *, hook_params=None):
        """Return hook based on conn_type."""
        from airflow.providers_manager import ProvidersManager

        hooks = ProvidersManager().hooks
        hook = hooks.get(self.conn_type, None)

        if hook is None:
            if not self.conn_type:
                # A URI scheme cannot contain '_' (RFC 3986), so "foo_bar://h" parses with no
                # scheme at all and leaves conn_type empty. Name that, instead of reporting an
                # unknown hook type of "".
                message = (
                    f"Connection {self.conn_id!r} has no connection type, so no hook could be "
                    "looked up. If it was defined as a URI, note that a URI scheme cannot "
                    "contain '_' (RFC 3986) and such a URI parses with no scheme at all: use "
                    "'-' in the URI instead, which is decoded back to '_' on read."
                )
            else:
                message = f'Unknown hook type "{self.conn_type}"'
                # get_uri() encodes '_' as '-' because RFC 3986 forbids '_' in a scheme, and
                # reading a connection back from a URI or from JSON decodes it again, so both
                # characters serialize to '-' and a connection type spelled one way cannot
                # resolve a hook registered the other way. Hooks register under the
                # connection-type verbatim, so look the other spelling up rather than asserting
                # which one is right, and resolve it rather than testing for membership: a
                # registered connection type maps to None when its hook cannot be imported, and
                # naming a spelling that still will not resolve is worse than naming none.
                alternative = (
                    self.conn_type.replace("-", "_")
                    if "-" in self.conn_type
                    else self.conn_type.replace("_", "-")
                )
                if alternative != self.conn_type and hooks.get(alternative) is not None:
                    message += f", but a hook is registered for {alternative!r}. "
                    if "-" in self.conn_type:
                        message += "Spell this connection's type with '_' to reach it."
                    else:
                        message += (
                            "Reading a connection from a URI or from JSON decodes '-' back to "
                            "'_', so this connection cannot reach that hook; the provider has "
                            "to declare its connection-type with '_'."
                        )
            raise AirflowException(message)
        try:
            hook_class = import_string(hook.hook_class_name)
        except ImportError:
            log.error(
                "Could not import %s when discovering %s %s",
                hook.hook_class_name,
                hook.hook_name,
                hook.package_name,
            )
            raise
        if hook_params is None:
            hook_params = {}
        return hook_class(**{hook.connection_id_attribute_name: self.conn_id}, **hook_params)

    def __repr__(self):
        return self.conn_id or ""

    def test_connection(self):
        """Calls out get_hook method and executes test_connection method on that."""
        status, message = False, ""
        try:
            hook = self.get_hook()
            if getattr(hook, "test_connection", False):
                status, message = hook.test_connection()
            else:
                message = (
                    f"Hook {hook.__class__.__name__} doesn't implement or inherit test_connection method"
                )
        except Exception as e:
            message = str(e)

        return status, message

    def get_extra_dejson(self, nested: bool = False) -> dict:
        """
        Deserialize extra property to JSON.

        :param nested: Determines whether nested structures are also deserialized into JSON (default False).
        """
        extra = {}

        if self.extra:
            try:
                if nested:
                    for key, value in json.loads(self.extra).items():
                        extra[key] = value
                        if isinstance(value, str):
                            with suppress(JSONDecodeError):
                                extra[key] = json.loads(value)
                else:
                    extra = json.loads(self.extra)
            except JSONDecodeError:
                self.log.exception("Failed parsing the json for conn_id %s", self.conn_id)

            # Mask sensitive keys from this list
            mask_secret(extra)

        return extra

    @property
    def extra_dejson(self) -> dict:
        """Returns the extra property by deserializing json."""
        return self.get_extra_dejson()

    @classmethod
    def get_connection_from_secrets(
        cls,
        conn_id: str,
        team_name: str | None = None,
        *,
        session: Session | None = None,
    ) -> Connection:
        """
        Get connection by conn_id.

        If `MetastoreBackend` is getting used in the execution context, use Task SDK API.

        :param conn_id: connection id
        :param team_name: Team name associated to the task trying to access the connection (if any)
        :param session: Existing session to reuse for the metadata database lookup. A connection
            returned by the metadata database stays attached to it, so changes made to it are saved
            on commit. Connections from other secrets backends are detached.
        :return: connection
        """
        # TODO: This is not the best way of having compat, but it's "better than erroring" for now. This still
        # means SQLA etc is loaded, but we can't avoid that unless/until we add import shims as a big
        # back-compat layer

        # If this is set it means are in some kind of execution context (Task, Dag Parse or Triggerer perhaps)
        # and should use the Task SDK API server path
        if should_use_task_sdk_api_path():
            if session is not None:
                raise ValueError(
                    "Connection.get_connection_from_secrets() cannot use a metadata database session "
                    "from an execution context; reads there go through the Execution API. "
                    "Use airflow.sdk.Connection.get() instead."
                )
            from airflow.sdk import Connection as TaskSDKConnection
            from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType

            warnings.warn(
                "Using Connection.get_connection_from_secrets from `airflow.models` is deprecated."
                "Please use `get` on Connection from sdk(`airflow.sdk.Connection`) instead",
                DeprecationWarning,
                stacklevel=1,
            )
            try:
                conn = TaskSDKConnection.get(conn_id=conn_id)
                if isinstance(conn, TaskSDKConnection):
                    if conn.password:
                        mask_secret(conn.password)
                    if conn.extra:
                        mask_secret(conn.extra)
                return conn
            except AirflowRuntimeError as e:
                if e.error.error == ErrorType.CONNECTION_NOT_FOUND:
                    raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined") from None
                raise

        from airflow.configuration import conf, ensure_secrets_loaded

        if team_name and not conf.getboolean("core", "multi_team"):
            raise ValueError(
                "Multi-team mode is not configured in the Airflow environment but the task trying to access the connection belongs to a team"
            )

        if session is None:
            # check cache first
            try:
                uri = SecretCache.get_connection_uri(conn_id, team_name=team_name)
                return Connection(conn_id=conn_id, uri=uri)
            except SecretCache.NotPresentException:
                pass  # continue business

        # iterate over backends if not in cache (or expired)
        for secrets_backend in ensure_secrets_loaded():
            session_kwargs: dict[str, Session] = {}
            if (
                session is not None
                and isinstance(secrets_backend, MetastoreBackend)
                and accepts_kwarg(secrets_backend.get_connection, "session")
            ):
                session_kwargs["session"] = session
            try:
                conn = call_secrets_backend_method(
                    secrets_backend.get_connection,
                    team_name=team_name,
                    conn_id=conn_id,
                    **session_kwargs,
                )
                if conn:
                    if session is None:
                        SecretCache.save_connection_uri(conn_id, conn.get_uri(), team_name=team_name)
                    return conn
            except AirflowSecretsBackendAccessDenied:
                # Authoritative deny — must NOT fall through to a less-restrictive backend.
                raise
            except Exception as exc:
                if session_kwargs and isinstance(exc, SQLAlchemyError):
                    raise
                log.debug(
                    "Unable to retrieve connection from secrets backend (%s). "
                    "Checking subsequent secrets backend.",
                    type(secrets_backend).__name__,
                )

        raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined")

    def to_dict(self, *, prune_empty: bool = False, validate: bool = True) -> dict[str, Any]:
        """
        Convert Connection to json-serializable dictionary.

        :param prune_empty: Whether or not remove empty values.
        :param validate: Validate dictionary is JSON-serializable

        :meta private:
        """
        conn = {
            "conn_id": self.conn_id,
            "conn_type": self.conn_type,
            "description": self.description,
            "host": self.host,
            "login": self.login,
            "password": self.password,
            "schema": self.schema,
            "port": self.port,
        }
        if prune_empty:
            conn = prune_dict(val=conn, mode="strict")
        if (extra := self.extra_dejson) or not prune_empty:
            conn["extra"] = extra

        if validate:
            json.dumps(conn)
        return conn

    @classmethod
    def from_json(cls, value, conn_id=None) -> Connection:
        if should_use_task_sdk_api_path():
            from airflow.sdk import Connection as TaskSDKConnection

            warnings.warn(
                "Using Connection.from_json from `airflow.models` is deprecated."
                "Please use `from_json` on Connection from sdk(airflow.sdk.Connection) instead",
                DeprecationWarning,
                stacklevel=1,
            )

            return TaskSDKConnection.from_json(value, conn_id=conn_id)  # type: ignore[return-value]

        kwargs = json.loads(value)
        extra = kwargs.pop("extra", None)
        if extra:
            kwargs["extra"] = extra if isinstance(extra, str) else json.dumps(extra)
        conn_type = kwargs.pop("conn_type", None)
        if conn_type:
            kwargs["conn_type"] = cls._normalize_conn_type(conn_type)
        port = kwargs.pop("port", None)
        if port is not None:
            kwargs["port"] = cls._coerce_port(port)
        return Connection(conn_id=conn_id, **kwargs)

    def as_json(self) -> str:
        """Convert Connection to JSON-string object."""
        conn_repr = self.to_dict(prune_empty=True, validate=False)
        conn_repr.pop("conn_id", None)
        return json.dumps(conn_repr)

    @staticmethod
    @provide_session
    def get_team_name(connection_id: str, *, session=NEW_SESSION) -> str | None:
        stmt = select(Connection.team_name).where(Connection.conn_id == connection_id)
        return session.scalar(stmt)

    @staticmethod
    @provide_session
    def get_conn_id_to_team_name_mapping(
        connection_ids: list[str], *, session=NEW_SESSION
    ) -> dict[str, str | None]:
        stmt = select(Connection.conn_id, Connection.team_name).where(Connection.conn_id.in_(connection_ids))
        return {conn_id: team_name for conn_id, team_name in session.execute(stmt)}
