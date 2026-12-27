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
"""Secrets backend that reads Airflow connections, variables and config from 1Password."""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import re
import selectors
import subprocess
import sys
import threading
from pathlib import Path
from time import monotonic
from typing import Any

from airflow.providers.onepassword import __version__ as provider_version
from airflow.providers.onepassword.exceptions import (
    OnePasswordError,
    OnePasswordFallThrough,
    OnePasswordLookupError,
    OnePasswordUnavailableError,
)
from airflow.secrets import BaseSecretsBackend

log = logging.getLogger(__name__)

TOKEN_ENV_VAR = "OP_SERVICE_ACCOUNT_TOKEN"

# The characters 1Password accepts in one segment of a secret reference
# (``op://vault/item/field``). "/" separates segments, so it can never be part of a name.
# ``\Z`` rather than ``$``, which would also accept a trailing newline.
_SEGMENT_RE = re.compile(r"[A-Za-z0-9\-_. ]+\Z")

# Per-reference error types that mean "this item or field does not exist".
_NOT_FOUND = frozenset({"fieldNotFound", "itemNotFound", "noMatchingSections"})

# 1Password's Database item "type" menu uses names Airflow spells differently.
_CONN_TYPE_ALIASES = {"postgresql": "postgres", "microsoft sql server": "mssql"}

# Airflow connection attribute -> 1Password field labels to try, in order.
_NATIVE_FIELDS: dict[str, tuple[str, ...]] = {
    "conn_type": ("conn_type", "type"),
    "host": ("server", "hostname", "host"),
    "port": ("port",),
    "schema": ("database", "schema"),
    "login": ("username", "login"),
    "password": ("password",),
    "extra": ("extra",),
}

# After a failed call, lookups fail immediately for this long rather than calling again.
_FAIL_FAST_SECONDS = 10.0

# The SDK's exception for a login that 1Password no longer accepts.
_AUTH_EXPIRED = "AuthExpiredException"

_HELPER_SCRIPT = Path(__file__).parents[1] / "_sdk_helper.py"

_CacheKey = tuple[str, str, tuple[str, ...]]


class _VaultNotFound(OnePasswordLookupError):
    """The vault does not exist or the service account cannot read it."""


class _Credential:
    """
    How the helper process authenticates to 1Password.

    Everything else in this module is independent of the authentication method: another
    method is another way of building one of these, plus its handling in ``_sdk_helper.py``.

    It is a local variable in the frames of a failing lookup, so it shows only its key when
    printed (error trackers record locals) and cannot be pickled.
    """

    __slots__ = ("key", "env")

    def __init__(self, key: str, env: dict[str, str]) -> None:
        #: Identifies the credential within this process, to share one helper and one cache.
        #: Derived from the secret, never the secret itself.
        self.key = key
        #: Environment variables the helper reads the credential from.
        self.env = env

    def __repr__(self) -> str:
        return f"_Credential(key={self.key[:8]!r}, env=<redacted>)"

    def __reduce__(self):
        raise TypeError("_Credential cannot be pickled")


class _HelperError(Exception):
    """A failure reported by, or while talking to, the helper process."""

    def __init__(self, message: str, error_type: str, *, reported: bool = False) -> None:
        super().__init__(message)
        self.error_type = error_type
        #: The helper sent this error itself, as a complete reply: it came from the SDK, and
        #: the helper is still in step with us. Otherwise the helper process failed.
        self.reported = reported
        self.authentication = False


class _Helper:
    """
    The 1Password SDK, running in a child process (``_sdk_helper.py`` explains why).

    The pipes are unbuffered and used through ``os.read``/``os.write``. A buffered file
    object carries a lock, and if another thread holds that lock when Airflow forks, the
    child deadlocks as soon as it touches or garbage-collects the object.
    """

    # -P keeps the script's directory off sys.path: it holds a ``secrets`` package that
    # would otherwise shadow the standard library's.
    command: tuple[str, ...] = (sys.executable, "-P", str(_HELPER_SCRIPT))

    def __init__(self, credential: _Credential, deadline: float) -> None:
        env = {**os.environ, **credential.env, "AIRFLOW_ONEPASSWORD_PROVIDER_VERSION": provider_version}
        try:
            self._proc = subprocess.Popen(
                self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0, env=env
            )
        except OSError as e:
            raise _HelperError(
                f"could not start the 1Password helper process: {e}", "HelperNotStarted"
            ) from e
        self._stdin_fd = self._proc.stdin.fileno()  # type: ignore[union-attr]
        self._stdout_fd = self._proc.stdout.fileno()  # type: ignore[union-attr]
        self._pending = b""
        try:
            self._read(deadline)  # {"ready": true}, or the authentication error
        except _HelperError as e:
            self.close()
            # An error the helper itself reported at this point came from authenticating.
            # The SDK reports a rejected token and an unreachable 1Password alike, so both
            # count as a failed authentication; only a rate limit is known to be neither.
            e.authentication = e.reported and e.error_type != "RateLimitExceededException"
            raise
        except BaseException:
            self.close()
            raise

    def _read(self, deadline: float) -> dict[str, Any]:
        # selectors rather than select.select: the latter fails on descriptors above 1023.
        with selectors.DefaultSelector() as selector:
            selector.register(self._stdout_fd, selectors.EVENT_READ)
            while b"\n" not in self._pending:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise _HelperError("1Password did not answer in time", "Timeout")
                if not selector.select(remaining):
                    continue
                chunk = os.read(self._stdout_fd, 65536)
                if not chunk:
                    try:
                        code = self._proc.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        code = None
                    raise _HelperError(
                        f"1Password helper process exited with code {code}; see its stderr output",
                        "HelperExited",
                    )
                self._pending += chunk
        line, _, self._pending = self._pending.partition(b"\n")
        try:
            message = json.loads(line)
        except ValueError:
            raise _HelperError(
                "1Password helper process sent an unreadable reply", "HelperProtocol"
            ) from None
        if not isinstance(message, dict):
            raise _HelperError("1Password helper process sent an unreadable reply", "HelperProtocol")
        if "error" in message:
            raise _HelperError(
                str(message["error"]), str(message.get("error_type", "Exception")), reported=True
            )
        return message

    def request(self, references: list[str], deadline: float) -> dict[str, dict[str, str]]:
        data = (json.dumps(references) + "\n").encode()
        try:
            while data:
                data = data[os.write(self._stdin_fd, data) :]
        except OSError:
            raise _HelperError("1Password helper process is gone", "HelperExited") from None
        reply = self._read(deadline).get("ok")
        if not isinstance(reply, dict) or set(reply) != set(references):
            raise _HelperError("1Password helper process answered a different request", "HelperProtocol")
        for result in reply.values():
            if not isinstance(result, dict) or not isinstance(result.get("secret", ""), str):
                raise _HelperError("1Password helper process sent an unreadable reply", "HelperProtocol")
        return reply

    def close(self) -> None:
        """Kill the helper: after a timeout or an error its pipe may hold a late reply."""
        # Called while another error is being handled, which it must not replace.
        with contextlib.suppress(OSError):
            self._proc.kill()
        with contextlib.suppress(OSError):
            self.abandon()
        self._proc.wait()

    def abandon(self) -> None:
        """Close this process's ends of the pipes and leave the helper to its owner."""
        for pipe in (self._proc.stdin, self._proc.stdout):
            if pipe is not None:
                pipe.close()


class _State:
    """Helper process, cache and failure bookkeeping shared by one credential in one process."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.helper: _Helper | None = None
        self.cache: dict[_CacheKey, tuple[float, dict[str, str]]] = {}
        #: Vaults 1Password said do not exist (or cannot be read), and when it said so.
        self.missing_vaults: dict[str, float] = {}
        self.failing_until = 0.0
        self.last_failure: str | None = None

    def after_fork_in_child(self) -> None:
        # The lock may have been held by a thread that does not exist in the child, and the
        # helper belongs to the parent. Cached values are plain data and stay.
        self.lock = threading.Lock()
        if self.helper is not None:
            self.helper.abandon()
            self.helper = None


# Airflow creates backend instances freely (one per ``_secret`` config lookup, for one), so
# the helper and the cache are shared by every instance using the same credential.
_states: dict[str, _State] = {}
_states_lock = threading.Lock()


def _after_fork_in_child() -> None:
    global _states_lock
    _states_lock = threading.Lock()
    for state in _states.values():
        state.after_fork_in_child()


os.register_at_fork(after_in_child=_after_fork_in_child)


def _is_null(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip().lower() in ("", "null", "none"))


# ``AIRFLOW__SECRETS__BACKEND_KWARG__<NAME>`` delivers every option as a string, so the
# helpers below accept the string forms as well as the JSON types.
def _as_bool(name: str, value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().lower() in ("true", "false"):
        return value.strip().lower() == "true"
    raise ValueError(f"{name} must be true or false, got {value!r}")


def _as_seconds(name: str, value: Any, *, allow_zero: bool) -> float:
    try:
        if isinstance(value, bool):
            raise ValueError
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be a number, got {value!r}") from None
    if number < 0 or (number == 0 and not allow_zero):
        raise ValueError(f"{name} must be {'>=' if allow_zero else '>'} 0, got {value!r}")
    return number


def _as_segment(name: str, value: Any, *, allow_empty: bool = False) -> str:
    if isinstance(value, str) and (_SEGMENT_RE.match(value) or (allow_empty and value == "")):
        return value
    raise ValueError(
        f"{name}={value!r} cannot be used in a 1Password secret reference: "
        "only letters, digits, '-', '_', '.' and space are allowed"
    )


class OnePasswordSecretsBackend(BaseSecretsBackend):
    """
    Retrieve connections, variables and config secrets from a 1Password vault.

    .. code-block:: ini

        [secrets]
        backend = airflow.providers.onepassword.secrets.onepassword.OnePasswordSecretsBackend
        backend_kwargs = {"vault": "Airflow"}

    The service account token is read from the ``OP_SERVICE_ACCOUNT_TOKEN`` environment
    variable.

    Items are named ``<prefix><sep><key>``. With the defaults, connection ``my_db`` is the
    item ``airflow-connections-my_db``, variable ``my_var`` is ``airflow-variables-my_var``
    and config secret ``db_url`` is ``airflow-config-db_url``.

    A connection item holds either a ``value_field`` containing an Airflow connection URI
    or JSON, or the individual fields of a Database-style item (``conn_type`` or ``type``,
    ``server``, ``port``, ``database``, ``username``, ``password``, ``extra``). Variables
    and config secrets are read from ``value_field``.

    A lookup that 1Password cannot answer definitely (authentication failure, timeout,
    rate limit, inaccessible vault, ambiguous item, a connection value that does not parse) raises instead
    of returning ``None``, so Airflow does not fall through to another backend.

    :param vault: Name or ID of the vault to read from.
    :param service_account_token: Service account token. Prefer the environment variable:
        a token set here is visible in ``airflow.cfg`` and ``airflow config get-value``.
    :param connections_prefix: Item-name prefix for connections. ``None`` disables
        connection lookups.
    :param variables_prefix: Item-name prefix for variables. ``None`` disables variable
        lookups.
    :param config_prefix: Item-name prefix for config secrets. ``None`` disables config
        lookups.
    :param sep: Separator between the prefix and the key.
    :param value_field: Label of the field holding the serialized value.
    :param native_connection_fields: Build a connection from individual fields when
        ``value_field`` is absent or blank.
    :param team_vault_template: Vault name for a team in multi-team deployments, for example
        ``"Airflow-{team_name}"``. The team's vault is searched first and ``vault`` second.
        When ``None``, ``team_name`` is ignored and every team reads ``vault``.
    :param require_team_vault: Fail a team's lookup when its vault does not exist or cannot be
        read, rather than reading ``vault`` alone.
    :param cache_ttl_seconds: How long a result, including "not found", is kept in the
        process. ``0`` disables caching.
    :param max_stale_seconds: While 1Password is failing, a cached result no older than this
        beyond its TTL is used instead of an error. ``0`` disables this.
    :param fall_through_on_error: Let Airflow try its other backends when 1Password cannot
        answer, at the risk of a stale copy of the secret being used.
    :param timeout: Seconds to wait for 1Password on each call, including starting the helper
        process and logging in when that is needed.
    """

    def __init__(
        self,
        vault: str,
        service_account_token: str | None = None,
        connections_prefix: str | None = "airflow-connections",
        variables_prefix: str | None = "airflow-variables",
        config_prefix: str | None = "airflow-config",
        sep: str = "-",
        value_field: str = "value",
        native_connection_fields: bool | str = True,
        team_vault_template: str | None = None,
        require_team_vault: bool | str = False,
        cache_ttl_seconds: float | str = 300,
        max_stale_seconds: float | str = 3600,
        fall_through_on_error: bool | str = False,
        timeout: float | str = 30,
    ) -> None:
        super().__init__()
        self.vault = _as_segment("vault", vault)
        self._token = service_account_token or None
        self.connections_prefix = self._prefix("connections_prefix", connections_prefix)
        self.variables_prefix = self._prefix("variables_prefix", variables_prefix)
        self.config_prefix = self._prefix("config_prefix", config_prefix)
        self.sep = _as_segment("sep", sep, allow_empty=True)
        self.value_field = _as_segment("value_field", value_field)
        self.native_connection_fields = _as_bool("native_connection_fields", native_connection_fields)
        self.team_vault_template = None if _is_null(team_vault_template) else team_vault_template
        if self.team_vault_template is not None:
            if "{team_name}" not in self.team_vault_template:
                raise ValueError("team_vault_template must contain {team_name}")
            _as_segment("team_vault_template", self.team_vault_template.replace("{team_name}", "team"))
        self.require_team_vault = _as_bool("require_team_vault", require_team_vault)
        # An id must never reach an item of another kind: with variables_prefix "airflow",
        # variable "config-x" would otherwise be the config item "airflow-config-x".
        stems = {
            name: f"{prefix}{self.sep}".lower()
            for name, prefix in (
                ("connections_prefix", self.connections_prefix),
                ("variables_prefix", self.variables_prefix),
                ("config_prefix", self.config_prefix),
            )
            if prefix is not None
        }
        for name, stem in stems.items():
            for other, other_stem in stems.items():
                if name != other and other_stem.startswith(stem):
                    raise ValueError(
                        f"{name} and {other} overlap: item names starting {stem!r} would be ambiguous"
                    )
        self.cache_ttl_seconds = _as_seconds("cache_ttl_seconds", cache_ttl_seconds, allow_zero=True)
        self.max_stale_seconds = _as_seconds("max_stale_seconds", max_stale_seconds, allow_zero=True)
        self.fall_through_on_error = _as_bool("fall_through_on_error", fall_through_on_error)
        self.timeout = _as_seconds("timeout", timeout, allow_zero=False)

    @staticmethod
    def _prefix(name: str, value: str | None) -> str | None:
        return None if _is_null(value) else _as_segment(name, value)

    def _credential(self) -> _Credential:
        token = self._token or os.environ.get(TOKEN_ENV_VAR)
        if not token:
            raise OnePasswordUnavailableError(
                f"No 1Password service account token: set {TOKEN_ENV_VAR} "
                "or pass service_account_token in backend_kwargs"
            )
        return _Credential(key=hashlib.sha256(token.encode()).hexdigest(), env={TOKEN_ENV_VAR: token})

    def _fetch(
        self, state: _State, credential: _Credential, vault: str, item: str, fields: tuple[str, ...]
    ) -> dict[str, str]:
        deadline = monotonic() + self.timeout  # shared by starting the helper and the request
        references = {f"op://{vault}/{item}/{field}": field for field in fields}
        try:
            if state.helper is None:
                state.helper = _Helper(credential, deadline)
            response = state.helper.request(list(references), deadline)
        except BaseException as e:
            # Including exceptions raised from signal handlers (a task timeout): a reply may
            # still arrive for this request, and the next one must not read it. An error the
            # helper reported as its reply leaves nothing behind, so the helper stays, unless
            # its login expired and only a new helper can log in again.
            in_step = isinstance(e, _HelperError) and e.reported and e.error_type != _AUTH_EXPIRED
            if state.helper is not None and not in_step:
                state.helper.close()
                state.helper = None
            if isinstance(e, Exception) and not isinstance(e, _HelperError):
                # Running out of file descriptors, say. Whatever it was, it was not "the item
                # does not exist", and left as it is Airflow would take it for exactly that.
                detail = str(e) if isinstance(e, OSError) else "unexpected error"
                raise _HelperError(
                    f"{detail} while talking to the 1Password helper process", type(e).__name__
                ) from e
            raise

        found: dict[str, str] = {}
        problems: set[str] = set()
        for reference, result in response.items():
            if "secret" in result:
                found[references[reference]] = result["secret"]
            elif result.get("error") not in _NOT_FOUND:
                problems.add(str(result.get("error")))
        if "vaultNotFound" in problems:
            raise _VaultNotFound(
                f"1Password vault {vault!r} was not found or is not accessible to this service account"
            )
        if problems:
            # For example tooManyItems (two items share the name) or tooManyMatchingFields
            # (a label repeated across sections). Picking one could return the wrong secret.
            raise OnePasswordLookupError(
                f"1Password could not resolve item {item!r} in vault {vault!r} unambiguously: "
                f"{', '.join(sorted(problems))}"
            )
        return found

    def _fresh(self, state: _State, key: _CacheKey) -> dict[str, str] | None:
        cached = state.cache.get(key) if self.cache_ttl_seconds else None
        if cached and monotonic() - cached[0] < self.cache_ttl_seconds:
            return cached[1]
        return None

    def _lookup(self, vault: str, item: str, fields: tuple[str, ...]) -> dict[str, str]:
        credential = self._credential()
        key = (vault.lower(), item.lower(), fields)
        with _states_lock:
            state = _states.setdefault(credential.key, _State())
        # Cache hits do not wait for a request another thread has in flight.
        self._check_vault(state, vault)
        if (found := self._fresh(state, key)) is not None:
            return found
        # One request at a time per process: concurrent first reads of an item share the answer.
        with state.lock:
            self._check_vault(state, vault)
            if (found := self._fresh(state, key)) is not None:
                return found
            now = monotonic()
            if now < state.failing_until and state.last_failure is not None:
                error: OnePasswordError = OnePasswordUnavailableError(state.last_failure)
            else:
                try:
                    found = self._fetch(state, credential, vault, item, fields)
                except _VaultNotFound as e:
                    # Remembered like any other answer; whether it matters is the caller's call.
                    # Nothing cached from this vault may be used once it cannot be read.
                    for unreadable in [k for k in state.cache if k[0] == key[0]]:
                        del state.cache[unreadable]
                    if self.cache_ttl_seconds:
                        state.missing_vaults[key[0]] = monotonic()
                    log.warning("%s", e)
                    raise
                except OnePasswordLookupError as e:
                    # 1Password's latest word on this item replaces what was cached for it.
                    state.cache.pop(key, None)
                    log.error("%s", e)
                    raise
                except _HelperError as e:
                    if e.authentication or e.error_type == _AUTH_EXPIRED:
                        # A token 1Password rejects gives access to nothing, cached or not.
                        state.cache.clear()
                    message = f"1Password lookup failed: {e.error_type}: {e}"
                    # Counted from now, not from before the call: a timeout takes longer than the window.
                    state.failing_until, state.last_failure = monotonic() + _FAIL_FAST_SECONDS, message
                    log.error("%s (item %r, vault %r)", message, item, vault)
                    error = OnePasswordUnavailableError(message)
                else:
                    state.failing_until, state.last_failure = 0.0, None
                    state.missing_vaults.pop(key[0], None)
                    if self.cache_ttl_seconds:
                        keep = self.cache_ttl_seconds + self.max_stale_seconds
                        for old in [k for k, (stored, _) in state.cache.items() if now - stored >= keep]:
                            del state.cache[old]
                        state.cache[key] = (now, found)
                    return found

            cached = state.cache.get(key) if self.cache_ttl_seconds else None
            # Its age is taken now: a call that timed out began up to ``timeout`` seconds ago.
            if cached and monotonic() - cached[0] < self.cache_ttl_seconds + self.max_stale_seconds:
                # During a rate limit or an outage a recent answer beats failing every task.
                # That includes "no such item", which lets Airflow ask its other backends.
                log.warning("1Password is failing; using the expired cached answer for %r", item)
                return cached[1]
            raise error

    def _check_vault(self, state: _State, vault: str) -> None:
        seen = state.missing_vaults.get(vault.lower())
        if seen is not None and monotonic() - seen < self.cache_ttl_seconds:
            raise _VaultNotFound(
                f"1Password vault {vault!r} was not found or is not accessible to this service account"
            )

    def _vaults(self, team_name: str | None) -> list[str]:
        if team_name and self.team_vault_template:
            team_vault = self.team_vault_template.replace("{team_name}", team_name)
            if _SEGMENT_RE.match(team_vault):
                return [team_vault, self.vault]
            log.warning("Team %r does not form a valid 1Password vault name; using %r", team_name, self.vault)
        return [self.vault]

    def _get(
        self, prefix: str | None, key: str, fields: tuple[str, ...], team_name: str | None
    ) -> dict[str, str]:
        if prefix is None or not key:
            return {}
        item = self.build_path(prefix, key, self.sep)
        if not _SEGMENT_RE.match(item):
            log.debug("Not looking up %r in 1Password: it cannot be written as a secret reference", item)
            return {}
        vaults = self._vaults(team_name)
        try:
            for vault in vaults:
                try:
                    found = self._lookup(vault, item, fields)
                except _VaultNotFound:
                    if vault == self.vault or self.require_team_vault:
                        raise
                    continue  # a team without a vault of its own reads the shared one
                if found:
                    return found
        except OnePasswordError as e:
            if self.fall_through_on_error:
                raise OnePasswordFallThrough(str(e)) from e
            raise
        except Exception as e:
            # The last line of defence: Airflow reads any other exception as "not found here"
            # and goes on to its other backends.
            raise self._unusable(
                f"1Password lookup failed: unexpected {type(e).__name__}", OnePasswordUnavailableError
            ) from e
        return {}

    def get_conn_value(self, conn_id: str, team_name: str | None = None) -> str | None:
        """Return the connection as an Airflow URI or JSON string, or ``None`` if 1Password has no such item."""
        fields = [self.value_field]
        if self.native_connection_fields:
            fields += [label for labels in _NATIVE_FIELDS.values() for label in labels]
        found = self._get(self.connections_prefix, conn_id, tuple(dict.fromkeys(fields)), team_name)

        if found.get(self.value_field, "").strip():
            return found[self.value_field]

        conn: dict[str, Any] = {}
        for attribute, labels in _NATIVE_FIELDS.items():
            value = next((found[label] for label in labels if found.get(label, "").strip()), None)
            if value is not None:
                # Surrounding whitespace can be part of a password or of the extra JSON.
                conn[attribute] = value if attribute in ("password", "extra") else value.strip()
        if not conn:
            return None
        if "conn_type" not in conn:
            # The item exists and holds credentials, so it is misconfigured rather than absent.
            # Answering "absent" would let a connection of the same id in another backend take over.
            raise self._unusable(
                f"1Password item for connection {conn_id!r} has no {self.value_field!r} field "
                "and no 'conn_type' or 'type' field"
            )
        conn["conn_type"] = _CONN_TYPE_ALIASES.get(conn["conn_type"].lower(), conn["conn_type"].lower())
        if "port" in conn:
            port = conn.pop("port")
            if port.isascii() and port.isdigit() and 0 < int(port) <= 65535:
                conn["port"] = int(port)
            else:
                log.warning("Ignoring invalid port for connection %r", conn_id)
        return json.dumps(conn)

    def deserialize_connection(self, conn_id: str, value: str):
        """Turn the stored value into a connection, failing the lookup if it cannot be parsed."""
        try:
            return super().deserialize_connection(conn_id=conn_id, value=value)
        except (ImportError, RuntimeError):
            raise  # Airflow itself is not usable here; not a problem with the item
        except Exception as e:
            # The parser's message can quote the secret, so only the error type is reported.
            failure = type(e).__name__
        # Raised outside the handler, so the parser's exception is not attached as context.
        raise self._unusable(
            f"1Password item for connection {conn_id!r} is not a valid Airflow connection "
            f"URI or JSON ({failure})"
        )

    def _unusable(self, message: str, error: type[OnePasswordError] = OnePasswordLookupError) -> Exception:
        log.error("%s", message)
        if self.fall_through_on_error:
            return OnePasswordFallThrough(message)
        return error(message)

    def get_variable(self, key: str, team_name: str | None = None) -> str | None:
        """Return the variable's value, or ``None`` if 1Password has no such item."""
        return self._get(self.variables_prefix, key, (self.value_field,), team_name).get(self.value_field)

    def get_config(self, key: str) -> str | None:
        """Return the config secret named ``key``, or ``None`` if 1Password has no such item."""
        return self._get(self.config_prefix, key, (self.value_field,), None).get(self.value_field)
