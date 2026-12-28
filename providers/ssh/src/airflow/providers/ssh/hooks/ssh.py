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
"""Hook for SSH connections."""

from __future__ import annotations

import os
import selectors
import warnings
from base64 import decodebytes
from collections.abc import Sequence
from functools import cached_property
from io import StringIO
from typing import Any

import paramiko
from paramiko.config import SSH_PORT
from tenacity import Retrying, stop_after_attempt, wait_fixed, wait_random

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.connection import get_async_connection, get_async_extra_dejson
from airflow.providers.common.compat.sdk import AirflowException, BaseHook
from airflow.providers.ssh.tunnel import AsyncSSHTunnel, SSHTunnel
from airflow.utils.platform import getuser

try:
    from airflow.sdk.definitions._internal.types import NOTSET, ArgNotSet
except ImportError:
    from airflow.utils.types import NOTSET, ArgNotSet  # type: ignore[attr-defined,no-redef]
try:
    from airflow.sdk.definitions._internal.types import is_arg_set
except ImportError:

    def is_arg_set(value):  # type: ignore[misc,no-redef]
        return value is not NOTSET


CMD_TIMEOUT = 10

_HostKeyConstructor = type[paramiko.RSAKey] | type[paramiko.ECDSAKey] | type[paramiko.Ed25519Key]
_SUPPORTED_HOST_KEY_TYPES = (
    "ssh-rsa",
    "ssh-ecdsa",
    "ecdsa-sha2-nistp256",
    "ecdsa-sha2-nistp384",
    "ecdsa-sha2-nistp521",
    "ssh-ed25519",
)


class SSHHook(BaseHook):
    """
    Execute remote commands with Paramiko.

    .. seealso:: https://github.com/paramiko/paramiko

    This hook also lets you create ssh tunnel and serve as basis for SFTP file transfer.

    :param ssh_conn_id: :ref:`ssh connection id<howto/connection:ssh>` from airflow
        Connections from where all the required parameters can be fetched like
        username, password or key_file, though priority is given to the
        params passed during init.
    :param remote_host: remote host to connect
    :param username: username to connect to the remote_host
    :param password: password of the username to connect to the remote_host
    :param key_file: path to key file to use to connect to the remote_host
    :param port: port of remote host to connect (Default is paramiko SSH_PORT)
    :param conn_timeout: timeout (in seconds) for the attempt to connect to the remote_host.
        The default is 10 seconds. If provided, it will replace the `conn_timeout` which was
        predefined in the connection of `ssh_conn_id`.
    :param cmd_timeout: timeout (in seconds) for executing the command. The default is 10 seconds.
        Nullable, `None` means no timeout. If provided, it will replace the `cmd_timeout`
        which was predefined in the connection of `ssh_conn_id`.
    :param keepalive_interval: send a keepalive packet to remote host every
        keepalive_interval seconds
    :param banner_timeout: timeout to wait for banner from the server in seconds
    :param disabled_algorithms: dictionary mapping algorithm type to an
        iterable of algorithm identifiers, which will be disabled for the
        lifetime of the transport
    :param ciphers: list of ciphers to use in order of preference
    :param auth_timeout: timeout (in seconds) for the attempt to authenticate with the remote_host
    :param no_host_key_check: Set to ``True`` to skip host key verification. Overrides the
        connection's ``no_host_key_check`` extra. Defaults to ``None``, meaning the value is
        taken from the connection, or ``False`` when the connection does not set it.
    :param conn_retry_attempts: number of times to attempt the initial SSH connection before
        giving up (default 3). Raising this helps when many tasks target the same SSH server at
        once and some connections are transiently refused (e.g. ``sshd`` ``MaxStartups`` throttling).
    """

    # List of classes to try loading private keys as, ordered (roughly) by most common to least common.
    # DSA/DSS keys are not supported (removed in paramiko 4.0).
    _pkey_loaders: Sequence[type[paramiko.PKey]] = (
        paramiko.RSAKey,
        paramiko.ECDSAKey,
        paramiko.Ed25519Key,
    )

    _host_key_mappings: dict[str, _HostKeyConstructor] = {
        "ssh-rsa": paramiko.RSAKey,
        "ssh-ecdsa": paramiko.ECDSAKey,
        "ecdsa-sha2-nistp256": paramiko.ECDSAKey,
        "ecdsa-sha2-nistp384": paramiko.ECDSAKey,
        "ecdsa-sha2-nistp521": paramiko.ECDSAKey,
        "ssh-ed25519": paramiko.Ed25519Key,
    }

    conn_name_attr = "ssh_conn_id"
    default_conn_name = "ssh_default"
    conn_type = "ssh"
    hook_name = "SSH"

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom UI field behaviour for SSH connection."""
        return {
            "hidden_fields": ["schema"],
            "relabeling": {
                "login": "Username",
            },
        }

    def __init__(
        self,
        ssh_conn_id: str | None = None,
        remote_host: str = "",
        username: str | None = None,
        password: str | None = None,
        key_file: str | None = None,
        port: int | None = None,
        conn_timeout: int | None = None,
        cmd_timeout: float | ArgNotSet | None = NOTSET,
        keepalive_interval: int = 30,
        banner_timeout: float = 30.0,
        disabled_algorithms: dict | None = None,
        ciphers: list[str] | None = None,
        auth_timeout: int | None = None,
        host_proxy_cmd: str | None = None,
        conn_retry_attempts: int = 3,
        no_host_key_check: bool | None = None,
    ) -> None:
        super().__init__()
        self.ssh_conn_id = ssh_conn_id
        self.conn_retry_attempts = max(1, conn_retry_attempts)
        self.remote_host = remote_host
        self.username = username
        self.password = password
        self.key_file = key_file
        self.pkey = None
        self.port = port
        self.conn_timeout = conn_timeout
        self.cmd_timeout = cmd_timeout
        self.keepalive_interval = keepalive_interval
        self.banner_timeout = banner_timeout
        self.disabled_algorithms = disabled_algorithms
        self.ciphers = ciphers
        self.host_proxy_cmd = host_proxy_cmd
        self.auth_timeout = auth_timeout

        # Default values, overridable from Connection
        self.compress = True
        self.no_host_key_check = False
        self.allow_host_key_change = False
        self.host_key = None
        self.look_for_keys = True

        # Captured before parsing the connection extras, which rebind the `no_host_key_check`
        # name below. Without a separate binding the caller's value is silently discarded
        # whenever the connection has extras that do not mention host key checking.
        constructor_no_host_key_check = no_host_key_check

        # Parsing a `host_key` extra forces `self.no_host_key_check` to False, so what the
        # connection actually asked for is kept here and re-applied once parsing is done.
        extra_no_host_key_check: bool | None = None

        # Placeholder for future cached connection
        self.client: paramiko.SSHClient | None = None

        # Use connection to override defaults
        if self.ssh_conn_id is not None:
            conn = self.get_connection(self.ssh_conn_id)
            if self.username is None:
                self.username = conn.login
            if self.password is None:
                self.password = conn.password
            if not self.remote_host:
                if conn.host:
                    self.remote_host = conn.host
            if self.port is None:
                self.port = conn.port

            if conn.extra is not None:
                extra_options = conn.extra_dejson
                if "key_file" in extra_options and self.key_file is None:
                    self.key_file = extra_options.get("key_file")

                private_key = extra_options.get("private_key")
                private_key_passphrase = extra_options.get("private_key_passphrase")
                if private_key:
                    self.pkey = self._pkey_from_private_key(private_key, passphrase=private_key_passphrase)

                if "conn_timeout" in extra_options and self.conn_timeout is None:
                    self.conn_timeout = int(extra_options["conn_timeout"])

                if "cmd_timeout" in extra_options and self.cmd_timeout is NOTSET:
                    if extra_options["cmd_timeout"]:
                        self.cmd_timeout = float(extra_options["cmd_timeout"])
                    else:
                        self.cmd_timeout = None

                if "compress" in extra_options and str(extra_options["compress"]).lower() == "false":
                    self.compress = False

                host_key = extra_options.get("host_key")
                no_host_key_check = extra_options.get("no_host_key_check")

                if no_host_key_check is None and "ignore_hostkey_verification" in extra_options:
                    warnings.warn(
                        "The `ignore_hostkey_verification` connection extra is deprecated; "
                        "use `no_host_key_check` instead.",
                        AirflowProviderDeprecationWarning,
                        stacklevel=2,
                    )
                    no_host_key_check = extra_options["ignore_hostkey_verification"]

                if no_host_key_check is not None:
                    extra_no_host_key_check = str(no_host_key_check).lower() == "true"
                    self.no_host_key_check = extra_no_host_key_check

                if (
                    "allow_host_key_change" in extra_options
                    and str(extra_options["allow_host_key_change"]).lower() == "true"
                ):
                    self.allow_host_key_change = True

                if (
                    "look_for_keys" in extra_options
                    and str(extra_options["look_for_keys"]).lower() == "false"
                ):
                    self.look_for_keys = False

                if "disabled_algorithms" in extra_options:
                    self.disabled_algorithms = extra_options.get("disabled_algorithms")

                if "ciphers" in extra_options:
                    self.ciphers = extra_options.get("ciphers")

                if host_key is not None:
                    host_key = host_key.strip()
                    host_key_parts = host_key.split()
                    key_constructor: _HostKeyConstructor = paramiko.RSAKey
                    if len(host_key_parts) >= 2:
                        key_type, host_key = host_key_parts[:2]
                        if key_type == "ssh-dss":
                            raise ValueError(
                                "DSA/DSS host keys are not supported. Paramiko 4.0 removed DSS support; "
                                "use an RSA, ECDSA, or Ed25519 host key and update the connection `host_key`."
                            )
                        key_constructor_for_type = self._host_key_mappings.get(key_type)
                        if key_constructor_for_type is None:
                            raise ValueError(
                                f"Unsupported SSH host key algorithm {key_type!r}. "
                                f"Supported types are: {', '.join(_SUPPORTED_HOST_KEY_TYPES)}."
                            )
                        key_constructor = key_constructor_for_type
                    elif host_key in self._host_key_mappings or host_key == "ssh-dss":
                        raise ValueError(f"SSH host key {host_key!r} is missing key data.")
                    decoded_host_key = decodebytes(host_key.encode("utf-8"))
                    self.host_key = key_constructor(data=decoded_host_key)
                    self.no_host_key_check = False

        # An explicit constructor argument wins over the connection extra and the default.
        # Without this there is no way to opt out of host key verification when the hook is
        # built directly rather than from a Connection.
        if constructor_no_host_key_check is not None:
            self.no_host_key_check = constructor_no_host_key_check
        elif extra_no_host_key_check is not None:
            self.no_host_key_check = extra_no_host_key_check

        # Validated on the effective value rather than on the extras alone, so that an explicit
        # constructor argument can resolve a connection that sets both `host_key` and
        # `no_host_key_check`, and so that skipping the check while a host key is configured is
        # rejected whichever source asked for it.
        if self.host_key is not None and self.no_host_key_check:
            raise ValueError("Must check host key when provided")

        if self.cmd_timeout is NOTSET:
            self.cmd_timeout = CMD_TIMEOUT

        if self.pkey and self.key_file:
            raise AirflowException(
                "Params key_file and private_key both provided.  Must provide no more than one."
            )

        if not self.remote_host:
            raise AirflowException("Missing required param: remote_host")

        # Auto detecting username values from system
        if not self.username:
            self.log.debug(
                "username to ssh to host: %s is not specified for connection id"
                " %s. Using system's default provided by getpass.getuser()",
                self.remote_host,
                self.ssh_conn_id,
            )
            self.username = getuser()

        user_ssh_config_filename = os.path.expanduser("~/.ssh/config")
        if os.path.isfile(user_ssh_config_filename):
            ssh_conf = paramiko.SSHConfig()
            with open(user_ssh_config_filename) as config_fd:
                ssh_conf.parse(config_fd)
            host_info = ssh_conf.lookup(self.remote_host)
            if host_info and host_info.get("proxycommand") and not self.host_proxy_cmd:
                self.host_proxy_cmd = host_info["proxycommand"]

            if not (self.password or self.key_file):
                if host_info and host_info.get("identityfile"):
                    self.key_file = host_info["identityfile"][0]

        self.port = self.port or SSH_PORT

    @cached_property
    def host_proxy(self) -> paramiko.ProxyCommand | None:
        cmd = self.host_proxy_cmd
        return paramiko.ProxyCommand(cmd) if cmd else None

    def get_conn(self) -> paramiko.SSHClient:
        """Establish an SSH connection to the remote host."""
        if self.client:
            transport = self.client.get_transport()
            if transport and transport.is_active():
                # Return the existing connection
                return self.client

        self.log.debug("Creating SSH client for conn_id: %s", self.ssh_conn_id)
        client = paramiko.SSHClient()

        if self.allow_host_key_change:
            self.log.warning(
                "Remote Identification Change is not verified. "
                "This won't protect against Man-In-The-Middle attacks"
            )
            # to avoid BadHostKeyException, skip loading host keys
            client.set_missing_host_key_policy(paramiko.MissingHostKeyPolicy)
        else:
            client.load_system_host_keys()

        if self.no_host_key_check:
            self.log.warning("No Host Key Verification. This won't protect against Man-In-The-Middle attacks")
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())  # nosec B507
            # to avoid BadHostKeyException, skip loading and saving host keys
            known_hosts = os.path.expanduser("~/.ssh/known_hosts")
            if not self.allow_host_key_change and os.path.isfile(known_hosts):
                client.load_host_keys(known_hosts)

        elif self.host_key is not None:
            # Get host key from connection extra if it not set or None then we fallback to system host keys
            client_host_keys = client.get_host_keys()
            if self.port == SSH_PORT:
                client_host_keys.add(self.remote_host, self.host_key.get_name(), self.host_key)
            else:
                client_host_keys.add(
                    f"[{self.remote_host}]:{self.port}", self.host_key.get_name(), self.host_key
                )

        connect_kwargs: dict[str, Any] = {
            "hostname": self.remote_host,
            "username": self.username,
            "timeout": self.conn_timeout,
            "compress": self.compress,
            "port": self.port,
            "look_for_keys": self.look_for_keys,
            "banner_timeout": self.banner_timeout,
            "auth_timeout": self.auth_timeout,
        }

        if self.password:
            password = self.password.strip()
            connect_kwargs.update(password=password)

        if self.pkey:
            connect_kwargs.update(pkey=self.pkey)

        if self.key_file:
            connect_kwargs.update(key_filename=self.key_file)

        if self.disabled_algorithms:
            connect_kwargs.update(disabled_algorithms=self.disabled_algorithms)

        def log_before_sleep(retry_state):
            return self.log.info(
                "Failed to connect. Sleeping before retry attempt %d", retry_state.attempt_number
            )

        for attempt in Retrying(
            reraise=True,
            wait=wait_fixed(3) + wait_random(0, 2),
            stop=stop_after_attempt(self.conn_retry_attempts),
            before_sleep=log_before_sleep,
        ):
            host_proxy = self.host_proxy
            with attempt:
                try:
                    client.connect(sock=host_proxy, **connect_kwargs)
                except BaseException:
                    client.close()
                    # Closing the client ends its proxy command, so the next attempt needs a new one.
                    self.__dict__.pop("host_proxy", None)
                    raise

        if self.keepalive_interval:
            # MyPy check ignored because "paramiko" isn't well-typed. The `client.get_transport()` returns
            # type "Transport | None" and item "None" has no attribute "set_keepalive".
            client.get_transport().set_keepalive(self.keepalive_interval)  # type: ignore[union-attr]

        if self.ciphers:
            # MyPy check ignored because "paramiko" isn't well-typed. The `client.get_transport()` returns
            # type "Transport | None" and item "None" has no method `get_security_options`".
            client.get_transport().get_security_options().ciphers = self.ciphers  # type: ignore[union-attr]

        self.client = client
        return client

    def get_tunnel(
        self, remote_port: int, remote_host: str = "localhost", local_port: int | None = None
    ) -> SSHTunnel:
        """
        Create a local port-forwarding tunnel through the SSH connection.

        This is conceptually similar to ``ssh -L <LOCAL_PORT>:<remote_host>:<REMOTE_PORT>``.

        The returned ``SSHTunnel`` should be used as a context manager::

            with hook.get_tunnel(remote_port=5432) as tunnel:
                connect_to("localhost", tunnel.local_bind_port)

        The ``.start()`` / ``.stop()`` methods still work but are deprecated.

        .. versionchanged:: 4.4.0
            Returns ``SSHTunnel`` instead of ``sshtunnel.SSHTunnelForwarder``.
            The tunnel now reuses the hook's SSH connection (``get_conn()``)
            instead of establishing a separate one.

        :param remote_port: The remote port to create a tunnel to
        :param remote_host: The remote host to create a tunnel to (default localhost)
        :param local_port: The local port to attach the tunnel to (None for ephemeral)
        :return: SSHTunnel instance
        """
        ssh_client = self.get_conn()
        return SSHTunnel(
            ssh_client=ssh_client,
            remote_host=remote_host,
            remote_port=remote_port,
            local_port=local_port,
            logger=self.log,
        )

    def _pkey_from_private_key(self, private_key: str, passphrase: str | None = None) -> paramiko.PKey:
        """
        Create an appropriate Paramiko key for a given private key.

        :param private_key: string containing private key
        :return: ``paramiko.PKey`` appropriate for given key
        :raises AirflowException: if key cannot be read
        """
        if len(private_key.splitlines()) < 2:
            raise AirflowException("Key must have BEGIN and END header/footer on separate lines.")

        for pkey_class in self._pkey_loaders:
            try:
                key = pkey_class.from_private_key(StringIO(private_key), password=passphrase)
                # Test it actually works. If Paramiko loads an openssh generated key, sometimes it will
                # happily load it as the wrong type, only to fail when actually used.
                if key.get_name() == "ssh-rsa":
                    key.sign_ssh_data(b"", algorithm="rsa-sha2-512")
                else:
                    key.sign_ssh_data(b"")
                return key
            except (paramiko.ssh_exception.SSHException, ValueError):
                continue
        raise AirflowException(
            "Private key provided cannot be read by paramiko. "
            "Ensure key provided is valid for one of the following "
            "key formats: RSA, ECDSA, or Ed25519."
        )

    def exec_ssh_client_command(
        self,
        ssh_client: paramiko.SSHClient,
        command: str,
        get_pty: bool,
        environment: dict | None,
        timeout: float | ArgNotSet | None = NOTSET,
    ) -> tuple[int, bytes, bytes]:
        self.log.info("Running command: %s", command)

        cmd_timeout: float | None
        if is_arg_set(timeout):
            cmd_timeout = timeout
        elif is_arg_set(self.cmd_timeout):
            cmd_timeout = self.cmd_timeout
        else:
            cmd_timeout = CMD_TIMEOUT
        del timeout  # Too easy to confuse with "timedout" below.

        # set timeout taken as params
        stdin, stdout, stderr = ssh_client.exec_command(
            command=command,
            get_pty=get_pty,
            timeout=cmd_timeout,
            environment=environment,
        )
        # get channels
        channel = stdout.channel

        # closing stdin
        stdin.close()
        channel.shutdown_write()

        agg_stdout = b""
        agg_stderr = b""

        # capture any initial output in case channel is closed already
        stdout_buffer_length = len(stdout.channel.in_buffer)

        if stdout_buffer_length > 0:
            agg_stdout += stdout.channel.recv(stdout_buffer_length)

        timedout = False

        # select.select() rejects descriptors numbered FD_SETSIZE (1024) or above, which a task
        # process can reach; DefaultSelector uses epoll/kqueue/poll where available.
        with selectors.DefaultSelector() as selector:
            selector.register(channel, selectors.EVENT_READ, data=channel)

            # read from both stdout and stderr
            while not channel.closed or channel.recv_ready() or channel.recv_stderr_ready():
                events = selector.select(cmd_timeout)
                if cmd_timeout is not None:
                    timedout = not events
                for key, _ in events:
                    recv = key.data
                    if recv.recv_ready():
                        output = stdout.channel.recv(len(recv.in_buffer))
                        agg_stdout += output
                        for line in output.decode("utf-8", "replace").strip("\n").splitlines():
                            self.log.info(line)
                    if recv.recv_stderr_ready():
                        output = stderr.channel.recv_stderr(len(recv.in_stderr_buffer))
                        agg_stderr += output
                        for line in output.decode("utf-8", "replace").strip("\n").splitlines():
                            self.log.warning(line)
                if (
                    stdout.channel.exit_status_ready()
                    and not stderr.channel.recv_stderr_ready()
                    and not stdout.channel.recv_ready()
                ) or timedout:
                    stdout.channel.shutdown_read()
                    try:
                        stdout.channel.close()
                    except Exception:
                        # there is a race that when shutdown_read has been called and when
                        # you try to close the connection, the socket is already closed
                        # We should ignore such errors (but we should log them with warning)
                        self.log.warning("Ignoring exception on close", exc_info=True)
                    break

        stdout.close()
        stderr.close()

        if timedout:
            raise AirflowException("SSH command timed out")

        exit_status = stdout.channel.recv_exit_status()

        return exit_status, agg_stdout, agg_stderr

    def test_connection(self) -> tuple[bool, str]:
        """Test the ssh connection by execute remote bash commands."""
        try:
            with self.get_conn() as conn:
                conn.exec_command("pwd")
            return True, "Connection successfully tested"
        except Exception as e:
            return False, str(e)


class SSHHookAsync(BaseHook):
    """
    Asynchronous SSH hook using asyncssh for use in triggers.

    This hook provides async SSH connectivity for deferrable operators
    and their triggers.

    :param ssh_conn_id: SSH connection ID from Airflow Connections
    :param host: hostname of the SSH server (overrides connection)
    :param port: port of the SSH server (overrides connection)
    :param username: username for authentication (overrides connection)
    :param password: password for authentication (overrides connection)
    :param known_hosts: path to known_hosts file. Defaults to ``~/.ssh/known_hosts``.
    :param key_file: path to private key file for authentication
    :param passphrase: passphrase for the private key
    :param private_key: private key content as string
    """

    conn_name_attr = "ssh_conn_id"
    default_conn_name = "ssh_default"
    conn_type = "ssh"
    hook_name = "SSH"
    default_known_hosts = "~/.ssh/known_hosts"

    def __init__(
        self,
        ssh_conn_id: str = default_conn_name,
        host: str | None = None,
        port: int | None = None,
        username: str | None = None,
        password: str | None = None,
        known_hosts: str = default_known_hosts,
        key_file: str = "",
        passphrase: str = "",
        private_key: str = "",
        keepalive_interval: int = 30,
    ) -> None:
        super().__init__()
        self.ssh_conn_id = ssh_conn_id
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.known_hosts: bytes | str = os.path.expanduser(known_hosts)
        self.key_file = key_file
        self.passphrase = passphrase
        self.private_key = private_key
        self.keepalive_interval = keepalive_interval
        # Default value, overridable from Connection, as on SSHHook
        self.compress = True

    def _parse_extras(self, conn: Any, extra_options: dict[str, Any]) -> None:
        """
        Parse the connection's extra fields into instance fields.

        :param conn: the connection, for its host
        :param extra_options: the connection's extra, already read without a synchronous SDK call
        """
        if "key_file" in extra_options and self.key_file == "":
            self.key_file = extra_options["key_file"]
        if "known_hosts" in extra_options:
            expanded_default = os.path.expanduser(self.default_known_hosts)
            if self.known_hosts == expanded_default:
                self.known_hosts = extra_options["known_hosts"]
        if "passphrase" in extra_options or "private_key_passphrase" in extra_options:
            self.passphrase = extra_options.get("passphrase") or extra_options.get(
                "private_key_passphrase", ""
            )
        if "private_key" in extra_options:
            self.private_key = extra_options["private_key"]
        if "compress" in extra_options and str(extra_options["compress"]).lower() == "false":
            self.compress = False

        host_key = extra_options.get("host_key")
        nhkc_raw = extra_options.get("no_host_key_check")
        if nhkc_raw is None and "ignore_hostkey_verification" in extra_options:
            warnings.warn(
                "The `ignore_hostkey_verification` connection extra is deprecated; "
                "use `no_host_key_check` instead.",
                AirflowProviderDeprecationWarning,
                stacklevel=2,
            )
            nhkc_raw = extra_options["ignore_hostkey_verification"]
        no_host_key_check = str(nhkc_raw).lower() == "true" if nhkc_raw is not None else False

        if host_key is not None and no_host_key_check:
            raise ValueError("Host key check was skipped, but `host_key` value was given")

        if no_host_key_check:
            self.log.warning("No Host Key Verification. This won't protect against Man-In-The-Middle attacks")
            self.known_hosts = "none"
        elif host_key is not None:
            host_key = host_key.strip()
            host_key_parts = host_key.split()
            if host_key_parts and host_key_parts[0] == "ssh-dss":
                raise ValueError(
                    "DSA/DSS host keys are not supported. Paramiko 4.0 removed DSS support; "
                    "use an RSA, ECDSA, or Ed25519 host key and update the connection `host_key`."
                )
            if len(host_key_parts) >= 2:
                host_key = " ".join(host_key_parts[:2])
            else:
                # A bare key is RSA, as on the sync hook; asyncssh needs the type spelled out.
                host_key = f"ssh-rsa {host_key}"
            self.known_hosts = f"{self.host or conn.host} {host_key}".encode()

    def _should_use_known_hosts(self) -> bool:
        """Leave a missing default file unset so AsyncSSH reports an untrusted host."""
        if self.known_hosts == os.path.expanduser(self.default_known_hosts):
            return os.path.isfile(self.known_hosts)
        return True

    async def _get_conn(self):
        """
        Asynchronously connect to the SSH server.

        Returns an asyncssh SSHClientConnection that can be used to run commands.
        """
        import asyncssh

        conn = await get_async_connection(self.ssh_conn_id)
        if conn.extra is not None:
            # extra_dejson masks the secrets with a synchronous SDK call, which raises
            # DeadlockImminentError in an async task; read the extra asynchronously.
            self._parse_extras(conn, await get_async_extra_dejson(conn))

        def _get_value(self_val, conn_val, default=None):
            if self_val is not None:
                return self_val
            if conn_val is not None:
                return conn_val
            return default

        conn_config: dict = {
            "host": _get_value(self.host, conn.host),
            "port": _get_value(self.port, conn.port, SSH_PORT),
            "username": _get_value(self.username, conn.login),
            "password": _get_value(self.password, conn.password),
            # asyncssh offers "none" first by default; offer zlib first, as paramiko does for SSHHook.
            "compression_algs": ["zlib@openssh.com", "zlib", "none"] if self.compress else ["none"],
        }
        if self.key_file:
            conn_config["client_keys"] = self.key_file
        if self.known_hosts:
            if isinstance(self.known_hosts, str) and self.known_hosts.lower() == "none":
                conn_config["known_hosts"] = None
            elif self._should_use_known_hosts():
                conn_config["known_hosts"] = self.known_hosts
        if self.private_key:
            _private_key = asyncssh.import_private_key(self.private_key, self.passphrase)
            conn_config["client_keys"] = [_private_key]
        if self.passphrase:
            conn_config["passphrase"] = self.passphrase
        if self.keepalive_interval:
            # The trigger holds one connection for the whole job; a keepalive stops idle
            # NAT/firewall timeouts from silently dropping it between long poll intervals.
            conn_config["keepalive_interval"] = self.keepalive_interval

        ssh_client_conn = await asyncssh.connect(**conn_config)
        return ssh_client_conn

    async def get_conn(self):
        """
        Open an asyncssh connection that can be reused for multiple commands.

        Unlike :meth:`run_command`, the returned connection is **not** closed
        automatically; the caller owns its lifecycle (e.g.
        ``async with await hook.get_conn() as conn: ...`` or an explicit
        ``conn.close()``). Reusing one connection avoids a new TCP/SSH handshake
        per command, which matters when many tasks poll the same SSH server.
        """
        return await self._get_conn()

    async def run_command(self, command: str, timeout: float | None = None) -> tuple[int, str, str]:
        """
        Execute a command on the remote host asynchronously.

        :param command: The command to execute
        :param timeout: Optional timeout in seconds
        :return: Tuple of (exit_code, stdout, stderr)
        """
        async with await self._get_conn() as ssh_conn:
            result = await ssh_conn.run(command, timeout=timeout, check=False)
            return result.exit_status or 0, result.stdout or "", result.stderr or ""

    async def get_tunnel(
        self, remote_port: int, remote_host: str = "localhost", local_port: int | None = None
    ) -> AsyncSSHTunnel:
        """
        Create an async local port-forwarding tunnel through the SSH connection.

        Usage::

            async with await hook.get_tunnel(remote_port=5432) as tunnel:
                connect_to("localhost", tunnel.local_bind_port)

        :param remote_port: The remote port to create a tunnel to
        :param remote_host: The remote host to create a tunnel to (default localhost)
        :param local_port: The local port to attach the tunnel to (None for ephemeral)
        :return: AsyncSSHTunnel instance
        """
        ssh_conn = await self._get_conn()
        return AsyncSSHTunnel(
            ssh_conn=ssh_conn,
            remote_host=remote_host,
            remote_port=remote_port,
            local_port=local_port,
        )

    async def run_command_output(self, command: str, timeout: float | None = None) -> str:
        """
        Execute a command and return stdout.

        :param command: The command to execute
        :param timeout: Optional timeout in seconds
        :return: stdout as string
        """
        _, stdout, _ = await self.run_command(command, timeout=timeout)
        return stdout
