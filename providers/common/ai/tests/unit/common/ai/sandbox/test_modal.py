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

import builtins
import importlib
import inspect
import json
import logging
import re
import subprocess
import sys
import threading

import pytest
import time_machine

import airflow.providers.common.ai.sandbox as sandbox_package
from airflow.models import Connection
from airflow.providers.common.ai.sandbox.base import (
    EXPIRES_AT_TAG,
    HOLDER_TAG,
    NETWORK_TAG,
    OWNER_TAG,
    SandboxError,
    SandboxSpec,
    SandboxTerminalError,
    decode_network_policy,
)
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

from unit.common.ai.sandbox.fake_modal import (
    FakeImage,
    FakeProcess,
    FileInfo,
    build_fake_modal,
)

if sys.version_info >= (3, 14):
    from annotationlib import Format

_BOUND_TO_MODAL = (
    "airflow.providers.common.ai.sandbox.modal",
    "airflow.providers.modal.hooks.modal",
)


@pytest.fixture
def modal_module(monkeypatch):
    """
    Install the fake ``modal`` and hand back a freshly imported backend module bound to it.

    The backend imports ``modal`` at module scope, so the import has to happen while the
    fake is in ``sys.modules``. Re-importing also keeps the tests honest about not sharing
    state, and lets the suite run whether or not the real SDK is installed.
    """
    # The backend needs the Modal provider, which needs Airflow 3; the Airflow 2 compatibility
    # job removes it. Its exceptions module is checked rather than the hook, which would
    # import the real SDK this suite replaces.
    pytest.importorskip("airflow.providers.modal.exceptions")
    fake = build_fake_modal()
    monkeypatch.setitem(sys.modules, "modal", fake)
    monkeypatch.setitem(sys.modules, "modal.exception", fake.exception)
    # ModalHook binds ``modal`` at import too, and the backend builds its clients through it.
    for name in _BOUND_TO_MODAL:
        monkeypatch.delitem(sys.modules, name, raising=False)
    # Re-importing the hook also rebinds it on its package, which sys.modules restoration does
    # not undo; left in place, the Modal provider's own tests, which patch targets by their
    # dotted path under that package, would patch this fake-bound copy on Python 3.10.
    monkeypatch.delattr(importlib.import_module("airflow.providers.modal.hooks"), "modal", raising=False)
    import airflow.providers.common.ai.sandbox.modal as backend_module

    yield fake, backend_module
    # The next test re-imports from scratch, so nothing here should linger.
    for name in _BOUND_TO_MODAL:
        sys.modules.pop(name, None)


@pytest.fixture
def fake(modal_module):
    return modal_module[0]


@pytest.fixture
def backend_class(modal_module):
    return modal_module[1].ModalSandboxBackend


@pytest.fixture
def backend(backend_class):
    return backend_class(app_name="test-app", sandbox_timeout=600, idle_timeout=60)


def _created(backend, fake, spec=None):
    """Create one sandbox and return ``(handle, fake_sandbox)``."""
    handle = backend.create(spec=spec)
    return handle, fake.Sandbox.by_id[handle]


class TestVendorContract:
    """
    Guards the calls the fake cannot: the fake accepts any argument, by design.

    Skipped where the extra is not installed, which is most CI jobs, so this is a
    tripwire for a Modal release that renames something rather than a gate.
    """

    @pytest.fixture
    def real_modal(self):
        return pytest.importorskip("modal", reason="needs the 'modal' extra")

    def test_create_accepts_every_argument_the_backend_passes(self, real_modal):
        if sys.version_info >= (3, 14):
            # Modal's Sandbox.list shadows the built-in list used in create's annotations.
            parameters = inspect.signature(
                real_modal.Sandbox.create, annotation_format=Format.STRING
            ).parameters
        else:
            parameters = inspect.signature(real_modal.Sandbox.create).parameters
        # The command goes in as positional arguments.
        assert any(p.kind is inspect.Parameter.VAR_POSITIONAL for p in parameters.values())
        for name in (
            "app",
            "image",
            "name",
            "tags",
            "timeout",
            "idle_timeout",
            "workdir",
            "env",
            "cpu",
            "memory",
            "gpu",
            "region",
            "cloud",
            "block_network",
            "outbound_domain_allowlist",
            "outbound_cidr_allowlist",
        ):
            assert name in parameters, f"Sandbox.create no longer takes {name!r}"

    def test_the_calls_behind_the_tools_still_exist(self, real_modal):
        # Not imported: the private module path changed in modal 1.6.2.
        _SandboxFilesystem = inspect.signature(real_modal.Sandbox.filesystem.fget).return_annotation

        assert list(inspect.signature(_SandboxFilesystem.write_bytes).parameters)[1:3] == [
            "data",
            "remote_path",
        ], "write_bytes takes data first; swapping them type-checks and corrupts every write"
        for name in ("read_bytes", "list_files", "stat"):
            assert hasattr(_SandboxFilesystem, name)
        assert "timeout" in inspect.signature(real_modal.Sandbox.exec).parameters
        assert hasattr(real_modal.Sandbox, "from_id")
        # Attaching keeps its ownership rules in tags, so both directions have to exist,
        # and set_tags has to take the whole set: releasing a claim is a rewrite without
        # the holder key, which a merging API would never clear.
        assert hasattr(real_modal.Sandbox, "get_tags")
        assert list(inspect.signature(real_modal.Sandbox.set_tags).parameters)[:2] == ["self", "tags"]

    def test_the_exception_hierarchy_the_classifier_relies_on_holds(self, real_modal):
        exception = real_modal.exception
        assert issubclass(exception.ConflictError, exception.InvalidError)
        assert issubclass(exception.SandboxTimeoutError, exception.TimeoutError)
        assert issubclass(exception.ExecTimeoutError, exception.TimeoutError)
        assert not issubclass(exception.SandboxFilesystemNotFoundError, exception.NotFoundError), (
            "a missing file must not be classified as a missing sandbox"
        )
        assert not issubclass(exception.PermissionDeniedError, exception.AuthError)


class TestOptionalExtra:
    """The module has to be importable without ``modal`` installed, not merely unusable."""

    @staticmethod
    def _block_import(monkeypatch, blocked="modal"):
        """Make importing ``blocked`` fail the way a missing extra does."""
        for name in list(sys.modules):
            if name == blocked or name.startswith(f"{blocked}."):
                monkeypatch.delitem(sys.modules, name, raising=False)
        for name in _BOUND_TO_MODAL:
            monkeypatch.delitem(sys.modules, name, raising=False)
        real_import = builtins.__import__

        def guarded(name, *args, **kwargs):
            if name == blocked or name.startswith(f"{blocked}."):
                raise ModuleNotFoundError(f"No module named {name!r}")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", guarded)

    def test_importing_the_module_directly_raises_the_optional_feature_error(self, monkeypatch):
        # The provider verifier walks every submodule of the distribution and imports it
        # directly, so this path is not reached through the package's __getattr__.
        self._block_import(monkeypatch)
        with pytest.raises(AirflowOptionalProviderFeatureException):
            importlib.import_module("airflow.providers.common.ai.sandbox.modal")
        sys.modules.pop("airflow.providers.common.ai.sandbox.modal", None)

    def test_package_attribute_raises_the_optional_feature_error(self, monkeypatch):
        self._block_import(monkeypatch)
        with pytest.raises(AirflowOptionalProviderFeatureException):
            getattr(sandbox_package, "ModalSandboxBackend")
        sys.modules.pop("airflow.providers.common.ai.sandbox.modal", None)

    def test_missing_modal_provider_raises_the_optional_feature_error(self, monkeypatch):
        """The extra brings both the SDK and the Modal provider; an install with only one is incomplete."""
        monkeypatch.setitem(sys.modules, "modal", build_fake_modal())
        self._block_import(monkeypatch, blocked="airflow.providers.modal")
        with pytest.raises(AirflowOptionalProviderFeatureException, match="airflow.providers.modal"):
            importlib.import_module("airflow.providers.common.ai.sandbox.modal")

    def test_package_still_exports_everything_that_needs_no_extra(self, monkeypatch):
        self._block_import(monkeypatch)
        assert sandbox_package.SandboxSpec is SandboxSpec
        assert sandbox_package.SbxSandboxBackend.__name__ == "SbxSandboxBackend"

    def test_unknown_attribute_still_raises_attribute_error(self):
        with pytest.raises(AttributeError):
            getattr(sandbox_package, "NoSuchBackend")


class TestInit:
    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"image": ""}, "image"),
            ({"app_name": ""}, "app_name"),
            ({"command": "sleep infinity"}, "command"),
            ({"command": []}, "command"),
            ({"command": iter(())}, "command"),
            ({"command": [""]}, "command"),
            ({"command": ("sleep", 5)}, "command"),
            ({"command": b"sleep"}, "command"),
            ({"sandbox_timeout": 0}, "sandbox_timeout"),
            ({"sandbox_timeout": -5}, "sandbox_timeout"),
            ({"idle_timeout": 0}, "idle_timeout"),
            ({"idle_timeout": 7200}, "idle_timeout"),
            ({"sandbox_timeout": 60}, "at least 120"),
            ({"workdir": "relative/path"}, "absolute"),
            ({"cpu": 0}, "cpu"),
            ({"memory": -1}, "memory"),
            ({"egress_enforcement": "nope"}, "egress_enforcement"),
        ],
    )
    def test_rejects_invalid_configuration(self, backend_class, kwargs, match):
        with pytest.raises(ValueError, match=match):
            backend_class(**kwargs)

    def test_defaults_leave_idle_reclamation_off(self, backend_class, fake):
        """
        One sandbox serves a whole run and nothing keeps it warm between tool calls.

        Live against modal 1.5.5, a 100s gap with ``idle_timeout=60`` reclaimed the sandbox
        and took the agent's files with it, so this is off unless a Dag author asks for it.
        """
        backend = backend_class()
        _, sandbox = _created(backend, fake, SandboxSpec())

        assert sandbox.create_kwargs["idle_timeout"] is None

    def test_default_command_keeps_the_sandbox_alive(self, backend_class, fake):
        """Modal ends a sandbox when its command exits, and many images' own command does."""
        _, sandbox = _created(backend_class(), fake)

        assert sandbox.command == ("sleep", "infinity")

    @pytest.mark.parametrize(
        ("command", "expected"),
        [
            pytest.param(["tail", "-f", "/dev/null"], ("tail", "-f", "/dev/null"), id="own-command"),
            pytest.param(
                iter(["tail", "-f", "/dev/null"]), ("tail", "-f", "/dev/null"), id="one-shot-iterator"
            ),
            pytest.param(None, (), id="image-default"),
        ],
    )
    def test_command_replaces_or_defers_to_the_image_default(self, backend_class, fake, command, expected):
        _, sandbox = _created(backend_class(command=command), fake)

        assert sandbox.command == expected

    def test_construction_touches_nothing_remote(self, backend_class, fake):
        """Constructors run at Dag-parse time, so nothing may be looked up or authenticated."""
        backend_class(image="python:3.13-slim", workdir="/srv")

        assert fake.App.lookups == []
        assert fake.Sandbox.created == []
        assert fake.Image.registries == []


class TestSpecEnforcement:
    """A backend must refuse a restriction it cannot actually apply."""

    def test_block_network_maps_exactly(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec())

        assert sandbox.create_kwargs["block_network"] is True
        assert "outbound_domain_allowlist" not in sandbox.create_kwargs

    def test_open_network_sets_neither_flag(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec(block_network=False))

        assert "block_network" not in sandbox.create_kwargs
        assert "outbound_domain_allowlist" not in sandbox.create_kwargs

    def test_allowlist_is_refused_by_default(self, backend, fake):
        spec = SandboxSpec(block_network=True, allow_egress_to=["pypi.org"])

        with pytest.raises(SandboxTerminalError, match="egress_enforcement='sni'"):
            backend.create(spec=spec)
        assert fake.Sandbox.created == [], "refused before anything was provisioned"

    def test_allowlist_message_names_what_is_not_enforced(self, backend):
        """The Dag author has to learn that DNS stays open, not just that this is approximate."""
        with pytest.raises(SandboxTerminalError, match="DNS"):
            backend.create(spec=SandboxSpec(block_network=True, allow_egress_to=["pypi.org"]))

    def test_allowlist_under_sni_becomes_a_domain_allowlist(self, backend_class, fake):
        backend = backend_class(egress_enforcement="sni")

        _, sandbox = _created(
            backend, fake, SandboxSpec(block_network=True, allow_egress_to=["a.example", "b.example"])
        )

        assert sandbox.create_kwargs["outbound_domain_allowlist"] == ["a.example", "b.example"]
        # Modal rejects the two together, and an allowlist alone already denies the rest.
        assert "block_network" not in sandbox.create_kwargs

    def test_allowlist_without_block_network_is_contradictory(self, backend_class, fake):
        backend = backend_class(egress_enforcement="sni")

        with pytest.raises(SandboxTerminalError, match="block_network"):
            backend.create(spec=SandboxSpec(block_network=False, allow_egress_to=["pypi.org"]))
        assert fake.Sandbox.created == []

    def test_empty_allowlist_with_block_network_means_no_egress(self, backend, fake):
        """An empty allowlist is 'no egress at all' per the contract, not an allowlist."""
        _, sandbox = _created(backend, fake, SandboxSpec(block_network=True, allow_egress_to=[]))

        assert sandbox.create_kwargs["block_network"] is True

    @pytest.mark.parametrize(
        "host",
        [
            "*",
            "https://pypi.org",
            "pypi.org:443",
            "pypi.org/simple",
            "pypi .org",
            "",
            "*.*.pypi.org",
        ],
    )
    def test_refuses_an_allowlist_entry_that_is_not_a_hostname(self, backend_class, fake, host):
        """
        Modal sends these strings on unvalidated and matches them against the TLS hostname.

        A URL or a ``host:port`` would match nothing and a bare ``*`` would match
        everything, either way telling the author egress is restricted when it is not
        restricted the way they wrote it.
        """
        backend = backend_class(egress_enforcement="sni")

        with pytest.raises(SandboxTerminalError, match="hostnames"):
            backend.create(spec=SandboxSpec(block_network=True, allow_egress_to=[host]))
        assert fake.Sandbox.created == []

    @pytest.mark.parametrize("host", ["10.0.0.5", "169.254.169.254", "443", "::1"])
    def test_refuses_an_address_where_a_name_belongs(self, backend_class, fake, host):
        """A client sends no TLS hostname for an address, so allowlisting one allows nothing."""
        backend = backend_class(egress_enforcement="sni")

        with pytest.raises(SandboxTerminalError, match="hostnames"):
            backend.create(spec=SandboxSpec(block_network=True, allow_egress_to=[host]))

    @pytest.mark.parametrize("host", ["localhost", "internal", "*.com"])
    def test_refuses_a_single_label_name(self, backend_class, fake, host):
        """
        A single label cannot be the name a TLS handshake presents to a public endpoint.

        The sandbox has no internal resolver either, so an entry like ``localhost`` reads
        as a restriction while allowing nothing at all. A wildcard is judged on what it
        qualifies, so ``*.com`` is refused for the same reason ``com`` is.
        """
        backend = backend_class(egress_enforcement="sni")

        with pytest.raises(SandboxTerminalError, match="hostnames"):
            backend.create(spec=SandboxSpec(block_network=True, allow_egress_to=[host]))
        assert fake.Sandbox.created == []

    def test_refuses_a_bare_string_instead_of_a_list(self, backend_class, fake):
        """
        ``str`` satisfies ``Sequence[str]``, so this would be read one character at a time.

        A name without dots would then pass every character check and allow nothing, which
        is the silent mismatch this validation exists to prevent.
        """
        backend = backend_class(egress_enforcement="sni")

        with pytest.raises(SandboxTerminalError, match="not one string"):
            backend.create(spec=SandboxSpec(block_network=True, allow_egress_to="pypiorg"))
        assert fake.Sandbox.created == []

    @pytest.mark.parametrize("host", ["pypi.org", "*.pythonhosted.org", "a-b.example.co.uk"])
    def test_accepts_hostnames_and_wildcard_labels(self, backend_class, fake, host):
        backend = backend_class(egress_enforcement="sni")

        _, sandbox = _created(backend, fake, SandboxSpec(block_network=True, allow_egress_to=[host]))

        assert sandbox.create_kwargs["outbound_domain_allowlist"] == [host]

    def test_no_spec_states_no_requirements(self, backend, fake):
        _, sandbox = _created(backend, fake, None)

        assert "block_network" not in sandbox.create_kwargs
        assert sandbox.create_kwargs["env"] is None


class TestAddressAllowlist:
    """
    ``allow_egress_to_cidrs`` maps onto Modal's address-layer allowlist.

    Measured live on 2026-09-22 with ``outbound_cidr_allowlist=["1.1.1.1/32"]``: the listed
    address connected on 443 and 53, an unlisted one timed out on both, and hostnames still
    resolved through Modal's own resolver. That enforcement has no caveat for the author
    to accept, so unlike the hostname list it needs no opt-in.
    """

    def test_maps_to_the_cidr_allowlist_without_an_opt_in(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec(allow_egress_to_cidrs=["10.20.0.0/16"]))

        assert sandbox.create_kwargs["outbound_cidr_allowlist"] == ["10.20.0.0/16"]
        # Modal rejects the two together, and an allowlist alone already denies the rest.
        assert "block_network" not in sandbox.create_kwargs
        assert "outbound_domain_allowlist" not in sandbox.create_kwargs

    def test_combines_with_a_hostname_allowlist_under_sni(self, backend_class, fake):
        """Modal applies the two lists additively, so both are passed when both are given."""
        backend = backend_class(egress_enforcement="sni")

        _, sandbox = _created(
            backend,
            fake,
            SandboxSpec(allow_egress_to=["pypi.org"], allow_egress_to_cidrs=["203.0.113.7/32"]),
        )

        assert sandbox.create_kwargs["outbound_cidr_allowlist"] == ["203.0.113.7/32"]
        assert sandbox.create_kwargs["outbound_domain_allowlist"] == ["pypi.org"]

    def test_the_hostname_half_still_needs_the_opt_in(self, backend, fake):
        """Adding an address list does not launder the hostname list past its opt-in."""
        with pytest.raises(SandboxTerminalError, match="egress_enforcement='sni'"):
            backend.create(
                spec=SandboxSpec(allow_egress_to=["pypi.org"], allow_egress_to_cidrs=["10.0.0.0/8"])
            )
        assert fake.Sandbox.created == []

    def test_the_refusal_names_the_address_list_as_the_way_out(self, backend):
        with pytest.raises(SandboxTerminalError, match="allow_egress_to_cidrs"):
            backend.create(spec=SandboxSpec(allow_egress_to=["pypi.org"]))

    def test_without_block_network_is_contradictory(self, backend, fake):
        with pytest.raises(SandboxTerminalError, match="block_network"):
            backend.create(spec=SandboxSpec(block_network=False, allow_egress_to_cidrs=["10.0.0.0/8"]))
        assert fake.Sandbox.created == []

    @pytest.mark.parametrize(
        ("entry", "canonical"),
        [
            ("203.0.113.7", "203.0.113.7/32"),
            ("203.0.113.7/32", "203.0.113.7/32"),
            ("203.0.113.0/24", "203.0.113.0/24"),
        ],
    )
    def test_normalises_entries_to_canonical_cidr(self, backend, fake, entry, canonical):
        """A bare address means that one address, and is written as such for Modal."""
        _, sandbox = _created(backend, fake, SandboxSpec(allow_egress_to_cidrs=[entry]))

        assert sandbox.create_kwargs["outbound_cidr_allowlist"] == [canonical]

    @pytest.mark.parametrize(
        "entry",
        [
            "pypi.org",
            "https://10.0.0.1",
            "10.0.0.1:443",
            "10.0.0.1/8",
            "10.0.0.0/33",
            "",
            "*",
            443,
            # Modal's allowlist rejects IPv6 at create ("does not support IPv6 CIDRs",
            # measured 2026-09-22) and the sandbox has no IPv6 route, so refuse it here
            # with the reason rather than letting the task fail on the vendor's message.
            "2001:db8::",
            "2001:db8::/32",
            "::/0",
            "fe80::1%eth0",
        ],
    )
    def test_refuses_an_entry_that_is_not_an_ipv4_cidr(self, backend, fake, entry):
        """
        Modal sends these strings on unvalidated and matches them against the address.

        A hostname or URL would match nothing while reading as a restriction, and a range
        with host bits set names a different network from the one written.
        """
        with pytest.raises(SandboxTerminalError, match="IPv4 address ranges"):
            backend.create(spec=SandboxSpec(allow_egress_to_cidrs=[entry]))
        assert fake.Sandbox.created == []

    def test_refuses_a_bare_string_instead_of_a_list(self, backend, fake):
        with pytest.raises(SandboxTerminalError, match="not one string"):
            backend.create(spec=SandboxSpec(allow_egress_to_cidrs="10.0.0.0/8"))
        assert fake.Sandbox.created == []

    def test_refuses_a_range_that_matches_every_address(self, backend, fake):
        """An allowlist of everything is an open network that reads as a restriction."""
        with pytest.raises(SandboxTerminalError, match="restricts nothing"):
            backend.create(spec=SandboxSpec(allow_egress_to_cidrs=["203.0.113.0/24", "0.0.0.0/0"]))
        assert fake.Sandbox.created == []

    def test_combining_with_hostnames_warns_that_port_443_is_no_longer_confined(
        self, backend_class, fake, caplog
    ):
        """
        Modal admits traffic matching either list, and the hostname list admits TLS on 443
        to every address whose handshake names a listed host. Measured: 8.8.8.8:443 timed
        out under 1.1.1.1/32 alone and connected once pypi.org was added beside it.
        """
        caplog.set_level(logging.WARNING, logger="airflow.providers.common.ai.sandbox.modal")
        backend = backend_class(egress_enforcement="sni")

        _created(
            backend, fake, SandboxSpec(allow_egress_to=["pypi.org"], allow_egress_to_cidrs=["1.1.1.1/32"])
        )

        assert any(
            r.name == "airflow.providers.common.ai.sandbox.modal"
            and re.match(r".*port 443 is admitted to ANY address.*1\.1\.1\.1/32", r.getMessage())
            for r in caplog.records
        )

    def test_an_address_list_alone_does_not_warn(self, backend, fake, caplog):
        caplog.set_level(logging.WARNING, logger="airflow.providers.common.ai.sandbox.modal")

        _created(backend, fake, SandboxSpec(allow_egress_to_cidrs=["1.1.1.1/32"]))

        # The hook reports at INFO that it fell back to ambient credentials; only a warning
        # would mean the network policy was weakened.
        assert not [record for record in caplog.records if record.levelno >= logging.WARNING]

    def test_surrounding_whitespace_is_tolerated(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec(allow_egress_to_cidrs=[" 10.20.0.0/16 "]))

        assert sandbox.create_kwargs["outbound_cidr_allowlist"] == ["10.20.0.0/16"]

    def test_an_empty_list_means_no_egress(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec(allow_egress_to_cidrs=[]))

        assert sandbox.create_kwargs["block_network"] is True


class TestEnvironment:
    def test_env_reaches_the_sandbox(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec(env={"HF_TOKEN": "secret"}))

        assert sandbox.create_kwargs["env"] == {"HF_TOKEN": "secret"}

    def test_no_env_injects_nothing(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec())

        assert sandbox.create_kwargs["env"] is None

    @pytest.mark.parametrize("env", [{"PORT": 8080}, {"FLAG": True}, {"NOTHING": None}, {5: "x"}])
    def test_refuses_a_non_string_env_entry(self, backend, fake, env):
        """
        ``SandboxSpec.env`` is typed as strings and nothing enforces it.

        Refused here, with the key named, rather than failing deeper in Modal's own
        serialization where the message would not say which entry was wrong.
        """
        with pytest.raises(SandboxTerminalError, match="strings"):
            backend.create(spec=SandboxSpec(env=env))
        assert fake.Sandbox.created == [], "refused before anything was provisioned"


class TestCreate:
    def test_passes_configuration_through(self, backend_class, fake):
        backend = backend_class(
            image="python:3.13-slim",
            app_name="my-app",
            sandbox_timeout=900,
            idle_timeout=120,
            workdir="/srv",
            cpu=2,
            memory=4096,
            gpu="A10G",
            region="us-east",
            cloud="aws",
            tags={"dag_id": "my_dag"},
        )

        handle, sandbox = _created(backend, fake, SandboxSpec(env={"TOKEN": "x"}))

        assert fake.App.lookups == [("my-app", True)]
        assert fake.Image.registries == ["python:3.13-slim"]
        assert sandbox.create_kwargs["timeout"] == 900
        assert sandbox.create_kwargs["idle_timeout"] == 120
        assert sandbox.create_kwargs["workdir"] == "/srv"
        assert sandbox.create_kwargs["cpu"] == 2
        assert sandbox.create_kwargs["memory"] == 4096
        assert sandbox.create_kwargs["gpu"] == "A10G"
        assert sandbox.create_kwargs["region"] == "us-east"
        assert sandbox.create_kwargs["cloud"] == "aws"
        assert sandbox.create_kwargs["env"] == {"TOKEN": "x"}
        assert handle == sandbox.object_id

    def test_accepts_a_prepared_image_as_well_as_a_registry_tag(self, backend_class, fake):
        """
        An image carrying the packages an agent needs is the alternative to opening egress.

        A default sandbox has the standard library and no DNS, so installing a package at
        run time cannot work; baking it into the image means it does not have to.
        """
        prepared = FakeImage("prepared")
        backend = backend_class(image=prepared)

        _, sandbox = _created(backend, fake, SandboxSpec())

        assert sandbox.create_kwargs["image"] is prepared
        assert fake.Image.registries == [], "a prepared image is not looked up as a tag"

    def test_names_and_tags_the_sandbox_for_correlation(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec())

        name = sandbox.create_kwargs["name"]
        assert name.startswith("airflow-sandbox-")
        assert sandbox.create_kwargs["tags"]["airflow_sandbox"] == name

    def test_caller_tags_are_kept(self, backend_class, fake):
        backend = backend_class(tags={"dag_id": "d", "task_id": "t"})

        _, sandbox = _created(backend, fake, SandboxSpec())

        assert sandbox.create_kwargs["tags"]["dag_id"] == "d"
        assert sandbox.create_kwargs["tags"]["task_id"] == "t"

    def test_app_is_looked_up_per_create_so_concurrent_runs_cannot_race(self, backend, fake):
        """One backend instance is shared by concurrent runs, so no lookup result is memoized."""
        handles: list[str] = []
        threads = [threading.Thread(target=lambda: handles.append(backend.create())) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        assert len(set(handles)) == 4, "each run gets its own sandbox"
        assert len(fake.App.lookups) == 4
        for handle in handles:
            assert backend._tracked[handle].handle.object_id == handle

    def test_credential_failure_is_terminal(self, backend, fake):
        fake.Sandbox.create_error = fake.exception.AuthError("bad token")

        with pytest.raises(SandboxTerminalError, match="credentials"):
            backend.create(spec=SandboxSpec())

    @pytest.mark.parametrize("error_name", ["ConnectionError", "Error", "AuthError", "NotFoundError"])
    def test_every_create_failure_is_terminal(self, backend, fake, error_name):
        """
        Nothing raised from create can reach the model, so nothing may be labelled as if it could.

        The toolset provisions the sandbox outside the block that turns a recoverable error
        into a ModelRetry (``toolsets/sandbox.py``), and no prompt fixes a bad image or an
        unreachable control plane anyway. Airflow's own retry is the right handler.
        """
        fake.Sandbox.create_error = getattr(fake.exception, error_name)("nope")

        with pytest.raises(SandboxTerminalError):
            backend.create(spec=SandboxSpec())

    def test_a_missing_app_is_not_reported_as_a_dead_sandbox(self, backend, fake):
        fake.Sandbox.create_error = fake.exception.NotFoundError("no such image")

        with pytest.raises(SandboxTerminalError, match="could not find"):
            backend.create(spec=SandboxSpec())


class TestConnection:
    """Credentials come from a ``modal`` connection through ModalHook, or from the worker."""

    @pytest.fixture
    def modal_connection(self, create_connection_without_db):
        def _create(conn_id="my_modal", login="ak-test", password="as-test", extra=None):
            create_connection_without_db(
                Connection(conn_id=conn_id, conn_type="modal", login=login, password=password, extra=extra)
            )

        return _create

    def test_reads_the_token_and_environment_from_the_connection(self, backend_class, fake, modal_connection):
        modal_connection(extra={"environment": "staging"})
        backend = backend_class(modal_conn_id="my_modal")

        _, sandbox = _created(backend, fake, SandboxSpec())

        (client,) = fake.Client.built
        assert client.credentials == ("ak-test", "as-test")
        assert sandbox.create_kwargs["client"] is client
        (app,) = fake.App.apps
        assert app.client is client
        assert app.environment_name == "staging"
        # Modal resolves an unbuilt image in its default environment when the sandbox is
        # created, which a token scoped to one environment cannot read, so the image is built
        # first under the app that names the connection's environment.
        assert sandbox.create_kwargs["image"].built_under == [app]

    def test_construction_reads_no_connection(self, backend_class, fake):
        """Constructors run at Dag-parse time, where a missing connection must not fail the parse."""
        backend_class(modal_conn_id="does_not_exist")

        assert fake.Client.built == []

    def test_a_named_connection_that_does_not_exist_fails_the_task(self, backend_class, fake):
        backend = backend_class(modal_conn_id="does_not_exist")

        with pytest.raises(SandboxTerminalError, match="connection 'does_not_exist'"):
            backend.create(spec=SandboxSpec())
        assert fake.Sandbox.created == []

    def test_a_half_filled_connection_fails_the_task(self, backend_class, fake, modal_connection):
        modal_connection(password=None)
        backend = backend_class(modal_conn_id="my_modal")

        with pytest.raises(SandboxTerminalError, match="connection 'my_modal'"):
            backend.create(spec=SandboxSpec())
        assert fake.Sandbox.created == []

    def test_a_sandbox_from_another_instance_is_reached_through_the_connection(
        self, backend_class, fake, modal_connection
    ):
        """The collecting task holds only the handle, so the lookup must carry its credentials."""
        modal_connection()
        handle, _ = _created(backend_class(modal_conn_id="my_modal"), fake, SandboxSpec())
        collector = backend_class(modal_conn_id="my_modal")

        collector.destroy(handle)

        assert fake.Sandbox.from_id_clients[-1].credentials == ("ak-test", "as-test")

    def test_reaching_a_sandbox_with_a_missing_connection_fails_the_task(self, backend, backend_class, fake):
        handle, _ = _created(backend, fake, SandboxSpec())
        stranger = backend_class(modal_conn_id="does_not_exist")

        with pytest.raises(SandboxTerminalError, match="connection 'does_not_exist'"):
            stranger.run_command(handle, "true", timeout=5, max_output_bytes=1024)

    def test_destroy_with_a_missing_connection_fails_instead_of_leaving_it_billing(
        self, backend, backend_class, fake
    ):
        """
        A cleanup task with a misspelled connection must not succeed while the sandbox runs on.

        The toolset's own teardown catches this and logs it, so an agent run still never fails
        on teardown; a task that calls ``destroy`` itself hears about it.
        """
        handle, sandbox = _created(backend, fake, SandboxSpec())
        stranger = backend_class(modal_conn_id="does_not_exist")

        with pytest.raises(SandboxTerminalError, match="connection 'does_not_exist'"):
            stranger.destroy(handle)
        assert not sandbox.terminated

    def test_a_rejected_connection_token_points_at_the_connection(
        self, backend_class, fake, modal_connection
    ):
        """Worker settings are ignored while the connection carries a token, so advice to set them misleads."""
        modal_connection()
        fake.Sandbox.create_error = fake.exception.AuthError("token revoked")

        with pytest.raises(SandboxTerminalError, match="credentials on connection 'my_modal'") as raised:
            backend_class(modal_conn_id="my_modal").create(spec=SandboxSpec())
        assert "MODAL_TOKEN_ID" not in str(raised.value)

    def test_rejected_ambient_credentials_point_at_both_ways_in(self, backend, fake):
        fake.Sandbox.create_error = fake.exception.AuthError("token missing")

        with pytest.raises(SandboxTerminalError, match="Create a 'modal' connection") as raised:
            backend.create(spec=SandboxSpec())
        assert "MODAL_TOKEN_ID" in str(raised.value)


class TestRunCommand:
    def test_runs_through_a_shell_and_returns_both_streams(self, backend, fake, modal_module):
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(returncode=0, stdout=[b"out\n"], stderr=[b"err\n"])

        result = backend.run_command(handle, "echo out", timeout=30, max_output_bytes=1024)

        assert (result.exit_code, result.stdout, result.stderr) == (0, "out\n", "err\n")
        assert result.timed_out is False
        exec_call = next(call for call in sandbox.calls if call[0] == "exec")
        assert exec_call[1] == ("sh", "-c", modal_module[1]._RUN_IN_BASH_OR_SH, "airflow-sandbox", "echo out")
        assert exec_call[2]["timeout"] == 30
        assert exec_call[2]["text"] is False, "bytes, so the cap is applied in bytes"

    @pytest.mark.parametrize(
        ("shells", "expected"),
        [
            pytest.param(("sh", "bash"), "bash", id="bash-in-image"),
            pytest.param(("sh",), "sh", id="no-bash-in-image"),
        ],
    )
    def test_launcher_uses_bash_when_the_image_has_it(self, modal_module, tmp_path, shells, expected):
        """The fake shells on ``PATH`` report which one ran and the command it was handed."""
        for shell in shells:
            script = tmp_path / shell
            script.write_text(f'#!/bin/sh\nprintf "%s|%s|%s" {shell} "$1" "$2"\n')
            script.chmod(0o755)
        command = """echo "a b" '$HOME' <(true)"""

        result = subprocess.run(
            ["/bin/sh", "-c", modal_module[1]._RUN_IN_BASH_OR_SH, "airflow-sandbox", command],
            env={"PATH": str(tmp_path)},
            capture_output=True,
            text=True,
            check=True,
        )

        assert result.stdout == f"{expected}|-c|{command}"

    @pytest.mark.parametrize(
        ("timeout", "expected"),
        [(0.4, 1), (1.0, 1), (1.2, 2), (29.9, 30)],
    )
    def test_rounds_the_deadline_up_to_whole_seconds(self, backend, fake, timeout, expected):
        """Modal takes integer seconds and reads 0 as 'no timeout', so rounding down would unbound it."""
        handle, sandbox = _created(backend, fake)

        backend.run_command(handle, "true", timeout=timeout, max_output_bytes=1024)

        assert next(c for c in sandbox.calls if c[0] == "exec")[2]["timeout"] == expected

    def test_deadline_is_reported_as_a_timeout_and_keeps_the_sandbox(self, backend, fake):
        """Modal signals a deadline with returncode -1, not an exception, and does not tear down."""
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(returncode=-1)

        result = backend.run_command(handle, "sleep 30", timeout=2, max_output_bytes=1024)

        assert result.timed_out is True
        assert result.sandbox_terminated is False, "files from earlier calls are still there"

    def test_sigkill_well_inside_the_budget_is_not_a_timeout(self, backend, fake):
        """A guest killing itself lands nowhere near its deadline: measured at 0.04s of 30s."""
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(returncode=137, stderr=[b"Killed\n"])

        result = backend.run_command(handle, "hog", timeout=30, max_output_bytes=1024)

        assert (result.exit_code, result.timed_out) == (137, False)

    def test_a_deadline_reported_as_sigkill_is_still_a_timeout(self, backend, fake, monkeypatch):
        """
        Modal does not always report a deadline the same way.

        The same ``sleep 30`` at a two second budget has been seen returning 137 instead of
        -1, at the same elapsed time and from the same SDK version, in about a quarter of
        runs in some environments. Reading the status alone would hand the model a bare
        ``[exit code: 137]`` for a command that simply ran long, so elapsed time decides.
        """
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(returncode=137)
        ticking = [0.0]

        def advancing_clock() -> float:
            ticking[0] += 1.5
            return ticking[0]

        monkeypatch.setattr("airflow.providers.common.ai.sandbox.modal.time.monotonic", advancing_clock)

        result = backend.run_command(handle, "sleep 30", timeout=1, max_output_bytes=1024)

        assert result.timed_out is True
        assert result.exit_code == 137

    def test_exec_timeout_exception_is_still_handled(self, backend, fake):
        """Not raised by modal 1.5.5, whose own comment says it eventually should be."""
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(wait_error=fake.exception.ExecTimeoutError("deadline"))

        result = backend.run_command(handle, "sleep 30", timeout=2, max_output_bytes=1024)

        assert result.timed_out is True

    def test_nonzero_exit_is_output_not_an_error(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(returncode=3, stderr=[b"boom\n"])

        result = backend.run_command(handle, "false", timeout=30, max_output_bytes=1024)

        assert (result.exit_code, result.stderr) == (3, "boom\n")

    def test_keeps_the_tail_when_output_exceeds_the_cap(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        chunks = [f"line-{i}\n".encode() for i in range(1, 1001)]
        sandbox.process = FakeProcess(stdout=chunks)

        result = backend.run_command(handle, "spew", timeout=30, max_output_bytes=40)

        assert result.stdout_truncated is True
        assert len(result.stdout.encode()) <= 40
        assert result.stdout.strip().endswith("line-1000"), "the tail carries the error and the status"
        assert "line-1\n" not in result.stdout

    def test_caps_a_single_chunk_larger_than_the_whole_budget(self, backend, fake):
        """One transport chunk can exceed the cap on its own, and must still be cut."""
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(stdout=[b"x" * 5000 + b"\ntail\n"])

        result = backend.run_command(handle, "spew", timeout=30, max_output_bytes=64)

        assert result.stdout_truncated is True
        assert len(result.stdout.encode()) <= 64
        assert result.stdout.strip().endswith("tail")

    @pytest.mark.parametrize(
        "chunk",
        [
            b"x" * 60000 + b"\n",
            b"x" * 60000,
            b'{"one":"very long line"}' * 5000 + b"\n",
        ],
        ids=["long_line_with_newline", "long_line_without_newline", "json_one_liner"],
    )
    def test_one_line_longer_than_the_budget_still_reaches_the_model(self, backend, fake, chunk):
        """
        Dropping the leading partial line must not empty the window.

        A single line longer than the cap has its newline at the very end, so dropping
        through it leaves nothing, and the toolset only labels a non-empty stream: the
        model would be told "(no output)" for a command that produced megabytes. Hits
        ``cat one_line.json``, ``base64 -w0``, minified JS, single-line CSV.
        """
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(stdout=[chunk])

        result = backend.run_command(handle, "cat big.json", timeout=30, max_output_bytes=51200)

        assert result.stdout != ""
        assert result.stdout_truncated is True
        assert len(result.stdout.encode()) <= 51200
        assert result.stdout.strip().endswith(chunk.strip()[-20:].decode())

    def test_a_long_line_followed_by_a_short_one_keeps_the_window(self, backend, fake):
        """
        Dropping the partial head must not cost most of the budget either.

        A 200 KB line then a short one puts the window's only newline near its end, so
        dropping through it would hand the model 18 bytes of a 50 KiB budget. The
        formatter already marks output as cut, so a partial first line misleads nobody.
        """
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(stdout=[b"L" * 200_000 + b"\nshort tail\n"])

        result = backend.run_command(handle, "spew", timeout=30, max_output_bytes=51200)

        assert len(result.stdout.encode()) > 51200 // 2
        assert result.stdout.strip().endswith("short tail")
        assert "L" in result.stdout, "the long line's tail survives rather than being dropped"

    def test_drops_a_leading_partial_line(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(stdout=[b"aaaaaaaaaa\nbbbb\ncccc\n"])

        result = backend.run_command(handle, "spew", timeout=30, max_output_bytes=12)

        assert not result.stdout.startswith("a"), "no fragment presented as a whole record"

    def test_streams_are_capped_independently(self, backend, fake):
        """A large stderr must not crowd stdout out of the result."""
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(stdout=[b"keep-me\n"], stderr=[b"e" * 4000 + b"\n"])

        result = backend.run_command(handle, "spew", timeout=30, max_output_bytes=32)

        assert result.stdout == "keep-me\n"
        assert result.stdout_truncated is False
        assert result.stderr_truncated is True

    def test_invalid_utf8_is_replaced_not_raised(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(stdout=[b"\xff\xfe binary"])

        result = backend.run_command(handle, "cat /bin/sh", timeout=30, max_output_bytes=1024)

        assert "binary" in result.stdout

    def test_stream_dying_mid_read_marks_truncation_and_still_reports(self, backend, fake):
        """The exit status decides what happened; a severed stream only costs output."""
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(
            returncode=0, stdout=[b"partial\n"], stream_error=fake.exception.ConnectionError("gone")
        )

        result = backend.run_command(handle, "spew", timeout=30, max_output_bytes=1024)

        assert result.stdout == "partial\n"
        assert result.stdout_truncated is True

    def test_refuses_a_command_that_cannot_fit_the_sandbox_lifetime(self, backend, fake):
        handle, _ = _created(backend, fake)

        with pytest.raises(SandboxError, match="lifetime") as caught:
            backend.run_command(handle, "sleep 9999", timeout=9999, max_output_bytes=1024)
        assert not isinstance(caught.value, SandboxTerminalError), "the model can ask for less"

    def test_shortens_a_command_to_the_life_the_sandbox_has_left(self, backend_class, fake, monkeypatch):
        """
        A command that fits the configured lifetime can still outlive an old sandbox.

        Shortened rather than refused, because refusing is unactionable for the inherited
        file operations: they run on a fixed internal budget that neither the model nor the
        Dag author can lower, so once a sandbox has less of that budget left than the budget
        itself -- which happens to every sandbox eventually -- ``read_file`` would fail for
        the rest of its life with advice nobody could follow.
        """
        backend = backend_class(sandbox_timeout=600)
        clock = [1000.0]
        monkeypatch.setattr("airflow.providers.common.ai.sandbox.modal.time.monotonic", lambda: clock[0])
        handle, sandbox = _created(backend, fake)
        clock[0] += 500  # 100s of life left

        backend.run_command(handle, "sleep 200", timeout=200, max_output_bytes=1024)

        deadline = next(c for c in sandbox.calls if c[0] == "exec")[2]["timeout"]
        assert deadline == 100, "shortened to what is left rather than refused"

    def test_reports_the_deadline_it_actually_applied(self, backend_class, fake, monkeypatch):
        """
        A shortened command that times out must not be reported with the number it asked for.

        Otherwise the model is told it had 200s, concludes the work needs longer, and comes
        back asking for more -- when the real constraint was never its request.
        """
        backend = backend_class(sandbox_timeout=600)
        clock = [1000.0]
        monkeypatch.setattr("airflow.providers.common.ai.sandbox.modal.time.monotonic", lambda: clock[0])
        handle, sandbox = _created(backend, fake)
        clock[0] += 500  # 100s of life left
        sandbox.process = FakeProcess(returncode=-1)

        result = backend.run_command(handle, "sleep 200", timeout=200, max_output_bytes=1024)

        assert result.timed_out is True
        assert result.applied_timeout == 100

    def test_the_inherited_file_budget_survives_a_short_lived_sandbox(self, backend_class, fake, monkeypatch):
        """
        The case that made refusing wrong: ``read_file`` runs a fixed 120s helper.

        Measured live, a sandbox created at the 120s floor already reports 119s left by the
        time the guard sees it, because provisioning takes a second or two, so a refusal
        made the tool impossible for that sandbox's entire life.
        """
        backend = backend_class(sandbox_timeout=120)
        clock = [1000.0]
        monkeypatch.setattr("airflow.providers.common.ai.sandbox.modal.time.monotonic", lambda: clock[0])
        handle, sandbox = _created(backend, fake)
        clock[0] += 2  # provisioning ate two seconds
        sandbox.process = FakeProcess(stdout=[b"7\ncGF5bG9hZA==\n"])

        assert backend.read_file(handle, "/workspace/out.txt", max_bytes=1024) == b"payload"

    def test_says_nothing_about_the_lifetime_of_a_sandbox_it_did_not_create(self, backend, fake):
        """A handle from elsewhere has a lifetime this backend cannot know, so it invents none."""
        handle, sandbox = _created(backend, fake)
        other = type(backend)(sandbox_timeout=600)

        assert other.run_command(handle, "true", timeout=590, max_output_bytes=1024).exit_code == 0

    @pytest.mark.parametrize(
        ("returncode", "probe_error", "expect_terminated"),
        [
            (137, None, False),
            (137, "NotFoundError", True),
            (128, "NotFoundError", True),
            (-1, None, False),
            (-1, "ConflictError", True),
            (3, "NotFoundError", False),
        ],
        ids=[
            "guest_sigkill_in_a_live_sandbox",
            "sandbox_terminated_under_the_command",
            "sandbox_destroyed_under_the_command",
            "plain_deadline",
            "sandbox_expired_at_its_own_timeout",
            "ordinary_failure_asks_nothing",
        ],
    )
    def test_detects_a_sandbox_that_died_under_the_command(
        self, backend, fake, returncode, probe_error, expect_terminated
    ):
        """
        A dead sandbox reports like an ordinary failure, so a signal exit or a deadline is
        followed by the cheapest possible command to find out which it was.

        Live against modal 1.5.5: a sandbox terminated mid-command returns 128 with its
        plumbing text on stderr, one that hits its own ``sandbox_timeout`` returns -1, and
        in both cases ``poll()`` still says None while an ``exec`` raises at once. An
        ordinary non-zero exit asks nothing, so the common path costs no round trip.
        """
        handle, sandbox = _created(backend, fake)
        sandbox.processes = [FakeProcess(returncode=returncode)]
        # The command runs; the liveness probe after it is what fails.
        sandbox.exec_errors = [None, getattr(fake.exception, probe_error)("gone") if probe_error else None]

        result = backend.run_command(handle, "work", timeout=30, max_output_bytes=1024)

        assert result.sandbox_terminated is expect_terminated
        assert result.exit_code == returncode
        if expect_terminated:
            assert handle not in backend._tracked, "a dead handle is not kept"

    @pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan")])
    def test_rejects_an_impossible_timeout(self, backend, fake, timeout):
        handle, _ = _created(backend, fake)

        with pytest.raises(ValueError, match="timeout"):
            backend.run_command(handle, "true", timeout=timeout, max_output_bytes=1024)

    @pytest.mark.parametrize(
        ("error_name", "terminal"),
        [
            ("AuthError", True),
            ("NotFoundError", True),
            ("SandboxTerminatedError", True),
            ("SandboxTimeoutError", True),
            ("InvalidError", True),
            ("ConflictError", True),
            ("SandboxFilesystemNotFoundError", False),
            ("SandboxFilesystemPermissionError", False),
            ("ConnectionError", False),
            ("Error", False),
        ],
    )
    def test_classifies_failures(self, backend, fake, error_name, terminal):
        """
        Terminal fails the task; recoverable reaches the model as a retry.

        ``ConflictError`` derives from ``InvalidError`` and ``SandboxTimeoutError`` shares a
        parent with ``ExecTimeoutError``, so this is where the ordering of those checks is
        pinned down.
        """
        handle, sandbox = _created(backend, fake)
        sandbox.exec_error = getattr(fake.exception, error_name)("failed")

        with pytest.raises(SandboxError) as caught:
            backend.run_command(handle, "true", timeout=30, max_output_bytes=1024)
        assert isinstance(caught.value, SandboxTerminalError) is terminal

    def test_a_shutting_down_sandbox_says_so(self, backend, fake):
        """
        ``ConflictError`` is a subclass of ``InvalidError`` and means something else.

        Observed live as "Modal Sandbox is shutting down" on a sandbox reaching the end of
        its life, which is not the request being wrong.
        """
        handle, sandbox = _created(backend, fake)
        sandbox.exec_error = fake.exception.ConflictError("Modal Sandbox is shutting down.")

        with pytest.raises(SandboxTerminalError, match="shutting down"):
            backend.run_command(handle, "true", timeout=30, max_output_bytes=1024)

    def test_ambiguous_failure_on_a_dead_sandbox_is_terminal(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.exec_error = fake.exception.ConnectionError("unreachable")
        sandbox.poll_result = 137

        with pytest.raises(SandboxTerminalError, match="no longer running"):
            backend.run_command(handle, "true", timeout=30, max_output_bytes=1024)

    @pytest.mark.parametrize(
        ("error", "exit_code"),
        [
            pytest.param("NotFoundError", 2, id="already-gone"),
            pytest.param("NotFoundError", 0, id="exited-cleanly"),
            pytest.param("ConflictError", 2, id="shutting-down"),
            pytest.param("ConnectionError", 2, id="ambiguous"),
        ],
    )
    def test_sandbox_whose_command_exited_names_the_exit_code(self, backend, fake, error, exit_code):
        handle, sandbox = _created(backend, fake)
        sandbox.exec_error = getattr(fake.exception, error)("what Modal said")
        sandbox.poll_result = exit_code

        with pytest.raises(SandboxTerminalError) as caught:
            backend.run_command(handle, "true", timeout=30, max_output_bytes=1024)

        message = str(caught.value)
        assert f"it stopped with exit code {exit_code}" in message
        assert "command=None" in message
        assert "what Modal said" in message

    @pytest.mark.parametrize("poll_result", [None, 124, 137])
    def test_gone_sandbox_keeps_the_generic_message_when_poll_has_no_exit_code_of_a_command(
        self, backend, fake, poll_result
    ):
        """Still polling as running, or one of the two codes the SDK reports for a timeout or a kill."""
        handle, sandbox = _created(backend, fake)
        sandbox.exec_error = fake.exception.NotFoundError("gone")
        sandbox.poll_result = poll_result

        with pytest.raises(
            SandboxTerminalError, match="terminated, or it reached its sandbox_timeout"
        ) as caught:
            backend.run_command(handle, "true", timeout=30, max_output_bytes=1024)
        assert "stopped with exit code" not in str(caught.value)

    def test_gone_sandbox_keeps_the_generic_message_when_poll_raises(self, backend, fake, monkeypatch):
        handle, sandbox = _created(backend, fake)
        sandbox.exec_error = fake.exception.NotFoundError("gone")

        def fail_to_poll():
            raise fake.exception.ConnectionError("unreachable")

        monkeypatch.setattr(sandbox, "poll", fail_to_poll)

        with pytest.raises(SandboxTerminalError, match="terminated, or it reached its sandbox_timeout"):
            backend.run_command(handle, "true", timeout=30, max_output_bytes=1024)

    def test_looks_up_a_handle_it_did_not_create(self, backend, backend_class, fake):
        """A handle can outlive the instance that made it, so the cache cannot be the only path."""
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(stdout=[b"ok\n"])
        other = backend_class()

        assert other.run_command(handle, "true", timeout=30, max_output_bytes=1024).stdout == "ok\n"

    def test_unknown_handle_is_terminal(self, backend, fake):
        with pytest.raises(SandboxTerminalError, match="gone"):
            backend.run_command("sb-does-not-exist", "true", timeout=30, max_output_bytes=1024)


class TestFileOperations:
    def test_write_file_uses_the_native_api(self, backend, fake):
        handle, sandbox = _created(backend, fake)

        backend.write_file(handle, "/workspace/out.txt", b"payload")

        assert ("write_bytes", "/workspace/out.txt", b"payload") in sandbox.calls
        assert not any(call[0] == "exec" for call in sandbox.calls), "no shell round trip"

    @pytest.mark.parametrize(
        ("given", "expected"),
        [
            ("out.txt", "/workspace/out.txt"),
            ("./out.txt", "/workspace/out.txt"),
            ("nested/out.txt", "/workspace/nested/out.txt"),
            ("/abs/out.txt", "/abs/out.txt"),
            ("/abs/../out.txt", "/abs/../out.txt"),
            ("//workspace//nested///out.txt", "/workspace/nested/out.txt"),
        ],
    )
    def test_resolves_paths_against_the_working_directory(self, backend_class, fake, given, expected):
        """Modal's filesystem API takes absolute paths only, and must agree with the shell's cwd."""
        backend = backend_class(workdir="/workspace")
        handle, sandbox = _created(backend, fake)

        backend.write_file(handle, given, b"x")

        assert ("write_bytes", expected, b"x") in sandbox.calls

    def test_asks_the_sandbox_for_its_workdir_once_when_unset(self, backend_class, fake):
        backend = backend_class(workdir=None)
        handle, sandbox = _created(backend, fake)
        sandbox.processes = [FakeProcess(stdout=[b"/srv\n"])]

        backend.write_file(handle, "a.txt", b"x")
        backend.write_file(handle, "b.txt", b"y")

        assert ("write_bytes", "/srv/a.txt", b"x") in sandbox.calls
        assert ("write_bytes", "/srv/b.txt", b"y") in sandbox.calls
        assert len([call for call in sandbox.calls if call[0] == "exec"]) == 1, "cached after the first ask"

    def test_unusable_workdir_answer_is_recoverable(self, backend_class, fake):
        backend = backend_class(workdir=None)
        handle, sandbox = _created(backend, fake)
        sandbox.processes = [FakeProcess(returncode=1, stderr=[b"pwd: not found\n"])]

        with pytest.raises(SandboxError, match="working directory"):
            backend.write_file(handle, "a.txt", b"x")

    def test_list_directory_marks_directories(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.listing = [FileInfo("sub", kind="directory"), FileInfo("file.txt")]

        assert backend.list_directory(handle, "/workspace") == [("sub", True), ("file.txt", False)]

    def test_a_symlink_is_not_reported_as_a_directory(self, backend, fake):
        """
        Modal types a symlink as a symlink whatever it points at, and so does ``find -printf``.

        Reporting one as a directory would be a guess about its target that neither backend
        makes, so a symlinked directory lists without a trailing slash on both.
        """
        handle, sandbox = _created(backend, fake)
        sandbox.listing = [FileInfo("link-to-dir", kind="symlink")]

        assert backend.list_directory(handle, "/workspace") == [("link-to-dir", False)]

    def test_list_directory_uses_the_native_api(self, backend, fake):
        handle, sandbox = _created(backend, fake)

        backend.list_directory(handle, "/workspace")

        assert ("list_files", "/workspace") in sandbox.calls
        assert not any(call[0] == "exec" for call in sandbox.calls)

    def test_read_file_stays_on_the_shell_path(self, backend, fake):
        """
        Not overridden on purpose: Modal's ``read_bytes`` takes no length, so it cannot honour
        ``max_bytes``. The inherited implementation caps inside the guest with ``head -c``.
        """
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(stdout=[b"7\ncGF5bG9hZA==\n"])

        assert backend.read_file(handle, "/workspace/out.txt", max_bytes=1024) == b"payload"
        assert any(call[0] == "exec" for call in sandbox.calls)
        assert not any(call[0] == "read_bytes" for call in sandbox.calls)

    def test_missing_file_is_recoverable(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.filesystem_error = fake.exception.SandboxFilesystemNotFoundError("no such path")

        with pytest.raises(SandboxError) as caught:
            backend.list_directory(handle, "/workspace/nope")
        assert not isinstance(caught.value, SandboxTerminalError)

    def test_dead_sandbox_during_a_file_operation_is_terminal(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.filesystem_error = fake.exception.SandboxTerminatedError("gone")

        with pytest.raises(SandboxTerminalError):
            backend.write_file(handle, "/workspace/out.txt", b"x")


class TestClampedExpiry:
    """
    A command clamped to the sandbox's remaining life, which then hits that deadline, has
    stood on the expiry itself.

    Modal reclaims a sandbox some seconds after its deadline passes, so a liveness probe
    taken at that instant can answer "alive" for a sandbox that dies moments later.
    Measured against a live account it did exactly that, four runs out of four: the model
    was told only that its command was slow, and the next tool call then failed the task.
    The clamp is better evidence than the probe because it cannot race.
    """

    def test_a_clamped_deadline_reports_the_sandbox_gone_without_probing(
        self, backend_class, fake, monkeypatch
    ):
        backend = backend_class(sandbox_timeout=600)
        clock = [1000.0]
        monkeypatch.setattr("airflow.providers.common.ai.sandbox.modal.time.monotonic", lambda: clock[0])
        handle, sandbox = _created(backend, fake)
        clock[0] += 500  # 100s of life left, so a 200s command is clamped to it
        sandbox.process = FakeProcess(returncode=-1)
        # Make the probe lie the way the live one did, so the test fails if we consult it.
        sandbox.exec_errors = []

        result = backend.run_command(handle, "sleep 200", timeout=200, max_output_bytes=1024)

        assert result.timed_out is True
        assert result.applied_timeout == 100
        assert result.sandbox_terminated is True, "an expiry the clamp stood on must not need a probe"

    def test_an_unclamped_deadline_still_consults_the_sandbox(self, backend_class, fake, monkeypatch):
        """A command that merely overran its own budget leaves a live sandbox alone."""
        backend = backend_class(sandbox_timeout=3600)
        clock = [1000.0]
        monkeypatch.setattr("airflow.providers.common.ai.sandbox.modal.time.monotonic", lambda: clock[0])
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(returncode=-1)

        result = backend.run_command(handle, "sleep 5", timeout=2, max_output_bytes=1024)

        assert result.timed_out is True
        assert result.sandbox_terminated is False


class TestMalformedHelperReply:
    """
    Modal serves the native file operations from a helper binary it injects into the
    guest, and the SDK parses that helper's output. Code running as root inside the
    sandbox can replace the binary, and a skewed or broken helper misbehaves without
    anyone's help. Either way the SDK raises out of ``json``, not out of
    ``modal.exception``, so the backend has to translate it or the toolset's error
    handling never sees it and the task dies with a traceback the model cannot act on.
    """

    @staticmethod
    def _malformed() -> json.JSONDecodeError:
        return json.JSONDecodeError("Expecting value", "not json", 0)

    def test_write_file_translates_a_malformed_reply(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.filesystem_error = self._malformed()

        with pytest.raises(SandboxError) as caught:
            backend.write_file(handle, "/workspace/out.txt", b"data")

        # Recoverable, not terminal: the shell does not go through the helper.
        assert not isinstance(caught.value, SandboxTerminalError)
        assert "run_command" in str(caught.value)

    def test_list_directory_translates_a_malformed_reply(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.filesystem_error = self._malformed()

        with pytest.raises(SandboxError) as caught:
            backend.list_directory(handle, "/workspace")

        assert not isinstance(caught.value, SandboxTerminalError)
        assert "run_command" in str(caught.value)

    def test_a_vendor_error_is_still_mapped_normally(self, backend, fake):
        # The new branch must not shadow the existing one.
        handle, sandbox = _created(backend, fake)
        sandbox.filesystem_error = fake.exception.SandboxFilesystemNotFoundError(
            "path does not exist: /workspace/missing"
        )

        with pytest.raises(SandboxError) as caught:
            backend.list_directory(handle, "/workspace/missing")

        assert "run_command" not in str(caught.value)


class TestLivenessProbe:
    """
    The probe after a deadline decides whether the handle is kept.

    Only a Modal error is evidence that the sandbox is gone. Anything else raised by the
    probe says nothing about the sandbox, and the command it follows has already produced
    its output, so the handle is kept and the result is reported as a plain timeout.
    """

    def test_a_non_modal_error_in_the_probe_keeps_the_handle(self, backend, fake, caplog):
        caplog.set_level(logging.DEBUG, logger="airflow.providers.common.ai.sandbox.modal")
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(returncode=-1)
        # Let the command through, then fail only the probe that follows it.
        sandbox.exec_errors = [None, RuntimeError("client hiccup")]

        result = backend.run_command(handle, "sleep 5", timeout=2, max_output_bytes=1024)

        assert result.timed_out is True
        assert result.sandbox_terminated is False
        assert "Could not check whether Modal sandbox sb-0 is alive" in caplog.messages
        # The handle is still cached, so the next command needs no lookup and no create.
        fake.Sandbox.from_id_error = AssertionError("a kept handle must not be looked up again")
        sandbox.process = FakeProcess(returncode=0)
        assert backend.run_command(handle, "true", timeout=2, max_output_bytes=1024).exit_code == 0
        assert len(fake.Sandbox.by_id) == 1

    def test_a_modal_error_in_the_probe_drops_the_handle(self, backend, fake):
        handle, sandbox = _created(backend, fake)
        sandbox.process = FakeProcess(returncode=-1)
        sandbox.exec_errors = [None, fake.exception.NotFoundError("gone")]

        result = backend.run_command(handle, "sleep 5", timeout=2, max_output_bytes=1024)

        assert result.sandbox_terminated is True
        # The cached handle is gone, so a later call has to look the sandbox up again.
        fake.Sandbox.from_id_error = fake.exception.NotFoundError("gone")
        with pytest.raises(SandboxTerminalError):
            backend.run_command(handle, "true", timeout=2, max_output_bytes=1024)


class TestDestroy:
    def test_terminates_without_waiting(self, backend, fake):
        """``terminate(wait=True)`` took 31s when measured, and this runs in every teardown."""
        handle, sandbox = _created(backend, fake)

        backend.destroy(handle)

        assert ("terminate", False) in sandbox.calls
        assert sandbox.terminated is True

    def test_is_idempotent(self, backend, fake):
        handle, sandbox = _created(backend, fake)

        backend.destroy(handle)
        backend.destroy(handle)

        assert handle not in backend._tracked

    def test_forgets_a_missing_sandbox_quietly(self, backend):
        backend.destroy("sb-never-existed")

    def test_survives_a_failed_termination(self, backend, fake, caplog):
        """The model's work is already paid for, so a teardown blip must not fail the task."""
        handle, sandbox = _created(backend, fake)
        sandbox.terminate_error = fake.exception.ConnectionError("blip")

        backend.destroy(handle)

        assert "Could not terminate Modal sandbox sb-0" in caplog.messages

    def test_can_be_called_while_a_command_is_outstanding(self, backend, fake):
        """
        A cancelled tool call leaves a thread inside a Modal call, and teardown runs anyway.

        Threads are not preemptible, so the two overlap. Nothing may deadlock or raise.
        """
        handle, sandbox = _created(backend, fake)
        released = threading.Event()
        entered = threading.Event()

        class BlockingStream:
            def __iter__(self):
                entered.set()
                released.wait(timeout=5)
                yield b"late\n"

        process = FakeProcess(returncode=0)
        process.stdout = BlockingStream()
        sandbox.process = process
        result: list = []
        worker = threading.Thread(
            target=lambda: result.append(
                backend.run_command(handle, "slow", timeout=30, max_output_bytes=1024)
            )
        )
        worker.start()
        assert entered.wait(timeout=5)

        backend.destroy(handle)
        released.set()
        worker.join(timeout=10)

        assert not worker.is_alive()
        assert sandbox.terminated is True
        assert len(result) == 1
        assert result[0].exit_code == 0


class TestAttach:
    """
    A task provisions, an agent task attaches, the task destroys. The rules ride on tags.

    The policy itself is tested on the base class; here it is the Modal half: what
    ``create`` stamps, how tags are read and written, and that an attached sandbox's
    remaining life bounds the commands run in it exactly as an owned one's does.
    """

    @pytest.fixture
    def backend(self, backend_class):
        # No idle timeout: a backend provisioning a sandbox for attaching refuses one.
        return backend_class(app_name="test-app", sandbox_timeout=600)

    @pytest.fixture
    def wall_clock(self):
        with time_machine.travel(1_000_000, tick=False):
            yield

    def test_create_stamps_the_owner_and_the_expiry(self, backend, fake, wall_clock):
        _, sandbox = _created(backend, fake, SandboxSpec(owner="my_dag/manual__1"))

        tags = sandbox.create_kwargs["tags"]
        assert tags[OWNER_TAG] == "my_dag/manual__1"
        # Wall clock, whole seconds: the process that attaches later has no access to
        # this one's monotonic clock.
        assert tags[EXPIRES_AT_TAG] == str(1_000_000 + 600)

    def test_a_spec_without_an_owner_stamps_no_owner(self, backend, fake):
        _, sandbox = _created(backend, fake, SandboxSpec())

        assert OWNER_TAG not in sandbox.create_kwargs["tags"]
        assert EXPIRES_AT_TAG in sandbox.create_kwargs["tags"]

    def test_create_stamps_the_network_policy_so_an_attacher_can_describe_it(self, backend, fake):
        spec = SandboxSpec(block_network=True, allow_egress_to_cidrs=["1.1.1.1/32"], owner="o")

        _, sandbox = _created(backend, fake, spec)

        assert decode_network_policy(sandbox.create_kwargs["tags"][NETWORK_TAG]) == SandboxSpec(
            block_network=True, allow_egress_to_cidrs=["1.1.1.1/32"]
        )

    def test_an_owner_is_refused_when_idle_reclamation_would_beat_the_attacher(self, backend_class):
        # The sandbox sits idle between the provisioning task and the agent task, and
        # again through a review wait; an idle timeout would reclaim it in the first gap.
        backend = backend_class(app_name="test-app", sandbox_timeout=600, idle_timeout=60)

        with pytest.raises(SandboxTerminalError, match="idle_timeout=60"):
            backend.create(spec=SandboxSpec(owner="o"))

    def test_reserved_keys_overwrite_the_authors_tags(self, backend_class, fake):
        # An author's tag of a reserved name would let a sandbox claim an owner it was
        # never provisioned for, so the backend's own value wins.
        backend = backend_class(tags={OWNER_TAG: "forged", "team": "data"})

        _, sandbox = _created(backend, fake, SandboxSpec(owner="my_dag/run"))

        assert sandbox.create_kwargs["tags"][OWNER_TAG] == "my_dag/run"
        assert sandbox.create_kwargs["tags"]["team"] == "data"

    def test_attach_and_release_round_trip_through_the_tags(self, backend, fake, wall_clock):
        handle, sandbox = _created(backend, fake, SandboxSpec(owner="my_dag/run"))

        attached = backend.attach(handle, owner="my_dag/run", holder="my_dag/agent")

        assert attached.remaining_lifetime == 600.0
        assert sandbox.tags[HOLDER_TAG] == "my_dag/agent"
        assert sandbox.tags[OWNER_TAG] == "my_dag/run", (
            "set_tags replaces the set, so the owner must be rewritten"
        )

        backend.release(handle, holder="my_dag/agent")

        assert HOLDER_TAG not in sandbox.tags
        assert sandbox.tags[OWNER_TAG] == "my_dag/run"

    def test_release_forgets_what_attach_cached(self, backend_class, backend, fake):
        # A long-lived backend instance driving many attached runs must not keep a
        # client-bearing Sandbox object per run.
        handle, _ = _created(backend, fake, SandboxSpec(owner="o"))
        attacher = backend_class(app_name="test-app")
        attacher.attach(handle, owner="o", holder="h")
        attacher.run_command(handle, "true", timeout=5, max_output_bytes=1024)

        attacher.release(handle, holder="h")

        assert handle not in attacher._tracked

    def test_an_attached_sandbox_bounds_commands_by_what_its_creator_left(
        self, backend_class, fake, wall_clock, monkeypatch
    ):
        """
        The attaching process is not the one that created the sandbox, so it has no
        expiry of its own to clamp against. The stamped one has to serve, or a 900s
        command in a sandbox with 600s left would die half way through.
        """
        creator = backend_class(app_name="test-app", sandbox_timeout=600)
        handle, sandbox = _created(creator, fake, SandboxSpec(owner="o"))
        monkeypatch.setattr("airflow.providers.common.ai.sandbox.modal.time.monotonic", lambda: 50.0)
        # Another process: a fresh backend whose own lifetime setting is irrelevant.
        attacher = backend_class(app_name="test-app", sandbox_timeout=3600)

        attacher.attach(handle, owner="o", holder="h")
        attacher.run_command(handle, "sleep 900", timeout=900, max_output_bytes=1024)

        exec_call = next(call for call in sandbox.calls if call[0] == "exec")
        assert exec_call[2]["timeout"] == 600

    def test_attaching_to_a_sandbox_that_does_not_exist_is_terminal(self, backend):
        with pytest.raises(SandboxTerminalError, match="gone"):
            backend.attach("sb-nope", owner="o", holder="h")

    def test_the_attachers_own_lifetime_setting_does_not_refuse_a_long_command(
        self, backend_class, fake, wall_clock, monkeypatch
    ):
        # The creator gave the sandbox 3600s; the attacher's backend was built with the
        # default 600 it never used. Its setting says nothing about this sandbox, so the
        # command is clamped to the creator's remaining life, not refused with advice
        # about the wrong backend.
        creator = backend_class(app_name="test-app", sandbox_timeout=3600)
        handle, sandbox = _created(creator, fake, SandboxSpec(owner="o"))
        monkeypatch.setattr("airflow.providers.common.ai.sandbox.modal.time.monotonic", lambda: 50.0)
        attacher = backend_class(app_name="test-app", sandbox_timeout=600)
        attacher.attach(handle, owner="o", holder="h")

        attacher.run_command(handle, "sleep 900", timeout=900, max_output_bytes=1024)

        exec_call = next(call for call in sandbox.calls if call[0] == "exec")
        assert exec_call[2]["timeout"] == 900

    def test_an_attached_sandbox_keeps_its_creators_working_directory(self, backend_class, fake):
        # The attacher was built with the default workdir; the creator chose another.
        # Relative paths in file operations have to follow the shell, which runs in the
        # creator's directory, or the model writes a script it then cannot find. The
        # creator stamped it, so no command runs to find out.
        creator = backend_class(app_name="test-app", workdir="/data")
        handle, sandbox = _created(creator, fake, SandboxSpec(owner="o"))
        attacher = backend_class(app_name="test-app")
        attacher.attach(handle, owner="o", holder="h")

        attacher.write_file(handle, "report.md", b"x")

        assert ("write_bytes", "/data/report.md", b"x") in sandbox.calls
        assert not [call for call in sandbox.calls if call[0] == "exec"]

    def test_an_attached_sandbox_whose_creator_left_the_image_to_decide_is_asked(self, backend_class, fake):
        creator = backend_class(app_name="test-app", workdir=None)
        handle, sandbox = _created(creator, fake, SandboxSpec(owner="o"))
        sandbox.processes = [FakeProcess(stdout=[b"/srv/app\n"])]
        attacher = backend_class(app_name="test-app")
        attacher.attach(handle, owner="o", holder="h")

        attacher.write_file(handle, "report.md", b"x")

        assert ("write_bytes", "/srv/app/report.md", b"x") in sandbox.calls

    def test_a_refused_attach_keeps_nothing(self, backend, fake):
        handle, _ = _created(backend, fake, SandboxSpec(owner="o"))
        attacher = type(backend)(app_name="test-app")

        with pytest.raises(SandboxTerminalError):
            attacher.attach(handle, owner="someone-else", holder="h")

        assert handle not in attacher._tracked

    @pytest.mark.parametrize("handle", [None, "", 42])
    def test_something_that_is_not_a_handle_is_refused_legibly(self, backend, handle):
        # A collecting task on ALL_DONE gets None from a missing XCom; the SDK would fail
        # inside from_id with an AttributeError that names neither the value nor the cause.
        with pytest.raises(SandboxTerminalError, match="is not a sandbox handle"):
            backend.run_command(handle, "true", timeout=5, max_output_bytes=1024)
        with pytest.raises(SandboxTerminalError, match="is not a sandbox handle"):
            backend.destroy(handle)

    def test_a_tags_error_is_translated_like_any_other(self, backend, fake):
        handle, sandbox = _created(backend, fake, SandboxSpec(owner="o"))
        sandbox.get_tags_error = fake.exception.AuthError("bad token")

        with pytest.raises(SandboxTerminalError, match="credentials"):
            backend.attach(handle, owner="o", holder="h")

    def test_a_write_error_is_translated_too(self, backend, fake):
        handle, sandbox = _created(backend, fake, SandboxSpec(owner="o"))
        sandbox.set_tags_error = fake.exception.ConnectionError("blip")

        with pytest.raises(SandboxError):
            backend.attach(handle, owner="o", holder="h")
