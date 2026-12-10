#!/usr/bin/env python3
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
# /// script
# requires-python = ">=3.10"
# ///
"""
Validate what a docs or registry build hands over to ``publish-artifacts-to-s3.yml``.

The builds run from whatever ref they were dispatched on, so their manifests and artifacts are
untrusted input to the publish workflow, which runs main's code with write access to the buckets.
Everything the publish derives a bucket, an S3 key or a command-line argument from passes through
here first: destinations are an enum, the bucket is derived from it rather than read, and every
name that ends up in an S3 key must match a strict pattern.

``plan`` reads the manifests and writes the values the publish jobs use to ``GITHUB_OUTPUT``;
the ``check-*`` commands check the downloaded artifacts before anything is uploaded from them.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

DESTINATIONS = ("live", "staging")
DOCS_KINDS = ("airflow", "providers")
SCHEMAS = ("execution-api", "supervisor", "dag")

# Package folder names in the docs archive and provider ids in the registry.
NAME_PATTERN = re.compile(r"^[a-z0-9][a-z0-9._-]*$")
VERSION_PATTERN = re.compile(r"^[0-9][0-9A-Za-z.+-]*$")
SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
NO_DOCS_EXCLUDED = "no-docs-excluded"

MANIFEST_FILE = "manifest.json"
MANIFEST_PREFIX = "publish-manifest-"
KINDS = ("docs", "registry", "registry-backfill")


class ManifestError(ValueError):
    """A manifest or artifact that the publish workflow must not act on."""


def get_bucket(destination: str) -> str:
    return f"s3://{destination}-docs-airflow-apache-org/"


def check_name(value: object, what: str) -> str:
    if not isinstance(value, str) or not NAME_PATTERN.match(value) or ".." in value:
        raise ManifestError(f"Invalid {what}: {value!r}")
    return value


def check_version(value: object, what: str) -> str:
    if not isinstance(value, str) or not VERSION_PATTERN.match(value) or ".." in value:
        raise ManifestError(f"Invalid {what}: {value!r}")
    return value


def check_choice(value: object, choices: tuple[str, ...], what: str) -> str:
    if value not in choices:
        raise ManifestError(f"Invalid {what}: {value!r}, expected one of {', '.join(choices)}")
    return str(value)


def check_bool(value: object, what: str) -> bool:
    if not isinstance(value, bool):
        raise ManifestError(f"Invalid {what}: {value!r}, expected a boolean")
    return value


def check_sha256(value: object, what: str) -> str:
    # An empty value records that the build found no existing file to merge with.
    if value == "":
        return ""
    if not isinstance(value, str) or not SHA256_PATTERN.match(value):
        raise ManifestError(f"Invalid {what}: {value!r}")
    return value


def get_docs_outputs(manifest: dict) -> dict[str, str]:
    destination = check_choice(manifest.get("destination"), DESTINATIONS, "docs destination")
    exclude_docs = manifest.get("exclude-docs", NO_DOCS_EXCLUDED)
    if not isinstance(exclude_docs, str):
        raise ManifestError(f"Invalid exclude-docs: {exclude_docs!r}")
    excluded = [check_name(name, "excluded docs package") for name in exclude_docs.split()]
    schemas = manifest.get("schemas", {})
    if not isinstance(schemas, dict) or set(schemas) - set(SCHEMAS):
        raise ManifestError(f"Invalid schemas: {schemas!r}")
    outputs = {
        "docs": "true",
        "docs-destination": destination,
        "docs-kind": check_choice(manifest.get("docs-kind"), DOCS_KINDS, "docs kind"),
        "docs-destination-location": f"{get_bucket(destination)}docs/",
        "docs-exclude": " ".join(excluded) or NO_DOCS_EXCLUDED,
        "docs-skip-write-to-stable-folder": (
            "--skip-write-to-stable-folder"
            if check_bool(manifest.get("skip-write-to-stable-folder", False), "skip-write-to-stable-folder")
            else ""
        ),
    }
    for schema in SCHEMAS:
        outputs[f"docs-schema-{schema}"] = str(
            check_bool(schemas.get(schema, False), f"schema {schema}")
        ).lower()
    return outputs


def get_registry_outputs(manifest: dict) -> dict[str, str]:
    destination = check_choice(manifest.get("destination"), DESTINATIONS, "registry destination")
    providers = manifest.get("providers", [])
    if not isinstance(providers, list):
        raise ManifestError(f"Invalid registry providers: {providers!r}")
    return {
        "registry": "true",
        "registry-destination": destination,
        "registry-bucket": f"{get_bucket(destination)}registry/",
        "registry-providers": " ".join(check_name(p, "registry provider") for p in providers),
        "registry-providers-sha256": check_sha256(
            manifest.get("existing-providers-sha256", ""), "existing-providers-sha256"
        ),
        "registry-modules-sha256": check_sha256(
            manifest.get("existing-modules-sha256", ""), "existing-modules-sha256"
        ),
    }


def get_backfill_outputs(manifest: dict) -> dict[str, str]:
    destination = check_choice(manifest.get("destination"), DESTINATIONS, "backfill destination")
    entries = manifest.get("provider-versions")
    if not isinstance(entries, list) or not entries:
        raise ManifestError(f"Invalid provider-versions: {entries!r}")
    pairs = []
    for entry in entries:
        if not isinstance(entry, dict):
            raise ManifestError(f"Invalid provider-versions entry: {entry!r}")
        provider = check_name(entry.get("provider"), "backfill provider")
        version = check_version(entry.get("version"), "backfill version")
        pairs.append(f"{provider}/{version}")
    return {
        "backfill": "true",
        "backfill-destination": destination,
        "backfill-bucket": f"{get_bucket(destination)}registry/",
        "backfill-provider-versions": " ".join(pairs),
    }


OUTPUT_BUILDERS = {
    "docs": get_docs_outputs,
    "registry": get_registry_outputs,
    "registry-backfill": get_backfill_outputs,
}


def find_manifests(manifests_dir: Path) -> dict[Path, str | None]:
    """
    Return each manifest file with the kind its artifact name gives, if it has one.

    actions/download-artifact puts each artifact matching a pattern in a folder named after it,
    except when only one matches: that one is extracted into the target folder itself.
    """
    if not manifests_dir.is_dir():
        return {}
    if (manifests_dir / MANIFEST_FILE).exists():
        return {manifests_dir / MANIFEST_FILE: None}
    manifests: dict[Path, str | None] = {}
    for entry in sorted(manifests_dir.iterdir()):
        kind = entry.name.removeprefix(MANIFEST_PREFIX)
        if kind == entry.name or kind not in KINDS:
            raise ManifestError(f"Unexpected manifest artifact: {entry.name!r}")
        manifests[entry / MANIFEST_FILE] = kind
    return manifests


def build_plan(manifests_dir: Path) -> dict[str, str]:
    """Return the publish plan for every manifest found, keyed by GITHUB_OUTPUT name."""
    outputs = {"docs": "false", "registry": "false", "backfill": "false"}
    for manifest_file, artifact_kind in find_manifests(manifests_dir).items():
        try:
            manifest = json.loads(manifest_file.read_text())
        except (OSError, json.JSONDecodeError) as e:
            raise ManifestError(f"Cannot read {manifest_file}: {e}") from e
        kind = manifest.get("kind") if isinstance(manifest, dict) else None
        if kind not in KINDS or artifact_kind not in (None, kind):
            raise ManifestError(f"{manifest_file} does not describe a {artifact_kind or 'known'} publish")
        outputs.update(OUTPUT_BUILDERS[kind](manifest))
    return outputs


def check_docs_archive(archive_dir: Path) -> None:
    """Check that the docs archive holds only package folders with plain version names."""
    entries = list(archive_dir.iterdir()) if archive_dir.is_dir() else []
    if not entries:
        raise ManifestError(f"No docs found in {archive_dir}")
    for package_dir in entries:
        check_name(package_dir.name, "docs package folder")
        if package_dir.is_symlink() or not package_dir.is_dir():
            raise ManifestError(f"Not a package folder: {package_dir}")
        stable_file = package_dir / "stable.txt"
        if stable_file.exists():
            check_version(stable_file.read_text().strip(), f"stable version of {package_dir.name}")


def check_registry_backfill(site_dir: Path, provider_versions: str) -> None:
    """Check that the backfill artifacts hold exactly the version pages the manifest lists."""
    expected = {tuple(pair.split("/", 1)) for pair in provider_versions.split()}
    top_level = get_child_names(site_dir)
    if top_level != {"providers", "api"} or get_child_names(site_dir / "api") != {"providers"}:
        raise ManifestError(f"{site_dir} must hold only providers/ and api/providers/")
    for root in (site_dir / "providers", site_dir / "api" / "providers"):
        found = {
            (provider, version)
            for provider in get_child_names(root)
            for version in get_child_names(root / provider)
        }
        if found != expected:
            raise ManifestError(f"{root} holds {sorted(found)}, the manifest lists {sorted(expected)}")


def check_registry_providers(providers_json: Path) -> None:
    """Check the provider ids and versions ``breeze registry publish-versions`` builds S3 keys from."""
    try:
        providers = json.loads(providers_json.read_text())["providers"]
    except (OSError, json.JSONDecodeError, KeyError, TypeError) as e:
        raise ManifestError(f"Cannot read the providers of {providers_json}: {e}") from e
    if not isinstance(providers, list) or not providers:
        raise ManifestError(f"No providers in {providers_json}")
    for provider in providers:
        if not isinstance(provider, dict):
            raise ManifestError(f"Invalid provider entry: {provider!r}")
        check_name(provider.get("id"), "registry provider id")
        check_version(provider.get("version"), f"version of registry provider {provider.get('id')}")


def get_child_names(directory: Path) -> set[str]:
    """Return the names of the subdirectories, failing on anything else, symbolic links included."""
    if directory.is_symlink() or not directory.is_dir():
        raise ManifestError(f"Not a directory: {directory}")
    names = set()
    for child in directory.iterdir():
        if child.is_symlink() or not child.is_dir():
            raise ManifestError(f"Unexpected file: {child}")
        names.add(child.name)
    return names


def write_outputs(outputs: dict[str, str]) -> None:
    lines = [f"{key}={value}" for key, value in outputs.items()]
    output_file = os.environ.get("GITHUB_OUTPUT")
    if output_file:
        with open(output_file, "a") as f:
            f.write("\n".join(lines) + "\n")
    print("\n".join(lines))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    plan = subparsers.add_parser("plan")
    plan.add_argument("--manifests-dir", type=Path, required=True)
    docs = subparsers.add_parser("check-docs-archive")
    docs.add_argument("--archive-dir", type=Path, required=True)
    backfill = subparsers.add_parser("check-registry-backfill")
    backfill.add_argument("--site-dir", type=Path, required=True)
    backfill.add_argument("--provider-versions", required=True)
    registry = subparsers.add_parser("check-registry-providers")
    registry.add_argument("--providers-json", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "plan":
            write_outputs(build_plan(args.manifests_dir))
        elif args.command == "check-docs-archive":
            check_docs_archive(args.archive_dir)
        elif args.command == "check-registry-backfill":
            check_registry_backfill(args.site_dir, args.provider_versions)
        else:
            check_registry_providers(args.providers_json)
    except ManifestError as e:
        print(f"::error::{e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
