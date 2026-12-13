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
import pathlib
import subprocess
import sys
from functools import cache, cached_property
from urllib.request import urlopen

import boto3
from botocore.exceptions import ClientError
from packaging.version import Version

from airflow_breeze.global_constants import (
    PACKAGES_METADATA_EXCLUDE_NAMES,
    PACKAGES_METADATA_EXCLUDE_VERSIONS,
)
from airflow_breeze.utils.console import console_print
from airflow_breeze.utils.parallel import check_async_run_results, run_with_pool

PROVIDER_NAME_FORMAT = "apache-airflow-providers-{}"

NON_SHORT_NAME_PACKAGES = [
    "apache-airflow",
    "apache-airflow-ctl",
    "apache-airflow-mypy",
    "docker-stack",
    "helm-chart",
    "java-sdk",
    "task-sdk",
    "ts-sdk",
]


@cache
def get_s3_client():
    return boto3.client("s3")


@cache
def get_cloudfront_client():
    return boto3.client("cloudfront")


class VersionError:
    """Class to track version errors during processing."""

    version_error: bool = False

    @staticmethod
    def has_any_error() -> bool:
        return VersionError.version_error

    @staticmethod
    def set_version_error(value: bool):
        VersionError.version_error = value


def get_cloudfront_distribution(destination_location):
    if "live-docs" in destination_location:
        return "E26P75MP9PMULE"
    return "E197MS0XRJC5F3"


class S3DocsPublish:
    def __init__(
        self,
        source_dir_path: str,
        destination_location: str,
        exclude_docs: str,
        dry_run: bool = False,
        overwrite: bool = False,
        parallelism: int = 1,
        skip_write_to_stable_folder: bool = False,
        skip_packages_metadata: bool = False,
    ):
        self.source_dir_path = source_dir_path
        self.destination_location = destination_location
        self.exclude_docs = exclude_docs
        self.dry_run = dry_run
        self.overwrite = overwrite
        self.parallelism = parallelism
        self.source_dest_mapping: list[tuple[str, str]] = []
        self.skip_write_to_stable_folder = skip_write_to_stable_folder
        self.skip_packages_metadata = skip_packages_metadata

    @cached_property
    def get_all_docs(self):
        console_print(f"[info]Getting all docs from {self.source_dir_path}\n")
        try:
            all_docs = os.listdir(self.source_dir_path)
        except FileNotFoundError:
            console_print(f"[error]No docs found in {self.source_dir_path}\n")
            sys.exit(1)
        return all_docs

    @cached_property
    def get_all_excluded_docs(self):
        if not self.exclude_docs:
            return []
        excluded_docs = self.exclude_docs.split(" ")

        # We remove `no-docs-excluded` string, this will be send from github workflows input as default value.
        if "no-docs-excluded" in excluded_docs:
            excluded_docs.remove("no-docs-excluded")
        return excluded_docs

    @cached_property
    def get_all_eligible_docs(self):
        """
        It excludes the docs that are in the exclude list
        """
        non_eligible_docs = []

        for excluded_doc in self.get_all_excluded_docs:
            if excluded_doc in NON_SHORT_NAME_PACKAGES:
                non_eligible_docs.append(excluded_doc)
                continue

            for doc in self.get_all_docs:
                excluded_provider_name = PROVIDER_NAME_FORMAT.format(excluded_doc.replace(".", "-"))
                if doc == excluded_provider_name:
                    non_eligible_docs.append(doc)
                    continue

        docs_to_process = list(set(self.get_all_docs) - set(non_eligible_docs))
        if not docs_to_process:
            console_print("[error]No eligible docs found, all docs are excluded\n")
            sys.exit(1)

        return docs_to_process

    def doc_exists(self, s3_bucket_doc_location: str) -> bool:
        bucket, key = self.get_bucket_key(s3_bucket_doc_location)
        response = get_s3_client().list_objects_v2(Bucket=bucket, Prefix=key)

        return response["KeyCount"] > 0

    def _can_update_stable(self, package: str, version: str) -> bool:
        """Refuse to replace newer stable docs or docs whose version is unknown."""
        destination = f"{self.destination_location.rstrip('/')}/{package}/"
        bucket, prefix = self.get_bucket_key(destination)
        try:
            response = get_s3_client().get_object(Bucket=bucket, Key=prefix + "stable/version.txt")
        except ClientError as error:
            if error.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
                raise
            if self.doc_exists(destination + "stable/"):
                raise RuntimeError(
                    f"Cannot determine the published stable version for {package}. "
                    "Verify the deployed version and initialize stable/version.txt before publishing."
                ) from error
            return True
        else:
            body = response["Body"]
            try:
                published = body.read().decode("utf-8").strip()
            finally:
                body.close()

        def comparable(value: str) -> Version:
            if package == "java-sdk" and value.endswith("-SNAPSHOT"):
                value = value.removesuffix("-SNAPSHOT") + ".dev0"
            return Version(value)

        if comparable(version) < comparable(published):
            console_print(
                f"[info]Keeping stable docs for {package} at {published}; "
                f"publishing {version} only to its versioned directory.\n"
            )
            return False
        return True

    def _verify_markdown_index(self, source: str, destination: str) -> None:
        """Check the uploaded index through an authenticated S3 HTTP GET."""
        index = pathlib.Path(source) / "index.html.md"
        if not index.is_file():
            return
        bucket, prefix = self.get_bucket_key(destination.rstrip("/") + "/")
        url = get_s3_client().generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket, "Key": prefix + "index.html.md"},
            ExpiresIn=60,
        )
        # Check the origin directly: a CDN may still cache a previous 404 or old metadata.
        with urlopen(url, timeout=30) as response:
            if response.status != 200:
                raise RuntimeError(f"Markdown index did not return HTTP 200: {destination}")
            if (
                response.headers.get_content_type() != "text/markdown"
                or response.headers.get_content_charset() != "utf-8"
            ):
                raise RuntimeError(f"Incorrect Markdown content type at {destination}")
            if response.read() != index.read_bytes():
                raise RuntimeError(f"Published Markdown index differs from {index}")

    def sync_docs_to_s3(self, source: str, destination: str):
        if self.dry_run:
            console_print(f"Dry run enabled, skipping sync operation {source} to {destination}")
            return (0, "")
        console_print(f"[info]Syncing {source} to {destination}\n")
        source_path = pathlib.Path(source)
        # A source may be a package archive containing several versions.
        has_markdown = next(source_path.rglob("*.md"), None) is not None
        commands = [["aws", "s3", "sync", "--delete", source, destination]]
        if has_markdown:
            # Keep deletion in the ordinary sync. Re-upload Markdown even when its bytes
            # are unchanged so existing objects also receive the corrected metadata.
            commands.append(
                [
                    "aws",
                    "s3",
                    "cp",
                    source,
                    destination,
                    "--recursive",
                    "--exclude",
                    "*",
                    "--include",
                    "*.md",
                    "--content-type",
                    "text/markdown; charset=utf-8",
                ]
            )
        for command in commands:
            result = subprocess.run(command, check=False, capture_output=True, text=True)
            if result.returncode:
                return (result.returncode, result.stderr)
        try:
            if has_markdown:
                for index in source_path.rglob("index.html.md"):
                    relative_parent = index.parent.relative_to(source_path).as_posix()
                    target = destination.rstrip("/") + "/"
                    if relative_parent != ".":
                        target += relative_parent + "/"
                    self._verify_markdown_index(str(index.parent), target)
            if destination.endswith("/stable/"):
                # Stable mappings use a versioned directory as their source. Write the
                # marker only after the upload and its Markdown checks have succeeded.
                version = source_path.name
                bucket, prefix = self.get_bucket_key(destination)
                get_s3_client().put_object(
                    Bucket=bucket,
                    Key=prefix + "version.txt",
                    Body=(version + "\n").encode("utf-8"),
                    ContentType="text/plain; charset=utf-8",
                )
        except Exception as error:
            return (1, f"Post-publish verification failed for {destination}: {error}")
        return (0, "")

    def publish_stable_version_docs(self):
        """
        Publish stable version docs to S3. The source dir should have a stable.txt file and it
        publishes to two locations: one with the version folder and another with stable folder
        ex:
        docs/apache-airflow-providers-apache-cassandra/1.0.0
        docs/apache-airflow-providers-apache-cassandra/stable
        """

        for doc in self.get_all_eligible_docs:
            # PACKAGES_METADATA_EXCLUDE_NAMES has no stable versions so we copy them directly
            if doc not in PACKAGES_METADATA_EXCLUDE_NAMES:
                stable_file_path = f"{self.source_dir_path}/{doc}/stable.txt"
                if os.path.exists(stable_file_path):
                    with open(stable_file_path) as stable_file:
                        stable_version = stable_file.read().strip()
                        console_print(f"[info]Stable version: {stable_version} for {doc}\n")
                else:
                    console_print(
                        f"[info]Skipping, stable version file not found for {doc} in {stable_file_path}\n"
                    )
                    continue

                dest_doc_versioned_folder = f"{self.destination_location}/{doc}/{stable_version}/"
                dest_doc_stable_folder = f"{self.destination_location}/{doc}/stable/"

                if self.doc_exists(dest_doc_versioned_folder):
                    if self.overwrite:
                        console_print(f"[info]Overwriting existing version {stable_version} for {doc}\n")
                    else:
                        console_print(
                            f"[info]Skipping doc publish for {doc} as version {stable_version} already exists\n"
                        )
                        continue

                source_dir_doc_path = f"{self.source_dir_path}/{doc}/{stable_version}/"

                self.source_dest_mapping.append((source_dir_doc_path, dest_doc_versioned_folder))

                if not self.skip_write_to_stable_folder and self._can_update_stable(doc, stable_version):
                    self.source_dest_mapping.append((source_dir_doc_path, dest_doc_stable_folder))
            else:
                source_dir_doc_path = f"{self.source_dir_path}/{doc}/"
                dest_doc_versioned_folder = f"{self.destination_location}/{doc}/"
                self.source_dest_mapping.append((source_dir_doc_path, dest_doc_versioned_folder))

        if self.source_dest_mapping:
            self.run_publish()

    def publish_all_docs(self):
        for doc in self.get_all_eligible_docs:
            dest_doc_folder = f"{self.destination_location}/{doc}/"
            if self.doc_exists(dest_doc_folder):
                if self.overwrite:
                    console_print(f"[info]Overwriting existing {dest_doc_folder}\n")
                else:
                    console_print(f"[info]Skipping doc publish for {dest_doc_folder} as already exists\n")
                    continue

            source_dir_doc_path = f"{self.source_dir_path}/{doc}/"
            if doc not in PACKAGES_METADATA_EXCLUDE_NAMES:
                source_path = pathlib.Path(source_dir_doc_path)
                stable_dir = source_path / "stable"
                if stable_dir.exists():
                    raise RuntimeError(
                        f"Archive-wide publishing of {doc} includes a stable directory. "
                        "Use stable-version publishing so its version guard can run."
                    )
                if self.doc_exists(dest_doc_folder + "stable/"):
                    raise RuntimeError(
                        f"Archive-wide publishing would replace or delete stable docs for {doc}. "
                        "Use stable-version publishing instead."
                    )
            self.source_dest_mapping.append((source_dir_doc_path, dest_doc_folder))

        if self.source_dest_mapping:
            self.run_publish()

    def run_publish(self):
        all_params = [
            f"Publish docs from {source} to {destination}" for source, destination in self.source_dest_mapping
        ]

        with run_with_pool(
            parallelism=self.parallelism,
            all_params=all_params,
        ) as (pool, outputs):
            results = [
                pool.apply_async(
                    self.sync_docs_to_s3,
                    kwds={
                        "source": source,
                        "destination": destination,
                    },
                )
                for source, destination in self.source_dest_mapping
            ]

        check_async_run_results(
            results=results,
            success_message="All docs published successfully",
            outputs=outputs,
            include_success_outputs=False,
        )

        if not self.skip_packages_metadata:
            self.generate_packages_metadata()

        if not self.dry_run:
            # Add redirects only for stable destinations selected by the version guard.
            for _, destination in self.source_dest_mapping:
                if destination.endswith("stable/"):
                    self.add_redirect(destination)

    def list_s3_directories(self, s3_path: str) -> list[str]:
        """
        List 'directories' (prefixes) in an S3 path using boto3.
        """
        bucket, prefix = self.get_bucket_key(s3_path.rstrip("/"))
        paginator = get_s3_client().get_paginator("list_objects_v2")
        result = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix + "/", Delimiter="/"):
            for cp in page.get("CommonPrefixes", []):
                result.append(f"s3://{bucket}/" + cp["Prefix"])
        return result

    def generate_packages_metadata(self):
        console_print("[info]Generating packages-metadata.json file\n")

        if self.dry_run:
            console_print("Dry run enabled, skipping packages-metadata.json generation")
            return

        package_versions_map = {}
        s3_docs_path = self.destination_location.rstrip("/") + "/"
        resp = self.list_s3_directories(s3_docs_path)

        for package_path in resp:
            package_name = package_path.replace(s3_docs_path, "").rstrip("/")

            if package_name in PACKAGES_METADATA_EXCLUDE_NAMES:
                continue

            versions = [
                version_path.replace(package_path, "").rstrip("/")
                for version_path in self.list_s3_directories(package_path)
                if version_path.replace(package_path, "").rstrip("/") != "stable"
            ]
            package_versions_map[package_name] = versions

        all_packages_infos = self.dump_docs_package_metadata(package_versions_map)

        bucket, _ = self.get_bucket_key(self.destination_location)

        console_print("[info]Uploading packages-metadata.json to S3\n")
        get_s3_client().put_object(
            Bucket=bucket,
            Key="manifest/packages-metadata.json",
            Body=json.dumps(all_packages_infos, indent=2),
            ContentType="application/json",
        )
        console_print("[success]packages-metadata.json file generated successfully\n")
        distribution_id = get_cloudfront_distribution(self.destination_location)
        console_print(
            f"[info]Invalidating CloudFront cache for the uploaded files: distribution id {distribution_id}\n"
        )
        get_cloudfront_client().create_invalidation(
            DistributionId=distribution_id,
            InvalidationBatch={
                "Paths": {
                    "Quantity": 1,
                    "Items": ["/*"],
                },
                "CallerReference": str(int(os.environ.get("GITHUB_RUN_ID", str(0)))),
            },
        )
        console_print(f"[success]CloudFront cache request invalidated successfully: {distribution_id}\n")

    def dump_docs_package_metadata(self, package_versions: dict[str, list[str]]):
        all_packages_infos = []
        for package_name, versions in package_versions.items():
            all_versions = self.get_latest_minor_versions(package_name, versions)
            # A package with only development builds, such as Java SDK snapshots, has no release yet.
            if not all_versions:
                console_print(f"[warning]No released versions of {package_name}; left out of the metadata\n")
                continue
            all_packages_infos.append(
                {
                    "package-name": package_name,
                    "all-versions": all_versions,
                    "stable-version": all_versions[-1],
                }
            )
        return all_packages_infos

    @staticmethod
    def get_latest_minor_versions(package_name: str, versions: list[str]) -> list[str]:
        from packaging.version import Version

        console_print(f"[info]Getting package versions for {package_name} from:\n")
        console_print(versions)
        all_versions: list[Version] = []
        excluded_versions = PACKAGES_METADATA_EXCLUDE_VERSIONS.get(package_name, [])
        for v in versions:
            if v in excluded_versions:
                console_print(f"[info]Skipping excluded version {package_name}/{v}\n")
                continue
            try:
                all_versions.append(Version(v))
            except ValueError as e:
                console_print(f"[error]Invalid version {v}: {e}\n")
                VersionError.set_version_error(True)
        all_versions.sort(reverse=True)
        minor_versions: list[str] = []
        good_versions = []
        for version in all_versions:
            minor_version = str(version.major) + "." + str(version.minor)
            if minor_version not in minor_versions:
                console_print(f"[info]Latest minor version added: {version}\n")
                minor_versions.append(minor_version)
                good_versions.append(str(version))
            else:
                console_print(f"[info]Not latest minor version skipped: {version}\n")
        MAX_VERSIONS = 20
        selected_versions = good_versions[:MAX_VERSIONS][::-1]
        console_print(f"[info]Selected {MAX_VERSIONS} versions for {package_name}:\n")
        console_print(selected_versions)
        return selected_versions

    @staticmethod
    def get_bucket_key(bucket_path: str) -> tuple[str, str]:
        parts = bucket_path[5:].split("/", 1)
        bucket = parts[0]
        key = parts[1]
        return bucket, key

    def add_redirect(self, path: str):
        """
        Add redirects for the docs to the S3 bucket
        ex: The redirect will be placed in the docs/{package}/index.html
        """
        bucket, key = self.get_bucket_key(path)

        redirect_path = f"/{key}index.html"
        s3_key = key.replace("stable/", "") + "index.html"

        console_print(f"[info]Adding redirect {redirect_path} in {s3_key}\n")

        html_body = f"""<!DOCTYPE html>
<html>
   <head><meta http-equiv="refresh" content="1; url={redirect_path}" /></head>
   <body></body>
</html>"""

        get_s3_client().put_object(
            Bucket=bucket,
            Key=s3_key,
            Body=html_body,
            ContentType="text/html",
        )


# Maps the published schema sub-directory to the field in the generated JSON
# document that carries the version date (``YYYY-MM-DD``).
SCHEMA_VERSION_FIELDS: dict[str, str] = {
    "execution-api": "info.version",
    "supervisor-schema": "api_version",
    "dag": "version",
}


def _read_nested_field(payload: dict, dotted_field: str) -> str:
    value: object = payload
    for part in dotted_field.split("."):
        if not isinstance(value, dict):
            raise KeyError(dotted_field)
        value = value[part]
    return str(value)


def _publish_single_schema(
    *,
    destination_location: str,
    schema_type: str,
    schema_path: pathlib.Path,
    overwrite: bool,
    dry_run: bool,
) -> bool:
    """
    Publish a single dated schema file under *destination_location*.

    :returns: A boolean representing whether something was actually uploaded.
    """
    if not schema_path.exists():
        console_print(f"[error]Schema file not found: {schema_path}\n")
        sys.exit(1)

    with schema_path.open() as f:
        payload = json.load(f)
    version = _read_nested_field(payload, SCHEMA_VERSION_FIELDS[schema_type])

    destination = f"{destination_location.rstrip('/')}/{schema_type}/{version}.json"
    bucket, key = S3DocsPublish.get_bucket_key(destination)

    already_published = get_s3_client().list_objects_v2(Bucket=bucket, Prefix=key).get("KeyCount", 0) > 0
    if already_published and not overwrite:
        console_print(
            f"[info]Skipping {destination} — version {version} already published "
            "(pass --overwrite to replace it).\n"
        )
        return False

    if dry_run:
        console_print(f"[info]Dry run: would upload {schema_path} to {destination}\n")
        return False

    console_print(f"[info]Publishing {schema_type} version {version} to {destination}\n")
    get_s3_client().put_object(
        Bucket=bucket,
        Key=key,
        Body=schema_path.read_bytes(),
        ContentType="application/json",
    )
    console_print(f"[success]Published {destination}\n")
    return True


def _invalidate_schemas_cache(destination_location: str) -> None:
    distribution_id = get_cloudfront_distribution(destination_location)
    _, base_prefix = S3DocsPublish.get_bucket_key(destination_location.rstrip("/"))
    invalidation_path = f"/{base_prefix}/*"
    console_print(
        f"[info]Invalidating CloudFront cache for {invalidation_path}: distribution id {distribution_id}\n"
    )
    get_cloudfront_client().create_invalidation(
        DistributionId=distribution_id,
        InvalidationBatch={
            "Paths": {"Quantity": 1, "Items": [invalidation_path]},
            "CallerReference": f"schemas-{os.environ.get('GITHUB_RUN_ID', '0')}",
        },
    )
    console_print(f"[success]CloudFront cache invalidation requested: {distribution_id}\n")


def publish_schemas_to_s3(
    *,
    destination_location: str,
    execution_api_schema: pathlib.Path | None,
    supervisor_schema: pathlib.Path | None,
    dag_schema: pathlib.Path | None = None,
    overwrite: bool = False,
    dry_run: bool = False,
) -> None:
    """Publish generated schema artifacts under *destination_location*.

    ``destination_location`` is an ``s3://<bucket>/<prefix>/`` location (e.g.
    ``s3://live-docs-airflow-apache-org/schemas/``); each schema is written to
    ``<prefix>/<schema-type>/<version>.json`` and the ``<prefix>`` is invalidated
    in CloudFront afterwards.
    """
    to_publish: list[tuple[str, pathlib.Path]] = []
    if execution_api_schema:
        to_publish.append(("execution-api", execution_api_schema))
    if supervisor_schema:
        to_publish.append(("supervisor-schema", supervisor_schema))
    if dag_schema:
        to_publish.append(("dag", dag_schema))

    if not to_publish:
        console_print("[error]No schema files provided. Pass --execution-api, --supervisor and/or --dag.\n")
        sys.exit(1)

    uploaded_any = False
    for schema_type, schema_path in to_publish:
        uploaded = _publish_single_schema(
            destination_location=destination_location,
            schema_type=schema_type,
            schema_path=schema_path,
            overwrite=overwrite,
            dry_run=dry_run,
        )
        uploaded_any = uploaded_any or uploaded

    if uploaded_any and not dry_run:
        _invalidate_schemas_cache(destination_location)
