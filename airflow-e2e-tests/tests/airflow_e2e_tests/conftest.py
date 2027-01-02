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
import subprocess
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from shutil import copyfile, copytree, rmtree

import pytest
from rich.console import Console
from testcontainers.compose import DockerCompose

from airflow_e2e_tests.constants import (
    AIRFLOW_ROOT_PATH,
    AIRFLOW_SERVICES_FOR_PROVIDER_MOUNT,
    AWS_INIT_PATH,
    DOCKER_COMPOSE_HOST_PORT,
    DOCKER_COMPOSE_PATH,
    DOCKER_IMAGE,
    E2E_DAGS_FOLDER,
    E2E_TEST_MODE,
    ELASTICSEARCH_PATH,
    GO_BUILDER_IMAGE,
    GO_COMPOSE_PATH,
    GO_SDK_BIN_PATH,
    GO_SDK_BUNDLE_NAME,
    GO_SDK_DAGS_PATH,
    GO_SDK_DYNAMIC_BUNDLE_NAME,
    GO_SDK_DYNAMIC_BUNDLE_PKG,
    GO_SDK_DYNAMIC_YAML_PATH,
    GO_SDK_EXAMPLE_BUNDLE_PKG,
    GO_SDK_NATIVE_BUNDLE_NAME,
    GO_SDK_NATIVE_BUNDLE_PKG,
    GO_SDK_ROOT_PATH,
    JAVA_COMPOSE_PATH,
    JAVA_DOCKERFILE_PATH,
    JAVA_NATIVE_BUNDLE_LIBS_PATH,
    JAVA_NATIVE_BUNDLE_ROOT_PATH,
    JAVA_SDK_EXAMPLE_DAGS_PATH,
    JAVA_SDK_EXAMPLE_LIBS_PATH,
    JAVA_SDK_MAVEN_CACHE_PATH,
    JAVA_SDK_ROOT_PATH,
    JAVA_TEST_BUNDLE_DAGS_PATH,
    JAVA_TEST_BUNDLE_LIBS_PATH,
    JAVA_TEST_BUNDLE_ROOT_PATH,
    KAFKA_DIR_PATH,
    LANG_SDK_NATIVE_TOOLCHAIN,
    LANG_SDK_STATE_STORE_RETENTION_DAYS,
    LANG_SDK_XCOM_OBJECT_STORAGE_COMPOSE_PATH,
    LOCALSTACK_PATH,
    LOGS_FOLDER,
    NODE_IMAGE,
    OPENLINEAGE_COMPAT_DB_COMPOSE_PATH,
    OPENLINEAGE_COMPOSE_PATH,
    OPENSEARCH_PATH,
    PROVIDERS_MOUNT_CONTAINER_PATH,
    PROVIDERS_ROOT_PATH,
    SCALA_SPARK_EXAMPLE_DAGS_PATH,
    SCALA_SPARK_EXAMPLE_LIBS_PATH,
    TEST_REPORT_FILE,
    TS_COMPOSE_PATH,
    TS_SDK_BUILD_HOME_PATH,
    TS_SDK_EXAMPLE_PATH,
    TS_SDK_ROOT_PATH,
    XCOM_BUCKET,
    YAML_DAG_COMPOSE_PATH,
    YAML_DAGS_PATH,
)

from tests_common.test_utils.fernet import generate_fernet_key_string

console = Console(width=400, color_system="standard")


class _E2ETestState:
    compose_instance: DockerCompose | None = None
    airflow_logs_path: Path | None = None
    airflow_dags_path: Path | None = None


def _is_image_present_locally(image: str) -> bool:
    return (
        subprocess.run(["docker", "image", "inspect", image], capture_output=True, check=False).returncode
        == 0
    )


# Every mode that composes localstack.yml points the AWS SDK at it this way; the
# connection each mode's Dags use is set next to the rest of that mode's config.
LOCALSTACK_AWS_ENV = "AWS_DEFAULT_REGION=us-east-1\nAWS_ENDPOINT_URL_S3=http://localstack:4566\n"
# The search backend modes rotate an asset watcher's file after every line, and the triggerer uploads each
# rotated file, so a watcher's lines reach remote logging while it runs.
WATCHER_LOG_ROTATION_ENV = "AIRFLOW__TRIGGERER__WATCHER_LOG_MAX_BYTES=1\n"


def _copy_localstack_files(tmp_dir):
    """Copy localstack compose file and init script into the temp directory."""
    copyfile(LOCALSTACK_PATH, tmp_dir / "localstack.yml")

    copyfile(AWS_INIT_PATH, tmp_dir / "init-aws.sh")
    current_permissions = os.stat(tmp_dir / "init-aws.sh").st_mode
    os.chmod(tmp_dir / "init-aws.sh", current_permissions | 0o111)


def _copy_elasticsearch_files(tmp_dir):
    """Copy Elasticsearch compose file into the temp directory."""
    copyfile(ELASTICSEARCH_PATH, tmp_dir / "elasticsearch.yml")


def _copy_opensearch_files(tmp_dir):
    """Copy OpenSearch compose file into the temp directory."""
    copyfile(OPENSEARCH_PATH, tmp_dir / "opensearch.yml")


def _setup_s3_integration(dot_env_file, tmp_dir):
    _copy_localstack_files(tmp_dir)

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        f"{LOCALSTACK_AWS_ENV}"
        "AIRFLOW__LOGGING__REMOTE_LOGGING=true\n"
        "AIRFLOW_CONN_AWS_S3_LOGS=aws://test:test@\n"
        "AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID=aws_s3_logs\n"
        "AIRFLOW__LOGGING__DELETE_LOCAL_LOGS=true\n"
        "AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER=s3://test-airflow-logs\n"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)


def _setup_elasticsearch_integration(dot_env_file, tmp_dir):
    _copy_elasticsearch_files(tmp_dir)

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        "AIRFLOW__LOGGING__REMOTE_LOGGING=true\n"
        "AIRFLOW__ELASTICSEARCH__HOST=http://elasticsearch:9200\n"
        "AIRFLOW__ELASTICSEARCH__WRITE_STDOUT=false\n"
        "AIRFLOW__ELASTICSEARCH__JSON_FORMAT=true\n"
        "AIRFLOW__ELASTICSEARCH__WRITE_TO_ES=true\n"
        "AIRFLOW__ELASTICSEARCH__TARGET_INDEX=airflow-e2e-logs\n"
        f"{WATCHER_LOG_ROTATION_ENV}"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)


def _setup_opensearch_integration(dot_env_file, tmp_dir):
    _copy_opensearch_files(tmp_dir)

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        "AIRFLOW__LOGGING__REMOTE_LOGGING=true\n"
        "AIRFLOW__OPENSEARCH__HOST=http://opensearch:9200\n"
        "AIRFLOW__OPENSEARCH__PORT=9200\n"
        "AIRFLOW__OPENSEARCH__USERNAME=admin\n"
        "AIRFLOW__OPENSEARCH__PASSWORD=admin\n"
        "AIRFLOW__OPENSEARCH__WRITE_STDOUT=false\n"
        "AIRFLOW__OPENSEARCH__JSON_FORMAT=true\n"
        "AIRFLOW__OPENSEARCH__WRITE_TO_OS=true\n"
        "AIRFLOW__OPENSEARCH__TARGET_INDEX=airflow-e2e-logs\n"
        "AIRFLOW__OPENSEARCH__HOST_FIELD=host\n"
        "AIRFLOW__OPENSEARCH__OFFSET_FIELD=offset\n"
        f"{WATCHER_LOG_ROTATION_ENV}"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)


def _copy_kafka_files(tmp_dir):
    """Copy the Kafka compose file and broker init script into the temp directory."""
    copyfile(KAFKA_DIR_PATH.parent / "kafka.yml", tmp_dir / "kafka.yml")

    kafka_dir = tmp_dir / "kafka"
    kafka_dir.mkdir()
    copyfile(KAFKA_DIR_PATH / "update_run.sh", kafka_dir / "update_run.sh")
    current_permissions = os.stat(kafka_dir / "update_run.sh").st_mode
    os.chmod(kafka_dir / "update_run.sh", current_permissions | 0o111)


def _write_providers_mount_override(tmp_dir: Path, providers: list[str]) -> list[str]:
    """Write a docker-compose override that bind-mounts in-tree provider sources.

    Each entry in ``providers`` is a provider id with dot-separated path segments (e.g.
    ``"apache.kafka"``). The host source ``providers/<dotted/as/slashes>`` is mounted
    read-only into every airflow service at ``<PROVIDERS_MOUNT_CONTAINER_PATH>/<dashed>``.
    Returns the list of in-container paths suitable for ``_PIP_ADDITIONAL_REQUIREMENTS``
    so pip installs the in-tree (latest, possibly unreleased) provider instead of the
    PyPI release.
    """
    in_container_paths: list[str] = []
    volume_entries: list[str] = []
    for provider_id in providers:
        host_path = PROVIDERS_ROOT_PATH / provider_id.replace(".", "/")
        if not host_path.is_dir():
            raise RuntimeError(f"Provider source directory not found: {host_path}")
        container_path = f"{PROVIDERS_MOUNT_CONTAINER_PATH}/{provider_id.replace('.', '-')}"
        in_container_paths.append(container_path)
        volume_entries.append(f"      - {host_path}:{container_path}:ro")

    volumes_block = "\n".join(volume_entries)
    services_block = "\n".join(
        f"  {svc}:\n    volumes:\n{volumes_block}" for svc in AIRFLOW_SERVICES_FOR_PROVIDER_MOUNT
    )
    (tmp_dir / "providers-mount.yml").write_text(f"---\nservices:\n{services_block}\n")
    return in_container_paths


def _setup_event_driven_integration(dot_env_file, tmp_dir):
    _copy_kafka_files(tmp_dir)

    # Install kafka and common-messaging providers from the in-tree sources so the
    # test exercises the latest code even before a PyPI release is cut.
    provider_paths = _write_providers_mount_override(tmp_dir, ["apache.kafka", "common.messaging"])

    kafka_conn = json.dumps(
        {
            "conn_type": "kafka",
            "extra": {
                "bootstrap.servers": "broker:29092",
                "group.id": "kafka_default_group",
                "security.protocol": "PLAINTEXT",
                "enable.auto.commit": False,
                "auto.offset.reset": "latest",
            },
        }
    )

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        f"AIRFLOW_CONN_KAFKA_DEFAULT='{kafka_conn}'\n"
        f"_PIP_ADDITIONAL_REQUIREMENTS={' '.join(provider_paths)}\n"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)


def _create_kafka_topics(compose_instance):
    """Create Kafka topics required by the event-driven Dag."""
    for topic in ("fizz_buzz", "dlq"):
        compose_instance.exec_in_container(
            command=[
                "kafka-topics",
                "--bootstrap-server",
                "broker:29092",
                "--create",
                "--topic",
                topic,
                "--partitions",
                "1",
                "--replication-factor",
                "1",
                "--if-not-exists",
            ],
            service_name="broker",
        )


# XComObjectStorageBackend requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY as env vars
# because `universal-path` uses boto3's native S3 client, which relies on environment variables
# for authentication rather than parsing credentials from the connection URI
_XCOM_OBJECT_STORAGE_ENV = (
    "AWS_ACCESS_KEY_ID=test\n"
    "AWS_SECRET_ACCESS_KEY=test\n"
    f"{LOCALSTACK_AWS_ENV}"
    "AIRFLOW_CONN_AWS_DEFAULT=aws://test:test@\n"
    "AIRFLOW__CORE__XCOM_BACKEND=airflow.providers.common.io.xcom.backend.XComObjectStorageBackend\n"
    f"AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_PATH=s3://aws_default@{XCOM_BUCKET}/xcom\n"
    "AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_THRESHOLD=0\n"
    "_PIP_ADDITIONAL_REQUIREMENTS=apache-airflow-providers-amazon[s3fs]\n"
)


def _setup_xcom_object_storage_integration(dot_env_file, tmp_dir):
    _copy_localstack_files(tmp_dir)

    dot_env_file.write_text(f"AIRFLOW_UID={os.getuid()}\n{_XCOM_OBJECT_STORAGE_ENV}")
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)


# Spark normally injects these JVM options through its own launcher; the raw
# JavaCoordinator launch bypasses that, so the bundle must carry them itself.
# This mirrors org.apache.spark.launcher.JavaModuleOptions.defaultModuleOptions()
# verbatim for the pinned Spark 3.5.8 (java-sdk/scala_spark_example/build.gradle).
# A partial set passes the toy aggregation here but breaks real Spark code paths
# (Kryo -> java.lang.reflect, off-heap cleaner -> jdk.internal.ref, charset ->
# sun.nio.cs, Kerberos -> sun.security.krb5); keep it in sync if Spark is bumped.
# The user-facing writeup lives in java-sdk/scala_spark_example/README.md.
_SPARK_JAVA_MODULE_OPTIONS = [
    "-XX:+IgnoreUnrecognizedVMOptions",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
    "-Djdk.reflect.useDirectMethodHandle=false",
]


def _build_dag_bundle_config(artifact_bundles: dict[str, str]) -> str:
    """Return a ``dag_bundle_config_list`` of the Dags folder plus a ``LocalDagBundle`` per artifact path.

    Registration is what makes a coordinator's ``task_handler_bundle_name`` resolvable on the
    worker. A mode's compose file decides where the artifact directories are mounted; the Dag
    processor finds no files in them unless it mounts them too, as ``ts.yml`` does for native Dags.
    """
    local_bundle = "airflow.dag_processing.bundles.local.LocalDagBundle"
    bundles = [{"name": "dags-folder", "classpath": local_bundle, "kwargs": {}}]
    bundles.extend(
        {"name": name, "classpath": local_bundle, "kwargs": {"path": path}}
        for name, path in artifact_bundles.items()
    )
    return json.dumps(bundles)


def _write_state_store_retention_config(tmp_dir):
    # Config file, not an env var: the supervisor copies the worker environment into the
    # language SDK subprocess, so an env var would reach it even without the propagation under test.
    (tmp_dir / "config" / "airflow.cfg").write_text(
        f"[state_store]\ndefault_retention_days = {LANG_SDK_STATE_STORE_RETENTION_DAYS}\n"
    )


def _run_java_sdk_gradle(workdir, *gradle_argv, capture_output=False, native=False):
    """Run the Java SDK Gradle wrapper natively or inside the pinned JDK container.

    In ``native`` mode (used in CI, where the host already has a cached JDK +
    Gradle cache via ``actions/setup-java``) it invokes the host ``./gradlew``
    directly, skipping the toolchain-image pull and the container workarounds
    below while reusing the runner's ~/.gradle cache.

    The containerized path stays the default for local runs so a dev host needs
    no JDK installed:

    * --user keeps build outputs owned by the current user (not root).
    * --network=host shares one loopback across concurrent builds so Gradle's
      cross-process lock handover works: a UDP ping to the lock owner's port
      (org.gradle.cache.internal.locklistener.FileLockCommunicator.pingOwner,
      see https://github.com/gradle/gradle/blob/v8.14.4/platforms/core-execution/persistent-cache/src/main/java/org/gradle/cache/internal/locklistener/FileLockCommunicator.java)
      would fail across isolated container network namespaces, as reported in
      https://github.com/gradle/gradle/issues/851.
    * --no-daemon avoids a background JVM that would outlive the container.
    * GRADLE_USER_HOME persists the Gradle distribution and dependency cache
      in java-sdk/.gradle/ so subsequent runs skip straight to compilation.
    * HOME is set explicitly because --user runs as the host UID which has no
      entry in the container's /etc/passwd; Docker would otherwise inherit the
      image's HOME (/root) which the non-root process cannot write to.
    * files/m2 is mounted directly as ~/.m2 so publishToMavenLocal writes
      there without nesting, and its contents are visible on the host.
      maven.repo.local names it explicitly: the JVM takes its home from
      /etc/passwd, not HOME, so a host UID that the image does define (such
      as 1000, its "ubuntu" user) would otherwise publish into the container.
    """
    if native:
        cwd = workdir
        argv = [
            str(JAVA_SDK_ROOT_PATH / "gradlew"),
            "--no-daemon",
            "--console=plain",
            *gradle_argv,
        ]
    else:
        JAVA_SDK_MAVEN_CACHE_PATH.mkdir(parents=True, exist_ok=True)
        cwd = None
        argv = [
            "docker",
            "run",
            "--rm",
            "--network=host",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "-e",
            "GRADLE_USER_HOME=/repo/java-sdk/.gradle",
            "-e",
            "HOME=/workspace-home",
            "-v",
            f"{JAVA_SDK_MAVEN_CACHE_PATH}:/workspace-home/.m2",
            "-v",
            f"{AIRFLOW_ROOT_PATH}:/repo",
            "-w",
            f"/repo/{workdir.relative_to(AIRFLOW_ROOT_PATH)}",
            "eclipse-temurin:17-jdk",
            "/repo/java-sdk/gradlew",
            "--no-daemon",
            "-Dmaven.repo.local=/workspace-home/.m2/repository",
            *gradle_argv,
        ]
    return subprocess.run(argv, cwd=cwd, check=True, capture_output=capture_output, text=True)


def _build_example_bundle(workdir, *, native=False):
    """Build one example bundle, capturing output so concurrent builds don't interleave."""
    try:
        completed = _run_java_sdk_gradle(workdir, "bundle", capture_output=True, native=native)
    except subprocess.CalledProcessError as e:
        console.print(f"[red]Bundle build failed in {workdir}:")
        console.print(e.stdout, e.stderr, sep="\n", markup=False, soft_wrap=True)
        raise
    console.print(f"[yellow]Bundle build finished in {workdir}:")
    console.print(completed.stdout, completed.stderr, sep="\n", markup=False, soft_wrap=True)


def _build_java_worker_image(tmp_dir, build_context_excludes):
    """Build the ``airflow-java-worker`` image, which extends DOCKER_IMAGE with a JRE.

    Keep the bundles that *build_context_excludes* names out of the build context: Dockerfile.java
    only adds a JRE and copies nothing from the context, so without this docker build would tar and
    stream the bundles (hundreds of MB of Spark JARs) to the daemon for nothing. They reach the
    containers via the compose bind-mounts, not the image.
    """
    copyfile(JAVA_DOCKERFILE_PATH, tmp_dir / "Dockerfile.java")
    (tmp_dir / ".dockerignore").write_text("".join(f"{path}\n" for path in build_context_excludes))

    # We build explicitly so testcontainers' DockerCompose.start() does not
    # need to handle the build itself (which avoids --no-build vs --build flag
    # uncertainty across testcontainers versions).
    console.print(f"[yellow]Building airflow-java-worker image on top of {DOCKER_IMAGE}...")
    subprocess.run(
        [
            "docker",
            "build",
            "--build-arg",
            f"DOCKER_IMAGE={DOCKER_IMAGE}",
            "-t",
            "airflow-java-worker",
            "-f",
            str(tmp_dir / "Dockerfile.java"),
            str(tmp_dir),
        ],
        check=True,
    )


def _setup_java_sdk_integration(dot_env_file, tmp_dir):
    """Set up the java_sdk E2E test mode.

    Builds the Java SDK and Scala Spark example bundles via the Gradle wrapper,
    then builds a Java-capable Airflow worker image, copies the JARs into the
    temp directory, and writes the coordinator configuration.
    """
    native = LANG_SDK_NATIVE_TOOLCHAIN
    console.print("[yellow]Publishing Java SDK artifacts to local Maven repository...")
    _run_java_sdk_gradle(JAVA_SDK_ROOT_PATH, "publishToMavenLocal", "-PskipSigning=true", native=native)

    # The example, scala_spark_example, java-test-bundle, and java-native-bundle
    # are independent Gradle builds that all consume the SDK artifact published above, so build
    # them concurrently. Sharing a writable Gradle user home between concurrent
    # builds is safe because each build can ping the other's lock-owner port over
    # one shared loopback - the host's own in native mode, --network=host in the
    # container path (see the helper's docstring); publishToMavenLocal has
    # already unpacked the shared wrapper distribution, so no build races to
    # fetch it.
    #
    # The Gradle `bundle` task is a Copy that never prunes its destination, so
    # JARs from an earlier build linger. A stale dependency JAR with its own
    # Main-Class would make JavaCoordinator's Main-Class discovery ambiguous, so
    # start each bundle from an empty directory.
    rmtree(JAVA_SDK_EXAMPLE_LIBS_PATH, ignore_errors=True)
    rmtree(SCALA_SPARK_EXAMPLE_LIBS_PATH, ignore_errors=True)
    rmtree(JAVA_TEST_BUNDLE_LIBS_PATH, ignore_errors=True)
    rmtree(JAVA_NATIVE_BUNDLE_LIBS_PATH, ignore_errors=True)
    toolchain = "host toolchain" if native else "eclipse-temurin:17-jdk"
    console.print(
        "[yellow]Building Java SDK, Scala Spark, test-fixture, and native-Dag bundles concurrently "
        f"({toolchain})..."
    )
    example_bundle_workdirs = [
        JAVA_SDK_ROOT_PATH / "example",
        JAVA_SDK_ROOT_PATH / "scala_spark_example",
        JAVA_TEST_BUNDLE_ROOT_PATH,
        JAVA_NATIVE_BUNDLE_ROOT_PATH,
    ]
    with ThreadPoolExecutor(max_workers=len(example_bundle_workdirs)) as pool:
        bundle_builds = [
            pool.submit(_build_example_bundle, workdir, native=native) for workdir in example_bundle_workdirs
        ]
        for build in bundle_builds:
            build.result()

    # Copy the compose override into the temp directory.
    copyfile(JAVA_COMPOSE_PATH, tmp_dir / "java.yml")

    # Copy each bundle's JARs into its own directory; the compose bind-mounts
    # expose them to the worker, where each is registered as its own Dag bundle.
    copytree(JAVA_SDK_EXAMPLE_LIBS_PATH, tmp_dir / "java-jars")
    copytree(SCALA_SPARK_EXAMPLE_LIBS_PATH, tmp_dir / "scala-jars")
    copytree(JAVA_TEST_BUNDLE_LIBS_PATH, tmp_dir / "java-test-jars")
    # The native-Dag bundle goes into the Dag bundle, where the Dag processor parses it.
    copytree(JAVA_NATIVE_BUNDLE_LIBS_PATH, tmp_dir / "dags" / "java-native")

    # Copy the Java SDK example Dag files so Airflow can discover them.
    copyfile(JAVA_SDK_EXAMPLE_DAGS_PATH / "java_examples.py", tmp_dir / "dags" / "java_examples.py")
    copyfile(
        SCALA_SPARK_EXAMPLE_DAGS_PATH / "scala_spark_examples.py",
        tmp_dir / "dags" / "scala_spark_examples.py",
    )
    copyfile(JAVA_TEST_BUNDLE_DAGS_PATH / "java_test_dags.py", tmp_dir / "dags" / "java_test_dags.py")

    _build_java_worker_image(tmp_dir, ["java-jars/", "scala-jars/", "java-test-jars/", "dags/"])

    # Four JavaCoordinators on the same worker image. The first three each serve their
    # own artifact bundle for the stub tasks of their queue (one bundle is one classpath).
    # The scala-jdk entry pins main_class (Spark's large classpath makes Main-Class
    # discovery ambiguous) and carries Spark's Java 17 module openings, a small driver
    # heap, and a longer startup timeout for its large dependency classpath.
    dag_bundle_config = _build_dag_bundle_config(
        {
            "java-task-handlers": "/opt/airflow/java-jars",
            "scala-task-handlers": "/opt/airflow/scala-jars",
            "java-test-task-handlers": "/opt/airflow/java-test-jars",
        }
    )
    coordinator_config = json.dumps(
        {
            "java-jdk": {
                "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
                "kwargs": {"task_handler_bundle_name": "java-task-handlers"},
            },
            "scala-jdk": {
                "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
                "kwargs": {
                    "task_handler_bundle_name": "scala-task-handlers",
                    "main_class": "org.apache.airflow.example.ScalaSparkBundleBuilder",
                    "jvm_args": ["-Xmx512m", *_SPARK_JAVA_MODULE_OPTIONS],
                    "task_startup_timeout": 60.0,
                },
            },
            "java-test-jdk": {
                "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
                "kwargs": {"task_handler_bundle_name": "java-test-task-handlers"},
            },
            # Only parses: dag_bundle_to_coordinator picks it for the Dags folder, since
            # there are four JavaCoordinators. No queue routes to it, so the native
            # Dag's tasks run on java-jdk, from the Dag's own bundle.
            "java-native": {
                "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
                "kwargs": {},
            },
        }
    )
    queue_to_coordinator = json.dumps(
        {"java": "java-jdk", "scala": "scala-jdk", "java-test": "java-test-jdk", "java-native": "java-jdk"}
    )
    dag_bundle_to_coordinator = json.dumps({"dags-folder": "java-native"})

    # Connection expected by the Java example bundle tasks. The JSON form
    # covers all connection fields, in particular the port: wire integers
    # arrive in the JVM as Long and the SDK must map them to Int.
    test_http_conn = json.dumps(
        {
            "conn_type": "http",
            "login": "user",
            "password": "pass",
            "host": "example.com",
            "port": 1234,
            "extra": {"param1": "val1", "param2": "val2"},
        }
    )

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        # Single-quote the JSON values so Docker Compose reads them literally.
        f"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='{dag_bundle_config}'\n"
        f"AIRFLOW__SDK__COORDINATORS='{coordinator_config}'\n"
        f"AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{queue_to_coordinator}'\n"
        f"AIRFLOW__SDK__DAG_BUNDLE_TO_COORDINATOR='{dag_bundle_to_coordinator}'\n"
        f"AIRFLOW_CONN_TEST_HTTP='{test_http_conn}'\n"
        # Variable expected by the Java example bundle tasks.
        "AIRFLOW_VAR_MY_VARIABLE=test_value\n"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)
    _write_state_store_retention_config(tmp_dir)


def _run_go(args, *, capture_output=False, native=False):
    """Run ``go <args>`` in the go-sdk module, on the host or inside the pinned Go toolchain container.

    A ``Path`` in *args* is a host path; in the container it is mapped to where the repo is mounted.
    Other strings, such as ``./example/dynamic``, are passed as they are and resolve against go-sdk.
    CGO_ENABLED=0 yields fully static binaries that run on the stock worker.

    In ``native`` mode (used in CI, where the host already has a Go toolchain plus
    restored module/build caches via ``actions/setup-go``) it invokes the host ``go``
    directly, skipping the toolchain-image pull and the container workarounds below.

    The containerized path stays the default for local runs so a dev host needs
    no Go installed:

    * --user keeps build outputs owned by the current user (not root).
    * HOME points at a writable, gitignored dir under go-sdk/bin so the Go build
      and module caches persist between runs (first run downloads modules once;
      subsequent runs skip straight to compilation).
    * USER/HOME must be set because the SDK calls user.Current() at init; with
      cgo disabled Go's pure-Go resolver reads those env vars instead of libc,
      and panics if either is empty (the same vars are set on the worker in
      go.yml so the packed binary runs the same way at execution time).
    """
    if native:
        argv = ["go", *(str(arg) for arg in args)]
        return subprocess.run(
            argv,
            cwd=GO_SDK_ROOT_PATH,
            env={**os.environ, "CGO_ENABLED": "0"},
            check=True,
            capture_output=capture_output,
            text=True,
        )

    # Mount the repo so the whole go-sdk module (go.mod, tool directive,
    # example sources) is visible to `go`.
    container_bin_dir = _get_container_repo_path(GO_SDK_BIN_PATH)
    argv = [
        "docker",
        "run",
        "--rm",
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "-e",
        f"HOME={container_bin_dir}/.home",
        "-e",
        "USER=airflow",
        "-e",
        "CGO_ENABLED=0",
        "-v",
        f"{AIRFLOW_ROOT_PATH}:/repo",
        "-w",
        _get_container_repo_path(GO_SDK_ROOT_PATH),
        GO_BUILDER_IMAGE,
        "go",
        *(_get_container_repo_path(arg) if isinstance(arg, Path) else str(arg) for arg in args),
    ]
    return subprocess.run(argv, check=True, capture_output=capture_output, text=True)


def _get_container_repo_path(host_path):
    """Map a host path under the repo to where ``_run_go`` mounts the repo in the container."""
    return f"/repo/{host_path.relative_to(AIRFLOW_ROOT_PATH)}"


def _run_go_logged(description, args, *, native=False):
    """Run ``go <args>`` with ``_run_go``, printing its output, or the output of a failure."""
    mode_label = "host toolchain" if native else GO_BUILDER_IMAGE
    console.print(f"[yellow]{description} ({mode_label})...")
    try:
        completed = _run_go(args, capture_output=True, native=native)
    except subprocess.CalledProcessError as e:
        console.print(f"[red]{description} failed:")
        console.print(e.stdout, e.stderr, sep="\n", markup=False, soft_wrap=True)
        raise
    console.print(completed.stdout, completed.stderr, sep="\n", markup=False, soft_wrap=True)


def _pack_go_sdk_bundle(package, name, *, native=False):
    """Build a Go SDK *package* into a self-contained bundle with ``go tool airflow-go-pack``."""
    _run_go_logged(
        f"Building Go SDK bundle {package}",
        ["tool", "airflow-go-pack", "--output", GO_SDK_BIN_PATH / name, package],
        native=native,
    )


def _pack_go_sdk_dynamic_bundle(*, native=False):
    """Build and pack the dynamic example bundle, which generates its Dags from a dags.yaml.

    The packer reads the Dag IDs by running the binary, and the binary reads dags.yaml next to
    itself. So build the binary, put dags.yaml beside it, then pack that binary in place with
    ``--executable``. The packer needs ``--source`` there, as it cannot find the entrypoint of a
    pre-built binary.
    """
    bin_dir = GO_SDK_BIN_PATH / "dynamic"
    bin_dir.mkdir(parents=True, exist_ok=True)
    raw_binary = bin_dir / f"{GO_SDK_DYNAMIC_BUNDLE_NAME}.raw"
    _run_go_logged(
        f"Building Go SDK binary {GO_SDK_DYNAMIC_BUNDLE_PKG}",
        ["build", "-o", raw_binary, GO_SDK_DYNAMIC_BUNDLE_PKG],
        native=native,
    )
    copyfile(GO_SDK_DYNAMIC_YAML_PATH, bin_dir / "dags.yaml")
    _run_go_logged(
        f"Packing Go SDK bundle {GO_SDK_DYNAMIC_BUNDLE_PKG}",
        [
            "tool",
            "airflow-go-pack",
            "--executable",
            raw_binary,
            "--source",
            f"{GO_SDK_DYNAMIC_BUNDLE_PKG}/main.go",
            "--output",
            GO_SDK_BIN_PATH / GO_SDK_DYNAMIC_BUNDLE_NAME,
        ],
        native=native,
    )


def _setup_go_sdk_integration(dot_env_file, tmp_dir):
    """Set up the go_sdk E2E test mode.

    Compiles the Go SDK example bundle into a self-contained executable bundle
    via the ``airflow-go-pack`` tooling, drops it into the directory registered
    as the ``go-task-handlers`` Dag bundle, copies the Python stub Dag, and
    writes the coordinator configuration.

    The native-Dag example is packed too, into the Dags folder, where the Dag
    processor runs it to parse its Dags. Its tasks run on the ``golang`` queue
    through the same coordinator.

    The dynamic example goes into the Dags folder as well, with the ``dags.yaml`` it
    generates its Dags from next to it, so a test can swap the YAML to change the Dags.

    The packed bundle is a statically linked native executable (built with
    ``CGO_ENABLED=0``), so the stock Airflow worker image can exec it directly
    without a Go toolchain or any extra runtime installed -- see ``go.yml``.
    """
    _pack_go_sdk_bundle(GO_SDK_EXAMPLE_BUNDLE_PKG, GO_SDK_BUNDLE_NAME, native=LANG_SDK_NATIVE_TOOLCHAIN)
    _pack_go_sdk_bundle(GO_SDK_NATIVE_BUNDLE_PKG, GO_SDK_NATIVE_BUNDLE_NAME, native=LANG_SDK_NATIVE_TOOLCHAIN)
    _pack_go_sdk_dynamic_bundle(native=LANG_SDK_NATIVE_TOOLCHAIN)

    # Copy the compose override into the temp directory.
    copyfile(GO_COMPOSE_PATH, tmp_dir / "go.yml")

    # Place the packed bundle where the compose bind-mount (./go-bundles) exposes
    # it to the worker at /opt/airflow/go-bundles. The bundle scanner requires
    # the file to be executable, so preserve the exec bit.
    go_bundles_dir = tmp_dir / "go-bundles"
    go_bundles_dir.mkdir()
    packed_bundle = go_bundles_dir / GO_SDK_BUNDLE_NAME
    copyfile(GO_SDK_BIN_PATH / GO_SDK_BUNDLE_NAME, packed_bundle)
    os.chmod(packed_bundle, 0o755)
    # This bundle only registers task handlers, so the Dag processor must not parse it if the
    # directory is ever mounted there. Tasks do not read .airflowignore.
    (go_bundles_dir / ".airflowignore").write_text("*\n")

    # The native-Dag bundle goes into the Dags folder, where the Dag processor runs it to parse.
    native_dags_dir = tmp_dir / "dags" / "go"
    native_dags_dir.mkdir()
    packed_native_bundle = native_dags_dir / GO_SDK_NATIVE_BUNDLE_NAME
    copyfile(GO_SDK_BIN_PATH / GO_SDK_NATIVE_BUNDLE_NAME, packed_native_bundle)
    os.chmod(packed_native_bundle, 0o755)

    dynamic_dags_dir = tmp_dir / "dags" / "go-dynamic"
    dynamic_dags_dir.mkdir()
    packed_dynamic_bundle = dynamic_dags_dir / GO_SDK_DYNAMIC_BUNDLE_NAME
    copyfile(GO_SDK_BIN_PATH / GO_SDK_DYNAMIC_BUNDLE_NAME, packed_dynamic_bundle)
    os.chmod(packed_dynamic_bundle, 0o755)
    copyfile(GO_SDK_DYNAMIC_YAML_PATH, dynamic_dags_dir / "dags.yaml")

    # Copy the Go SDK example stub Dag so Airflow can discover and serialize it.
    copyfile(GO_SDK_DAGS_PATH / "go_examples.py", tmp_dir / "dags" / "go_examples.py")

    # Coordinator registry: maps the logical name "go-sdk" to ExecutableCoordinator,
    # which scans the go-task-handlers Dag bundle for the packed bundle by dag_id.
    # Queue mapping: routes tasks on the "golang" queue to "go-sdk". It is the only
    # ExecutableCoordinator, so it also parses the native Dags in the Dags folder, and runs
    # their tasks from that bundle, not from go-task-handlers.
    dag_bundle_config = _build_dag_bundle_config({"go-task-handlers": "/opt/airflow/go-bundles"})
    coordinator_config = json.dumps(
        {
            "go-sdk": {
                "classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator",
                "kwargs": {"task_handler_bundle_name": "go-task-handlers"},
            }
        }
    )
    queue_to_coordinator = json.dumps({"golang": "go-sdk"})

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        # Single-quote the JSON values so Docker Compose reads them literally.
        f"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='{dag_bundle_config}'\n"
        f"AIRFLOW__SDK__COORDINATORS='{coordinator_config}'\n"
        f"AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{queue_to_coordinator}'\n"
        # Connection and variable read by the Go example bundle tasks.
        "AIRFLOW_CONN_TEST_HTTP=http://test:test@example.com/\n"
        "AIRFLOW_VAR_MY_VARIABLE=test_value\n"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)

    _write_state_store_retention_config(tmp_dir)


def _setup_yaml_dag_integration(dot_env_file, tmp_dir):
    """Set up the yaml_dag E2E test mode.

    The Dag under test is written in YAML, so there is nothing to build for the
    Dag itself: the file is copied into the stack's Dags folder and the opt-in
    ``YamlDagImporter`` is registered so the Dag processor reads it.

    Its ``uses:`` tasks drive S3 through LocalStack, and its one ``run:`` task
    carries no code, so it is routed by its ``golang`` queue to the Go
    coordinator, which finds the handler in the packed Go example bundle (the
    same bundle the go_sdk mode uses -- see ``_setup_go_sdk_integration``).
    """
    _pack_go_sdk_bundle(GO_SDK_EXAMPLE_BUNDLE_PKG, GO_SDK_BUNDLE_NAME, native=LANG_SDK_NATIVE_TOOLCHAIN)

    _copy_localstack_files(tmp_dir)
    copyfile(YAML_DAG_COMPOSE_PATH, tmp_dir / "yaml-dag.yml")

    # Where the compose bind-mount (./go-bundles) exposes the bundle to the worker. The
    # bundle scanner requires the file to be executable, so preserve the exec bit.
    go_bundles_dir = tmp_dir / "go-bundles"
    go_bundles_dir.mkdir()
    packed_bundle = go_bundles_dir / GO_SDK_BUNDLE_NAME
    copyfile(GO_SDK_BIN_PATH / GO_SDK_BUNDLE_NAME, packed_bundle)
    os.chmod(packed_bundle, 0o755)
    # This bundle only registers task handlers, so the Dag processor must not parse it if the
    # directory is ever mounted there. Tasks do not read .airflowignore.
    (go_bundles_dir / ".airflowignore").write_text("*\n")

    copytree(YAML_DAGS_PATH, tmp_dir / "dags" / "yaml")

    dag_bundle_config = _build_dag_bundle_config({"go-task-handlers": "/opt/airflow/go-bundles"})
    # The YAML importer is opt-in, and is what makes the .yaml file a Dag file rather than a
    # file the Dag processor ignores.
    dag_importer_configs = json.dumps([{"classpath": "airflow.sdk.importers.yaml_importer.YamlDagImporter"}])
    coordinator_config = json.dumps(
        {
            "go-sdk": {
                "classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator",
                "kwargs": {"task_handler_bundle_name": "go-task-handlers"},
            }
        }
    )
    queue_to_coordinator = json.dumps({"golang": "go-sdk"})

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        # Single-quote the JSON values so Docker Compose reads them literally.
        f"AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS='{dag_importer_configs}'\n"
        f"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='{dag_bundle_config}'\n"
        f"AIRFLOW__SDK__COORDINATORS='{coordinator_config}'\n"
        f"AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{queue_to_coordinator}'\n"
        # The connection the Dag's S3 tasks name.
        "AIRFLOW_CONN_AWS_LOCALSTACK=aws://test:test@\n"
        f"{LOCALSTACK_AWS_ENV}"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)


def _setup_openlineage_integration(dot_env_file, tmp_dir, compose_file_names):
    """Set up the openlineage E2E test mode.

    The OpenLineage system-test DAGs are the single source of truth; ``prepare_dags`` copies them
    into the stack's dags folder (stripping the pytest-only footer) alongside the harness-only warmup
    DAG and versioned bundle. The ``openlineage.yml`` overlay carries the OpenLineage env config and
    mounts the generated ``dag_doc.md`` where the docs DAG resolves it.
    """
    from airflow_e2e_tests.openlineage_tests import remove_unused_providers
    from airflow_e2e_tests.openlineage_tests.prepare_dags import prepare_dags

    console.print("[yellow]Preparing OpenLineage DAGs from the provider system tests...")
    prepare_dags(tmp_dir / "dags")
    copyfile(OPENLINEAGE_COMPOSE_PATH, tmp_dir / "openlineage.yml")
    copyfile(
        Path(remove_unused_providers.__file__),
        tmp_dir / "remove_unused_providers.py",
    )

    if os.environ.get("E2E_TARGET_AIRFLOW_VERSION", "").strip():
        copyfile(OPENLINEAGE_COMPAT_DB_COMPOSE_PATH, tmp_dir / "openlineage-compat-db.yml")
        compose_file_names.append("openlineage-compat-db.yml")


def _build_ts_sdk_example_bundle(*, native=False):
    build_commands = (
        "pnpm install --frozen-lockfile && pnpm run build && cd example && pnpm install"
        " && pnpm run build && pnpm run build:ai-approval"
    )
    if native:
        console.print("[yellow]Building TypeScript SDK example bundle (host toolchain)...")
        subprocess.run(["bash", "-c", build_commands], cwd=TS_SDK_ROOT_PATH, check=True)
        return
    # --user keeps build outputs owned by the current user; HOME is a
    # writable, gitignored dir so pnpm/corepack caches persist between runs.
    TS_SDK_BUILD_HOME_PATH.mkdir(parents=True, exist_ok=True)
    # corepack shims go in $HOME/bin (on PATH) because the container user
    # cannot write to /usr/local/bin.
    build_script = (
        'export PATH="$HOME/bin:$PATH"'
        ' && mkdir -p "$HOME/bin"'
        ' && corepack enable --install-directory "$HOME/bin"'
        " && cd /repo/ts-sdk"
        f" && {build_commands}"
    )
    console.print(f"[yellow]Building TypeScript SDK example bundle ({NODE_IMAGE})...")
    subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "-e",
            "HOME=/repo/files/pnpm-home",
            "-e",
            "COREPACK_ENABLE_DOWNLOAD_PROMPT=0",
            "-e",
            "CI=true",
            "-v",
            f"{AIRFLOW_ROOT_PATH}:/repo",
            NODE_IMAGE,
            "bash",
            "-c",
            build_script,
        ],
        check=True,
    )


def _setup_ts_sdk_integration(dot_env_file, tmp_dir):
    """Set up the ts_sdk E2E test mode."""
    _build_ts_sdk_example_bundle(native=LANG_SDK_NATIVE_TOOLCHAIN)

    copyfile(TS_COMPOSE_PATH, tmp_dir / "ts.yml")

    # Deliberately no metadata sidecar: the coordinator must resolve the schema
    # version from the metadata airflow-ts-pack embedded in the bundle.
    ts_bundles_dir = tmp_dir / "ts-bundles"
    ts_bundles_dir.mkdir()
    # Deliberately renamed: the coordinator routes on embedded metadata, not on a fixed name.
    copyfile(TS_SDK_EXAMPLE_PATH / "dist" / "bundle.min.mjs", ts_bundles_dir / "example.min.mjs")
    # A native Dag: the Dag processor parses it, so `ts_hitl_ai_approval` has no Python Dag file.
    copyfile(TS_SDK_EXAMPLE_PATH / "dist" / "ai-approval.min.mjs", ts_bundles_dir / "ai-approval.min.mjs")
    # The same artifact inside the Dag bundle, where the Dag processor finds its native Dag.
    (tmp_dir / "dags" / "typescript").mkdir()
    copyfile(
        TS_SDK_EXAMPLE_PATH / "dist" / "bundle.min.mjs", tmp_dir / "dags" / "typescript" / "example.min.mjs"
    )

    # The example bundle's Python Dags: one bundle.mjs provides for each dag_id, and the tests
    # check that dispatch tells their same-named tasks apart.
    for dag_file in (
        "typescript_example.py",
        "typescript_taskflow_example.py",
        "typescript_dag_result_stub_example.py",
    ):
        copyfile(TS_SDK_EXAMPLE_PATH / "dags" / dag_file, tmp_dir / "dags" / dag_file)

    dag_bundle_config = _build_dag_bundle_config({"ts-task-handlers": "/opt/airflow/ts-bundles"})
    # "ts" is the only NodeCoordinator, so it parses the native Dag in every Dag bundle
    # that holds one, the Dags folder here. It runs the stub tasks from the ts-task-handlers
    # Dag bundle, and the native Dag's tasks from the Dag's own bundle.
    coordinator_config = json.dumps(
        {
            "ts": {
                "classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
                "kwargs": {
                    "task_handler_bundle_name": "ts-task-handlers",
                    "node_executable": "/opt/nodejs/node",
                },
            },
        }
    )
    queue_to_coordinator = json.dumps({"typescript": "ts"})

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        f"NODE_IMAGE={NODE_IMAGE}\n"
        # single-quoted so Docker Compose reads the JSON literally
        f"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='{dag_bundle_config}'\n"
        f"AIRFLOW__SDK__COORDINATORS='{coordinator_config}'\n"
        f"AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{queue_to_coordinator}'\n"
        "AIRFLOW_CONN_TYPESCRIPT_EXAMPLE_HTTP=http://user:pass@example.com/\n"
        "AIRFLOW_VAR_TYPESCRIPT_EXAMPLE_GREETING=greetings from e2e\n"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)


def _setup_lang_sdk_xcom_object_storage_integration(dot_env_file, tmp_dir):
    """Set up the lang_sdk_xcom_object_storage E2E test mode.

    Builds one Dag definition in each language SDK (``typescript_native_example``,
    ``go_native_pipeline`` and ``java_native_e2e``) and runs them on one worker image, with
    XComObjectStorageBackend on LocalStack. Each one's own bundle sits in the Dags folder, where the Dag
    processor parses it and the worker runs its tasks.
    """
    native = LANG_SDK_NATIVE_TOOLCHAIN
    _copy_localstack_files(tmp_dir)
    copyfile(LANG_SDK_XCOM_OBJECT_STORAGE_COMPOSE_PATH, tmp_dir / "lang-sdk-xcom-object-storage.yml")

    _build_ts_sdk_example_bundle(native=native)
    copyfile(TS_COMPOSE_PATH, tmp_dir / "ts.yml")
    # trigger_downstream starts typescript_example, a Python Dag with stub TaskHandler, whose stub tasks run
    # from the bundle in ts-bundles.
    ts_bundles_dir = tmp_dir / "ts-bundles"
    ts_bundles_dir.mkdir()
    copyfile(TS_SDK_EXAMPLE_PATH / "dist" / "bundle.min.mjs", ts_bundles_dir / "example.min.mjs")
    (tmp_dir / "dags" / "typescript").mkdir()
    copyfile(
        TS_SDK_EXAMPLE_PATH / "dist" / "bundle.min.mjs", tmp_dir / "dags" / "typescript" / "example.min.mjs"
    )
    copyfile(
        TS_SDK_EXAMPLE_PATH / "dags" / "typescript_example.py", tmp_dir / "dags" / "typescript_example.py"
    )

    _pack_go_sdk_bundle(GO_SDK_NATIVE_BUNDLE_PKG, GO_SDK_NATIVE_BUNDLE_NAME, native=native)
    native_dags_dir = tmp_dir / "dags" / "go"
    native_dags_dir.mkdir()
    packed_native_bundle = native_dags_dir / GO_SDK_NATIVE_BUNDLE_NAME
    copyfile(GO_SDK_BIN_PATH / GO_SDK_NATIVE_BUNDLE_NAME, packed_native_bundle)
    os.chmod(packed_native_bundle, 0o755)

    console.print("[yellow]Publishing Java SDK artifacts to local Maven repository...")
    _run_java_sdk_gradle(JAVA_SDK_ROOT_PATH, "publishToMavenLocal", "-PskipSigning=true", native=native)
    # The Gradle `bundle` task never prunes its destination, so build from an empty directory.
    rmtree(JAVA_NATIVE_BUNDLE_LIBS_PATH, ignore_errors=True)
    _build_example_bundle(JAVA_NATIVE_BUNDLE_ROOT_PATH, native=native)
    copytree(JAVA_NATIVE_BUNDLE_LIBS_PATH, tmp_dir / "dags" / "java-native")
    _build_java_worker_image(tmp_dir, ["ts-bundles/", "dags/"])

    dag_bundle_config = _build_dag_bundle_config({"ts-task-handlers": "/opt/airflow/ts-bundles"})
    # Each runtime has one coordinator, which parses its Dag definition in every Dag bundle. Only the
    # NodeCoordinator also runs stub tasks. The Go and Java coordinators set no task_handler_bundle_name,
    # so they run the tasks from the Dag's own bundle.
    coordinator_config = json.dumps(
        {
            "ts": {
                "classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
                "kwargs": {
                    "task_handler_bundle_name": "ts-task-handlers",
                    "node_executable": "/opt/nodejs/node",
                },
            },
            "go-sdk": {
                "classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator",
                "kwargs": {},
            },
            "java-jdk": {
                "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
                "kwargs": {},
            },
        }
    )
    queue_to_coordinator = json.dumps({"typescript": "ts", "golang": "go-sdk", "java-native": "java-jdk"})

    dot_env_file.write_text(
        f"AIRFLOW_UID={os.getuid()}\n"
        f"NODE_IMAGE={NODE_IMAGE}\n"
        f"{_XCOM_OBJECT_STORAGE_ENV}"
        # Single-quote the JSON values so Docker Compose reads them literally.
        f"AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='{dag_bundle_config}'\n"
        f"AIRFLOW__SDK__COORDINATORS='{coordinator_config}'\n"
        f"AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{queue_to_coordinator}'\n"
        # Read by typescript_example, the Dag that the TypeScript Dag triggers.
        "AIRFLOW_CONN_TYPESCRIPT_EXAMPLE_HTTP=http://user:pass@example.com/\n"
        "AIRFLOW_VAR_TYPESCRIPT_EXAMPLE_GREETING=greetings from e2e\n"
        # Read by the seed task of the Go Dag.
        "AIRFLOW_CONN_TEST_HTTP=http://test:test@example.com/\n"
    )
    os.environ["ENV_FILE_PATH"] = str(dot_env_file)


def spin_up_airflow_environment(tmp_path_factory: pytest.TempPathFactory):
    tmp_dir = tmp_path_factory.mktemp("breeze-airflow-e2e-tests")

    console.print(f"[yellow]Using docker compose file: {DOCKER_COMPOSE_PATH}")
    copyfile(DOCKER_COMPOSE_PATH, tmp_dir / "docker-compose.yaml")

    subfolders = ("dags", "logs", "plugins", "config")

    console.print(f"[yellow]Creating subfolders:[/ {subfolders}")

    for subdir in subfolders:
        (tmp_dir / subdir).mkdir()

    _E2ETestState.airflow_logs_path = tmp_dir / "logs"
    _E2ETestState.airflow_dags_path = tmp_dir / "dags"

    # openlineage sources its dags from the provider system tests (via _setup_openlineage_integration),
    # so it must not also load the stock e2e dags, since the harness triggers every dag it finds.
    if E2E_TEST_MODE != "openlineage":
        console.print(f"[yellow]Copying dags to:[/ {tmp_dir / 'dags'}")
        copytree(E2E_DAGS_FOLDER, tmp_dir / "dags", dirs_exist_ok=True)

    dot_env_file = tmp_dir / ".env"
    dot_env_file.write_text(f"AIRFLOW_UID={os.getuid()}\n")

    console.print(f"[yellow]Creating .env file :[/ {dot_env_file}")

    os.environ["AIRFLOW_IMAGE_NAME"] = DOCKER_IMAGE
    compose_file_names = ["docker-compose.yaml"]

    if E2E_TEST_MODE == "remote_log":
        compose_file_names.append("localstack.yml")
        _setup_s3_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "remote_log_elasticsearch":
        compose_file_names.append("elasticsearch.yml")
        _setup_elasticsearch_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "remote_log_opensearch":
        compose_file_names.append("opensearch.yml")
        _setup_opensearch_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "xcom_object_storage":
        compose_file_names.append("localstack.yml")
        _setup_xcom_object_storage_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "event_driven":
        compose_file_names.extend(["kafka.yml", "providers-mount.yml"])
        _setup_event_driven_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "java_sdk":
        compose_file_names.append("java.yml")
        _setup_java_sdk_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "go_sdk":
        compose_file_names.append("go.yml")
        _setup_go_sdk_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "openlineage":
        compose_file_names.append("openlineage.yml")
        _setup_openlineage_integration(dot_env_file, tmp_dir, compose_file_names)
    elif E2E_TEST_MODE == "ts_sdk":
        compose_file_names.append("ts.yml")
        _setup_ts_sdk_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "yaml_dag":
        compose_file_names.extend(["localstack.yml", "yaml-dag.yml"])
        _setup_yaml_dag_integration(dot_env_file, tmp_dir)
    elif E2E_TEST_MODE == "lang_sdk_xcom_object_storage":
        compose_file_names.extend(["localstack.yml", "ts.yml", "lang-sdk-xcom-object-storage.yml"])
        _setup_lang_sdk_xcom_object_storage_integration(dot_env_file, tmp_dir)

    #
    # Please Do not use this Fernet key in any deployments! Please generate your own key.
    # This is specifically generated for integration tests and not as default.
    #
    os.environ["FERNET_KEY"] = generate_fernet_key_string()

    # Pull only an image that is not there yet. CI loads the PROD image it built under the repository
    # running the workflow (ghcr.io/<owner>/airflow/..., a fork's owner on fork CI), and pulling that
    # tag would replace it with whatever the registry has. openlineage-e2e/ images are built locally,
    # before the tests start, by breeze's _build_openlineage_e2e_compat_image and never pushed.
    pull = not _is_image_present_locally(DOCKER_IMAGE)

    try:
        console.print(f"[blue]Spinning up airflow environment using {DOCKER_IMAGE}")
        _E2ETestState.compose_instance = DockerCompose(
            tmp_dir, compose_file_name=compose_file_names, pull=pull
        )

        _E2ETestState.compose_instance.start()

        _E2ETestState.compose_instance.wait_for(f"http://{DOCKER_COMPOSE_HOST_PORT}/api/v2/monitor/health")
        # No forced `dags reserialize`: it races the live dag-processor on the same dag_id INSERT
        # (dag_pkey crash). The processor serializes Dags itself and tests poll via wait_for_dag.

        if E2E_TEST_MODE == "event_driven":
            console.print("[yellow]Creating Kafka topics...")
            _create_kafka_topics(_E2ETestState.compose_instance)

    except Exception:
        console.print("[red]Failed to start docker compose")
        if _E2ETestState.compose_instance:
            _save_service_logs(_E2ETestState.compose_instance)
            _E2ETestState.compose_instance.stop()
        raise


def _save_service_logs(compose_instance: DockerCompose):
    LOGS_FOLDER.mkdir(parents=True, exist_ok=True)
    for container in compose_instance.get_containers():
        service = container.Service
        if service:
            stdout, _ = compose_instance.get_logs(service)
            (LOGS_FOLDER / f"{service}.log").write_text(stdout)
    console.print(
        f"[yellow]Service and task logs are not printed here: find them in {LOGS_FOLDER} "
        f"(in CI, the `e2e-test-logs-<mode>` artifact, `logs.zip`)"
    )


def pytest_sessionstart(session: pytest.Session):
    tmp_path_factory = session.config._tmp_path_factory
    spin_up_airflow_environment(tmp_path_factory)

    console.print("[green]Airflow environment is up and running!")


test_results = []


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """Capture test results."""
    output = yield
    report = output.get_result()

    if report.when == "call":
        test_result = {
            "test_name": item.name,
            "test_class": item.cls.__name__ if item.cls else "",
            "status": report.outcome,
            "duration": report.duration,
            "error": str(report.longrepr) if report.failed else None,
            "timestamp": datetime.now().isoformat(),
        }
        test_results.append(test_result)


def pytest_sessionfinish(session: pytest.Session, exitstatus: int | pytest.ExitCode):
    """Generate report after all tests complete."""
    generate_test_report(test_results)
    if _E2ETestState.airflow_logs_path is not None:
        copytree(_E2ETestState.airflow_logs_path, LOGS_FOLDER, dirs_exist_ok=True)

    if _E2ETestState.compose_instance:
        # If any test failures lets save the services logs next to the uploaded task logs
        if any(r["status"] == "failed" for r in test_results):
            _save_service_logs(_E2ETestState.compose_instance)
        if not os.environ.get("SKIP_DOCKER_COMPOSE_DELETION"):
            _E2ETestState.compose_instance.stop()


@pytest.fixture(scope="session")
def compose_instance():
    """Provide access to the running Docker Compose instance."""
    return _E2ETestState.compose_instance


@pytest.fixture(scope="session")
def airflow_logs_path():
    """Live host path of the stack's task logs (bind-mounted), readable while tests run."""
    return _E2ETestState.airflow_logs_path


@pytest.fixture(scope="session")
def airflow_dags_path():
    """Host path of the dags served to the stack."""
    return _E2ETestState.airflow_dags_path


def generate_test_report(results):
    """Generate test report with json summary."""
    report = {
        "summary": {
            "total_tests": len(results),
            "passed": len([r for r in results if r["status"] == "passed"]),
            "failed": len([r for r in results if r["status"] == "failed"]),
            "execution_time": sum(r["duration"] for r in results),
        },
        "test_results": results,
    }

    with open(TEST_REPORT_FILE, "w") as f:
        json.dump(report, f, indent=2)

    console.print(f"[blue]\n{'=' * 50}")
    console.print("[blue]TEST EXECUTION SUMMARY")
    console.print(f"[blue]{'=' * 50}")
    console.print(f"[blue]Total Tests: {report['summary']['total_tests']}")
    console.print(f"[blue]Passed: {report['summary']['passed']}")
    console.print(f"[red]Failed: {report['summary']['failed']}")
    console.print(f"[blue]Execution Time: {report['summary']['execution_time']:.2f}s")
    console.print("[blue]Reports generated: test_report.json")
