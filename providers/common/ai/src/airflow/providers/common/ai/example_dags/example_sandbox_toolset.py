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
"""
Example Dags for ``SandboxToolset``.

Twelve shapes, each a job a data team actually runs:

1. An agent investigates a revenue anomaly. It queries the warehouse through a
   ``SQLToolset`` (the credential stays in the task, the model only sees rows) and
   does the arithmetic in a Modal sandbox with pandas baked into the image, so a
   bad pivot or a runaway loop costs a 0.125-core sandbox rather than a worker slot.
2. An agent normalizes a vendor CSV whose columns drift every month, on the local
   ``sbx`` backend. Same toolset, same prompt, one constructor argument different,
   which is how the same Dag moves from a laptop to production.
3. A plain ``@task`` drives a backend directly to convert a file the Dag already
   knows how to convert. No model is involved. This is the shape for producing an
   artifact when the Dag knows the job.
4. A ``@task`` provisions the sandbox, an agent attaches to it, and another
   ``@task`` reads the report the agent wrote and destroys the sandbox. The task
   that creates the sandbox decides what goes in, in ordinary Python at run time,
   and a file the agent built comes out without crossing the model's context.
5. An agent writes a file and the toolset exports it to object storage when the
   run ends, for a downstream task to load. No task has to own the sandbox, so
   this is the shorter shape whenever the file is all that must come out.
6. The vendor file again, on a self-hosted OpenSandbox server, with PyPI on the
   sandbox's egress allowlist so the agent can install a parser it needs.
7. The vendor file on Modal, with the parser baked into the image so the sandbox
   needs no network at all.
8. A credential from a connection reaches the sandbox through a Jinja template in
   ``SandboxSpec.env``, rendered on the worker when the task runs.
9. A function passed as ``spec`` picks the one host the sandbox may reach from a Dag
   param at run time.
10. A function passed as ``spec`` reads a connection itself to build the ``env``.
11. A sandbox seeded with private files and no credential, an agent that edits them,
    and a check task that computes what changed with its own command instead of
    reading a file the agent was asked to write.
12. An agent writes and runs a script in a pydantic-ai-harness ``DockerContainer``, a
    sandbox that is a capability instead of a ``SandboxToolset``.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from pydantic import BaseModel

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.sandbox import (
    OpenSandboxBackend,
    SandboxSpec,
    SbxSandboxBackend,
    dag_run_owner,
)
from airflow.providers.common.ai.toolsets import SandboxToolset
from airflow.providers.common.compat.sdk import BaseHook, ObjectStoragePath, Param, TriggerRule, dag, task

try:
    from airflow.providers.common.ai.toolsets.sql import SQLToolset
except Exception:
    SQLToolset = None  # type: ignore[assignment,misc]

try:
    import modal

    from airflow.providers.common.ai.sandbox import ModalSandboxBackend
except Exception:
    modal = None  # type: ignore[assignment]
    ModalSandboxBackend = None

# [START howto_sandbox_harness_import]
try:
    from pydantic_ai_harness.docker_container import DockerContainer
    from pydantic_ai_harness.shell import Shell
except ImportError:
    DockerContainer = None  # type: ignore[assignment,misc]
# [END howto_sandbox_harness_import]


# Pydantic output classes live at module scope so downstream tasks can re-import
# them when they deserialize the XCom payload.
class Findings(BaseModel):
    """What the investigation concluded, in a shape a downstream task can act on."""

    summary: str
    suspected_cause: str
    affected_segments: list[str]
    confidence: str


class ColumnPair(BaseModel):
    """One vendor column and the staging column it maps onto."""

    vendor_column: str
    staging_column: str


class ColumnMapping(BaseModel):
    """How the vendor's columns map onto the staging schema."""

    # A list of pairs, not a dict: pydantic-ai's output schema for Anthropic models
    # sets additionalProperties to false, so a ``dict[str, str]`` field comes back as {}.
    mapped: list[ColumnPair]
    unmapped: list[str]
    notes: str


# ---------------------------------------------------------------------------
# 1. Investigate a revenue anomaly: warehouse through a capability toolset,
#    arithmetic in a hosted sandbox.
# ---------------------------------------------------------------------------

if SQLToolset is not None and modal is not None:
    # [START howto_sandbox_agent_investigation]
    # Packages come from the image, so the sandbox needs no network at all. The
    # image is built by Modal the first time it is used and cached after that.
    ANALYSIS_IMAGE = modal.Image.from_registry("python:3.12-slim").pip_install("pandas")

    @dag(
        schedule=None,
        start_date=datetime(2024, 1, 1, tzinfo=UTC),
        catchup=False,
        tags=["example", "sandbox"],
    )
    def example_sandbox_agent_investigation():
        """Work out why daily revenue moved, with the warehouse and the workspace kept apart."""
        AgentOperator(
            task_id="investigate",
            prompt=(
                "Revenue for {{ ds }} moved more than 10% against the trailing seven-day "
                "average. Find out which region and channel explain the move, and how sure you are."
            ),
            system_prompt=(
                "You are a revenue analyst. Use the SQL tools to pull daily aggregates by region "
                "and channel for the two weeks up to and including the date in question. Write "
                "the rows into the sandbox as CSV and use pandas there for pivots and "
                "comparisons rather than doing arithmetic in your head. The sandbox has no "
                "network access and pandas is already installed; do not try to install anything. "
                "If a script fails, read the traceback, fix it and run it again."
            ),
            llm_conn_id="pydanticai_default",
            output_type=Findings,
            toolsets=[
                # The warehouse credential is held by the hook, in the task process. The
                # model calls named operations and sees rows; it never sees the password
                # and cannot pass it into the sandbox except by typing rows it was shown.
                SQLToolset(
                    db_conn_id="warehouse",
                    allowed_tables=["analytics.daily_revenue", "analytics.orders"],
                    max_rows=500,
                ),
                # Everything the model writes and runs happens here: off the worker, no
                # egress, nothing of Airflow's inside, destroyed when the run ends.
                SandboxToolset(
                    ModalSandboxBackend(image=ANALYSIS_IMAGE, cpu=1),
                    # The default spec already denies all egress and injects no
                    # environment. Stated here so the intent is visible in the Dag.
                    spec=SandboxSpec(block_network=True),
                ),
            ],
        )

    # [END howto_sandbox_agent_investigation]

    example_sandbox_agent_investigation()


# ---------------------------------------------------------------------------
# 2. Normalize a vendor file whose columns drift, on the local backend.
# ---------------------------------------------------------------------------

VENDOR_SAMPLE = """\
Order Ref,Customer,Order Dt,Amt (USD),Ship Country
A-1001,Acme Ltd,2026-03-01,1250.00,GB
A-1002,Globex,03/02/2026,980.50,US
A-1003,Initech,2 Mar 2026,"1,100.00",DE
"""


# [START howto_sandbox_agent_local]
@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["example", "sandbox"],
)
def example_sandbox_agent_local():
    """Map a vendor's drifting columns onto the staging schema, developing against ``sbx``."""
    AgentOperator(
        task_id="map_columns",
        prompt=(
            "Here is a sample of this month's vendor export:\n\n"
            f"{VENDOR_SAMPLE}\n"
            "Our staging table has the columns order_id, customer_name, ordered_at (ISO "
            "date), amount_usd (decimal) and country_code. Write a Python script that reads "
            "the sample and produces a row for each order in the staging shape, run it, and "
            "fix it until every row parses. Then report the column mapping you settled on and "
            "anything you could not map."
        ),
        system_prompt=(
            "You have a sandbox with Python 3.12 and the standard library, no network, and "
            "an empty working directory. Write the sample to a file first, then iterate on a "
            "script until it runs cleanly. Read tracebacks and fix the code rather than "
            "guessing."
        ),
        llm_conn_id="pydanticai_default",
        output_type=ColumnMapping,
        toolsets=[
            # ``sbx`` runs a microVM on this machine and needs the ``sbx`` CLI, a Docker
            # login and KVM on Linux, which makes it a laptop and dev-host backend. Swap
            # it for ``ModalSandboxBackend()`` and nothing else in this Dag changes.
            SandboxToolset(SbxSandboxBackend(host_network_policy="deny-all")),
        ],
    )


# [END howto_sandbox_agent_local]

example_sandbox_agent_local()


# ---------------------------------------------------------------------------
# 3. Produce a file from a sandbox when the Dag already knows the job.
# ---------------------------------------------------------------------------

MIB = 1024 * 1024

CONVERT_SCRIPT = """\
import sys
import pandas as pd

frame = pd.read_csv(sys.argv[1])
frame.columns = [c.strip().lower().replace(" ", "_") for c in frame.columns]
frame = frame.drop_duplicates()
frame.to_parquet(sys.argv[2], index=False)
print(f"{len(frame)} rows, {len(frame.columns)} columns")
"""


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["example", "sandbox"],
    params={
        # Point these at object storage (``s3://``, ``gs://``) in a real deployment.
        # ``file://`` keeps the example runnable on a laptop.
        "input_uri": "file:///tmp/airflow-sandbox-example/orders.csv",
        "output_uri": "file:///tmp/airflow-sandbox-example/orders.parquet",
    },
)
def example_sandbox_task_artifact():
    """
    Convert a CSV to parquet inside a sandbox and land the result in object storage.

    No agent is involved. The Dag knows exactly what to run, so a model would add
    nothing. Driving the backend from a task also gives the caller the sandbox's
    whole lifetime: it puts the input in, runs the conversion, and reads the result
    out, with the bytes moving through the worker. When an agent has to produce the
    file instead, see example 5.
    """

    # [START howto_sandbox_task_artifact]
    @task
    def convert(input_uri: str, output_uri: str) -> str:
        # Task-only dependencies stay out of the Dag-parsing process.
        import modal

        from airflow.providers.common.ai.sandbox import ModalSandboxBackend, SandboxSpec

        source = ObjectStoragePath(input_uri).read_bytes()

        backend = ModalSandboxBackend(
            image=modal.Image.from_registry("python:3.12-slim").pip_install("pandas", "pyarrow"),
        )
        # No egress: the input arrives through write_file and the output leaves
        # through read_file, so the sandbox needs no network and no credentials.
        sandbox = backend.create(spec=SandboxSpec(block_network=True))
        try:
            backend.write_file(sandbox, "/workspace/orders.csv", source)
            backend.write_file(sandbox, "/workspace/convert.py", CONVERT_SCRIPT.encode())
            result = backend.run_command(
                sandbox,
                "python /workspace/convert.py /workspace/orders.csv /workspace/orders.parquet",
                timeout=300,
                max_output_bytes=64 * 1024,
            )
            if result.exit_code:
                raise RuntimeError(f"Conversion failed ({result.exit_code}): {result.stderr}")
            # The budget here is what the worker can hold, not a model's context.
            # Above it read_file raises SandboxFileTooLargeError rather than truncating.
            parquet = backend.read_file(sandbox, "/workspace/orders.parquet", max_bytes=256 * MIB)
        finally:
            # A toolset does this for you at the end of the run. Driving the backend
            # yourself means owning teardown, including when the block above raises.
            backend.destroy(sandbox)

        target = ObjectStoragePath(output_uri)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(parquet)
        # Hand the location downstream, not the bytes: XCom is the wrong place for
        # a file of the size this pattern exists to handle.
        return str(target)

    # [END howto_sandbox_task_artifact]

    convert("{{ params.input_uri }}", "{{ params.output_uri }}")


example_sandbox_task_artifact()


# ---------------------------------------------------------------------------
# 4. Provision the sandbox in a task, let the agent attach, collect the file.
# ---------------------------------------------------------------------------

if modal is not None:

    @dag(
        schedule=None,
        start_date=datetime(2024, 1, 1, tzinfo=UTC),
        catchup=False,
        tags=["example", "sandbox"],
        params={
            "input_uri": "file:///tmp/airflow-sandbox-example/orders.csv",
            "report_uri": "file:///tmp/airflow-sandbox-example/orders-report.md",
        },
    )
    def example_sandbox_attach():
        """
        An agent writes a report file inside a sandbox a task created, and a task reads it out.

        The toolset's own sandbox is provisioned on the first tool call from a spec, which
        can be fixed in the Dag file or decided at run time (see the examples at the end
        of this file), and destroyed when the run ends. Here the sandbox belongs to the
        Dag instead: ``provision`` creates it at run time, so anything it needs can come
        from a connection or object storage, ``analyse`` attaches to it, and ``collect``
        reads the file the agent wrote after the run has ended, then destroys it.
        """

        # [START howto_sandbox_attach]
        @task
        def provision(input_uri: str, **context) -> str:
            backend = ModalSandboxBackend(
                image=modal.Image.from_registry("python:3.12-slim").pip_install("pandas"),
                sandbox_timeout=1800,
            )
            # Owned by this Dag run: the agent task attaches by presenting the same run,
            # and a sandbox from any other run, or a wrong id pulled from XCom, is refused.
            sandbox = backend.create(spec=SandboxSpec(block_network=True, owner=dag_run_owner(context)))
            # The worker's credentials fetch the input. The sandbox receives the bytes,
            # not the credential, which is the shape to prefer whenever it is possible.
            backend.write_file(sandbox, "/workspace/orders.csv", ObjectStoragePath(input_uri).read_bytes())
            return sandbox

        analyse = AgentOperator(
            task_id="analyse",
            prompt=(
                "/workspace/orders.csv holds this month's orders. Work out revenue by country and the "
                "three largest customers, and write the findings as Markdown to /workspace/report.md."
            ),
            system_prompt=(
                "You have a sandbox with Python and pandas and no network. Read the run_command tool "
                "description: it says whose sandbox this is and how long it has. Write scripts to "
                "files and run them; fix tracebacks rather than guessing."
            ),
            llm_conn_id="pydanticai_default",
            toolsets=[
                # The handle travels from ``provision`` by XCom. The toolset uses that sandbox
                # for the run and leaves it standing when the run ends.
                SandboxToolset(ModalSandboxBackend(), attach_to="{{ ti.xcom_pull(task_ids='provision') }}"),
            ],
        )

        @task(trigger_rule=TriggerRule.ALL_DONE)
        def collect(sandbox: str | None, report_uri: str) -> str:
            if not sandbox:
                # ALL_DONE also fires when ``provision`` itself failed. The backend would
                # refuse the missing handle legibly, but the destroy in the finally below
                # would then refuse it again and mask the first message.
                raise RuntimeError("provision created no sandbox, so there is nothing to collect.")
            backend = ModalSandboxBackend()
            try:
                # The artifact is this task's output, so a missing report fails it. The
                # budget is what the worker can hold, not a model's context.
                report = backend.read_file(sandbox, "/workspace/report.md", max_bytes=16 * MIB)
            finally:
                # Ours to destroy, whatever became of the agent. Modal logs a terminate that
                # fails and reclaims the sandbox at its lifetime, so teardown cannot fail us.
                backend.destroy(sandbox)
            target = ObjectStoragePath(report_uri)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(report)
            return str(target)

        sandbox = provision("{{ params.input_uri }}")
        sandbox >> analyse >> collect(sandbox, "{{ params.report_uri }}")
        # [END howto_sandbox_attach]

    example_sandbox_attach()


# ---------------------------------------------------------------------------
# 5. An agent builds a file, and the toolset exports it when the run ends.
# ---------------------------------------------------------------------------

# [START howto_sandbox_agent_export]
# Templated per run. Point it at ``s3://`` or ``gs://`` and pass ``export_conn_id``
# in a real deployment; ``file://`` keeps the example runnable on a laptop.
STAGING_URI = "file:///tmp/airflow-sandbox-example/{{ run_id }}/staging.csv"


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["example", "sandbox"],
)
def example_sandbox_agent_export():
    """Have an agent normalize a vendor file, export the result, and load it downstream."""
    normalize = AgentOperator(
        task_id="normalize",
        prompt=(
            "Here is a sample of this month's vendor export:\n\n"
            f"{VENDOR_SAMPLE}\n"
            "Write it to a file, then write a Python script that turns it into staging.csv with "
            "the columns order_id, customer_name, ordered_at (ISO date), amount_usd (decimal) "
            "and country_code. Run the script and fix it until every row parses, then report "
            "the column mapping you settled on."
        ),
        system_prompt=(
            "You have a sandbox with Python 3.12 and the standard library, no network, and "
            "an empty working directory. Read tracebacks and fix the code rather than guessing."
        ),
        llm_conn_id="pydanticai_default",
        output_type=ColumnMapping,
        toolsets=[
            SandboxToolset(
                SbxSandboxBackend(host_network_policy="deny-all"),
                # Copied out before the sandbox is destroyed. If the agent never wrote
                # staging.csv, the task fails rather than leaving ``load`` to find nothing.
                exports={"staging.csv": STAGING_URI},
            ),
        ],
    )

    @task
    def load(staging_uri: str) -> int:
        with ObjectStoragePath(staging_uri).open() as staging:
            return sum(1 for _ in staging) - 1

    normalize >> load(STAGING_URI)


# [END howto_sandbox_agent_export]

example_sandbox_agent_export()


# ---------------------------------------------------------------------------
# 6. The vendor file on a self-hosted OpenSandbox server, PyPI allowed.
# ---------------------------------------------------------------------------


# [START howto_sandbox_agent_opensandbox]
@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["example", "sandbox"],
)
def example_sandbox_agent_opensandbox():
    """Map a vendor's drifting columns in a sandbox on your own OpenSandbox server."""
    AgentOperator(
        task_id="map_columns",
        prompt=(
            "Here is a sample of this month's vendor export:\n\n"
            f"{VENDOR_SAMPLE}\n"
            "Our staging table has the columns order_id, customer_name, ordered_at (ISO "
            "date), amount_usd (decimal) and country_code. Write a Python script that reads "
            "the sample and produces a row for each order in the staging shape, parsing the "
            "dates with python-dateutil, run it, and fix it until every row parses. Then "
            "report the column mapping you settled on and anything you could not map."
        ),
        system_prompt=(
            "You have a sandbox with Python 3.12 and an empty working directory. The only "
            "hosts it can reach are pypi.org and files.pythonhosted.org, so install packages "
            "with pip and expect anything else on the network to fail. Read tracebacks and "
            "fix the code rather than guessing."
        ),
        llm_conn_id="pydanticai_default",
        output_type=ColumnMapping,
        toolsets=[
            SandboxToolset(
                OpenSandboxBackend(opensandbox_conn_id="opensandbox_default"),
                # Needs the server's egress sidecar in dns+nft mode; on any other mode
                # the backend destroys the sandbox and fails the task.
                spec=SandboxSpec(allow_egress_to=["pypi.org", "files.pythonhosted.org"]),
            ),
        ],
    )


# [END howto_sandbox_agent_opensandbox]

example_sandbox_agent_opensandbox()


# ---------------------------------------------------------------------------
# 7. The vendor file on Modal, with the parser baked into the image.
# ---------------------------------------------------------------------------

if modal is not None:
    # [START howto_sandbox_agent_modal]
    # The parser is in the image, so the sandbox keeps the default spec, which blocks
    # all network access. Modal builds the image on first use and caches it.
    PARSER_IMAGE = modal.Image.from_registry("python:3.12-slim").pip_install("python-dateutil")

    @dag(tags=["example", "sandbox"])
    def example_sandbox_agent_modal():
        """Map a vendor's drifting columns in a Modal sandbox that has no network."""
        AgentOperator(
            task_id="map_columns",
            prompt=(
                "Here is a sample of this month's vendor export:\n\n"
                f"{VENDOR_SAMPLE}\n"
                "Our staging table has the columns order_id, customer_name, ordered_at (ISO "
                "date), amount_usd (decimal) and country_code. Write a Python script that reads "
                "the sample and produces a row for each order in the staging shape, parsing the "
                "dates with python-dateutil, run it, and fix it until every row parses. Then "
                "report the column mapping you settled on and anything you could not map."
            ),
            system_prompt=(
                "You have a sandbox with Python 3.12 and python-dateutil installed, no network, "
                "and an empty working directory. Do not try to install anything. Read tracebacks "
                "and fix the code rather than guessing."
            ),
            llm_conn_id="pydanticai_default",
            output_type=ColumnMapping,
            toolsets=[SandboxToolset(ModalSandboxBackend(image=PARSER_IMAGE))],
        )

    # [END howto_sandbox_agent_modal]

    example_sandbox_agent_modal()


# ---------------------------------------------------------------------------
# 8. A credential from a connection, rendered into ``SandboxSpec.env`` at run time.
# ---------------------------------------------------------------------------


# [START howto_sandbox_spec_env_template]
@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["example", "sandbox"],
    params={"prefix": "orders"},
)
def example_sandbox_spec_env_template():
    """Hand the sandbox a connection's password and a param, rendered when the task runs."""
    AgentOperator(
        task_id="call_api",
        prompt="Call the orders API with the token in $API_TOKEN and summarize the response.",
        llm_conn_id="pydanticai_default",
        toolsets=[
            # ``sbx`` writes ``env`` to /etc/profile inside the sandbox, so every process in
            # it can read the token. Prefer a credential scoped to this one job, or none.
            SandboxToolset(
                SbxSandboxBackend(host_network_policy="deny-all"),
                spec=SandboxSpec(
                    # Values with ``{{`` are Jinja templates, rendered on the worker; a
                    # template that renders to None, such as a connection without a
                    # password, fails the task. Keys and the other fields are used as written.
                    env={
                        "API_TOKEN": "{{ conn.my_api.password }}",
                        "PREFIX": "{{ params.prefix }}",
                    },
                    # Network stays blocked by default; only this host is allowed through.
                    allow_egress_to=["api.example.com"],
                ),
            ),
        ],
    )


# [END howto_sandbox_spec_env_template]

example_sandbox_spec_env_template()


# ---------------------------------------------------------------------------
# 9. A function as ``spec`` picks the allowed egress host from a param at run time.
# ---------------------------------------------------------------------------


# [START howto_sandbox_spec_callable]
def build_egress_spec(context):
    """Build the spec when the task runs, with the task context as the only argument."""
    return SandboxSpec(block_network=True, allow_egress_to=[context["params"]["egress_host"]])


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["example", "sandbox"],
    # Whoever triggers the Dag can override a param, so a param that picks the allowed host is
    # limited to the hosts this Dag is meant to reach.
    params={"egress_host": Param("pypi.org", enum=["pypi.org", "files.pythonhosted.org"])},
)
def example_sandbox_spec_callable():
    """Choose the one host the sandbox may reach from a Dag param, on a backend that cannot be attached to."""
    AgentOperator(
        task_id="map_columns",
        prompt=(
            "Here is a sample of this month's vendor export:\n\n"
            f"{VENDOR_SAMPLE}\n"
            "Report which columns you would map onto order_id, customer_name, ordered_at, "
            "amount_usd and country_code."
        ),
        llm_conn_id="pydanticai_default",
        output_type=ColumnMapping,
        toolsets=[
            # ``sbx`` applies ``allow_egress_to`` per sandbox, but only to narrow a host policy
            # declared as ``deny-all``; without that declaration a spec with an allowlist (or
            # ``block_network=True``) fails the task before anything is created.
            SandboxToolset(SbxSandboxBackend(host_network_policy="deny-all"), spec=build_egress_spec),
        ],
    )


# [END howto_sandbox_spec_callable]

example_sandbox_spec_callable()


# ---------------------------------------------------------------------------
# 10. A function as ``spec`` reads a connection to build the ``env``.
# ---------------------------------------------------------------------------


# [START howto_sandbox_spec_callable_credential]
def build_credentialed_spec(context):
    """Read the credential when the task runs, so the Dag file never holds it."""
    token = BaseHook.get_connection("my_api").password
    return SandboxSpec(env={"API_TOKEN": token}, block_network=True, allow_egress_to=["api.example.com"])


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["example", "sandbox"],
)
def example_sandbox_spec_callable_credential():
    """Give an OpenSandbox sandbox a credential from a connection and let it reach only the API."""
    AgentOperator(
        task_id="call_api",
        prompt="Call the orders API with the token in $API_TOKEN and summarize the response.",
        llm_conn_id="pydanticai_default",
        toolsets=[
            # Needs the server's egress sidecar in dns+nft mode, as in the OpenSandbox example above.
            # The server receives ``env`` before the egress policy is read back, so a policy it
            # cannot enforce is caught only after the credential has been sent.
            SandboxToolset(
                OpenSandboxBackend(opensandbox_conn_id="opensandbox_default"),
                spec=build_credentialed_spec,
            ),
        ],
    )


# [END howto_sandbox_spec_callable_credential]

example_sandbox_spec_callable_credential()


# ---------------------------------------------------------------------------
# 11. Seed a sandbox, let the agent edit it, and compute the result in a task.
# ---------------------------------------------------------------------------

if modal is not None:

    @dag(tags=["example", "sandbox"])
    def example_sandbox_seed_and_collect():
        """
        Seed a sandbox with private files, let an agent edit them, and compute the patch in a task.

        ``provision`` is the only task that reads the private files, and it puts bytes in the sandbox.
        ``check`` runs ``git diff`` itself, so the patch does not depend on the agent reporting
        what it changed. ``destroy`` is the teardown, so it runs whatever became of the agent
        and the check.
        """

        # [START howto_sandbox_seed_collect]
        archive_uri = "file:///tmp/airflow-sandbox-example/repo.tar.gz"
        patch_uri = "file:///tmp/airflow-sandbox-example/changes.patch"
        # The image has git, so the sandbox records a baseline and the check can diff against it.
        repo_image = modal.Image.from_registry("python:3.12-slim").apt_install("git")
        repo = "/workspace/repo"

        @task
        def provision(**context) -> dict[str, str]:
            # sandbox_timeout covers seeding, both tries of the agent, the delay between them and the check.
            backend = ModalSandboxBackend(image=repo_image, sandbox_timeout=3600)
            sandbox = backend.create(spec=SandboxSpec(block_network=True, owner=dag_run_owner(context)))
            try:
                # The worker's credentials fetch the archive. The sandbox receives bytes only.
                backend.write_file(
                    sandbox, "/workspace/input.tar.gz", ObjectStoragePath(archive_uri).read_bytes()
                )
                # --no-same-owner: git refuses a checkout owned by another user. --force and
                # --allow-empty: the baseline holds every file, ignored ones included, and an
                # archive that already is a git checkout still gets a commit to diff against.
                setup = backend.run_command(
                    sandbox,
                    f"mkdir -p {repo} && tar --no-same-owner -xzf /workspace/input.tar.gz -C {repo}"
                    f" && cd {repo} && git init -q && git add --all --force"
                    " && git -c user.name=airflow -c user.email=airflow@localhost"
                    " commit -q --allow-empty -m baseline"
                    " && git rev-parse HEAD",
                    timeout=300,
                    max_output_bytes=64 * 1024,
                )
                if setup.timed_out or setup.exit_code:
                    raise RuntimeError(
                        f"Seeding the sandbox failed (exit {setup.exit_code}, timed out: "
                        f"{setup.timed_out}): {setup.stdout}{setup.stderr}"
                    )
            except BaseException:
                # A failed setup task never runs its teardown, so a sandbox created here
                # would stand until sandbox_timeout. Destroy it before failing.
                backend.destroy(sandbox)
                raise
            return {"sandbox": sandbox, "baseline": setup.stdout.strip()}

        edit = AgentOperator(
            task_id="edit",
            prompt="Rename the function parse_row to parse_order everywhere under /workspace/repo.",
            system_prompt="You have a sandbox with a git checkout in /workspace/repo and no network.",
            llm_conn_id="pydanticai_default",
            retries=1,
            retry_delay=timedelta(minutes=5),
            execution_timeout=timedelta(minutes=20),
            toolsets=[
                SandboxToolset(
                    ModalSandboxBackend(),
                    attach_to="{{ ti.xcom_pull(task_ids='provision')['sandbox'] }}",
                ),
            ],
        )

        # Default trigger rule: after a failed ``edit`` this task does not run, so a
        # half-finished state is not published.
        @task
        def check(provisioned: dict[str, str]) -> str:
            backend = ModalSandboxBackend()
            sandbox = provisioned["sandbox"]
            baseline = provisioned["baseline"]
            # A fresh index built from the baseline, so nothing the agent staged, ignored or
            # hid from its own index is left out, and no diff driver or colour setting from
            # the repo's config shapes the output.
            result = backend.run_command(
                sandbox,
                f"cd {repo} && export GIT_INDEX_FILE=$(mktemp -u)"
                f" && git read-tree {baseline} && git add --all --force"
                " && git diff --cached --binary --no-ext-diff --no-textconv --no-color"
                f" --src-prefix=a/ --dst-prefix=b/ {baseline} > /workspace/changes.patch",
                timeout=300,
                max_output_bytes=64 * 1024,
            )
            if result.timed_out or result.exit_code:
                raise RuntimeError(f"git diff failed (exit {result.exit_code}): {result.stderr}")
            patch = backend.read_file(sandbox, "/workspace/changes.patch", max_bytes=16 * MIB)
            target = ObjectStoragePath(patch_uri)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(patch)
            return str(target)

        @task
        def destroy(provisioned: dict[str, str]) -> None:
            ModalSandboxBackend().destroy(provisioned["sandbox"])

        provisioned = provision()
        checked = check(provisioned)
        teardown = destroy(provisioned).as_teardown(setups=provisioned)
        provisioned >> edit >> checked >> teardown
        # [END howto_sandbox_seed_collect]

    example_sandbox_seed_and_collect()


# ---------------------------------------------------------------------------
# 12. A pydantic-ai-harness sandbox, passed as a capability.
# ---------------------------------------------------------------------------

if DockerContainer is not None:
    # [START howto_sandbox_harness_docker]
    @dag(
        schedule=None,
        start_date=datetime(2024, 1, 1, tzinfo=UTC),
        catchup=False,
        tags=["example", "sandbox"],
    )
    def example_sandbox_harness_docker():
        """Write and run a script in a container on the worker host."""
        AgentOperator(
            task_id="run_script",
            prompt="Write and run a script that prints the first 20 prime numbers.",
            llm_conn_id="pydanticai_default",
            capabilities=[
                DockerContainer(image="python:3.12-slim", allow_internet_access=False),
                Shell(),
            ],
        )

    # [END howto_sandbox_harness_docker]

    example_sandbox_harness_docker()
