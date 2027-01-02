 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.


.. NOTE TO CONTRIBUTORS:
   Please, only add notes to the Changelog just below the "Changelog" header when there are some breaking changes
   and you want to add an explanation to the users on how they are supposed to deal with them.
   The changelog is updated and maintained semi-automatically by release manager.

``apache-airflow-providers-databricks``

Changelog
---------

.. note::
    Templating behavior in ``DatabricksTaskOperator``, ``DatabricksNotebookOperator``, and
    ``DatabricksWorkflowTaskGroup`` has been updated:

    - Databricks dynamic value references (e.g. ``{{ job.parameters.x }}``, ``{{ tasks.y.values.z }}``,
      ``{{ task.name }}``, ``{{ job.run_id }}``) in ``DatabricksTaskOperator.task_config`` and
      ``DatabricksNotebookOperator.notebook_params`` work as-is without manual escaping.
    - Explicit ``{% raw %}...{% endraw %}`` blocks continue to work as before.
    - Legacy ``{{run_id}}`` (without spaces) means the Databricks task run ID inside a
      ``DatabricksWorkflowTaskGroup`` (auto-escaped with a deprecation warning pointing to
      ``{{ task.run_id }}`` or ``{{ dag_run.run_id }}``), while ``{{ run_id }}`` with spaces
      renders as the Airflow Dag run ID (Databricks only resolves ``{{run_id}}`` without spaces).
      On standalone tasks, both forms render as the Airflow Dag run ID.
    - Member ``template_fields`` in a ``DatabricksWorkflowTaskGroup`` are rendered against the launch
      task's execution context (``ti``, ``task``, and task-level ``params`` belong to ``<group_id>.launch``).

.. note::

    ``DatabricksSqlHook.run`` now cancels a statement that exceeds ``execution_timeout`` and raises
    ``DatabricksSqlExecutionTimeout``. Previously the statement ran to completion. The timeout now
    also counts the time spent opening the connection, so a short ``execution_timeout`` can start
    failing when the connection is slow to open. The ``create_timeout_thread`` helper, which never
    cancelled the statement, was removed.

7.27.0
......

Features
~~~~~~~~

* ``Add a Databricks data quality refresh operator (#77477)``
* ``Enable repair of failed Databricks Workflow tasks from Airflow 3 UI (#69998)``

Misc
~~~~

* ``Use Python 3.11 standard library features internally (#77721)``
* ``Add explicit Databricks asset examples and validation warnings (#74330)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Drop the llamaindex/openai extras conflict and require openai 3 (#78550)``

7.26.0
......

.. note::

    On Airflow 3.5 and later, a durable ``DatabricksRunNowOperator`` with ``deferrable=False`` that
    retries after its stored run failed, timed out or was canceled now repairs that run, rerunning only
    the failed tasks, instead of starting a new run. Set ``resume_on_retry=False`` to keep starting a new
    run. It also starts a new run with ``cancel_previous_runs=True``, or when
    ``databricks_repair_reason_new_settings`` is set and the failure matches none of its reasons.
    ``repair_run`` is unchanged: it still repairs once within a try.

Features
~~~~~~~~

* ``Make durable execution end to end by resuming failed external jobs (#77015)``
* ``Add Databricks Model Serving as a common.ai model provider (#76797)``
* ``Add a resumable deferrable Databricks Genie operator (#76157)``
* ``Add operator to edit Databricks SQL warehouses (#76504)``
* ``Template SQL statements and parameters in Databricks operator (#76709)``

Doc-only
~~~~~~~~

* ``Normalize the license header format in the provider documentation files (#75838)``
* ``Document that clearing a task from the UI or REST API deletes the stored run ID by default and how to keep it (#76968)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix Databricks Genie tests broken by the durable execution record (#77558)``
   * ``Show some more details about durable execution benefits on the task logs page (#76833)``

7.25.0
......

.. note::
    On Airflow 3.3 and later, ``DatabricksNotebookOperator`` and ``DatabricksTaskOperator`` are durable
    by default: a retry reconnects to the Databricks run the previous try submitted instead of
    submitting a new one, and returns without resubmitting when that run has already succeeded. Set
    ``durable=False`` to submit a new run on every try. Below Airflow 3.3 nothing changes.

Features
~~~~~~~~

* ``Add a Delta table version producer for externally written tables (#76156)``
* ``Support durable execution in DatabricksNotebookOperator and DatabricksTaskOperator (#76295)``
* ``Add a Databricks toolset for Unity Gateway MCP Services (#74198)``

Bug Fixes
~~~~~~~~~

* ``Prevent Databricks task failure after successful repair (#76904)``
* ``Resubmit lost Databricks runs instead of failing every retry (#76718)``
* ``Sanitize error message in DatabricksExecutionTrigger (#70385)``

Doc-only
~~~~~~~~

* ``Fix Databricks retry parameter names in deferrable-mode docs (#76744)``
* ``Document supported 'databricks_retry_args' usage for deferrable Databricks operators (#68017)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.24.0
......

Features
~~~~~~~~

* ``Add Databricks agent invocation operator and hook (#74386)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] Upgrade important CI environment (#76278)``
   * ``Remove empty Databricks mixin test placeholders (#75893)``
   * ``Remove duplicate Databricks timeout retry test (#75891)``
   * ``Remove duplicate Databricks retry test (#75889)``

7.23.0
......

.. note::

    **Significant change: OpenLineage query lineage events**

    The ``openlineage`` extra now requires ``apache-airflow-providers-openlineage>=2.16.0``
    instead of ``>=2.3.0``. Query lineage emission requires OpenLineage provider 2.16.0
    or later; with an older version it is skipped and only a log message is written.
    Users on OpenLineage provider 2.5.0 through 2.15.x must upgrade to retain query lineage.

    Query lineage now uses the OpenLineage public API. The ``jobType.integration`` job facet
    value changes from ``DATABRICKS`` to ``AIRFLOW``, and query errors use the
    ``errorMessage`` run facet instead of ``error``. Update lineage consumers that filter on
    the previous integration value or read the previous error facet. OpenLineage supplies
    the ``jobType`` facet, which can no longer be overridden through ``additional_job_facets``.
    Per-query job names remain ``<dag_id>.<task_id>.query.<counter>``.

Features
~~~~~~~~

* ``Snowflake, Databricks: emit query lineage via OpenLineage public API (#73655)``

Misc
~~~~

* ``Use one ResumableJobMixin fallback from common.compat in providers (#74673)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.22.0
......

Features
~~~~~~~~

* ``Notify downstream Dags when COPY INTO writes a Unity (Databricks) table (#74191)``

Bug Fixes
~~~~~~~~~

* ``Fix AsyncToSync error in Databricks deferrable operators on Airflow 3.0 (#74406)``

Misc
~~~~

* ``Drop support for Python 3.10 (#74157)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix Databricks async connection test on Airflow before 3.1 (#74427)``
   * ``Update provider READMEs for the Python 3.11 baseline (#74158)``
   * ``Apply ruff Python 3.11 fixes to providers (#74155)``
   * ``[main] Upgrade important CI environment (#73629)``

7.21.0
......

Features
~~~~~~~~

* ``Template every connection id accepted by provider operators (#73286)``
* ``Add environments and trigger named parameters to Databricks operators (#72505)``

Bug Fixes
~~~~~~~~~

* ``Skip Dag params with no value when forwarding them to Databricks (#71782)``

Doc-only
~~~~~~~~

* ``Fix grammar in the Databricks submit-run guide and operator docstring (#73145)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "[main] Upgrade important CI environment (#73308)" (#73621)``
   * ``[main] Upgrade important CI environment (#73308)``

7.20.0
.......

.. warning::
  ``DatabricksSQLStatementsSensor`` now rejects the combination of ``statement`` and
  ``statement_id`` when the Dag is parsed rather than when the task runs, and the check is
  ``is not None``, so an empty string counts as provided. ``statement="SELECT 1"`` together
  with ``statement_id=""`` — or with a ``statement_id`` template that renders to ``None``
  under ``render_template_as_native_obj=True`` — ran the statement in 7.19.0 and now raises
  at Dag parse time. Pass exactly one of the two and omit the other entirely instead of
  passing an empty value. The argument-validation errors in this sensor are also now
  ``ValueError`` rather than ``AirflowException``.

Features
~~~~~~~~

* ``Propagate OpenLineage context to Databricks job runs (#72643)``
* ``Add performance_target to Databricks RunNow and CreateJobs operators (#72148)``
* ``Add deferrable mode to Databricks SQL warehouse operators (#71752)``

Bug Fixes
~~~~~~~~~

* ``Report a retried Databricks task once, from its last attempt (#72313)``
* ``Fix Databricks hook dropping tasks beyond the first page of a run (#72304)``
* ``Validate DatabricksSQLStatementsSensor exclusivity at __init__ (#70831)``

Misc
~~~~

* ``Use non-deprecated user_agent_entry param in DatabricksSqlHook (#72103)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Warn about the DatabricksSQLStatementsSensor exclusivity tightening (#72761)``
   * ``Use common.compat.sdk for the remaining provider timezone imports (#71209)``

7.19.0
......

Features
~~~~~~~~

* ``Add Databricks SQL warehouse lifecycle operators (#70088)``
* ``Add performance_target parameter to DatabricksSubmitRunOperator (#71374)``
* ``Add Databricks-native retry settings to task operators (#69182)``

Bug Fixes
~~~~~~~~~

* ``Make 'durable' reach 'default_args' and warn when set below Airflow 3.3 (#71531)``

Doc-only
~~~~~~~~

* ``Document how clearing tasks works with task state store on durable operators (#71358)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Adopt flit 4 as the provider distribution build backend (#71186)``
   * ``Update changelog with better wording (#71161)``


7.18.1
......

Misc
~~~~

* ``Review and update constraint dependencies (#70652)``
* ``Validate DatabricksSQLStatementsSensor statement fields after rendering (#70340)``
* ``Validate DatabricksCopyIntoOperator template fields after rendering (#70339)``

Doc-only
~~~~~~~~

* ``Document effect of state-store cleanup for operators with durable execution (#70721)``
* ``Clarify Databricks retry_delay uses exponential backoff (#68622)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Restore Dag-parse-time validation for Databricks Repos operator arguments (#70551)``
   * ``Validate Databricks Repos operators' template fields after rendering (#70341)``
   * ``Limit pandas to < 3 for DataFrame XComs (#70791)``
   * ``Revert "Limit pandas to < 3 for DataFrame XComs (#70791)" (#71100)``

7.18.0
......

Features
~~~~~~~~

* ``Databricks OIDC token federation for AWS IAM (#69509)``
* ``Add supplied-token OIDC federation to the Databricks provider (#69272)``

Bug Fixes
~~~~~~~~~

* ``Fix DatabricksSqlHook sqlalchemy_url missing http_path from connection extra (#69747)``

Doc-only
~~~~~~~~

* ``Link task state store docs in durable execution across providers (#69851)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):


7.17.0
......

Features
~~~~~~~~

* ``Add durable execution to 'DatabricksRunNowOperator' (#69174)``
* ``Accept BLOCKED and WAITING_FOR_RETRY Databricks run states (#69193)``
* ``Add durable execution to DatabricksSubmitRunOperator (#68974)``
* ``Add proxy support to Databricks connections (#68527)``
* ``Surface databricks API errors as a separate exception (#69019)``
* ``Add query tags to 'DatabricksSqlSensor' and 'DatabricksPartitionSensor' (#68704)``
* ``Add OpenLineage Spark conf injection to DatabricksSubmitRunOperator (#67894)``

Bug Fixes
~~~~~~~~~

* ``Include last error cause in Databricks API when retry is exhausted (#69238)``
* ``Align hook run() annotations with None-able handler results (#69230)``
* ``Reconnect to blocked Databricks runs in SubmitRunOperator durable retries (#69195)``
* ``Fix DatabricksWorkflowTaskGroup ignoring upstream/downstream set before with block (#68924)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Document each provider's optional extras in its docs index (#69478)``
   * ``Fix inconsistency between generated provider docs and pyproject.toml (#68991)``

7.16.1
......

.. note::
   ``DatabricksCreateJobsOperator``, ``DatabricksSubmitRunOperator`` and ``DatabricksRunNowOperator``
   now assemble and validate their Databricks request payload at task **execution** time instead of
   at operator construction time. This is required so that templated ``json`` payloads and templated
   named parameters (including values pulled from XCom) are rendered before the payload is built.
   As a result, payload-validation errors that previously surfaced while the Dag was parsed — e.g.
   ``git_source is required for dbt_task``, ``'pipeline_name' is not allowed in conjunction with
   'pipeline_id'``, ``Argument 'job_name' is not allowed with argument 'job_id'`` and invalid
   payload types — now surface when the task runs. A templated ``json`` payload may now also resolve
   to a Python-dict-literal string (what classic Jinja produces when rendering a dict pulled from
   XCom), in addition to a mapping or a JSON string.

Bug Fixes
~~~~~~~~~

* ``Fix Databricks operators with templated json payloads (#68519)``

Misc
~~~~

* ``Bump aiohttp>=3.14.0 (#67978)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add comment hint about pandas 3.0.0 (#67961)``

7.16.0
......

Features
~~~~~~~~

* ``Fail fast for non-serializable retry_args in deferrable operators and triggers (#64960)``
* ``Forward Airflow Dag params to Databricks job parameters in CreateJobs/SubmitRun/RunNow (#66613)``
* ``Add session-level query tags to Databricks SQL operators (#66895)``

Bug Fixes
~~~~~~~~~

* ``Lock in Databricks workflow depends_on parent-key behavior (#66681)``

Misc
~~~~

* ``Remove further findings from positional session check (#67712)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):


7.15.0
......

Features
~~~~~~~~

* ``Add uri sanitizers and asset factories for new schemes (#66426)``
* ``Support user-assigned managed identity for Azure VM auth (#66072)``

Bug Fixes
~~~~~~~~~

* ``Repair action missing job parameters in 'DatabricksRunNowOperator' (#67055)``
* ``Preserve Databricks deferrable trigger caller across triggerer restarts (#66965)``
* ``Fix 'DatabricksWorkflowTaskGroup' leaking TaskGroupContext on internal exception (#66582)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix flaky databricks token-expiry test by freezing time_machine (#66660)``
   * ``Enable plugin tests in test_databricks_workflow.py for Airflow 3.0+ (#66442)``

7.14.0
......

Features
~~~~~~~~

* ``Add 'access_control_list' to 'DatabricksWorkflowTaskGroup' (#64538)``

Bug Fixes
~~~~~~~~~

* ``Add 'task_config' to 'template_fields' for 'DatabricksTaskOperator' (#65858)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add explicit [tool.flit.sdist] sections to flit-based pyproject.tomls (#65861)``
   * ``Providers wave 2026-04-21 (#65614)``
   * ``Providers wave 2026-04-21``

7.13.0
......

.. note:: **Security fix — TLS verification for Kubernetes TokenRequest API (affects Kubernetes OIDC token federation)**

   The Kubernetes TokenRequest API call made during ``federated_k8s`` authentication now verifies the
   Kubernetes API server's TLS certificate using the in-cluster CA bundle at
   ``/var/run/secrets/kubernetes.io/serviceaccount/ca.crt``. Previously, TLS verification was disabled
   (``verify=False``), which exposed the token exchange to potential man-in-the-middle attacks within the
   cluster.

   **This is a security fix that enforces what should always have been the behaviour.**

   For all standard Kubernetes deployments (EKS, AKS, GKE, vanilla Kubernetes), the CA bundle is
   automatically mounted at the standard path by the Kubernetes API server as part of service account
   token projection — no action is required.

   **Potentially impacted:** Non-compliant or highly customized Kubernetes distributions that do not
   mount ``ca.crt`` at ``/var/run/secrets/kubernetes.io/serviceaccount/ca.crt``. If you are affected,
   please open an issue so support for a configurable CA path can be added.

Features
~~~~~~~~

* ``Implement on_kill() trigger hook for Databricks triggers (#65672)``

Doc-only
~~~~~~~~

* ``Cleanup databricks docs for 'DatabricksWorkflowTaskGroup' (#65135)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix stale system test documentation links (#65071)``

7.12.1
......

Misc
~~~~

* ``Load hook metadata from YAML without importing Hook class (#63826)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.12.0
......

Features
~~~~~~~~

* ``Add new hook method (#62822)``

Bug Fixes
~~~~~~~~~

* ``Fix typo in 'monitor_databricks_job' (#63651)``
* ``Enable TLS certificate verification for K8s token exchange in 'DatabricksHook' (#63704)``
* ``Map Airflow trigger_rule to Databricks run_if in 'DatabricksWorkflowTaskGroup' (#63420)``
* ``Fix broken import of 'aiofiles' in 'BaseDatabricksHook' (#63518)``
* ``Fail deferrable runs that terminate before defer (#62917)``
* ``Fix sql_warehouse_name resolution: handle 'warehouses' API response key (#63286)``
* ``Handle concurrent create race in DatabricksReposCreateOperator when ignore_existing_repo=True. If create_repo() fails, the operator now re-checks repository existence and proceeds if the repository was created concurrently; otherwise, the original exception is re-raised. Add unit tests covering recovery and failure propagation under concurrent create scenarios. (#62422)``

Misc
~~~~

* ``Add Python 3.14 Support (#63520)``
* ``Fix AIR004* in multiple example DAGs (#62529)``
* ``Refactor timeout handling in DatabricksSqlHook to use explicit signaling (#62623)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add *.iml to .gitignore in all distributions (#63636)``

7.11.0
......

Features
~~~~~~~~

* ``Add validation for table_name and expression_list in DatabricksCopyIntoOperator (#62499)``

Bug Fixes
~~~~~~~~~

* ``Raise ValueError instead of KeyError when cancel_previous_runs=True and no job identifier is provided (#62393)``

Misc
~~~~

* ``Remove dependency limitations related to FAB's py3.13 incompatibility (#62924)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.10.0
......

Features
~~~~~~~~

* ``feat: Add OpenLineage methods to DatabricksHook (#62179)``
* ``Databricks OIDC token federation for Kubernetes deployment (#61458)``
* ``feat: Add Hook Level Lineage to SQL hooks (#61535)``
* ``Add missing template fields to 'DatabricksWorkflowTaskGroup' (#61865)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add 'lifecycle' field to provider.yaml schema and all providers per AIP-95 (#62190)``
   * ``cleanup test_databricks_workflow (#61907)``

7.9.1
.....

Misc
~~~~

* ``Cleanup some dependencies (#60992)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.9.0
.....

Features
~~~~~~~~

* ``Add direct GCS export to DatabricksSqlOperator with Parquet/Avro support #55128 (#60543)``

Bug Fixes
~~~~~~~~~

* ``Fix missing fastavro after PR #60732 (#60797)``
* ``Pin fastavro to minimum 1.10.0 for Python 3.13 compatibility (#60732)``
* ``Updating Databricks API endpoints to appropriate versions (#60647)``

Misc
~~~~

* ``Define 'TaskInstanceKey' in task-sdk to support client server separation (#60776)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert exclusion of deltalake 1.3.1 as aarch64 binaries are available now (#60611)``

7.8.3
.....

Misc
~~~~

* ``Consume ''AirflowOptionalProviderFeatureException'' from compat sdk in providers (#60335)``
* ``Limit deltalake again to 1.3.1 due to missing ARM .whl files (#60376)``
* ``New year means updated Copyright notices (#60344)``
* ``Made sqlalchemy dependency optional for Databricks provider (#60110)``
* ``Move over plugins_manager to a shared library (#59956)``
* ``Limit deltalake again to 1.3.0 due to missing ARM .whl files (#60098)``
* ``Source databricks provider to use airflow.sdk.configuration.conf (#60021)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "Limit deltalake to not include 1.3.0 version (#59977)" (#60005)``
   * ``Limit deltalake to not include 1.3.0 version (#59977)``

7.8.2
.....

Misc
~~~~

* ``'issue-59189:' Updating Databricks provider to point to '2.2/jobs/...' endpoint (#59217)``
* ``Remove top-level SDK reference in Core (#59817)``
* ``Refactor/sqla2 providers(celery, kubernetes, databricks, mysql) to remove SQLA query usage (#59537)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``TaskInstance unused method cleanup (#59835)``

7.8.1
.....

Misc
~~~~

* ``chore: use OL macros instead of building OL ids from scratch (#59197)``
* ``Add backcompat for exceptions in providers (#58727)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.8.0
.....

.. note::
    This release of provider is only available for Airflow 2.11+ as explained in the
    Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>_.

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.11.0 (#58612)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Updates to release process of providers (#58316)``

7.7.5
.....

Misc
~~~~

* ``Convert all airflow distributions to be compliant with ASF requirements (#58138)``

Doc-only
~~~~~~~~

* ``Fix documentation/provider.yaml consistencies (#57283)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Delete all unnecessary LICENSE Files (#58191)``
   * ``Enable ruff PLW2101,PLW2901,PLW3301 rule (#57700)``
   * ``Enable PT006 rule to 14 files in providers (databricks,dbt,docker) (#57994)``
   * ``Fix mypy static errors in databricks provider (#57768)``
   * ``Enable ruff PLW1641 rule (#57679)``
   * ``Enable ruff PLW1508 rule (#57653)``
   * ``Fix code formatting via ruff preview (#57641)``

7.7.4
.....

Bug Fixes
~~~~~~~~~

* ``Fix Databricks provider import error without fab provider (#56702)``

Misc
~~~~

* ``Migrate databricks provider to ''common.compat'' (#56993)``

Doc-only
~~~~~~~~

* ``Remove placeholder Release Date in changelog and index files (#56056)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove 'pytest.importorskip("flask_appbuilder")' from tests (#56679)``
   * ``Enable PT011 rule to prvoider tests (#56320)``

7.7.3
.....


Bug Fixes
~~~~~~~~~

* ``Fix metadata service check handle 429 (#55462)``

Misc
~~~~

* ``Switch all airflow logging to structlog (#52651)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.7.2
.....


Bug Fixes
~~~~~~~~~

* ``Fix Databricks sqlalchemy URL construction (#54478)``
* ``Ensures DatabricksWorkflowOperator updates ACL (if available) when resetting a job. (#47827)``

Misc
~~~~

* ``Remove airflow.models.DAG (#54383)``
* ``chore: change openlineage to optional dependency (#54748)``
* ``Move DagBag to SDK and make it return SDK DAG objects (#53918)``

Doc-only
~~~~~~~~

* ``Make term Dag consistent in providers docs (#55101)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Switch pre-commit to prek (#54258)``
   * ``Add CI support for SQLAlchemy 2.0 (#52233)``
   * ``Fix Airflow 2 reference in README/index of providers (#55240)``

7.7.1
.....

Misc
~~~~

* ``Bump deltalake to 1.1.3 (#54108)``
* ``Move imports to version_compat in databricks workflow plugin (#53883)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.7.0
.....

Features
~~~~~~~~

* ``feat: Refactor Databricks error handling with utility functions (#52704)``

Bug Fixes
~~~~~~~~~

* ``fix URI Construction in Databricks Hook (#53217)``
* ``fix: Improve logging and timeouts in OL helpers (#53139)``
* ``fix: Task Group Deprecation error from plugin (#53813)``
* ``Remove 'api' prefix from update_job_permission in databricks hook (#53039)``

Misc
~~~~

* ``Refactor: Consolidate API endpoints for improved security and maintainability (#53214)``
* ``Exclude deltalake 1.1.1 (#53729)``
* ``Add Python 3.13 support for Airflow. (#46891)``
* ``Cleanup mypy ignores in databricks provider where possible (#53265)``
* ``Remove type ignore across codebase after mypy upgrade (#53243)``
* ``Remove upper-binding for "python-requires" (#52980)``
* ``Temporarily switch to use >=,< pattern instead of '~=' (#52967)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Replace 'mock.patch("utcnow")' with time_machine. (#53642)``
   * ``Added non-Azure DatabricksBaseHook tests (#53286)``
   * ``Fix pandas FutureWarning (#53236)``
   * ``Handle ruff PT028 changes (#53235)``

7.6.0
.....

Features
~~~~~~~~

* ``Refactor Databricks hook to use HTTP method constants and auto-prepend api/ to endpoint paths (#52385)``

Bug Fixes
~~~~~~~~~

* ``Fix: Unclosed aiohttp ClientSession and TCPConnector in DatabricksRunNowOperator (deferrable=True) (#52119)``

Misc
~~~~

* ``Move 'BaseHook' implementation to task SDK (#51873)``
* ``Disable UP038 ruff rule and revert mandatory 'X | Y' in insintance checks (#52644)``
* ``Bump pyarrow to 16.1.0 minimum version for several providers (#52635)``
* ``Upgrade ruff to latest version (0.12.1) (#52562)``
* ``feat: Add explicit support for DatabricksHook to Openlineage helper (#52253)``
* ``Replace 'models.BaseOperator' to Task SDK one for DBT & Databricks (#52377)``
* ``Drop support for Python 3.9 (#52072)``
* ``Use BaseSensorOperator from task sdk in providers (#52296)``
* ``Enable DatabricksJobRunLink for Databricks plugin, skip provide_session usage in Airflow3 (#52228)``
* ``Add deprecation to 'airflow/sensors/base.py' (#52249)``
* ``Bump upper binding on pandas in all providers (#52060)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Make sure all test version imports come from test_common (#52425)``
   * ``Clean up messy default connection overrides in provider tests (#52137)``
   * ``Remove pytest.mark.db_test where possible from databricks provider. (#52033)``
   * ``Relax databricks test a bit to support compatibility with older version of it (#51787)``

7.5.0
.....

Features
~~~~~~~~

* ``feat: Add OpenLineage support for DatabricksSQLStatementsOperator (#50891)``
* ``feat: Add OpenLineage support for DatabricksCopyIntoOperator (#50821)``
* ``Adding 'DatabricksSQLStatementSensor' Sensor with Deferrability (#49516)``

Misc
~~~~

* ``Bump some provider dependencies for faster resolution (#51727)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.4.0
.....

.. note::
    This release of provider is only available for Airflow 2.10+ as explained in the
    Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>_.

Features
~~~~~~~~

* ``Upgrade 'DatabricksSqlHook' to support polars (#50523)``
* ``feat: Add OpenLineage support for DatabricksSqlHook (#50392)``
* ``enhance: logs SQL before execution in 'snowflake' and 'databricks_sql' (#48942)``

Misc
~~~~

* ``Remove AIRFLOW_2_10_PLUS conditions (#49877)``
* ``Bump min Airflow version in providers to 2.10 (#49843)``
* ``chore: import paths use the stable functions (#49460)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Update description of provider.yaml dependencies (#50231)``
   * ``Avoid committing history for providers (#49907)``

7.3.2
.....

Bug Fixes
~~~~~~~~~

* ``Fixing DatabricksNotebookOperator invalid dependency graph issue (#48492)``

Misc
~~~~

* ``remove superfluous else block (#49199)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

7.3.1
.....

Bug Fixes
~~~~~~~~~

* ``fix overriding_parameters missing in repair_task (#48877)``
* ``fix for databricks repair buttons not overriding the template parameters (#46704)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove unnecessary entries in get_provider_info and update the schema (#48849)``
   * ``Remove fab from preinstalled providers (#48457)``
   * ``Fix static checks in mock_databricks_hook (#48869)``
   * ``Improve documentation building iteration (#48760)``

7.3.0
.....

Features
~~~~~~~~

* ``Add DatabricksSQLStatementsOperator (#48507)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Simplify tooling by switching completely to uv (#48223)``
   * ``Upgrade ruff to latest version (#48553)``
   * ``Move 'BaseSensorOperator' to TaskSDK definitions (#48244)``

7.2.2
.....

Misc
~~~~

* ``AIP-72: Handle Custom XCom Backend on Task SDK (#47339)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Upgrade providers flit build requirements to 3.12.0 (#48362)``
   * ``Move airflow sources to airflow-core package (#47798)``
   * ``Remove links to x/twitter.com (#47801)``

7.2.1
.....

Bug Fixes
~~~~~~~~~

* ``fIx deprecation warnings in common.sql (#47169)``

Misc
~~~~

* ``Relocate airflow.auth to airflow.api_fastapi.auth (#47492)``
* ``AIP-72: Moving BaseOperatorLink to task sdk (#47008)``
* ``Move 'airflow.www.auth' to 'airflow.providers.fab.www.auth' (#47307)``
* ``Remove 'api_connexion' (#47171)``
* ``Remove old UI and webserver (#46942)``
* ``Upgrade flit to 3.11.0 (#46938)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Move tests_common package to devel-common project (#47281)``
   * ``Improve documentation for updating provider dependencies (#47203)``
   * ``Add legacy namespace packages to airflow.providers (#47064)``
   * ``Remove extra whitespace in provider readme template (#46975)``

7.2.0
.....

.. note::
  This version contains no code changes. It was released to replace a previous version that was yanked due to a packaging issue.

7.1.0
.....

Features
~~~~~~~~

* ``Accept task_key as an argument in 'DatabricksNotebookOperator' (#44960)``

Bug Fixes
~~~~~~~~~

* ``python_named_parameters should be python_named_params (#46299)``

Misc
~~~~

* ``AIP-72: Support better type-hinting for Context dict in SDK  (#45583)``
* ``Remove obsolete pandas specfication for pre-python 3.9 (#45399)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Move provider_tests to unit folder in provider tests (#46800)``
   * ``Removed the unused provider's distribution (#46608)``
   * ``Revert "Add support for serverless job in Databricks operators (#45188)" (#46724)``
   * ``Move databricks provider to new structure (#46207)``
   * ``Revert "Revert "Added job_clusters as a templated parameter to CreateDatabric…" (#45066)``
   * ``Add support for serverless job in Databricks operators (#45188)``

7.0.0
.....

.. note::
  This release of provider is only available for Airflow 2.9+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Breaking changes
~~~~~~~~~~~~~~~~

.. warning::
  All deprecated classes, parameters and features have been removed from the databricks provider package.
  The following breaking changes were introduced:

  * ``Removed deprecated DatabricksRunNowDeferrableOperator. Use DatabricksRunNowOperator with deferrable=True instead.``
  * ``Removed deprecated DatabricksSubmitRunDeferrableOperator. Use DatabricksSubmitRunOperator with deferrable=True instead.``
  * ``Removed deprecated return_tuple parameter from DatabricksSqlHook. Now namedtuple will always returned.``

* ``Remove deprecations from Databricks Provider (#44566)``

Bug Fixes
~~~~~~~~~

* ``[FIX] Fixed databricks repair run deferrable (#44213)``
* ``fix(providers/databricks): remove additional argument passed to repair_run (#44140)``

Misc
~~~~

* ``Added job_clusters as a templated parameter to CreateDatabricksWorkflowOperator (#45022)``
* ``Bump minimum Airflow version in providers to Airflow 2.9.0 (#44956)``
* ``Bump minimum version of databricks SDK to 3.0.0 (#43272)``
* ``Update DAG example links in multiple providers documents (#44034)``
* ``Rename execution_date to logical_date across codebase (#43902)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Use Python 3.9 as target version for Ruff & Black rules (#44298)``
   * ``Update path of example dags in docs (#45069)``
   * ``Revert "Added job_clusters as a templated parameter to CreateDatabricksWorkfl…" (#45035)``

6.13.0
......

Features
~~~~~~~~

* ``Allow Databricks SQL hook to cancel timed out queries (#42668)``
* ``Added support for job_parameters and dbt_commands in DatabricksRunNowOperator (#43895)``
* ``Enable workload identity authentication for the Databricks provider (#41639)``

Misc
~~~~

* ``Add support for semicolon stripping to DbApiHook, PrestoHook, and TrinoHook (#41916)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Start porting DAG definition code to the Task SDK (#43076)``

6.12.0
......

Features
~~~~~~~~

* ``Add TimeoutError to be a retryable error in databricks provider (#43137)``
* ``Add ClientConnectorError to be a retryable error in databricks provider (#43091)``

Bug Fixes
~~~~~~~~~

* ``DatabricksHook: fix status property to work with ClientResponse used in async mode (#43333)``
* ``[DatabricksHook] Respect connection settings (#42618)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Split providers out of the main "airflow/" tree into a UV workspace project (#42505)``

6.11.0
......

Features
~~~~~~~~

* ``Add 'on_kill' to Databricks Workflow Operator (#42115)``

Misc
~~~~

* ``add warning log when task_key>100 (#42813)``
* ``Add debug logs to print Request/Response data in  Databricks provider (#42662)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

6.10.0
......

Features
~~~~~~~~

* ``(feat) databricks repair run with reason match and appropriate new settings (#41412)``

Misc
~~~~

* ``Removed deprecated method reference airflow.www.auth.has_access when min airflow version >= 2.8.0 (#41747)``
* ``remove deprecated soft_fail from providers (#41710)``

6.9.0
.....

.. note::
  This release of provider is only available for Airflow 2.8+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.8.0 (#41396)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

6.8.0
.....

.. note::
  This release reverts some of the functionality added in 6.7.0
  around json parameter compatible with XComs, Jinja expression values

Features
~~~~~~~~

* ``Add DatabricksWorkflowPlugin (#40724)``

Bug Fixes
~~~~~~~~~

* ``DatabricksPlugin - Fix dag view redirect URL by using url_for redirect (#41040)``
* ``Fix named parameters templating in Databricks operators (#40864)``

Misc
~~~~

* ``[Databricks Provider] Revert PRs #40864 and #40471 (#41050)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "Add DatabricksWorkflowPlugin (#40153)" (#40714)``
   * ``Add DatabricksWorkflowPlugin (#40153)``

6.7.0
.....

Features
~~~~~~~~

* ``Make Databricks operators' json parameter compatible with XComs, Jinja expression values (#40471)``

Bug Fixes
~~~~~~~~~

* ``Bug/fix support azure managed identities in Databricks operator (#40332)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Enable enforcing pydocstyle rule D213 in ruff. (#40448)``

6.6.0
.....

Features
~~~~~~~~

* ``Add DatabricksTaskOperator (#40013)``
* ``Add DatabricksWorkflowTaskGroup (#39771)``

Bug Fixes
~~~~~~~~~

* ``Databricks: optional include of user names in 'list_jobs' (#40178)``

Misc
~~~~

* ``implement per-provider tests with lowest-direct dependency resolution (#39946)``
* ``Lower log levels from INFO to DEBUG to reduce log verbosity - Databricks provider auth (#39941)``
* ``Update pandas minimum requirement for Python 3.12 (#40272)``

6.5.0
.....

Features
~~~~~~~~

* ``add deferrable support to 'DatabricksNotebookOperator' (#39295)``

Bug Fixes
~~~~~~~~~

* ``get all failed tasks errors in when exception raised in DatabricksCreateJobsOperator (#39354)``

Misc
~~~~

* ``Faster 'airflow_version' imports (#39552)``
* ``Simplify 'airflow_version' imports (#39497)``
* ``Better typing for BaseOperator 'defer' (#39742)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Reapply templates for all providers (#39554)``

6.4.0
.....

.. note::
  This release of provider is only available for Airflow 2.7+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Features
~~~~~~~~

* ``Add DatabricksNotebookOperator (#39178)``
* ``Add notification settings parameters (#39175)``
* ``[FEAT] raise exception with main notebook error in DatabricksRunNowDeferrableOperator (#39110)``

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.7.0 (#39240)``

6.3.0
.....

Features
~~~~~~~~

* ``Add cancel_previous_run to DatabricksRunNowOperator (#38702)``
* ``add repair_run support to DatabricksRunNowOperator in deferrable mode (#38619)``
* ``Adds job_id as path param in update permission (#38962)``

Bug Fixes
~~~~~~~~~

* ``Fix remaining D401 checks (#37434)``
* ``Update ACL during job reset (#38741)``
* ``Remove extra slash from update permission endpoint (#38918)``
* ``DatabricksRunNowOperator: fix typo in latest_repair_id (#39050)``

Misc
~~~~

* ``refactor(databricks): remove redundant else block (#38397)``
* ``Rename 'DatabricksSqlOperator''s fields' names to comply with templated fields validation (#38052)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Update yanked versions in providers changelogs (#38262)``
   * ``Bump ruff to 0.3.3 (#38240)``
   * ``Restore Python 3.12 support for Databricks (#38207)``
   * ``Add comment about versions updated by release manager (#37488)``
   * ``Exclude Python 3.12 for Databricks provider (#38070)``
   * ``Prepare docs 1st wave (RC1) March 2024 (#37876)``
   * ``update pre-commit (#37665)``
   * ``Prepare docs 1st wave (RC1) April 2024 (#38863)``
   * ``Prepare docs 1st wave (RC2) April 2024 (#38995)``

6.2.0
.....

Features
~~~~~~~~

* ``Update DatabricksSqlOperator to work with namedtuple (#37025)``

Misc
~~~~

* ``Bump aiohttp min version to avoid CVE-2024-23829 and CVE-2024-23334 (#37110)``
* ``feat: Switch all class, functions, methods deprecations to decorators (#36876)``
* ``Get rid of pytest-httpx as dependency (#37334)``

6.1.0
.....

Features
~~~~~~~~

* ``[FEAT] adds repair run functionality for databricks (#36601)``

Bug Fixes
~~~~~~~~~

* ``Fix databricks_sql hook query failing on empty result for return_tuple (#36827)``
* ``Rename columns to valid namedtuple attributes + ensure Row.fields are retrieved as tuple (#36949)``
* ``check status before DatabricksSubmitRunOperator & DatabricksSubmitRunOperator executes in deferrable mode (#36862)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Standardize airflow build process and switch to Hatchling build backend (#36537)``
   * ``Run mypy checks for full packages in CI (#36638)``
   * ``Prepare docs 1st wave of Providers January 2024 (#36640)``
   * ``Speed up autocompletion of Breeze by simplifying provider state (#36499)``
   * ``Provide the logger_name param in providers hooks in order to override the logger name (#36675)``
   * ``Revert "Provide the logger_name param in providers hooks in order to override the logger name (#36675)" (#37015)``
   * ``Prepare docs 2nd wave of Providers January 2024 (#36945)``

6.0.0
.....

.. note::
  This release of provider is only available for Airflow 2.6+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Breaking changes
~~~~~~~~~~~~~~~~

* ``Return common data structure in DBApi derived classes (#36205)``

Bug Fixes
~~~~~~~~~

* ``Fix: Implement support for 'fetchone()' in the ODBCHook and the Databricks SQL Hook (#36161)``

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.6.0 (#36017)``
* ``fix typos in DatabricksSubmitRunOperator (#36248)``
* ``Add code snippet formatting in docstrings via Ruff (#36262)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare docs 1st wave of Providers December 2023 (#36112)``
   * ``Prepare docs 1st wave of Providers December 2023 RC2 (#36190)``
   * ``Re-apply updated version numbers to 2nd wave of providers in December (#36380)``
   * ``Prepare 2nd wave of providers in December (#36373)``

5.0.1 (YANKED)
..............

.. warning:: This release has been **yanked** with a reason: ``The provider DBApiHook output returned broken output.``

Misc
~~~~

* ``Make pyodbc.Row and databricks.Row JSON-serializable via new 'make_serializable' method (#32319)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Use reproducible builds for providers (#35693)``
   * ``Fix and reapply templates for provider documentation (#35686)``

5.0.0
.....

Breaking changes
~~~~~~~~~~~~~~~~

The ``offset`` parameter has been deprecated from ``list_jobs`` in favor of faster pagination with ``page_token`` similarly to `Databricks API <https://docs.databricks.com/api/workspace/jobs/list>`_.

* ``Remove offset-based pagination from 'list_jobs' function in 'DatabricksHook' (#34926)``

4.7.0
.....

Features
~~~~~~~~

* ``Add operator to create jobs in Databricks (#35156)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare docs 3rd wave of Providers October 2023 (#35187)``
   * ``Pre-upgrade 'ruff==0.0.292' changes in providers (#35053)``
   * ``D401 Support - Providers: DaskExecutor to Github (Inclusive) (#34935)``

4.6.0
.....

.. note::
  This release of provider is only available for Airflow 2.5+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Features
~~~~~~~~

* ``Add 'DatabricksHook' ClusterState (#34643)``

Bug Fixes
~~~~~~~~~

* ``Respect 'soft_fail' parameter in 'DatabricksSqlSensor' (#34544)``
* ``Respect 'soft_fail' argument when running DatabricksPartitionSensor (#34517)``
* ``Decode response in f-string (#34518)``

Misc
~~~~

* ``Bump min airflow version of providers (#34728)``
* ``Use aiohttp.BasicAuth instead of HTTPBasicAuth for aiohttp session in databricks hook (#34590)``
* ``Update 'list_jobs' function in 'DatabricksHook' to token-based pagination  (#33472)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Refactor usage of str() in providers (#34320)``


4.5.0
.....

Features
~~~~~~~~

* ``Add "QUEUED" to RUN_LIFE_CYCLE_STATES following deployment of … (#33886)``
* ``allow DatabricksSubmitRunOperator to accept a pipeline name for a pipeline_task (#32903)``

Misc
~~~~

* ``Replace sequence concatenation by unpacking in Airflow providers (#33933)``
* ``Improve modules import in Airflow providers by some of them into a type-checking block (#33754)``
* ``Use literal dict instead of calling dict() in providers (#33761)``
* ``Use f-string instead of  in Airflow providers (#33752)``

4.4.0
.....

.. note::
  This release excluded databricks-sql-connector version 2.9.0 due to a bug that it does not properly declare urllib3
  for more information please see https://github.com/databricks/databricks-sql-python/issues/190

Features
~~~~~~~~

* ``Add Service Principal OAuth for Databricks. (#33005)``

Misc
~~~~

* ``Update docs in databricks.py - we use 2.1 now (#32340)``
* ``Do not create lists we don't need (#33519)``
* ``Refactor: Improve detection of duplicates and list sorting (#33675)``
* ``Simplify conditions on len() in other providers (#33569)``
* ``Refactor: Simplify code in smaller providers (#33234)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Ecldude databrick connector 2.9.0 due to a bug (#33311)``

4.3.3
.....

Misc
~~~~

* ``Add a new parameter to SQL operators to specify conn id field (#30784)``

4.3.2
.....

Bug Fixes
~~~~~~~~~

* ``fix(providers/databricks): remove the execute method from to-be-deprecated DatabricksRunNowDeferrableOperator (#32806)``

Misc
~~~~

* ``Add missing execute_complete method for 'DatabricksRunNowOperator' (#32689)``
* ``Add more accurate typing for DbApiHook.run method (#31846)``

4.3.1
.....

Bug Fixes
~~~~~~~~~

* ``Modify 'template_fields' of 'DatabricksSqlOperator' to support parent class fields (#32253)``

Misc
~~~~

* ``Add default_deferrable config (#31712)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``D205 Support - Providers: Databricks to Github (inclusive) (#32243)``
   * ``Improve provider documentation and README structure (#32125)``
   * ``Remove spurious headers for provider changelogs (#32373)``
   * ``Prepare docs for July 2023 wave of Providers (#32298)``

4.3.0
.....

.. note::
  This release dropped support for Python 3.7

Features
~~~~~~~~

* ``add a return when the event is yielded in a loop to stop the execution (#31985)``

Bug Fixes
~~~~~~~~~

* ``Fix type annotation (#31888)``
* ``Fix Databricks SQL operator serialization (#31780)``
* ``Making Databricks run related multi-query string in one session again (#31898) (#31899)``

Misc
~~~~
* ``Remove return statement after yield from triggers class (#31703)``
* ``Remove Python 3.7 support (#30963)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Improve docstrings in providers (#31681)``
   * ``Add discoverability for triggers in provider.yaml (#31576)``
   * ``Add D400 pydocstyle check - Providers (#31427)``
   * ``Add note about dropping Python 3.7 for providers (#32015)``

4.2.0
.....

.. note::
  This release of provider is only available for Airflow 2.4+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Features
~~~~~~~~

* ``Add conditional output processing in SQL operators (#31136)``
* ``Add cancel all runs functionality to Databricks hook (#31038)``
* ``Add retry param in databrics async operator (#30744)``
* ``Add repair job functionality to databricks hook (#30786)``
* ``Add 'DatabricksPartitionSensor' (#30980)``

Misc
~~~~

* ``Bump minimum Airflow version in providers (#30917)``
* ``Deprecate databricks async operator (#30761)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Move TaskInstanceKey to a separate file (#31033)``
   * ``Use 'AirflowProviderDeprecationWarning' in providers (#30975)``
   * ``Add full automation for min Airflow version for providers (#30994)``
   * ``Add cli cmd to list the provider trigger info (#30822)``
   * ``Use '__version__' in providers not 'version' (#31393)``
   * ``Fixing circular import error in providers caused by airflow version check (#31379)``
   * ``Prepare docs for May 2023 wave of Providers (#31252)``

4.1.0
.....

Features
~~~~~~~~

* ``Add delete inactive run functionality to databricks provider (#30646)``
* ``Databricks SQL sensor (#30477)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add mechanism to suspend providers (#30422)``

4.0.1
.....

Bug Fixes
~~~~~~~~~

* ``DatabricksSubmitRunOperator to support taskflow (#29840)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``adding trigger info to provider yaml (#29950)``

4.0.0
.....

Breaking changes
~~~~~~~~~~~~~~~~

The ``DatabricksSqlHook`` is now conforming to the same semantics as all the other ``DBApiHook``
implementations and returns the same kind of response in its ``run`` method. Previously (pre 4.* versions
of the provider, the Hook returned Tuple of ("cursor description", "results") which was not compatible
with other DBApiHooks that return just "results". After this change (and dependency on common.sql >= 1.3.1),
The ``DatabricksSqlHook`` returns now "results" only. The ``description`` can be retrieved via
``last_description`` field of the hook after ``run`` method completes.

That makes the ``DatabricksSqlHook`` suitable for generic SQL operator and detailed lineage analysis.

If you had custom hooks or used the Hook in your TaskFlow code or custom operators that relied on this
behaviour, you need to adapt your DAGs.

The Databricks ``DatabricksSQLOperator`` is also more standard and derives from common
``SQLExecuteQueryOperator`` and uses more consistent approach to process output when SQL queries are run.
However in this case the result returned by ``execute`` method is unchanged (it still returns Tuple of
("description", "results") and this Tuple is pushed to XCom, so your DAGs relying on this behaviour
should continue working without any change.

* ``Fix errors in Databricks SQL operator introduced when refactoring (#27854)``
* ``Bump common.sql provider to 1.3.1 (#27888)``

Bug Fixes
~~~~~~~~~

* ``Fix templating fields and do_xcom_push in DatabricksSQLOperator (#27868)``
* ``Fixing the behaviours of SQL Hooks and Operators finally (#27912)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare for follow-up release for November providers (#27774)``

3.4.0 (YANKED)
..............

.. warning:: This release has been **yanked** with a reason: ``There is a bug in DatabricsksSQLOperator``

.. note::
  This release of provider is only available for Airflow 2.3+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Misc
~~~~

* ``Move min airflow version to 2.3.0 for all providers (#27196)``
* ``Replace urlparse with urlsplit (#27389)``

Features
~~~~~~~~

* ``Add SQLExecuteQueryOperator (#25717)``
* ``Use new job search API for triggering Databricks job by name (#27446)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Update old style typing (#26872)``
   * ``Enable string normalization in python formatting - providers (#27205)``

3.3.0
.....

Features
~~~~~~~~

* ``DatabricksSubmitRunOperator dbt task support (#25623)``

Misc
~~~~

* ``Add common-sql lower bound for common-sql (#25789)``
* ``Remove duplicated connection-type within the provider (#26628)``

Bug Fixes
~~~~~~~~~

* ``Databricks: fix provider name in the User-Agent string (#25873)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Apply PEP-563 (Postponed Evaluation of Annotations) to non-core airflow (#26289)``
   * ``D400 first line should end with period batch02 (#25268)``

3.2.0
.....

Features
~~~~~~~~

* ``Databricks: update user-agent string (#25578)``
* ``More improvements in the Databricks operators (#25260)``
* ``Improved telemetry for Databricks provider (#25115)``
* ``Unify DbApiHook.run() method with the methods which override it (#23971)``

Bug Fixes
~~~~~~~~~

* ``Databricks: fix test_connection implementation (#25114)``
* ``Do not convert boolean values to string in deep_string_coerce function (#25394)``
* ``Correctly handle output of the failed tasks (#25427)``
* ``Databricks: Fix provider for Airflow 2.2.x (#25674)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``updated documentation for databricks operator (#24599)``
   * ``Prepare docs for new providers release (August 2022) (#25618)``

3.1.0
.....

Features
~~~~~~~~

* ``Added databricks_conn_id as templated field (#24945)``
* ``Add 'test_connection' method to Databricks hook (#24617)``
* ``Move all SQL classes to common-sql provider (#24836)``

Bug Fixes
~~~~~~~~~

* ``Update providers to use functools compat for ''cached_property'' (#24582)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Automatically detect if non-lazy logging interpolation is used (#24910)``
   * ``Remove "bad characters" from our codebase (#24841)``
   * ``Move provider dependencies to inside provider folders (#24672)``
   * ``Remove 'hook-class-names' from provider.yaml (#24702)``

3.0.0
.....

Breaking changes
~~~~~~~~~~~~~~~~

.. note::
  This release of provider is only available for Airflow 2.2+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Features
~~~~~~~~

* ``Add Deferrable Databricks operators (#19736)``
* ``Add git_source to DatabricksSubmitRunOperator (#23620)``

Bug Fixes
~~~~~~~~~

* ``fix: DatabricksSubmitRunOperator and DatabricksRunNowOperator cannot define .json as template_ext (#23622) (#23641)``
* ``Fix UnboundLocalError when sql is empty list in DatabricksSqlHook (#23815)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``AIP-47 - Migrate databricks DAGs to new design #22442 (#24203)``
   * ``Introduce 'flake8-implicit-str-concat' plugin to static checks (#23873)``
   * ``Add explanatory note for contributors about updating Changelog (#24229)``
   * ``Prepare docs for May 2022 provider's release (#24231)``
   * ``Update package description to remove double min-airflow specification (#24292)``

2.7.0
.....

Features
~~~~~~~~

* ``Update to the released version of DBSQL connector``
* ``DatabricksSqlOperator - switch to databricks-sql-connector 2.x``
* ``Further improvement of Databricks Jobs operators (#23199)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Address review comments``
   * ``Clean up in-line f-string concatenation (#23591)``
   * ``Use new Breese for building, pulling and verifying the images. (#23104)``

2.6.0
.....

Features
~~~~~~~~

* ``More operators for Databricks Repos (#22422)``
* ``Add a link to Databricks Job Run (#22541)``
* ``Databricks SQL operators are now Python 3.10 compatible (#22886)``

Bug Fixes
~~~~~~~~~

* ``Databricks: Correctly handle HTTP exception (#22885)``

Misc
~~~~

* ``Refactor 'DatabricksJobRunLink' to not create ad hoc TaskInstances (#22571)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Update black precommit (#22521)``
   * ``Fix new MyPy errors in main (#22884)``
   * ``Prepare mid-April provider documentation. (#22819)``

   * ``Prepare for RC2 release of March Databricks provider (#22979)``

2.5.0
.....

Features
~~~~~~~~

* ``Operator for updating Databricks Repos (#22278)``

Bug Fixes
~~~~~~~~~

* ``Fix mistakenly added install_requires for all providers (#22382)``

2.4.0
.....

Features
~~~~~~~~

* ``Add new options to DatabricksCopyIntoOperator (#22076)``
* ``Databricks hook - retry on HTTP Status 429 as well (#21852)``

Misc
~~~~

* ``Skip some tests for Databricks from running on Python 3.10 (#22221)``

2.3.0
.....

Features
~~~~~~~~

* ``Add-showing-runtime-error-feature-to-DatabricksSubmitRunOperator (#21709)``
* ``Databricks: add support for triggering jobs by name (#21663)``
* ``Added template_ext = ('.json') to databricks operators #18925 (#21530)``
* ``Databricks SQL operators (#21363)``

Bug Fixes
~~~~~~~~~

* ``Fixed changelog for January 2022 (delayed) provider's release (#21439)``

Misc
~~~~

* ``Support for Python 3.10``
* ``Updated Databricks docs for correct jobs 2.1 API and links (#21494)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add documentation for January 2021 providers release (#21257)``
   * ``Remove ':type' lines now sphinx-autoapi supports typehints (#20951)``

2.2.0
.....

Features
~~~~~~~~

* ``Add 'wait_for_termination' argument for Databricks Operators (#20536)``
* ``Update connection object to ''cached_property'' in ''DatabricksHook'' (#20526)``
* ``Remove 'host' as an instance attr in 'DatabricksHook' (#20540)``
* ``Databricks: fix verification of Managed Identity (#20550)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix MyPy Errors for Databricks provider. (#20265)``
   * ``Use typed Context EVERYWHERE (#20565)``
   * ``Fix template_fields type to have MyPy friendly Sequence type (#20571)``
   * ``Fix mypy databricks operator (#20598)``
   * ``Update documentation for provider December 2021 release (#20523)``

2.1.0
.....

Features
~~~~~~~~

* ``Databricks: add more methods to represent run state information (#19723)``
* ``Databricks - allow Azure SP authentication on other Azure clouds (#19722)``
* ``Databricks: allow to specify PAT in Password field (#19585)``
* ``Databricks jobs 2.1 (#19544)``
* ``Update Databricks API from 2.0 to 2.1 (#19412)``
* ``Authentication with AAD tokens in Databricks provider (#19335)``
* ``Update Databricks operators to match latest version of API 2.0 (#19443)``
* ``Remove db call from DatabricksHook.__init__() (#20180)``

Bug Fixes
~~~~~~~~~

* ``Fixup string concatenations (#19099)``
* ``Databricks hook: fix expiration time check (#20036)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare documentation for October Provider's release (#19321)``
   * ``Refactor DatabricksHook (#19835)``
   * ``Update documentation for November 2021 provider's release (#19882)``
   * ``Unhide changelog entry for databricks (#20128)``
   * ``Update documentation for RC2 release of November Databricks Provider (#20086)``

2.0.2
.....

Bug Fixes
~~~~~~~~~
   * ``Move DB call out of DatabricksHook.__init__ (#18339)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Static start_date and default arg cleanup for misc. provider example DAGs (#18597)``

2.0.1
.....

Misc
~~~~

* ``Optimise connection importing for Airflow 2.2.0``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Update description about the new ''connection-types'' provider meta-data (#17767)``
   * ``Import Hooks lazily individually in providers manager (#17682)``
   * ``Prepares docs for Rc2 release of July providers (#17116)``
   * ``Prepare documentation for July release of providers. (#17015)``
   * ``Removes pylint from our toolchain (#16682)``

2.0.0
.....

Breaking changes
~~~~~~~~~~~~~~~~

* ``Auto-apply apply_default decorator (#15667)``

.. warning:: Due to apply_default decorator removal, this version of the provider requires Airflow 2.1.0+.
   If your Airflow version is < 2.1.0, and you want to install this provider version, first upgrade
   Airflow to at least version 2.1.0. Otherwise your Airflow package version will be upgraded
   automatically and you will have to manually run ``airflow upgrade db`` to complete the migration.

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepares provider release after PIP 21 compatibility (#15576)``
   * ``An initial rework of the 'Concepts' docs (#15444)``
   * ``Remove Backport Providers (#14886)``
   * ``Updated documentation for June 2021 provider release (#16294)``
   * ``Add documentation for Databricks connection (#15410)``
   * ``More documentation update for June providers release (#16405)``
   * ``Synchronizes updated changelog after buggfix release (#16464)``

1.0.1
.....

Updated documentation and readme files.

1.0.0
.....

Initial version of the provider.
