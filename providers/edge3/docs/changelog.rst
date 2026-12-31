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

``apache-airflow-providers-edge3``


Changelog
---------

5.3.0
.....

.. note::
  Before running connection tests through ``EdgeExecutor``, upgrade the Edge workers
  that can receive them to provider version 5.3.0 or later. Older workers may not
  recognize connection-test jobs. Existing Dag tasks use the same workload format.

Features
~~~~~~~~

* ``Support connection-test workloads in EdgeExecutor (#75598)``

Bug Fixes
~~~~~~~~~

* ``List only the jobs of readable Dags on the Edge Worker Jobs page (#79954)``

Misc
~~~~

* ``Pass workloads to new Edge worker subprocesses in a temporary file instead of a command-line argument (#79958)``
* ``Bump @tanstack/react-query to 5.108.9, react-router-dom to 7.18.8, @trivago/prettier-plugin-sort-imports to 6.1.2, @types/node to 26.6.12, @types/react to 19.3.4, @typescript-eslint/eslint-plugin, @typescript-eslint/parser, @typescript-eslint/utils and typescript-eslint to 8.76.0, @vitejs/plugin-react to 6.3.1, eslint to 10.17.0, eslint-config-prettier to 10.2.0, globals to 17.15.0, prettier to 3.10.3 and vite to 8.4.5 (#79865)``
* ``Bump axios to 1.22.0 (#79731)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add specs to mocks in edge3, duckdb and other provider tests (#79876)``

5.2.2
.....

Bug Fixes
~~~~~~~~~

* ``Use the routed path when checking the edge worker token method (#78241)``

Misc
~~~~

* ``Declare the 'lockfile' dependency the provider imports directly (#78925)``
* ``Bump Edge UI dependencies (@tanstack/react-query 5.108.4, react-router-dom 7.18.7, vite 8.4.0, typescript-eslint 8.74.0, eslint 10.16.0) (#78088)``

Doc-only
~~~~~~~~

* ``Fix typos and grammar errors across documentation (#78438)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Sync pnpm to 10.34.9 everywhere it is pinned (#77219)``
   * ``Block imports of the core Variable model in provider code (#77854)``
   * ``[main] CI: Upgrade important CI environment (#78151)``

5.2.1
.....

Bug Fixes
~~~~~~~~~

* ``Fix EdgeExecutor purge deadlocks that crash the scheduler (#77496)``
* ``Return 404 for missing task logs in the Edge worker API (#72908)``

Misc
~~~~

* ``Bump eslint-plugin-perfectionist to 5.14.0 in the Edge3 web UI (#77397)``
* ``Bump @typescript-eslint/eslint-plugin, @typescript-eslint/parser, @typescript-eslint/utils and typescript-eslint to 8.72.2, eslint to 10.15.0, eslint-plugin-react-refresh to 0.5.8, prettier to 3.10.1, vite to 8.3.8 (#77329)``

Doc-only
~~~~~~~~

* ``Normalize the license header format in the provider documentation files (#75838)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

5.2.0
.....

.. note::
  This release includes a database migration, which is why it is a minor release although it only
  contains bug fixes. The migration changes ``edge_job.command`` from ``VARCHAR(2048)`` to ``TEXT``
  (``MEDIUMTEXT`` on MySQL), so large deadline callback payloads no longer crash the scheduler. Run
  ``airflow db migrate`` after upgrading.

Bug Fixes
~~~~~~~~~

* ``Edge: Return 400 instead of 500 on invalid worker version (#72925)``
* ``Fix scheduler crash loop from large Edge deadline callbacks (#74445)``

Misc
~~~~

* ``Bump @tanstack/react-query to 5.107.1, axios to 1.21.1, react-hotkeys-hook to 5.4.0, @rolldown/plugin-babel to 0.3.1, @vitejs/plugin-react to 6.3.0, vite to 8.3.7 (#77039)``
* ``Bump @chakra-ui/react to 3.38.0, @tanstack/react-query to 5.106.1, semver to 7.8.6, vite to 8.3.6 (#76763)``
* ``Bump happy-dom to 21.0.4 in edge plugin UI (#76097)``
* ``Bump @tanstack/react-query to 5.105.2, axios to 1.21.0, react-router-dom to 7.18.5, typescript-eslint to 8.72.1, eslint to 10.14.0, vite to 8.3.5 and other edge UI dependencies (#76615)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix global env vars shadowing team secrets in tasks and triggers (#75998)``

5.1.1
.....

Bug Fixes
~~~~~~~~~

* ``Fix Edge workers not reporting the final state of deadline callbacks (#74784)``

Misc
~~~~

* ``Bump edge3 UI packages: react and react-dom to 19.3.1, @tanstack/react-query to 5.104.3, typescript-eslint and plugins to 8.71.2, vitest and @vitest/coverage-v8 to 4.1.12, eslint to 10.13.0, eslint-plugin-prettier to 5.5.7 (#75291)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] Upgrade important CI environment (#76278)``
   * ``[main] Upgrade important CI environment (#75270)``
   * ``Allow FastAPI 0.137+ by requiring cadwyn 8.1 (#75689)``

5.1.0
.....

.. note::
  Instead of strict queue order, ``EdgeExecutor`` now hands out queued callbacks first, then tasks
  by ``priority_weight``, as in the other executors. A steady stream of higher-priority tasks can
  hold back lower-priority tasks on the same queue. With the default
  ``[core] default_task_weight_rule`` of ``downstream``, a task's weight includes the weights of its
  downstream tasks. Upstream tasks of large Dags therefore go first even when no ``priority_weight``
  is set. Setting the rule to ``absolute`` keeps tasks without their own ``priority_weight`` in
  queue order among themselves. The rule affects every executor.

Features
~~~~~~~~

* ``Support priority_weight in EdgeExecutor (#72057)``
* ``Keep Edge worker logs separate for each task attempt and loop iteration (#74345)``

Misc
~~~~

* ``Bump Edge UI dependencies: @tanstack/react-query to 5.104.2, @types/node to 26.6.5, @typescript-eslint packages and typescript-eslint to 8.71.1, @vitejs/plugin-react to 6.1.2, eslint to 10.12.0, globals to 17.13.0, happy-dom to 20.14.6, prettier to 3.9.10, vite to 8.3.4 and vite-plugin-dts to 5.1.2 (#74879)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Stop parallel prek hooks racing on __pycache__ cleanup (#73823)``
   * ``Pass runtime values to example Dag shell commands through env (#73787)``
   * ``Run loop gates and advance iterations atomically (#74348)``

5.0.0
.....

.. note::
    Edge task attempts now use UUIDs as their identity in the worker API and stored
    job state. Upgrade API servers before schedulers, and ensure workers advertise
    UUID support before scheduling tasks that use the new identity.

.. warning::
  ``EdgeExecutor`` now counts the tasks and callbacks it has queued against ``[core] parallelism``, as the
  other executors do. Until now that limit had no effect on Edge. If a scheduler keeps more than
  ``parallelism`` (default 32) workloads in flight on Edge, raise ``[core] parallelism``. Otherwise
  the scheduler leaves the rest in ``scheduled`` state until slots free up.

Breaking changes
~~~~~~~~~~~~~~~~

* ``Isolate Edge job state by task attempt UUID (#73918)``
* ``Make EdgeExecutor respect [core] parallelism (#72048)``

Features
~~~~~~~~

* ``Add OIDC worker token verification to Edge3 (#72262)``

Bug Fixes
~~~~~~~~~

* ``Keep retried task attempts and their data under the attempt UUID (#74222)``
* ``Fix scheduler crash on restart with queued or running Edge tasks (#73832)``
* ``Fix airflow edge list-workers always showing null concurrency (#72959)``

Misc
~~~~

* ``Drop support for Python 3.10 (#74157)``
* ``Bump '@tanstack/react-query' to 5.104.0, 'react-router-dom' to 7.18.4, '@types/node' to 26.6.3, '@typescript-eslint/eslint-plugin', '@typescript-eslint/parser', and '@typescript-eslint/utils' to 8.70.1, 'eslint' to 10.11.0, 'eslint-plugin-perfectionist' to 5.12.1, 'prettier' to 3.9.9, 'typescript-eslint' to 8.70.1, 'vite' to 8.3.1, and 'vite-plugin-dts' to 5.1.1 (#74107)``
* ``Unify executor workload queues (#63491)``
* ``Bump the Edge UI packages: react and react-dom to 19.3.0, the @typescript-eslint packages to 8.70.0, eslint to 10.10.0, @types/node to 26.5.1, @types/react and @types/react-dom to 19.3.0, eslint-plugin-react-refresh to 0.5.7 and happy-dom to 20.14.5 (#73342)``
* ``Bump the Edge UI packages: the @typescript-eslint packages to 8.69.0, @eslint/compat to 2.1.1, @rolldown/plugin-babel to 0.2.4, @types/node to 26.5.0, @types/react-dom to 19.2.7, eslint-plugin-react-refresh to 0.5.6, globals to 17.12.0, happy-dom to 20.14.0 and vite-plugin-dts to 5.1.0 (#72998)``
* ``Add TypedDict type hints for AirflowPlugin list fields (#69761)``

Doc-only
~~~~~~~~

* ``Update provider READMEs for the Python 3.11 baseline (#74158)``
* ``Render the database ERD as a searchable Mermaid diagram instead of an image (#72006)``
* ``Clarify that AccessView.JOBS is the Edge worker management permission (#72627)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Apply ruff Python 3.11 fixes to providers (#74155)``
   * ``Make Edge executor adoption test immune to executor_loader reloads (#74122)``
   * ``Prepare ad-hoc providers release 2026-10-02 (#74097)``
   * ``[main] Upgrade important CI environment (#73629)``
   * ``Prepare providers release 2026-09-22 (#73506)``
   * ``Revert "[main] Upgrade important CI environment (#73308)" (#73621)``
   * ``[main] Upgrade important CI environment (#73308)``
   * ``Add missing test modules for the edge3 provider (#73111)``

4.3.2
.....

Bug Fixes
~~~~~~~~~

* ``Fix mismatched AirflowConfigException in celery and edge3 (#72437)``

Misc
~~~~

* ``Bump Edge3 UI JavaScript dependencies (#72528)``
* ``Pin pnpm version for FAB and Edge3 UI so bumps keep security overrides (#72390)``
* ``Bump Edge3 UI JavaScript dependencies (#72257)``
* ``Change edge worker heartbeat message from info to debug (#72197)``
* ``Bump Edge3 UI JavaScript dependencies (#71902)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add tests for edge3 worker API app and JWT auth (#72482)``
   * ``[main] Upgrade important CI environment (#71590)``

4.3.1
.....

Misc
~~~~

* ``UI: Stop using React.FC and the React type namespace (#71563)``
* ``Bump eslint-plugin-react-refresh to 0.5.4 (#71631)``
* ``Bump @testing-library/jest-dom to 7.0.1, @types/node to 26.2.0, eslint to 10.8.1 and happy-dom to 20.11.2 (#71601)``
* ``Bump axios to 1.19.0, react-router-dom to 7.18.2, vite to 8.2.1, typescript-eslint to 8.66.0 and 10 other UI dependencies (#71420)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] CI: Upgrade important CI environment (#70501)``


4.3.0
.....

Features
~~~~~~~~

* ``Add queue parameter to edge list-workers subcommand (#70436)``

Bug Fixes
~~~~~~~~~

* ``Edge3: Exit non-zero when worker admin CLI commands fail (#70112)``

Misc
~~~~

* ``Bump the edge-ui-package-updates group across 1 directory with 3 updates (#70848)``
* ``Bump the edge-ui-package-updates group across 1 directory with 31 updates (#70616)``
* ``Add team_name tagging to multi team dag metrics (#69943)``
* ``Bump @types/node to 26.1.2 (#70870)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix operators declaring template_fields/template_ext as bare strings (#70916)``

4.2.0
.....

Features
~~~~~~~~

* ``Add worker-name filter to 'airflow edge list-workers' (#70095)``
* ``Add team name tags to Edge worker metrics (#69149)``

Bug Fixes
~~~~~~~~~

* ``Bring back edge worker metric compatibility with Airflow 3.2 (#67328)``

Misc
~~~~

* ``Upgrade NPM dependencies in edge provider (#70253)``
* ``Bump axios in /providers/edge3/src/airflow/providers/edge3/plugins/www (#70145)``
* ``Change log level from info to debug for Edge job fetch (#68736)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix flaky static checks caused by migration-reference hook race (#70170)``
   * ``[main] Upgrade important CI environment (#69694)``
   * ``Fix flaky test_adjust_maintenance_mode_based_on_sysinfo_exit (#69738)``


4.1.0
.....

Features
~~~~~~~~

* ``Add team_name tag to Edge executor sync metric (#69005)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix inconsistency between generated provider docs and pyproject.toml (#68991)``
   * ``Thread version_data through BundleInfo to worker-side bundle initialization (#67217)``

4.0.0
.....

.. note::
    The worker-bound ``TaskInstance`` fields exchanged over the Edge worker API are now
    defined by the versioned execution API schema instead of a duplicated ``TaskInstanceDTO``
    (#68390). The regenerated Edge worker API spec drops ``parent_context_carrier`` and sources
    the ``queue`` field from the shared schema. Upgrade your Edge workers together with the
    Airflow API server so both sides of the worker API agree on the contract.

Breaking changes
~~~~~~~~~~~~~~~~

* ``Version the worker-bound TaskInstance fields in the execution API schema (#68390)``

Doc-only
~~~~~~~~

* ``Fix typo and restore SVG diagram headers (#68435)``
* ``Fix Typo in EdgeExecutor Architecture diagram (#68401)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix BackfillDagRun.partition_key type annotation (str, not datetime) (#68432)``
   * ``Bump the edge-ui-package-updates group across 1 directory with 14 updates (#68469)``

3.8.0
.....

.. note::
    The new execute-callback worker support (#67679) requires Apache Airflow 3.3+, as it relies on APIs available only in Airflow 3.3 and later. The Edge provider itself continues to support Apache Airflow 3.0+; the execute-callback feature is simply inactive on older releases.

Features
~~~~~~~~

* ``Fix edge executor to support handling execute callback workload (#67679)``
* ``Add 'awaiting_input' task state for Human-in-the-loop, off the triggerer (#68028)``
* ``Add async connection testing via workers for security isolation (#62343)``

Bug Fixes
~~~~~~~~~

* ``Fix Edge worker fork mode reporting supervisor failures as success (#67887)``
* ``Fix team name authorization bypass in edgeworker (#64556)``
* ``Remove unnecessarily added logging in edge worker (#68019)``

Misc
~~~~

* ``Fix exceptions of positional session use in Edge provider (2) (#67812)``
* ``Bump the edge-ui-package-updates group across 1 directory with 16 updates (#67740)``
* ``Fix exceptions of positional session use in Edge provider (#67661)``
* ``Add prek hook to enforce HTTPException is imported from fastapi (#67367)``
* ``Remove dead auth code from Airflow2 times in Edge (#67374)``
* ``Add prek hook enforcing the "example" tag on example DAGs (#67354)``
* ``Bump the edge-ui-package-updates group across 1 directory with 7 updates (#68087)``
* ``Bump aiohttp regarding dependabot warning (#67978)``

Doc-only
~~~~~~~~

* ``Replace Sphinx Redoc with Swagger API Docs (#67390)``
* ``Correct README.rst common compat version reference inconsistency (#67554)``
* ``Add some more clarifications on edge roles (#67379)``
* ``Clarify WorkerQueuesBase.team_name is an experimental hint, cross-ref workload.rst (#66718)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``fix test in main (#67861)``
   * ``[main] CI: Upgrade important CI environment (#67593)``
   * ``[main] CI: Upgrade important CI environment (#67313)``


3.7.0
.....

Features
~~~~~~~~

* ``Allow using fresh interpreter besides fork() in Edge Worker (#65943)``
* ``Support BaseExecutor.run_workload() for Airflow 3.3 in Edge Worker (#65847)``

Bug Fixes
~~~~~~~~~

* ``Make Edge resilient against log errors (#66995)``
* ``Fix provider DB upgrades with existing tables (#66883)``

Misc
~~~~

* ``Bump the edge-ui-package-updates group across 1 directory with 15 updates (#67002)``
* ``Bump the edge-ui-package-updates group across 1 directory with 6 updates (#66532)``
* ``Regenerate Edge worker OpenAPI spec after #67093 env upgrade (#67188)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix hardcoded OS path in edge provider (#67039)``
   * ``[main] CI: Upgrade important CI environment (#66843)``

3.6.0
.....

Features
~~~~~~~~

* ``Allow automated edge worker maintenance (#66310)``
* ``Relax version checks for remote Edge Workers (#66292)``

Bug Fixes
~~~~~~~~~

* ``Fix ASYNC110 violation in edge3 worker (#66192)``
* ``Fix deadlock and add unit test (#66144)``
* ``Edge worker: bound drain with SIGTERM/SIGKILL escalation (#65838)``
* ``Fix Edge worker SIGTERM storm during API server outage (#65830)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] CI: Upgrade important CI environment (#66068)``
   * ``Fix edge3 worker deadlock regression test on Python 3.14 (#66247)``
   * ``Bump the edge-ui-package-updates group across 1 directory with 11 updates (#66227)``
   * ``Bump the edge-ui-package-updates group across 1 directory with 15 updates (#65802)``
   * ``[main] CI: Upgrade important CI environment (#65933)``
   * ``Remove the DualStatsManager and the Stats interfaces (#63932)``
   * ``Providers wave 2026-04-21 (#65614)``
   * ``Providers wave 2026-04-21``
   * ``Fix typo 'matchning' -> 'matching' (#66427)``

3.5.0
.....

Features
~~~~~~~~

* ``Add extended sysinfo for Edge worker (#65472)``
* ``Add bulk support for maintenance mode entry and exit for edge workers (#65015)``

Misc
~~~~

* ``Bump the edge-ui-package-updates group across 1 directory with 20 updates (#65434)``
* ``Fix Edge provider plugin broken by Vite 8 upgrade (#65387)``
* ``Bump vite in Edge Provider to 8.0 (#65175)``
* ``Move ExecutorCallback execution into a supervised process (#62645)``
* ``Bump axios in /providers/edge3/src/airflow/providers/edge3/plugins/www (#65004)``
* ``Keep DualStatsManager as a try/except import as it is soon going to be removed (#65676)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] CI: Upgrade important CI environment (#65521)``
   * ``Isolate non-provider mypy hooks per distribution with dedicated .build/ venvs (#65492)``
   * ``Remove AirflowException from Edge Example Dag (#64975)``

3.4.0
.....

Features
~~~~~~~~

* ``AIP 67 - Multi-Team: Update Edge Executor to support multi team (#61646)``

Misc
~~~~

* ``Remove dependabot alarms in edge provider plugin (#64788)``
* ``Bump vite in /providers/edge3/src/airflow/providers/edge3/plugins/www (#64800)``
* ``Add no-op _process_workloads to EdgeExecutor to improve readability (#64236)``
* ``Add 4-day cooldown for pnpm dependency resolution (#64337)``
* ``chore(deps-dev): bump happy-dom (#64421)``
* ``Fix dependabot alarms in Edge provider (#64368)``
* ``chore(deps-dev): bump happy-dom (#64272)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``CI: Upgrade important CI environment (#64744)``
   * ``CI: Upgrade important CI environment (#64451)``
   * ``Compat sdk conf follow-up: Celery, Common AI, FAB, Edge3 (#64292)``
   * ``[main] Upgrade important CI environment (#64239)``
   * ``Add 4-day cooldown for uv dependency resolution (#64249)``

3.3.0
.....

Features
~~~~~~~~

* ``Add Bulk operations for edge workers page (#64033)``

Bug Fixes
~~~~~~~~~

* ``Fix edge executor UI navigation when behind reverse proxy with subpath (#63777)``

Misc
~~~~

* ``Fix dependabot alarms for Flatted (#63955)``
* ``Add Python 3.14 Support (#63520)``
* ``Fix make_partial_model (#63716)``
* ``Re-introducing '--use-migration-files' and fix inconsistences between ORM/migration files (#62234)``
* ``Fix dependabot warning regarding flatten lib - providers (#63586)``
* ``Bump pydantic min version to 2.12.3 (#63570)``
* ``Fix dependabot for edge3 on TS (#63375)``
* ``Update edge executor's import conf path to use common compat SDK (#64137)``

Doc-only
~~~~~~~~

* ``Generate ERD diagrams at doc build time instead of committing them (#63402)``
* ``Fix typos and spelling (#64139)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add *.iml to .gitignore in all distributions (#63636)``

3.2.0
.....

Features
~~~~~~~~

* ``Add real-time concurrency control for edge workers via UI (#63142)``

Bug Fixes
~~~~~~~~~

* ``Centralized runtime control of Edge Worker concurrency in distributed deployments (#62896)``
* ``Fix _execution_api_server_url() reading edge.api_url when execution_api_server_url is already set (#63192)``

Doc-only
~~~~~~~~

* ``docs(edge3): add set-worker-concurrency command to deployment guide (#63083)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``chore(deps): bump the edge-ui-package-updates group across 1 directory with 6 updates (#63070)``
   * ``Upgrade 'tar' (#62939)``
   * ``Update dependencies for TS code (#62678)``

3.1.0
.....

Features
~~~~~~~~

* ``Introduce EdgeDBManager: Independent Provider Specific Database Schema Management (#61155)``
* ``Add Filtering to Edge UI Plugin Jobs Page (#61934)``
* ``Route providers to consume Stats from common compat provider (#61812)``

Bug Fixes
~~~~~~~~~

* ``Fix Toaster in Plugin in Edge UI (#55641)``
* ``Executor Synchronous callback workload (#61153)``
* ``Fix edge3 executor startup crash on Airflow < 3.2 (#62593)``

Misc
~~~~

* ``Bump minimum prek version to 0.3.2 in edge3 provider (#62194)``
* ``Auto-discover DB managers from provider.yaml (#62308)``
* ``Upgrade dependency to minimatch (#62303)``
* ``Warn when EdgeDBManager is missing from external_db_managers in config (#62204)``
* ``Replace Base.metadata.remove() hack with dedicated Edge3 declarative base (#62202)``
* ``Bump the edge-ui-package-updates group across 1 directory with 11 updates (#62040)``
* ``Enable dynamic generation of assets for Edge UI Plugin (#56456)``
* ``Dependabot: Upgrade vulnerable rolloup (#62535)``


Doc-only
~~~~~~~~

* ``Add external_db_managers configuration requirement (#62203)``
* ``docs: edge3 db-manager is auto loaded by provider manager (#62550)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove comments for missing features (#61922)``
   * ``Add 'lifecycle' field to provider.yaml schema and all providers per AIP-95 (#62190)``
   * ``Fix version check for RC versions (#61318)``
   * ``CI: Upgrade important CI environment (#62610)``
   * ``Fix all build-system/requires including transitive dependencies (#62570)``
   * ``Prepare documentation for next release of providers (2026-02-24) (#62495)``

3.0.2
.....

Bug Fixes
~~~~~~~~~

* ``Fix ASYNC240: replace blocking filesystem calls with anyio (#61616)``

Misc
~~~~

* ``Bump axios from 1.13.4 to 1.13.5 in /providers/edge3/src/airflow/providers/edge3/plugins/www (#61695)``
* ``Upgrade fastapi and conform openapi schema changes (#61476)``
* ``Bump the edge-ui-package-updates group across 1 directory with 11 updates (#61406)``
* ``Bump Edge Dependencies after Dependabot (#61298)``
* ``Bump happy-dom from 20.3.7 to 20.3.9 in /providers/edge3/src/airflow/providers/edge3/plugins/www in the edge-ui-package-updates group across 1 directory (#61265)``
* ``Bump axios from 1.13.2 to 1.13.3 in /providers/edge3/src/airflow/providers/edge3/plugins/www in the edge-ui-package-updates group across 1 directory (#61220)``
* ``Bump the edge-ui-package-updates group across 1 directory with 5 updates (#61146)``

Doc-only
~~~~~~~~

* ``Clarification on Edge UI Plugin roles and permissions (#61509)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.0.1
.....

Bug Fixes
~~~~~~~~~

* ``Fix edge3 router (#61078)``

Misc
~~~~

* ``Edge3 inherit core UI Theme (#60417)``
* ``Bump the edge-ui-package-updates group across 1 directory with 15 updates (#60986)``
* ``Define 'TaskInstanceKey' in task-sdk to support client server separation (#60776)``
* ``Cleanup leftover AppBuilder Templates in Edge Plugin (#60669)``
* ``Option to disable exporting of legacy metric names (#53722)``
* ``Bump the edge-ui-package-updates group across 1 directory with 11 updates (#61088)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.0.0
.....

Breaking changes
~~~~~~~~~~~~~~~~

* ``Make Edge Worker using async loop (#56457)``

.. note::
    This release of provider is marked as a breaking change as a major improvement in scaling
    is implemented via python asyncio. There are no user-facing breaking changes
    in the provider API or functionality. With the re-implementation of the Edge Worker
    using asyncio, the worker can now handle a much larger number of concurrent tasks
    efficiently. This change is internal to the worker's architecture and does not affect
    how users interact with the Edge3 provider or its features.


Bug Fixes
~~~~~~~~~

* ``Improve error handling in edge worker on 405 (#60425)``

Misc
~~~~

* ``Upgrade react-router in Edge3 to 7.12.0 (#60353)``
* ``New year means updated Copyright notices (#60344)``
* ``Bump the edge-ui-package-updates group across 1 directory with 8 updates (#60170)``
* ``Introduce a "cli" section in provider metadata (#59805)``
* ``Move over plugins_manager to a shared library (#59956)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

2.0.1
.....

Misc
~~~~

* ``Bump the edge-ui-package-updates group across 1 directory with 19 updates (#59719)``
* ``Add typescript eslint plugin to edge3 (#59606)``
* ``Make Edge provider SQLA2 compatible (#59414)``
* ``Pnpm upgrade to 10.x and prevent script execution (#59466)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove top-level SDK reference in Core (#59817)``

2.0.0
.....

.. warning::
    This release of the Edge3 provider drops support for Airflow versions below 3.0.0.

    The support for Airflow 2.10-2.11 was experimental and GA for the provider is only for Airflow 3.0+.
    Productive operation was not intended in Airflow 2.x, therefore the support for Airflow 2.x is now dropped
    earlier than the usual release support policy would indicate.


Breaking Changes
~~~~~~~~~~~~~~~~

* ``Drop Airflow 2 Support in Edge Provider (#59143)``

Misc
~~~~

* ``Add backcompat for exceptions in providers (#58727)``
* ``Move the traces and metrics code under a common observability package (#56187)``
* ``Bump minimum prek version to 0.2.0 (#58952)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.6.0
.....

.. note::
    This release of provider is only available for Airflow 2.11+ as explained in the
    Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>_.

Features
~~~~~~~~

* ``Send executor integration info in workload (#57800)``
* ``Prevent duplicate edge workers unless existing worker is offline or unknown (#58586)``
* ``Add multi-select state filter to worker page (#58505)``
* ``Add queue name filtering to Edge Worker tab (#58416)``
* ``Add search functionality to Edge Worker tab (#58331)``

Bug Fixes
~~~~~~~~~

* ``Use 'before_sleep_log' in retries of Edge Worker (#58480)``

Misc
~~~~

* ``Bump the edge-ui-package-updates group across 1 directory with 8 updates (#58780)``
* ``Move out some exceptions to TaskSDK (#54505)``
* ``Bump minimum Airflow version in providers to Airflow 2.11.0 (#58612)``
* ``Upgrade Edge TS dependencies (#58413)``
* ``Fix lower bound dependency to common-compat provider (#58833)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove SDK reference for NOTSET in Airflow Core (#58258)``
   * ``Prepare release for 2025-11-27 wave of providers (#58697)``

1.5.0
.....

Features
~~~~~~~~

* `` Add push_logs configuration option to Edge executor (#58125)``

Misc
~~~~

* ``Convert all airflow distributions to be compliant with ASF requirements (#58138)``
* ``Bump the edge-ui-package-updates group across 1 directory with 19 updates (#58235)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Delete all unnecessary LICENSE Files (#58191)``
   * ``Enable PT006 rule to 6 files in providers (edge3,git) (#58018)``
   * ``Synchronize default versions in all split .pre-commit-config.yaml (#57851)``

1.4.1
.....

.. warning::
  The React Plugin integration in this release is incompatible with Airflow 3.1.0
  It is recommended to use apache-airflow>=3.2.0

Bug Fixes
~~~~~~~~~

* ``Fix Link to Dag in Plugin (#55642)``
* ``Bugfix/support Subpath w/o Execution API Url (#57372)``
* ``Adjust authentication token after UI changes in Airflow 3.2.0 (#57370)``

Misc
~~~~

* ``Bump vite from 7.1.7 to 7.1.11 in plugin integration (#56909)``
* ``Bump happy-dom from 18.0.1 to 20.0.2 in plugin integration (#56686)``
* ``Bump the edge-ui-package-updates group across 1 directory with 23 updates (#57286)``
* ``Fix mypy warnings for SQLA2 migration (#56989)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Extract prek hooks for Edge provider (#57104)``
   * ``Prepare edge3 provider ad-hoc release (October 2025) (#57280)``
   * ``Enable ruff PLW1508 rule (#57653)``
   * ``Fix code formatting via ruff preview (#57641)``
   * ``Prepare edge3 provider ad-hoc release rc2 (October 2025) (#57538)``

1.4.0
.....

Features
~~~~~~~~

* ``Introduce generic Callbacks to support running callbacks on executors (#54796)``
* ``Add revoke_task implementation to EdgeExecutor for task queued timeout support (#56240)``

Bug Fixes
~~~~~~~~~

* ``Bugfix/remove airflow utils deprecations in edge (#56568)``
* ``Fix Edge3 provider navigation with webserver base_url configuration (#56189)``

Misc
~~~~

* ``Migrate edge3 provider to ''common.compat'' (#56998)``
* ``SQLA2: Partially fix type hints in the edge3 provider (#56873)``

Doc-only
~~~~~~~~

* ``Correct 'Dag' to 'DAG' for code snippets in provider docs (#56727)``
* ``Revise details of edge documentation after Airflow 3.1 release (#56166)``
* ``Remove placeholder Release Date in changelog and index files (#56056)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Common.Compat: Extract reusable compat utilities and rename to sdk (#56884)``
   * ``Enable PT011 rule to prvoider tests (#56277)``

1.3.1
.....

Bug Fixes
~~~~~~~~~

* ``Regenerate the rest API spec to fix CI (#55986)``
* ``build(open-api): regenerate open api spec (#55931)``

Misc
~~~~

* ``Bump Edge UI packages (#56016)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.3.0
.....


Features
~~~~~~~~

* ``Add Color Scheme to all Operations Buttons in Edge React UI (#55637)``
* ``Add shutdown-all-workers command to Edge CLI (#55626)``
* ``add yellow hover background to enter maintenance icon (#55631)``
* ``Add queue management UI buttons for Edge workers (#55625)``
* ``Add Worker Maintenance Comment Change to React UI (#55547)``
* ``feat: Add delete button for offline edge workers (#55529)``
* ``feat: Add shutdown button for edge workers with confirmation dialog (#55513)``
* ``Add confirmation dialog for exit maintenance action in Edge Worker Page (#55400)``
* ``Add Links to Edge React UI (#55356)``
* ``Feature/edge maintenance plugin beautification (#55348)``
* ``Add worker maintenance mode functionality to Edge3 provider UI (#55301)``

Bug Fixes
~~~~~~~~~

* ``Fix EdgeWorker multiprocessing pickle error on Windows (#55284)``

Misc
~~~~

* ``Pick/vite vitest full (#55623)``
* ``Bump React and React-DOM (#55598)``
* ``Bump axios from 1.11.0 to 1.12.0 in plugin integration (#55550)``
* ``Some small UI polishing for Edge React UI (#55545)``
* ``Adjust Edge color scheme after merge of PR 53981 (#55485)``
* ``Bump vite from 5.4.19 to 5.4.20 in plugin integration (#55449)``

Doc-only
~~~~~~~~

* ``Update docs for new Airflow 3.1 UI Plugins (#55654)``

1.2.0
.....

Features
~~~~~~~~

* ``Provide React UI for Edge (#53563)``
* ``Feature/add auto refresh to edge react UI (#54994)``
* ``Feature/add state badge to edge react UI (#54993)``

Bug Fixes
~~~~~~~~~

* ``Fix setproctitle usage on macos (#53122)``

Doc-only
~~~~~~~~

* ``Make term Dag consistent in providers docs (#55101)``
* ``Add a note to edgeexecutor doc regarding multiple executors (#54077)``
* ``Fix Airflow 2 reference in README/index of providers (#55240)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove airflow.models.DAG (#54383)``
   * ``Move trigger_rule utils from 'airflow/utils'  to 'airflow.task'and integrate with Execution API spec (#53389)``
   * ``Switch pre-commit to prek (#54258)``

1.1.3
.....

Bug Fixes
~~~~~~~~~

* ``Fix: Prevent duplicate edge_job insertions for deferrable tasks in EdgeExecutor (#53610) (#53927)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove parameter from Edge example (#53997)``

1.1.2
.....

Bug Fixes
~~~~~~~~~

* ``Fix UnboundLocalError for 'edge_job_command_len' (#52328)``
* ``Extend run detection to dev-mode to load plugin (#53576)``
* ``Add queue and remove queue cli commands for EdgeExecutor (#53505)``
* ``Ensure Edge Plugin for API endpoint is only loaded on API-Server and AF2 Webserver (#52952)``
* ``Fix unreachable code mypy warnings in edge3 provider (#53430)``
* ``Make edge3 provider compatible with mypy 1.16.1 (#53104)``
* ``Fix task configuration defaults for AbstractOperator (#52871)``

Misc
~~~~

* ``Remove upper-binding for "python-requires" (#52980)``
* ``Temporarily switch to use >=,< pattern instead of '~=' (#52967)``
* ``Deprecate decorators from Core (#53629)``
* ``Add Python 3.13 support for Airflow. (#46891)``
* ``Cleanup type ignores in edge3 provider where possible (#53248)``
* ``Remove type ignore across codebase after mypy upgrade (#53243)``
* ``Remove deprecation in Edge for DEFAULT_QUEUE (#52954)``
* ``Move 'BaseHook' implementation to task SDK (#51873)``
* ``Force the definition of 'execution_api_server_url' based on 'api_url' (#52184)``
* ``Drop support for Python 3.9 (#52072)``
* ``Remove FAB dependency from Edge3 Provider (#51995)``

Doc-only
~~~~~~~~

* ``Clean some leftovers of Python 3.9 removal - All the rest (#52432)``
* ``Update documentation for forcing core execution_api_server_url (#52447)``
* ``Fix spelling in edge provider (#52169)``
* ``Add docs for edge execution_api_server_url (#52082)``
* ``Include docs for Windows (#52004)``
* ``Document EdgeExecutor migration from 'internal_api_secret_key' to 'jwt_secret' (#51905)``
* ``Fix Edge State Model Link (#51860)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "Revert "Remove FAB dependency from Edge3 Provider (#51995)"" (#52000)``
   * ``Revert "Remove FAB dependency from Edge3 Provider (#51995)" (#51998)``
   * ``Make dag_version_id in TI non-nullable (#50825)``
   * ``Fix spelling of GitHub brand name (#53735)``
   * ``Replace mock.patch("utcnow") with time_machine in Edge Executor (#53670)``
   * ``Prepare release for July 2025 1st provider wave (#52727)``


1.1.1
.....

Bug Fixes
~~~~~~~~~

* ``Fix Edge Worker Remove when in unknown state (#50717)``

Misc
~~~~

* ``Remove Airflow 2 code path in executors (#51009)``
* ``Refactor Edge Worker CLI for smaller module (#50738)``
* ``Bump some provider dependencies for faster resolution (#51727)``
* ``Edge list worker cli command to list active job metrics (#51720)``
* ``Extend command column in the edge_job table to accommodate more chars (#51716)``

Doc-only
~~~~~~~~

* ``Move example_dags in standard provider to example_dags in sources (#51260)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.1.0
.....

Features
~~~~~~~~

* ``Support For Edge Worker in Daemon Mode (#50425)``
* ``Trigger remote shutdown of edge worker (#50278)``
* ``Extend Edge Worker CLI commands operate on remote edge workers (#49915)``

Bug Fixes
~~~~~~~~~

* ``Edge worker maintenance state is remembered if worker crashes (#50338)``
* ``Fix execution API server URL handling for relative paths (#49782)``
* ``Make default execution server URL be relative to API Base URL (#49747)``
* ``Make Edge3 Integration Test DAG working in 2.10 (#49474)``
* ``Ensure fab provider is installed when running EdgeExecutor (#49473)``

Misc
~~~~

* ``Remove AIRFLOW_2_10_PLUS conditions (#49877)``
* ``Update some missing config settings in edge executor (#49758)``

Doc-only
~~~~~~~~

* ``Enhance Edge3 Provider docs (#49859)``
* ``Minor doc fix in edge_executor (#49755)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Update description of provider.yaml dependencies (#50231)``
   * ``Cleanup Edge3 provider changelog (#49960)``
   * ``Avoid committing history for providers (#49907)``
   * ``Bump min Airflow version in providers to 2.10 (#49843)``

1.0.0
.....

Initial stable version of the provider.

* ``Cleanup redundant hostname lookup and migrate to core hostname function.``
* ``Fix hostname reporting - worker will consistently report defined hostname as task runner.``
* ``Fix JWT token auth in Airflow 3 beta as JWT mechanism changed.``
* ``Edge worker exports not ti.start and ti.finished metrics.``
* ``Edge worker can be set to maintenance via CLI and also return to normal operation.``
* ``Edge worker will not jump to maintenance request from offline maintenance during shut down.``
* ``CLI allows to retrieve status of worker.``
* ``CLI allows to wait until edge worker is completed when stopping.``
* ``User who entered the maintenance mode is moved to the start of the comment.``
* ``User and time information added to maintenance comment.``
* ``Wrap the sql query in text() to make it executable.``
* ``Add maintenance comment field, to make maintenance reason transparent.``
* ``EdgeWorkerVersionException is raised if http 400 is responded on set_state.``
* ``Allow removing an Edge worker that is offline.``
* ``Implement proper CSRF protection on plugin form.``
* ``An Edge worker can remember maintenance mode in case of shut down. It picks up maintenance state at startup.``
* ``Add the option to set edge workers to maintenance mode via UI plugin and API.``
* ``Fix authentication for cases where webserver.base_url is not defined and worker is not using localhost in 2.10.``
* ``Re-add the feature to support pool slots in concurrency calculation for Airflow 3.``
* ``Support Task execution interface (AIP-72) in Airflow 3. Experimental with ongoing development as AIP-72 is also under development.``
* ``Make API retries configurable via ENV. Connection loss is sustained for 5min by default.``
* ``Align retry handling logic and tooling with Task SDK, via retryhttp.``
* ``Replace null value in log file chunk with question mark to fix exception by pushing log into DB.``
* ``Revert removal of Pydantic model support from PR 44552 to restore compatibility with Airflow 2.10.``
* ``Fix to keep edge executor and edge job table in sync. Important in multi scheduler deployments.``
* ``Handle purging of restarting edge jobs.``
* ``Fix check edge worker api call authentication with different base url. Authentication failed when Airflow is not installed in webserver root.``
* ``Make edge executor DB access is multi instance save.``
* ``Remove dependency to Internal API after migration to FastAPI.``
* ``Migrate worker job calls to FastAPI.``
* ``Migrate worker log calls to FastAPI.``
* ``Migrate worker registration and heartbeat to FastAPI.``
* ``Edge worker state is sent as 0 to DB if offline or unknown.``
* ``Edge worker supports concurrency slots feature so that jobs which need more concurrency blocking other jobs being executed on the same worker in parallel.``
* ``Fix race that reporting status fails if the task has been cleaned in parallel.``
* ``Update jobs or edge workers who have been killed to clean up job table.``
* ``Support for FastAPI in Airflow 3 as API backend.``
* ``Fixed reading none UTF-8 signs in log file.``
* ``Fix SIGINT handling of child processes. Ensure graceful shutdown when SIGINT in received (not killing working tasks).``
* ``Fix SIGTERM handling of child processes. Ensure all childs are terminated on SIGTERM.``
* ``Adding some links to host and job overview pages.``
* ``Small beautification for host status in Edge Worker view.``
* ``Remove warning about missing config in edge plugin loading.``
* ``Edge worker triggers graceful shutdown, if worker version and main instance do not match.``
* ``Edge Worker uploads log file in chunks. Chunk size can be defined by push_log_chunk_size value in config.``
* ``Edge Worker exports metrics``
* ``State is set to unknown if worker heartbeat times out.``
* ``Fixed type confusion for PID file paths (#43308)``
* ``Fixed handling of PID files in Edge Worker (#43153)``
* ``Edge Worker can add or remove queues in the queue field in the DB (#43115)``
