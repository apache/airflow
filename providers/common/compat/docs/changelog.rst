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

``apache-airflow-providers-common-compat``

Changelog
---------

1.24.1
......

Bug Fixes
~~~~~~~~~

* ``Support Airflow 2 in asynchronous hook lookup (#80155)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add specs to mocks in common, snowflake and other provider tests (#79912)``

1.24.0
......

Features
~~~~~~~~

* ``Add a 'BaseDagBundle' compat shim with shared Dag bundle logging (#69859)``
* ``Export 'DatasetVersionDatasetFacet' from the OpenLineage compat module (#78299)``
* ``Backport the durable reconnect decision to Airflow 3.3 and 3.4 (#78607)``

Doc-only
~~~~~~~~

* ``Normalize the license header format in the provider documentation files (#75838)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare providers release 2026-12-01 (#77912)``

1.23.1
......

Bug Fixes
~~~~~~~~~

* ``Log errors from OpenLineage database info lookups in the fallback SQL facets helper (#74805)``

Misc
~~~~

* ``Type the durable default of the common.compat ResumableJobMixin stand-in as bool | None (#75271)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] Upgrade important CI environment (#76278)``

1.23.0
......

Features
~~~~~~~~

* ``Export 'ResumableJobMixin' with a fallback for Airflow versions below 3.3 (#74673)``
* ``Let retry policies reschedule a task without using a retry (#74719)``

Bug Fixes
~~~~~~~~~

* ``Resolve async connections off the event loop before Airflow 3.3.2 (#74766)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove unused mypy suppressions in common providers (#75257)``
   * ``Stop parallel prek hooks racing on __pycache__ cleanup (#73823)``

1.22.0
......

Features
~~~~~~~~

* ``Add 'mask_secret' to the common.compat SDK helpers (#70766)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.21.0
......

Features
~~~~~~~~

* ``Keep retried task attempts and their data under the attempt UUID (#74222)``
* ``Add get_async_extra_dejson to the common.compat connection helpers (#74147)``
* ``Support Airflow 2.11 in the Common AI provider (#73991)``

Misc
~~~~

* ``Drop support for Python 3.10 (#74157)``

Doc-only
~~~~~~~~

* ``Update provider READMEs for the Python 3.11 baseline (#74158)``
* ``Persist 'retry_reason' not just for retries but even when a task fails (#73027)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Test get_async_extra_dejson against the real supervisor comms (#74166)``
   * ``Use "Airflow versions" in user-facing docs, not "cores" (#74045)``
   * ``[main] Upgrade important CI environment (#73629)``

1.20.0
......

Features
~~~~~~~~

* ``Add ChainRetryPolicy to common.compat for Airflow 3.3 (#73553)``
* ``Add REPARSE_ALL permission for reparsing files with no registered Dag (#73274)``

Bug Fixes
~~~~~~~~~

* ``Fix BaseBranchOperator import on Airflow 2 without standard provider (#73140)``

Misc
~~~~

* ``Add missing tests for common.compat.standard operators and triggers (#73262)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "[main] Upgrade important CI environment (#73308)" (#73621)``
   * ``[main] Upgrade important CI environment (#73308)``

1.19.0
......

Features
~~~~~~~~

* ``Add common.compat alias for BaseEventTrigger (#72140)``

Bug Fixes
~~~~~~~~~

* ``Fix lineage entities sharing mutable defaults across instances (#72509)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add missing unit tests for common.compat lineage entities (#72506)``
   * ``Prepare providers release 2026-08-18 (#71794)``
   * ``Adopt flit 4 as the provider distribution build backend (#71186)``
   * ``Update changelog with better wording (#71161)``

1.18.0
......

Features
~~~~~~~~

* ``Gate audit log rows not tied to a Dag on a dedicated AccessView (#70759)``
* ``Add IMPORT_ERRORS_ALL permission for import errors of files with no registered Dag (#69790)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.17.0
......

Features
~~~~~~~~

* ``Honor async hook subclass overrides in get_async_connection (#69140)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):


1.16.0
......

Features
~~~~~~~~

* ``Added get_async_hook in common.compat provider (#69208)``

Bug Fixes
~~~~~~~~~

* ``Fix 'RecursionError' in 'common.compat' hook lineage 'add_extra polyfill' (#68735)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Document each provider's optional extras in its docs index (#69478)``
   * ``Fix inconsistency between generated provider docs and pyproject.toml (#68991)``

1.15.0
......

Features
~~~~~~~~

* ``Add BundleVersion dataclass and version_data persistence to DagVersion (#66491)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add explicit [tool.flit.sdist] sections to flit-based pyproject.tomls (#65861)``
   * ``Isolate non-provider mypy hooks per distribution with dedicated .build/ venvs (#65492)``

1.14.3
......

Misc
~~~~

* ``Add OpenLineage parent and transport info injection to 'EmrServerlessStartJobOperator' (#64807)``
* ``Add OpenLineage parent info injection to GlueJobOperator (#64513)``
* ``Fix RESOURCE_ASSET compatibility with Airflow 2.x in common-compat (#64933)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare providers release 2026-04-07 (#64864)``

1.14.2
......

Misc
~~~~

* ``Add Python 3.14 Support (#63520)``
* ``Remove usage of deprecated module airflow.security.permissions (#63335)``
* ``Remove remaining session query usages (#62758)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``refactor: remove modules that are supposed to be removed in Airflow 3.2 (#62927)``
   * ``Add *.iml to .gitignore in all distributions (#63636)``

1.14.1
......

Misc
~~~~

* ``Consolidate 'SkipMixin' imports through 'common-compat' layer (#62776)``
* ``Move SkipMixin and BranchMixIn to Task SDK (#62749)``
* ``Move determine_kwargs and KeywordParameters to SDK DecoratedOperator (#62746)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.14.0
......

Features
~~~~~~~~

* ``Route providers to consume Stats from common compat provider (#61812)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add 'lifecycle' field to provider.yaml schema and all providers per AIP-95 (#62190)``

1.13.1
......

Features
~~~~~~~~

* ``Move lineage from airflow core to task sdk (#61157)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.13.0
......

.. note::
    The new feature ``Add support for async callables in ''PythonOperator''`` will only work on Airflow 3.2.

Features
~~~~~~~~

* ``Add support for async callables in ''PythonOperator'' (#60268)``

Bug Fixes
~~~~~~~~~

* ``Fix BaseAsyncOperator in common-compat provider for Airflow 2.x (#60663)``

Misc
~~~~

* ``Option to disable exporting of legacy metric names (#53722)``
* ``Define 'TaskInstanceKey' in task-sdk to support client server separation (#60776)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Move lineage from airflow core to task sdk (#60968)``
   * ``Revert "Move lineage from airflow core to task sdk (#60968)" (#61151)``

1.12.0
......

Features
~~~~~~~~

* ``Allow providers to consume AirflowConfigException from compat sdk (#60044)``
* ``Source conf from 'airflow.sdk.configuration.conf' for apache providers (#59966)``
* ``Consume ''AirflowOptionalProviderFeatureException'' from compat sdk in providers (#60335)``

Misc
~~~~

* ``New year means updated Copyright notices (#60344)``
* ``Move listeners module to shared library for client server separation (#59883)``
* ``Move over plugins_manager to a shared library (#59956)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add support for async callables in PythonOperator (#59087)``
   * ``Revert "Add support for async callables in PythonOperator (#59087)" (#60266)``

1.11.0
......

Features
~~~~~~~~

* ``Extract shared "module_loading" distribution (#59139)``

Bug Fixes
~~~~~~~~~

* ``Fix circular import errors when CeleryExecutor is used with sentry (#59745)``

Misc
~~~~

* ``Prevent client secrets and proxy credentials from being logged in Microsoft Graph hook logs (#59688)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.10.1
......

Misc
~~~~

* ``Add backcompat for exceptions in providers (#58727)``
* ``Move the traces and metrics code under a common observability package (#56187)``
* ``Bump minimum prek version to 0.2.0 (#58952)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.10.0
......

.. note::
    This release of provider is only available for Airflow 2.11+ as explained in the
    Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>_.

Features
~~~~~~~~

* ``Adjust compat HookLevelLineage for new add_extra method (#58057)``

Misc
~~~~

* ``Move out some exceptions to TaskSDK (#54505)``
* ``Bump minimum Airflow version in providers to Airflow 2.11.0 (#58612)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Updates to release process of providers (#58316)``

1.9.0
.....

Features
~~~~~~~~

* ``feat: backwards comp get async conn (#57143)``

Misc
~~~~

* ``Convert all airflow distributions to be compliant with ASF requirements (#58138)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Delete all unnecessary LICENSE Files (#58191)``
   * ``Enable PT006 rule to 19 files in providers (cncf,common) (#57995)``
   * ``Synchronize default versions in all split .pre-commit-config.yaml (#57851)``
   * ``Fix mypy errors in 'common/compat' (#57759)``
   * ``Extract prek hooks for Common.Compat provider (#57183)``

1.8.0
.....

Features
~~~~~~~~

* ``Simplify version-specific imports in the Standard provider (#56867)``
* ``Add SQLA's 'mapped_column' to common-compat (#56880)``
* ``Add comprehensive compatibility imports for Airflow 2 to 3 migration (#56790)``

Misc
~~~~

* ``Common.Compat: Extract reusable compat utilities and rename to sdk (#56884)``
* ``Simplify version-specific imports in the Google provider (#56793)``
* ``Migrate Apache providers & Elasticsearch to ''common.compat'' (#57016)``

Doc-only
~~~~~~~~

* ``Remove placeholder Release Date in changelog and index files (#56056)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Enable PT011 rule to prvoider tests (#56495)``

1.7.4
.....


Misc
~~~~

* ``Bump mypy to 1.18.1 (#55596)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare release for Sep 2025 1st wave of providers (#55203)``
   * ``Fix Airflow 2 reference in README/index of providers (#55240)``
   * ``Switch pre-commit to prek (#54258)``

1.7.3
.....

Misc
~~~~

* ``fix unreachable mypy warnings (#53575)``
* ``Add Python 3.13 support for Airflow. (#46891)``
* ``Remove type ignore across codebase after mypy upgrade (#53243)``
* ``Remove upper-binding for "python-requires" (#52980)``
* ``Temporarily switch to use >=,< pattern instead of '~=' (#52967)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.7.2
.....

Misc
~~~~

* ``Replace models.BaseOperator to Task SDK one for Common Providers (#52443)``
* ``Drop support for Python 3.9 (#52072)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.7.1
.....

Misc
~~~~

* ``nit: Remove unreachable code (#51110)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.7.0
.....

.. note::
    This release of provider is only available for Airflow 2.10+ as explained in the
    Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>_.

Misc
~~~~

* ``Remove AIRFLOW_2_10_PLUS conditions (#49877)``
* ``Bump min Airflow version in providers to 2.10 (#49843)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix Breeze unit test (#50395)``
   * ``Update description of provider.yaml dependencies (#50231)``
   * ``Avoid committing history for providers (#49907)``

1.6.1
.....

Bug Fixes
~~~~~~~~~

* ``Move bases classes to 'airflow.sdk.bases' (#48487)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add backwards compatibility provider tests for Airflow 3.0.0 (#49562)``
   * ``Prepare docs for Apr 3rd wave of providers (#49338)``
   * ``Prepare docs for Apr 2nd wave of providers (#49051)``
   * ``Remove unnecessary entries in get_provider_info and update the schema (#48849)``
   * ``Remove fab from preinstalled providers (#48457)``
   * ``Fix common-io and common-compat provider description format (#48864)``
   * ``Improve documentation building iteration (#48760)``
   * ``Prepare docs for Apr 1st wave of providers (#48828)``
   * ``Simplify tooling by switching completely to uv (#48223)``
   * ``Prepare documentation to release common.compat 1.6.1 (#49624)``

1.6.0
.....

Features
~~~~~~~~

* ``feat: Add helper for any provider version check (#47909)``
* ``feat: Add helper for OpenLineage version check (#47897)``

Misc
~~~~

* ``Move BaseNotifier to Task SDK (#48008)``
* ``AIP-84 Add Auth for DAG Versioning (#47553)``
* ``AIP-84 Add Auth for backfill (#47482)``
* ``AIP 84 Add auth for asset alias (#47241)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Upgrade providers flit build requirements to 3.12.0 (#48362)``
   * ``serialize http transports contained in composite transport (#47444)``
   * ``Move airflow sources to airflow-core package (#47798)``
   * ``Bump various providers in preparation for Airflow 3.0.0b4 (#48013)``
   * ``fix: compat test test_provider_not_installed failing on main (#48012)``
   * ``Remove links to x/twitter.com (#47801)``

1.5.1
.....

Misc
~~~~

* ``Relocate airflow.auth to airflow.api_fastapi.auth (#47492)``
* ``Upgrade flit to 3.11.0 (#46938)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Move tests_common package to devel-common project (#47281)``
   * ``Improve documentation for updating provider dependencies (#47203)``
   * ``Add legacy namespace packages to airflow.providers (#47064)``
   * ``Remove extra whitespace in provider readme template (#46975)``

1.5.0
.....

.. note::
  This version contains no code changes. It was released to replace a previous version that was yanked due to a packaging issue.

1.4.0
.....

Features
~~~~~~~~

* ``feat: automatically inject OL transport info into spark jobs (#45326)``
* ``feat: Add OpenLineage support for some SQL to GCS operators (#45242)``

Bug Fixes
~~~~~~~~~

* ``fix: OpenLineage sql parsing add try-except for sqlalchemy engine (#46366)``

Misc
~~~~

* ``Remove old lineage stuff (#45260)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Move provider_tests to unit folder in provider tests (#46800)``
   * ``Removed the unused provider's distribution (#46608)``
   * ``moving common-compat provider (#46063)``

1.3.0
.....

.. note::
  This release of provider is only available for Airflow 2.9+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Bug Fixes
~~~~~~~~~

* ``fix(providers/common/compat): add back add_input_dataset and add_output_dataset to NoOpCollector (#44681)``
* ``Fix name of private function in compat provider (#44680)``

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.9.0 (#44956)``
* ``Remove references to AIRFLOW_V_2_9_PLUS (#44987)``
* ``Consistent way of checking Airflow version in providers (#44686)``
* ``Remove unnecessary compatibility code in S3 asset import (#44714)``
* ``Move Asset user facing components to task_sdk (#43773)``
* ``Make AssetAliasEvent a class context.py (#44709)``
* ``Move triggers to standard provider (#43608)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Bumping common compat to 1.3.0 (#44728)``
   * ``Prevent __init__.py in providers from being modified (#44713)``
   * ``Fix accidental db tests in Task SDK (#44690)``
   * ``feat: automatically inject OL info into spark job in DataprocSubmitJobOperator (#44477)``

1.2.2
.....

Bug Fixes
~~~~~~~~~

* ``serialize asset/dataset timetable conditions in OpenLineage info also for Airflow 2 (#43434)``
* ``Move python operator to Standard provider (#42081)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Split providers out of the main "airflow/" tree into a UV workspace project (#42505)``
   * ``Fix provider title in documentation (#43157)``

1.2.1
.....

Misc
~~~~

* ``Rename dataset related python variable names to asset (#41348)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.2.0
.....

.. note::
  This release of provider is only available for Airflow 2.8+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.8.0 (#41396)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.1.0
.....

Features
~~~~~~~~

* ``Add method to common.compat to not force hooks to try/except every 2.10 hook lineage call (#40812)``

Misc
~~~~

* ``Migrate OpenLineage provider to V2 facets. (#39530)``
* ``Add support for hook lineage for S3Hook (#40819)``

1.0.0
.....

* ``Initial version of the provider. (#40374)``
