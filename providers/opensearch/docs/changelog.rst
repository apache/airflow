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

``apache-airflow-providers-opensearch``


Changelog
---------

.. note::
  ``OpenSearchHook`` and the OpenSearch task log handler now verify the server certificate by default when TLS
  is used. The log handler also checks by default that the certificate matches the host name. If your cluster
  uses a certificate from a private certificate authority, set ``ca_certs`` to the path of its CA certificate
  file, in the connection extra and in ``[opensearch_configs]``. To keep the previous behavior, set
  ``verify_certs`` to ``false`` in the connection extra, and set ``verify_certs`` and ``ssl_assert_hostname``
  to ``False`` in ``[opensearch_configs]``.

1.16.0
......

.. note::
  If you set ``[opensearch_configs] http_auth``, leave both ``username`` and ``password``
  unset in ``[opensearch]``. Combining these settings previously caused a ``TypeError``
  when creating the client. Airflow now raises a ``ValueError`` naming the conflicting settings.
  The ``http_auth`` option supports command and secret lookups and is masked in
  configuration output.

Features
~~~~~~~~

* ``Support command and secret lookups for OpenSearch 'http_auth' and mask credentials (#78263)``

Doc-only
~~~~~~~~

* ``Correct the log parsing method name in the OpenSearch log handler documentation (#76560)``
* ``Normalize the license header format in the provider documentation files (#75838)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare providers release 2026-12-18 (#79320)``
   * ``Prepare providers release 2026-12-01 (#77912)``
   * ``[main] Upgrade important CI environment (#76278)``

1.15.0
......

Features
~~~~~~~~

* ``Support task loop coordinates in remote log identifiers (#74345)``

Bug Fixes
~~~~~~~~~

* ``Avoid errors when reading callback logs without a task instance (#73580)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.14.0
......

Features
~~~~~~~~

* ``Look up task logs by task try UUID (#74204)``

Bug Fixes
~~~~~~~~~

* ``Allow OpensearchTaskHandler and OpensearchRemoteLogIO to take empty username and password (#71692)``
* ``Fix OpenSearch provider log pagination (#73947)``
* ``Fix Elasticsearch and OpenSearch response wrapper bugs (#73725)``

Misc
~~~~

* ``Drop support for Python 3.10 (#74157)``
* ``Use Task SDK TaskInstanceState in OpenSearch log handler (#72444)``

Doc-only
~~~~~~~~

* ``Update provider READMEs for the Python 3.11 baseline (#74158)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] Upgrade important CI environment (#73629)``

1.13.0
......

Features
~~~~~~~~

* ``Template every connection id accepted by provider operators (#73286)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "[main] Upgrade important CI environment (#73308)" (#73621)``
   * ``[main] Upgrade important CI environment (#73308)``

1.12.1
......

Bug Fixes
~~~~~~~~~

* ``Do not forward an empty ca_certs to the OpenSearch log client (#72552)``

Misc
~~~~

* ``Use common.compat.sdk for the remaining provider timezone imports (#71209)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Adopt flit 4 as the provider distribution build backend (#71186)``

1.12.0
......

Features
~~~~~~~~

* ``Add OpensearchRemoteLogIO.from_config and register opensearch scheme (#70295)``

Bug Fixes
~~~~~~~~~

* ``Do not show @timestamp in logs in UI (#70790)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Use common.compat.sdk for timezone imports in providers (#70492)``

1.11.1
......

Bug Fixes
~~~~~~~~~

* ``Prevent malformed OpenSearch log entries from crashing task log fetch (#69307)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):


1.11.0
......

Features
~~~~~~~~

* ``Show running task logs in the UI with OpenSearch remote logging (#69407)``
* ``Generalize extra parameters (#65613)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix inconsistency between generated provider docs and pyproject.toml (#68991)``

1.10.0
......

Features
~~~~~~~~

* ``Add remote log upload support for callback subprocesses (#66379)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

``OpensearchTaskHandler`` no longer silently registers itself as the remote
task-log reader during ``dictConfig``. The implicit registration still happens
for one more release but now emits an ``AirflowProviderDeprecationWarning`` and
will be removed in a future provider release. If you ship a custom
``[logging] logging_config_class`` module that swaps in ``OpensearchTaskHandler``,
set ``REMOTE_TASK_LOG = OpensearchRemoteLogIO(...)`` at module scope in that
module. See the OpenSearch provider's logging guide for the updated override
example.

1.9.3
.....

Misc
~~~~

* ``Refactor Opensearch log formatter to use timezone.from_timestamp (#66856)``
* ``Deprecate implicit REMOTE_TASK_LOG registration in OpensearchTaskHandler (#67106)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):


1.9.2
.....

Bug Fixes
~~~~~~~~~

* ``Adjust log message header for expandable sources (#66570)``

Doc-only
~~~~~~~~

* ``Fix elasticsearch and opensearch providers changelog.rst (#67007)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add explicit [tool.flit.sdist] sections to flit-based pyproject.tomls (#65861)``
   * ``Providers wave 2026-04-21 (#65614)``
   * ``Providers wave 2026-04-21``

1.9.1
.....

.. note::
  When the ``[opensearch] host`` config embeds credentials
  (``https://user:password@opensearch.example.com:9200``), the log-source
  label shown in task logs is now the host URL with the ``user:password@``
  portion stripped. Previously the full URL (including credentials) could
  appear as a dictionary key in the task-log output when log-hits did not
  carry a ``host`` field. The OpenSearch client is still connected using
  the full URL, so authentication is unaffected.

Bug Fixes
~~~~~~~~~

* ``Strip userinfo from OpenSearch host URL before using it as task-log label (#65509)``
* ``Fix opensearch provider to use SDK imports for Airflow 3.2+ (#65076)``

Doc-only
~~~~~~~~

* ``Document OpenSearch logging override needed on Airflow 3.0.0 – 3.2.0 (#65209)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix stale system test documentation links (#65071)``

1.9.0
.....

Features
~~~~~~~~

* ``Add 'write_to_os' writing task logs to opensearch (#64364)``

Misc
~~~~

* ``Load hook metadata from YAML without importing Hook class (#63826)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.8.5
.....

Bug Fixes
~~~~~~~~~

* ``Elasticsearch / OpenSearch logging exception details are missing in task log tab (#63739)``

Misc
~~~~

* ``Add Python 3.14 Support (#63520)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add *.iml to .gitignore in all distributions (#63636)``
   * ``Update provider's compatibility matrix with 2.11.1 (#62295)``
   * ``Prepare documentation for next release of providers (2026-02-24) (#62495)``
   * ``Add 'lifecycle' field to provider.yaml schema and all providers per AIP-95 (#62190)``
   * ``[Part 2] Migrate connection UI metadata to YAML for more providers (#62109)``
   * ``Standardize connection docs labels across providers (#63455)``

1.8.4
.....

Misc
~~~~

* ``Refactor opensearch, elasticsearch, amazon providers to use SQLA2  Related to #59402 (#60497)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.8.3
.....

Misc
~~~~

* ``New year means updated Copyright notices (#60344)``
* ``Updated conf import for std,es,os,ms providers (#60030)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.8.2
.....

Misc
~~~~

* ``Remove top-level SDK reference in Core (#59817)``
* ``Extract shared "module_loading" distribution (#59139)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.8.1
.....

Misc
~~~~

* ``Add backcompat for exceptions in providers (#58727)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.8.0
.....

.. note::
    This release of provider is only available for Airflow 2.11+ as explained in the
    Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>_.

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.11.0 (#58612)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.7.5
.....

Misc
~~~~

* ``Convert all airflow distributions to be compliant with ASF requirements (#58138)``
* ``Migrate 'opensearch' provider to 'common.compat'  (#57129)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Delete all unnecessary LICENSE Files (#58191)``

1.7.4
.....

Misc
~~~~

* ``fix mypy type errors in opensearch provider for sqlalchemy 2 upgrade (#56819)``

Doc-only
~~~~~~~~

* ``Remove placeholder Release Date in changelog and index files (#56056)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.7.3
.....


Bug Fixes
~~~~~~~~~

* ``[OSSTaskHandler, CloudwatchTaskHandler, S3TaskHandler, HdfsTaskHandler, ElasticsearchTaskHandler, GCSTaskHandler, OpensearchTaskHandler, RedisTaskHandler, WasbTaskHandler] supports log file size handling (#55455)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare release for Sep 2025 1st wave of providers (#55203)``
   * ``Fix Airflow 2 reference in README/index of providers (#55240)``
   * ``Remove airflow.models.DAG (#54383)``
   * ``Switch pre-commit to prek (#54258)``

1.7.2
.....

Bug Fixes
~~~~~~~~~

* ``Make Elasticsearch/OpensearchTaskHandler to render log well (#53639)``
* ``Fix RuntimeError when using OpensearchTaskHandler as remote log handler (#53529)``
* ``Resolve OOM When Reading Large Logs in Webserver (#49470)``

Misc
~~~~

* ``Add Python 3.13 support for Airflow. (#46891)``
* ``Cleanup type ignores in opensearch provider where possible (#53283)``
* ``Remove type ignore across codebase after mypy upgrade (#53243)``
* ``Remove direct scheduler BaseOperator refs (#52234)``
* ``Make opensearch  provider compatible with mypy 1.16.1 (#53112)``
* ``Remove upper-binding for "python-requires" (#52980)``
* ``Temporarily switch to use >=,< pattern instead of '~=' (#52967)``
* ``Replace BaseHook to Task SDK for opensearch (#52851)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.7.1
.....

Misc
~~~~

* ``Move 'BaseHook' implementation to task SDK (#51873)``
* ``Disable UP038 ruff rule and revert mandatory 'X | Y' in insintance checks (#52644)``
* ``Provider Migration: Update opensearch for Airflow 3.0 compatibility (#52609)``
* ``Drop support for Python 3.9 (#52072)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Clean up remaining DB-dependent tests from OpenSearch provider (#52235)``
   * ``DEL: pytestmark in test_opensearch.py (#52213)``
   * ``Updating opensearch systest to setup connections using ENV (#52077)``
   * ``Introducing fixture to create 'Connections' without DB in provider tests (#51930)``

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
   * ``Update description of provider.yaml dependencies (#50231)``
   * ``Avoid committing history for providers (#49907)``

1.6.3
.....

Misc
~~~~

* ``remove superfluous else block (#49199)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare docs for Apr 2nd wave of providers (#49051)``
   * ``Remove unnecessary entries in get_provider_info and update the schema (#48849)``
   * ``Remove fab from preinstalled providers (#48457)``
   * ``Improve documentation building iteration (#48760)``
   * ``Prepare docs for Apr 1st wave of providers (#48828)``
   * ``Simplify tooling by switching completely to uv (#48223)``
   * ``Prepare docs for Mar 2nd wave of providers (#48383)``
   * ``Upgrade providers flit build requirements to 3.12.0 (#48362)``
   * ``Move airflow sources to airflow-core package (#47798)``
   * ``Remove links to x/twitter.com (#47801)``

1.6.2
.....

Misc
~~~~

* ``Render structured logs in the new UI rather than showing raw JSON (#46827)``
* ``Upgrade flit to 3.11.0 (#46938)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Move tests_common package to devel-common project (#47281)``
   * ``Deprecating email, email_on_retry, email_on_failure in BaseOperator (#47146)``
   * ``Improve documentation for updating provider dependencies (#47203)``
   * ``Add legacy namespace packages to airflow.providers (#47064)``
   * ``Remove extra whitespace in provider readme template (#46975)``

1.6.1
.....

Misc
~~~~

* ``Start porting mapped task to SDK (#45627)``
* ``AIP-72: Support better type-hinting for Context dict in SDK  (#45583)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Move provider_tests to unit folder in provider tests (#46800)``
   * ``Removed the unused provider's distribution (#46608)``
   * ``refactor(providers/opensearch): move opensearch provider to new structure (#46210)``

1.6.0
.....

.. note::
  This release of provider is only available for Airflow 2.9+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.9.0 (#44956)``

* ``Remove references to AIRFLOW_V_2_9_PLUS (#44987)``
* ``Consistent way of checking Airflow version in providers (#44686)``
* ``Rename execution_date to logical_date across codebase (#43902)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Use Python 3.9 as target version for Ruff & Black rules (#44298)``
   * ``Prepare docs for Nov 1st wave of providers (#44011)``
   * ``Split providers out of the main "airflow/" tree into a UV workspace project (#42505)``

1.5.0
.....

Features
~~~~~~~~

* ``(feat): Add opensearch logging integration (#41799)``

Bug Fixes
~~~~~~~~~

* ``Handle empty login and password with opensearch client (#39982)``

Misc
~~~~

* ``Removed conditional check for task context logging in airflow version 2.8.0 and above (#42764)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.4.0
.....

.. note::
  This release of provider is only available for Airflow 2.8+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.8.0 (#41396)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.3.0
.....

Features
~~~~~~~~

* ``feat: OpenSearchQueryOperator using an endpoint with a self-signed certificate (#39788)``

1.2.1
.....

Misc
~~~~

* ``Faster 'airflow_version' imports (#39552)``
* ``Simplify 'airflow_version' imports (#39497)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Reapply templates for all providers (#39554)``

1.2.0
.....

.. note::
  This release of provider is only available for Airflow 2.7+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.7.0 (#39240)``


1.1.2
.....

Bug Fixes
~~~~~~~~~

* ``Fix "Exception statement has no effect" (#37722)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix remaining D401 checks (#37434)``
   * ``Add comment about versions updated by release manager (#37488)``
   * ``Prepare docs 1st wave of Providers February 2024 (#37326)``
   * ``Add missing header into 'opensearch' changelog (#37313)``
   * ``Add docs for RC2 wave of providers for 2nd round of Jan 2024 (#37019)``
   * ``Prepare docs 2nd wave of Providers January 2024 (#36945)``
   * ``Prepare docs 1st wave of Providers January 2024 (#36640)``
   * ``Speed up autocompletion of Breeze by simplifying provider state (#36499)``

1.1.1
.....

Bug Fixes
~~~~~~~~~

* ``Follow BaseHook connection fields method signature in child classes (#36086)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.1.0
.....

.. note::
  This release of provider is only available for Airflow 2.6+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.6.0 (#36017)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix and reapply templates for provider documentation (#35686)``
   * ``Fix parameter syntax in OpenSearch docstrings (#35345)``
   * ``Prepare docs 3rd wave of Providers October 2023 - FIX (#35233)``
   * ``Prepare docs 2nd wave of Providers November 2023 (#35836)``
   * ``Use 'OpenSearch' instead of 'Open Search' and 'Opensearch' (#35821)``
   * ``Use reproducible builds for providers (#35693)``
   * ``Prepare docs 1st wave of Providers November 2023 (#35537)``
   * ``Prepare docs 3rd wave of Providers October 2023 (#35187)``
   * ``Pre-upgrade 'ruff==0.0.292' changes in providers (#35053)``

1.0.0
.....


Initial version of the provider.
