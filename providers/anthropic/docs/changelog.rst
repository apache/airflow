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

``apache-airflow-providers-anthropic``

Changelog
---------

.. note::
  Managed Agents is experimental from this release: ``AnthropicAgentSessionOperator``, the
  agent, environment and session methods of ``AnthropicHook``, the ``SessionStatus``,
  ``SessionPollResult`` and ``BudgetSpec`` types, and ``AnthropicAgentSessionError``,
  ``AnthropicSessionBudgetExceeded`` and ``AnthropicAgentSessionTimeout`` can change or be
  removed in a minor release. Anthropic's Managed Agents API is in beta, and these features
  follow it. See :doc:`stability`.

.. note::
  On Airflow 3.3 or later, killing a deferred ``AnthropicBatchSensor`` (for example, marking it failed or
  successful, or clearing it) no longer cancels the Message Batch. Airflow calls a trigger's ``on_kill``
  when a user kills a deferred task (see
  :ref:`Writing Deferrable Operators <apache-airflow:deferring/writing>`), and the sensor's trigger used to
  cancel the batch there. The sensor does not own the batch it waits for, so it now leaves the batch
  running. To stop the batch, cancel it yourself.
  Sensors that are already deferred when you upgrade still cancel the batch.
  A sensor deferred by an upgraded worker fails if a triggerer on an older provider picks it up, either during
  a rolling upgrade or after a rollback. Clear the task once workers and triggerers run the same version.
  (With ``soft_fail`` or ``never_fail``, the task is skipped instead.)

1.3.0
.....

.. TODO before merge — Confirm 1.3.0 without a major bump for #79333 and #79331.
   Verify that async batch and session operations preserve existing hook calls.

Features
~~~~~~~~

* ``Add asynchronous batch retrieval and cancellation to AnthropicHook and poll batches with the async client (#79333)``
* ``Add asynchronous session polling and archiving to AnthropicHook for deferred agent runs (#79331)``

Doc-only
~~~~~~~~

* ``Normalize the license header format in the provider documentation files (#75838)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add specs to mocks in amazon, anthropic and other provider tests (#79845)``
   * ``Prepare providers release 2026-12-01 (#77912)``

1.2.1
.....

Bug Fixes
~~~~~~~~~

* ``Fail fast on permanent Anthropic batch poll errors (#70177)``

Doc-only
~~~~~~~~

* ``Document Managed Agents as a first-party feature (#72306)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] Upgrade important CI environment (#76278)``
   * ``Prepare providers release 2026-10-20 (#75209)``

1.2.0
.....

Features
~~~~~~~~

* ``Add async client to 'AnthropicHook' (#73967)``

Misc
~~~~

* ``Drop support for Python 3.10 (#74157)``

Doc-only
~~~~~~~~

* ``Update provider READMEs for the Python 3.11 baseline (#74158)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] Upgrade important CI environment (#73629)``

1.1.0
.....

Features
~~~~~~~~

* ``Template every connection id accepted by provider operators (#73286)``

Bug Fixes
~~~~~~~~~

* ``Make service_account_id optional and name the missing required fields when the Anthropic workload identity federation config is incomplete (#71359)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "[main] Upgrade important CI environment (#73308)" (#73621)``
   * ``[main] Upgrade important CI environment (#73308)``

1.0.0
.....

.. note::
  The provider now requires the ``anthropic`` 1.x SDK (``anthropic>=1.0.0``) and no longer
  installs alongside ``anthropic`` 0.x. Upgrading the provider therefore upgrades the client
  library, so Dag code that calls the SDK directly has to be checked against the 1.x API.

  ``anthropic`` 1.x also drops the implicit ``us-east-1`` fallback, so the ``bedrock`` and ``aws``
  platforms now need an explicit region: set ``aws_region`` in the connection extra, or provide
  ``AWS_REGION`` / ``AWS_DEFAULT_REGION`` (or a region on the AWS profile) on the worker.

Breaking changes
~~~~~~~~~~~~~~~~

* ``Migrate to the anthropic 1.x SDK (#72072, #72094)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.3.0
.....

Features
~~~~~~~~

* ``Record Anthropic agent session token usage and cost in XCom (#71463)``
* ``Add a budget argument to AnthropicAgentSessionOperator and update_session to the hook (#71462)``

Bug Fixes
~~~~~~~~~

* ``Interrupt a running Anthropic session before archiving it (#71465)``
* ``Fix misleading error when an Anthropic agent session stops on its budget (#71461)``

Doc-only
~~~~~~~~

* ``Document Anthropic advisor rosters and pinned inference regions (#71464)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Adopt flit 4 as the provider distribution build backend (#71186)``


0.2.1
.....

Misc
~~~~

* ``Move template-field validation out of AnthropicAgentSessionOperator __init__ (#70432)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.2.0
.....

Features
~~~~~~~~

* ``Default the Anthropic batch model from the connection (#69624)``

Doc-only
~~~~~~~~

* ``Fix dead Managed Agents link and incomplete first-party note in Anthropic provider docs (#69709)``
* ``Add feature-comparison table and toolset links to common.ai provider docs (#69649)``
* ``Document when to use common.ai vs vendor-specific AI providers (#69551)``
* ``Add quickstart to Anthropic provider (#69589)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):


0.1.0
.....

Initial version of the provider.

Features
~~~~~~~~

* ``Add Anthropic provider ('apache-airflow-providers-anthropic') (#69003)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Validate trigger events in Anthropic deferrable tasks (#69379)``
   * ``Reject invalid Amazon Bedrock model IDs in the Anthropic provider (#69404)``
   * ``Fix aws_region platform list in Anthropic connection docs (#69373)``
   * ``Regenerate Anthropic provider docs to remove stale common.compat extra (#69363)``
