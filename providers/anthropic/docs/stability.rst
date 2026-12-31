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

.. _howto/stability:anthropic:

Stable and experimental features
================================

A stable feature keeps its behavior across minor releases of this provider. An experimental
feature is documented and maintained, but can change or be removed in a minor release, as
Airflow's :ref:`experimental feature policy <apache-airflow:experimental>` allows. A breaking
change to an experimental feature is announced in the changelog.

Stable features
---------------

A stable feature keeps its public parameters, their defaults and the behavior described below
until the next major release. A minor release can add an optional parameter. Changing a
default, renaming a parameter or narrowing what a feature does needs a major release.

Stability covers this provider's own behavior. These can change in any release:

* Log lines and the wording of error messages.
* The model used when neither the call nor the connection names one, because Anthropic retires
  models. Set ``model`` in the connection's extra, or on the call, to choose it yourself.
* The fields of the objects the ``anthropic`` SDK returns, which follow the installed SDK
  version.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Feature
     - What stays the same
   * - The ``anthropic`` connection type (:doc:`connections`)
     - The documented fields keep their meaning: the API key, the base URL, ``platform``
       (``anthropic``, ``bedrock``, ``vertex``, ``aws`` or ``foundry``) with the extra keys
       each platform reads, ``model``, ``anthropic_client_kwargs`` and ``workload_identity``.
   * - Clients from :class:`~airflow.providers.anthropic.hooks.anthropic.AnthropicHook`:
       ``conn``, ``get_conn()``, ``get_async_conn()``, ``platform``, ``default_model`` and
       ``test_connection()``, and the ``AnthropicClient`` and ``AsyncAnthropicClient`` type
       aliases
     - ``conn`` and ``get_conn()`` give the synchronous ``anthropic`` SDK client for the
       connection's platform, and ``get_async_conn()`` the asynchronous one. ``platform`` and
       ``default_model`` report what the connection selects. ``test_connection()`` returns a
       success flag and a message. ``AnthropicClient`` and ``AsyncAnthropicClient`` keep their
       names; which SDK client classes they cover follows the supported platforms and the
       installed ``anthropic`` SDK.
   * - Messages on ``AnthropicHook``: ``create_message()`` and ``count_tokens()``
     - ``create_message()`` makes one ``messages.create`` call and returns its result, a
       message object unless you pass ``stream=True``.
       ``count_tokens()`` returns the number of input tokens as an integer. Extra keyword
       arguments are passed to the SDK call.
   * - Message Batches on ``AnthropicHook``: ``create_batch()``, ``get_batch()``,
       ``cancel_batch()``, ``list_batches()``, ``stream_batch_results()``,
       ``wait_for_batch()``, ``aget_batch()`` and ``acancel_batch()``, and the ``BatchStatus``
       enum
     - ``create_batch()`` gives the batch's default model to each request that does not name
       one. ``stream_batch_results()`` iterates over the results without loading them all.
       ``wait_for_batch()`` returns the ended batch. It raises ``AnthropicBatchTimeout`` if
       the batch is still running after ``timeout`` seconds, and raises the polling error if
       polling keeps failing, cannot succeed, or fails after ``timeout``. ``BatchStatus`` keeps
       its existing members and their values, and ``BatchStatus.is_in_progress()`` returns
       ``True`` for any status other than ``ended``, including ``canceling``.
   * - :class:`~airflow.providers.anthropic.operators.batch.AnthropicBatchOperator`
     - Submits ``requests`` as one batch, pushes its ID to the ``batch_id`` XCom key before
       waiting, and returns the ID, never the results. Each retry submits a new batch.

       The rest applies when ``wait_for_completion`` is ``True``, the default. The task
       succeeds even if requests errored or expired, including all of them;
       ``fail_on_partial_error=True`` fails it instead. A batch whose requests were all
       canceled skips the task. When the wait reports a failure or reaches ``timeout``, the
       operator asks Anthropic to cancel the batch. In deferrable mode, the
       batch can be left running if the deferral times out first, for example on a shorter
       ``execution_timeout``, or if the trigger fails. On Airflow 3.0.4 or later, killing the task
       (marking it failed or successful, or clearing it) asks Anthropic to cancel the batch. A
       deferred task does so only on Airflow 3.3 or later.
   * - :class:`~airflow.providers.anthropic.sensors.batch.AnthropicBatchSensor`
     - Waits for an existing ``batch_id``, and succeeds, skips or fails on an ended batch as
       the operator does. It never submits a batch, so a retry waits for the same one. Killing
       the task leaves the batch running.
   * - ``AnthropicError``, ``AnthropicBatchJobError``, ``AnthropicBatchTimeout`` and
       ``AnthropicTriggerEventError`` in :mod:`airflow.providers.anthropic.exceptions`
     - Keep their names, and the last three stay subclasses of ``AnthropicError``.

Message Batches and token counting work only when ``platform`` is ``anthropic`` or ``aws``. See
:doc:`connections`.

Experimental features
---------------------

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Feature
     - Why it is experimental
   * - Managed Agents: :class:`~airflow.providers.anthropic.operators.agent.AnthropicAgentSessionOperator`,
       the agent, environment and session methods of ``AnthropicHook``, the ``SessionStatus``,
       ``SessionPollResult`` and ``BudgetSpec`` types, and ``AnthropicAgentSessionError``,
       ``AnthropicSessionBudgetExceeded`` and ``AnthropicAgentSessionTimeout``
     - Anthropic's `Managed Agents API
       <https://platform.claude.com/docs/en/managed-agents/overview>`__ is in beta, and these
       features follow it.

Anything else in this provider that neither table lists, such as the trigger classes and the
helper functions in the hook module, is internal and can change in any release.
