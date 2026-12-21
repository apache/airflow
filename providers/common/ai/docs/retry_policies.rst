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

Retry policies
==============

.. note::
    Requires Airflow >= 3.3.0.

Two policies ask a model about a task failure and turn the answer into a retry
decision. They are two layers of a ladder that runs from fully hardcoded to
fully model-driven, with the SDK's ``ExceptionRetryPolicy`` as the bottom rung:

.. list-table::
   :header-rows: 1
   :widths: 22 40 38

   * - Layer
     - What decides
     - How you tune it
   * - **Fallback rules**
       (``ExceptionRetryPolicy``, or ``fallback_rules`` on either policy below)
     - ``RetryRule`` matches on the exception type, then the task's own
       ``retries`` and ``retry_delay``. No model.
     - Write the rules. Always the floor: whatever no layer above decides lands
       here.
   * - **Classifier**
       (``ClassifierRetryPolicy``)
     - The model names one of your ``categories``; the table says whether that
       category is retried, after how long, and how sure the model has to be.
       A decision model answers with its confidence; a text model can sit here too,
       without a bar.
     - Category descriptions and the confidence bar. No reasoning, no prose.
   * - **LLM**
       (``LLMRetryPolicy``)
     - A text model classifies the failure and decides whether to retry and how
       long to wait, guided by ``instructions``, and explains itself.
     - The instructions: your taxonomy, your retry rules, your delays, in
       prose.

Each class has only the arguments its layer needs. ``LLMRetryPolicy`` is the
policy this guide has always described and is unchanged. The layers chain:
``fallback_policy`` on a ``ClassifierRetryPolicy`` names the policy to consult when
the classifier is unsure or unreachable, typically an ``LLMRetryPolicy`` on a
text model, so the cheap typed model handles the clear cases and the reasoning
model the rest, and the rules catch what neither decides. See
`Escalating to an LLM`_ below. Both work with any LLM provider supported by
pydantic-ai (OpenAI, Anthropic, Bedrock, Vertex, Ollama, etc.).

This page is about deciding *whether* a failed task should retry. To make an agent's
retries cheap by replaying the model and tool calls that already succeeded, see
:doc:`durable_execution`; a retried ``LLMBatchOperator`` re-attaches to its running batch
instead of paying for it again (:ref:`llm-batch-reattach`).

For the core retry policy concepts, see :doc:`apache-airflow:core-concepts/tasks`.
If the task also needs to survive a worker crash without losing its progress,
see :ref:`apache-airflow:concepts-resumable-tasks-retry-policies`.

Setup
-----

1. Install the provider with the LLM backend you need:

   .. code-block:: bash

       pip install 'apache-airflow-providers-common-ai[anthropic]'

2. Create a connection (``Admin > Connections``):

   - **Connection Id**: ``pydanticai_default``
   - **Connection Type**: ``Pydantic AI``
   - **Password**: Your API key
   - **Extra**: ``{"model": "anthropic:claude-haiku-4-5-20251001"}``

Usage
-----

.. code-block:: python

    from datetime import timedelta

    from airflow.providers.common.ai.policies.retry import LLMRetryPolicy
    from airflow.sdk import task
    from airflow.sdk.definitions.retry_policy import RetryAction, RetryRule

    llm_policy = LLMRetryPolicy(
        llm_conn_id="pydanticai_default",
        timeout=30.0,  # max seconds to wait for LLM response
        fallback_rules=[  # used when the LLM call fails
            RetryRule(exception=ConnectionError, action=RetryAction.RETRY, retry_delay=timedelta(seconds=10)),
            RetryRule(exception=PermissionError, action=RetryAction.FAIL),
        ],
    )


    @task(retries=5, retry_policy=llm_policy)
    def call_external_api(): ...

How it works
------------

When a task fails, either policy:

1. Sends the exception's class name and message to the configured LLM, or the
   formatted traceback with ``include_traceback=True`` (see
   `Sending the traceback`_). By default, the text is first masked through
   Airflow's secrets masker (see ``redactor`` below) and truncated to
   ``max_exception_length`` characters before it is added to the prompt.
2. With ``LLMRetryPolicy``, the model returns an
   :class:`~airflow.providers.common.ai.policies.retry.ErrorClassification`: a
   category, whether to retry, a suggested delay, and its reasoning. With
   ``ClassifierRetryPolicy``, it picks one of the names in ``categories``; it
   sees each category's name and description in the output schema and cannot
   answer with a name outside the set.
3. The policy returns RETRY or FAIL. For ``LLMRetryPolicy`` that is the model's
   ``should_retry`` and ``suggested_delay_seconds``. For ``ClassifierRetryPolicy``
   it is the picked category's ``retry`` and ``delay``, unless the policy has a
   confidence bar and the answer is under it, in which case the answer is
   discarded (see `Confidence`_ below).
4. The decision is logged in the task logs and written to the task instance's
   ``retry_reason``, on a FAIL as well as a RETRY: ``<category>: <reasoning>``
   from ``LLMRetryPolicy``, or one line such as
   ``category=network confidence=0.91 threshold=0.60 action=retry delay=10s``
   from ``ClassifierRetryPolicy``. From Airflow 3.4 the REST API exposes it as
   ``state_reason`` on a task instance and on each try, and the Task Instance
   page shows it under **Reason for state** while the task is failed or up for
   retry.

This classification call is a separate model request, made by the policy
itself rather than by an operator -- it is not subject to an operator's
``usage_limits``, and it runs on every task failure regardless
of any cost cap configured on the failing task. It is bounded by ``timeout``
and ``max_exception_length``, but not by a cost limit.

If the model call fails (provider down, timeout, bad credentials), the policy
falls back to ``fallback_rules`` if configured, or to the task's standard
retry behaviour. ``ClassifierRetryPolicy`` does the same when the model cannot
produce one of the categories even after pydantic-ai re-prompts it, or when
its answer is under the confidence bar, after consulting ``fallback_policy`` if
set; its fallback decision's reason then starts with
``classifier answer not applied (model_error)``, ``(below_threshold)`` or
``(missing_confidence)`` so a ``retry_reason`` read later is not mistaken for a
classifier decision or a plain rule match. ``LLMRetryPolicy``'s fallback
decision is what ``fallback_rules`` returned, as it always was.

This policy decides *between* attempts. Failing over to another vendor *within*
an attempt is a separate mechanism on the connection; see
:doc:`provider_fallback`, which also sets out how the two layers compose.

ClassifierRetryPolicy
---------------------

``ClassifierRetryPolicy`` takes the retry decision away from the model. Its
``categories`` maps a category name to an
:class:`~airflow.providers.common.ai.policies.retry.ErrorCategory`: what
failures belong there (the ``description`` the model reads), whether it is
retried, after what ``delay``, and how sure the model has to be
(``min_confidence``, covered below). Everything the model is told about a
category, and everything the policy does with it, sits in that one entry, so
the two cannot drift apart. This is also the policy a decision model needs:
such a model refuses the free-text fields of ``ErrorClassification``, so an
``LLMRetryPolicy`` pointed at one fails every classification and falls back,
with a log line saying to use ``ClassifierRetryPolicy``.

:data:`~airflow.providers.common.ai.policies.retry.DEFAULT_CATEGORIES` is the
default: the same seven categories the LLM policy's default instructions
describe, with the same retry/fail split and delays:

.. list-table::
   :header-rows: 1
   :widths: 20 55 25

   * - Category
     - What belongs there
     - Action
   * - ``rate_limit``
     - API throttling or a quota exceeded.
     - Retry after 60s
   * - ``network``
     - Transient connectivity issue: connection reset, DNS, TLS handshake.
     - Retry after 10s
   * - ``transient``
     - Temporary issue likely to resolve on its own.
     - Retry after 30s
   * - ``auth``
     - Credentials invalid, expired, or missing permissions.
     - Fail
   * - ``data``
     - Schema validation, type mismatch, or bad input data.
     - Fail
   * - ``resource``
     - Resource not found or unavailable, such as a missing table or bucket.
     - Fail
   * - ``permanent``
     - Problem that will not resolve without a code or configuration change.
     - Fail

Pass your own to change any of it. It **replaces** the default rather than
merging into it, so include every category you want offered -- or spread the
default and edit what you need:

.. code-block:: python

    from dataclasses import replace
    from datetime import timedelta

    from airflow.providers.common.ai.policies.retry import (
        ClassifierRetryPolicy,
        DEFAULT_CATEGORIES,
        ErrorCategory,
    )

    ClassifierRetryPolicy(
        llm_conn_id="pydanticai_default",
        categories={
            **DEFAULT_CATEGORIES,
            # The table is created upstream, so a missing one is worth another look.
            "resource": replace(DEFAULT_CATEGORIES["resource"], retry=True, delay=timedelta(minutes=5)),
        },
    )

Or write a taxonomy for your stack. A Snowflake pipeline has kinds of failure the
seven defaults can only approximate, and naming them is what lets the policy act
on them differently:

.. code-block:: python

    SNOWFLAKE_CATEGORIES = {
        "queued": ErrorCategory(
            "Statement queued or a concurrency limit reached; the warehouse is busy.",
            delay=timedelta(seconds=120),
        ),
        "warehouse_suspended": ErrorCategory(
            "The warehouse is suspended and will auto-resume.", delay=timedelta(seconds=30)
        ),
        "token_expired": ErrorCategory(
            "A JWT or session token expired; the token rotates on its own.", delay=timedelta(seconds=30)
        ),
        "schema_drift": ErrorCategory(
            "A referenced column, table or view does not exist; a person has to fix the schema.",
            retry=False,
        ),
    }

    snowflake_policy = ClassifierRetryPolicy(llm_conn_id="pydanticai_default", categories=SNOWFLAKE_CATEGORIES)

Write descriptions as the boundary between categories: what belongs here and what
does not. That is the whole of what the model reads about a category; the name
alone gives it very little, and two categories with similar names and no
descriptions are indistinguishable to it. A pick is relative: the model chooses
the best fit among the categories offered, not whether any fits. If "none of
these" or "not enough in the message to tell" is a real outcome for your
pipeline, add a category for it (``retry=True`` with no delay keeps the task's
own behaviour) rather than hoping the model refuses. When you change a
description or the set of categories, treat the confidence values you measured
before as stale: the distribution the model returns is over the options it was
given.

A ``delay`` is ``timedelta``, not seconds, and is used as-is: a task's own
``max_retry_delay`` does not clamp it. ``delay=None`` (the default) means no
override, so the task's own ``retry_delay`` / ``retry_exponential_backoff`` /
``max_retry_delay`` apply instead (see :doc:`apache-airflow:core-concepts/tasks`).
``retry=False`` ends the task straight away even when attempts were left, so a
wrong classification into such a category costs the task the retries it would
otherwise have had; that is what the confidence bar below is for. A bare int
delay, a negative delay, a delay on a ``retry=False`` category, an empty
description, or fewer than two categories raises when the policy is
constructed, at Dag parse time, rather than on the first task failure.

Confidence
----------

A decision model reports how sure it is of its answer. ``min_confidence`` is
the bar that answer needs for the policy to act on it; under the bar the policy
discards the answer and takes the same path it takes when the model call fails:
``fallback_rules`` if one matches, otherwise the task's own retry behaviour. It
does not substitute a delay of its own.

Each category can carry its own bar. The stakes differ: a wrong ``transient``
costs one more attempt, while a wrong ``permanent`` costs the task every retry it
had left, so the category that ends the task deserves the higher bar.
``decision_default`` is the decision-model connection from :doc:`decision_models`.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llm_retry_policy.py
    :language: python
    :start-after: [START howto_retry_policy_classifier]
    :end-before: [END howto_retry_policy_classifier]

A category bar needs a policy bar to inherit from; setting one without the other
raises at construction. With no bar the policy acts on every answer and still
logs the confidence.

**A missing confidence counts as an unsure one.** A text model reports no
confidence, and so does a response whose metadata was dropped along the way.
With no bar configured that changes nothing. With a bar configured, every such
answer is discarded and the fallback path decides, so swapping the connection
from a decision model to a text model does not silently switch off a control
you set on purpose. To run a text model, remove the bar.

The confidence is a statistic on the shape of the probability distribution the
model returned: concentrated on one category is high, spread out is low. It is
not the probability that the answer is correct. Pick the bar from the confidence
values your own failures produce: run the policy with no bar first, read the
logged ``confidence=`` values per category, and set the bar where the wrong
answers start. A bar reduces wrong actions and does not eliminate them: a wrong
pick can arrive with high confidence. Pin the model version
(``typesafe:jev-1.13.0``, not ``jev-latest``): a bar tuned against one release
is not guaranteed to mean the same thing after the next. See
:doc:`decision_models` for what these models answer well and badly.

Escalating to an LLM
--------------------

A classifier is cheap and fast, and a text model can reason about a failure it
has never seen a category for. ``fallback_policy`` puts one behind the other.
``snowflake_policy`` is the classifier policy from the previous section; the
chain reuses its category table with a stricter bar on ``permanent``:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llm_retry_policy.py
    :language: python
    :start-after: [START howto_retry_policy_escalation]
    :end-before: [END howto_retry_policy_escalation]

The order of events on a failure:

1. The classifier names a category. At or above the bar, its category's action
   and delay apply and the text model is never called.
2. Under the bar, with no confidence reported, or if the classifier call fails,
   the ``fallback_policy`` policy runs. A text-model ``LLMRetryPolicy`` there
   classifies the failure with its own instructions and chooses retry and delay
   itself. Its decision is used, with the reason prefixed by why the classifier's
   answer was not: ``escalated (below_threshold); rate_limit: 429 with a
   Retry-After header``.
3. If that policy returns DEFAULT, whatever reason it attached, it decided
   nothing: the outer ``fallback_rules`` apply, then the task's own retry
   behaviour. Any other decision from ``fallback_policy`` ends the chain, so an
   outer rule such as ``PermissionError -> FAIL`` still holds when both models
   are unreachable.

``fallback_policy`` accepts any ``RetryPolicy``. An ``ExceptionRetryPolicy`` works
there too; its ``default`` is what it returns when none of its rules match, so
``default=RetryAction.FAIL`` fails every unsure classification and the outer
rules never run. Without ``min_confidence`` the classifier's answer is always
acted on, and ``fallback_policy`` is consulted only when the classifier call itself
fails. Both model calls run on the worker at failure time, so a task that
escalates pays for two before its retry is scheduled; ``timeout`` on each policy
bounds that.

When the connection also carries a fallback chain
--------------------------------------------------

Either policy builds its hook from ``llm_conn_id`` without passing
``fallback_conn_ids``, so if that connection's extra configures a chain (see
:doc:`provider_fallback`), the policy inherits it silently -- editing the connection changes
retry behaviour with no change to the Dag. Two things follow:

* ``timeout`` stops bounding the whole classification call. pydantic-ai applies a
  ``ModelSettings`` timeout to each model in the chain, not to the chain as a whole, so a
  30-second ``timeout`` across a three-connection chain can take up to 90 seconds before the
  policy falls back to ``fallback_rules``, or 270 when the connections use the OpenAI or
  Anthropic SDK, which retry a timed-out request twice.
* If every connection in the chain fails, the classification call raises
  ``pydantic_ai.exceptions.FallbackExceptionGroup``. ``evaluate()`` still degrades to
  ``fallback_rules`` correctly -- it catches the broad ``Exception``, and an exception group is
  one -- so the only cost here is that the classification is wasted.

Separately, and regardless of this policy: if the connection **the task itself** uses to call
the LLM (for example ``llm_conn_id`` on ``LLMOperator`` or ``AgentOperator``) carries a fallback
chain, the exception the task raises once that chain is exhausted is
:class:`~airflow.providers.common.ai.fallback_exceptions.FallbackChainExhaustedError`. It subclasses
``pydantic_ai.exceptions.FallbackExceptionGroup``, so a rule or ``except`` clause written for the
group keeps matching, and it is raised ``from`` the group the chain raised. The error each
connection raised is in ``member_errors``, in chain order. This holds for the operators, their
subclasses and the ``@task.llm`` and ``@task.agent`` decorators; a plain ``@task`` that runs an
agent built with ``PydanticAIHook`` raises the bare ``FallbackExceptionGroup``, without
``member_errors``, and the rules below apply to it the same way (see :doc:`provider_fallback`).

``RetryRule`` still compares one exception type, so the policies here read the members for it:
in ``fallback_rules``, each rule is tried against the chain's own error and then against the
error of the **last** connection, rule by rule in the order listed. A rule written as
``RetryRule(exception=ModelHTTPError, ...)`` therefore matches again, and a rule set that tells
failures apart by exception type, such as retrying a rate-limit error but failing a bad-request
error, keeps telling them apart. To separate those two, name ``ModelRateLimitError`` (from
pydantic-ai-slim 2.59.0) and ``ModelRequestRejectedError`` (from 2.62.0) in the rules. This
provider supports pydantic-ai-slim from 2.46.0. Before 2.59.0 a 429 is also a plain
``ModelHTTPError``; from 2.59.0 to 2.61.x a rule can single out a rate limit but not a
rejected request. When the connections failed with different errors, the last one decides;
an earlier connection's rate limit does not make a final bad request retryable, and the
reverse. A decision taken on the last connection's error says so in its reason. A rule
cannot tell two failures of the same type apart, such as two ``ModelHTTPError`` with
different status codes; that needs a classifier. Only these policies look at the members: a
plain ``ExceptionRetryPolicy`` still compares the chain's own error, so match
``FallbackExceptionGroup`` there.

The model that classifies sees the same detail. The prompt lists each connection's error by
type and message, redacted like the rest of the error and limited to ``max_exception_length``
characters each, so a long message from one connection does not push the last one out, and,
when the attempt kept a durable journal, how many steps the failed attempt replayed and
recorded (``replayed_steps`` and ``recorded_steps`` on the error, which only the operator
path sets). A retry still counts as an attempt against ``retries``: a policy can choose a
longer delay or a different category from that detail, but cannot make a retry free.

.. _retry-policy-spent-usage-budget:

Do not retry a spent usage budget
---------------------------------

An agent task with ``usage_limits`` fails with
``pydantic_ai.exceptions.UsageLimitExceeded`` when a limit trips, and with ``retries`` set
it retries like any other failure. On Airflow 3.3 and later the limits are counted across
all attempts of the task instance (:ref:`the cross-attempt usage budget <agent-usage-budget>`),
so the retry starts from what the first attempt spent. The request, input-token, total-token and cost limits are
checked before each model request. With ``total_tokens_limit=5`` and a first attempt that
used 66 tokens, each retry makes no model call and fails at once with:

.. code-block:: text

    The next request would exceed the total_tokens_limit of 5 (total_tokens=66).

Each retry waits out ``retry_delay`` for a failure it cannot avoid. A spent
``output_tokens_limit`` is checked after a response instead, so each of its retries also
pays for one more model request before it fails.

A rule that fails the task on ``UsageLimitExceeded`` skips those retries. The exception is
named as a dotted path, so the Dag file needs no ``pydantic_ai`` import:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_usage_budget_retry.py
    :language: python
    :start-after: [START howto_retry_policy_spent_budget]
    :end-before: [END howto_retry_policy_spent_budget]

The task ends ``failed`` on its first try. On Airflow 3.4 and later the rule's ``reason``
is stored as the task's ``retry_reason``. Retry policies need Airflow 3.3.

The rule matches every ``UsageLimitExceeded``, including two that do not mean the budget
is spent: a response that asks for more tool calls than ``tool_calls_limit`` has left, and
a single request over ``per_request_input_tokens_limit``. A retry can get past either, so
leave the rule out if you set those limits and want the retries. Leave it out as well with
``usage_limits=None`` or before Airflow 3.3, where each attempt has its own budget.

To keep a ``ClassifierRetryPolicy`` or ``LLMRetryPolicy`` for every other failure, put the
rule ahead of it in a ``ChainRetryPolicy``, which asks its policies in order and takes the
first decision that is not DEFAULT:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_usage_budget_retry_chain.py
    :language: python
    :start-after: [START howto_retry_policy_spent_budget_chain]
    :end-before: [END howto_retry_policy_spent_budget_chain]

``ChainRetryPolicy`` is in ``airflow.sdk`` from Airflow 3.4;
``airflow.providers.common.compat.sdk`` has it on 3.3 as well. ``fallback_rules`` on the
classifier cannot replace the chain. They run only when the model call
fails or the classifier is unsure, so a ``UsageLimitExceeded`` the model has classified
never reaches them.

What the model can and cannot do
--------------------------------

Under either policy the model is given no tools and there is no way to attach
any, so it cannot run code, call an API, read a connection, or reach your data.
Beyond your ``instructions``, it sees only the exception's class name and
message (or, with ``include_traceback=True``, the formatted traceback; either
after redaction and truncation), how many attempts are left, whatever text your
``extra_context`` callable returns (see `Sending more context`_),
and, under ``ClassifierRetryPolicy``, the category names and descriptions. The prompt says
``attempt 2 of 4`` on the second try of a task with ``retries=3``, so the model knows the limit and not
just where it is right now; an instruction like "after two attempts treat an
expired token as ``auth`` rather than ``transient``" works because the model
can see which attempt this is.

Under ``LLMRetryPolicy`` it answers four fields: ``category``, ``should_retry``,
``suggested_delay_seconds`` and ``reasoning``, and the first two after
``category`` decide the run. A positive delay is used as returned, with no
upper limit; zero or negative means no override, so the task's own
``retry_delay`` and backoff apply.

``category`` and ``reasoning`` become the ``retry_reason`` (truncated to 500
characters), recorded on both outcomes. On a RETRY the value is cleared once
the next attempt starts running; a FAIL is terminal, so there is no next
attempt to clear it and the reason stays on the row. Only the model's own words
are stored -- attempt counts are left to whatever displays the reason.
Recording on a FAIL requires Airflow 3.4.0; on earlier versions only the RETRY
outcome is recorded.

Under ``ClassifierRetryPolicy`` it answers the category name and nothing else. It does not
decide whether to retry, it does not choose the delay, and it does not explain
itself; the first two come from the category's entry, and the explanation is
the generated line in the task log, which says what mattered (the category,
the confidence, the bar, the action). A model cannot return a category the
policy does not recognize, and it cannot return a category paired with an
action that contradicts it.

RETRY cannot give a task more attempts than ``retries`` allows. FAIL ends the
task straight away even when attempts were left, so a wrong classification into
a failing category costs the task the retries it would otherwise have had;
``ClassifierRetryPolicy``'s confidence bar exists for that.

Custom instructions
-------------------

For ``LLMRetryPolicy`` the instructions are the taxonomy, and
:data:`~airflow.providers.common.ai.policies.retry.DEFAULT_INSTRUCTIONS` shows
the shape: name the categories, say which to retry, and give the delays. Override
them to teach the model your stack, and name your own categories if the seven
defaults do not fit; the model returns whatever name you taught it, with its own
retry decision and delay:

.. code-block:: python

    SNOWFLAKE_INSTRUCTIONS = (
        "You are an error classifier for Snowflake-backed data pipelines. "
        "Classify the error into one of: queued, warehouse_suspended, token_expired, "
        "schema_drift, permanent.\n\n"
        "- 'Statement queued' or 'concurrency limit' -> queued, retry after 120s\n"
        "- '000606' or 'is suspended' -> warehouse_suspended, retry after 30s\n"
        "- 'JWT token' or 'session token' with 'expired' -> token_expired, retry after 30s\n"
        "- '002003' or 'does not exist' -> schema_drift, do NOT retry\n"
        "- anything else that will fail identically -> permanent, do NOT retry\n"
        "Set suggested_delay_seconds as above and 0 for errors that should not retry."
    )

    snowflake_policy = LLMRetryPolicy(llm_conn_id="pydanticai_default", instructions=SNOWFLAKE_INSTRUCTIONS)

For ``ClassifierRetryPolicy`` the same taxonomy lives in ``categories``, and
the default instructions
(:data:`~airflow.providers.common.ai.policies.retry.CLASSIFIER_INSTRUCTIONS`) say
only that the model is classifying a failed pipeline task and should pick the
best-fitting category. Override ``instructions`` there to teach the model your
error strings when a description is not enough on its own, and leave the
category names, actions and delays to the table; a prompt that names them only
spends tokens, because the model is constrained to the table's names and does
not decide the action:

.. code-block:: python

    SNOWFLAKE_HINTS = (
        "You are classifying failures from Snowflake-backed data pipelines.\n"
        "- 'Statement queued' or 'concurrency limit' -> queued\n"
        "- '000606' or 'is suspended' -> warehouse_suspended\n"
        "- 'JWT token' or 'session token' with 'expired' -> token_expired\n"
        "- '002003' or 'does not exist' -> schema_drift\n"
    )

    snowflake_policy = ClassifierRetryPolicy(
        llm_conn_id="pydanticai_default",
        instructions=SNOWFLAKE_HINTS,
        categories=SNOWFLAKE_CATEGORIES,  # the table above; the hints use the same names
        fallback_rules=[
            RetryRule(
                exception=ConnectionError,
                action=RetryAction.RETRY,
                retry_delay=timedelta(seconds=30),
            ),
        ],
    )


    @task(retries=5, retry_policy=snowflake_policy)
    def query_snowflake(): ...

When writing custom instructions:

- Be concrete with examples (``"'Warehouse suspended' -> warehouse_suspended"``)
  rather than vague rules ("treat warehouse issues as recoverable").
- For ``LLMRetryPolicy``, mention the four ``ErrorClassification`` fields so the
  model fills them, and keep ``reasoning`` concise: ``retry_reason`` is truncated
  to 500 characters.
- For ``ClassifierRetryPolicy``, use the table's names as-is. A name you invent cannot
  come back: a model that insists on one is re-prompted once by pydantic-ai and
  then gives up, which lands the task on ``fallback_rules`` or on its own retry
  behaviour, having billed two calls.
- A decision model sends ``instructions`` as the question it scores the
  exception text against, not as rules it follows step by step, so a long rubric
  buys less there than a better description on each category does.

Parameters
----------

Both policies share every parameter below except ``categories``,
``min_confidence`` and ``fallback_policy``, which exist only on
``ClassifierRetryPolicy``.

.. list-table::
   :header-rows: 1
   :widths: 20 15 65

   * - Parameter
     - Default
     - Description
   * - ``llm_conn_id``
     - (required)
     - Airflow connection ID for the LLM provider.
   * - ``model_id``
     - None
     - Override the model from the connection (e.g., ``"openai:gpt-6.1-terra"``).
   * - ``instructions``
     - (built-in)
     - Custom system prompt for error classification. On ``LLMRetryPolicy`` it
       is the whole taxonomy (names, which to retry, delays); on
       ``ClassifierRetryPolicy`` it can only teach the model your error strings.
   * - ``fallback_rules``
     - None
     - List of ``RetryRule`` objects used when the model call fails or, on
       ``ClassifierRetryPolicy``, when the answer is under its confidence bar and
       ``fallback_policy`` decided nothing.
   * - ``timeout``
     - 30.0
     - Max seconds to wait for the LLM response before falling back.
   * - ``categories``
     - ``DEFAULT_CATEGORIES``
     - ``ClassifierRetryPolicy`` only. Mapping of category name to
       ``ErrorCategory(description, retry, delay, min_confidence)``: what the
       model chooses between and what the policy does with each answer.
       **Replaces** the default mapping rather than merging into it. At least
       two categories; validated at construction.
   * - ``min_confidence``
     - None
     - ``ClassifierRetryPolicy`` only. The confidence, from 0 to 1, the model's
       answer needs for the policy to act on it. Under the bar, or with a bar
       set and no confidence reported, the answer is discarded and
       ``fallback_policy`` if set, else ``fallback_rules`` then the task's own
       retry behaviour, apply. A category's own ``min_confidence`` overrides it
       for that category.
   * - ``fallback_policy``
     - None
     - ``ClassifierRetryPolicy`` only. A ``RetryPolicy`` to consult when the
       classifier is under its bar, reports no confidence, or cannot be
       reached; typically an ``LLMRetryPolicy`` on a text model. Its decision
       is used; a DEFAULT, whatever its reason, means the outer ``fallback_rules``
       apply.
   * - ``redactor``
     - None (uses ``redact_registered_secrets``)
     - Callable ``(str) -> str`` applied to the exception text (its string
       representation, or the whole traceback with ``include_traceback=True``)
       before it is added to the classification prompt. The
       default only masks values already registered via ``mask_secret()``
       (e.g. connection passwords Airflow captured while resolving the
       failing task's connections) -- it is not general-purpose PII
       detection and will not catch arbitrary sensitive strings that were
       never registered as secrets. Passing a custom callable **replaces**
       the default masker entirely rather than stacking on top of it.
   * - ``redact_exception``
     - True
     - Whether to redact the exception text before it is
       added to the classification prompt. Set to ``False`` to disable
       redaction entirely, including for the ``extra_context`` text. Raises
       ``ValueError`` at construction time if combined with an explicit
       ``redactor``.
   * - ``max_exception_length``
     - 4096
     - Maximum number of characters of the (already redacted) exception
       text included in the prompt. A longer message keeps its head, with a
       trailing ``"... (truncated)"`` marker; a longer traceback keeps its
       tail, with a leading ``"(truncated) ..."`` marker. Must be a positive
       integer.
   * - ``include_traceback``
     - False
     - Send the formatted traceback, with chained exceptions and
       module-qualified class names, instead of ``ExceptionType: message``.
       See `Sending the traceback`_.
   * - ``extra_context``
     - None
     - Callable ``(failure) -> str | None`` that gets a ``FailureContext`` and
       returns extra text for the prompt, such as the tail of a file the task
       wrote. Redacted, cut to its tail and fenced as data. See
       `Sending more context`_.
   * - ``max_extra_context_length``
     - 4096
     - Maximum number of characters of the (already redacted) ``extra_context``
       text included in the prompt. A longer text keeps its tail, with a leading
       ``"(truncated) ..."`` marker. Must be a positive integer.

Sending the traceback
---------------------

By default the model sees ``ExceptionType: message``, and some failures name the
wrong cause there. A response cut off mid-body and then parsed fails as:

.. code-block:: text

    JSONDecodeError: Expecting ',' delimiter: line 1 column 51 (char 50)

That reads as bad input data, a ``data`` failure that is not retried. The real
cause is in the exception chain, which the message does not carry. With
``include_traceback=True`` the policy sends the formatted traceback instead:

.. code-block:: python

    import json
    from http.client import IncompleteRead
    from urllib.request import urlopen

    from airflow.providers.common.ai.policies.retry import LLMRetryPolicy
    from airflow.sdk import task


    @task(retries=3, retry_policy=LLMRetryPolicy(llm_conn_id="pydanticai_default", include_traceback=True))
    def fetch_orders():
        with urlopen("https://api.example.com/orders") as response:
            try:
                body = response.read()
            except IncompleteRead as err:
                return json.loads(err.partial)  # salvage whatever arrived
        return json.loads(body)

The model then receives both exceptions, with module-qualified class names and
the linking line between them (stack frames shortened to ``...`` here):

.. code-block:: text

    Traceback (most recent call last):
      ...
    http.client.IncompleteRead: IncompleteRead(50 bytes read, 4096 more expected)

    During handling of the above exception, another exception occurred:

    Traceback (most recent call last):
      ...
    json.decoder.JSONDecodeError: Expecting ',' delimiter: line 1 column 51 (char 50)

The ``IncompleteRead`` underneath says the connection dropped mid-body, a
``network`` failure worth retrying.

The text is what :func:`traceback.format_exception` produces: each frame's file
path and source line, and the message of every chained exception
(``raise ... from ...`` and an exception raised while handling another). Local
variable values are not included. ``redactor`` runs over the whole text before
it is truncated, so a secret in a chained exception's message is masked like
one in the final message.

A traceback is often many times longer than the message, and every failure pays
for it, up to ``max_exception_length`` characters per classification. When it is
longer than that, the policy keeps the tail behind a leading ``(truncated) ...``
marker, because the innermost frames and the final exception line say the most.
A chained cause is printed first, so a deep stack can push it out of the
window; raise ``max_exception_length`` if the causes you need are being cut.

Sending more context
--------------------

The exception does not always say what the task was doing when it failed. A
``KubernetesPodOperator`` raises ``Pod my-pod returned a failure.`` whatever went
wrong inside the pod, and a failure in the middle of a long run reads the same
whether the first step or the last one broke. ``extra_context`` takes a callable
that returns the missing text; the policy runs it each time it classifies a
failure, and adds what it returns to the prompt. The callable gets a
``FailureContext`` with the task's ``context`` (``None`` when the policy is
evaluated without one), the ``exception`` being classified, and ``try_number``
and ``max_tries``. The exception is there because ``context["exception"]`` is not
set yet while the policy runs, and what to fetch can depend on it, such as the
status code of a failed request.

.. code-block:: python

    from pathlib import Path

    from airflow.providers.common.ai.policies.retry import ClassifierRetryPolicy, FailureContext


    def pipeline_output_tail(failure: FailureContext) -> str | None:
        if failure.context is None:
            return None
        ti = failure.context["ti"]
        path = (
            Path("/var/log/pipeline") / ti.dag_id / ti.run_id / ti.task_id / f"{ti.map_index}-{ti.try_number}.log"
        )
        if not path.exists():
            return None
        with path.open("rb") as file:
            file.seek(max(path.stat().st_size - 8000, 0))
            return file.read().decode(errors="replace")


    policy = ClassifierRetryPolicy(
        llm_conn_id="pydanticai_default",
        extra_context=pipeline_output_tail,
        max_extra_context_length=2048,
    )

The path is built from the task instance, so mapped instances and runs on the same
worker do not read each other's output. The task has to write to the same path.

The policy does not read any log itself. It runs in the worker process, so where
the text comes from is the callable's choice: a file the task wrote, a call to the
API of the system the task launched. Reading the task's own log is not supported
yet, because the task runner is not given where that log lives; it is tracked in
`#77757 <https://github.com/apache/airflow/issues/77757>`__. The callable runs in
the worker before the model is called, and the policy's ``timeout`` covers only the
model call, so a callable that waits on a network service needs a timeout of its
own. A callable that raises, returns something other than a string, or returns
``None`` or only whitespace, leaves the prompt as it would be without
``extra_context``. It cannot stop a retry decision.

The returned text goes through ``redactor`` and is cut to its tail at
``max_extra_context_length`` characters, so the end of the output, usually the part
that explains the failure, is what survives. It is added in a block delimited by a
random tag, with a note that it is data and not instructions. That reduces the
chance that output echoing a closing tag or a command changes what the model does,
but does not remove it: a model can be steered by text it reads, and a FAIL ends the
task with attempts left. Send output you trust the source of. With
``ClassifierRetryPolicy``, set a policy ``min_confidence`` and a higher
``ErrorCategory.min_confidence`` on the categories with ``retry=False``. An answer
under the bar goes to ``fallback_policy`` first and to your rules after that, so do
not give a model-backed ``fallback_policy`` its own ``extra_context`` if steering is
the worry. A bar does not stop a confident wrong answer.

Task output holds secrets and personal data more often than an exception message
does. The default ``redactor`` masks only values registered with ``mask_secret()``.
It does not match a line such as ``password=hunter2`` that the task prints, and
Airflow stores such a line as written, so that text reaches the model unchanged
unless your ``redactor`` catches it. Give the ``redactor`` the token formats,
connection strings and personal data your systems print, read `Custom redactors`_
before turning this on, and treat the text as sent to your model provider.

``redact_exception=False`` switches off redaction for the ``extra_context`` text as
well, because both go through the same ``redactor``. Turn it off only when you have
checked the text the callable returns, not only your exception messages.

Custom redactors
----------------

The default ``redactor`` only masks values already registered with Airflow's
secrets masker via ``mask_secret()``. It does not detect free-text PII --
email addresses, customer names, account numbers -- that were never
registered as secrets. If your task's exception messages can contain that
kind of data, supply your own ``redactor`` callable. It **replaces** the
default masker rather than running in addition to it, so combine your own
logic with :func:`~airflow.providers.common.ai.policies.retry.redact_registered_secrets`
yourself if you still want known-secret masking too:

.. code-block:: python

    import re

    from airflow.providers.common.ai.policies.retry import redact_registered_secrets

    EMAIL_RE = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")


    def redact_emails_and_secrets(message: str) -> str:
        return redact_registered_secrets(EMAIL_RE.sub("<email>", message))


    llm_policy = LLMRetryPolicy(
        llm_conn_id="pydanticai_default",
        redactor=redact_emails_and_secrets,
        max_exception_length=2048,  # keep long exception messages from inflating token cost
    )

To disable redaction entirely (for example, if you are certain your
exception messages contain no sensitive data and need the raw text for
accurate classification), pass ``redact_exception=False``:

.. code-block:: python

    LLMRetryPolicy(llm_conn_id="pydanticai_default", redact_exception=False)

Local LLM support
-----------------

By default, the built-in ``redactor`` already masks known secrets before the
exception data reaches the LLM provider. For environments where exception
data must not leave your own infrastructure at all -- even in masked form --
point to a local model via Ollama or vLLM instead, so the classification
never crosses the network boundary. See :ref:`howto/self_hosted_models` for
general self-hosted connection setup:

.. code-block:: python

    LLMRetryPolicy(
        llm_conn_id="ollama_local",  # host=http://localhost:11434
        model_id="ollama:llama3.2",
    )
