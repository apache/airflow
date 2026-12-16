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

.. _howto/toolset:http:

Calling an HTTP endpoint: ``HttpToolset``
=========================================

Give an agent one fixed HTTP ``GET`` endpoint, such as a status page, an internal
metadata service or a read-only REST resource. The host and credentials come from an
Airflow HTTP connection; the model only decides the query parameters you allow.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_http_toolset.py
    :language: python
    :start-after: [START howto_toolset_http]
    :end-before: [END howto_toolset_http]

What the model can and cannot set
---------------------------------

The toolset has one tool, named by ``name`` (with ``tool_prefix`` in front, if set). Its
arguments are exactly the properties of ``query_schema``, sent as query parameters. With
``query_schema=None`` the tool takes no arguments. Any other argument, such as ``headers``,
``proxies``, ``verify`` or ``endpoint``, is rejected as invalid.

Every keyword you put in ``query_schema`` is enforced when an agent calls the tool, before the
request is sent: the validation is done by the agent's tool layer, so a direct call of the
toolset's ``call_tool()`` does not check it. A call that
breaks a limit, for example a ``region`` outside its ``enum``, goes back to the model as a
retry that names the parameter and says what is allowed, and counts against ``max_retries``;
no request is made. ``HttpToolset`` supports this subset of JSON Schema:

- ``type`` of each property: ``string``, ``integer`` or ``number``. Values are not coerced: a
  string, a boolean or (for an ``integer``) a float is refused, and a whole number sent for a
  ``number`` goes out as it is, without a ``.0``.
- ``enum`` and ``const`` on any property.
- On a string: ``pattern``, ``minLength`` and ``maxLength``. A ``pattern`` matches anywhere in
  the value, as in JSON Schema, so anchor it with ``^`` and ``$`` to match the whole value. It
  uses the syntax of the Rust ``regex`` crate, which runs in linear time on input the model
  controls but has no look-around assertions and no references back to an earlier group.
- On an integer or a number: ``minimum``, ``maximum``, ``exclusiveMinimum`` and
  ``exclusiveMaximum``.
- ``description``, ``title`` and ``examples`` on a property, shown to the model.
- ``required`` at the top level.

Any other keyword raises ``ValueError`` when the toolset is created, so a limit that would not be
enforced is never silently dropped. That includes ``format``, ``default``, ``$ref``,
``anyOf``, ``oneOf``, ``allOf``, ``not``, nested objects, and the ``boolean`` and ``array`` types.
Query parameters are flat, and the encoding of a boolean or a list differs between APIs: declare
a ``string`` with an ``enum`` (for example ``["true", "false"]``) in the spelling the API reads.
``default`` is refused because the toolset does not fill in values the model leaves out; put a
value you always want sent in the query string of ``endpoint``.

The model cannot change the method (always ``GET``), the endpoint, the request headers
or any request option. ``headers`` are set in the Dag and are not part of the tool schema.
Settings on the connection, such as its authentication and ``proxies``, apply as they do for
any ``HttpHook``. Two settings are taken over by the toolset: redirects and ``timeout``, below.

Redirects are never followed. This overrides ``allow_redirects`` on the connection. A custom
header such as an API key would otherwise follow a redirect to another origin, because
``requests`` keeps it when the redirect leaves the origin and removes only ``Authorization``.
A ``3xx`` response is handled like any other response that is not ``2xx``.

The toolset waits up to 30 seconds for the connection and up to 30 seconds for each read of the
response by default; this is not a limit on the whole request, so a server that keeps sending
slowly can take longer. Its ``timeout`` parameter wins over the ``timeout`` extra on the
connection, so a connection that sets ``timeout`` to 120 is still limited to 30 seconds unless
you pass ``timeout=120`` here. Pass ``timeout=None`` to use the connection's ``timeout``
instead. If neither sets one, a server that never answers blocks the call, and with it the
other blocking tool calls in the same worker process.

.. _howto/toolset:http:headers:

Headers and what is masked
~~~~~~~~~~~~~~~~~~~~~~~~~~

``headers`` are not part of the tool schema, so the model is never told they exist, and it cannot
set or change them. The server can still send a header value back in its response, for
example in an error message that repeats the request, and that response goes to the model.

What goes through Airflow's secret masker before the model sees it:

- A value whose header name Airflow's secrets masker treats as sensitive, which is the rule it
  applies to the extras of a connection. The value is replaced by ``***`` in the response body
  and in the text of a failed-request retry. Whether a hyphenated name such as ``X-API-Key``
  counts depends on the Airflow version: Airflow 3.3 and later treat ``-`` as ``_`` and match
  it, while earlier versions, including 2.11, compare the lowercased name as written and do
  not. ``Authorization`` and ``X-Auth-Token`` match on every version. The tests for this run on
  Airflow 3.1 and later.
- Everything the connection registers, such as its password and its sensitive extras.

What is not masked:

- A value under any other header name, such as ``X-Tenant``, reaches the model as the server
  sent it.
- A value shorter than the masker's minimum length: the ``[logging] min_length_masked_secret``
  option, which exists from Airflow 3.0 (default 5 characters). Airflow 2.11 has no such option.
- A different form of the value. A server that echoes ``Authorization: Basic <base64>`` shows the
  base64 text, which the masker does not know.

Put a credential in the connection (its password, or an extra with a sensitive name) rather than
in ``headers``. Masking of ``headers`` depends on the header name and on the Airflow version. A
connection's password is registered with the masker when the connection is loaded, so it is
masked on every version, subject on Airflow 3 to the minimum length rule above.

What comes back
---------------

- A JSON response comes back parsed, so the model sees the body and not a
  ``<Response [200]>`` object.
- A text response comes back as text: ``text/*``, XML and YAML, and any other type whose body is
  valid UTF-8 without a NUL byte, such as NDJSON, CSV or JavaScript. A body is read as UTF-8
  unless the ``Content-Type`` header names a charset.
- The whole body is downloaded before it is cut, so ``max_response_bytes`` limits what the
  model receives, not the download.
- Text is masked whole and then cut at ``max_response_bytes`` (64 KiB by default) on a UTF-8
  character boundary, so a secret that straddles the cut leaves no recognisable part. The cut
  text ends with ``[... cut at 64.0KB]``. That note is added on top, so what the model gets is a
  few bytes longer than the limit.
- A JSON body is judged by its size after it is serialized again, which can differ from the size
  on the wire. One larger than the limit is returned as its serialized text, cut the same way,
  so it may no longer be valid JSON.
- A response whose type is not ``text/*``, XML, YAML or JSON, and whose body contains a NUL byte
  or is not valid UTF-8 (an image, for example), is refused with a message the model can read.
- A response that is not ``2xx``, including a ``3xx``, goes
  back to the model as a retry with the status code and the start of the body. It counts
  against ``max_retries``.
- A failure to reach the server at all fails the task; it is not handed to the model.

Under :doc:`durable execution <../durable_execution>`, a call that completed is not made
again when the task retries; its recorded response is replayed, so a status endpoint
returns the old value.

When to choose it
-----------------

**Choose it when** the agent needs one read-only HTTP endpoint, such as a status page, an
internal metadata service or a REST resource, on a host that already has an Airflow HTTP
connection. Use it instead of ``HookToolset(HttpHook, allowed_methods=["run"])``:
``HttpHook.run`` takes ``extra_options`` (a proxy, ``verify``), headers and the method, and
returns a ``requests.Response`` the model can only see as ``<Response [200]>``, so it cannot be
narrowed to one safe call; see :ref:`hook-toolset-restricted` for what a hook must look like to
be safe behind ``HookToolset``.

**What it cannot do**

- It makes one ``GET`` request to one path. Other methods, several endpoints and path
  parameters need another toolset, or one toolset per endpoint.
- The host and credentials come from the connection, so what that connection can reach is the
  real limit. It does not check that the response is trustworthy: text from a server you do
  not control goes to the model.
- Each call runs in a worker thread, one blocking call at a time in the task process, so a
  slow server holds up the other blocking tool calls of that step. That is why it has a
  default ``timeout``; see :ref:`toolset-call-barriers`.

Parameters
----------

``http_conn_id``
    The HTTP connection to call. Templated when the toolset is passed to ``AgentOperator``
    or ``@task.agent``.
``endpoint``
    The path on the connection's host, for example ``"api/v1/status"``. It may carry a fixed
    query string, but none of its parameters may also be a property of ``query_schema``;
    that raises ``ValueError``.
``name``
    The tool's name, a valid Python identifier.
``description``
    What the tool returns, as the model reads it.
``query_schema``
    A JSON Schema ``object`` for the query parameters the model may pass, limited to the subset
    above. Default ``None``: no arguments.
``headers``
    Request headers set by the Dag author. They are not part of the tool schema. See
    :ref:`howto/toolset:http:headers` for what is masked if the server echoes them back.
``max_response_bytes``
    About the most bytes of a response body handed to the model; the note added when it is cut
    comes on top. Default 64 KiB.
``timeout``
    Seconds to wait for the connection, and for each read of the response. Default 30. It wins over the ``timeout`` extra on the
    connection; ``None`` uses the connection's value. Must be positive.
``tool_prefix``
    A prefix for the tool name, needed when the agent has another toolset with the same
    tool name.
``max_retries``
    How many times the model may correct a failed call. Default ``None``, the agent's
    ``retries``. See :ref:`toolset-retry-budget`.

``HttpToolset`` needs the HTTP provider: ``pip install 'apache-airflow-providers-common-ai[http]'``.
Without it, importing the name raises ``AirflowOptionalProviderFeatureException``.
