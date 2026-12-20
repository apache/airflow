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

Hugging Face connection
=======================

The hook uses the Airflow connection type ``huggingface`` and defaults to
connection ID ``huggingface_default``. Put the Hub access token in the password
field, labeled **Access token** in the connection form. Host, schema, port,
and login are hidden. Extra fields are not used for authentication.

The hook creates a cached ``HfApi`` client and uses it for Hub metadata,
publication lookup, and ``whoami()`` connection testing. A successful
connection test confirms that the token authenticates; it does not check
access to a particular dataset or repository.

The hook resolves credentials in this order:

#. The Airflow connection password, when it is set.
#. The ``HF_TOKEN`` environment variable.
#. The ``HF_HUB_TOKEN`` environment variable.

This applies when the connection exists without a password and when the
default connection is absent. An explicitly named non-default connection that
cannot be resolved raises Airflow's connection-not-found exception. If no
explicit token is found, the hook passes ``token=None`` to ``HfApi``; the Hub
SDK may use its cached worker login, or make public requests anonymously.

Set ``HF_TOKEN`` or ``HF_HUB_TOKEN`` in the task environment when the Airflow
connection is unavailable to the task runtime. The connection password takes
precedence over both environment variables.

Public dataset loads can use anonymous access, but passing a token can provide
better rate limits on the Hugging Face Hub. Private or gated reads need a token
with read permission. Publishing needs write permission to the target
repository. Prefer separate least-privilege tokens and store them in an Airflow
secrets backend or encrypted connection. Do not put tokens in DAG code or
operator parameters. The provider does not log token values; Airflow masks the
connection password in its normal logging paths.
