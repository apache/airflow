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

.. _howto/connection:datalab:

Datalab Connection
==================

The `Datalab <https://www.datalab.to/>`__ connection type holds a Datalab API key and,
optionally, the API host, a request timeout and whether to upload documents before submitting
them.
:class:`~airflow.providers.datalab.hooks.datalab.DatalabHook` turns it into a client of the
`Datalab Python SDK <https://github.com/datalab-to/sdk>`__.

Default Connection IDs
----------------------

The Datalab hook points to the ``datalab_default`` connection by default.

Configuring the Connection
--------------------------

API Key (password)
    Your Datalab API key. Required. Create one at https://www.datalab.to/app/keys.

Base URL (host, optional)
    The Datalab API host. Defaults to ``https://www.datalab.to``. A host without a scheme
    gets ``https://``. Set the host only: the SDK adds the ``/api/v1`` path itself, so a Base
    URL that ends in ``/api/v1`` is rejected.

Extra (optional)
    A JSON dictionary. Only these keys are read; any other key is ignored:

    * ``timeout``: timeout in seconds for each request to the Datalab API, including the
      download of a result. A whole number, 1 or more. Defaults to 300.
    * ``direct_upload``: ``true`` to upload ``file_path`` documents to Datalab storage before
      submitting them. Teams with a data residency region, such as the EU, need it: the API
      refuses their documents sent with the request. Defaults to ``false``. See
      :ref:`Data residency <howto/operator:datalab-data-residency>`.

Credentials on the worker are never used
----------------------------------------

On its own, the Datalab SDK falls back to the ``DATALAB_API_KEY`` and ``DATALAB_HOST``
environment variables, and then to a key that ``datalab login`` saved in
``~/.config/datalab/config.json``. The hook always passes the connection's API key and host to
the SDK instead, so a task never runs under credentials that happen to be on the worker, and a
connection without an API key raises an error instead of falling back to them.

Examples
--------

Environment variable, JSON form:

.. code-block:: bash

    export AIRFLOW_CONN_DATALAB_DEFAULT='{"conn_type": "datalab", "password": "<api key>", "extra": {"timeout": 600}}'

URI form:

.. code-block:: bash

    export AIRFLOW_CONN_DATALAB_DEFAULT='datalab://:<api key>@?timeout=600'

A team with a data residency region:

.. code-block:: bash

    export AIRFLOW_CONN_DATALAB_DEFAULT='{"conn_type": "datalab", "password": "<api key>", "extra": {"direct_upload": true}}'
