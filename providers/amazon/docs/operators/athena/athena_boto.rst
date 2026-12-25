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

=============
Amazon Athena
=============

`Amazon Athena <https://aws.amazon.com/athena/>`__ is an interactive query service
that makes it easy to analyze data in Amazon Simple Storage Service (S3) using
standard SQL.  Athena is serverless, so there is no infrastructure to setup or
manage, and you pay only for the queries you run.  To get started, simply point
to your data in S3, define the schema, and start querying using standard SQL.

Prerequisite Tasks
------------------

.. include:: ../../_partials/prerequisite_tasks.rst

Generic Parameters
------------------

.. include:: ../../_partials/generic_parameters.rst

Operators
---------

.. _howto/operator:AthenaOperator:

Run a query in Amazon Athena
============================

Use the :class:`~airflow.providers.amazon.aws.operators.athena.AthenaOperator`
to run a query in Amazon Athena.

In the following example, we query an existing Athena table and send the results to
an existing Amazon S3 bucket.  For more examples of how to use this operator, please
see the `Sample Dag <https://github.com/apache/airflow/blob/|version|/providers/amazon/tests/system/amazon/aws/example_athena.py>`__.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_athena.py
    :language: python
    :start-after: [START howto_operator_athena]
    :dedent: 4
    :end-before: [END howto_operator_athena]

.. _howto/operator:AthenaOperator:cancel-on-kill:

Stop the query when the task is killed
======================================

By default, the operator stops the Athena query when its ``on_kill()`` callback runs, for
example on an execution timeout. In deferrable mode, the triggerer stops the query when a user
marks the deferred task as failed or success, or clears it; this requires Airflow 3.4 or later,
and the triggerer's AWS credentials need the ``athena:StopQueryExecution`` permission. A timeout
of the deferred task does not stop the query. Set ``cancel_on_kill=False`` to leave the query
running in both modes.

.. _howto/operator:AthenaOperator:managed-query-results:

Run a query in a workgroup that uses managed query results
==========================================================

With `managed query results <https://docs.aws.amazon.com/athena/latest/ug/managed-results.html>`__,
Athena stores the query results for you, keeps them for 24 hours, and returns them through the
Athena API. To run a query in such a workgroup, pass the workgroup and leave ``output_location``
unset:

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_athena_managed_query_results.py
    :language: python
    :start-after: [START howto_operator_athena_managed_query_results]
    :dedent: 4
    :end-before: [END howto_operator_athena_managed_query_results]

Read the results with
:meth:`~airflow.providers.amazon.aws.hooks.athena.AthenaHook.get_query_results` or
:meth:`~airflow.providers.amazon.aws.hooks.athena.AthenaHook.get_query_results_paginator`.
These queries have no S3 output location, so
:meth:`~airflow.providers.amazon.aws.hooks.athena.AthenaHook.get_output_location` returns
``None`` for them.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_athena_managed_query_results.py
    :language: python
    :start-after: [START howto_athena_managed_query_results_read]
    :end-before: [END howto_athena_managed_query_results_read]

Managed query results do not support query result reuse.

.. _howto/operator:AthenaOperator:duckdb-workgroup:

Run a query in a DuckDB workgroup
=================================

In a workgroup whose engine version is
`DuckDB <https://docs.aws.amazon.com/athena/latest/ug/duckdb-workgroups.html>`__,
``AthenaOperator`` and ``AthenaSensor`` need no other settings. Write the query in DuckDB's SQL
dialect. Unless the workgroup sets a query result location, it uses managed query results, so leave
``output_location`` unset as described in the previous section.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_athena_duckdb_workgroup.py
    :language: python
    :start-after: [START howto_operator_athena_duckdb_workgroup]
    :dedent: 4
    :end-before: [END howto_operator_athena_duckdb_workgroup]

:meth:`~airflow.providers.amazon.aws.hooks.athena.AthenaHook.get_query_results` and
:meth:`~airflow.providers.amazon.aws.hooks.athena.AthenaHook.get_query_results_paginator` return
the values as text, as they do for Athena engine version 3, and the column metadata uses DuckDB
type names such as ``INTEGER`` and ``VARCHAR``. To read the values in their native types, see
:ref:`howto/operator:AthenaOperator:arrow-results`.

For DuckDB exports such as ``COPY (SELECT ...) TO 's3://...'``, the operator's OpenLineage
extractor can omit both the source datasets and the S3 destination without reporting an extraction error.
This limitation also applies when you select DuckDB with a per-query engine override.

If the account has no
`Athena service-linked role <https://docs.aws.amazon.com/athena/latest/ug/duckdb-permissions.html#athena-duckdb-permissions-service-linked-role>`__
yet, Athena creates it the first time that someone creates a DuckDB workgroup, switches a workgroup
to DuckDB, or runs a query on DuckDB from an Athena engine version 3 workgroup. That call needs the
``iam:CreateServiceLinkedRole`` permission, unless an administrator has created the role already.

.. _howto/operator:AthenaOperator:engine-version:

Run a query on another engine version
=====================================

A query runs on the engine version of its workgroup. To run a single query on another engine
version, for example on DuckDB from a workgroup that uses Athena engine version 3, set
``engine_version`` to the engine version exactly as the Athena ``ListEngineVersions`` API returns it,
such as ``DuckDB`` or ``Athena engine version 3``. ``AUTO`` is not supported. Athena does not
translate SQL between engines, so write the query in the SQL dialect of that engine. Leave
``engine_version`` unset to use the workgroup's engine, including when the workgroup enforces
its settings. A blank value raises an error before query submission. For the cases that Athena
rejects, see
`Override the engine for a single query <https://docs.aws.amazon.com/athena/latest/ug/duckdb-engine-override.html>`__.

.. note::
    Setting ``engine_version`` requires the worker's loaded Athena model to define
    ``EngineVersion`` for ``StartQueryExecution``. The model bundled with ``botocore`` first
    included this field in version 1.44.17. The example sets ``deferrable=False`` so it
    can run with ``boto3==1.44.17`` and ``botocore==1.44.17`` without ``aiobotocore``.

    The worker submits the query through boto3 in both modes. In deferrable mode the triggerer
    uses ``aiobotocore`` to poll ``GetQueryExecution``. Each ``aiobotocore`` release supports a
    narrow range of ``botocore`` versions. To use engine overrides or Arrow reads with the SDK's
    bundled model in an environment with the ``aiobotocore`` extra, use a release that allows
    ``botocore>=1.44.17``. Check its dependency range before upgrading botocore.
    If the loaded Athena model lacks engine overrides, leave ``engine_version`` unset and
    configure the engine on the workgroup as in :ref:`howto/operator:AthenaOperator:duckdb-workgroup`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_athena_engine_version.py
    :language: python
    :start-after: [START howto_operator_athena_engine_version]
    :dedent: 4
    :end-before: [END howto_operator_athena_engine_version]

For the IAM permission that the first DuckDB query in an account can need, see
:ref:`howto/operator:AthenaOperator:duckdb-workgroup`.

.. _howto/operator:AthenaOperator:arrow-results:

Read query results as Apache Arrow
==================================

For a query that runs on DuckDB in a workgroup that uses managed query results, Athena can return
the results as an Apache Arrow stream, with every column in its native type instead of as text. For
details, see
`Read query results <https://docs.aws.amazon.com/athena/latest/ug/duckdb-query-results-read.html>`__.
:meth:`~airflow.providers.amazon.aws.hooks.athena.AthenaHook.get_query_results_arrow` reads the whole
result into a ``pyarrow.Table``:

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_athena_engine_version.py
    :language: python
    :start-after: [START howto_athena_read_query_results_arrow]
    :end-before: [END howto_athena_read_query_results_arrow]

For a result that may not fit in memory, use
:meth:`~airflow.providers.amazon.aws.hooks.athena.AthenaHook.get_query_results_arrow_reader`, which
opens a ``pyarrow.RecordBatchReader`` in a ``with`` block. Read one batch at a time inside the block.
Exiting the block closes the response, including if you stop reading early.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_athena_engine_version.py
    :language: python
    :start-after: [START howto_athena_read_query_results_arrow_reader]
    :end-before: [END howto_athena_read_query_results_arrow_reader]

While reading results, botocore can raise ``IncompleteReadError`` if the response is shorter
than its ``Content-Length``. A response that ends inside a record batch can raise ``OSError``
from PyArrow. If the response has no ``Content-Length`` and ends between complete batches,
PyArrow treats EOF as a valid end of stream because the Arrow IPC end marker is optional.
A truncated response can therefore yield a partial result in this case.

If the query is not in the ``SUCCEEDED`` state, both methods raise an ``AthenaQueryNotSucceededError``
from ``airflow.providers.amazon.aws.exceptions``, a ``RuntimeError`` subclass. Its message names the
query execution ID, the state and, for a failed or cancelled query, the reason Athena gives for it. Its
``query_execution_id``, ``state`` and ``reason`` attributes hold the same values, so a caller can tell a
query that is still ``QUEUED`` or ``RUNNING`` from one that failed.
For a succeeded query whose results Athena can't
return as Apache Arrow, such as a query that ran on Athena engine version 3 or in a workgroup that
stores its results in your own S3 bucket, Athena rejects the call with a
``botocore.exceptions.ClientError``. If Athena returns results that are not an Arrow stream, both
methods raise ``ValueError``. Read the results of these queries with ``get_query_results``. Both
methods need ``pyarrow``, which the ``parquet`` extra of this provider installs, a loaded Athena
model with ``GetQueryResultStream``, first bundled with ``botocore`` 1.44.17,
the ``athena:GetQueryResultStream`` permission, and the
``athena:GetQueryExecution`` permission, because they check the state of the query first. The
SDK compatibility note for :ref:`howto/operator:AthenaOperator:engine-version` also applies to
Arrow reads. If the loaded model lacks ``GetQueryResultStream``, read results with ``get_query_results``.

Some DuckDB types arrive as Apache Arrow canonical extension types. For example, ``BOOLEAN`` columns
arrive as ``arrow.bool8``, which ``pyarrow`` 18.0.0 and later read as booleans, and earlier versions
read as ``int8`` values of 0 and 1. For the other types, see the AWS page above.

Sensors
-------

.. _howto/sensor:AthenaSensor:

Wait on Amazon Athena query results
===================================

Use the :class:`~airflow.providers.amazon.aws.sensors.athena.AthenaSensor`
to wait for the results of a query in Amazon Athena.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_athena.py
    :language: python
    :start-after: [START howto_sensor_athena]
    :dedent: 4
    :end-before: [END howto_sensor_athena]


Reference
---------

* `AWS boto3 library documentation for Athena <https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/athena.html>`__
