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

.. _howto/decorator:pyspark_submit:

PySpark Submit Decorator
========================

The ``@task.pyspark_submit`` decorator submits the decorated function as a PySpark application
with ``spark-submit``, through
:class:`~airflow.providers.apache.spark.operators.spark_submit.SparkSubmitOperator`. When the
task runs, the function is written to a temporary Python script, and that script is the
application that ``spark-submit`` runs.

Use it instead of ``@task.pyspark`` when the job has to run on the cluster, for example in YARN
or Kubernetes cluster deploy mode, rather than in the Airflow worker or through Spark Connect.
Moving a ``@task.pyspark`` function to the cluster is a change of decorator name and
``spark-submit`` options.

Parameters
----------

The decorator accepts the parameters of
:class:`~airflow.providers.apache.spark.operators.spark_submit.SparkSubmitOperator`, such as
``conn_id``, ``conf``, ``deploy_mode``, ``executor_memory`` and ``num_executors``, except:

application, application_args
    The decorated function is the application, and its arguments are the arguments you pass
    when you call it. Passing either parameter raises ``ValueError``.
multiple_outputs
    Not supported, see :ref:`howto/decorator:pyspark_submit:limitations`. Setting it to ``True``
    raises ``ValueError``.

The function is injected with ``spark`` (a ``SparkSession``) and ``sc`` (its
``SparkContext``) when it declares parameters with those names. Don't pass them when you call
the function, and pass the arguments after them by keyword; a value that would bind to ``spark``
or ``sc`` raises ``ValueError``.

Example
-------

.. exampleinclude:: /../tests/system/apache/spark/example_pyspark_submit.py
    :language: python
    :dedent: 4
    :start-after: [START task_pyspark_submit]
    :end-before: [END task_pyspark_submit]

.. _howto/decorator:pyspark_submit:limitations:

How the function runs
---------------------

The script runs where Spark runs the driver, which may be a cluster node without Airflow
installed, so:

* The return value is not pushed to XCom. Write results to storage that the next task reads.
* The arguments are written into the script as JSON, after templates are rendered, so they
  must be JSON serializable (strings, numbers, booleans, ``None``, lists and dicts). Other
  values raise ``TypeError`` when the task runs, before anything is submitted.
* The Airflow context is not available. A function parameter named after a context key, such as
  ``ds``, must be passed explicitly, for example ``my_job(ds="{{ ds }}")``; leaving it out raises
  ``ValueError``.
* Only the function's source is written to the script. Import modules inside the function, and
  make sure the driver's Python has every package the function uses.

Where the script is read
^^^^^^^^^^^^^^^^^^^^^^^^

The script is a local file on the Airflow worker, and it is deleted when ``spark-submit``
returns. In client deploy mode and in YARN cluster mode, ``spark-submit`` reads or uploads it
from there. In Kubernetes cluster mode, Spark uploads local files only when
``spark.kubernetes.file.upload.path`` is set in ``conf`` or in the connection. Spark standalone
clusters do not support cluster deploy mode for Python applications.
