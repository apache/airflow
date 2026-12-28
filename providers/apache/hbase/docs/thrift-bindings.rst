.. Licensed to the Apache Software Foundation (ASF) under one
   or more contributor license agreements.  See the NOTICE file
   distributed with this work for additional information
   regarding copyright ownership.  The ASF licenses this file
   to you under the Apache License, Version 2.0 (the
   "License"); you may not use this file except in compliance
   with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing,
   software distributed under the License is distributed on an
   "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
   KIND, either express or implied.  See the License for the
   specific language governing permissions and limitations
   under the License.

Regenerating Thrift2 bindings
============================

The bindings in ``src/airflow/providers/apache/hbase/hbase_thrift2_generated`` are
generated from the `HBase 2.6.7 IDL
<https://github.com/apache/hbase/blob/rel/2.6.7/hbase-thrift/src/main/resources/org/apache/hadoop/hbase/thrift2/hbase.thrift>`_
using the Apache Thrift **0.16.0 compiler**. Do not edit the generated files manually.

With the Thrift 0.16.0 compiler on ``PATH``, run from the Airflow repository root:

.. code-block:: bash

   python3 providers/apache/hbase/scripts/generate_thrift.py

Use ``--thrift /path/to/thrift`` to specify a compiler outside ``PATH``.
The script checks the compiler version, downloads the pinned IDL, verifies its
SHA-256 checksum, and replaces the four generated Python modules. It does not
install or change the Python Thrift runtime.

The exact generation command, run in a temporary directory containing the
downloaded ``hbase.thrift``, is:

.. code-block:: bash

   thrift --gen py -out . hbase.thrift

The resulting ``hbase/*.py`` files are copied to the provider's
``hbase_thrift2_generated`` package without manual modifications.
The IDL SHA-256 is
``dca9d297ba48b4325f1cb6eee055be31c97963ce76c76c5f464912c5f41848a0``

Runtime compatibility
---------------------

The compiler and Python runtime are separate dependencies. The minimum runtime
is ``0.13.0`` (the dependency is ``thrift>=0.13.0``). Unit and integration tests passed in Docker with
Thrift runtimes 0.13.0, 0.14.2, 0.15.0, 0.16.0, 0.20.0, 0.21.0, 0.22.0, 0.23.0, 0.24.0, 0.25.0
