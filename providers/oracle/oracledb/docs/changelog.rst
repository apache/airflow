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

``apache-airflow-providers-oracle-oracledb``


Changelog
---------

4.8.0
.....

This is the first release of ``apache-airflow-providers-oracle-oracledb``. It contains the code of
``apache-airflow-providers-oracle`` 4.7.1, which is now deprecated, and continues its version numbers. For earlier
changes, see the `changelog of the old provider
<https://airflow.apache.org/docs/apache-airflow-providers-oracle/stable/changelog.html>`__.

The code works as before, and the ``oracle`` connection type and the ``oracle_default`` connection did not change.
Only the import paths did:

=======================================================  ================================================================
Old import path                                          New import path
=======================================================  ================================================================
``airflow.providers.oracle.assets.oracle``               ``airflow.providers.oracle.oracledb.assets.oracle``
``airflow.providers.oracle.hooks.handlers``              ``airflow.providers.oracle.oracledb.hooks.handlers``
``airflow.providers.oracle.hooks.oracle``                ``airflow.providers.oracle.oracledb.hooks.oracle``
``airflow.providers.oracle.operators.oracle``            ``airflow.providers.oracle.oracledb.operators.oracle``
``airflow.providers.oracle.transfers.oracle_to_oracle``  ``airflow.providers.oracle.oracledb.transfers.oracle_to_oracle``
=======================================================  ================================================================

To migrate:

* Replace ``apache-airflow-providers-oracle`` with ``apache-airflow-providers-oracle-oracledb`` in your
  requirements.
* Update the import paths in your Dags and plugins according to the table above.

The old import paths keep working, with a deprecation warning, as long as
``apache-airflow-providers-oracle`` 4.8.0 or later is installed. Do not combine this provider with an older
version of ``apache-airflow-providers-oracle``: both would then register the ``oracle`` connection type.

The deprecated ``oracle`` extra in Google provider 23.3.0 installs the compatibility package
(#80152). The next Microsoft Azure provider release will do the same (#80153). Use the
``oracle.oracledb`` extra once you have updated your imports.

.. note::
  The ``all`` extra of ``apache-airflow`` now installs only this provider. In a new environment created
  with this extra, the old import paths raise ``ModuleNotFoundError``. Update your import paths or install
  ``apache-airflow-providers-oracle>=4.8.0`` to keep the old ones working for now.
