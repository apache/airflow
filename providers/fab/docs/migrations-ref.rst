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

Reference for Database Migrations
'''''''''''''''''''''''''''''''''

Here's the list of all the Database Migrations that are executed via when you run ``airflow fab-db migrate``.

.. warning::

   Those migration details are mostly used here to make the users aware when and what kind of migrations
   will be executed during migrations between specific FAB provider versions. The intention here is that the
   "DB conscious" users might perform an analysis on the migrations and draw conclusions about the impact
   of the migrations on their Airflow database.

 .. This table is automatically updated by prek hook: ``scripts/ci/prek/migration_reference.py``
 .. All table elements are scraped from migration files
 .. Beginning of auto-generated table

+-------------------------+------------------+---------------+--------------------------------------------------+
| Revision ID             | Revises ID       | Fab Version   | Description                                      |
+=========================+==================+===============+==================================================+
| ``1c043c8da0f3`` (head) | ``20f2f9e27083`` | ``3.12.3``    | Remove permissions withdrawn from default roles. |
+-------------------------+------------------+---------------+--------------------------------------------------+
| ``20f2f9e27083``        | ``02ca36b0235b`` | ``3.12.0``    | Add token_generation to ab_user.                 |
+-------------------------+------------------+---------------+--------------------------------------------------+
| ``02ca36b0235b``        | ``6709f7a774b9`` | ``3.5.0``     | Fix fab db inconsistencies.                      |
+-------------------------+------------------+---------------+--------------------------------------------------+
| ``6709f7a774b9`` (base) | ``None``         | ``1.4.0``     | Create User and Role tables if missing.          |
+-------------------------+------------------+---------------+--------------------------------------------------+

 .. End of auto-generated table

.. spelling:word-list::
    branchpoint
    mergepoint
