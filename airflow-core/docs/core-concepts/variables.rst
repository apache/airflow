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

Variables
=========

Variables are Airflow's runtime configuration concept - a general key/value store that is global and can be queried from your tasks, and easily set via Airflow's user interface, or bulk-uploaded as a JSON file.

To use them, just import and call ``get`` on the Variable model::

    from airflow.sdk import Variable

    # Normal call style
    foo = Variable.get("foo")

    # Auto-deserializes a JSON value
    bar = Variable.get("bar", deserialize_json=True)

    # Returns the value of default (None) if the variable is not set
    baz = Variable.get("baz", default=None)

You can also access variables through the Task Context using
:func:`~airflow.sdk.get_current_context`:

.. code-block:: python

    from airflow.sdk import get_current_context


    def my_task():
        context = get_current_context()
        var = context["var"]
        my_variable = var["value"].get("my_variable_name")
        return my_variable

The ``context["var"]`` dictionary provides two ways to access variables:

- ``var["value"]``: returns the variable as a raw string value.
- ``var["json"]``:  returns the variable as a JSON value. This is useful when the variable stores a dictionary, list, or other structured data.

You can also use them from :ref:`templates <concepts:jinja-templating>`::

    # Raw value
    echo {{ var.value.<variable_name> }}

    # Auto-deserialize JSON value
    echo {{ var.json.<variable_name> }}

Variables are **global** unless created for a specific :ref:`Airflow Team <multi-team-variables>` (if your environment is configured to use Multi-Team). Global Variables should only be used for overall configuration that covers the entire installation. Team based Variables should be used for overall configuration related to one specific Team. To pass data from one Task/Operator to another, you should use :doc:`xcoms` instead.

We also recommend that you try to keep most of your settings and configuration in your Dag files, so it can be versioned using source control; Variables are really only for values that are truly runtime-dependent.

For more information on setting and managing variables, see :doc:`/howto/variable`.

Finding unused Variables
------------------------

The Variables list shows when each database-stored Variable was last modified (``updated_at``) and last used (``used_at``). A Variable counts as used when a task, a Dag file or the scheduler resolves it through the secrets backend chain. Viewing or editing it in the UI or API does not count.

``used_at`` is refreshed at most once a day. Variables that exist when Airflow is upgraded start with ``used_at`` set to the upgrade time, so a Variable is only shown as unused for a given period once Airflow has been tracking it for that long. Wait longer than your longest Dag schedule before deleting a Variable because it looks unused. A Variable that an environment variable or another secrets backend overrides is never read from the database and keeps an old ``used_at``.
