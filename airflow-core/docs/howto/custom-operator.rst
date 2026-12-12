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

.. _custom_operator:

Creating a custom Operator
==========================


Airflow allows you to create new operators to suit the requirements of you or your team.
This extensibility is one of the many features which make Apache Airflow powerful.

You can create your own custom operator by inheriting from the public SDK base class :class:`~airflow.sdk.BaseOperator`.

There are two methods that you need to override in your custom operator:

* ``__init__``: Define the parameters required for the operator. You only need to specify the arguments specific to your operator.
  You can specify the ``default_args`` in the Dag file. See :ref:`Default args <concepts-default-arguments>` for more details.

* ``execute()``: The code to execute when the runner calls the operator. The method contains the
  Airflow context as a parameter that can be used to read config values.

.. note::

    When implementing custom operators, do not make any expensive operations in the ``__init__`` method. The operators
    will be instantiated once per scheduler cycle per task using them, and making database calls can significantly slow
    down scheduling and waste resources.

Let's implement an example ``HelloOperator`` in a new file ``hello_operator.py``:

.. code-block:: python

        from airflow.sdk import BaseOperator


        class HelloOperator(BaseOperator):
            def __init__(self, name: str, **kwargs) -> None:
                super().__init__(**kwargs)
                self.name = name

            def execute(self, context):
                message = f"Hello {self.name}"
                print(message)
                return message

.. note::

    For imports to work, you should place the file in a directory that
    is present in the :envvar:`PYTHONPATH` env. Airflow adds ``dags/``, ``plugins/``, and ``config/`` directories
    in the Airflow home to :envvar:`PYTHONPATH` by default. e.g., In our example,
    the file is placed in the ``custom_operator/`` directory.
    See :doc:`/administration-and-deployment/modules_management` for details on how Python and Airflow manage modules.

You can now use the derived custom operator as follows:

.. code-block:: python

    from custom_operator.hello_operator import HelloOperator

    with dag:
        hello_task = HelloOperator(task_id="sample-task", name="foo_bar")

As mentioned above, you can use your ``plugins`` folder for storing your custom operators.
If you have the file ``hello_operator.py`` within the ``plugins`` folder, you can import the operator as follows:

.. code-block:: python

    from hello_operator import HelloOperator

If an operator communicates with an external service (API, database, etc) it's a good idea
to implement the communication layer using a :ref:`custom-operator/hook`. In this way the implemented logic
can be reused by other users in different operators. Such approach provides better decoupling and
utilization of added integration than using ``CustomServiceBaseOperator`` for each external service.

Other consideration is the temporary state. If an operation requires an in-memory state (for example
a job id that should be used in ``on_kill`` method to cancel a request) then the state should be kept
in the operator not in a hook. In this way the service hook can be completely state-less and whole
logic of an operation is in one place - in the operator.

.. _custom-operator/hook:

Hooks
-----
Hooks act as an interface to communicate with the external shared resources in a Dag.
For example, multiple tasks in a Dag can require access to a MySQL database. Instead of
creating a connection per task, you can retrieve a connection from the hook and utilize it.
Hook also helps to avoid storing connection auth parameters in a Dag.
See :doc:`connection` for how to create and manage connections and :doc:`apache-airflow-providers:index` for
details of how to add your custom connection types via providers.

Let's extend our previous example to fetch name from MySQL:

.. code-block:: python

    class HelloDBOperator(BaseOperator):
        def __init__(self, name: str, mysql_conn_id: str, database: str, **kwargs) -> None:
            super().__init__(**kwargs)
            self.name = name
            self.mysql_conn_id = mysql_conn_id
            self.database = database

        def execute(self, context):
            hook = MySqlHook(mysql_conn_id=self.mysql_conn_id, schema=self.database)
            sql = "select name from user"
            result = hook.get_first(sql)
            message = f"Hello {result['name']}"
            print(message)
            return message

When the operator invokes the query on the hook object, a new connection gets created if it doesn't exist.
The hook retrieves the auth parameters such as username and password from Airflow
backend and passes the params to the :py:func:`airflow.hooks.base.BaseHook.get_connection`.
You should create hook only in the ``execute`` method or any method which is called from ``execute``.
The constructor gets called whenever Airflow parses a Dag which happens frequently. And instantiating a hook
there will result in many unnecessary database connections.
The ``execute`` gets called only during a Dag run.


User interface
--------------
Airflow also allows the developer to control how the operator shows up in the Dag graph view.
Override ``ui_color`` to change the node's fill color and ``ui_fgcolor`` to change its label color.
Each accepts a raw color (a hex code or a CSS color name) or a `Chakra <https://www.chakra-ui.com/docs/theming/colors>`__
theme token: a palette token such as ``blue.500``, or a **semantic token** such as ``brand.solid``
that is defined in the UI theme and adapts to light and dark mode. Theme tokens -- including any
added through a custom UI theme -- resolve through a theme-controlled CSS variable, so they stay
legible across color modes.
Override ``custom_operator_name`` to change the displayed name to something other than the classname.

.. code-block:: python

        class HelloOperator(BaseOperator):
            ui_color = "blue.500"  # a Chakra palette token
            ui_fgcolor = "brand.contrast"  # a semantic token that adapts to light and dark mode
            custom_operator_name = "Howdy"
            # ...

.. _custom-operator/template-fields:

Templating
----------
You can use :ref:`Jinja templates <concepts:jinja-templating>` to parameterize your operator.
Airflow considers the field names present in ``template_fields``  for templating while rendering
the operator.

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields: Sequence[str] = ("name",)

            def __init__(self, name: str, world: str, **kwargs) -> None:
                super().__init__(**kwargs)
                self.name = name
                self.world = world

            def execute(self, context):
                message = f"Hello {self.world} it's {self.name}!"
                print(message)
                return message

You can use the template as follows:

.. code-block:: python

        with dag:
            hello_task = HelloOperator(
                task_id="task_id_1",
                name="{{ task_instance.task_id }}",
                world="Earth",
            )

In this example, Jinja looks for the ``name`` parameter and substitutes ``{{ task_instance.task_id }}`` with
``task_id_1``.

If you also need to receive XCom references (such as ``some_task.output``) in fields that are not
promoted into ``template_fields``, declare them on the ``template_fields_extra`` class attribute:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields: Sequence[str] = ("name",)
            template_fields_extra: tuple[str, ...] = ("world",)

Fields listed in ``template_fields_extra`` are rendered with Jinja and treated as XCom-argument-capable
in the same way as ``template_fields``. Existing fields already named in ``template_fields`` do not need
to be repeated.

Declare ``template_fields_extra`` as a ``tuple`` (or other :class:`~collections.abc.Sequence`) so the
declaration order is preserved. ``frozenset`` and ``set`` are not supported: their iteration order
is process-dependent (string hashes are randomized per process), which would otherwise flip the
order of ``template_fields`` and the rendered-template UI between processes.


The parameter can also contain a file name, for example, a bash script or a SQL file. You need to add
the extension of your file in ``template_ext``. If a ``template_field`` contains a string ending with
the extension mentioned in ``template_ext``, Jinja reads the content of the file and replace the templates
with actual value. Note that Jinja substitutes the operator attributes and not the args.

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields: Sequence[str] = ("guest_name",)
            template_ext = ".sql"

            def __init__(self, name: str, **kwargs) -> None:
                super().__init__(**kwargs)
                self.guest_name = name

In the example, the ``template_fields`` should be ``['guest_name']`` and not  ``['name']``

Additionally you may provide ``template_fields_renderers`` a dictionary which defines in what style the value
from template field renders in Web UI. For example:

.. code-block:: python

        class MyRequestOperator(BaseOperator):
            template_fields: Sequence[str] = ("request_body",)
            template_fields_renderers = {"request_body": "json"}

            def __init__(self, request_body: str, **kwargs) -> None:
                super().__init__(**kwargs)
                self.request_body = request_body

In the situation where ``template_field`` is itself a dictionary, it is also possible to specify a
dot-separated key path to extract and render individual elements appropriately.  For example:

.. code-block:: python

        class MyConfigOperator(BaseOperator):
            template_fields: Sequence[str] = ("configuration",)
            template_fields_renderers = {
                "configuration": "json",
                "configuration.query.sql": "sql",
            }

            def __init__(self, configuration: dict, **kwargs) -> None:
                super().__init__(**kwargs)
                self.configuration = configuration

Then using this template as follows:

.. code-block:: python

        with dag:
            config_task = MyConfigOperator(
                task_id="task_id_1",
                configuration={"query": {"job_id": "123", "sql": "select * from my_table"}},
            )

This will result in the UI rendering ``configuration`` as json in addition to the value contained in the
configuration at ``query.sql`` to be rendered with the SQL lexer.

.. image:: ../img/template_field_renderer_path.png

Currently available lexers:

  - bash
  - bash_command
  - doc
  - doc_json
  - doc_md
  - doc_rst
  - doc_yaml
  - doc_md
  - hql
  - html
  - jinja
  - json
  - md
  - mysql
  - postgresql
  - powershell
  - py
  - python_callable
  - rst
  - sql
  - tsql
  - yaml

If you use a non-existing lexer then the value of the template field will be rendered as a pretty-printed object.

Limitations
^^^^^^^^^^^
To prevent misuse, the following limitations must be observed when defining and assigning templated fields in the
operator's constructor (when such exists, otherwise - see below):

1. Templated fields' corresponding parameters passed into the constructor must be named exactly
as the fields. The following example is invalid, as the parameter passed into the constructor is not the same as the
templated field:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields = "foo"

            def __init__(self, foo_id) -> None:  # should be def __init__(self, foo) -> None
                self.foo = foo_id  # should be self.foo = foo

2. Templated fields' instance members must be assigned with their corresponding parameter from the constructor,
either by a direct assignment or by calling the parent's constructor (in which these fields are
defined as ``template_fields``) with explicit an assignment of the parameter.
The following example is invalid, as the instance member ``self.foo`` is not assigned at all, despite being a
templated field:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields = ("foo", "bar")

            def __init__(self, foo, bar) -> None:
                self.bar = bar


The following example is also invalid, as the instance member ``self.foo`` of ``MyHelloOperator`` is initialized
implicitly as part of the ``kwargs`` passed to its parent constructor:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields = "foo"

            def __init__(self, foo) -> None:
                self.foo = foo


        class MyHelloOperator(HelloOperator):
            template_fields = ("foo", "bar")

            def __init__(self, bar, **kwargs) -> None:  # should be def __init__(self, foo, bar, **kwargs)
                super().__init__(**kwargs)  # should be super().__init__(foo=foo, **kwargs)
                self.bar = bar

3. Applying actions on the parameter during the assignment in the constructor is not allowed.
Any action on the value should be applied in the ``execute()`` method.
Therefore, the following example is invalid:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields = "foo"

            def __init__(self, foo) -> None:
                self.foo = foo.lower()  # assignment should be only self.foo = foo

4. Checking whether an argument was *passed* is allowed in the constructor — ``execute()`` cannot
tell a supplied field from a missing one, because a field can be ``None`` after rendering. Write it
as ``is None`` / ``is not None``, never as a truthiness test. Anything that inspects the *value*
still belongs in ``execute()``:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields = ("foo", "bar")

            def __init__(self, foo=None, bar=None) -> None:
                if foo is None and bar is None:  # allowed: asks what was passed
                    raise ValueError("Either 'foo' or 'bar' must be provided")
                self.foo = foo
                self.bar = bar

5. Operators that support ``start_from_trigger`` may copy a templated field verbatim into
``start_trigger_args.trigger_kwargs`` under the field's own name. The scheduler sends the task straight to
the triggerer, which renders those entries itself, and ``execute()`` never runs. The key has to match the
field name and be an attribute of the trigger; nothing else in ``StartTriggerArgs`` is rendered, so a
transformed value, or a key that is not a template field, is still invalid. Storing one field's value
under another template field's key is rendered, under that key, but is invalid too — the entry no
longer holds the field its key names:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields = ("foo",)
            start_trigger_args = StartTriggerArgs(
                trigger_cls="my_package.triggers.HelloTrigger",
                trigger_kwargs={},
                next_method="execute_complete",
            )

            def __init__(self, foo, start_from_trigger=False) -> None:
                self.foo = foo
                self.start_from_trigger = start_from_trigger
                if start_from_trigger:
                    self.start_trigger_args = dataclasses.replace(
                        self.start_trigger_args,
                        trigger_kwargs={"foo": self.foo},  # allowed: verbatim copy under the field's name
                    )

When an operator inherits from a base operator and does not have a constructor defined on its own, the limitations above
do not apply. However, the templated fields must be set properly in the parent according to those limitations.

Thus, the following example is valid:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields = "foo"

            def __init__(self, foo) -> None:
                self.foo = foo


        class MyHelloOperator(HelloOperator):
            template_fields = "foo"

The limitations above are enforced by a prek hook named 'validate-operators-init'.

Connection ids are template fields too. Every ``*conn_id`` argument an operator, sensor or notifier
accepts must be listed in its ``template_fields``, so users can pass ``conn_id="{{ params.conn_id }}"``.
Because ``template_fields`` is a plain class attribute, a subclass that redefines it must spread the
parent's fields (``template_fields = (*ParentOperator.template_fields, "extra")``) or the parent's
connection ids stop being rendered. This is enforced for providers by a prek hook named
'check-conn-id-templated'.

Add template fields with subclassing
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
A common use case for creating a custom operator is for simply augmenting existing ``template_fields``.
There might be a situation is which an operator you wish to use doesn't define certain parameters as
templated, but you'd like to be able to dynamically pass an argument as a Jinja expression. This can easily be
achieved with a quick subclassing of the existing operator.

Let's assume you want to use the ``HelloOperator`` defined earlier:

.. code-block:: python

        class HelloOperator(BaseOperator):
            template_fields: Sequence[str] = ("name",)

            def __init__(self, name: str, world: str, **kwargs) -> None:
                super().__init__(**kwargs)
                self.name = name
                self.world = world

            def execute(self, context):
                message = f"Hello {self.world} it's {self.name}!"
                print(message)
                return message

However, you'd like to dynamically parameterize ``world`` arguments. Because the ``template_fields`` property
is guaranteed to be a ``Sequence[str]`` type (i.e. a list or tuple of strings), you can subclass the
``HelloOperator`` to modify the ``template_fields`` as desired easily.

.. code-block:: python

    class MyHelloOperator(HelloOperator):
        template_fields: Sequence[str] = (*HelloOperator.template_fields, "world")

Now you can use ``MyHelloOperator`` like this:

.. code-block:: python

    with dag:
        hello_task = MyHelloOperator(
            task_id="task_id_1",
            name="{{ task_instance.task_id }}",
            world="{{ var.value.my_world }}",
        )

In this example, the ``world`` argument will be dynamically set to the value of an Airflow Variable named
"my_world" via a Jinja expression.


Define an operator extra link
------------------------------

For your operator, you can :doc:`Define an extra link <define-extra-link>` that can
redirect users to external systems. For example, you can add a link that redirects
the user to the operator's manual.

Sensors
-------
Airflow provides a primitive for a special kind of operator, whose purpose is to
poll some state (e.g. presence of a file) on a regular interval until a
success criteria is met.

You can create any sensor your want by extending the :class:`airflow.sensors.base.BaseSensorOperator`
defining a ``poke`` method to poll your external state and evaluate the success criteria.

Sensors have a powerful feature called ``'reschedule'`` mode which allows the sensor to
task to be rescheduled, rather than blocking a worker slot between pokes.
This is useful when you can tolerate a longer poll interval and expect to be
polling for a long time.

Reschedule mode comes with a caveat that your sensor cannot maintain internal state
between rescheduled executions. In this case you should decorate your sensor with
:meth:`airflow.sensors.base.poke_mode_only`. This will let users know
that your sensor is not suitable for use with reschedule mode.

An example of a sensor that keeps internal state and cannot be used with reschedule mode
is :class:`airflow.providers.google.cloud.sensors.gcs.GCSUploadSessionCompleteSensor`.
It polls the number of objects at a prefix (this number is the internal state of the sensor)
and succeeds when there has been a certain amount of time passed without the number of objects changing.

Testing your operator
---------------------

Instantiate your operator and call ``execute()`` — or ``poke()`` for a sensor — with the context
keys your code reads. This needs no Dag, no Dag run and no metadata database:

.. code-block:: python

    def test_hello_operator():
        op = HelloOperator(task_id="hello", name="Bob")

        assert op.execute(context={}) == "Hello Bob"

Use ``op.render_template_fields(context)`` if you need to assert on rendered
:ref:`template fields <custom-operator/template-fields>`.

Reach for :ref:`dag.test() <concepts:debugging>` only when you want to exercise a whole Dag run,
which is an integration test: it requires a metadata database and a Dag defined in a file that
Airflow can serialize. See :ref:`Unit tests <best_practices:unit_tests>` for the full set of
patterns, including deferrable operators.
