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

Regular development tasks
=========================

The regular Breeze development tasks are available as top-level commands. Those tasks are most often
used during the development, that's why they are available without any sub-command. More advanced
commands are separated to sub-commands.

**The outline for this document in GitHub is available at top-right corner button (with 3-dots and 3 lines).**

Entering Breeze shell
---------------------

This is the most often used feature of breeze. It simply allows to enter the shell inside the Breeze
development environment (inside the Breeze container).

You can use additional ``breeze`` flags to choose your environment. You can specify a Python
version to use, and backend (the meta-data database). Thanks to that, with Breeze, you can recreate the same
environments as we have in matrix builds in the CI. See next chapter for backend selection.

For example, you can choose to run Python 3.11 tests with MySQL as backend and with mysql version 8
as follows:

.. code-block:: bash

    breeze --python 3.11 --backend mysql --mysql-version 8.0

.. note:: Note for Windows WSL2 users

   You may find error messages:

.. code-block:: bash

    Current context is now "..."
    protocol not available
    Error 1 returned

If autodetection picked a stale Docker Desktop context, point Breeze at a working socket
with ``--docker-host`` (or set ``DOCKER_HOST``), or force a known context / Buildx builder
with ``--builder``. For example:

.. code-block:: bash

    breeze --docker-host unix://$HOME/.colima/default/docker.sock --python 3.11 --backend mysql --mysql-version 8.0
    # or:
    breeze --builder=default --python 3.11 --backend mysql --mysql-version 8.0

Running Breeze behind a restricted Docker daemon
------------------------------------------------

An agent sandbox can put a policy-enforcing proxy in front of the Docker daemon. The Apache Magpie
container gateway is one: it refuses added capabilities, bind mounts from outside the checkout, the
Docker socket itself, volumes that it did not create, and writable mounts of agent configuration.
Breeze detects that gateway from ``DOCKER_HOST`` and then leaves out:

* the ``SYS_PTRACE`` capability and the ``/dev/urandom`` mount (``host-access.yml``),
* the Docker socket, so Docker cannot be used from inside the container,
* the main git directory of a worktree, so ``git`` does not work inside the container there,
* the shared ``mypy`` and ``__pycache__`` cache volumes.

It also mounts ``.github`` read-only. Set ``BREEZE_RESTRICTED_DOCKER`` to ``true`` or ``false`` to
override the detection. Building the CI image does not work through the gateway, which refuses
BuildKit sessions: build the image from a terminal that reaches the daemon directly.

The choices you make are persisted in the ``./.build/`` cache directory so that next time when you use the
``breeze`` script, it could use the values that were used previously. This way you do not have to specify
them when you run the script. You can delete the ``.build/`` directory in case you want to restore the
default settings.

You can also run breeze with ``SKIP_SAVING_CHOICES`` to non-empty value and breeze invocation will not save
used cache value to cache - this is useful when you run non-interactive scripts with ``breeze shell`` and
want to - for example - force Python version used only for that execution without changing the Python version
that user used last time.

You can see which value of the parameters that can be stored persistently in cache marked with >VALUE<
in the help of the commands (for example in output of ``breeze config --help``).

Selecting Backend
-----------------

When you run breeze commands, you can additionally select which backend you want to use. Currently Airflow
supports Sqlite, MySQL and Postgres as backends - MySQL and Postgres are supported in various versions.

You can choose which backend to use by adding ``--backend`` flag and additionally you can select version
of the backend, if you want to start a different version of backend (for example for ``--backend postgres``
you can specify ``--postgres-version 15`` to start Postgres 15). The ``--help`` command in breeze commands
will show you which backends are supported and which versions are available for each backend.

The choice you made for backend and version are ``sticky`` - the last used selection is cached in the
``.build`` folder. Next time you run any of the ``breeze`` commands that use backend, it will use the
last selected backend and version.

.. note::

  You can also (temporarily for the time of running a single command) override the backend version
  used via ``BACKEND_VERSION`` environment variable. This is used mostly in CI where we have common way of
  running tests for all backends and we want to specify different parameters. In order to override the
  backend version, it has to be a valid version for the backend you are using. For example if you set
  ``BACKEND_VERSION`` to ``15`` and you are using ``--backend postgres``, Postgres 15 will be used, but
  if you set ``BACKEND_VERSION`` to ``8.0`` and you are using ``--backend postgres``, the last used Postgres
  version will be used.

Breeze will inform you at startup which backend and version it is using:

.. raw:: html

    <div align="center">
        <img src="images/version_information.png" width="640" alt="Version information printed by Breeze">
    </div>


Port Forwarding
---------------

When you run Airflow Breeze, the following ports are automatically forwarded:

.. code-block::

    * 12322 -> forwarded to Airflow ssh server -> airflow:22
    * 28080 -> forwarded to Airflow API server -> airflow:8080
    * 25555 -> forwarded to Flower dashboard -> airflow:5555
    * 25433 -> forwarded to Postgres database -> postgres:5432
    * 23306 -> forwarded to MySQL database  -> mysql:3306
    * 26379 -> forwarded to Redis broker -> redis:6379


You can connect to these ports/databases using:

.. code-block::

    * ssh connection for remote debugging: ssh -p 12322 airflow@localhost pw: airflow
    * API server:    http://localhost:28080
    * Flower:    http://localhost:25555
    * Postgres:  jdbc:postgresql://localhost:25433/airflow?user=postgres&password=airflow
    * Mysql:     jdbc:mysql://localhost:23306/airflow?user=root
    * Redis:     redis://localhost:26379/0

If you do not use ``start-airflow`` command. You can use ``tmux`` to multiply terminals.
You may need to create a user prior to running the API server in order to log in.

**Authentication and User Management**

The authentication method depends on which auth manager is configured:

**SimpleAuthManager (Default in Airflow 3.x)**

SimpleAuthManager is the default authentication manager and comes pre-configured with test username and passwords for development:

.. code-block::

    * admin:admin     (Admin role)
    * viewer:viewer   (Viewer role)
    * user:user       (User role)
    * op:op           (Operator role)

These users are automatically available when using SimpleAuthManager and require no additional setup.

**FabAuthManager**

When using FabAuthManager, you can create users manually:

.. code-block:: bash

    airflow users create --role Admin --username admin --password admin --email admin@example.com --firstname foo --lastname bar

Or use the ``--create-all-roles`` flag with ``start-airflow`` in dev mode to automatically create test users:

.. code-block:: bash

    breeze start-airflow --dev-mode --create-all-roles --auth-manager FabAuthManager

This will create the following test users:

.. code-block::

    * admin:admin         (Admin role)
    * viewer:viewer       (Viewer role)
    * user:user           (User role)
    * op:op               (Op role)
    * testadmin:testadmin (Admin role)

**KeycloakAuthManager**

Run Breeze with ``--backend postgres --auth-manager KeycloakAuthManager`` to use the Keycloak auth manager. Breeze
starts Keycloak and creates a realm and a client for Airflow, but no users or permissions. See
`Setting up Keycloak Client for Breeze <../../../contributing-docs/21_keycloak_client_settings.rst>`_ for the
next steps.

.. note::
    ``airflow users`` command is only available when `FAB auth manager <https://airflow.apache.org/docs/apache-airflow-providers-fab/stable/auth-manager/index.html>`_ is enabled.

For databases, you need to run ``airflow db reset`` at least once (or run some tests) after you started
Airflow Breeze to get the database/tables created. You can connect to databases with IDE or any other
database client:


.. raw:: html

    <div align="center">
        <img src="images/database_view.png" width="640" alt="Airflow Breeze - Database view">
    </div>

You can change the used host port numbers by setting appropriate environment variables:

* ``SSH_PORT``
* ``WEB_HOST_PORT`` - API server when --use-airflow-version is used
* ``POSTGRES_HOST_PORT``
* ``MYSQL_HOST_PORT``
* ``MSSQL_HOST_PORT``
* ``FLOWER_HOST_PORT``
* ``REDIS_HOST_PORT``
* ``RABBITMQ_HOST_PORT``

If you set these variables, next time when you enter the environment the new ports should be in effect.


Remote Debugging in IDE
-----------------------

One of the possibilities (albeit only easy if you have a paid version of IntelliJ IDEs for example) with
Breeze is an option to run remote debugging in your IDE graphical interface.

When you run tests, airflow, example Dags, even if you run them using unit tests, they are run in a separate
container. This makes it a little harder to use with IDE built-in debuggers.
Fortunately, IntelliJ/PyCharm provides an effective remote debugging feature (but only in paid versions).
See additional details on
`remote debugging <https://www.jetbrains.com/help/pycharm/remote-debugging-with-product.html>`_.

You can set up your remote debugging session as follows:

.. image:: images/setup_remote_debugging.png
    :align: center
    :alt: Setup remote debugging

Note that on macOS, you have to use a real IP address of your host rather than the default
localhost because on macOS the container runs in a virtual machine with a different IP address.

Make sure to configure source code mapping in the remote debugging configuration to map
your local sources to the ``/opt/airflow`` location of the sources within the container:

.. image:: images/source_code_mapping_ide.png
    :align: center
    :alt: Source code mapping

.. note::

   For comprehensive debugging documentation using the new ``--debug`` and ``--debugger`` flags
   with VSCode and debugpy, see the `Debugging Airflow Components <../../contributing-docs/20_debugging_airflow_components.rst>`__
   guide.

Building the documentation
--------------------------

To build documentation in Breeze, use the ``build-docs`` command:

.. code-block:: bash

     breeze build-docs

Results of the build can be found in the ``generated/_build`` folder.

Spelling is checked while the documentation is built, so a single build reports both build and
spelling errors.

This process can take some time, so in order to make it shorter you can filter by package, using package
short ``provider id`` (might be multiple of them).

.. code-block:: bash

     breeze build-docs <provider id> <provider id>

To build documentation for Task SDK package, use the below command
.. code-block:: bash
     breeze build-docs task-sdk

or you can use package filter. The filters are glob pattern matching full
package names and can be used to select more than one package with single filter.

.. code-block:: bash

     breeze build-docs --package-filter apache-airflow-providers-*

Inventory cache handling
^^^^^^^^^^^^^^^^^^^^^^^^

When building documentation, Sphinx downloads intersphinx inventories to enable cross-references
between documentation sets. By default, missing third-party inventories (e.g., Pandas, SQLAlchemy)
produce warnings but do **not** fail the build — third-party servers can be temporarily unavailable.
If a cached version exists, it will be used with a warning.

Use ``--clean-inventory-cache`` to force a fresh download of all inventories, or
``--fail-on-missing-third-party-inventories`` to fail the build when any third-party inventory
is missing (useful for publishing). Note that ``--clean-build`` cleans build artifacts but
preserves the inventory cache.

Often errors during documentation generation come from the docstrings of auto-api generated classes.
During the docs building auto-api generated files are stored in the ``generated`` folder. This helps you
easily identify the location the problems with documentation originated from.

These are all available flags of ``build-docs`` command:

.. image:: ./images/output_build-docs.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_build-docs.svg
  :width: 100%
  :alt: Breeze build documentation

While you can use full name of doc package starting with ``apache-airflow-providers-`` in package filter,
You can use shorthand version - just take the remaining part and replace every ``dash("-")`` with
a ``dot(".")``.

Example:
If the provider name is ``apache-airflow-providers-cncf-kubernetes``, it will be ``cncf.kubernetes``.

Note: For building docs for apache-airflow-providers index, use ``apache-airflow-providers``
as the short hand operator.

Finding out what CI will run for your change
--------------------------------------------

``breeze verify`` reads the files changed against the target branch (the merge-base of
``--base-ref`` and ``HEAD``, plus untracked files), runs the same selective-checks logic CI uses
and lists the commands to run locally for the change. Nothing is executed unless you pass ``--run``.
Without ``--run``, the only non-zero exit is a usage error such as a base ref git cannot resolve.

By default ``--base-ref`` is ``main`` on the git remote that points at apache/airflow (``upstream``
if several do), the same base GitHub compares a PR with. A local ``main`` that is behind the
``main`` your branch has merged would count every merged-in commit as your change. Without such a
remote, ``breeze verify`` falls back to the local ``main`` branch and says so. It also warns when
the base may be out of date: the branch has merged commits the base does not have, for example
after GitHub's "Update branch" when the remote was not fetched since, or the branch was rebased onto
a remote's ``main`` that is newer than the base. A merge of another unmerged branch looks the same,
so the warning can be a false alarm. With ``--json`` the warnings go to stderr.

.. code-block:: bash

     breeze verify
     breeze verify --json
     breeze verify --full
     breeze verify --base-ref main
     breeze verify --run

Each row says what kind of check it is, whether it runs on the host or needs Docker and the
CI image (``breeze``), and the exact command. When there is no command to list, a single line
says so instead of an empty table. Jobs CI runs on every PR regardless of the change
(breeze's own unit tests, the shared distributions) only show up with ``--full``. The translation
check is never listed: CI runs it with ``|| true``, so it cannot fail a PR.
Static checks are not listed either: ``prek`` already picks the hooks to run for the changed files,
so run it as usual. The exception is the ``mypy-providers`` and ``migration-round-trip`` hooks,
which CI runs but a default ``prek install`` does not (they are ``pre-push`` or ``manual`` stage
hooks). When the change triggers them, ``breeze verify`` prints the
``prek run --stage manual <hook> --all-files`` command to run each one, as CI does, and ``--json``
lists them under ``manual_prek_hooks``.
Use ``--json`` for machine-readable output with the same fields.

``--run`` runs the listed commands one after another from the repository root, then the manual
prek hooks. A failure does not stop the rest. ``breeze verify`` ends with the commands that failed
and exits non-zero if any did. Ctrl+C stops the run and still prints what failed and what did not
finish. A change touching providers, core and docs can take hours, so look at the list first.
The listed breeze commands pass the default Python and the backend, and ``--run`` does not save
them as your breeze choices.

When a change touches CI tooling or dependency files, selective checks make CI run the full suite.
The default list leaves that expansion out and only shows what the changed files match themselves,
with a note that CI will run more. ``--full`` lists everything CI runs for the default matrix cell
(default Python, sqlite), apart from static checks.

Even ``--full`` is not the full CI matrix. Other Python versions, Postgres and MySQL,
lowest-dependency runs, Kubernetes, Helm, e2e suites, the provider compatibility matrix and ARM
runners only run in CI. Two more caveats. Selective checks compare ``pyproject.toml`` contents
between ``HEAD`` and ``HEAD^`` only, so dependency changes that are uncommitted or in earlier
commits of your branch are not detected as such (test selection is unaffected, only the
dependency-bump checks are). Packaging steps CI runs around some tests (building and
twine-checking the Task SDK and airflow-ctl wheels, regenerating the Python API client from its
own repository) are not listed.

These are all available flags of ``verify`` command:

.. image:: ./images/output_verify.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_verify.svg
  :width: 100%
  :alt: Breeze verify

Running static checks
---------------------

You can run static checks via prek.

For example, this following command:

.. code-block:: bash

     prek mypy-airflow-core

will run mypy check for currently staged files inside ``airflow/`` excluding providers.
.. _breeze-dev:running-prek-in-breeze:

A note on running ``prek`` inside the Breeze container
-----------------------------------------------------

While ``prek`` (pre-commit) is intended to be run on your host machine, it can
also be run from within the Breeze shell for debugging or manual checks.

If you choose to do this, you may need to mount all sources by running
``breeze shell --mount-sources all``.


Selecting files to run static checks on
---------------------------------------

Prek hooks run by default on staged changes that you have locally changed. It will run it on all the
files you run ``git add`` on and it will ignore any changes that you have modified but not staged.
If you want to run it on all your modified files you should add them with ``git add`` command.

With ``--all-files`` you can run static checks on all files in the repository. This is useful when you
want to be sure they will not fail in CI, or when you just rebased your changes and want to
re-run latest prek hooks on your changes, but it can take a long time (few minutes) to wait for the result.

.. code-block:: bash

     prek mypy-airflow-core --all-files

The above will run mypy check for all files.

You can limit that by selecting specific files you want to run static checks on. You can do that by
specifying (can be multiple times) ``--file`` flag.

.. code-block:: bash

     prek mypy-airflow-core --file airflow/utils/code_utils.py --file airflow/utils/timeout.py

The above will run mypy check for those to files (note: autocomplete should work for the file selection).

However, often you do not remember files you modified and you want to run checks for files that belong
to specific commits you already have in your branch. You can use ``prek`` to run the checks
only on changed files you have already committed to your branch - either for specific commit, for last
commit, for all changes in your branch since you branched off from main or for specific range
of commits you choose.

.. code-block:: bash

     prek mypy-airflow-core --last-commit

The above will run mypy check for all files in the last commit in your branch.

.. code-block:: bash

     prek identity --verbose --from-ref HEAD^^^^ --to-ref HEAD

The above will run the check for the last 4 commits in your branch. You can use any ``commit-ish`` references
in ``--from-ref`` and ``--to-ref`` flags.

.. note::

    When you run static checks, some of the artifacts (mypy_cache) is stored to speed up static
    checks execution significantly:

    - The providers ``mypy-providers`` hook runs via Breeze and stores its cache in the
      ``mypy-cache-volume`` docker-compose volume.
    - Each non-provider ``mypy-*`` hook uses its own dedicated virtualenv and mypy cache under
      ``.build/mypy-venvs/<hook>/`` and ``.build/mypy-caches/<hook>/``; mypy itself is installed
      from the workspace ``uv.lock`` via the ``mypy`` dependency group (``uv sync --group mypy``).

    If the cache gets broken, run ``breeze down --cleanup-mypy-cache`` which wipes the docker
    volume and every per-hook ``.build/mypy-venvs/`` and ``.build/mypy-caches/`` directory.

.. note::

    Python bytecode (``.pyc``) compiled from the mounted sources inside the container is written
    to the ``airflow-pycache-volume`` docker volume (``PYTHONPYCACHEPREFIX``) rather than next to
    the sources, so it never shows up in your checkout but survives between ``breeze shell`` and
    ``breeze start-airflow`` runs. This noticeably speeds up every ``airflow`` command and component
    start-up, especially on macOS where reading sources through the bind mount is slow.
    The cache is safe to share across Python versions: ``.pyc`` file names keep the
    interpreter tag (``foo.cpython-310.pyc`` vs ``foo.cpython-312.pyc``), so bytecode is
    never reused across versions. It is shared across worktrees, though -- sources always
    mount at ``/opt/airflow`` and freshness is checked by source mtime and size, so
    alternating between worktrees keeps invalidating the other one's entries.
    Run ``breeze down --cleanup-pycache`` to wipe the volume.

.. note::

    You cannot change Python version for static checks that are run within Breeze containers.
    The ``--python`` flag has no effect for them. They are always run with lowest supported Python version.
    The main reason is to keep consistency in the results of static checks and to make sure that
    our code is fine when running the lowest supported version.

Starting Airflow
----------------

For testing Airflow you often want to start multiple components (in multiple terminals). Breeze has
built-in ``start-airflow`` command that start breeze container, launches multiple terminals using tmux
and launches all Airflow necessary components in those terminals.

When you are starting Airflow from local sources, www asset compilation is automatically executed before.

.. code-block:: bash

    breeze --python 3.11 --backend mysql start-airflow

You can also use it to start different executor.

.. code-block:: bash

    breeze start-airflow --executor CeleryExecutor

You can also use it to start any released version of Airflow from ``PyPI`` with the
``--use-airflow-version`` flag - useful for testing and looking at issues raised for specific version.

.. code-block:: bash

    breeze start-airflow --python 3.11 --backend mysql --use-airflow-version 2.7.0

When you are installing version from PyPI, it's also possible to specify extras that should be used
when installing Airflow - you can provide several extras separated by coma - for example to install
providers together with Airflow that you are installing. For example when you are using celery executor
in Airflow 2.7.0+ you need to add ``celery`` extra.

.. code-block:: bash

    breeze start-airflow --use-airflow-version 2.7.0 --executor CeleryExecutor --airflow-extras celery


These are all available flags of ``start-airflow`` command:

.. image:: ./images/output_start-airflow.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_start-airflow.svg
  :width: 100%
  :alt: Breeze start-airflow

Running External System Integrations with Breeze
------------------------------------------------

You can run Airflow alongside external systems in Breeze, such as Kafka, Cassandra, MongoDB, and more.

To start Airflow with an integration, use the following command:

.. code-block:: bash

    breeze --python 3.11 --backend postgres --integration <integration_name>

For example, to run Airflow with Kafka:

.. code-block:: bash

    breeze --python 3.11 --backend postgres --integration kafka

Check the available integrations by running:

.. code-block:: bash

    breeze --integration --help

Launching multiple terminals in the same environment
----------------------------------------------------

Often if you want to run full Airflow in the Breeze environment you need to launch multiple terminals and
run ``airflow api-server``, ``airflow scheduler``, ``airflow worker`` in separate terminals.

This can be achieved either via ``tmux`` or via exec-ing into the running container from the host. Tmux
is installed inside the container and you can launch it with ``tmux`` command. Tmux provides you with the
capability of creating multiple virtual terminals and multiplex between them. More about ``tmux`` can be
found at `tmux GitHub wiki page <https://github.com/tmux/tmux/wiki>`_ . Tmux has several useful shortcuts
that allow you to split the terminals, open new tabs etc - it's pretty useful to learn it.

Another way is to exec into Breeze terminal from the host's terminal. Often you can
have multiple terminals in the host (Linux/MacOS/WSL2 on Windows) and you can simply use those terminals
to enter the running container. It's as easy as launching ``breeze exec`` while you already started the
Breeze environment. You will be dropped into bash and environment variables will be read in the same
way as when you enter the environment. You can do it multiple times and open as many terminals as you need.

``breeze exec`` looks for the container in the default compose project of the checkout. If you started
the environment with ``--project-name``, pass the same name:

.. code-block:: bash

    breeze exec --project-name my-project

Arguments after ``--`` are passed to ``bash`` in the container, so you can run a command without entering
the shell. ``breeze exec`` exits with the exit code of the command:

.. code-block:: bash

    breeze exec --project-name my-project -- -c "airflow dags list"

When its input or its output is not a terminal, for example in a pipe or in CI, ``breeze exec`` does not
allocate one. Breeze and the setup scripts in the container print their messages to standard error, so the
standard output holds only the output of the command.

These are all available flags of ``exec`` command:

.. image:: ./images/output_exec.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_exec.svg
  :width: 100%
  :alt: Breeze exec



Breeze cleanup
--------------

Sometimes you need to cleanup your docker environment (and it is recommended you do that regularly). There
are several reasons why you might want to do that.

Breeze uses docker images heavily and those images are rebuild periodically and might leave dangling, unused
images in docker cache. This might cause extra disk usage. Also running various docker compose commands
(for example running tests with ``breeze testing core-tests``) might create additional docker networks that might
prevent new networks from being created. Those networks are not removed automatically by docker-compose.
Also Breeze uses its own cache to keep information about all images.

All those unused images, networks and cache can be removed by running ``breeze cleanup`` command. By default
it will not remove the most recent images that you might need to run breeze commands, but you
can also remove those breeze images to clean-up everything by adding ``--all`` command (note that you will
need to build the images again from scratch - pulling from the registry might take a while).

Without ``--all``, ``breeze cleanup`` only removes the containers, networks and volumes that Breeze created
and the dangling (untagged) Airflow images, so the containers of other projects using the same Docker engine
are kept. The dangling Docker build cache is shared by all of them, so Breeze asks about it in a separate
step.

Tagged images, such as CI images for other Python versions or branches, are not removed without ``--all``.
After ``breeze ci-image build`` without ``--run-in-parallel`` or ``--prepare-buildx-cache``, after
``breeze ci-image pull`` without ``--run-in-parallel``, and after the automatic CI image build of commands
such as ``breeze shell``, Breeze lists the other tagged Airflow CI images that no container uses when the
layers that no other image shares add up to more than 20 GB, so you can remove the ones you no longer need
with ``docker rmi``.

Breeze will ask you to confirm each step, unless you specify ``--answer yes`` flag.

These are all available flags of ``cleanup`` command:

.. image:: ./images/output_cleanup.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_cleanup.svg
  :width: 100%
  :alt: Breeze cleanup

Database and config volumes in Breeze
-------------------------------------

Breeze keeps data for all its integration, database, configuration in named docker volumes.
Those volumes are persisted until ``breeze down`` command. You can also preserve the volumes by adding
flag ``--preserve-volumes`` when you run the command. Then, next time when you start Breeze,
it will have the data pre-populated.

These are all available flags of ``down`` command:

.. image:: ./images/output_down.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_down.svg
  :width: 100%
  :alt: Breeze down

Running arbitrary commands in container
---------------------------------------

More sophisticated usages of the breeze shell is using the ``breeze shell`` command - it has more parameters
and you can also use it to execute arbitrary commands inside the container.

.. code-block:: bash

     breeze shell "ls -la"

Those are all available flags of ``shell`` command:

.. image:: ./images/output_shell.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_shell.svg
  :width: 100%
  :alt: Breeze shell

Running commands without interactive shell
------------------------------------------

For automated testing, and one-off command execution, you can use the ``breeze run`` command
to execute commands in the Breeze environment without entering the interactive shell. This command is
particularly useful when you want to run a specific command and exit immediately, without the overhead
of an interactive session.

The ``breeze run`` command creates a fresh container that is automatically cleaned up after the command
completes, and each run uses a unique project name to avoid conflicts with other instances.

Here are some common examples:

Running a specific test:

.. code-block:: bash

    breeze run pytest providers/google/tests/unit/google/cloud/operators/test_dataflow.py -v

Running Python commands:

.. code-block:: bash

    breeze run python -c "from airflow.providers.google.version_compat import AIRFLOW_V_3_0_PLUS; print(AIRFLOW_V_3_0_PLUS)"

Running bash commands:

.. code-block:: bash

    breeze run bash -c "cd /opt/airflow && python -m pytest providers/google/tests/"

Running with different Python version:

.. code-block:: bash

    breeze run --python 3.11 pytest providers/standard/tests/unit/operators/test_bash.py

Running with PostgreSQL backend:

.. code-block:: bash

    breeze run --backend postgres pytest providers/postgres/tests/

Those are all available flags of ``run`` command:

.. image:: ./images/output_run.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_run.svg
  :width: 100%
  :alt: Breeze run

Running Breeze with Metrics
---------------------------

Running Breeze with a StatsD Metrics Stack
..........................................

You can launch an instance of Breeze pre-configured to emit StatsD metrics using
``breeze start-airflow --integration statsd``.  This will launch an Airflow API server
within the Breeze environment as well as containers running StatsD, Prometheus, and
Grafana.  The integration configures the "Targets" in Prometheus, the "Datasources" in
Grafana, and includes a default dashboard in Grafana.

When you run Airflow Breeze with this integration, in addition to the standard ports
(See "Port Forwarding" below), the following are also automatically forwarded:

* 29102 -> forwarded to StatsD Exporter -> breeze-statsd-exporter:9102
* 29090 -> forwarded to Prometheus -> breeze-prometheus:9090
* 23000 -> forwarded to Grafana -> breeze-grafana:3000

You can connect to these ports/databases using:

* StatsD Metrics: http://127.0.0.1:29102/metrics
* Prometheus Targets: http://127.0.0.1:29090/targets
* Grafana Dashboards: http://127.0.0.1:23000/dashboards

Running Breeze with an OpenTelemetry Metrics Stack
..................................................

----

[Work in Progress]
NOTE:  This will launch the stack as described below but Airflow integration is
still a Work in Progress.  This should be considered experimental and likely to
change by the time Airflow fully supports emitting metrics via OpenTelemetry.

----

You can launch an instance of Breeze pre-configured to emit OpenTelemetry metrics
using ``breeze start-airflow --integration otel``.  This will launch Airflow within
the Breeze environment as well as containers running OpenTelemetry-Collector,
Prometheus, and Grafana.  The integration handles all configuration of the
"Targets" in Prometheus and the "Datasources" in Grafana, so it is ready to use.

When you run Airflow Breeze with this integration, in addition to the standard ports
(See "Port Forwarding" below), the following are also automatically forwarded:

* 28889 -> forwarded to OpenTelemetry Collector -> breeze-otel-collector:8889
* 29090 -> forwarded to Prometheus -> breeze-prometheus:9090
* 23000 -> forwarded to Grafana -> breeze-grafana:3000

You can connect to these ports using:

* OpenTelemetry Collector: http://127.0.0.1:28889/metrics
* Prometheus Targets: http://127.0.0.1:29090/targets
* Grafana Dashboards: http://127.0.0.1:23000/dashboards

Running Breeze with OpenLineage
...............................

You can launch an instance of Breeze pre-configured to emit OpenLineage metrics using
``breeze start-airflow --integration openlineage``.  This will launch an Airflow API server
within the Breeze environment as well as containers running a `Marquez <https://marquezproject.ai/>`__
API server.

When you run Airflow Breeze with this integration, in addition to the standard ports
(See "Port Forwarding" below), the following are also automatically forwarded:

* MARQUEZ_API_HOST_PORT (default 25000) -> forwarded to Marquez API -> marquez:5000
* MARQUEZ_API_ADMIN_HOST_PORT (default 25001) -> forwarded to Marquez Admin API -> marquez:5001
* MARQUEZ_HOST_PORT (default 23100) -> forwarded to Marquez -> marquez_web:3000

You can connect to these services using:

* Marquez Webserver: http://127.0.0.1:23100
* Marquez API: http://127.0.0.1:25000/api/v1
* Marquez Admin API: http://127.0.0.1:25001

Make sure to substitute the port numbers if you have customized them via the above env vars.

Stopping the environment
------------------------

After starting up, the environment takes quite some memory which you might want to free for other things
you are running on your host.

If you used ``breeze start-airflow``, first exit its terminal multiplexer so that the foreground
container releases its forwarded ports:

* With mprocs (the default), press ``q`` in the mprocs interface.
* With tmux, run ``stop_airflow`` from its main shell pane.

After returning to the host shell, stop the remaining Docker Compose services:

.. code-block:: bash

   breeze down

In a linked Git worktree, Breeze defaults to the project name
``breeze-<worktree directory name>-<path hash>``. The directory name is lowercased, and characters
other than letters, digits, underscores, and hyphens are replaced with hyphens. The six-character hash
of the worktree's absolute path keeps same-named worktrees in different locations or clones apart.
The main checkout defaults to ``breeze``. Use ``--project-name`` to override this default.

Worktree isolation is enabled by default. ``breeze setup config --no-worktree-isolation`` turns it off
for every worktree of the checkout: worktrees then share the ``breeze`` project with the main checkout,
and their resources are not removed when a worktree is deleted. The setting is stored in the main
checkout's ``.build`` directory. The ``BREEZE_WORKTREE_ISOLATION`` environment variable (``true`` or
``false``) overrides it.

Breeze removes the Docker resources of a deleted worktree in two ways:

* The first Docker-backed Breeze command in an isolated worktree starts a small detached watcher
  process. It checks the worktree directory every 30 seconds and, once the directory is gone, removes
  the worktree's containers, volumes, and networks. The watcher exits after an hour without any of
  the worktree's containers running; the next Docker-backed Breeze command in the worktree starts it
  again. It is not started in CI or with ``--dry-run``.
* Before Docker-backed commands run, Breeze removes labelled resources belonging to deleted worktrees.
  This includes running containers and leftover named volumes, even when no containers remain.
  Help and commands that do not use Docker do not trigger cleanup.

Please note that automatic cleanup is best-effort: disappearing or busy resources produce a warning without
aborting the command. Remaining resources are retried on the next Docker-backed command.
Explicit ``breeze down`` reports Docker failures as errors.

``breeze down`` removes containers, networks, and volumes for Breeze projects with no worktree path
and for projects belonging to the current checkout.
It also removes Breeze-owned resources of deleted worktrees - those whose ``.git`` link to the main
repository is gone - including running containers. Resources record an id of the machine that created
them (stored in ``~/.config/breeze/host-id``), and a worktree is only checked for resources created on the machine running Breeze, so a
Docker daemon shared between machines does not lose another machine's resources. Afterwards it lists
other worktrees that still have Breeze containers or volumes.

Pass ``--all-worktrees`` to include other checkouts and every project with the ``org.apache.airflow.breeze=true``
ownership label. Projects predating the Breeze labels are included when their name is ``breeze``
or starts with ``breeze-``, preserving the legacy cleanup behavior.
Use ``--project-name <name>`` to restrict removal to one exact Compose project; this also
disables stale-worktree cleanup for other projects and cannot be combined with ``--all-worktrees``.

Discovery includes volumes and networks even when no containers remain. Resources are removed
directly through Docker, so deleted worktrees do not need their Compose files restored.
``--preserve-volumes`` keeps named and anonymous volumes, including those from deleted worktrees.
Shared MyPy and bytecode caches remain controlled by their explicit cleanup flags.
``down`` keeps the build cache volume of each project (``/root/.cache`` in the container) until
``--cleanup-build-cache`` is passed, which also works together with ``--preserve-volumes``.
Without ``--preserve-volumes``, build cache volumes of deleted worktrees are removed without the flag.
``breeze doctor`` removes the build cache volumes of existing worktrees only when you confirm the
cache removal. Other commands that bring a project down, such as ``breeze shell --restart``, still
remove its build cache volume with the other volumes.
Unlike ``breeze cleanup``, ``down`` does not delete local source files, environments, images,
or the build caches of existing worktrees unless an explicit cache-cleanup flag is passed.

These are all available flags of ``down`` command:

.. image:: ./images/output_down.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_down.svg
  :width: 100%
  :alt: Breeze down


Using local virtualenv environment in Your Host IDE
---------------------------------------------------

You can set up your host IDE (for example, IntelliJ's PyCharm/Idea) to work with Breeze
and benefit from all the features provided by your IDE, such as local and remote debugging,
language auto-completion, documentation support, etc.

To use your host IDE with Breeze:

1. Create a local virtual environment:

   You can use any of the following wrappers to create and manage your virtual environments:
   `pyenv <https://github.com/pyenv/pyenv>`_, `pyenv-virtualenv <https://github.com/pyenv/pyenv-virtualenv>`_,
   or `virtualenvwrapper <https://virtualenvwrapper.readthedocs.io/en/latest/>`_.

2. Use the right command to activate the virtualenv (``workon`` if you use virtualenvwrapper or
   ``pyenv activate`` if you use pyenv.

3. Initialize the created local virtualenv:

.. code-block:: bash

   ./scripts/tools/initialize_virtualenv.py

.. warning::
   Make sure that you use the right Python version in this command - matching the Python version you have
   in your local virtualenv. If you don't, you will get strange conflicts.

4. Select the virtualenv you created as the project's default virtualenv in your IDE.

Note that you can also use the local virtualenv for Airflow development without Breeze.
This is a lightweight solution that has its own limitations.

More details on using the local virtualenv are available in the
`Local Virtualenv </contributing-docs/07_local_virtualenv.rst>`_.

Auto-generating migration files
-------------------------------
After making changes in the ORM models, you need to generate migration files. You can do this by running
the following command:

.. code-block:: bash

    breeze generate-migration-file -m "Your migration message"

This command will generate a migration file in the ``airflow/migrations/versions`` directory.

These are all available flags of ``generate-migration-file`` command:

.. image:: ./images/output_generate-migration-file.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_generate-migration-file.svg
  :width: 100%
  :alt: Breeze generate-migration-file

------

Next step: Follow the `Troubleshooting <04_troubleshooting.rst>`_ guide to troubleshoot your Breeze environment.
