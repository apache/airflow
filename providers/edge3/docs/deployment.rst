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

Edge Worker Deployment
======================

Communication outages
---------------------

An Edge worker pauses new job acquisition when a heartbeat, job fetch, or required
job-state report fails temporarily. It continues monitoring processes already
launched. Their concurrency slots remain occupied until process exit, and completion
reports are retained in memory until the Edge API acknowledges them. Acquisition
resumes after communication and required state reporting recover.

``[edge] api_request_timeout`` limits each heartbeat and job-state request. For job
fetches, log uploads and the worker registration it limits only the time to connect.
``[edge] api_operation_timeout`` limits a worker operation including retry waits, except
for the registration, which uses all its retries.
A job fetch is retried only if the Edge API did not process it, because each processed
fetch can claim a job.
These settings control communication responsiveness; they do not extend a task's
lifetime during an outage. ``[edge] api_outage_timeout`` can make an outage longer
than the configured number of seconds trigger drain. Its default of zero disables
automatic drain. Once triggered, drain remains active after recovery and follows
``drain_timeout_sec`` and ``drain_kill_grace_sec``.

The Task SDK independently terminates tasks after too many failed task heartbeats,
and the scheduler can fail tasks whose heartbeats expire. Configure
``[workers] min_heartbeat_interval``, ``[workers] max_failed_heartbeats``,
``[workers] execution_api_timeout``, and
``[scheduler] task_instance_heartbeat_timeout`` together for the intended outage
window. Allow time for request deadlines and recovery. Authoritative API responses
that a task attempt has stopped still terminate that attempt.

Local worker status includes communication failure, outage duration, the last
successful communication, acquisition pause, and pending report count and age.

A draining worker waits for required reports after its last process exits. When
``drain_timeout_sec`` is set, it stops waiting once ``drain_timeout_sec`` plus
``drain_kill_grace_sec`` have passed since the drain started. Without it, a drain during
an outage lasts until the outage ends. After an external SIGTERM or a permanent API
error, such as rejected credentials, the worker waits at most ``api_operation_timeout``
for the reports. A job fetch in flight and the offline announcement that follows can each
take the same time again, so allow for the time your tasks need to stop plus three times
``api_operation_timeout`` in the Kubernetes ``terminationGracePeriodSeconds`` or the
systemd ``TimeoutStopSec``.
After a permanent API error the worker fetches no more jobs, but it keeps sending
heartbeats, logs and reports for the jobs that still run.
Pending reports are lost if the worker process exits or is forcibly terminated.
Log upload resumes after an outage from the last part that the Edge API acknowledged, so
a part whose acknowledgement was lost can appear twice in the task log. The state of a
completed job is sent after its log, however long the upload takes while it progresses.
Log upload remains best effort: if it fails, makes no progress within
``api_operation_timeout``, or runs into the time limit of a stopping worker, the job is
reported without the rest of its log.
Lost responses to a committed job fetch and
durable recovery across worker restarts require additional protocol support.
If the worker cannot start the process of a job, for example because the disk is full,
it reports that job as failed with the error in the task log and waits longer before
each further fetch until a launch succeeds. The worker status counts these failures
separately from communication failures.
A job that a fetch returns after the worker entered drain or maintenance, or no
longer has the capacity for it, is handed back to the queue for any worker to fetch.
The Edge API accepts this only from the worker that holds the claim, and the worker
fetches no other job until the API has confirmed it.
A fetched job is still launched while other reports are pending or communication
is failing.

Deployment requirements
-----------------------

Edge Workers can be deployed outside of the central Airflow infrastructure. They
are connected to the Airflow API server via HTTP(s). The Edge Worker is a
lightweight component that can be deployed on any machine that has outbound
HTTP(s) access to the Airflow API server. It allows you to run Airflow tasks on machines
that are not part of your main data center, e.g. edge servers. This also allows to
deploy only reduced dependencies on the edge worker.

Here are a few imperative requirements for your workers:

- ``airflow`` needs to be installed, and the Airflow CLI needs to be in the path. This includes
  the Task SDK as well as the edge3 provider package.
- Airflow configuration settings should be homogeneous across the cluster and on the edge site
- Operators that are executed on the Edge Worker need to have their dependencies
  met in that context. Please take a look to the respective provider package
  documentations
- The worker needs to have access to the ``DAGS_FOLDER``, and you need to
  synchronize the filesystems by your own means. A common setup would be to
  store your ``DAGS_FOLDER`` in a Git repository and sync it across machines using
  Chef, Puppet, Ansible, or whatever you use to configure machines in your
  environment. If all your boxes have a common mount point, having your
  pipelines files shared there should work as well


Minimum Airflow configuration settings for the Edge Worker to make it running is:

- Section ``[api_auth]``

  - ``jwt_secret``: A shared secret between workers and the api-server to authenticate
    (starting from version 3.0.0).

- Section ``[core]``

  - ``execution_api_server_url``: If not set, the base URL from ``edge.api_url`` will be used. For example,
    when ``edge.api_url`` is set to ``https://your-hostname-and-port/subpath/edge_worker/v1/rpcapi``, it will
    default to ``https://your-hostname-and-port/subpath/execution/`` (starting from version Airflow version 3.0.0).
  - ``executor``: Executor must be set or added to be ``airflow.providers.edge3.executors.EdgeExecutor``
  - ``internal_api_secret_key``: An encryption key must be set on api-server and Edge Worker component as
    shared secret to authenticate traffic. It should be a random string like the fernet key
    (for versions earlier than 3.0.0 - from Airflow 3.0 and above this is using ``api_auth.jwt_secret``).

- Section ``[edge]``

  - ``api_enabled``: Must be set to true. It is disabled intentionally to not expose
    API endpoint by default. This is the endpoint the worker connects to.
    In a future release a dedicated API server can be started.
  - ``api_url``: Must be set to the URL which exposes the api endpoint as it is reachable from the
    worker. Typically this looks like ``https://your-hostname-and-port/edge_worker/v1/rpcapi``.

**Airflow 3.2 and newer:** Once the provider is installed on the **central Airflow instance**,
the ``EdgeDBManager`` is automatically registered via the provider's built-in ``db-managers``
entry. Airflow's ``ProvidersManager`` discovers it at startup — no manual configuration is needed.

**Airflow versions earlier than 3.2:** You must explicitly register the ``EdgeDBManager`` on the
**central Airflow instance** so that edge3 database tables (``edge_worker``, ``edge_job``,
``edge_logs``) are created and migrated when running ``airflow db migrate``:

- Section ``[database]``

  - ``external_db_managers``: Must include ``airflow.providers.edge3.models.db.EdgeDBManager``.

    .. code-block:: ini

        [database]
        external_db_managers = airflow.providers.edge3.models.db.EdgeDBManager

    Or via environment variable:

    .. code-block:: bash

        export AIRFLOW__DATABASE__EXTERNAL_DB_MANAGERS="airflow.providers.edge3.models.db.EdgeDBManager"

    .. note::

        If you are also using ``FabAuthManager``, include both managers as a comma-separated list:

        .. code-block:: ini

            [database]
            external_db_managers = airflow.providers.fab.auth_manager.models.db.FABDBManager,airflow.providers.edge3.models.db.EdgeDBManager

To create or migrate the edge3 database tables (``edge_worker``, ``edge_job``, ``edge_logs``),
run on the central Airflow instance:

.. code-block:: bash

    airflow db migrate

To kick off a worker, you need to setup Airflow and kick off the worker
subcommand.

If your Airflow deployment uses the experimental Multi-Team mode, assign the worker
to its team with the ``--team-name`` option so it only picks up jobs for that team.
The flag is a UI/REST API-level hint — the Execution API does not currently enforce
team-based access boundaries. See :ref:`edge_executor:multi_team` for setup details
and :doc:`apache-airflow:security/workload` (section "No team-level isolation in
Execution API") for the security boundary.

.. code-block:: bash

    airflow edge worker
    2026-07-09T12:28:32.954316Z [info     ] Starting worker with API endpoint http://localhost:8080/edge_worker/v1/rpcapi
      ____________       _____________
     ____    |__( )_________  __/__  /________      __
    ____  /| |_  /__  ___/_  /_ __  /_  __ \_ | /| / /
    ___  ___ |  / _  /   _  __/ _  / / /_/ /_ |/ |/ /
    _/_/  |_/_/  /_/    /_/    /_/  \____/____/|__/
       ____   __           _      __         __
      / __/__/ /__ ____   | | /| / /__  ____/ /_____ ____
     / _// _  / _  / -_)  | |/ |/ / _ \/ __/   _/ -_) __/
    /___/\_,_/\_, /\__/   |__/|__/\___/_/ /_/\_\\__/_/
            /___/

    2026-07-09T12:28:33.171525Z [debug    ] No new job to process


To start a worker assigned to a specific team:

.. code-block:: bash

    airflow edge worker --team-name team_a -q remote,wisconsin_site

You can also start this worker in the background by running
it as a daemonized process. Additionally, you can redirect stdout
and stderr to their respective files.

Make sure to set umask in [worker_umask] to set permissions
for newly created files by workers.

.. code-block:: bash

    airflow edge worker -D --stdout edge-worker.o.log --stderr edge-worker.e.log


Your worker should start picking up tasks as soon as they get fired in
its direction. To stop a worker running on a machine you can use:

.. code-block:: bash

    airflow edge stop

It will try to stop the worker gracefully by sending ``SIGINT`` signal to main
process as and wait until all running tasks are completed. Also in a console you can use
``Ctrl-C`` to stop the worker.

If you want to monitor the remote activity and worker, use the UI plugin which
is included in the provider package and install it on the api-server / webserver and use the
"Admin" - "Edge Worker Hosts" and "Edge Worker Jobs" pages.
(Note: The plugin is not available on Airflow 3.0 UI, it is only in 3.1++)

If you want to check status of the worker via CLI you can use the command

.. code-block:: bash

    airflow edge status

Some caveats:

- Tasks can consume resources. Make sure your worker has enough resources to run ``worker_concurrency`` tasks
- Make sure that the ``pool_slots`` of a Tasks matches with the ``worker_concurrency`` of the worker.
  See also :ref:`edge_executor:concurrency_slots`.
- Queue names are limited to 256 characters

See :doc:`apache-airflow:administration-and-deployment/modules_management` for details on how Python and Airflow manage modules.

.. _deployment:maintenance:

Worker Maintenance Mode
-----------------------

Sometimes infrastructure needs to be maintained. The Edge Worker provides a
maintenance mode to
- Stop accepting new tasks
- Drain all ongoing work gracefully

Also please note if the worker detects that the Airflow or Edge provider package version
is not the same as the one running on the API server, it will stop accepting new tasks and shut down gracefully.
This is to prevent running tasks with different versions of the code.

Worker status can be checked via the web UI in the "Admin" - "Edge Worker" page. Maintenance can be set on a per worker basis.

.. image:: img/worker_hosts.png

.. note::

    Airflow 3.0 does not support UI plugins. The UI plugin is only available in Airflow 3.1 and newer.
    Alternatively you can use the CLI commands as described in :ref:`deployment:maintenance-mgmt-cli`.


Worker maintenance can also be triggered via the CLI command on the machine that runs the worker.

.. code-block:: bash

    airflow edge maintenance --comments "Some comments for the maintenance" on

This will stop the local worker instance from accepting new tasks and will complete running tasks.
If you add the command argument ``--wait`` the CLI will wait until all
running tasks are completed before return.

If you want to know the status of you local worker while waiting on maintenance you can
use the command

.. code-block:: bash

    airflow edge status

This will show the status of the local worker instance as JSON and the tasks running on it.

The status and maintenance comments will also be shown in the web UI
in the "Admin" - "Edge Worker" page.

The local worker instance can be started to fetch new tasks via the command

.. code-block:: bash

    airflow edge maintenance off

This will start the worker again and it will start accepting tasks again.

.. _deployment:maintenance-mgmt-cli:

Worker Maintenance Management CLI
---------------------------------

Besides the CLI command to trigger maintenance on the local worker instance, there are also additional commands to
manage the maintenance of all workers in the cluster. These commands can be used to trigger maintenance
on all workers in the cluster or to check the status of all workers in the cluster.

These set of commands need database access, and can only be called on the central Airflow
instance. The commands are:

- ``airflow edge list-workers``: List all workers in the cluster. Accepts an optional
  ``--worker-name-pattern`` glob (e.g. ``'prod-*'``) to filter workers by name,
  ``-s``/``--state`` to filter by worker state, and ``-q``/``--queues`` (comma
  delimited) to list only workers serving any of the given queues.
- ``airflow edge remote-edge-worker-request-maintenance``: Request a remote edge worker to enter maintenance mode
- ``airflow edge remote-edge-worker-update-maintenance-comment``: Updates the maintenance comment for a remote edge worker
- ``airflow edge remote-edge-worker-exit-maintenance``: Request a remote edge worker to exit maintenance mode
- ``airflow edge shutdown-remote-edge-worker``: Shuts down a remote edge worker gracefully
- ``airflow edge shutdown-all-workers``: Request graceful shutdown of all registered edge workers
- ``airflow edge remove-remote-edge-worker``: Remove a worker instance from the cluster
- ``airflow edge add-worker-queues``: Add queues to an edge worker
- ``airflow edge remove-worker-queues``: Remove queues from an edge worker
- ``airflow edge set-worker-concurrency``: Set the concurrency of a running remote edge worker

Workers are identified by hostname. See the :doc:`cli-ref` for the full list of
arguments.

Worker Monitoring
-----------------

The workers send a regular heartbeat to the central site with their status and the status of the tasks running on them.
This information is stored in the database and can be used to monitor the workers and their tasks as well as is displayed
in the web UI.

Basic information that is provided by the workers includes:

- Time of being first online
- Time of last heartbeat
- Airflow version
- Edge provider version
- Python version
- Worker start time
- Concurrency (Jobs that the worker can run in parallel)
- Free concurrency (Jobs that the worker can run in parallel but are currently free)

In order to extend the basic information provided by the worker, you can implement a custom function and register it via the
``[edge]`` section property ``extended_system_info_function`` setting in your Airflow configuration.
The function needs to be implemented in Python asyncio and returns a dictionary with string keys and values that are JSON serializable.
The returned information will be merged with the basic system information and transported to the central site where it is stored
in the database and extend the worker's system information.

All numeric values (int and float) that are returned by the function will be populated to the telemetry subsystem (StatsD or OTel)
in the form ``edge_worker.{key}``. Note this requires to add the respective keys to the list of monitored metrics in your telemetry
configuration. This allows you to create custom metrics based on the information returned by the function.

In the returned dictionary there are two special keys that are used to display the health:

- ``status``: This is a numeric value that is used to determine the health status of the worker. It is expected to be one of the
  logging levels defined in the logging module (e.g. logging.INFO, logging.WARNING, logging.ERROR). Based on this value the health
  status of the worker is determined and displayed in the web UI.
- ``status_text``: This is a string value that is used to display additional information about the health status of the worker in
  the web UI. It can be used to provide more context about the health status of the worker and overrides the default status text.

See https://github.com/apache/airflow/blob/main/providers/edge3/src/airflow/providers/edge3/cli/example_extended_sysinfo.py
for an example implementation of such a function.

.. image:: img/edge_sysinfo.png
   :alt: Example of the extended system information provided by the worker on the UI plugin
