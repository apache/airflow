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

.. _write-logs-opensearch:

Writing logs to Opensearch
-----------------------------

Only ``apache-airflow-providers-opensearch`` **1.9.0+** is compatible with Airflow 3 for
viewing task logs in the UI. Earlier provider versions can still be installed on Airflow
3.x, but the UI will not be able to render task logs from OpenSearch.

Airflow can be configured to read task logs from Opensearch and optionally write logs to stdout in standard or json format. These logs can later be collected and forwarded to the cluster using tools like fluentd, logstash or others.

Airflow also supports writing logs to OpenSearch directly without requiring additional software like fluentd or logstash. To enable this feature, set ``write_to_os`` and ``json_format`` to ``True`` and ``write_stdout`` to ``False`` in ``airflow.cfg``.

You can choose to have all task logs from workers output to the highest parent level process, instead of the standard file locations. This allows for some additional flexibility in container environments like Kubernetes, where container stdout is already being logged to the host nodes. From there a log shipping tool can be used to forward them along to Opensearch. To use this feature, set the ``write_stdout`` option in ``airflow.cfg``.
You can also choose to have the logs output in a JSON format, using the ``json_format`` option. Airflow uses the standard Python logging module and JSON fields are directly extracted from the LogRecord object. To use this feature, set the ``json_fields`` option in ``airflow.cfg``. Add the fields to the comma-delimited string that you want collected for the logs. These fields are from the LogRecord object in the ``logging`` module. `Documentation on different attributes can be found here <https://docs.python.org/3/library/logging.html#logrecord-objects/>`_.

First, to use the handler, ``airflow.cfg`` must be configured as follows:

.. code-block:: ini

    [logging]
    remote_logging = True

    [opensearch]
    host = <host>
    port = <port>
    username = <username>
    password = <password>

On Airflow 3.3.0 or above you can also route remote logging to OpenSearch through the
provider dispatch mechanism by adding an ``opensearch://`` scheme to
``[logging] remote_base_log_folder``:

.. code-block:: ini

    [logging]
    remote_logging = True
    remote_base_log_folder = opensearch://

    [opensearch]
    host = <host>
    port = <port>
    username = <username>
    password = <password>

To output task logs to stdout in JSON format, the following config could be used:

.. code-block:: ini

    [logging]
    remote_logging = True

    [opensearch]
    write_stdout = True
    json_format = True

To output task logs to OpenSearch directly, the following config could be used: (set ``delete_local_logs`` to ``True`` if you do not want to retain a local copy of the task log)

.. code-block:: ini

    [logging]
    remote_logging = True
    delete_local_logs = False

    [opensearch]
    host = <host>
    port = <port>
    username = <username>
    password = <password>
    write_stdout = False
    json_format = True
    write_to_os = True
    target_index = [name of the index to store logs]

.. _opensearch-airflow-3-0-to-3-2-local-settings:

Enabling the OpenSearch task handler on Airflow 3.0.0 – 3.2.0
'''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''

This section is **only about reading task logs back into the Airflow UI**. Tasks running
on workers will write logs as usual (to local files, stdout, or — with appropriate log
shipping — to OpenSearch) regardless of the override below. Without the override on
Airflow 3.0.0 – 3.2.0, logs reach OpenSearch fine but the **UI cannot render them**
because no handler is registered to fetch them back.

The wiring that registers ``OpensearchTaskHandler`` inside the stock
``airflow_local_settings.py`` (the file that builds ``DEFAULT_LOGGING_CONFIG``) only landed
in Airflow **3.2.1**. On Airflow **3.0.0 – 3.2.0** installing the provider is not enough:
to make the UI's log viewer fetch logs from OpenSearch you must ship a custom logging
config that swaps the ``task`` handler **and** sets ``REMOTE_TASK_LOG`` at module scope.

Create a module on the Python path — for example ``config/airflow_local_settings.py`` —
and point Airflow at it via ``[logging] logging_config_class``:

.. code-block:: python

    from airflow.config_templates.airflow_local_settings import (
        BASE_LOG_FOLDER,
        DEFAULT_LOGGING_CONFIG,
    )
    from airflow.providers.common.compat.sdk import conf
    from airflow.providers.opensearch.log.os_task_handler import OpensearchRemoteLogIO

    OPENSEARCH_HOST = conf.get("opensearch", "host", fallback=None)

    REMOTE_TASK_LOG = None
    DEFAULT_REMOTE_CONN_ID = None

    if OPENSEARCH_HOST:
        DEFAULT_LOGGING_CONFIG["handlers"]["task"] = {
            "class": "airflow.providers.opensearch.log.os_task_handler.OpensearchTaskHandler",
            "formatter": "airflow",
            "base_log_folder": str(BASE_LOG_FOLDER),
            "end_of_log_mark": "end_of_log",
            "host": OPENSEARCH_HOST,
            "port": conf.getint("opensearch", "port", fallback=9200),
            "username": conf.get("opensearch", "username"),
            "password": conf.get("opensearch", "password"),
            "write_stdout": conf.getboolean("opensearch", "write_stdout"),
            "json_format": conf.getboolean("opensearch", "json_format"),
            "json_fields": conf.get("opensearch", "json_fields"),
            "host_field": conf.get("opensearch", "host_field", fallback="host"),
            "offset_field": conf.get("opensearch", "offset_field", fallback="offset"),
            "write_to_opensearch": conf.getboolean("opensearch", "write_to_os", fallback=False),
            "target_index": conf.get("opensearch", "target_index", fallback="airflow-logs"),
        }
        REMOTE_TASK_LOG = OpensearchRemoteLogIO(
            host=OPENSEARCH_HOST,
            port=conf.getint("opensearch", "port", fallback=9200),
            username=conf.get("opensearch", "username"),
            password=conf.get("opensearch", "password"),
            target_index=conf.get("opensearch", "target_index", fallback="airflow-logs"),
            write_stdout=conf.getboolean("opensearch", "write_stdout"),
            write_to_opensearch=conf.getboolean("opensearch", "write_to_os", fallback=False),
            offset_field=conf.get("opensearch", "offset_field", fallback="offset"),
            host_field=conf.get("opensearch", "host_field", fallback="host"),
            base_log_folder=str(BASE_LOG_FOLDER),
            delete_local_copy=conf.getboolean("logging", "delete_local_logs"),
            json_format=conf.getboolean("opensearch", "json_format"),
            log_id_template=conf.get(
                "opensearch",
                "log_id_template",
                fallback="{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}",
            ),
        )

Then, in ``airflow.cfg``:

.. code-block:: ini

    [logging]
    remote_logging = True
    logging_config_class = config.airflow_local_settings.DEFAULT_LOGGING_CONFIG

.. note::

   Earlier versions of this guide relied on ``OpensearchTaskHandler`` self-registering
   ``REMOTE_TASK_LOG`` from inside ``__init__`` when ``dictConfig`` instantiated it.
   That implicit registration is now deprecated (``AirflowProviderDeprecationWarning``)
   and will be removed in a future provider release; define ``REMOTE_TASK_LOG`` at
   module scope as shown above. See :ref:`write-logs-advanced` for the full
   ``logging_config_class`` contract.

On Airflow **3.2.1+** this override is unnecessary — the stock ``airflow_local_settings.py``
already contains an ``elif OPENSEARCH_HOST:`` branch, so configuring the ``[opensearch]``
section in ``airflow.cfg`` is sufficient.

.. note::

    Reading task logs from OpenSearch works on Airflow 3.0.0 – 3.2.0 with the override
    above. The ``write_to_os = True`` direct-write path depends on the remote-log-IO
    plumbing that is only fully wired through the supervisor in Airflow **3.2.1+**. On
    3.0.0 – 3.2.0, prefer shipping logs with fluentd / logstash rather than enabling
    ``write_to_os``.

.. _opensearch-asset-watcher-logs:

Asset watcher logs
''''''''''''''''''

On Airflow 3.5.0 or above, each asset watcher logs to its own file on the triggerer, and the file is sent to
remote logging when the triggerer stops, and as each older part is moved aside by
``[triggerer] watcher_log_max_bytes``. The file of a watcher that leaves a triggerer which keeps running is sent
only by an Airflow core that checks the handler's ``stores_watcher_logs``, which this handler sets. An Airflow
core that does not check it takes this handler for one that stores task logs only, and does not send that file.

An asset watcher has no task instance, so with ``write_to_os`` its lines are stored by trigger instead, in the
same ``target_index``, with these extra fields:

``trigger_id``
    The id of the watcher's trigger. Every watcher line carries it.

``triggerer_job_id``
    The id of the triggerer job that ran the watcher. A watcher that moves to another triggerer has lines
    under each.

``triggerer_supervisor_id``
    Instead of ``triggerer_job_id``, for a triggerer that runs without a job: the id (a UUID) of its
    supervisor. A separate field, so that ``triggerer_job_id`` only ever holds numbers.

The triggerer writes a watcher's assets on each line as ``watched_assets``, a map from each asset's name to its
URI. It is stored as a list of ``name`` and ``uri`` pairs instead, because the index would make each key of a
map a field: asset names would fill its limit of fields, and a name that extends another with a dot, such as
``orders`` and ``orders.daily``, would get every line of one of the two watchers rejected. It is read back as
the map.

``log_id`` is ``triggers/trigger_id=<trigger id>/triggerer_job_id=<triggerer id>``, and ``offset`` is the
line's time in nanoseconds since the epoch, so lines from several files sort together. Each line is stored
under an id made from its content, so a file sent again replaces its earlier copy instead of being stored
twice. With ``[logging] delete_local_logs``, a file is removed from the triggerer once it is stored. A line the
index rejects is logged by the process that sends the file, and the lines after it are still stored. Rejections of the
line itself, such as mapping conflicts, are logged and dropped so the file is not resent on every triggerer
start; any other rejection, including an index-level HTTP 400, an HTTP 403 write block, 429, or 5xx, leaves
the file as not stored, so its lines are not lost with the local copy.

``GET /api/v2/triggers/{trigger_id}/logs`` reads a watcher's lines from ``index_patterns``, for each triggerer
that ran it, as they were written. An Airflow core that passes ``tail_lines`` to the handler's ``read`` gets the
newest ``tail_lines`` of them. One that passes it only to a handler's ``stream`` gets the newest 1000 stored
lines, however many it asks for, and does not say that older lines were left out. An
``index_patterns_callable`` is called with ``None`` for them, as there is no task instance. With
``write_stdout``, the same fields are written to stdout for a log shipper to forward, and the file counts as
stored once written there.

Each Airflow installation numbers its triggers and triggerer jobs from 1, and a watcher's lines are found by those
numbers alone, so installations that store their logs in the same indices read each other's watcher lines: the
logs of trigger 1 in one installation also show the lines of trigger 1 in the other. Store each installation's logs
in its own index, with its own ``target_index``, and set ``index_patterns`` or ``index_patterns_callable`` to
match only that index.

.. _write-logs-elasticsearch-tls:

Writing logs to Opensearch over TLS
''''''''''''''''''''''''''''''''''''''

To add custom configurations to Opensearch (e.g. turning on ``ssl_verify``, adding a custom self-signed
cert, etc.) use the ``opensearch_configs`` setting in your ``airflow.cfg``

Note that these configurations also apply when you enable writing logs to OpenSearch directly.

.. code-block:: ini

    [logging]
    remote_logging = True

    [opensearch_configs]
    use_ssl = True
    verify_certs = True
    ssl_assert_hostname = True
    ca_certs=/path/to/CA_certs
