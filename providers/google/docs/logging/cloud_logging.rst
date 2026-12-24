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

.. _write-logs-stackdriver:

.. _write-logs-cloud-logging:

Writing logs to Google Cloud Logging
------------------------------------

.. note::

  The ``Stackdriver*`` classes in ``airflow.providers.google.cloud.log.stackdriver_task_handler`` are
  deprecated aliases for the ``CloudLogging*`` classes documented below, and will be removed after
  March 31, 2027.

Airflow can be configured to read and write task logs in `Google Cloud Logging <https://cloud.google.com/logging/>`__
(formerly Stackdriver).

To enable this feature, ``airflow.cfg`` must be configured as in this
example:

.. code-block:: ini

    [logging]
    # Airflow can store logs remotely in AWS S3, Google Cloud Storage or Elastic Search.
    # Users must supply an Airflow connection id that provides access to the storage
    # location. If remote_logging is set to true, see UPDATING.md for additional
    # configuration requirements.
    remote_logging = True
    remote_base_log_folder = stackdriver:///logs-name

All configuration options are in the ``[logging]`` section.

#. By default Application Default Credentials are used to obtain credentials. You can also
   set ``google_key_path`` option in ``[logging]`` section, if you want to use your own service account.
#. Make sure with those credentials, you can read/write to/from Cloud Logging.
#. Install the ``google`` package, like so: ``pip install 'apache-airflow[google]'``.
#. Restart the Airflow webserver and scheduler, and trigger (or wait for) a new task execution.
#. Verify that logs are showing up for newly executed tasks in the bucket you have defined.
#. Verify that the Google Cloud Storage viewer is working in the UI. With Cloud Logging you should see the logs pulled in the real time

The value of field ``remote_logging`` must always be set to ``True`` for this feature to work.
Turning this option off will result in data not being sent to Cloud Logging.

The ``remote_base_log_folder`` option contains the URL that specifies the type of handler to be used.
For integration with Cloud Logging, this option should start with ``stackdriver://`` — the URL scheme
name is unchanged by this rename. The path section of the URL specifies the name of the log e.g.
``stackdriver:///airflow-tasks`` writes logs under the name ``airflow-tasks``.

You can set ``google_key_path`` option in the ``[logging]`` section to specify the path to `the service
account key file <https://cloud.google.com/iam/docs/service-accounts>`__.
If omitted, authentication and authorization based on `the Application Default Credentials
<https://cloud.google.com/docs/authentication/production#finding_credentials_automatically>`__ will
be used. Make sure that with those credentials, you can read and write the logs.

.. note::

  The above credentials are NOT the same credentials that you configure with ``google_cloud_default`` Connection.
  They should usually be different than the ``google_cloud_default`` ones, having only capability to read and write
  the logs. For security reasons, limiting the access of the log reader to only allow log reading and writing is
  an important security measure.

By using the ``logging_config_class`` option you can get
:ref:`advanced features <write-logs-advanced>` of
this handler. Details are available in the handler's documentation -
:class:`~airflow.providers.google.cloud.log.cloud_logging_task_handler.CloudLoggingTaskHandler`.

.. _cloud-logging-asset-watcher-logs:

Asset watcher logs
''''''''''''''''''

An asset watcher has no task instance, so Airflow writes its lines to a file of its own on each triggerer that
runs it, and the handler sends each line to Cloud Logging as it is written, with the file's path in the
``log_path`` label. A watcher's line is sent whole, as a JSON payload with the same fields as the line in the
file, rather than as its message only, so its message is in ``jsonPayload.event`` and not in ``textPayload``.
Log-based metrics, sinks and alerts that match a watcher's lines on ``textPayload`` need to match
``jsonPayload.event`` instead. Cloud Logging stores the payload's numbers as doubles, so an integer larger
than ``2**53`` would lose its last digits and a float with no fractional part would come back as an integer.
A line holding such a number also carries its exact text in ``jsonPayload.airflow_exact_line``, and an integer
larger than ``2**53`` is kept in the payload as a string.

The trigger's logs (``GET /api/v2/triggers/{trigger_id}/logs``) read a watcher's newest lines back by that label,
so its history is still shown after it has left its triggerer. Such a read makes one ``entries.list`` request for
each triggerer that ran while the trigger existed, newest first, until it has enough lines (at most 50
triggerers), and one more for each further 1,000 lines it asks of a triggerer. These requests count against the
project's Cloud Logging read quota.

Airflow installations sharing a Cloud Logging project, monitored resource, and log name all number their
triggers and triggerer jobs from 1, so they share the same watcher ``log_path`` values. Give each
installation its own log name in ``remote_base_log_folder`` (or monitored resource) to keep their asset
watcher logs separate.


.. _log-link-stackdriver:

.. _log-link-cloud-logging:

Google Cloud Logging External Link
''''''''''''''''''''''''''''''''''

Airflow automatically shows a link to Google Cloud Logging when configured to use it as the remote logging system.
