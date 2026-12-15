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

.. _write-logs-amazon-cloudwatch:

Writing logs to Amazon Cloudwatch
---------------------------------

Remote logging to Amazon Cloudwatch uses an existing Airflow connection to read or write logs. If you
don't have a connection properly setup, this process will fail.

To enable this feature, ``airflow.cfg`` must be configured as follows:

.. code-block:: ini

    [logging]
    # Airflow can store logs remotely in AWS Cloudwatch. Users must supply a log group
    # ARN (starting with 'cloudwatch://...') and an Airflow connection
    # id that provides write and read access to the log location.
    remote_logging = True
    remote_base_log_folder = cloudwatch://arn:aws:logs:<region name>:<account id>:log-group:<group name>
    remote_log_conn_id = MyCloudwatchConn

In the above example, Airflow will try to use ``AwsLogsHook('MyCloudwatchConn')``.

Reading logs needs the ``logs:DescribeLogStreams`` permission on the log group, besides ``logs:GetLogEvents``.
The trigger of a deferred task writes to its own log stream, and Airflow finds it by listing the streams that
start with the task's log name. Without the permission, Airflow reads the task's own stream alone and, while
the task is deferred, its current trigger's stream. That stream is read from CloudWatch although the
triggerer's log server serves it too, so the trigger's lines show where that server can't be reached.
Reading a task's log makes a ``DescribeLogStreams`` call, which counts against the account's per-Region
quota of ``DescribeLogStreams`` requests per second, shared with every other caller in the account. While the
call is throttled, the log shows a notice and only the task's own stream. A running task that hasn't deferred
is read without the call. Other tasks list their streams when their state or triggerer changes, and at most
once a minute otherwise, rather than on every refresh.

.. note::
    Because ``PutLogEvents`` has no idempotency token, a retry after a lost network response can leave
    duplicate events in CloudWatch itself (visible in CloudWatch Logs Insights or metric filters).
    When reading a stream, Airflow drops events that repeat the same millisecond timestamp and message,
    so legitimately identical lines logged within the same millisecond may be shown once.

These options can be set through ``[logging] remote_task_handler_kwargs``:

* ``log_level``: send only records at or above this level to Cloudwatch, for example ``{"log_level": "WARNING"}``.
  Records below it are never written to Cloudwatch, only to the local log file, so
  ``[logging] delete_local_logs`` deletes them for good. With ``[logging] delete_local_logs`` off, the default,
  all of an asset watcher's rotated log files are kept, and Airflow never removes them, not even after the
  trigger is deleted, so the triggerer's disk needs a log groomer.
* ``write_to_cloudwatch``: set ``{"write_to_cloudwatch": false}`` to send nothing to Cloudwatch, for when
  something else, such as Fluent Bit, ships the local log files there. Logs already in Cloudwatch can still be
  read. The local log files are then kept even with ``[logging] delete_local_logs``, so the shipper can finish
  reading them, and deleting them is up to it. For Airflow to read the logs, the shipper has to name each log
  stream after the log file's path relative to ``[logging] base_log_folder``, with ``:`` replaced by ``_``.
* ``send_interval``: maximum number of seconds watchtower waits before sending a queued batch of log events
  to CloudWatch (default ``5``). Accepts a positive int or float, for example ``{"send_interval": 15}``.
* ``trigger_log_group_arn``: send asset watcher trigger logs (``triggers/trigger_id=<id>/``) to a separate
  log group in the same region, for example
  ``{"trigger_log_group_arn": "arn:aws:logs:<region name>:<account id>:log-group:<trigger group name>"}``.
  Task logs and deferred task trigger logs remain in the main log group. Reads under ``triggers/`` list both
  the main log group and the trigger log group so watcher logs written before enabling this option remain
  visible.
