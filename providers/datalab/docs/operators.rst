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

Datalab Operators
=================

The Datalab operators send a document to `Datalab <https://www.datalab.to/>`__, wait for the
result and push a small summary of it to XCom. Each one uses a
:ref:`Datalab connection <howto/connection:datalab>`, ``datalab_default`` unless you set
``datalab_conn_id``.

The examples on this page come from one example Dag, which also shows how a task reads another
task's output.

Prerequisite
------------

Create a :ref:`Datalab connection <howto/connection:datalab>` that holds your Datalab API key.

Behaviour shared by every operator
----------------------------------

Input document
""""""""""""""

Pass exactly one of ``file_url`` and ``file_path``:

* ``file_url`` is an ``http(s)://`` URL that Datalab downloads itself, or a ``datalab://file-...``
  reference to a file already uploaded to Datalab. Files uploaded to Datalab are kept until
  deleted, and the operators only delete files they uploaded themselves. If a Dag uploads a file
  itself, delete it with the SDK's ``delete_file()`` once the job has finished, or pass an
  ``http(s)://`` URL instead, which leaves nothing stored at Datalab.
* ``file_path`` is a file the worker uploads. It is a local path, an object storage URI such as
  ``s3://bucket/report.pdf``, or an :class:`~airflow.sdk.ObjectStoragePath`. A file in object
  storage is downloaded to the worker's disk first, keeping its name, because Datalab detects the
  file type from the name.

The extract and segment operators can take ``checkpoint_id`` in ``options`` instead of a file, to
reuse the parse of an earlier convert. Pass a checkpoint or a file, not both.

.. _howto/operator:datalab-data-residency:

Data residency
""""""""""""""

Teams with a data residency region, such as the EU, can't send a ``file_path`` document with
the request: the Datalab API refuses it with a 403 error. The operators upload the document to
Datalab storage first, and submit the stored file's ``datalab://`` reference instead, when either:

* ``processing_location`` is set, in ``options`` for the convert, extract and segment
  operators, or as the ``processing_location`` argument of the pipeline operator. The upload
  goes to the same region as the job.
* the connection's extra sets ``direct_upload`` to ``true``. Turn it on for a team with a data
  residency region that doesn't set ``processing_location``: the upload and the job then use the
  team's region. See :ref:`howto/connection:datalab`.

Otherwise the document is sent with the request. A ``file_url`` is never uploaded: an
``http(s)://`` URL that Datalab can read, such as a presigned URL, works in every region and
needs no upload.

The task deletes the file it uploaded once the job has finished, whether the job succeeded or
failed, and when the API refused to submit the job. On Airflow 3.3 and later, with durable
execution, the task also stores the file's ID next to the job's, so a retry that reconnects to the
job deletes the file once the job has finished. A retry that submits the document again, because
the stored job failed or Datalab no longer has it, first deletes the file the earlier job used.

In the cases below the task can't delete the file safely, or doesn't get the chance. Unless a
retry reconnects to the job, the file stays in Datalab storage until you delete it with the SDK's
``delete_file()``:

* The job may still be running: the wait timed out, or checking the job's status
  failed. The task logs a warning with the file's ID.
* Submitting the job failed in a way that means the API may have accepted it. The task logs a
  warning with the file's ID.
* The triggerer couldn't finish the wait, and Airflow's backstop deferral timeout
  (``wait_timeout`` plus one hour) fired, or the trigger itself failed. The task no longer knows
  about the file: its ID is in the task's earlier log line ``Uploaded <name> to Datalab storage as
  file <id>``.
* The task was killed, or its worker crashed, before the job finished. The file's ID is in the
  same earlier log line. If the task stopped after submitting the job but before storing its ID,
  a retry submits the document again and logs a warning with the earlier file's ID.
* The upload itself failed partway and the SDK couldn't delete the unfinished file. The task logs
  a warning with the file's ID.

To keep a document in Datalab storage, for example to send it to several jobs, upload it
yourself with the hook and pass its ``datalab://`` reference as ``file_url``. The operators
delete only the files they uploaded, so they leave a file passed this way in place:

.. code-block:: python

    @task
    def upload_document() -> str:
        client = DatalabHook().get_conn()
        uploaded = client.upload_files("/data/report.pdf", processing_location="eu")
        return uploaded.reference


    DatalabConvertOperator(
        task_id="convert",
        file_url=upload_document(),
        options={"processing_location": "eu"},
    )

Output
""""""

The convert, extract and segment operators return a dict with ``request_id``, ``check_url``,
``status``, ``success``, ``output_format``, ``page_count``, ``parse_quality_score``,
``cost_breakdown``, ``checkpoint_id``, ``content``, ``content_omitted`` and ``output_path``.

``content`` is the part of the result that downstream tasks usually need: the converted
document, the extracted data or the segments. XCom is stored in the metadata database by
default, so content larger than ``max_xcom_content_bytes`` (64 KiB as JSON, by default) is left
out and ``content_omitted`` is ``True``. Images, including those inside the blocks of ``json``
and ``chunks``, are never pushed to XCom.

To keep the full result, set ``output_path`` to a local path or an object storage URI. The
operator streams the result JSON to the worker's disk, writes it there, and leaves ``content``
out of XCom. Missing directories of a local ``output_path`` are created. With ``output_path``,
``checkpoint_id`` is not available.

Waiting
"""""""

By default an operator waits on the worker, checking the job every ``poll_interval`` seconds (5).
``wait_timeout`` (one day) limits the time spent waiting between checks, not the checks
themselves: the time each check takes comes on top of it, and the last check runs once
``wait_timeout`` has passed. A job that any check finds finished, including that last one, is
used rather than timed out. The document operators round ``wait_timeout`` up to a multiple of
``poll_interval``, because the SDK counts the wait in checks: with ``wait_timeout=10`` and
``poll_interval=4`` they wait 12 seconds, the pipeline operator 10. Set the task's
``execution_timeout`` when you need a hard limit on the whole task.

With ``deferrable=True``, the task hands the wait to the triggerer and frees its worker slot. The
trigger only checks the job's status; when the job finishes, the task resumes on a worker and
downloads the result once. The trigger measures ``wait_timeout`` from when the task defers,
time spent in checks included, and never sleeps past that deadline, even when ``poll_interval`` is
longer. Its final check is the one that wakes at the deadline, or one already running when the
deadline passes; a job that check finds finished is used, and otherwise the task handles the
timeout as it does on a worker. Airflow's own
deferral timeout is set an hour later, as a backstop for a triggerer that can't finish the wait;
if it fires, the task fails the same way. ``deferrable`` defaults to the
``[operators] default_deferrable`` option.

Retries and billing
"""""""""""""""""""

Datalab bills each submitted document, so once a document is submitted, an error the operator
raises never uses the task's ``retries`` when a retry would submit the document again: the task
fails without using its retries instead. To run it again, clear the task.

On Airflow 3.3 and later, the operator stores the request's check URL, or the pipeline's execution
ID, in the task's state store before it waits. A retried task reconnects to that request: it waits
for it if it is still running, or takes its result if it has finished, instead of submitting the
document again. If the stored request failed, or Datalab no longer has it, the retry submits
again. Below Airflow 3.3, which has no task state store, and with ``durable=False``, a retry
can't reconnect, so these errors fail the task without retrying. A try that starts anyway, because
the worker crashed or the task was killed, submits the document again.

How each outcome fails the task:

* **The job failed:** :class:`~airflow.providers.datalab.exceptions.DatalabRequestFailedError`,
  without using the retries. Datalab has already processed the document.
* **Datalab answers 404 while the task waits:**
  :class:`~airflow.providers.datalab.exceptions.DatalabResultNotFoundError`, without using the
  retries. The result may have expired or been deleted, or the ID may belong to another team.
* **The job is still running after** ``wait_timeout``:
  :class:`~airflow.providers.datalab.exceptions.DatalabWaitTimeoutError`, so the retries apply and
  the next try reconnects to the job. Without durable execution, the task fails without using its
  retries instead. Deferred tasks behave the same way, including when Airflow's backstop deferral
  timeout fires.
* **The worker reaches** ``execution_timeout``: before submission, the task can retry. Once the
  operator starts submitting the document, it fails without retrying unless Airflow has stored
  the job ID for a retry to reconnect. Datalab may have accepted the job even if the worker timed
  out before receiving the ID. Check Datalab before clearing the task.
* **The trigger itself fails,** for example on an unexpected error: Airflow's ``TaskDeferralError``,
  so the retries apply and the next try reconnects to the job. Without durable execution, the task
  fails without using its retries instead.
* **Writing the result fails,** to ``output_path`` or to the worker's disk on the way there: the
  error as it is, so the retries apply and the next try takes the finished job's result again. Without durable execution, the task
  fails without using its retries instead.
* **An error another try cannot fix,** such as an invalid API key or a rejected request: without
  using the retries.
* **An error that may pass,** such as a rate limit, a timeout or a server error: while the task
  waits, the status check is tried again. Otherwise, or if the error persists, it is raised as it
  is, so the retries apply. Once the job is submitted, that holds only with durable execution;
  without it, the task fails without using its retries.

Killing a task, or marking it failed while it waits, does not stop its Datalab job: the job keeps
running and is billed. On Airflow 3.3 and later, the next try reconnects to it.

Templating
""""""""""

``file_url``, ``file_path``, ``options``, ``output_path`` and ``datalab_conn_id`` are templated
(for the pipeline operator, also ``pipeline_id``, ``page_range`` and ``checkpoint_id``). Every
string inside an ``options`` dictionary is rendered with Jinja; an options object, such as a
``ConvertOptions``, is passed as it is, so use the dictionary form to template options. An operator pushes its output as one XCom, so
read a field of it with Jinja, as the extract example below does, rather than with
``task.output["field"]``, which looks for an XCom of that name.

.. _howto/operator:DatalabConvertOperator:

Convert a document
------------------

Use :class:`~airflow.providers.datalab.operators.datalab.DatalabConvertOperator` to convert a
document to markdown, HTML, JSON or chunks. ``options`` is a ``datalab_sdk.ConvertOptions``, or a
dict of its fields. Set ``save_checkpoint`` to get a ``checkpoint_id`` that later extract and
segment requests can use instead of parsing the document again.

.. exampleinclude:: /../tests/system/datalab/example_datalab.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_datalab_convert]
    :end-before: [END howto_operator_datalab_convert]

When ``output_format`` names several formats, ``content`` is a dict keyed by format. The next
example writes the full result to storage instead of pushing it to XCom:

.. exampleinclude:: /../tests/system/datalab/example_datalab.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_datalab_convert_output_path]
    :end-before: [END howto_operator_datalab_convert_output_path]

.. _howto/operator:DatalabExtractOperator:

Extract structured data
-----------------------

Use :class:`~airflow.providers.datalab.operators.datalab.DatalabExtractOperator` to extract data
that matches a JSON schema. ``options`` is a ``datalab_sdk.ExtractOptions``, or a dict of its
fields, that sets ``page_schema`` or ``schema_id``. ``content`` holds the extracted data.

This example passes no file: it reuses the convert task's checkpoint, which it reads from that
task's output with Jinja. The convert task must set ``save_checkpoint``; without it, its
``checkpoint_id`` is ``None``, which Jinja renders as the string ``"None"``, and Datalab rejects
the request.

.. exampleinclude:: /../tests/system/datalab/example_datalab.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_datalab_extract]
    :end-before: [END howto_operator_datalab_extract]

A downstream task reads the extracted data from the operator's output:

.. exampleinclude:: /../tests/system/datalab/example_datalab.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_datalab_use_output]
    :end-before: [END howto_operator_datalab_use_output]

.. _howto/operator:DatalabSegmentOperator:

Split a document into segments
------------------------------

Use :class:`~airflow.providers.datalab.operators.datalab.DatalabSegmentOperator` to split a
document into the sections a ``segmentation_schema`` describes. ``options`` is a
``datalab_sdk.SegmentOptions``, or a dict of its fields. ``content`` holds the segmentation
results. This example waits in the triggerer:

.. exampleinclude:: /../tests/system/datalab/example_datalab.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_datalab_segment]
    :end-before: [END howto_operator_datalab_segment]

.. _howto/operator:DatalabRunPipelineOperator:

Run a pipeline
--------------

Use :class:`~airflow.providers.datalab.operators.datalab.DatalabRunPipelineOperator` to run a
saved Datalab pipeline on a document. ``version`` picks the pipeline version (``None`` runs the
active version and ``0`` the draft), and ``checkpoint_id`` reuses the parse of an earlier run.

The operator returns ``execution_id``, ``pipeline_id``, ``pipeline_version``, ``status``,
``steps`` and ``output_path``. Each step lists its ``step_index``, ``step_type``, ``status``,
``checkpoint_id`` and ``error_message``. Set ``output_path`` to write the result of the
pipeline's last step as JSON.

The task fails when the execution ends ``failed`` or ``completed_with_errors``. An execution that
ends ``needs_review`` counts as finished, because its output is ready.

.. exampleinclude:: /../tests/system/datalab/example_datalab.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_datalab_run_pipeline]
    :end-before: [END howto_operator_datalab_run_pipeline]

Call other endpoints with the hook
----------------------------------

For an endpoint that has no operator, call the
`Datalab Python SDK <https://github.com/datalab-to/sdk>`__ client that
:class:`~airflow.providers.datalab.hooks.datalab.DatalabHook` returns. Keep what the task returns
small, because it goes to XCom:

.. exampleinclude:: /../tests/system/datalab/example_datalab.py
    :language: python
    :dedent: 4
    :start-after: [START howto_hook_datalab]
    :end-before: [END howto_hook_datalab]

Reference
---------

For the request options, see the
`Datalab Python SDK <https://github.com/datalab-to/sdk>`__ and the
`Datalab documentation <https://documentation.datalab.to/>`__.
