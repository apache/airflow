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


.. contents:: Table of Contents
    :depth: 2

.. _howto/operator:kubernetespodoperator:

KubernetesPodOperator
=====================

The :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` allows
you to create and run Pods on a Kubernetes cluster.

.. note::
  If you use a managed Kubernetes consider using a specialize KPO operator as it simplifies the Kubernetes authorization process :

  - :ref:`GKEStartPodOperator <howto/operator:GKEStartPodOperator>` operator for `Google Kubernetes Engine <https://cloud.google.com/kubernetes-engine/>`__,

  - :ref:`EksPodOperator <howto/operator:EksPodOperator>` operator for `AWS Elastic Kubernetes Engine <https://aws.amazon.com/eks/>`__.

.. note::
  The :doc:`Kubernetes executor <kubernetes_executor>` is **not** required to use this operator.

How does this operator work?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^
The :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` uses the
Kubernetes API to launch a pod in a Kubernetes cluster. By supplying an
image URL and a command with optional arguments, the operator uses the Kube Python Client to generate a Kubernetes API
request that dynamically launches those individual pods.
Users can specify a kubeconfig file using the ``config_file`` parameter, otherwise the operator will default
to ``~/.kube/config``.

The :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` enables task-level
resource configuration and is optimal for custom Python
dependencies that are not available through the public PyPI repository. It also allows users to supply a template
YAML file using the ``pod_template_file`` parameter.
Ultimately, it allows Airflow to act a job orchestrator - no matter the language those jobs are written in.

OpenLineage pod identities
^^^^^^^^^^^^^^^^^^^^^^^^^^

When the optional OpenLineage provider and client are installed and OpenLineage emission is enabled,
``KubernetesPodOperator`` reports the pod it launches or actually reattaches to as **workload** identity.
This is distinct from the **worker** pod running the Airflow task. The worker can be in a different
namespace or cluster, or need not be a Kubernetes pod at all.

The workload identity uses the standard OpenLineage ``tags`` run facet
(``openlineage.client.facet_v2.tags_run.TagsRunFacet``), with exactly these two entries from this operator:

.. code-block:: json

    {
      "tags": [
        {
          "key": "airflow.workload.pod.name",
          "value": "actual-workload-pod-name",
          "source": "KubernetesPodOperator"
        },
        {
          "key": "airflow.workload.pod.namespace",
          "value": "actual-workload-namespace",
          "source": "KubernetesPodOperator"
        }
      ]
    }

The client supplies the published, immutable standard
`TagsRunFacet schema <https://openlineage.io/spec/facets/1-0-0/TagsRunFacet.json>`__; this is not a
custom facet. The initial ``START`` event omits workload identity because pod submission has not
yet happened. Normal worker-side ``COMPLETE`` and ``FAIL`` extraction includes these tags only
when both the actual pod name and namespace are known. Failed creation does not report the
requested pod name or a namespace default as if a pod had been created.
If the creation response has no pod or no metadata, optional OpenLineage capture omits workload
identity. This does not make an incomplete response valid for execution or required durable
identity persistence.

Execution uses the pod returned by Kubernetes, including server-generated names, for polling,
XCom pod identity, cleanup, and deferral. The original request manifest remains separate.

Identity is captured from the successful Kubernetes creation response, an actual reattachment,
or the existing trigger event on deferrable re-entry. It remains available after normal pod cleanup
and when a pod has already been deleted before re-entry (including a ``404`` response). The feature
does not change whether those execution paths succeed or fail. Each execution attempt resets its
in-memory identity; mapped task instances have separate identities. A retry may report the same
pod only if the operator actually reattaches to it. No XCom fallback is used to recover identity
from another attempt or mapped task instance.

This metadata adds no Kubernetes API lookups, cluster enumeration, or RBAC permissions. It does
not change submission, cleanup, retries, or deferral. Ordinary KubernetesPodOperator import and
execution do not require installing OpenLineage. Terminal events emitted outside the executing
worker's normal completion or failure path, such as scheduler-side external failure handling or
an abrupt worker loss, are not guaranteed to have workload tags. The triggerer does not emit this
operator facet itself; the resumed worker extracts it.

Worker identity remains separate in the OpenLineage ``environmentVariables`` run facet: opt in
to ``POD_NAME`` and ``POD_NAMESPACE`` in the OpenLineage environment-variable configuration and
populate those variables on task-running workers using the Kubernetes Downward API. These values
identify the worker, not the launched workload; do not substitute scheduler or triggerer pod
variables. Workload tags do not enable worker environment-variable collection globally.

Workload pod tags apply to ``KubernetesPodOperator`` and its pod-launching subclasses.
These tags do not apply to ``KubernetesJobOperator`` or ``SparkKubernetesOperator``.

Debugging KubernetesPodOperator
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

You can print out the Kubernetes manifest for the pod that would be created at runtime by calling
:meth:`~.KubernetesPodOperator.dry_run` on an instance of the operator.

.. code-block:: python

    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

    k = KubernetesPodOperator(
        name="hello-dry-run",
        image="debian",
        cmds=["bash", "-cx"],
        arguments=["echo", "10"],
        labels={"foo": "bar"},
        task_id="dry_run_demo",
        do_xcom_push=True,
    )

    k.dry_run()

Pod events in the task log
^^^^^^^^^^^^^^^^^^^^^^^^^^

While the operator waits for the pod to leave the ``Pending`` phase, it reads the Kubernetes events of the pod
(polling every ``startup_check_interval_seconds`` in synchronous mode) and writes them to the task log
(scheduling, image pull, container start, and warnings such as ``FailedScheduling``). This logging is
best-effort: if the events API fails, the operator logs one warning, stops reading events, and the task
continues.

In synchronous mode each poll is a ``list`` of ``Event`` objects with a field selector. Deferrable
mode keeps a watch open instead, which costs less but still makes the API server read the namespace
events each time the watch (re)starts before the first event was seen. The Kubernetes API server
disables its watch cache for ``Event`` objects by default, so every list is an ``etcd`` read of all
events in the namespace that is filtered afterwards. On clusters that run thousands of short-lived
pods in one namespace this adds noticeable API server load.
Keeping unrelated high-churn pods (for example Spark executors) in a separate namespace reduces the cost.

To turn it off, set ``log_events_on_startup=False``. The parameter is honoured by ``KubernetesPodOperator``,
``KubernetesPodTrigger``, ``@task.kubernetes`` and ``@task.kubernetes_cmd``. In deferrable mode the opt-out
is sent to the trigger, so the triggerer needs a provider version that knows the parameter. ``GKEStartPodOperator`` and
``EksPodOperator`` apply it in synchronous mode only; in deferrable mode their own triggers do not receive
it yet. It is separate from ``log_events_on_failure``, which controls the one-shot read of events after a
failure.

.. Forwarding the parameter to the GKE and EKS triggers is tracked at
   https://github.com/apache/airflow/issues/75014

.. code-block:: python

    KubernetesPodOperator(
        task_id="no_startup_events",
        name="no-startup-events",
        namespace="default",
        image="debian",
        log_events_on_startup=False,
    )

Argument precedence
^^^^^^^^^^^^^^^^^^^

When KPO defines the pod object, there may be overlap between the :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` arguments.
In general, the order of precedence is KPO field-specific arguments (e.g., ``secrets``, ``cmds``, ``affinity``), more general templates ``full_pod_spec``, ``pod_template_file``, ``pod_template_dict``,  and followed by ``V1Pod``, by default.

For ``namespace``, if namespace is not provided via any of these methods, then we'll first try to
get the current namespace (if the task is already running in kubernetes) and failing that we'll use
the ``default`` namespace.

For pod name, if not provided explicitly, we'll use the task_id. A random suffix is added by default so the pod
name is not generally of great consequence.

How to use cluster ConfigMaps, Secrets, and Volumes with Pod?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To add ConfigMaps, Volumes, and other Kubernetes native objects, we recommend that you import the Kubernetes model API
like this:

.. code-block:: python

  from kubernetes.client import models as k8s

With this API object, you can have access to all Kubernetes API objects in the form of python classes.
Using this method will ensure correctness
and type safety. While we have removed almost all Kubernetes convenience classes, we have kept the
:class:`~airflow.providers.cncf.kubernetes.secret.Secret` class to simplify the process of generating secret volumes/env variables.

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes.py
    :language: python
    :start-after: [START howto_operator_k8s_cluster_resources]
    :end-before: [END howto_operator_k8s_cluster_resources]

Difference between ``KubernetesPodOperator`` and Kubernetes object spec
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
The :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` can be considered
a substitute for a Kubernetes object spec definition that is able
to be run in the Airflow scheduler in the Dag context. If using the operator, there is no need to create the
equivalent YAML/JSON object spec for the Pod you would like to run.
The YAML file can still be provided with the ``pod_template_file`` or even the Pod Spec constructed in Python via
the ``full_pod_spec`` parameter which requires a Kubernetes ``V1Pod``.

How to use private images (container registry)?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
By default, the :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` will
look for images hosted publicly on Dockerhub.
To pull images from a private registry (such as ECR, GCR, Quay, or others), you must create a
Kubernetes Secret that represents the credentials for accessing images from the private registry that is ultimately
specified in the ``image_pull_secrets`` parameter.

Create the Secret using ``kubectl``:

.. code-block:: none

    kubectl create secret docker-registry testquay \
        --docker-server=quay.io \
        --docker-username=<Profile name> \
        --docker-password=<password>

Then use it in your pod like so:

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes.py
    :language: python
    :start-after: [START howto_operator_k8s_private_image]
    :end-before: [END howto_operator_k8s_private_image]

Also for this action you can use operator in the deferrable mode:

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_async.py
    :language: python
    :start-after: [START howto_operator_k8s_private_image_async]
    :end-before: [END howto_operator_k8s_private_image_async]

Example to fetch and display container log periodically

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_async.py
    :language: python
    :start-after: [START howto_operator_async_log]
    :end-before: [END howto_operator_async_log]


Pod cleanup on kill
^^^^^^^^^^^^^^^^^^^

The ``on_kill_action`` parameter controls what happens to the Kubernetes pod when a
running task is killed (e.g. manually marked as success or failed from the Airflow UI).
It accepts the same enum-style string values as ``on_finish_action``:

- ``"delete_pod"`` (default) — the pod is deleted when the task is killed.
- ``"keep_pod"`` — the pod is left running when the task is killed.

In **sync mode**, ``on_kill_action`` gates the ``on_kill`` callback.

In **deferrable mode**, ``on_kill_action`` is forwarded to the trigger. When the trigger
is cancelled (e.g. the deferred task is manually marked as success or failed), the action
is applied. The ``on_finish_action`` parameter is **not** consulted during a kill — it only
governs cleanup after normal task completion.

If you want to prevent the pod from being deleted when a task is killed (for example,
for debugging), set ``on_kill_action="keep_pod"``:

.. code-block:: python

    k = KubernetesPodOperator(
        task_id="long_running_task",
        image="my-image:latest",
        on_finish_action="delete_pod",
        on_kill_action="keep_pod",  # pod will NOT be deleted when the task is killed
    )

The ``termination_grace_period`` parameter is also respected during cleanup, giving the
pod time to shut down gracefully before being forcefully terminated.

Durable execution
^^^^^^^^^^^^^^^^^

If the worker running ``KubernetesPodOperator`` dies while the pod is still running (e.g. the
worker is preempted or crashes) and the task is retried, the operator can reattach to the pod
that is already running instead of creating a duplicate. This is controlled by the ``durable``
parameter, which defaults to ``True``.

On Airflow 3.3+, ``durable=True`` persists the running pod's identity (name, namespace) to
:doc:`task state store <apache-airflow:core-concepts/task-state-store>` before the operator starts
waiting on it. On retry, the operator reads this identity back and reconnects directly to that
specific pod -- the reconnect step uses this persisted identity instead of a label search.

If no identity has been persisted yet to the task state store - either because this is the first attempt, or because the
worker crashed in the narrow window after the pod was created but before its identity could be
persisted, the operator falls back to the same label search ``reattach_on_restart`` has always
used, so a running pod from a prior attempt is still found and reattached to rather than
duplicated. Once an identity is persisted, subsequent retries skip the label search entirely.

By default, a try interrupted by ``execution_timeout`` deletes the pod (per ``on_finish_action``), so the retry
starts a fresh pod. To let the retry reattach instead, set ``on_kill_action="keep_pod"``: the pod is left running
and is not marked as already checked. On the last try no retry follows, so the pod is cleaned up as usual.
With a ``retry_policy`` set, the pod is cleaned up on timeout as well, since the policy may not retry.
If the retry never starts, for example because ``dagrun_timeout`` passes during ``retry_delay`` or the task
is marked failed while up for retry, nothing cleans up the kept pod and it runs until it finishes. Set
``active_deadline_seconds`` to bound it, long enough for the whole job across tries, since Kubernetes counts it
from the pod's start and the retry reattaches to the same pod.
A clear also reattaches to a kept pod: the cleared run finds it like a retry would, and with
``do_xcom_push=False`` a pod that already succeeded marks the cleared task successful without running it again.
Delete the pod before clearing to start the work over.
This applies to sync mode with ``durable=True`` (or ``reattach_on_restart=True`` below Airflow 3.3) only.

To always create a fresh pod on retry rather than reattaching, set ``durable=False``:

.. code-block:: python

    k = KubernetesPodOperator(
        task_id="task",
        image="my-image:latest",
        durable=False,
    )

Durable execution requires Airflow 3.3 or newer, since it relies on the task state store. Below
3.3, ``durable`` has no effect at all: setting it explicitly only emits a warning, and its value is
ignored either way. The deprecated ``reattach_on_restart`` parameter (default ``True``) is the
only lever there, and it falls back to the same label-search reattach behavior this operator has
always used -- unchanged from before this feature existed.

The persisted pod identity is only removed by ``airflow state-store clean`` (retention-based) or,
when ``[state_store] clear_on_success`` is enabled (``False`` by default), automatically as soon as
the task instance succeeds -- see the :doc:`task state store <apache-airflow:core-concepts/task-state-store>`
docs. If a task's ``retry_delay`` is longer than ``[state_store] default_retention_days`` (30 days by
default) and cleanup runs in between, the pod identity won't be there for the next retry, and the
operator falls back to the label-search bootstrap path instead of reconnecting directly. This isn't
necessarily a duplicate, the label search can often still find the same pod, but it loses the
unambiguous reconnect and reopens exposure to ``FoundMoreThanOnePodFailure`` if a genuine duplicate
pod exists by then. Avoid running cleanup on a schedule shorter than your longest ``retry_delay``.

``durable`` supersedes the deprecated ``reattach_on_restart`` parameter on Airflow 3.3+, where
passing ``reattach_on_restart`` still works and maps its value onto ``durable``. Below 3.3,
``reattach_on_restart`` remains the only working option, since ``durable`` is a no-op there.
Either way, passing it emits an ``AirflowProviderDeprecationWarning``, since the parameter will be
removed once this provider's minimum supported Airflow version reaches 3.3.

How does XCom work?
^^^^^^^^^^^^^^^^^^^
The :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` handles
XCom values differently than other operators. In order to pass a XCom value
from your Pod you must specify the ``do_xcom_push`` as ``True``. This will create a sidecar container that runs
alongside the Pod. The Pod must write the XCom value into this location at the ``/airflow/xcom/return.json`` path.

.. note::
  An invalid json content will fail, example ``echo 'hello' > /airflow/xcom/return.json`` fail and  ``echo '\"hello\"' > /airflow/xcom/return.json`` work

.. note::
  In clusters that enforce Pod Security Standards or admission policies (e.g. OPA/Gatekeeper), the injected
  XCom sidecar container may be rejected unless it declares a security context. Set a cluster-wide default via
  the ``xcom_sidecar_container_security_context`` field on the Kubernetes connection, or override it per task
  with the ``xcom_sidecar_container_security_context`` argument of ``KubernetesPodOperator``.


See the following example on how this occurs:

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes.py
    :language: python
    :start-after: [START howto_operator_k8s_write_xcom]
    :end-before: [END howto_operator_k8s_write_xcom]
.. note::
  XCOMs will be pushed only for tasks marked as ``State.SUCCESS``.

Also for this action you can use operator in the deferrable mode:

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_async.py
    :language: python
    :start-after: [START howto_operator_k8s_write_xcom_async]
    :end-before: [END howto_operator_k8s_write_xcom_async]


Run command in KubernetesPodOperator from TaskFlow
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
With the usage of the ``@task.kubernetes_cmd`` decorator, you can run a command returned by a function
in a ``KubernetesPodOperator`` simplifying it's connection to the TaskFlow.

Difference between ``@task.kubernetes`` and ``@task.kubernetes_cmd``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
``@task.kubernetes`` decorator is designed to run a Python function inside a Kubernetes pod using KPO.
It does this by serializing the function into a temporary Python script that is executed inside the container.
This is well-suited for cases where you want to isolate Python code execution and manage complex dependencies,
as described in the :doc:`TaskFlow documentation <apache-airflow:tutorial/taskflow>`.

In contrast, ``@task.kubernetes_cmd`` decorator allows the decorated function to return
a shell command (as a list of strings), which is then passed as cmds or arguments to
``KubernetesPodOperator``.
This enables executing arbitrary commands available inside a Kubernetes pod --
without needing to wrap it in Python code.

A key benefit here is that Python excels at composing and templating these commands.
Shell commands can be dynamically generated using Python's string formatting, templating,
extra function calls and logic. This makes it a flexible tool for orchestrating complex pipelines
where the task is to invoke CLI-based operations in containers without the need to leave
a TaskFlow context.

How does this decorator work?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
See the following examples on how the decorator works:

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_cmd_decorator.py
    :language: python
    :start-after: [START howto_decorator_kubernetes_cmd]
    :end-before: [END howto_decorator_kubernetes_cmd]

Include error message in email alert
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Any content written to ``/dev/termination-log`` will be retrieved by Kubernetes and
included in the exception message if the task fails.

.. code-block:: python

    k = KubernetesPodOperator(
        task_id="test_error_message",
        image="alpine",
        cmds=["/bin/sh"],
        arguments=["-c", "echo hello world; echo Custom error > /dev/termination-log; exit 1;"],
        name="test-error-message",
        email="airflow@example.com",
        email_on_failure=True,
    )


Read more on termination-log `here <https://kubernetes.io/docs/tasks/debug/debug-application/determine-reason-pod-failure/>`__.

KubernetesPodOperator callbacks
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` supports different
callbacks that can be used to trigger actions during the lifecycle of the pod. In order to use them, you need to
create a subclass of :class:`~airflow.providers.cncf.kubernetes.callbacks.KubernetesPodOperatorCallback` and override
the callbacks methods you want to use. Then you can pass your callback class to the operator using the ``callbacks``
parameter.

The following callbacks are supported:

* on_sync_client_creation: called after creating the sync client
* on_pod_manifest_created: called after the pod manifest is built but before the pod is created
* on_pod_creation: called after creating the pod
* on_pod_starting: called after the pod starts
* on_pod_completion: called when the pod completes
* on_pod_teardown: called after the completion callbacks but before the pod is deleted
* on_pod_cleanup: called after cleaning/deleting the pod
* on_operator_resuming: when resuming the task from deferred state
* progress_callback: called on each line of containers logs

In deferrable mode the operator invokes ``on_pod_manifest_created``, ``on_pod_creation``,
``on_operator_resuming``, ``on_pod_completion``, ``on_pod_teardown`` and ``on_pod_cleanup``.
``on_pod_starting`` is not invoked, because the triggerer -- not the operator -- observes pod
startup. The ``mode`` argument is currently always ``sync``.

Example:
~~~~~~~~
.. code-block:: python

    import kubernetes.client as k8s
    import kubernetes_asyncio.client as async_k8s

    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
    from airflow.providers.cncf.kubernetes.callbacks import KubernetesPodOperatorCallback


    class MyCallback(KubernetesPodOperatorCallback):
        @staticmethod
        def on_pod_creation(*, pod: k8s.V1Pod, client: k8s.CoreV1Api, mode: str, **kwargs) -> None:
            client.create_namespaced_service(
                namespace=pod.metadata.namespace,
                body=k8s.V1Service(
                    metadata=k8s.V1ObjectMeta(
                        name=pod.metadata.name,
                        labels=pod.metadata.labels,
                        owner_references=[
                            k8s.V1OwnerReference(
                                api_version=pod.api_version,
                                kind=pod.kind,
                                name=pod.metadata.name,
                                uid=pod.metadata.uid,
                                controller=True,
                                block_owner_deletion=True,
                            )
                        ],
                    ),
                    spec=k8s.V1ServiceSpec(
                        selector=pod.metadata.labels,
                        ports=[
                            k8s.V1ServicePort(
                                name="http",
                                port=80,
                                target_port=80,
                            )
                        ],
                    ),
                ),
            )


    k = KubernetesPodOperator(
        task_id="test_callback",
        image="alpine",
        cmds=["/bin/sh"],
        arguments=["-c", "echo hello world; echo Custom error > /dev/termination-log; exit 1;"],
        name="test-callback",
        callbacks=MyCallback,
    )

Passing secrets
^^^^^^^^^^^^^^^

Never use environment variables to pass secrets (for example connection authentication information) to
Kubernetes Pod Operator. Such environment variables will be visible to anyone who has access
to see and describe PODs in Kubernetes. Instead, pass your secrets via native Kubernetes ``Secrets`` or
use Connections and Variables from Airflow. For the latter, you need to have ``apache-airflow`` package
installed in your image in the same version as Airflow you run your Kubernetes Pod Operator from).

Reference
^^^^^^^^^
For further information, look at:

* `Kubernetes Documentation <https://kubernetes.io/docs/home/>`__
* `Pull an Image from a Private Registry <https://kubernetes.io/docs/tasks/configure-pod-container/pull-image-private-registry/>`__

.. _howto/operator:KubernetesPodExecOperator:

KubernetesPodExecOperator
=========================

The :class:`~airflow.providers.cncf.kubernetes.operators.pod_exec.KubernetesPodExecOperator`
executes a command in a running container of an existing Kubernetes Pod. It does not create,
restart, or delete the target Pod.

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_pod_exec.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_k8s_pod_exec]
    :end-before: [END howto_operator_k8s_pod_exec]

Commands are executed directly rather than through a shell. Include a shell explicitly when using
pipes, redirects, variable expansion, or other shell features.
Standard output and standard error are streamed to the task log. Set ``do_xcom_push=True`` to also
return standard output through XCom. Captured output is limited to 49,344 UTF-8 bytes by default;
use ``max_xcom_output_size`` to configure a different finite limit. The task fails instead of
returning truncated output when the limit is exceeded.

The target Pod and container must already be running. When ``container_name`` is omitted, the
operator uses the ``kubectl.kubernetes.io/default-container`` annotation when present, or the
first container otherwise. API-visible static Pods are supported through their mirror Pod name;
components that are not exposed by the Kubernetes API cannot be targeted. The Kubernetes connection
requires ``get`` access to ``pods`` and ``pods/exec``; see :doc:`kubernetes_rbac`.

If the task or its worker stops while the command is running, Airflow closes the exec connection
but does not modify the target Pod. Kubernetes cannot always determine whether a command completed
before a connection failure, so configure task retries only when the command is safe to repeat.

SparkKubernetesOperator
==========================
The :class:`~airflow.providers.cncf.kubernetes.operators.spark_kubernetes.SparkKubernetesOperator` allows
you to create and run spark job on a Kubernetes cluster. It is based on `spark-on-k8s-operator <https://github.com/GoogleCloudPlatform/spark-on-k8s-operator>`__ project.

This operator simplifies the interface and accepts different parameters to configure and run spark application on Kubernetes.
Similar to the KubernetesOperator, we have added the logic to wait for a job after submission,
manage error handling, retrieve logs from the driver pod and the ability to delete a spark job.
It also supports out-of-the-box Kubernetes functionalities such as handling of volumes, config maps, secrets, etc.


How does this operator work?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^
The operator initiates a Spark task by generating a SparkApplication Custom Resource Definition (CRD) within Kubernetes.
This SparkApplication task subsequently generates driver and required executor pods, using the parameters specified by the user.
The operator continuously monitors the task's progress until it either succeeds or fails.
It retrieves logs from the driver pod and displays them in the Airflow UI.


Usage examples
^^^^^^^^^^^^^^
In order to create a SparkKubernetesOperator task, you must provide a basic template that includes Spark configuration and
Kubernetes-related resource configuration. This template, which can be in either YAML or JSON format, serves as a
starting point for the operator. Below is a sample template that you can utilize:

spark_job_template.yaml

.. code-block:: yaml

    spark:
      apiVersion: sparkoperator.k8s.io/v1beta2
      version: v1beta2
      kind: SparkApplication
      apiGroup: sparkoperator.k8s.io
      metadata:
        namespace: ds
      spec:
        type: Python
        pythonVersion: "3"
        mode: cluster
        sparkVersion: 3.0.0
        successfulRunHistoryLimit: 1
        restartPolicy:
          type: Never
        imagePullPolicy: Always
        hadoopConf: {}
        imagePullSecrets: []
        dynamicAllocation:
          enabled: false
          initialExecutors: 1
          minExecutors: 1
          maxExecutors: 1
        labels: {}
        driver:
          serviceAccount: default
          container_resources:
            gpu:
              name: null
              quantity: 0
            cpu:
              request: null
              limit: null
            memory:
              request: null
              limit: null
        executor:
          instances: 1
          container_resources:
            gpu:
              name: null
              quantity: 0
            cpu:
              request: null
              limit: null
            memory:
              request: null
              limit: null
    kubernetes:
      # example:
      # env_vars:
      # - name: TEST_NAME
      #   value: TEST_VALUE
      env_vars: []

      # example:
      # env_from:
      # - name: test
      #   valueFrom:
      #     secretKeyRef:
      #       name: mongo-secret
      #       key: mongo-password
      env_from: []

      # example:
      # node_selector:
      #   karpenter.sh/provisioner-name: spark
      node_selector: {}

      # example: https://kubernetes.io/docs/concepts/scheduling-eviction/assign-pod-node/
      # affinity:
      #   nodeAffinity:
      #     requiredDuringSchedulingIgnoredDuringExecution:
      #       nodeSelectorTerms:
      #       - matchExpressions:
      #         - key: beta.kubernetes.io/instance-type
      #           operator: In
      #           values:
      #           - r5.xlarge
      affinity:
        nodeAffinity: {}
        podAffinity: {}
        podAntiAffinity: {}

      # example: https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/
      # type: list
      # tolerations:
      # - key: "key1"
      #   operator: "Equal"
      #   value: "value1"
      #   effect: "NoSchedule"
      tolerations: []

      # example:
      # config_map_mounts:
      #   snowflake-default: /mnt/tmp
      config_map_mounts: {}

      # example:
      # volume_mounts:
      # - name: config
      #   mountPath: /airflow
      volume_mounts: []

      # https://kubernetes.io/docs/concepts/storage/volumes/
      # example:
      # volumes:
      # - name: config
      #   persistentVolumeClaim:
      #     claimName: airflow
      volumes: []

      # read config map into an env variable
      # example:
      # from_env_config_map:
      # - configmap_1
      # - configmap_2
      from_env_config_map: []

      # load secret into an env variable
      # example:
      # from_env_secret:
      # - secret_1
      # - secret_2
      from_env_secret: []

      in_cluster: true
      conn_id: kubernetes_default
      kube_config_file: null
      cluster_context: null

.. important::

  * The template file consists of two primary categories: ``spark`` and ``kubernetes``.

    * spark: This segment encompasses the task's Spark configuration, mirroring the structure of the Spark API template.

    * kubernetes: This segment encompasses the task's Kubernetes resource configuration, directly corresponding to the Kubernetes API Documentation. Each resource type includes an example within the template.

  * The designated base image to be utilized is ``apache/spark-py:v3.4.0``.

  * Ensure that the Spark code is either embedded within the image, mounted using a persistentVolume, or accessible from an external location such as an S3 bucket.

Next, create the task using the following:

.. code-block:: python

    SparkKubernetesOperator(
        task_id="spark_task",
        image="apache/spark-py:v3.4.0",  # OR custom image using that
        code_path="local://path/to/spark/code.py",
        application_file="spark_job_template.yaml",  # OR spark_job_template.json
        dag=dag,
    )

Note: Alternatively application_file can also be a json file. see below example

spark_job_template.json

.. code-block:: json

    {
      "spark": {
        "apiVersion": "sparkoperator.k8s.io/v1beta2",
        "version": "v1beta2",
        "kind": "SparkApplication",
        "apiGroup": "sparkoperator.k8s.io",
        "metadata": {
          "namespace": "ds"
        },
        "spec": {
          "type": "Python",
          "pythonVersion": "3",
          "mode": "cluster",
          "sparkVersion": "3.0.0",
          "successfulRunHistoryLimit": 1,
          "restartPolicy": {
            "type": "Never"
          },
          "imagePullPolicy": "Always",
          "hadoopConf": {},
          "imagePullSecrets": [],
          "dynamicAllocation": {
            "enabled": false,
            "initialExecutors": 1,
            "minExecutors": 1,
            "maxExecutors": 1
          },
          "labels": {},
          "driver": {
            "serviceAccount": "default",
            "container_resources": {
              "gpu": {
                "name": null,
                "quantity": 0
              },
              "cpu": {
                "request": null,
                "limit": null
              },
              "memory": {
                "request": null,
                "limit": null
              }
            }
          },
          "executor": {
            "instances": 1,
            "container_resources": {
              "gpu": {
                "name": null,
                "quantity": 0
              },
              "cpu": {
                "request": null,
                "limit": null
              },
              "memory": {
                "request": null,
                "limit": null
              }
            }
          }
        }
      },
      "kubernetes": {
        "env_vars": [],
        "env_from": [],
        "node_selector": {},
        "affinity": {
          "nodeAffinity": {},
          "podAffinity": {},
          "podAntiAffinity": {}
        },
        "tolerations": [],
        "config_map_mounts": {},
        "volume_mounts": [
          {
            "name": "config",
            "mountPath": "/airflow"
          }
        ],
        "volumes": [
          {
            "name": "config",
            "persistentVolumeClaim": {
              "claimName": "hsaljoog-airflow"
            }
          }
        ],
        "from_env_config_map": [],
        "from_env_secret": [],
        "in_cluster": true,
        "conn_id": "kubernetes_default",
        "kube_config_file": null,
        "cluster_context": null
      }
    }



An alternative method, apart from using YAML or JSON files, is to directly pass the ``template_spec`` field instead of application_file
if you prefer not to employ a file for configuration.


Reference
^^^^^^^^^
For further information, look at:

* `Kubernetes Documentation <https://kubernetes.io/docs/home/>`__
* `Spark-on-k8s-operator Documentation - User guide <https://www.kubeflow.org/docs/components/spark-operator/user-guide/>`__
* `Spark-on-k8s-operator Documentation - API <https://github.com/GoogleCloudPlatform/spark-on-k8s-operator/blob/master/docs/api-docs.md>`__


.. _howto/operator:kubernetesjoboperator:

KubernetesJobOperator
=====================

The :class:`~airflow.providers.cncf.kubernetes.operators.job.KubernetesJobOperator` allows
you to create and run Jobs on a Kubernetes cluster.

.. note::
  If you use a managed Kubernetes consider using a specialize KJO operator as it simplifies the Kubernetes authorization process :

  - ``GKEStartJobOperator`` operator for `Google Kubernetes Engine <https://cloud.google.com/kubernetes-engine/>`__.

.. note::
  The :doc:`Kubernetes executor <kubernetes_executor>` is **not** required to use this operator.

How does this operator work?
^^^^^^^^^^^^^^^^^^^^^^^^^^^^
The :class:`~airflow.providers.cncf.kubernetes.operators.job.KubernetesJobOperator` uses the
Kubernetes API to launch a job in a Kubernetes cluster. The operator uses the Kube Python Client to generate a Kubernetes API
request that dynamically launches this Job.
Users can specify a kubeconfig file using the ``config_file`` parameter, otherwise the operator will default
to ``~/.kube/config``. It also allows users to supply a template YAML file using the ``job_template_file`` parameter.

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_job.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_k8s_job]
    :end-before: [END howto_operator_k8s_job]

The :class:`~airflow.providers.cncf.kubernetes.operators.job.KubernetesJobOperator` also supports deferrable mode:

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_job.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_k8s_job_deferrable]
    :end-before: [END howto_operator_k8s_job_deferrable]


Difference between ``KubernetesPodOperator`` and ``KubernetesJobOperator``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
The :class:`~airflow.providers.cncf.kubernetes.operators.job.KubernetesJobOperator` is operator for creating Job.
A Job creates one or more Pods and will continue to retry execution of the Pods until a specified number of them successfully terminate.
As Pods successfully complete, the Job tracks the successful completions. When a specified number of successful completions is reached, the Job is complete.
Users can limit how many times a Job retries execution using configuration parameters like ``activeDeadlineSeconds`` and ``backoffLimit``.
Instead of ``template`` parameter for Pod creating this operator uses :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator`.
It means that user can use all parameters from :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` in :class:`~airflow.providers.cncf.kubernetes.operators.job.KubernetesJobOperator`.

More information about the Jobs here: `Kubernetes Job Documentation <https://kubernetes.io/docs/concepts/workloads/controllers/job/>`__

Pod cleanup and ``on_finish_action``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When ``wait_until_job_complete=True``, the operator discovers Job pods via
``get_pods()`` and streams logs/XCom from those pods while the Job runs.

The inherited ``on_finish_action`` parameter controls what happens to these
discovered pods at the end of the task:

* ``delete_pod`` (default) — the pod is deleted after the task
  finishes (success or failure).
* ``delete_succeeded_pod`` — the pod is deleted only when the task
  succeeded.
* ``delete_active_pod`` — the pod is deleted only if it is still
  active (``Pending`` or ``Running``).
* ``keep_pod`` — the pod is kept (useful for offline log
  inspection).

When the task is killed, ``on_kill`` deletes the Job (with foreground cascade).
For discovered pods, deletion is controlled by ``on_kill_action``:
``delete_pod`` attempts direct pod deletion and ``keep_pod`` skips it.

XComs of a Job
^^^^^^^^^^^^^^

With ``wait_until_job_complete=True`` and ``do_xcom_push=True``, each pod writes its XCom to
``/airflow/xcom/return.json``, as with ``KubernetesPodOperator``. ``return_value`` is the list of these
values, one per pod (``None`` for a pod that writes nothing). A list with a single value is unwrapped,
unless ``unwrap_single=False``.

Whatever ``do_xcom_push`` is, the operator also pushes:

* ``job_name`` and ``job_namespace``, when the Job is created;
* ``job``: the Job as a dictionary, with its ``status`` (the finished Job when
  ``wait_until_job_complete=True``).

``KubernetesJobOperator`` reads the XComs of the pods it found when the Job started; for
``KubernetesStartKueueJobOperator``, see :ref:`howto/operator:KubernetesStartKueueJobOperator`.



.. _howto/operator:KubernetesDeleteJobOperator:

KubernetesDeleteJobOperator
===========================

The :class:`~airflow.providers.cncf.kubernetes.operators.job.KubernetesDeleteJobOperator` allows
you to delete Jobs on a Kubernetes cluster.

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_job.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_delete_k8s_job]
    :end-before: [END howto_operator_delete_k8s_job]


.. _howto/operator:KubernetesPatchJobOperator:

KubernetesPatchJobOperator
==========================

The :class:`~airflow.providers.cncf.kubernetes.operators.job.KubernetesPatchJobOperator` allows
you to update Jobs on a Kubernetes cluster.

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_job.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_update_job]
    :end-before: [END howto_operator_update_job]


.. _howto/operator:KubernetesInstallKueueOperator:

KubernetesInstallKueueOperator
==============================

The :class:`~airflow.providers.cncf.kubernetes.operators.kueue.KubernetesInstallKueueOperator` allows
you to install the Kueue component in a Kubernetes cluster

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_kueue.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_k8s_kueue_install]
    :end-before: [END howto_operator_k8s_kueue_install]

Reference
^^^^^^^^^
For further information, look at:

* `Kubernetes Documentation <https://kubernetes.io/docs/home/>`__
* `Kueue Installation details <https://kueue.sigs.k8s.io/docs/installation/>`__


.. _howto/operator:KubernetesStartKueueJobOperator:


KubernetesStartKueueJobOperator
===============================

The :class:`~airflow.providers.cncf.kubernetes.operators.kueue.KubernetesStartKueueJobOperator` allows
you to start a Kueue job in a Kubernetes cluster

.. exampleinclude:: /../tests/system/cncf/kubernetes/example_kubernetes_kueue.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_k8s_install_kueue]
    :end-before: [END howto_operator_k8s_install_kueue]

Waiting for the Job
^^^^^^^^^^^^^^^^^^^

With ``wait_until_job_complete=True``, the operator waits on the Job itself, not on its pods, because
Kueue controls when the pods exist:

* the Job stays suspended, without pods, until Kueue admits it;
* Kueue may preempt the Job, suspending it again and deleting its running pods, then admit it again
  later, any number of times;
* each admission creates new pods, with new names. Pods that already succeeded are kept and still count
  for the Job.

Once the Job is finished, logs are read from the pods it has at that time.

The wait has no timeout of its own. If Kueue never admits the Job (for example, ``queue_name`` doesn't
match a ``LocalQueue`` in the namespace), the task waits forever. Set ``execution_timeout`` to limit the
wait; it also applies while the task is deferred. On timeout, the task fails and the Job is deleted, so
Kueue doesn't run it later. ``active_deadline_seconds`` doesn't help here: Kubernetes resets its timer
each time the Job is suspended.

XComs
^^^^^

With ``do_xcom_push=True``:

* the XCom of each pod is read while the Job runs, at the first poll after the pod's base container
  ends. Until then, the XCom sidecar keeps the pod, and so the Job, from finishing;
* once the Job is finished, only the XComs of pods that are ``Succeeded`` are kept. XComs of failed
  pods, and of pods deleted by a preemption, are dropped;
* ``return_value`` is the list of the kept XComs, one per succeeded pod, sorted by pod name. See
  :ref:`howto/operator:kubernetesjoboperator` for ``unwrap_single`` and the other XComs pushed.

The task fails, rather than return an incomplete list, when the XCom of a succeeded pod could not be
read: for example, the pod was deleted before the task finished, or its ``return.json`` is not valid
JSON. A pod that writes no XCom doesn't fail the task: its value is ``None``.

With ``deferrable=True``, the XComs read so far are kept only in the trigger's memory. If the trigger
restarts while the Job runs (for example, when the triggerer is redeployed), those XComs are lost: their
sidecars are already stopped, so they can't be read again. If any of those pods succeeded, the task
fails once the Job is finished, and a retry runs the whole Job again.

Number of values in ``return_value``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``return_value`` has one value per pod that succeeded:

* by default, one value;
* with ``completions=N``, ``N`` values;
* with ``parallelism=M`` and no ``completions`` (work queue), between 1 and ``M`` values.

Values are sorted by pod name, not by the order in which pods ran. If the order matters, set
``completion_mode="Indexed"``, write ``$JOB_COMPLETION_INDEX`` into the XCom, and sort on it in the
downstream task:

.. code-block:: bash

    echo "{\"index\": $JOB_COMPLETION_INDEX, \"rows\": 42}" > /airflow/xcom/return.json

Kueue reserves quota for all the pods the Job runs at once, so a high ``parallelism`` can delay admission.
See the `Kubernetes Job documentation <https://kubernetes.io/docs/concepts/workloads/controllers/job/>`__
for how ``completions``, ``parallelism`` and ``backoff_limit`` work.

Reference
^^^^^^^^^

For further information, look at:

* `Kubernetes Documentation <https://kubernetes.io/docs/home/>`__
* `Run a Kubernetes job in Kueue <https://kueue.sigs.k8s.io/docs/tasks/run/jobs/>`__
