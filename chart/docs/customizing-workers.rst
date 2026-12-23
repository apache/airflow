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

Customizing Workers
===================

Both ``CeleryExecutor`` and ``KubernetesExecutor`` workers can be highly customized with the :ref:`workers parameters <parameters:workers>`.
For example, to set resources on workers for CeleryExecutor:

.. code-block:: yaml
   :caption: values.yaml

   workers:
     celery:
       resources:
         requests:
           cpu: 1
         limits:
           cpu: 1

Separate Celery worker sets
---------------------------

Use ``workers.celery.sets`` to configure workers for different queues. Each set
inherits ``workers.celery`` settings and can override them, including
``extraVolumes`` and ``extraVolumeMounts``. For example, mount different existing
PersistentVolumeClaims for two worker sets:

.. code-block:: yaml
   :caption: values.yaml

   executor: CeleryExecutor
   workers:
     celery:
       sets:
         - name: analytics
           queue: analytics
           extraVolumes:
             - name: input-data
               persistentVolumeClaim:
                 claimName: analytics-input
           extraVolumeMounts:
             - name: input-data
               mountPath: /opt/airflow/input
               readOnly: true
         - name: research
           queue: research
           extraVolumes:
             - name: input-data
               persistentVolumeClaim:
                 claimName: research-input
           extraVolumeMounts:
             - name: input-data
               mountPath: /opt/airflow/input
               readOnly: true

Create both PersistentVolumeClaims before deploying the chart, and route tasks
to the corresponding queue. The default worker set remains enabled to consume
tasks sent to the ``default`` queue. Each set inherits replica and autoscaling
settings. If its pods can run on multiple nodes, use a claim that supports
read-only mounts from multiple nodes, such as ``ReadOnlyMany``, with a compatible
storage driver.
Non-empty list overrides such as ``extraVolumes`` and ``extraVolumeMounts`` replace
the inherited list, so include all additional volumes and mounts needed by each
set. An empty list retains the inherited value.

A set can run its tasks on a different image, for example one with extra
dependencies or GPU libraries, by setting ``image`` (``repository``, ``tag``,
``digest`` and ``pullPolicy``). Only the ``worker`` container uses it. A field
the set leaves out falls back to ``workers.celery.image`` and then to
``images.airflow``; the ``repository`` and ``tag`` fall back further to
``defaultAirflowRepository`` and ``defaultAirflowTag``. As with other worker set
values, a single field set to ``~`` is unset for that set: it skips
``workers.celery.image`` and falls back to ``images.airflow``. Setting the whole
``image`` to ``~`` does not do that: the set then inherits
``workers.celery.image``, the same as when ``image`` is left out. A digest pins
one specific image, so it is not carried over to a different one: a set that
sets or clears the ``repository`` or ``tag`` ignores the digest of
``workers.celery.image``, and the ``images.airflow`` and default digests apply
only when neither the set nor ``workers.celery.image`` sets a ``repository``,
``tag`` or ``digest``:

.. code-block:: yaml
   :caption: values.yaml

   executor: CeleryExecutor
   workers:
     celery:
       sets:
         - name: gpu
           queue: gpu
           image:
             repository: my-registry/airflow-gpu
             tag: 3.2.0-cuda

Custom ``pod_template_file``
----------------------------

With ``KubernetesExecutor`` you can also provide a complete ``pod_template_file``
to fully override default Kubernetes workers configuration. This may be useful if you need different configuration between
worker types for ``KubernetesExecutor`` or if you need to customize something not possible with :ref:`workers parameters <parameters:workers>` alone.

.. note::

   Configuration options between Celery and Kubernetes workers can be overwritten by ``workers.celery`` and ``workers.kubernetes`` sections.

As an example, let's say you want to set ``priorityClassName`` on your workers:

.. note::

   The following example is NOT functional, but meant to be illustrative of how you can provide a custom ``pod_template_file``.
   You're better off starting with the default `pod_template_file`_ instead.

.. _pod_template_file: https://github.com/apache/airflow/blob/main/chart/files/pod-template-file.kubernetes-helm-yaml

.. code-block:: yaml
   :caption: values.yaml

   podTemplate: |
     apiVersion: v1
     kind: Pod
     metadata:
       name: placeholder-name
       labels:
         tier: airflow
         component: worker
         release: {{ .Release.Name }}
     spec:
       priorityClassName: high-priority
       containers:
         - name: base

The same can be achieved with default `pod_template_file`_ by overriding the ``priorityClassName`` option for KubernetesExecutor like:

.. code-block:: yaml
   :caption: values.yaml

   workers:
     kubernetes:
       priorityClassName: high-priority
