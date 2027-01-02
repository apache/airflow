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

.. _howto/connection:kubernetes:

Kubernetes cluster Connection
=============================

The Kubernetes cluster Connection type enables connection to a Kubernetes cluster by :class:`~airflow.providers.cncf.kubernetes.operators.spark_kubernetes.SparkKubernetesOperator` tasks and :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` tasks.


Authenticating to Kubernetes cluster
------------------------------------

There are different ways to connect to Kubernetes using Airflow.

#. Leave all fields empty: if Airflow runs inside a Kubernetes cluster, the configuration is taken from the
   cluster, otherwise the kube_config that resides in the default location on the machine (~/.kube/config) is used
#. Use in_cluster config, if Airflow runs inside Kubernetes cluster take the configuration from the cluster - mark:
   In cluster configuration
#. Use kube_config from different location - insert the path into ``Kube config path``
#. Use kube_config in JSON format from connection configuration - paste  kube_config into ``Kube config (JSON format)``


Default Connection IDs
----------------------

The default connection ID is ``kubernetes_default`` .

Configuring the Connection
--------------------------


In cluster configuration
  Use in cluster configuration.

Kube config path
  Use custom path to kube config.

Kube config (JSON format)
  `Kube config <https://kubernetes.io/docs/tasks/access-application-cluster/configure-access-multiple-clusters/>`_
  that used to connect to Kubernetes client.

Namespace
  Default Kubernetes namespace for the connection.

Cluster context
  When using a kube config, can specify which context to use.

Disable verify SSL
  Can optionally disable SSL certificate verification.  By default SSL is verified.

Disable TCP keepalive
  TCP keepalive is a feature (enabled by default) that tries to keep long-running connections
  alive. Set this parameter to True to disable this feature.

CA certificate path
  Path to a CA bundle that verifies the certificate of the Kubernetes API server, for clusters whose
  certificate is signed by an internal or intermediate CA. The file must exist wherever a task or trigger
  opens the connection, that is on the workers and on the triggerer. It takes precedence over the CA of the
  kube config or of the cluster Airflow runs in. The extra field is ``ssl_ca_cert``.

Xcom sidecar image
  Define the ``image`` used by the ``PodDefaults.SIDECAR_CONTAINER`` (defaults to ``"alpine"``) to allow private
  repositories, as well as custom image overrides.

Xcom sidecar resources (JSON format)
  Define the resource ``requests``/``limits`` for the XCom sidecar container as a JSON object, e.g.
  ``{"requests": {"cpu": "1m", "memory": "10Mi"}}``.

Xcom sidecar security context (JSON format)
  Define the ``securityContext`` for the XCom sidecar container as a JSON object, e.g.
  ``{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "seccompProfile": {"type": "RuntimeDefault"}}``.
  Useful when clusters enforce Pod Security Standards or admission policies (e.g. OPA/Gatekeeper) on the
  injected sidecar. ``KubernetesPodOperator`` Dag authors can override this per task via the
  ``xcom_sidecar_container_security_context`` argument.

Example storing connection in env var using URI format:

.. code-block:: bash

    AIRFLOW_CONN_KUBERNETES_DEFAULT='kubernetes://?in_cluster=True&kube_config_path=~%2F.kube%2Fconfig&kube_config=kubeconfig+json&namespace=namespace'

And using JSON format:

.. code-block:: bash

    AIRFLOW_CONN_KUBERNETES_DEFAULT='{"conn_type": "kubernetes", "extra": {"in_cluster": true, "kube_config_path": "~/.kube/config", "namespace": "my-namespace"}}'
