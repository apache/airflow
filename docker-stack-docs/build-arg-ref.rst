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

Image build arguments
---------------------

The following build arguments (``--build-arg`` in docker build command) can be used for production images.
Those arguments are used when you want to customize the image. You can see some examples of it in
:ref:`Building from PyPI packages<image-build-pypi>`.

These are all the build arguments of the ``Dockerfile`` that Airflow releases. They cover the common
changes - the Airflow version, extras, Python packages and ``apt`` packages. For anything else, edit the
``Dockerfile`` - it is meant to be read and changed (see :ref:`build:modifying-dockerfile`) - or extend the
published image (see :doc:`build-extending`).

``Dockerfile.PROD``, from which the ``Dockerfile`` is generated and from which Airflow's CI and release
process build the published images, has many more build arguments - including the ones removed from the
``Dockerfile`` in Airflow 3.5.0 (see :ref:`build-args-removed-in-3-5-0`) and installing from local
packages for air-gapped builds. It needs the Airflow sources; its build arguments are described in the
`images documentation <https://github.com/apache/airflow/blob/main/dev/breeze/doc/ci/02_images.md>`_.

Basic arguments
...............

Those are the most common arguments that you use when you want to build a custom image.

+-----------------------------------+-----------------------------------+--------------------------------------------------+
| Build argument                    | Default value                     | Description                                      |
+===================================+===================================+==================================================+
| ``AIRFLOW_VERSION``               | :subst-code:`|airflow-version|`   | Version of Airflow.                              |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``BASE_IMAGE``                    | (see below the table)             | The image that Python, and so the Python version |
|                                   |                                   | of the image, comes from - by default Airflow's  |
|                                   |                                   | public mirror of the Docker Hardened Image.      |
|                                   |                                   | Point it at a ``dhi.io`` ``-fips-`` variant to   |
|                                   |                                   | build a FIPS-compliant image.                    |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``AIRFLOW_IMAGE_FLAVOR``          | ``hardened``                      | ``hardened`` - ``BASE_IMAGE`` is a Docker        |
|                                   |                                   | Hardened Image - or ``official`` - a Docker      |
|                                   |                                   | Official Image ``python``, see                   |
|                                   |                                   | :ref:`image-build-official-python`. The          |
|                                   |                                   | ``legacy`` flavor is not built since Airflow     |
|                                   |                                   | 3.5.0, see :doc:`legacy-images`.                 |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``AIRFLOW_EXTRAS``                | (see below the table)             | Default extras with which Airflow is installed.  |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``ADDITIONAL_AIRFLOW_EXTRAS``     |                                   | Optional additional extras with which Airflow is |
|                                   |                                   | installed.                                       |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``AIRFLOW_HOME``                  | ``/opt/airflow``                  | Airflow's HOME (that's where logs and SQLite     |
|                                   |                                   | databases are stored).                           |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``AIRFLOW_USER_HOME_DIR``         | ``/home/airflow``                 | Home directory of the Airflow user.              |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``AIRFLOW_UID``                   | ``50000``                         | Airflow user UID.                                |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``AIRFLOW_PIP_VERSION``           | ``<LATEST_AVAILABLE_IN_PYPI>``    | ``pip`` version installed in the image.          |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``AIRFLOW_UV_VERSION``            | ``<LATEST_AVAILABLE_IN_PYPI>``    | ``uv`` version installed in the image. The       |
|                                   |                                   | ``Dockerfile`` always installs the Python        |
|                                   |                                   | packages with ``uv``.                            |
+-----------------------------------+-----------------------------------+--------------------------------------------------+

.. note::

    Before Airflow 2.2, the image also had ``AIRFLOW_GID`` parameter, but it did not provide any additional
    functionality - only added confusion - so it has been removed.

The default ``BASE_IMAGE`` is Airflow's public mirror of the `Docker Hardened Image <https://dhi.io>`_ for
Python - for Airflow |airflow-version| that is ``ghcr.io/apache/airflow/base/python:3.14.10-debian13-dev``,
pinned to the digest the Airflow CI last passed on (see :ref:`the hardened base images <image-hardened-base>`). Pulling the mirror needs no
credentials; pulling ``dhi.io`` directly requires a ``docker login dhi.io``.

``BASE_IMAGE`` has to provide Python, so the build fails on a plain Debian image such as
``debian:trixie-slim``. Images built the way all images were built before 3.4.0 - Python compiled from
python.org sources on a ``debian:bookworm-slim`` base - are not built since Airflow 3.5.0, see
:doc:`legacy-images`.

Airflow and the extras are installed with the constraints of the Airflow version and the Python version
of ``BASE_IMAGE``, downloaded from the ``constraints-<AIRFLOW_VERSION>`` tag of the Airflow repository.

List of default extras in the production Dockerfile:

.. BEGINNING OF EXTRAS LIST UPDATED BY PRE COMMIT

* aiobotocore
* amazon
* async
* celery
* cncf-kubernetes
* common-io
* common-messaging
* docker
* elasticsearch
* fab
* ftp
* git
* google
* google-auth
* graphviz
* grpc
* hashicorp
* http
* ldap
* microsoft-azure
* mysql
* odbc
* openlineage
* opensearch
* pandas
* postgres
* redis
* sendgrid
* sftp
* slack
* snowflake
* ssh
* statsd
* uv

.. END OF EXTRAS LIST UPDATED BY PRE COMMIT

Image optimization options
..........................

The main advantage of Customization method of building Airflow image, is that it allows to build highly optimized image because
the final image (RUNTIME) might not contain all the dependencies that are needed to build and install all other dependencies
(DEV). Those arguments allow to control what is installed in the DEV image and what is installed in RUNTIME one, thus
allowing to produce much more optimized images. See :ref:`Building optimized images<image-build-optimized>`
for examples of using those arguments.

+-----------------------------------+-----------------------------------+--------------------------------------------------+
| Build argument                    | Default value                     | Description                                      |
+===================================+===================================+==================================================+
| ``ADDITIONAL_PYTHON_DEPS``        |                                   | Optional Python packages to install on top of    |
|                                   |                                   | Airflow. They are installed without the          |
|                                   |                                   | constraints, so they can upgrade a constrained   |
|                                   |                                   | package.                                         |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``ADDITIONAL_DEV_APT_DEPS``       |                                   | Additional ``apt`` packages installed only in    |
|                                   |                                   | the build stage - for example the ``-dev``       |
|                                   |                                   | packages of the libraries a Python package       |
|                                   |                                   | compiles against.                                |
+-----------------------------------+-----------------------------------+--------------------------------------------------+
| ``ADDITIONAL_RUNTIME_APT_DEPS``   |                                   | Additional ``apt`` packages installed in the     |
|                                   |                                   | final image - for example the libraries a        |
|                                   |                                   | compiled package needs when it runs.             |
+-----------------------------------+-----------------------------------+--------------------------------------------------+

The build stage always has a compiler (``build-essential``) and the development packages Airflow's own
dependencies need. The MariaDB client (for MySQL) and the PostgreSQL client are always installed from the
apt repositories of ``BASE_IMAGE`` - Debian's, and the hardened image's ``dhi.io`` repository - and the
MSSQL ODBC driver from Microsoft's repository.

.. _build-args-removed-in-3-5-0:

Build arguments removed in Airflow 3.5.0
........................................

The ``Dockerfile`` was cut down to the build arguments above in Airflow 3.5.0. The arguments below are no
longer declared in it, so passing them has no effect - except for the last one, which fails the build. They
still exist in ``Dockerfile.PROD``, see the
`images documentation <https://github.com/apache/airflow/blob/main/dev/breeze/doc/ci/02_images.md>`_.

* ``AIRFLOW_PYTHON_VERSION`` - the Python version comes from ``BASE_IMAGE``; choose a ``BASE_IMAGE`` with
  the Python version you want.
* ``AIRFLOW_USE_UV`` - the ``Dockerfile`` always installs the Python packages with ``uv``.
* ``ADDITIONAL_PIP_INSTALL_FLAGS``, ``PIP_PROGRESS_BAR`` - edit the ``uv pip install`` commands in the
  ``Dockerfile``.
* ``AIRFLOW_CONSTRAINTS_MODE``, ``AIRFLOW_CONSTRAINTS_REFERENCE``, ``AIRFLOW_CONSTRAINTS_LOCATION``,
  ``AIRFLOW_VERSION_SPECIFICATION``, ``AIRFLOW_INSTALLATION_METHOD`` - to use a different constraints file
  or install Airflow differently, edit the ``Dockerfile``, where the constraints URL and the installation
  command are spelled out.
* ``DEV_APT_DEPS``, ``RUNTIME_APT_DEPS`` - add packages with ``ADDITIONAL_DEV_APT_DEPS`` and
  ``ADDITIONAL_RUNTIME_APT_DEPS``; to remove default packages, edit the ``Dockerfile``.
* ``DEV_APT_COMMAND``, ``ADDITIONAL_DEV_APT_COMMAND``, ``ADDITIONAL_DEV_APT_ENV``, ``RUNTIME_APT_COMMAND``,
  ``ADDITIONAL_RUNTIME_APT_COMMAND``, ``ADDITIONAL_RUNTIME_APT_ENV`` - to add ``apt`` sources or keys, or run
  other commands before the ``apt`` packages are installed, add ``RUN`` steps to the ``Dockerfile``, or
  extend the image (see :doc:`build-extending`).
* ``INSTALL_MYSQL_CLIENT``, ``INSTALL_MSSQL_CLIENT``, ``INSTALL_POSTGRES_CLIENT`` - the clients are always
  installed, from the repositories described above. To leave one out or take it from elsewhere, edit the
  ``Dockerfile``. The build arguments that chose the MySQL client type and the source of the PostgreSQL
  client are gone from ``Dockerfile.PROD`` as well.
* ``DEPENDENCY_CACHE_EPOCH`` - clear the cache with ``docker builder prune`` instead, see
  :ref:`build:dependency-caching`.
* ``INSTALL_DISTRIBUTIONS_FROM_CONTEXT`` (and ``DOCKER_CONTEXT_FILES``) - installing from local packages,
  ``requirements.txt``, ``pip.conf`` or ``.piprc`` passed with ``--build-context docker-context-files=<folder>``
  is not supported. A build that passes either argument fails with an error. See
  :ref:`using-docker-context-files` for what to do instead.
