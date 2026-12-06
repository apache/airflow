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

.. _build:customizing:

Customizing the image
=====================

Customizing the image means building it with the ``Dockerfile`` that Airflow releases, choosing what goes
into it with ``--build-arg`` options instead of adding layers on top of a published image. The quick start
in :ref:`build:selected-extras` shows the most common case - choosing the extras and adding packages that
need compiling. This page covers everything else you can do with the ``Dockerfile``.

.. note::
    Since Airflow 3.4.0 the images are based on the Docker Hardened Image for Python on Debian 13
    "trixie", see :ref:`image-hardened-base`.

.. note::
    You can usually use the latest ``Dockerfile`` released by Airflow to build previous Airflow versions.
    Note, however, that there are slight changes in the Dockerfile and entrypoint scripts that can make it
    behave slightly differently, depending which Dockerfile version you used. Details of what has changed
    in each of the released versions of Docker image can be found in the :doc:`Changelog <changelog>`.

Prerequisites for building customized docker image:

* You need to enable `Buildkit <https://docs.docker.com/develop/develop-images/build_enhancements/>`_ to
  build the image. This can be done by setting ``DOCKER_BUILDKIT=1`` as an environment variable
  or by installing `the buildx plugin <https://docs.docker.com/buildx/working-with-buildx/>`_
  and running ``docker buildx build`` command. Docker Desktop has ``Buildkit`` enabled by default.

* You need to have a new Docker installed to handle ``1.4`` syntax of the Dockerfile.
  Docker version ``23.0.0`` and above are known to work.


Before attempting to customize the image, you need to download the ``Dockerfile``.
You can extract the officially released version of the Dockerfile from the
`released sources <https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-sources.html>`_.
You can also conveniently download the latest released version
`from GitHub <https://raw.githubusercontent.com/apache/airflow/|airflow-version|/Dockerfile>`_. You can save it
in any directory - there is no need for any other files to be present there: the build reads no file
from the build context.

The ``Dockerfile`` covers the common changes with a handful of build arguments - the Airflow version, the
extras, additional Python packages and additional ``apt`` packages (see :doc:`build-arg-ref`). For
anything else, there are two ways:

* **Edit the** ``Dockerfile``. It is a single file meant to be read and changed - the constraints URL, the
  ``uv pip install`` commands and the ``apt`` installation are spelled out in it. See
  :ref:`build:modifying-dockerfile`.
* **Extend the published image** with your own ``Dockerfile`` starting ``FROM apache/airflow`` - see
  :doc:`build-extending`.

.. note::

    The ``Dockerfile`` is generated from ``Dockerfile.PROD``, the file Airflow's CI and release process
    build the published images from. ``Dockerfile.PROD`` needs the Airflow sources and keeps the build
    arguments removed from the ``Dockerfile`` in Airflow 3.5.0 (see :ref:`build-args-removed-in-3-5-0`) -
    for example installing Airflow from its sources, from local packages in an air-gapped environment, or
    with a different constraints file. See the
    `images documentation <https://github.com/apache/airflow/blob/main/dev/breeze/doc/ci/02_images.md>`_ if you need those.

Customizing the image is an optimized way of adding your own dependencies to the image - better
suited to prepare highly optimized (for size) production images, especially when you have dependencies
that require to be compiled before installing (such as ``mpi4py``).

The big advantage of this method is that it produces optimized image even if you need some compile-time
dependencies that are not needed in the final image.

The disadvantage is that building the image takes longer, because instead of extending the layers that
are already coming from the published image, it installs Airflow and all its dependencies from scratch.
The pattern of building Docker images with ``--build-arg`` is also less familiar to developers of such
images than the ``FROM`` pattern of extending them.

When customizing the image you can choose:

* the base image - and so the Python version - you use for Airflow
* the version of Airflow to install
* the extras to install for Airflow (or even removing some default extras)
* additional Python packages to install
* additional ``apt`` packages needed only while building Airflow and the Python packages (DEV dependencies)
* additional ``apt`` packages needed by the final image (RUNTIME dependencies)

Airflow uses constraints to make sure that it can be predictably installed, even if some new versions of
Airflow dependencies are released (or even dependencies of our dependencies!). The ``Dockerfile``
installs Airflow and the extras with the constraints of the Airflow version and the Python version of the
base image - for example Airflow 3.5.0 uses the constraints from the ``constraints-3.5.0`` tag. The
packages in ``ADDITIONAL_PYTHON_DEPS`` are installed without the constraints, so they can upgrade a
constrained package. To use constraints you prepared yourself, edit the constraints URL in the
``Dockerfile``.

You can read more about constraints in :doc:`apache-airflow:installation/installing-from-pypi`

.. _using-docker-context-files:

Using docker-context-files
--------------------------

.. warning::
  CHANGED in Airflow 3.5.0: the ``Dockerfile`` no longer supports the ``docker-context-files`` folder. It
  does not install a ``requirements.txt``, ``.whl`` or ``.tar.gz`` packages, ``pip.conf`` or ``.piprc``
  from it, and a build that passes ``--build-arg INSTALL_DISTRIBUTIONS_FROM_CONTEXT`` or
  ``--build-arg DOCKER_CONTEXT_FILES`` fails with an error.

Instead:

* **Python packages from a** ``requirements.txt`` - list them in ``ADDITIONAL_PYTHON_DEPS`` (see
  :ref:`image-build-pypi`), or extend the image and install the file with ``pip install -r`` (see
  :doc:`build-extending`).
* **Your own package index, or authentication to it** (``pip.conf``, ``.piprc``) - edit the ``Dockerfile``
  to pass the index to the ``uv pip install`` commands, or extend the image and ``COPY`` your
  ``pip.conf`` into it. See :ref:`image-build-custom`.
* **Locally downloaded or vetted** ``.whl`` **and** ``.tar.gz`` **packages, or an air-gapped build** -
  build the image with ``Dockerfile.PROD`` from the Airflow sources, see
  :ref:`image-build-secure-environments`.

.. _image-build-pypi:


Building from PyPI packages
---------------------------

This is the basic way of building the custom images from sources.

The following example builds the production image for the default Python version with latest PyPI-released Airflow,
with default set of Airflow extras and dependencies. The latest PyPI-released Airflow constraints are used automatically.

.. exampleinclude:: docker-examples/customizing/stable-airflow.sh
    :language: bash
    :start-after: [START build]
    :end-before: [END build]

The following example builds the production image for the default Python version with default extras from a selected Airflow
version. The constraints for that version are used automatically.

.. exampleinclude:: docker-examples/customizing/pypi-selected-version.sh
    :language: bash
    :start-after: [START build]
    :end-before: [END build]

The following example builds the production image for the default Python version with additional Airflow extras
(``microsoft-mssql,apache-hdfs``) from a selected Airflow version on PyPI, and additional dependency (``oauth2client``).

.. exampleinclude:: docker-examples/customizing/pypi-extras-and-deps.sh
    :language: bash
    :start-after: [START build]
    :end-before: [END build]


The following example adds ``mpi4py`` package which requires both ``build-essential`` and ``mpi compiler``.

.. exampleinclude:: docker-examples/customizing/add-build-essential-custom.sh
    :language: bash
    :start-after: [START build]
    :end-before: [END build]

The above image is equivalent of the "extended" image from previous chapter but its size is only
874 MB. Comparing to 1.1 GB of the "extended image" this is about 230 MB less, so you can achieve ~20%
improvement in size of the image by using "customization" vs. extension. The saving can increase in case you
have more complex dependencies to build.


.. _image-build-optimized:

Building optimized images
-------------------------

The following example builds the production image for the default Python version with additional Airflow extras from
PyPI package but it includes additional apt dev and runtime dependencies.

The dev dependencies are those that require ``build-essential`` and usually need to involve recompiling
of some python dependencies so those packages might require some additional DEV dependencies to be
present during recompilation. Those packages are not needed at runtime, so we only install them for the
"build" time. They are not installed in the final image, thus producing much smaller images.
In this case pandas requires recompilation so it also needs gcc and g++ as dev APT dependencies.
The ``jre-headless`` does not require recompiling so it can be installed as the runtime APT dependency.

.. exampleinclude:: docker-examples/customizing/pypi-dev-runtime-deps.sh
    :language: bash
    :start-after: [START build]
    :end-before: [END build]

.. _image-build-uv:

Building prod images using UV as the package installer
------------------------------------------------------

.. warning::
  CHANGED in Airflow 3.5.0: the ``Dockerfile`` always installs the Python packages with ``uv``, and the
  ``AIRFLOW_USE_UV`` build argument is gone. Passing it has no effect. ``Dockerfile.PROD`` still has it.

.. _image-build-mysql:

Building images with MySQL client
---------------------------------

.. warning::
  CHANGED in Airflow 3.5.0: the images - the published ones as well as the ones you build - take the
  MariaDB client - a drop-in replacement for the MySQL client that works with MySQL servers - and the
  PostgreSQL client from the apt repositories of the base image (Debian's, and the hardened image's
  ``dhi.io`` repository) instead of MariaDB's and PostgreSQL's own repositories. The build arguments that
  chose the MySQL client type and the source of the PostgreSQL client are gone. The ``Dockerfile`` always
  installs the clients, so its ``INSTALL_MYSQL_CLIENT``, ``INSTALL_POSTGRES_CLIENT`` and
  ``INSTALL_MSSQL_CLIENT`` build arguments are gone too. The MSSQL ODBC driver still comes from Microsoft's
  repository.

To leave a client out of the image, or install it from another repository, edit the ``Dockerfile``.

Since Airflow 3.2.0 the images do not support the "MySQL" client from Oracle. If you need it, extend the
image and install it yourself. Oracle's ``MySQL`` client installation is broken due to expiring GPG keys:
every 2 years the old packages stop installing unless you manually update the keys, and there is a period
of time when the packages are not installable at all.

.. _image-build-custom:

Using custom installation sources
---------------------------------

.. warning::
  CHANGED in Airflow 3.5.0: the build arguments that ran custom commands and set environment variables
  before the ``apt`` packages were installed (``DEV_APT_COMMAND``, ``ADDITIONAL_DEV_APT_COMMAND``,
  ``ADDITIONAL_DEV_APT_ENV``, ``RUNTIME_APT_COMMAND``, ``ADDITIONAL_RUNTIME_APT_COMMAND``,
  ``ADDITIONAL_RUNTIME_APT_ENV``), ``ADDITIONAL_PIP_INSTALL_FLAGS``, and the ``pip.conf`` and ``.piprc``
  files in ``docker-context-files`` are gone from the ``Dockerfile``.

To install packages from your own ``apt`` repositories or PyPI indexes:

* **apt sources and keys** - edit the ``Dockerfile`` and add a ``RUN`` step that configures the
  repository before the step installing the OS dependencies, in the build stage, the final stage or both.
  Alternatively, extend the image: switch to ``root``, add the repository and install the packages (see
  :doc:`build-extending`).
* **PyPI indexes** - edit the ``uv pip install`` commands of the ``Dockerfile``, for example adding
  ``--index-url`` or ``--extra-index-url``, or set ``PIP_INDEX_URL`` and ``UV_INDEX_URL`` in an ``ENV``
  line of the build stage (``pip`` installs ``pip`` and ``uv`` first, ``uv`` installs the rest). To keep credentials out of the image, pass them with a
  `build secret <https://docs.docker.com/build/building/secrets/>`_ rather than a build argument. The build
  stage is not part of the final image, but its layers stay in your builder's cache.
* **Extending the image** - when you install packages in your own ``Dockerfile`` starting
  ``FROM apache/airflow``, ``COPY`` a ``pip.conf`` to ``${AIRFLOW_USER_HOME_DIR}/.config/pip/pip.conf`` or
  pass ``--index-url`` to ``pip install``. A ``pip.conf`` copied into the image stays in the image, so do
  not put credentials in it.

``Dockerfile.PROD``, from the Airflow sources, still has the removed build arguments, see the
`images documentation <https://github.com/apache/airflow/blob/main/dev/breeze/doc/ci/02_images.md>`_.
