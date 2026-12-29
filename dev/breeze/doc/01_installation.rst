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

Installation
============

This document describes prerequisites for running Breeze and installation process.

**The outline for this document in GitHub is available at top-right corner button (with 3-dots and 3 lines).**

Docker Desktop
--------------

- **Version**: Install the latest stable `Docker Desktop <https://docs.docker.com/get-docker/>`_
  and make sure it is in your PATH. ``Breeze`` detects if you are using version that is too
  old and warns you to upgrade.
- **Permissions**: Configure to run the ``docker`` commands directly and not only via root user.
  Your user should be in the ``docker`` group.
  See `Docker installation guide <https://docs.docker.com/install/>`_ for details.
- **Disk space**: On macOS, increase your available disk space before starting to work with
  the environment. At least 20 GB of free disk space is recommended. You can also get by with a
  smaller space but make sure to clean up the Docker disk space periodically.
  See the `Docker Desktop disk usage settings
  <https://docs.docker.com/desktop/settings-and-maintenance/settings/#advanced>`_ for details on
  increasing the disk usage limit on macOS.
- **Docker problems**: Sometimes it is not obvious that space is an issue when you run into
  a problem with Docker. If you see a weird behaviour, try ``breeze cleanup`` command.
  Also see `pruning <https://docs.docker.com/config/pruning/>`_ instructions from Docker.
- **Docker context**: Recent versions of Docker Desktop are by default configured to use ``desktop-linux``
  docker context that uses a docker socket created in the user home directory. Older versions (and plain
  Docker Engine) use ``/var/run/docker.sock`` and the ``default`` context. Lightweight engines such as
  Colima create a ``colima`` context. Breeze tries to pick a suitable context automatically, but a leftover
  ``desktop-linux`` context after quitting Docker Desktop can still win even when Colima is the running
  engine.

  To point Breeze at a specific Docker socket (for example Colima), set ``DOCKER_HOST`` or pass
  ``--docker-host``::

      export DOCKER_HOST=unix://$HOME/.colima/default/docker.sock
      # or:
      breeze --docker-host unix://$HOME/.colima/default/docker.sock shell

  The ``--builder`` flag selects the Buildx builder / docker context name used for
  ``docker buildx build``. Prefer ``--docker-host`` / ``DOCKER_HOST`` when you only need to choose
  which engine socket to talk to.

Here is an example configuration with more than 200GB disk space for Docker:

.. raw:: html

    <div align="center">
        <img src="images/disk_space_osx.png" width="640" alt="Disk space MacOS">
    </div>


- **Docker is not running** - even if it is running with Docker Desktop. This is an issue
  specific to Docker Desktop 4.13.0 (released in late October 2022). Please upgrade Docker
  Desktop to 4.13.1 or later to resolve the issue. For technical details, see also
  `docker/for-mac#6529 <https://github.com/docker/for-mac/issues/6529>`_.

**Docker errors that may come while running breeze**

- If docker not running in python virtual environment:

    1. Create the docker group if it does not exist: ``sudo groupadd docker``
    2. Add your user to the docker group: ``sudo usermod -aG docker $USER``
    3. Log in to the new docker group: ``newgrp docker``
    4. Check if docker can be run without root: ``docker run hello-world``
    5. In some cases you might make sure that "Allow the default Docker socket to be used" in "Advanced" tab of "Docker Desktop" settings is checked-out

    .. raw:: html

        <div align="center">
            <img src="images/docker_socket.png" width="640" alt="Docker socket used">
        </div>

Note: If you use Colima, please follow instructions in Colima section at:
`Contributors Quick Start Guide </contributing-docs/03_contributors_quick_start.rst>`__

Docker Compose
--------------

- **Version**: Install the latest stable `Docker Compose <https://docs.docker.com/compose/install/>`_
  and add it to the PATH. ``Breeze`` detects if you are using version that is too old and warns you to upgrade.
- **Permissions**: Configure permission to be able to run the ``docker-compose`` command by your user.

Docker in WSL 2
---------------

- **WSL 2 installation** :
    Install WSL 2 and a Linux Distro (e.g. Ubuntu) see
    `WSL 2 Installation Guide <https://docs.microsoft.com/en-us/windows/wsl/install-win10>`_ for details.

- **Docker Desktop installation** :
    Follow the `Docker Desktop installation guide for Windows <https://docs.docker.com/desktop/setup/install/windows-install/>`_.

- **Docker setting** :
    WSL integration needs to be enabled

.. raw:: html

    <div align="center">
        <img src="images/docker_wsl_integration.png" width="640" alt="Airflow Breeze - Docker WSL2 integration">
    </div>

- **WSL 2 Filesystem Performance** :
    Accessing the host Windows filesystem incurs a performance penalty,
    it is therefore recommended to do development on the Linux filesystem.
    E.g. Run ``cd ~`` and create a development folder in your Linux distro home
    and git pull the Airflow repo there.

- **WSL 2 Docker mount errors**:
    Another reason to use Linux filesystem, is that sometimes - depending on the length of
    your path, you might get strange errors when you try start ``Breeze``, such as
    ``caused: mount through procfd: not a directory: unknown:``. Therefore checking out
    Airflow in Windows-mounted Filesystem is strongly discouraged.

- **WSL 2 Docker volume remount errors**:
    If you're experiencing errors such as ``ERROR: for docker-compose_airflow_run
    Cannot create container for service airflow: not a directory`` when starting Breeze
    after the first time or an error like ``docker: Error response from daemon: not a directory.
    See 'docker run --help'.`` when running the prek tests, you may need to consider
    `installing Docker directly in WSL 2 <https://dev.to/bowmanjd/install-docker-on-windows-wsl-without-docker-desktop-34m9>`_
    instead of using Docker Desktop for Windows.

- **WSL 2 Memory Usage** :
    WSL 2 can consume a lot of memory under the process name "Vmmem". To reclaim the memory after
    development you can:

    * On the Linux distro clear cached memory: ``sudo sysctl -w vm.drop_caches=3``
    * If no longer using Docker you can quit Docker Desktop
      (right click system try icon and select "Quit Docker Desktop")
    * If no longer using WSL you can shut it down on the Windows Host
      with the following command: ``wsl --shutdown``

- **Developing in WSL 2**:
    You can use all the standard Linux command line utilities to develop on WSL 2.
    Further VS Code supports developing in Windows but remotely executing in WSL.
    If VS Code is installed on the Windows host system then in the WSL Linux Distro
    you can run ``code .`` in the root directory of you Airflow repo to launch VS Code.

The uv tool
-----------

We are recommending to use the ``uv`` tool to manage your virtual environments and generally as a swiss-knife
of your Python environment (it supports installing various versions of Python, creating virtual environments,
installing packages, managing workspaces and running development tools.).

Installing ``uv`` is described in the `uv documentation <https://docs.astral.sh/uv/getting-started/installation/>`_.
We highly recommend using ``uv`` to manage your Python environments, as it is very comprehensive,
easy to use, it is faster than any of the other tools available (way faster!) and has a lot of features
that make it easier to work with Python.

The ``gh`` cli needed for release managers
------------------------------------------

The ``gh`` GitHub CLI is a command line tool that allows you to interact with GitHub repositories, issues, pull
requests, and more. It is useful for release managers to automate tasks such as creating releases,
managing issues, and starting workflows (for example during documentation building). Release
managers should have ``gh`` installed (see `gh installation guide <https://github.com/cli/cli>`_) and they
should follow configuration steps to authorize ``gh`` in their local airflow repository (basically
running ``gh auth login`` command and following the instructions).


Alternative: pipx tool
----------------------

However, we do not want to be entirely dependent on ``uv`` as it is a software governed by a VC-backed vendor,
so we always want to provide open-source governed alternatives for our tools. If you can't or do not want to
use ``uv``, we got you covered. Another tool you can use to manage development tools (and ``breeze`` development
environment) is Python-Software-Foundation managed ``pipx``. The ``pipx`` tool is created by the creators
of ``pip`` from `Python Packaging Authority <https://www.pypa.io/en/latest/>`_

Note that ``pipx`` >= 1.4.1 should be used.

Install pipx

.. code-block:: bash

    pip install --user "pipx>=1.4.1"

Breeze, is not globally accessible until your PATH is updated. Add <USER FOLDER>\.local\bin as a variable
environments. This can be done automatically by the following command (follow instructions printed).

.. code-block:: bash

    pipx ensurepath

In case ``pipx`` is not in your PATH, you can run it with Python module:

.. code-block:: bash

    python -m pipx ensurepath


Resources required
==================

Memory
------

Minimum 4GB RAM for Docker Engine is required to run the full Breeze environment.

On macOS, Docker Desktop allocates 50% of the host's memory to its virtual machine by default.
An allocation of 4 GB is a reasonable starting point for Breeze. If you need more memory,
increase the memory limit in the
`Docker Desktop resource settings <https://docs.docker.com/desktop/settings-and-maintenance/settings/#advanced>`_.

On Windows WSL 2 expect the Linux Distro and Docker containers to use 7 - 8 GB of RAM.

Disk
----

Minimum 40GB free disk space is required for your Docker Containers.

On macOS, Docker images and containers can take up more disk space over time. Run
``breeze cleanup`` periodically to reclaim space. If Docker Desktop reaches its disk usage
limit and your Mac has enough free disk space, see the `Docker Desktop disk usage settings
<https://docs.docker.com/desktop/settings-and-maintenance/settings/#advanced>`_ to increase the limit.

On WSL2 you might want to increase your Virtual Hard Disk by following:
`Expanding the size of your WSL 2 Virtual Hard Disk <https://docs.microsoft.com/en-us/windows/wsl/compare-versions#expanding-the-size-of-your-wsl-2-virtual-hard-disk>`_

There is a command ``breeze ci resource-check`` that you can run to check available resources. See below
for details.

Cleaning the environment
------------------------

You may need to clean up your Docker environment occasionally. The images are quite big (a CI image
takes about 10 GB) and, if you often rebuild/update them, you may end up with some unused image data.

To clean up the Docker environment:

1. Stop Breeze with ``breeze down``. (If Breeze is already running)

2. Run the ``breeze cleanup`` command.

3. Run ``docker images --all`` and ``docker ps --all`` to see what is left.

   ``breeze cleanup`` keeps the containers of other projects. It removes the untagged images that have the
   ``org.apache.airflow.image`` label, which includes the old copies of images built from the official
   Airflow image. With ``--all``, it also removes the tagged images that have this label. After
   ``breeze ci-image build`` without ``--run-in-parallel`` or ``--prepare-buildx-cache``, after
   ``breeze ci-image pull`` without ``--run-in-parallel``, and after the automatic CI image build of
   commands such as ``breeze shell``, Breeze lists the other tagged CI images that no container uses when
   the layers that no other image shares add up to more than 20 GB.

If you run into disk space errors, consider pruning your Docker images with the ``docker system prune --all``
command. You may need to restart the Docker Engine before running this command.

In case of disk space errors on macOS, increase the disk space available for Docker. See
`Disk <#disk>`_ for details.


Installation
============
First, clone the Airflow repository, but make sure not to clone it into your home directory. Cloning it into your home directory will cause the following error:
``Your Airflow sources are checked out in /Users/username/airflow, which is also your AIRFLOW_HOME where Airflow writes logs and database files. This setup is problematic because Airflow might overwrite or clean up your source code and .git repository.``

.. code-block:: bash

    git clone https://github.com/apache/airflow.git

Set your working directory to the root of this cloned repository.

.. code-block:: bash

    cd  airflow

The recommended way to make ``breeze`` available is to install a small **shim script** at
``~/.local/bin/breeze`` that runs breeze from the ``dev/breeze`` folder of the current git
worktree via ``uv run --locked``, with every dependency pinned by the committed
``dev/breeze/uv.lock``. This avoids a single global install and means each git worktree
(including ephemeral worktrees used by coding agents) gets its own breeze, tied to that
worktree's sources. Because the shim is a real file on ``PATH``, subprocesses (pre-commit
hooks, CI scripts, dev tools) see it just like a ``uv tool``-installed binary. See
`ADR 0017 <adr/0017-use-uvx-to-run-breeze-from-local-sources.md>`_ for the rationale.

The easiest way to set this up is to run the helper script:

.. code-block:: bash

    ./scripts/tools/setup_breeze

It checks for ``uv``, refuses to proceed if a legacy global breeze install is present
(see Uninstalling Breeze below), then writes the shim to ``~/.local/bin/breeze`` and
marks it executable. To do it manually, write this file to ``~/.local/bin/breeze`` and
``chmod +x`` it:

.. code-block:: bash

    #!/usr/bin/env bash
    # Apache Airflow breeze shim — managed by scripts/tools/setup_breeze (ADR 0017).
    set -e
    repo_root=$(git rev-parse --show-toplevel 2>/dev/null) || {
        echo "breeze: not inside a git repository — cd into an Airflow worktree first" >&2
        exit 1
    }
    if [ ! -d "${repo_root}/dev/breeze" ]; then
        echo "breeze: ${repo_root} is not an Airflow worktree (no dev/breeze)" >&2
        exit 1
    fi
    exec env AIRFLOW_ROOT_PATH="${repo_root}" SKIP_BREEZE_SELF_UPGRADE_CHECK=1 \
        uv run --project "${repo_root}/dev/breeze" --locked --quiet breeze "$@"

Then ``breeze`` invoked from any Airflow checkout uses that checkout's source. The first call in
a fresh worktree pays a one-time sync of ``dev/breeze/.venv``; subsequent calls reuse it.

Alternative: legacy global install (``uv tool`` or ``pipx``)
------------------------------------------------------------

If you prefer a single global install on ``PATH`` (the pre-ADR-0017 behaviour), you can still
install Breeze with ``uv tool`` or ``pipx``. This is *not* recommended for setups with multiple
checkouts or git worktrees, because all worktrees end up sharing one ``breeze`` binary tied to
whichever source tree was last used for ``uv tool install --force``. It also conflicts with the
shim approach above — both target ``~/.local/bin/breeze``.

.. code-block:: bash

    uv tool install -e ./dev/breeze


.. code-block:: bash

    pipx install -e ./dev/breeze


.. note:: Note for Windows users

    The ``./dev/breeze`` in command about is a PATH to sub-folder where breeze source packages are.
    If you are on Windows, you should use Windows way to point to the ``dev/breeze`` sub-folder
    of Airflow either as absolute or relative path. For example:

    .. code-block:: bash

        uv tool install -e dev\breeze

    or

    .. code-block:: bash

        pipx install -e dev\breeze

Once either installation completes, you should have ``breeze`` available to run by ``breeze``
command (the recommended setup uses a shim script at ``~/.local/bin/breeze`` that delegates
to ``uvx``; the legacy global install puts a fully-installed binary at the same path).

Those are all available commands for Breeze and details about the commands are described below:

.. image:: ./images/output-commands.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output-commands.svg
  :width: 100%
  :alt: Breeze commands

Under the recommended uvx-based setup, Breeze always runs from the ``dev/breeze`` folder of the
current git worktree, and ``uvx`` automatically rebuilds its cached environment whenever
``pyproject.toml`` / ``uv.lock`` change — so there is no manual self-upgrade step.

If you used the legacy global install, Breeze is linked to the checked-out sources of Airflow it
was installed from, so Breeze will automatically use the latest version of those sources. When
breeze's own dependencies are updated, ``breeze`` commands will offer you to run self-upgrade,
which you can also run at any time:

.. code-block:: bash

    breeze setup self-upgrade

If you have several checked-out Airflow sources, the legacy global install will warn you if you
are using it from a different source tree and offer you to re-install from those sources — to
make sure that you are using the right version. (The recommended uvx-based setup avoids this
class of problem entirely: each worktree has its own ephemeral install.)

You can skip Breeze's upgrade check by setting ``SKIP_BREEZE_UPGRADE_CHECK`` variable to non empty value.

By default Breeze works on the version of Airflow that you run it in - in case you are outside of the
sources of Airflow and you installed Breeze from a directory - Breeze will be run on Airflow sources from
where it was installed.

You can run ``breeze setup version`` command to see where breeze installed from and what are the current sources
that Breeze works on

.. warning:: Upgrading from earlier Python version

    If breeze complains it needs a newer Python than what it picked up:

    * **Recommended (uvx) setup:** export ``UV_PYTHON`` to the desired version before invoking
      breeze, e.g.:

        .. code-block:: bash

            UV_PYTHON=3.11 breeze ...

      or set it permanently in your shell rc. ``uvx`` will rebuild its cached environment with
      that interpreter on the next call.

    * **Legacy global install:** force-reinstall Breeze with ``uv`` (or ``pipx``):

        .. code-block:: bash

            uv tool install --force -e ./dev/breeze

        or

        .. code-block:: bash

            pipx install --force -e ./dev/breeze

    .. note:: Note for Windows users

        The ``./dev/breeze`` in command about is a PATH to sub-folder where breeze source packages are.
        If you are on Windows, you should use Windows way to point to the ``dev/breeze`` sub-folder
        of Airflow either as absolute or relative path. For example:

        .. code-block:: bash

            uv tool install --force -e dev\breeze

        or

        .. code-block:: bash

            pipx install --force -e dev\breeze


    .. note:: creating virtual env for ``apache-airflow-breeze`` with a specific python version

        For the recommended uvx setup, ``UV_PYTHON=3.11.16 breeze ...`` selects the Python version
        for the cached environment.

        For a legacy global install, ``uv tool install`` or ``pipx install`` use the default system
        python version to create the virtual env for breeze. You can pin a specific version with
        ``--python``:

        .. code-block:: bash

            uv tool install  --python 3.11.16 ./dev/breeze --force

        or

        .. code-block:: bash

            pipx install -e ./dev/breeze --python /Users/airflow/.pyenv/versions/3.11.16/bin/python --force


Running Breeze for the first time
---------------------------------

The First time you run Breeze, it pulls and builds a local version of Docker images.
It pulls the latest Airflow CI images from the
`GitHub Container Registry <https://github.com/orgs/apache/packages?repo_name=airflow>`_
and uses them to build your local Docker images. Note that the first run (per python) might take up to 10
minutes on a fast connection to start. Subsequent runs should be much faster.

Once you enter the environment, you are dropped into bash shell of the Airflow container and you can
run tests immediately.

To use the full potential of breeze you should set up autocomplete. The ``breeze`` command comes
with a built-in bash/zsh/fish autocomplete setup command. After installing,
when you start typing the command, you can use <TAB> to show all the available switches and get
auto-completion on typical values of parameters that you can use.

You should set up the autocomplete option automatically by running:

.. code-block:: bash

   breeze setup autocomplete

Breeze setup
------------

Breeze has tools that you can use to configure defaults and breeze behaviours and perform some maintenance
operations that might be necessary when you add new commands in Breeze. It also allows to configure your
host operating system for Breeze autocompletion.

These are all available flags of ``setup`` command:

.. image:: ./images/output_setup.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_setup.svg
  :width: 100%
  :alt: Breeze setup

Creating a worktree for a second task
.....................................

To work on two revisions at once, run this from the root of your Airflow checkout:

.. code-block:: bash

   breeze setup add-worktree ../airflow-review upstream/main
   cd ../airflow-review
   git switch -c my-fix

Use a new directory under an existing parent and wait for the command to finish before editing.
Breeze replaces each unchanged file with a shared copy, so an edit made to a file in the new
worktree while the command runs can be lost.
Pass ``--dry-run`` to resolve the revision and check the destination without creating a worktree.
On Git older than 2.36, the preview cannot check existing worktree registrations.
Git checks out the specified revision with a detached HEAD. Omit the revision to use the current HEAD.
Use a single revision that ``git rev-parse --verify`` resolves to a commit or a tag pointing to one.
The command uses local refs, so fetch first if you need the latest upstream commit.
If your clone has no remote named ``upstream``, use a local branch or commit ID instead.

Breeze looks for a worktree on the same filesystem at the requested commit. Otherwise, it tries
nearby revisions first, counting commits that are in one history but not the other.
It checks the actual contents before sharing disk blocks, so uncommitted edits stay in their own
worktree. This requires a filesystem that supports copy-on-write clones on macOS or reflinks on
Linux. Sharing requires Git 2.36 or newer and, on Linux, Python 3.12 or newer.

Allow enough space for a full checkout during creation and extra time for the comparison.
Breeze leaves the files Git wrote in place when cloning is unavailable. A post-checkout hook
runs after the files are shared, with the arguments Git passes it for a new worktree.
Breeze only tries to share files when you create the worktree. Files rewritten by
a later rebase can take up additional space. If you interrupt the command while it shares
files, the worktree stays in place and the post-checkout hook does not run. A forced
interruption can also leave a private ``.breeze-*`` directory in the new checkout. Git ignores
its contents, which may include an unverified copy of a local file. After the process stops,
remove any such leftover directory. Use ``git worktree remove`` to remove the worktree.

.. image:: ./images/output_setup_add-worktree.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_setup_add-worktree.svg
  :width: 100%
  :alt: Breeze setup add-worktree

Setting up autocompletion
.........................

You get the auto-completion working when you re-enter the shell (follow the instructions printed).
The command will warn you and not reinstall autocomplete if you already did, but you can
also force reinstalling the autocomplete via:

.. code-block:: bash

   breeze setup autocomplete --force

These are all available flags of ``setup autocomplete`` command:

.. image:: ./images/output_setup_autocomplete.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_setup_autocomplete.svg
  :width: 100%
  :alt: Breeze setup autocomplete

Breeze setup self-upgrade
.........................

You can self-upgrade breeze automatically - which will reinstall all the latest dependencies of breeze. This
should generally happen automatically, but sometimes when your installation is broken you might need
to force the upgrade. These are all available flags of ``self-upgrade`` command:

.. image:: ./images/output_setup_self-upgrade.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_setup_self-upgrade.svg
  :width: 100%
  :alt: Breeze setup self-upgrade


Breeze setup version
....................

You can display Breeze version and with ``--verbose`` flag it can provide more information: where
Breeze is installed from and details about setup hashes.

These are all available flags of ``version`` command:

.. image:: ./images/output_setup_version.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_setup_version.svg
  :width: 100%
  :alt: Breeze version


Breeze setup config
....................

You can configure and inspect settings of Breeze command via this command: Python version, Backend used as
well as backend versions.

Another part of configuration is enabling/disabling cheatsheet, asciiart. The cheatsheet and asciiart can
be disabled - they are "nice looking" and cheatsheet
contains useful information for first time users but eventually you might want to disable both if you
find it repetitive and annoying.

With the config setting colour-blind-friendly communication for Breeze messages. By default we communicate
with the users about information/errors/warnings/successes via colour-coded messages, but we can switch
it off by passing ``--no-colour`` to config in which case the messages to the user printed by Breeze
will be printed using different schemes (italic/bold/underline) to indicate different kind of messages
rather than colours.

You can also switch off the separate Docker Compose project that Breeze uses for each git worktree with
``--no-worktree-isolation`` (see `Stopping the environment <03_developer_tasks.rst#stopping-the-environment>`_).
The setting applies to every worktree of the checkout.

Breeze stops when it detects Podman instead of Docker. You can switch on experimental Podman support
with ``--podman``. Breeze then skips the Docker version check, but still runs all its commands through
the ``docker`` CLI, so Podman must provide it (for example with the ``podman-docker`` package), and
Docker Compose v2 must be available. Not every Breeze command works with Podman yet - for example
building the images may fail, because the Dockerfiles need BuildKit. See
`#54894 <https://github.com/apache/airflow/issues/54894>`_ for progress.
The setting applies to every worktree of the checkout.

These are all available flags of ``setup config`` command:

.. image:: ./images/output_setup_config.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_setup_config.svg
  :width: 100%
  :alt: Breeze setup config

Automating breeze installation
------------------------------

Breeze on POSIX-compliant systems (Linux, MacOS) can be automatically installed by running the
``scripts/tools/setup_breeze`` bash script. It checks/installs ``uv``, refuses to proceed if a
legacy global breeze install is present, then writes the shim script (see ADR 0017) to
``~/.local/bin/breeze``.


Uninstalling Breeze
-------------------

Under the recommended uvx-based setup, just delete the shim script:

.. code-block:: bash

    rm ~/.local/bin/breeze

To also drop the cached environment:

.. code-block:: bash

    uv cache clean apache-airflow-breeze

If you used the legacy global install, use the appropriate tool to uninstall it:

.. code-block:: bash

    uv tool uninstall apache-airflow-breeze

This will also remove breeze from the folder: ``${HOME}.local/bin/``

.. code-block:: bash

    pipx uninstall apache-airflow-breeze

----


Next step: Follow the `Customizing <02_customizing.rst>`_ guide to customize your environment.
