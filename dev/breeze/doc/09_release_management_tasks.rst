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

Release management tasks
------------------------

Maintainers also can use Breeze for other purposes (those are commands that regular contributors likely
do not need or have no access to run). Those are usually connected with releasing Airflow:

**The outline for this document in GitHub is available at top-right corner button (with 3-dots and 3 lines).**

Those are all of the available release management commands:

.. image:: ./images/output_release-management.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management.svg
  :width: 100%
  :alt: Breeze release management

Airflow release commands
........................

Running Airflow release commands is part of the release procedure performed by the release managers
and it is described in detail in `dev <dev/README_RELEASE_AIRFLOW.md>`_ .

Preparing Airflow distributions
""""""""""""""""""""""""""

You can prepare Airflow distributions using Breeze:

.. code-block:: bash

     breeze release-management prepare-airflow-distributions

This prepares Airflow .whl package in the dist folder.

Again, you can specify optional ``--distribution-format`` flag to build selected formats of Airflow distributions,
default is to build ``both`` type of distributions ``sdist`` and ``wheel``.

.. code-block:: bash

     breeze release-management prepare-airflow-distributions --distribution-format=wheel

If you pass ``--tag`` fag, the distribution will create a source tarball release along with sdist.
``--tag`` flag corresponds to actual tag in git.


.. image:: ./images/output_release-management_prepare-airflow-distributions.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-airflow-distributions.svg
  :width: 100%
  :alt: Breeze release-management prepare-airflow-distributions


Preparing tarballs
""""""""""""""""""

You can prepare source tarball using Breeze - they are used as official releases according to ASF release policies.

.. code-block:: bash

     breeze release-management prepare-tarball

This prepares airflow -source.tar.gz package in the dist folder.

.. code-block:: bash

     breeze release-management prepare-tarball

You can also specify distribution name which distribution of Airflow you are preparing the tarball for.
By default it is "apache_airflow". The version will be automatically derived from the version specified
in the --tag

.. code-block:: bash

     breeze release-management prepare-tarball --tarball-type apache_airflow_ctl

When testing from HEAD of the branch when the tag

.. image:: ./images/output_release-management_prepare-tarball.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-tarball.svg
  :width: 100%
  :alt: Breeze release-management prepare-tarball

Validating Release Candidate for PMC
"""""""""""""""""""""""""""""""""""""

PMC members can use Breeze to run an automated verification of release candidates as an optional
cross-check to the manual verification steps.

See the full manual process in ``dev/README_RELEASE_AIRFLOW.md`` under "Verify the release candidate by PMC members".

If the automation output disagrees with the manual verification, treat the manual verification as
authoritative and report the discrepancy.

This command validates SVN files, GPG signatures, SHA512 checksums, Apache RAT licenses, and
reproducible builds.

.. warning::

      **Deprecation notice:** All checks except ``reproducible-build`` will be deprecated upon full
      migration to Apache Trusted Releases (ATR). After migration, only the reproducible build check
      will remain as the primary automated verification.

Implementation notes
^^^^^^^^^^^^^^^^^^^^

* Reproducible build verification checks out the release tag, builds packages using the same
  breeze commands as documented in README_RELEASE_AIRFLOW.md, and compares with SVN artifacts.
* The validator performs a fast check for **SVN working copy locks** and fails early rather than
  hanging on an ``svn`` command.

Supported distributions
^^^^^^^^^^^^^^^^^^^^^^^

Currently supported:

* ``--distribution airflow``

Other values (``providers``, ``airflowctl``, ``python-client``) exist for future expansion but are not yet implemented.

.. code-block:: bash

          breeze release-management verify-rc-by-pmc \
               --distribution airflow \
               --version 3.1.3rc1 \
               --task-sdk-version 1.1.3rc1 \
               --path-to-airflow-svn ~/asf-dist/dev/airflow

You can run individual checks by specifying the ``--checks`` flag:

.. code-block:: bash

    breeze release-management verify-rc-by-pmc \
      --distribution airflow \
      --version 3.1.3rc1 \
     --task-sdk-version 1.1.3rc1 \
      --path-to-airflow-svn ~/asf-dist/dev/airflow \
      --checks reproducible-build,svn,licenses,signatures,checksums

.. note::

   This command is covered by Breeze integration tests that validate behavior against historical
   SVN snapshots (pinned revisions) to keep it stable over time.

.. image:: ./images/output_release-management_verify-rc-by-pmc.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_verify-rc-by-pmc.svg
  :width: 100%
  :alt: Breeze release-management verify-rc-by-pmc

Start minor branch of Airflow
"""""""""""""""""""""""""""""

When we create a new minor branch of Airflow, we need to perform a few maintenance tasks. This command
automates it.

.. code-block:: bash

     breeze release-management create-minor-branch

.. image:: ./images/output_release-management_create-minor-branch.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_create-minor-branch.svg
  :width: 100%
  :alt: Breeze release-management create-minor-branch


Start beta process
""""""""""""""""""

When we prepare a beta pre-release, we automate some of the steps we need to do.

.. code-block:: bash

     breeze release-management start-beta-process

.. image:: ./images/output_release-management_start-beta-process.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_start-beta-process.svg
  :width: 100%
  :alt: Breeze release-management start-beta-process

Start release candidate process
"""""""""""""""""""""""""""""""

When we prepare release candidate, we automate some of the steps we need to do.

.. code-block:: bash

     breeze release-management start-rc-process

.. image:: ./images/output_release-management_start-rc-process.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_start-rc-process.svg
  :width: 100%
  :alt: Breeze release-management start-rc-process

Start release process
"""""""""""""""""""""

When we prepare final release, we automate some of the steps we need to do.

.. code-block:: bash

     breeze release-management start-release

.. image:: ./images/output_release-management_start-release.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_start-rc-process.svg
  :width: 100%
  :alt: Breeze release-management start-rc-process

Generating Airflow core Issue
"""""""""""""""""""""""""

You can use Breeze to generate a Airflow core issue when you release new airflow.

.. image:: ./images/output_release-management_generate-issue-content-core.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_generate-issue-content-core.svg
  :width: 100%
  :alt: Breeze generate-issue-content-core


Preparing Python Clients
""""""""""""""""""""""""

The **Python client** source code can be generated and Python client distribution could be built. For that you
need to have python client's repository checked out


.. code-block:: bash

     breeze release-management prepare-python-client --python-client-repo ~/code/airflow-client-python

You can also generate python client with custom security schemes.

These are all of the available flags for the command:

.. image:: ./images/output_release-management_prepare-python-client.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-python-client.svg
  :width: 100%
  :alt: Breeze release management prepare Python client


Releasing Production images
"""""""""""""""""""""""""""

The **Production image** can be released by release managers who have permissions to push the image. This
happens only when there is an RC candidate or final version of Airflow released.  Normally it happens in CI,
via ("Release PROD images" workflow that uses appropriate breeze commands, but you can also do it locally,
providing that you are release manager and you have write access to the DockerHub registry.

You release "regular" and "slim" images as separate steps.

Releasing "regular" images:

.. code-block:: bash

     breeze release-management release-prod-images --airflow-version 3.0.0

Or "slim" images:

.. code-block:: bash

     breeze release-management release-prod-images --airflow-version 3.0.0 --slim-images

By default when you are releasing the "final" image, we also tag image with "latest" tags but this
step can be skipped if you pass the ``--skip-latest`` flag (last python version is always tagged
as non-versioned image). For example:

* airflow-3.0.0-python3.12 is tagged as airflow-3.0.0

If `airflow-3.0.0' is the latest version:

* airflow-3.0.0-python3.12 is tagged as airflow-latest
* airflow-3.0.0-python3.12 is tagged as airflow-latest-python3.12
* airflow-3.0.0-python3.11 is tagged as airflow-latest-python3.11

and so on.

This command by default uses either emulation or you need to have driver configured to be able to build
a multi-platform image on your local machine - but this might be long (for emulation) or a bit complex to
setup (to have multi-hardware support in your buildx driver). The steps to do so are described in the
`MANUALLY_BUILDING_IMAGES.md <../../MANUALLY_BUILDING_IMAGES.md>`__ document.

However you can also use the ``--metadata-folder`` flag to specify the folder with metadata files where
information about the image is stored and build the images separately on each hardware. The images are pushed
to the registry as ``digest-only`` images without tags and digest information is stored in the locally generated
metadata files. You can then transfer the metadata files generated on different hardware to a single machine
and run ``breeze merge-production-images`` command below to merge and publish such
multi-platform image. Again - details of this process are described in the same
`MANUALLY_BUILDING_IMAGES.md <../../MANUALLY_BUILDING_IMAGES.md>`__ document. In case ``--metadata-folder``,
tagging is skipped and it is only performed when you merge the images.

Releasing "regular" images:

.. code-block:: bash

     breeze release-management release-prod-images --airflow-version 3.0.0 --metadata-folder dist

Or "slim" images:

.. code-block:: bash

     breeze release-management release-prod-images --airflow-version 3.0.0 --slim-images --metadata-folder dist

These are all of the available flags for the ``release-prod-images`` command:

.. image:: ./images/output_release-management_release-prod-images.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_release-prod-images.svg
  :width: 100%
  :alt: Breeze release management release prod images

Merging Production images
"""""""""""""""""""""""""

As described in the previous step, when you are building images separately - on separate hardware (ARM separately
and AMD separately), you push images as ``digest-only`` images without tags and digest information is stored
in the locally generated metadata files. You can then transfer the metadata files generated on different
hardware to a single machine and run ``breeze merge-production-images`` command below to merge and publish
such multi-platform image.

You merge "regular" and "slim" images as separate steps.

Merging "regular" images (after getting all the metadata files in the metadata folder):

.. code-block:: bash

     breeze release-management merge-prod-images --airflow-version 3.0.0 --metadata-folder dist

Or "slim" images:

.. code-block:: bash

     breeze release-management release-prod-images --airflow-version 2.4.0 --slim-images dist

By default when you are releasing the "final" image, we also tag image with "latest" tags but this
step can be skipped if you pass the ``--skip-latest`` flag.

These are all of the available flags for the ``merge-prod-images`` command:

.. image:: ./images/output_release-management_merge-prod-images.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_merge-prod-images.svg
  :width: 100%
  :alt: Breeze release management merge prod images

The images are also aliased in dockerhub as appropriate.

Publishing staged Production images
"""""""""""""""""""""""""""""""""""

The release workflow does not build or merge the images in Docker Hub. It builds them in a staging
repository in GitHub Container Registry and merges them there with ``--staged-digests-folder``, which
tags each merged image with a suffix unique to the run, records its digest and skips the aliases. Only then, in a job that needs a release
manager's approval, it copies the images from the staging repository to Docker Hub, by the recorded
digests, and creates the aliases:

.. code-block:: bash

     breeze release-management merge-prod-images --airflow-version 3.0.0 --metadata-folder dist \
         --dockerhub-repo ghcr.io/apache/airflow/release-staging --staged-digests-folder staged \
         --staging-tag-suffix run-1
     breeze release-management publish-prod-images --airflow-version 3.0.0 \
         --staging-repo ghcr.io/apache/airflow/release-staging --staged-digests-folder staged

Copying keeps the digests, so the published images are the ones the release manager approved, along
with the SBOM and provenance attestations BuildKit stored in them.

These are all of the available flags for the ``publish-prod-images`` command:

.. image:: ./images/output_release-management_publish-prod-images.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_publish-prod-images.svg
  :width: 100%
  :alt: Breeze release management publish prod images

Adding git tags for providers
"""""""""""""""""""""""""""""

This command can be utilized to manage git tags for providers within the Airflow remote repository during provider releases.
By default (``--clean-tags``), the command recreates tags that already exist and force-pushes them, so
you can re-run it after a failed push. Don't re-run it after a successful push: it would replace every
published tag with a new tag object and change the tag dates that the provider metadata uses as release
dates. Pass ``--no-clean-tags`` (or set ``CLEAN_TAGS=false``) to make it stop at the first tag that already
exists locally.

.. code-block:: bash

     breeze release-management tag-providers --release-date YYYY-MM-DD

These are all of the available flags for the ``tag-providers`` command:

.. image:: ./images/output_release-management_tag-providers.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_tag-providers.svg
  :width: 100%
  :alt: Breeze release management tag-providers

Helm Chart release commands
...........................

Preparing helm chart tarball
""""""""""""""""""""""""""""

You can prepare helm chart source tarball using Breeze:

.. code-block:: bash

     breeze release-management prepare-helm-chart-tarball

This prepares helm chart -source.tar.gz package in the dist folder.

You must specify ``--version`` and ``--version-suffix`` flags that specify
which version of Helm Chart you are preparing the tarball for.

.. code-block:: bash

     breeze release-management prepare-helm-chart-tarball --version 1.12.0 --version-suffix rc1

.. image:: ./images/output_release-management_prepare-helm-chart-tarball.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-helm-chart-tarball.svg
  :width: 100%
  :alt: Breeze release-management prepare-helm-chart-tarball


Preparing helm chart package
""""""""""""""""""""""""""""

You can prepare helm chart package and optionally sign it using Breeze:

.. code-block:: bash

     breeze release-management prepare-helm-chart-package

This prepares helm chart .tar.gz package in the dist folder.


.. code-block:: bash

     breeze release-management prepare-helm-chart-package --sign myemail@apache.org

.. image:: ./images/output_release-management_prepare-helm-chart-package.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-helm-chart-package.svg
  :width: 100%
  :alt: Breeze release-management prepare-helm-chart-package

Generating helm chart Issue
"""""""""""""""""""""""""

You can use Breeze to generate a helm chart issue when you release new helm chart.

.. image:: ./images/output_release-management_generate-issue-content-helm-chart.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_generate-issue-content-helm-chart.svg
  :width: 100%
  :alt: Breeze generate-issue-content-helm-chart


Provider release commands
.........................

Preparing provider release is part of the release procedure by the release managers
and it is described in detail in `dev <dev/README_RELEASE_PROVIDERS.md>`_ .

Preparing provider documentation
""""""""""""""""""""""""""""""""

You can use Breeze to prepare provider documentation.

The below example perform documentation preparation for providers.

.. code-block:: bash

     breeze release-management prepare-provider-documentation


You can also add ``--answer yes`` to perform non-interactive build.

.. image:: ./images/output_release-management_prepare-provider-documentation.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-provider-documentation.svg
  :width: 100%
  :alt: Breeze prepare-provider-documentation

Classifying provider changes
""""""""""""""""""""""""""""

You can use Breeze to classify each provider's unreleased changes using hard-coded,
high-confidence rules, flagging ambiguous commits as ``needs_llm`` for an agent or skill
to assess. The result is emitted as JSON, providing a deterministic alternative to the
``--non-interactive`` documentation run used purely for change discovery.

The below example classifies the pending changes for all providers.

.. code-block:: bash

     breeze release-management classify-provider-changes

.. image:: ./images/output_release-management_classify-provider-changes.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_classify-provider-changes.svg
  :width: 100%
  :alt: Breeze classify-provider-changes

Updating provider next version
""""""""""""""""""""""""""""""

You can use Breeze to update references to other providers automatically to the
next version of dependent providers, when they are commented with ``# use next version``
(or ``#use next version`` without space after ``#``).

The below example perform the upgrade.

.. code-block:: bash

     breeze release-management update-providers-next-version


.. image:: ./images/output_release-management_update-providers-next-version.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_update-providers-next-version.svg
  :alt: Breeze update-providers-next-version

Preparing providers
"""""""""""""""""""

You can use Breeze to prepare providers.

The distributions are prepared in ``dist`` folder. Note, that this command cleans up the ``dist`` folder
before running, so you should run it before generating Airflow package below as it will be removed.

The below example builds providers in the wheel format.

.. code-block:: bash

     breeze release-management prepare-provider-distributions --distribution-format wheel

The below example builds providers in both wheel and tar.gz (sdist) formats.

.. code-block:: bash

     breeze release-management prepare-provider-distributions

If you run this command without distributions, you will prepare all distributions, you can however specify
providers that you would like to build. By default ``both`` types of distributions are prepared (
``wheel`` and ``sdist``, but you can change it providing optional --distribution-format flag.

.. code-block:: bash

     breeze release-management prepare-provider-distributions google amazon

You can see all providers available by running this command:

.. code-block:: bash

     breeze release-management prepare-provider-distributions --help

If you pass ``--tag`` fag, the distribution will create a source tarball release along with sdist.
``--tag`` flag corresponds to actual tag in git.

.. note::

    Before each provider is built, Breeze runs ``git clean -fdx -e .venv -e .idea -e .vscode``
    inside the provider's source directory. This removes **all untracked and .gitignored**
    files under that path — locally generated docs (``docs/_api``), sphinx caches,
    ``__pycache__``, ``*.egg-info``, and any scratch files an RM produced while iterating.
    The cleanup is necessary because the flit-based providers ship with explicit
    ``[tool.flit.sdist]`` include lists that scan directories (``docs/``, ``tests/``,
    ``src/``) rather than asking git, so any in-tree leftovers would otherwise leak into
    the sdist/wheel and break reproducibility against the released artifacts on
    dist.apache.org.

    The top-level ``.venv``, ``.idea`` and ``.vscode`` directories at the **repository
    root** are unaffected — they live outside any provider directory and are not in any
    flit include path, so flit would never pick them up regardless. The ``-e .venv``,
    ``-e .idea`` and ``-e .vscode`` excludes are a safety net for the rare case where
    someone keeps a per-provider venv or IDE config **inside** the provider directory;
    in that case the cleanup will still preserve them.

    A dry-run pass (``git clean -ndx ...``) is printed first, so you see the list of
    files that are about to be removed before the destructive pass runs.


.. image:: ./images/output_release-management_prepare-provider-distributions.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-provider-distributions.svg
  :width: 100%
  :alt: Breeze prepare-provider-distributions

Installing providers
""""""""""""""""""""

In some cases we want to just see if the providers generated can be installed with Airflow without
verifying them. This happens automatically on CI for ``sdist`` packages but you can also run it manually if you
just prepared providers and they are present in ``dist`` folder.

.. code-block:: bash

     breeze release-management install-provider-distributions

You can also run the verification with an earlier Airflow version to check for compatibility.

.. code-block:: bash

    breeze release-management install-provider-distributions --use-airflow-version 2.4.0

All the command parameters are here:

.. image:: ./images/output_release-management_install-provider-distributions.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_install-provider-distributions.svg
  :width: 100%
  :alt: Breeze install-provider-distributions

Verifying providers
"""""""""""""""""""

Breeze can also be used to verify if provider classes are importable and if they are following the
right naming conventions. This happens automatically on CI but you can also run it manually if you
just prepared providers and they are present in ``dist`` folder.

.. code-block:: bash

     breeze release-management verify-provider-distributions

You can also run the verification with an earlier Airflow version to check for compatibility.

.. code-block:: bash

    breeze release-management verify-provider-distributions --use-airflow-version 2.4.0

All the command parameters are here:

.. image:: ./images/output_release-management_verify-provider-distributions.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_verify-provider-distributions.svg
  :width: 100%
  :alt: Breeze verify-provider-distributions

Generating Providers Metadata
"""""""""""""""""""""""""""""

The release manager can generate providers metadata per provider version - information about provider versions
including the associated Airflow version for the provider version (i.e first Airflow version released after the
provider has been released) and date of the release of the provider version.

These are all of the available flags for the ``generate-providers-metadata`` command:

.. image:: ./images/output_release-management_generate-providers-metadata.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_generate-providers-metadata.svg
  :width: 100%
  :alt: Breeze release management generate providers metadata


Generating Provider Issue
"""""""""""""""""""""""""

You can use Breeze to generate a provider issue when you release new providers.

.. image:: ./images/output_release-management_generate-issue-content-providers.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_generate-issue-content-providers.svg
  :width: 100%
  :alt: Breeze generate-issue-content-providers

Cleaning up of providers
""""""""""""""""""""""""

During the provider releases, we need to clean up the older provider versions in the SVN release folder.
Earlier this was done using a script, but now it is being migrated to a breeze command to ease the life of
release managers for providers. This can be achieved using ``breeze release-management clean-old-provider-artifacts``
command.


These are all available flags of ``clean-old-provider-artifacts`` command:

.. image:: ./images/output_release-management_clean-old-provider-artifacts.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_clean-old-provider-artifacts.svg
  :width: 100%
  :alt: Breeze Clean Old Provider Artifacts

Constraints management
......................

Generating constraints
""""""""""""""""""""""

Whenever ``pyproject.toml`` gets modified, the CI main job will re-generate constraint files. Those constraint
files are stored in separated orphan branches: ``constraints-main``, ``constraints-2-0``.

Those are constraint files as described in detail in the
`</contributing-docs/13_airflow_dependencies_and_extras.rst#pinned-constraint-files>`_ contributing documentation.


You can use ``breeze release-management generate-constraints`` command to manually generate constraints for
all or selected python version and single constraint mode like this:

.. warning::

   In order to generate constraints, you need to build all images with ``--upgrade-to-newer-dependencies``
   flag - for all python versions.


.. code-block:: bash

     breeze release-management generate-constraints --airflow-constraints-mode constraints

Constraints are generated separately for each python version and there are separate constraints modes:

* 'constraints' - those are constraints generated by matching the current Airflow version from sources
   and providers that are installed from PyPI. Those are constraints used by the users who want to
   install Airflow with pip.

* "constraints-source-providers" - those are constraints generated by using providers installed from
  current sources. While adding new providers their dependencies might change, so this set of providers
  is the current set of the constraints for Airflow and providers from the current main sources.
  Those providers are used by CI system to keep "stable" set of constraints.

* "constraints-no-providers" - those are constraints generated from only Apache Airflow, without any
  providers. If you want to manage Airflow separately and then add providers individually, you can
  use those.

In the ``constraints`` mode every provider is pinned at the newest version PyPI holds for it. Pre-releases
are only picked up with ``--allow-pre-releases`` (the constraints of a release candidate), except for the
candidates the current constraints branch already pins: those are kept while PyPI still serves them, so a
regular run does not undo a release candidate's constraints. ``--fail-on-pending-provider-candidates``
(the constraints of a final release) fails instead when a provider's newest version is a candidate that
was neither released nor yanked.

These are all available flags of ``generate-constraints`` command:

.. image:: ./images/output_release-management_generate-constraints.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_generate-constraints.svg
  :width: 100%
  :alt: Breeze generate-constraints

In case someone modifies ``pyproject.toml``, the scheduled CI Tests automatically upgrades and
pushes changes to the constraint files, however you can also perform test run of this locally using
the procedure described in the
`Manually generating image cache and constraints <../../MANUALLY_GENERATING_IMAGE_CACHE_AND_CONSTRAINTS.md>`_
which utilises multiple processors on your local machine to generate such constraints faster.

This bumps the constraint files to latest versions and stores hash of ``pyproject.toml``. The generated constraint
and ``pyproject.toml`` hash files are stored in the ``files`` folder and while generating the constraints diff
of changes vs the previous constraint files is printed.

Updating constraints
""""""""""""""""""""

Sometimes (very rarely) we might want to update individual distributions in constraints that we generated and
tagged already in the past. This can be done using ``breeze release-management update-constraints`` command.

These are all available flags of ``update-constraints`` command:

.. image:: ./images/output_release-management_update-constraints.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_update-constraints.svg
  :width: 100%
  :alt: Breeze update-constraints

You can read more details about what happens when you update constraints in the
`Manually generating image cache and constraints <../../MANUALLY_GENERATING_IMAGE_CACHE_AND_CONSTRAINTS.md>`_

Other release commands
......................

Publishing the documentation
""""""""""""""""""""""""""""

To publish the documentation generated by ``build-docs`` in Breeze to ``airflow-site``,
use the ``release-management publish-docs`` command:

.. code-block:: bash

     breeze release-management publish-docs

The publishing documentation consists of the following steps:

* checking out the latest ``main`` of cloned ``airflow-site``
* copying the documentation to ``airflow-site``
* running post-docs scripts on the docs to generate back referencing HTML for new versions of docs

.. code-block:: bash

     breeze release-management publish-docs <provider id>

Where ``provider id`` is a short form of provider name.

.. code-block:: bash

     breeze release-management publish-docs amazon

The flag ``--package-filter`` can be used to selectively publish docs during a release. The filters are glob
pattern matching full package names and can be used to select more than one package with single filter.

.. code-block:: bash

     breeze release-management publish-docs "apache-airflow-providers-microsoft*"


.. code-block:: bash

     breeze release-management publish-docs --override-versioned

The flag ``--override-versioned`` is a boolean flag that is used to override the versioned directories
while publishing the documentation.

.. code-block:: bash

     breeze release-management publish-docs --airflow-site-directory

You can also use shorthand names as arguments instead of using the full names
for Airflow providers. To find the short hand names, follow the instructions in :ref:`generating_short_form_names`.

The flag ``--airflow-site-directory`` takes the path of the cloned ``airflow-site``. The command will
not proceed if this is an invalid path.

When you have multi-processor machine docs publishing can be vastly sped up by using ``--run-in-parallel`` option when
publishing docs for multiple providers.

These are all available flags of ``release-management publish-docs`` command:

.. image:: ./images/output_release-management_publish-docs.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_publish-docs.svg
  :width: 100%
  :alt: Breeze Publish documentation

Adding back referencing HTML for the documentation
""""""""""""""""""""""""""""""""""""""""""""""""""

To add back references to the documentation generated by ``build-docs`` in Breeze to ``airflow-site``,
use the ``release-management add-back-references`` command. This is important to support backward compatibility
the Airflow documentation.

You have to specify which distributions you run it on. For example you can run it for all providers:

.. code-block:: bash

     breeze release-management add-back-references --airflow-site-directory DIRECTORY all-providers

The flag ``--airflow-site-directory`` takes the path of the cloned ``airflow-site``. The command will
not proceed if this is an invalid path.

You can also run the command for apache-airflow (core documentation):

.. code-block:: bash

     breeze release-management publish-docs --airflow-site-directory DIRECTORY apache-airflow

Also for helm-chart package:

.. code-block:: bash

     breeze release-management publish-docs --airflow-site-directory DIRECTORY helm-chart


You can also manually specify (it's auto-completable) list of distributions to run the command for including individual
providers - you can mix apache-airflow, helm-chart and providers this way:

.. code-block:: bash

     breeze release-management publish-docs --airflow-site-directory DIRECTORY apache.airflow apache.beam google


These are all available flags of ``release-management add-back-references`` command:

.. image:: ./images/output_release-management_add-back-references.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_add-back-references.svg
  :width: 100%
  :alt: Breeze Add Back References

SBOM generation tasks
.....................

Maintainers also can use Breeze for SBOM generation:

.. image:: ./images/output_sbom.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_sbom.svg
  :width: 100%
  :alt: Breeze sbom


Generating Provider requirements
""""""""""""""""""""""""""""""""

In order to generate SBOM information for providers, we need to generate requirements for them. This is
done by the ``generate-providers-requirements`` command. This command generates requirements for the
selected provider and python version, using the Airflow version specified.

.. image:: ./images/output_sbom_generate-providers-requirements.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_sbom_generate-providers-requirements.svg
  :width: 100%
  :alt: Breeze generate SBOM provider requirements

Generating SBOM information
"""""""""""""""""""""""""""

Thanks to our constraints captured for all versions of Airflow we can easily generate SBOM information for
Apache Airflow. SBOM information contains information about Airflow dependencies that are possible to consume
by our users and allow them to determine whether security issues in dependencies affect them. The SBOM
information is written directly to ``docs-archive`` in airflow-site repository.

These are all of the available flags for the ``update-sbom-information`` command:

.. image:: ./images/output_sbom_update-sbom-information.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_sbomt_update-sbom-information.svg
  :width: 100%
  :alt: Breeze update sbom information

Build all Airflow images
""""""""""""""""""""""""

In order to generate providers requirements, we need docker images with all Airflow versions pre-installed,
such images are built with the ``build-all-airflow-images`` command.
This command will build one docker image per python version, with all the Airflow versions >=2.0.0 compatible.

.. image:: ./images/output_sbom_build-all-airflow-images.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_sbom_build-all-airflow-images.svg
  :width: 100%
  :alt: Breeze build all Airflow images


Exporting SBOM information
""""""""""""""""""""""""""

The SBOM information published on our website can be converted into a spreadsheet that we are using to analyse security
properties of the dependencies. This is done by the ``export-dependency-information`` command.

.. image:: ./images/output_sbom_export-dependency-information.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_sbom_export-dependency-information.svg
  :width: 100%
  :alt: Breeze sbom export dependency information

Preparing Airflow Task SDK distributions
"""""""""""""""""""""""""""""""""""

You can prepare Airflow distributions using Breeze:

.. code-block:: bash

     breeze release-management prepare-task-sdk-distributions

This prepares Airflow Task SDK .whl package in the dist folder.

Again, you can specify optional ``--distribution-format`` flag to build selected formats of the Task SDK distributions,
default is to build ``both`` type of distributions ``sdist`` and ``wheel``.

.. code-block:: bash

     breeze release-management prepare-task-sdk-distributions --distribution-format=wheel

If you pass ``--tag`` fag, the distribution will create a source tarball release along with sdist.
``--tag`` flag corresponds to actual tag in git.

.. image:: ./images/output_release-management_prepare-task-sdk-distributions.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-task-sdk-distributions.svg
  :width: 100%
  :alt: Breeze release-management prepare-task-sdk-distributions


Preparing airflowctl distributions
"""""""""""""""""""""""""""""""""""

You can prepare Airflow distributions using Breeze:

.. code-block:: bash

     breeze release-management prepare-airflow-ctl-distributions

This prepares Airflow Task SDK .whl package in the dist folder.

Again, you can specify optional ``--distribution-format`` flag to build selected formats of the airflowctl distributions,
default is to build ``both`` type of distributions ``sdist`` and ``wheel``.

.. code-block:: bash

     breeze release-management prepare-airflow-ctl-distributions --distribution-format=wheel

If you pass ``--tag`` fag, the distribution will create a source tarball release along with sdist.
``--tag`` flag corresponds to actual tag in git.

.. image:: ./images/output_release-management_prepare-airflow-ctl-distributions.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-airflow-ctl-distributions.svg
  :width: 100%
  :alt: Breeze release-management prepare-airflow-ctl-distributions

Generating airflowctl changelog
""""""""""""""""""""""""""""""""

You can generate the RST changelog for an airflowctl release and have it automatically prepended to
``airflow-ctl/RELEASE_NOTES.rst``. The command reads the git log between two refs filtered to the
``airflow-ctl/`` directory, fetches PR metadata from GitHub, and categorises each PR by title prefix.

.. code-block:: bash

     breeze release-management generate-airflowctl-changelog --previous-release "airflow-ctl/0.1.3" --version "0.1.4"

``--current-release`` defaults to ``HEAD`` so you do not need to create the tag first. Pass
``--output-file -`` to print to stdout instead of modifying ``RELEASE_NOTES.rst``.

.. image:: ./images/output_release-management_generate-airflowctl-changelog.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_generate-airflowctl-changelog.svg
  :width: 100%
  :alt: Breeze release-management generate-airflowctl-changelog

Generating airflow-ctl issue
""""""""""""""""""""""""""""

You can use Breeze to generate an airflow-ctl issue when you release new airflow-ctl.

.. image:: ./images/output_release-management_generate-issue-content-airflow-ctl.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_generate-issue-content-airflow-ctl.svg
  :width: 100%
  :alt: Breeze release-management generate-issue-content-airflow-ctl

Preparing Apache Airflow Mypy distributions
""""""""""""""""""""""""""""""""""""""""""""

You can prepare Apache Airflow Mypy distributions using Breeze:

.. code-block:: bash

     breeze release-management prepare-mypy-distributions

This prepares Apache Airflow Mypy .whl package in the dist folder.

You can specify the optional ``--distribution-format`` flag to build selected formats of the Mypy distributions.
The default is ``wheel``.

.. code-block:: bash

     breeze release-management prepare-mypy-distributions --distribution-format=both

.. image:: ./images/output_release-management_prepare-mypy-distributions.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_prepare-mypy-distributions.svg
  :width: 100%
  :alt: Breeze release-management prepare-mypy-distributions

Publishing the documentation to S3
""""""""""""""""""""""""""""""""""

To publish the documentation generated by ``build-docs`` in Breeze to ``S3``,
use the ``release-management publish-docs-to-s3`` command:

.. code-block:: bash

     breeze release-management publish-docs-to-s3

The documentation publish to S3 should be done after the ``breeze release-management publish-docs`` command.
Once documentation is available in ``docs-archive`` directory of airflow-site, it can be published to S3.

The publishing documentation to S3 consists of the following steps:

.. code-block:: bash

     breeze release-management publish-docs --source-dir-path <> --destination-location <>

Where ``--source-dir-path`` is a doc-archive location path and ``--destination-location`` is the S3 bucket path.

.. code-block:: bash

     breeze release-management publish-docs --source-dir-path /User/pavan/airflow-site/docs-archive
     --destination-location s3://airflow-docs/docs

To exclude any documentation from publishing to S3, you can use the ``--exclude`` flag.

.. code-block:: bash

     breeze release-management publish-docs --source-dir-path /User/pavan/airflow-site/docs-archive
     --destination-location s3://airflow-docs/docs --exclude "amazon,apache.kafka"

To override the versioned directories while publishing the documentation to S3, you can use the ``--overwrite`` flag.

.. code-block:: bash

     breeze release-management publish-docs --source-dir-path /User/pavan/airflow-site/docs-archive
     --destination-location s3://airflow-docs/docs --overwrite

To check what documents will be published to S3, you can use the ``--dry-run`` flag.

.. code-block:: bash

     breeze release-management publish-docs --source-dir-path /User/pavan/airflow-site/docs-archive
     --destination-location s3://airflow-docs/docs --dry-run

After the sync the command rebuilds ``manifest/packages-metadata.json`` from a scan of every package in
the bucket. When several publishes to one bucket can run at once, sync with ``--skip-packages-metadata``
and rebuild the file in a separate, serialised step with ``--packages-metadata-only``, which needs no
``--source-dir-path``. The ``Publish Docs to S3`` workflow does this so that provider and Airflow docs
publishes can sync side by side.

.. code-block:: bash

     breeze release-management publish-docs-to-s3 --destination-location s3://airflow-docs/docs \
     --packages-metadata-only

These are all available flags of ``release-management publish-docs-to-s3`` command:

.. image:: ./images/output_release-management_publish-docs.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_publish-docs-to-s3.svg
  :width: 100%
  :alt: Breeze Publish documentation to S3


Trigger GitHub Actions docs publish workflow
"""""""""""""""""""""""""""""""""""""""""""""
To trigger the GitHub Actions workflow that publishes the documentation to S3, you can use the
``breeze workflow-run publish-docs`` command.

These are all available flags of ``workflow-run`` command:

.. image:: ./images/output_workflow-run.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_workflow-run.svg
  :width: 100%
  :alt: Workflow run command


.. code-block:: bash

     breeze workflow-run publish-docs --ref <ref> --exclude-docs <exclude-docs> --site-env <site-env> --refresh-site --skip-write-to-stable-folder <docs_packages>

     example:
      breeze workflow-run publish-docs --ref providers-amazon/1.0.0 --site-env live --refresh-site --skip-write-to-stable-folder amazon apache.kafka

``--ref`` specifies the Git reference tag checkout and build docs.
``--exclude-docs`` specifies the documentation packages to exclude from the publish process.
``--site-env`` specifies the environment to use for the site (e.g., auto, live, staging). the default is auto, based on the ref it decides live or staging.
``--refresh-site`` specifies whether to refresh the site after publishing the documentation. This triggers workflow on apache/airflow-site repository to refresh the site.
``--skip-write-to-stable-folder`` specifies the documentation packages to skip writing to the stable folder.
``--ignore-missing-inventories`` when set, the publish workflow will not fail if third-party intersphinx
inventories cannot be downloaded. By default, the publish workflow fails on missing inventories to ensure
complete cross-references in published documentation. Use this flag only when you need to publish despite
temporary third-party inventory outages.


These are all available flags of ``workflow-run publish-docs`` command:

.. image:: ./images/output_workflow-run_publish-docs.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_workflow-run_publish-docs.svg
  :width: 100%
  :alt: Breeze workflow-run publish-docs

Syncing the staging site with main
""""""""""""""""""""""""""""""""""

Before publishing release candidate docs to staging, reset the ``staging`` branches of
``apache/airflow-site`` and ``apache/airflow-site-archive`` to ``main`` with the
``breeze workflow-run sync-staging-to-main`` command. It triggers the ``reset-staging.yml`` workflow in both
repositories, which force-updates each ``staging`` branch to the current ``main`` commit (``main`` itself is
not changed); in ``apache/airflow-site`` it also rebuilds the staging site. Before asking for confirmation,
the command lists the commits that exist only on each ``staging`` branch (and would be dropped), so you can
tell whether the branch holds docs prepared for another release.

.. warning::

   Skip this step if a vote for any other release is in progress. The ``staging`` branches hold the
   docs prepared for that vote, and resetting them to ``main`` overwrites them. The command asks for
   confirmation before triggering the workflow.

These are all available flags of ``workflow-run sync-staging-to-main`` command:

.. image:: ./images/output_workflow-run_sync-staging-to-main.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_workflow-run_sync-staging-to-main.svg
  :width: 100%
  :alt: Breeze workflow-run sync-staging-to-main

Resolving the constraints for a release
"""""""""""""""""""""""""""""""""""""""

To trigger the GitHub Actions workflow that resolves, publishes and tags the constraints belonging to a
release, you can use the ``breeze workflow-run release-constraints`` command. The release commands trigger
it themselves, so this is for redoing a candidate's constraints or producing them for a release cut before
the workflow existed.

The stage is derived from ``--version`` alone, so it cannot be set inconsistently with it. A candidate
(``3.1.3rc1``) resolves allowing pre-releases for ``apache-airflow-providers-*`` — the providers of the wave
being voted on are on PyPI only as ``rcN`` versions. A final (``3.1.3``) resolves without them, and fails
while any provider's newest version on PyPI is still a candidate: each one has to be released or yanked
first (yanked versions are skipped), so the released constraints neither pin a candidate nor silently pass
over one. Both commit onto ``constraints-X-Y`` and tag the result ``constraints-<VERSION>``; the final's
commit is what makes the released constraints the baseline everything downstream reads.

These are all available flags of ``workflow-run release-constraints`` command:

.. image:: ./images/output_workflow-run_release-constraints.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_workflow-run_release-constraints.svg
  :width: 100%
  :alt: Breeze workflow-run release-constraints

Refreshing the base images before a release
"""""""""""""""""""""""""""""""""""""""""""

The images are built on hardened Python base images pinned to digests, and the legacy images on pinned
Python patch releases. Only the "Upgrade important CI environment" upgrade moves those pins, to images the
mirror already has. It runs on a schedule twice a week - ``main`` on Monday and Friday, the release
branches on Tuesday and Thursday - and the release manager also runs it before every beta (for ``main``)
and before every test-to-stable PR (for the release branch), with one command.

``breeze workflow-run upgrade-check`` mirrors the latest hardened base images first and waits for it, then
upgrades the branch - by default the branch breeze comes from. For ``main`` it runs the upgrade check
workflow, which opens an upgrade PR, and waits for it. For a ``vX-Y-test`` branch it runs
``breeze ci upgrade --push-to-target-branch`` in your checkout, which pushes the upgrade straight to the
branch, the head of the test-to-stable PR. That runs locally, as the release branch rules let only
committers push without CI having passed. It fails, rather than switching, resetting or cleaning anything,
when the checkout is not at the tip of the branch or has local changes. Both need ``gh`` credentials that
may dispatch ``apache/airflow`` workflows, and check that first.

These are all available flags of ``workflow-run upgrade-check`` command:

.. image:: ./images/output_workflow-run_upgrade-check.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_workflow-run_upgrade-check.svg
  :width: 100%
  :alt: Breeze workflow-run upgrade-check

``breeze workflow-run mirror-base-images`` runs only the mirror on ``main`` and waits for it. The mirror is
shared by all branches, and ``main`` mirrors every Python version an active release branch still builds
on. The upgrade check workflow runs it in a job of its own, so the token that may dispatch workflows never
reaches the job running the upgraded tools.

These are all available flags of ``workflow-run mirror-base-images`` command:

.. image:: ./images/output_workflow-run_mirror-base-images.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_workflow-run_mirror-base-images.svg
  :width: 100%
  :alt: Breeze workflow-run mirror-base-images

Publishing the schema files to S3
"""""""""""""""""""""""""""""""""

Alongside the documentation, the ``Publish Docs to S3`` workflow also publishes generated schema artifacts
to the same docs bucket, under the ``schemas/`` prefix (served at ``https://airflow.apache.org/schemas/``):

* The Execution API OpenAPI spec ``schemas/execution-api/<version>.json``
* The Supervisor JSON Schema ``schemas/supervisor-schema/<version>.json``
* The YAML Dag JSON Schema ``schemas/dag/<version>.json``

Each dated file is immutable, so the command uploads individual objects and skips a date that already exists
unless ``--overwrite`` is given. Publishing is gated on the package set. The Execution API schema is published
when ``apache-airflow`` is built; the Supervisor and YAML Dag schemas when ``task-sdk`` is built.

To publish the schema files to S3, use the ``release-management publish-schemas-to-s3`` command:

.. code-block:: bash

     breeze release-management publish-schemas-to-s3 \
       --execution-api execution-api.json \
       --supervisor supervisor-schema.json \
       --dag dag.json \
       --destination-location s3://live-docs-airflow-apache-org/schemas/

``--destination-location`` is the ``s3://<bucket>/schemas/`` location to publish under; each schema is
written to ``<location>/<schema-type>/<version>.json``. Pass at least one of
``--execution-api`` / ``--supervisor`` / ``--dag``.

These are all available flags of ``release-management publish-schemas-to-s3`` command:

.. image:: ./images/output_release-management_publish-schemas-to-s3.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_publish-schemas-to-s3.svg
  :width: 100%
  :alt: Breeze release-management publish-schemas-to-s3

Checking release files
""""""""""""""""""""""

To verify that all expected packages and artifacts are present in the Apache Airflow SVN release directory,
you can use the ``breeze release-management check-release-files`` command. This is useful for release
managers and PMC members to validate that all required files (including .asc signatures and .sha512
checksums) are present when voting for release.

The command supports checking files for different release types:

**Checking Airflow release files:**

.. code-block:: bash

     breeze release-management check-release-files airflow --path-to-airflow-svn ~/code/asf-dist/dev/airflow --version 2.8.1rc2

**Checking Task SDK release files:**

.. code-block:: bash

     breeze release-management check-release-files task-sdk --path-to-airflow-svn ~/code/asf-dist/dev/airflow --version 1.0.0rc1

**Checking Airflow CTL release files:**

.. code-block:: bash

     breeze release-management check-release-files airflow-ctl --path-to-airflow-svn ~/code/asf-dist/dev/airflow --version 0.1.0rc1

**Checking Python client release files:**

.. code-block:: bash

     breeze release-management check-release-files python-client --path-to-airflow-svn ~/code/asf-dist/dev/airflow --version 2.10.0rc1

**Checking Provider release files:**

.. code-block:: bash

     breeze release-management check-release-files providers --path-to-airflow-svn ~/code/asf-dist/dev/airflow --release-date 2024-01-01

For providers, you can specify a custom packages file (default is ``packages.txt``):

.. code-block:: bash

     breeze release-management check-release-files providers --path-to-airflow-svn ~/code/asf-dist/dev/airflow --release-date 2024-01-01 --packages-file my-packages.txt

The command checks for the presence of:

* Source distributions (``.tar.gz``)
* Wheel distributions (``.whl``)
* ASF signatures (``.asc``)
* SHA512 checksums (``.sha512``)

If any expected files are missing, the command will report them and exit with a non-zero status code.
If all files are present, it will also provide a Dockerfile snippet you can use to test the installation.

These are all available flags of ``release-management check-release-files`` command:

.. image:: ./images/output_release-management_check-release-files.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_check-release-files.svg
  :width: 100%
  :alt: Breeze check-release-files

Constraints version check
"""""""""""""""""""""""""

To check if the constraints files are up to date in the current Airflow version, you can use the
``breeze release-management check-constraints-updates`` command.

These are all available flags of ``check-constraints-updates`` command:

.. image:: ./images/output_release-management_constraints-version-check.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_constraints-version-check.svg
  :width: 100%
  :alt: Breeze constraints version check

Example usage:

.. code-block:: bash

     breeze release-management constraints-version-check --python 3.11 --airflow-constraints-mode constraints-source-providers --explain-why


Mirror the hardened Python base images
""""""""""""""""""""""""""""""""""""""

The CI and PROD images are built on a Docker Hardened Image for Python. Pulling that image from
its origin requires a Docker Hub login, so the tags Airflow builds on are mirrored to Airflow's
own public registry and ``BASE_IMAGE`` points there - building the images then needs no registry
credentials at all. The "Mirror hardened base images" workflow runs this command; it has no schedule
of its own, as the upgrade check runs it right before it pins the images. Run it by hand when a new
Python patch release needs mirroring straight away.

Both the pinned tag and the floating major/minor tag are mirrored, so documentation and ad-hoc
builds can keep referring to the floating one.

These are all available flags of ``release-management mirror-base-images`` command:

.. image:: ./images/output_release-management_mirror-base-images.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_mirror-base-images.svg
  :width: 100%
  :alt: Breeze mirror base images

Example usage:

.. code-block:: bash

     breeze release-management mirror-base-images --python 3.10

Without ``--python`` every currently supported Python version is mirrored, and so is every version in
``PREVIEW_PYTHON_MAJOR_MINOR_VERSIONS`` - a Python version Airflow is about to support. The mirror only
runs on ``main``, so the change that adds a version to Airflow could not pin a mirrored image without it.
A preview version is mirrored at the newest patchlevel Docker publishes and skipped until Docker
publishes one. It has no pin to move past and no OS-dependencies images.


Build the OS-dependencies images
""""""""""""""""""""""""""""""""

Pinning the base image to a digest does not pin the ``dhi.io`` apt repository the OS dependencies are
installed from: it moves on - and drops the package versions it replaced - whenever Docker rebuilds its
images, so the same commit could build today and fail tomorrow. The CI image and the PROD images built
by CI and the release workflows therefore start from images in which ``install_os_dependencies.sh``
already ran, one per installation type (``ci``, ``dev`` and ``runtime``). They are built from the
``ci-os-deps``, ``dev-os-deps`` and ``runtime-os-deps`` stages of the Dockerfiles, on the base images the
mirror serves, and pinned in ``dev/breeze/src/airflow_breeze/files/hardened_os_deps_image_digests.json``
by the same upgrade that moves the base image pins. Only ``main`` carries pins: the images are built from
``main``'s script and Dockerfiles, so on a release branch they would not match its own installation - the
upgrade leaves the file empty on any other branch until there are images per branch.

The "Mirror hardened base images" workflow runs this command natively on an AMD and an ARM runner, after
it mirrored the base images - also for a newer Python patch release the mirror already copied, so its
images are published by the time the upgrade moves the base image pin to it. The workflow has no
schedule: ``main``'s upgrade check runs it with the build (twice a week, and before every beta) and waits
for it, so the images are built right before they are pinned. A release branch's upgrade check runs it
without the build (``breeze workflow-run mirror-base-images --no-build-os-deps-images``), as release
branches pin no OS-dependencies images. Every input of an image - the base image digest, the script, its
Dockerfile stage and its build args - is part of its tag, so an image is built only when one of them
changed.

These are all available flags of ``release-management build-os-deps-images`` command:

.. image:: ./images/output_release-management_build-os-deps-images.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_build-os-deps-images.svg
  :width: 100%
  :alt: Breeze build OS-dependencies images

Example usage:

.. code-block:: bash

     breeze release-management build-os-deps-images --platform linux/arm64 --python 3.13

In the workflow, the build and publish jobs get the base image digests the run's own mirror job mirrored
(``--base-image-digests``), so a mirror-only run moving the tags meanwhile does not change what they
build and publish - the OS-dependencies jobs have concurrency groups of their own and do not hold up the
mirror runs.

The script records what it installed with in the image, and a build on it installs nothing when nothing
differs. When a PR changes the variables the script installs with (such as the Go or Node.js versions),
the installation runs again on top of the pinned image, so the change is still exercised. Breeze does not
use a pinned image built from other scripts, keys or Dockerfile stages than the tree being built - it
compares the inputs hash in the pin with its own - so after such a change every build, not only the PR
making it, builds from ``BASE_IMAGE`` until the next upgrade pins new images. Builds with another base
image, Debian version or apt dependencies do not use the pinned images at all and install from the apt
repositories.


Publish the OS-dependencies images
""""""""""""""""""""""""""""""""""

Once both platforms are built, this command merges them into a multi-platform image and moves the tag
the upgrade check pins - the latest published OS-dependencies image of a Python patch release - to it.
The merged image keeps its own tag, which has every input in it and never moves, so a pinned digest
stays tagged, and gets the hash of its inputs as the ``org.apache.airflow.os-deps.inputs-hash``
annotation, which the upgrade copies into the pin. The upgrade check that ran the workflow then pins the
latest image of each Python patch release whatever base image digest it was built on: the image carries
its own Python, so it need not share the digest of the base image pin. Besides the upgrade PR, it opens
a ``[main] Move the pinned OS-dependencies images`` PR with the pins alone, so they do not wait for the
rest of the upgrade.

These are all available flags of ``release-management publish-os-deps-images`` command:

.. image:: ./images/output_release-management_publish-os-deps-images.svg
  :target: https://raw.githubusercontent.com/apache/airflow/main/dev/breeze/doc/images/output_release-management_publish-os-deps-images.svg
  :width: 100%
  :alt: Breeze publish OS-dependencies images

Example usage:

.. code-block:: bash

     breeze release-management publish-os-deps-images --python 3.13


-----

Next step: Follow the `UI Tasks <10_ui_tasks.rst>`_ to learn more about UI tasks.
