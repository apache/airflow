<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

- [23. Generate the user Dockerfile from Dockerfile.PROD](#23-generate-the-user-dockerfile-from-dockerfileprod)
  - [Status](#status)
  - [Context](#context)
  - [Decision](#decision)
  - [Consequences](#consequences)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# 23. Generate the user Dockerfile from Dockerfile.PROD

Date: 2026-12-01

## Status

Proposed

Depends on the outcome of the dev@ discussions "[DISCUSS] Airflow 3.4: should we publish "-legacy"
(bookworm, source-built Python) PROD images?" and "Proposal: remove "breeze prod-image build" as a
user facing feature and simplify our Dockerfile".

## Context

The PROD image `Dockerfile` serves two audiences that want different things from it.

* **CI, Breeze and the release process** build the published images from it, and they need it to
  cover cases users never see: installing Airflow and the providers from the sources (a provider that
  is not on PyPI yet can only be tested that way, with constraints generated from the sources),
  starting from the pinned OS-dependencies images of [ADR 0021](0021-pin-os-dependencies-images.md),
  upgrading to the newest dependencies, pre-release builds and - for the 3.4.x line - the `legacy`
  image flavor with Python compiled from sources on Debian bookworm. Each of those cases was added
  because CI hit it, and removing one means re-discovering the edge case it handles. The CI image
  shares the scripts and the build-argument approach with it ([AIP-10], [AIP-26]), so splitting the
  logic would duplicate it.
* **Users** download the `Dockerfile` to build and customize the image - a supported flow since
  [AIP-26], and the way the ASF requirement is met that a convenience binary can be rebuilt from the
  released sources. They need it to be readable and to build the published image, and nothing else.

Every CI case added to the file therefore lands in what users read. The file grew to about 2,900
lines, more than 2,300 of them inlined scripts, and its comments explain pinned image digests and
source-constraint generation to people who only want to add an apt package. On dev@ this was raised as
"the Dockerfile should be about 100 lines". The DHI work for 3.4.0 adds more CI-only complexity, not
less.

The same discussion asked whether to publish `-legacy` (bookworm, Python built from sources) images
for the 3.4.x line, alongside the hardened default images.

## Decision

1. **`Dockerfile.PROD` is the source of truth.** The current `Dockerfile` is renamed to
   `Dockerfile.PROD`. CI, `breeze prod-image build`, the OS-dependencies image builds and
   `breeze release-management release-prod-images` build from it (`--file Dockerfile.PROD`). Nothing
   about how the published images are built changes.

2. **The user `Dockerfile` is generated from it.** The `generate-user-dockerfile` prek hook
   (`scripts/ci/prek/generate_user_dockerfile.py`) extracts the user `Dockerfile` from
   `Dockerfile.PROD` after `update-inlined-dockerfile-scripts` has inlined the scripts from
   `scripts/docker/`. The generated file starts with a notice that it is generated and must not be
   edited by hand. A `Dockerfile` that does not match `Dockerfile.PROD` fails the hook, in CI too.

3. **The extraction is declared with markers, not inferred.** `Dockerfile.PROD` - and the scripts in
   `scripts/docker/`, whose markers the inlining keeps - mark what the user `Dockerfile` leaves out or
   changes:

   ```dockerfile
   # [START user-dockerfile-skip]
   ...lines left out of the user Dockerfile...
   # [END user-dockerfile-skip]

   # [START user-dockerfile-replace]
   ...Dockerfile.PROD lines...
   # [WITH user-dockerfile]
   # ...user Dockerfile lines, commented out in Dockerfile.PROD...
   # [END user-dockerfile-replace]
   ```

   Markers may be indented but not nested, and unbalanced or unknown markers fail the hook. A
   reviewer sees in `Dockerfile.PROD` itself what users get, and moving a feature in or out of the
   user `Dockerfile` is a one-marker change.

4. **The scope of the user `Dockerfile`** is everything a user can do today with the documented
   build arguments, and nothing that only CI and development use. It leaves out:

   * the pinned OS-dependencies images (`DEV_OS_DEPS_IMAGE`, `RUNTIME_OS_DEPS_IMAGE`, the marker
     `install_os_dependencies.sh` writes for them) - user builds install on `BASE_IMAGE`;
   * installing from the sources (`AIRFLOW_INSTALLATION_METHOD="."`, `AIRFLOW_SOURCES_FROM`,
     `AIRFLOW_SOURCES_TO`, the `uv sync` installation path);
   * the CI-only build arguments `UPGRADE_RANDOM_INDICATOR_STRING`, `INCLUDE_PRE_RELEASE`,
     `USE_CONSTRAINTS_FOR_CONTEXT_DISTRIBUTIONS`, `VERSION_SUFFIX`, `AIRFLOW_REPO`, `AIRFLOW_BRANCH`;
   * the CI image tools in `install_os_dependencies.sh` (Go, JDK, Node.js);
   * the maintainer comments, replaced by user-facing ones.

   It keeps the multi-stage build, `BASE_IMAGE` (including FIPS variants), the Airflow version,
   extras and constraints, `ADDITIONAL_PYTHON_DEPS`, the dev and runtime apt dependencies, commands
   and environment, the database client switches, `uv`/`pip` selection, installing from local
   packages, `requirements.txt` and `pip.conf`, and the entrypoint. Its default build produces the same
   image as the default build of `Dockerfile.PROD`, apart from diagnostic files (no `/Dockerfile`
   copy, no `AIRFLOW_OS_DEPS_IMAGE`, no `/usr/share/airflow/os-dependencies.*`).

   This first scope removes no documented user feature, so it needs no vote. Narrowing it further -
   for example along the list proposed on dev@ for 3.5 - is then a matter of moving markers, decided
   feature by feature. Point 10 narrows it.

5. **Two invariants hold for both files, and the hook checks them.**

   * **Standalone.** The default build needs no file from the build context: download just the file to
     an empty directory and `docker build .` (with `-f Dockerfile.PROD` for `Dockerfile.PROD`). The
     scripts the build needs stay inlined as heredocs. Every `COPY` copies from a stage defined earlier
     or from a heredoc; the only exception are the two `COPY` instructions of `Dockerfile.PROD` whose
     sources (`DOCKER_CONTEXT_FILES`, `AIRFLOW_SOURCES_FROM`) default to `Dockerfile.PROD` itself. The
     user `Dockerfile` does not read `docker-context-files` (point 10).
   * **Multi-stage.** Compilers, Rust and development headers are installed only in the
     `airflow-build-image` stage. The final `main` stage is not built on it, installs no build tools
     (its runtime apt dependencies contain no `-dev` package beyond the explicitly listed
     `libgeos-dev` the image has always shipped) and copies only the installed packages and the
     constraints from the build stage. The simplification never collapses the stages: the build stage is
     what lets users compile packages - more and more of them need Rust - without shipping hundreds of
     megabytes of tools.

   The hook also checks that the user `Dockerfile` contains only valid instructions, that its inlined
   scripts pass `bash -n` and that it keeps the `# syntax=` directive.

6. **The documentation is split.** `docker-stack-docs/` describes building, extending and customizing
   with the user `Dockerfile` only. What only maintainers need - the `Dockerfile.PROD` build arguments,
   building from sources, the pinned OS-dependencies images, the markers and invariants - moves to
   [the images documentation](../ci/02_images.md#dockerfileprod-and-the-user-dockerfile), linked from
   the user docs. The anchors of the user pages stay; no page is removed.

7. **No `-legacy` images are published** (option "B" of the dev@ discussion), and **on `main` (3.5)
   the `legacy` flavor is removed altogether**, as announced when 3.4.0 made the hardened images the
   default. The `Dockerfile.PROD` of the v3-4 branches keeps it buildable for the 3.4.x line - which is
   where users who need it build it - and the community can still start publishing those images, also
   retroactively for already released 3.4.x versions, if users report breakage that building them
   themselves does not solve. On `main` the `python-dist` stage, the Python download, signature check and
   compilation, the python.org patchlevel pins and the weekly legacy canary workflow are gone;
   `AIRFLOW_IMAGE_FLAVOR` only accepts `hardened` and fails with a clear error for `legacy`. ADR 0021
   still mentions the legacy flavor (point 4); on `main` that no longer applies.

8. **The Docker Official Image `python` is a supported alternative base**, so Airflow does not depend
   entirely on Docker Hardened Images. `AIRFLOW_IMAGE_FLAVOR` (already recorded in the
   `org.apache.airflow.image.flavor` label) takes `hardened` (default) or `official`; the flavor is passed
   explicitly rather than guessed from the image name, and `install_os_dependencies.sh` checks it against
   the base image (a Docker Hardened Image names itself in `/etc/os-release` and configures `dhi.io`), and
   that an official image has its Python in `/usr/local`, failing with a hint on a mismatch. With the
   official flavor the hardened-only steps are skipped - the `dhi.io` apt preference and package
   alignment, keeping the image's conffiles, the `ldconfig` hook, restoring the stripped `/etc`, holding
   the image's Python packages and restoring the 8 MiB thread stack - while `/usr/python` still points to
   the base Python, the standard library is still compiled, and the check that apt pulled in no other
   Python stays. Both flavors use the same stages, so the standalone and multi-stage invariants hold for
   both. Breeze builds it with `--image-flavor official` from `python:<major.minor>-slim-<debian>`, and the
   canary job builds the user `Dockerfile` on it. Unlike the hardened base, the official image is not
   mirrored and pinned by digest through the ADR 0021 mechanism; doing that is a follow-up.

9. **On `main` (3.5) the build-time install logic and the entrypoint move from bash to Python** - as
   part of this scope, not as future work. `scripts/docker/install_airflow.py` replaces
   `install_airflow_when_building_images.sh`, `install_from_docker_context_files.sh`,
   `install_additional_dependencies.sh` and the install half of `common.sh` for the PROD and the CI image;
   the entrypoint becomes a Python file as well. Both are standard-library only, run with the base image's
   Python in isolated mode (`/usr/python/bin/python -I`), are inlined like the bash scripts (so both
   Dockerfiles stay standalone; the markers work in them as `#` comments, and the hook compiles every
   inlined `.py` file) and are unit-tested instead of being exercised only by image builds. The OS-level
   apt orchestration (`install_os_dependencies.sh`, the MSSQL client script, `common.sh`) and the
   small helpers (`install_packaging_tools.sh`, `create_prod_venv.sh`, `clean-logs.sh`, the `pip`
   wrapper) stay bash. It is gated on dropping the legacy flavor: only then is Python present in every
   image from its first build step - the legacy flavor compiled Python inside the build - so a Python
   script can be the single implementation for every flavor.

10. **On `main` (3.5) the user `Dockerfile` keeps only the common changes; for anything else users edit
    it.** It is meant to be read and edited, so a build argument for every case only makes it longer.
    Subject to a lazy consensus on dev@, as it removes documented user features:

    * It keeps the build arguments `AIRFLOW_VERSION`, `AIRFLOW_EXTRAS`, `ADDITIONAL_AIRFLOW_EXTRAS`,
      `ADDITIONAL_PYTHON_DEPS`, `BASE_IMAGE`, `AIRFLOW_IMAGE_FLAVOR`, `ADDITIONAL_DEV_APT_DEPS`,
      `ADDITIONAL_RUNTIME_APT_DEPS`, `AIRFLOW_UID`, `AIRFLOW_HOME`, `AIRFLOW_USER_HOME_DIR`,
      `AIRFLOW_PIP_VERSION` and `AIRFLOW_UV_VERSION`. The others - the constraint sources, `pip`/`uv`
      selection and flags, the apt commands, environment and base dependency lists, the database client
      switches, the cache epoch - stay in `Dockerfile.PROD` only.
    * It does not install from `docker-context-files` - local packages, `requirements.txt`, `pip.conf` -
      and fails when `DOCKER_CONTEXT_FILES` or `INSTALL_DISTRIBUTIONS_FROM_CONTEXT` is passed, instead of
      ignoring them. Air-gapped builds use `Dockerfile.PROD`; a `pip.conf` or `requirements.txt` goes
      into a Dockerfile extending the image, or into the downloaded `Dockerfile`.
    * Airflow is installed by one `uv pip install` with the constraints of `AIRFLOW_VERSION`, written in
      the `Dockerfile` itself - `install_airflow.py` and the helpers it needs are not inlined.
    * The MariaDB and PostgreSQL clients are always installed - the switches that turn them off stay in
      `Dockerfile.PROD`. Both files take them from the base image's apt repositories, as
      `install_os_dependencies.sh` does for every image; the MSSQL driver is in no Debian repository and
      still comes from Microsoft's.

    That halves the file (about 1,600 lines, 350 of them the build recipe) and cuts its build arguments
    from 48 to 13. The default build installs the same Airflow, extras and constraints as
    `Dockerfile.PROD`, but is no longer the same image: the labels and environment variables differ
    (point 4 no longer holds).

### Alternatives considered

* **Keep one `Dockerfile` and remove the CI cases from it.** Every removed case has to be handled
  elsewhere in CI, by a second Dockerfile or by scripts around it - duplicating the logic the CI and
  PROD images share - or the edge case it handles comes back as a broken PR.
* **Write the user `Dockerfile` by hand.** Two files that drift apart: the user one would stop
  building the image Airflow publishes, and fixes for the hardened base images (apt preferences,
  renumbered packages) would reach users late or never.
* **Stop inlining the scripts in the user `Dockerfile`** and `COPY` them from the sources. It would make
  the file much shorter, but it would no longer be standalone - users would need the Airflow sources to
  build it - which is the property AIP-26 promised.
* **Publish `-legacy` images for 3.4.x** (option "A"). It doubles the images to build, test and release
  for every 3.4.x release, for a demand nobody has expressed yet, and it can be added later at any time.

## Consequences

* Users read a `Dockerfile` of about 2,500 lines instead of 2,950, of which the build recipe itself
  is about 530 - the rest are the inlined scripts, kept for the standalone property and marked as such.
  How far it can shrink is now a scope decision rather than a refactoring.
* Contributors change `Dockerfile.PROD` and the scripts; the hooks regenerate `Dockerfile`. A change
  that breaks the user `Dockerfile` - a skipped script still referenced, invalid bash after a skip, a
  build tool in the final stage - fails the hook rather than a user's build.
* CI builds and tests the published images exactly as before. The user `Dockerfile` is checked
  statically on every change, and canary runs build it: the "Build the user Dockerfile" job of
  `additional-prod-image-tests.yml` builds it from an empty context, in parallel on the larger RunsOn
  runners, for a short list of option combinations taken from the documented examples - the default
  build, additional extras and Python packages, a package compiled against dev apt packages, the slim
  build without extras, the floating tag of the base image, the official `python` base image and a build
  that asks for `docker-context-files` and must fail (`USER_DOCKERFILE_BUILDS` in
  `docker-tests/tests/docker_tests/test_examples_of_prod_image_building.py`). Each is a full image
  build, so they do not run on every PR.
* Users of the build arguments and of `docker-context-files` that point 10 removes have to edit the
  `Dockerfile`, extend the image or build with `Dockerfile.PROD` - noted in the image changelog.
* Adding the markers changes `install_os_dependencies.sh` and the OS-dependencies stages, so the PR
  that introduces them builds from `BASE_IMAGE` and the next upgrade pins fresh OS-dependencies images
  ([ADR 0021](0021-pin-os-dependencies-images.md), point 3).

[AIP-10]: https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/100828709/AIP-10+Multi-layered+and+multi-stage+official+Airflow+CI+image
[AIP-26]: https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/132320277/AIP-26+Production-ready+Airflow+Docker+Image
