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
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Airflow Docker images](#airflow-docker-images)
  - [PROD image](#prod-image)
  - [CI image](#ci-image)
- [Building docker images from current sources](#building-docker-images-from-current-sources)
- [Building PROD docker images from released PIP packages](#building-prod-docker-images-from-released-pip-packages)
- [Using docker cache during builds](#using-docker-cache-during-builds)
- [Pinned OS-dependencies images](#pinned-os-dependencies-images)
- [Dockerfile.PROD and the user Dockerfile](#dockerfileprod-and-the-user-dockerfile)
  - [Markers](#markers)
  - [Invariants](#invariants)
  - [What the user Dockerfile leaves out](#what-the-user-dockerfile-leaves-out)
  - [Build arguments only in Dockerfile.PROD](#build-arguments-only-in-dockerfileprod)
- [Naming conventions](#naming-conventions)
- [Customizing the CI image](#customizing-the-ci-image)
  - [CI image build arguments](#ci-image-build-arguments)
  - [Running the CI image](#running-the-ci-image)
- [Naming conventions for stored images](#naming-conventions-for-stored-images)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Airflow Docker images

Airflow has two main images (build from Dockerfiles):

- Production image (Dockerfile.PROD) - the reference image Airflow publishes, that can be
  used to build your own production-ready Airflow installation. You can read more about
  building and using the production image in the
  [Docker stack](https://airflow.apache.org/docs/docker-stack/index.html)
  documentation. CI, Breeze and the release process build the image using
  [Dockerfile.PROD](../../../../Dockerfile.PROD). The [Dockerfile](../../../../Dockerfile)
  users download is generated from it - see
  [Dockerfile.PROD and the user Dockerfile](#dockerfileprod-and-the-user-dockerfile).
- CI image (Dockerfile.ci) - used for running tests and local
  development. The image is built using [Dockerfile.ci](../../../../Dockerfile.ci).

## PROD image

The PROD image is a multi-segment image. The first segment
`airflow-build-image` contains all the build essentials and related
dependencies that allow to install airflow locally. By default the image
is built from a released version of Airflow from GitHub, but by
providing some extra arguments you can also build it from local sources.
This is particularly useful in CI environment where we are using the
image to run Kubernetes tests. See below for the list of arguments that
should be provided to build production image from the local sources.

The image is primarily optimised for size of the final image, but also
for speed of rebuilds - the `airflow-build-image` segment uses the same
technique as the CI jobs for pre-installing dependencies. It first
pre-installs them from the right GitHub branch and only after that final
airflow installation is done from either local sources or remote
location (PyPI or GitHub repository).

You can read more details about building, extending and customizing the
PROD image in the [Latest
documentation](https://airflow.apache.org/docs/docker-stack/index.html)

## CI image

The CI image is used by [Breeze](../README.rst) as the shell
image but it is also used during CI tests. The image is single segment
image that contains Airflow installation with "all" dependencies
installed. It is optimised for rebuild speed. It installs PIP
dependencies from the current branch first -so that any changes in
`pyproject.toml` do not trigger reinstalling of all dependencies. There
is a second step of installation that re-installs the dependencies from
the latest sources so that we are sure that latest dependencies are
installed.

# Building docker images from current sources

The easy way to build the CI/PROD images is to use
[Breeze](../README.rst). It uses a number
of optimization and caches to build it efficiently and fast when you are
developing Airflow and need to update to latest version.

For CI image: Airflow package is always built from sources. When you
execute the image, you can however use the `--use-airflow-version` flag
(or `USE_AIRFLOW_VERSION` environment variable) to remove the
preinstalled source version of Airflow and replace it with one of the
possible installation methods:

- "none" - airflow is removed and not installed
- "wheel" - airflow is removed and replaced with "wheel" version
  available in dist
- "sdist" - airflow is removed and replaced with "sdist" version
  available in dist
- "\<VERSION\>" - airflow is removed and installed from PyPI (with the
  specified version)

For PROD image: By default production image is built from the latest
sources when using Breeze, but when you use it via docker build command,
it uses the latest installed version of airflow and providers. However,
you can choose different installation methods as described in [Building
PROD docker images from released PIP packages](#building-prod-docker-images-from-released-pip-packages). Detailed
reference for building production image from different sources can be
found in: [Build Args reference](../../../../docker-stack-docs/build-arg-ref.rst#installing-airflow-using-different-methods)
and - for the build arguments only `Dockerfile.PROD` has, such as installing from local sources - in
[Build arguments only in Dockerfile.PROD](#build-arguments-only-in-dockerfileprod).

You can build the CI image using current sources this command:

``` bash
breeze ci-image build
```

You can build the PROD image using current sources with this command:

``` bash
breeze prod-image build
```

By adding `--python <PYTHON_MAJOR_MINOR_VERSION>` parameter you can
build the image version for the chosen Python version.

The images are built with default extras - different extras for CI and
production image and you can change the extras via the `--airflow-extras`
parameters and add new ones with `--additional-airflow-extras`.

For example if you want to build Python 3.11 version of production image
with "all" extras installed you should run this command:

``` bash
breeze prod-image build --python 3.11 --airflow-extras "all"
```

If you just want to add new extras you can add them like that:

``` bash
breeze prod-image build --python 3.11 --additional-airflow-extras "all"
```

The command that builds the CI image is optimized to minimize the time
needed to rebuild the image when the source code of Airflow evolves.
This means that if you already have the image locally downloaded and
built, the scripts will determine whether the rebuild is needed in the
first place. Then the scripts will make sure that minimal number of
steps are executed to rebuild parts of the image (for example, PIP
dependencies) and will give you an image consistent with the one used
during Continuous Integration.

Locally built CI images are labelled with the aggregated hash of the
files that trigger image rebuild when changed
(`org.apache.airflow.ci.sources-hash` label). When another checkout of
the same sources - for example a git worktree - shares the same Docker
daemon, Breeze recognizes via that label that the image present in the
daemon was built from identical sources and reuses it instead of
rebuilding it, even though that checkout never built the image itself.

The command that builds the production image is optimised for size of
the image.

# Building PROD docker images from released PIP packages

You can also build production images from PIP packages via providing
`--install-airflow-version` parameter to Breeze:

``` bash
breeze prod-image build --python 3.11 --additional-airflow-extras=trino --install-airflow-version=2.0.0
```

This will build the image using command similar to:

``` bash
pip install \
  apache-airflow[async,amazon,celery,cncf.kubernetes,docker,elasticsearch,ftp,grpc,hashicorp,http,ldap,google,microsoft.azure,mysql,postgres,redis,sendgrid,sftp,slack,ssh,statsd,virtualenv]==2.0.0 \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.0.0/constraints-3.11.txt"
```

> [!NOTE]
> Only `pip` installation is currently officially supported.
>
> While they are some successes with using other tools like
> [poetry](https://python-poetry.org/) or
> [pip-tools](https://pypi.org/project/pip-tools/), they do not share
> the same workflow as `pip` - especially when it comes to constraint
> vs. requirements management. Installing via `Poetry` or `pip-tools` is
> not currently supported.
>
> There are known issues with `bazel` that might lead to circular
> dependencies when using it to install Airflow. Please switch to `pip`
> if you encounter such problems. `Bazel` community works on fixing the
> problem in [this
> PR](https://github.com/bazelbuild/rules_python/pull/1166) so it might
> be that newer versions of `bazel` will handle it.
>
> If you wish to install airflow using those tools you should use the
> constraint files and convert them to appropriate format and workflow
> that your tool requires.

You can also build production images from specific Git version via
providing `--install-airflow-reference` parameter to Breeze (this time
constraints are taken from the `constraints-main` branch which is the
HEAD of development for constraints):

``` bash
pip install "https://github.com/apache/airflow/archive/<tag>.tar.gz#egg=apache-airflow" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-main/constraints-3.11.txt"
```

You can also skip installing airflow and install it from locally
provided files by using `--install-distributions-from-context` parameter to
Breeze:

``` bash
breeze prod-image build --python 3.11 --additional-airflow-extras=trino --install-distributions-from-context
```

In this case you airflow and all packages (.whl files) should be placed
in `docker-context-files` folder.

# Using docker cache during builds

Default mechanism used in Breeze for building CI images locally uses images
pulled from GitHub Container Registry combined with locally mounted cache
folders where `uv` cache is stored. This is done to speed up local
builds and building images for CI runs - instead of \> 12 minutes for
rebuild of CI images, it takes usually less than a minute when cache is
used. For CI images this is usually the best strategy - to use default
"pull" cache. This is default strategy when [Breeze](../README.rst)
builds are performed.

For Production Image - which is far smaller and faster to build, it's
better to use local build cache (the standard mechanism that docker
uses. This is the default strategy for production images when
[Breeze](../README.rst) builds are
performed. The local `uv` cache is used from mounted sources.
The first time you run it, it will take considerably longer
time than if you use the pull mechanism, but then when you do small,
incremental changes to local sources, Dockerfile image and scripts,
further rebuilds with local build cache will be considerably faster.

You can also disable build cache altogether. This is the strategy used
by the scheduled builds in CI - they will always rebuild all the images
from scratch.

You can change the strategy by providing one of the `--build-cache`
flags: `registry` (default), `local`, or `disabled` flags when you run
Breeze commands. For example:

``` bash
breeze ci-image build --python 3.11 --docker-cache local
```

Will build the CI image using local build cache (note that it will take
quite a long time the first time you run it).

``` bash
breeze prod-image build --python 3.11 --docker-cache registry
```

Will build the production image with cache used from registry.

``` bash
breeze prod-image build --python 3.11 --docker-cache disabled
```

Will build the production image from the scratch.

You can also turn local docker caching by setting `DOCKER_CACHE`
variable to `local`, `registry`, `disabled` and exporting it.

``` bash
export DOCKER_CACHE="registry"
```

or

``` bash
export DOCKER_CACHE="local"
```

or

``` bash
export DOCKER_CACHE="disabled"
```

# Pinned OS-dependencies images

The base image is pinned to a digest, but the OS dependencies - system packages, compilers and the
MySQL, MSSQL and Postgres clients - are installed with `apt-get` from the live `dhi.io` repository,
which moves on and drops the package versions it replaced whenever Docker rebuilds its hardened
images. To keep a commit building the same image every time, the CI image and the PROD images built
by CI and the release workflows start their OS dependencies from images in which
`install_os_dependencies.sh` already ran. The reasoning and the alternatives are in
[ADR 21](../adr/0021-pin-os-dependencies-images.md).

How it fits together:

* **Stages.** `Dockerfile.ci` installs the OS dependencies in its `ci-os-deps` stage, `Dockerfile` in
  `dev-os-deps` (the build image) and `runtime-os-deps` (the final image). The stages start from
  `CI_OS_DEPS_IMAGE`, `DEV_OS_DEPS_IMAGE` and `RUNTIME_OS_DEPS_IMAGE`, which default to `BASE_IMAGE`,
  so a plain `docker build` installs everything as before.
* **Marker.** The script writes a hash of everything that decides what it installs - the scripts and
  repository keys, the installation type, the apt dependency and database client build args and
  `DEPENDENCIES_EPOCH_NUMBER` - to `/usr/share/airflow/os-dependencies.sha256`. On an image whose
  marker matches it installs nothing; otherwise it installs on top, so a build never runs on OS
  dependencies that do not match its inputs.
* **Building and publishing.** The "Mirror hardened base images" workflow runs
  `breeze release-management build-os-deps-images` and `publish-os-deps-images` daily, building
  each image only when one of its inputs changed. They are published as
  `ghcr.io/apache/airflow/base/os-deps:<type>-<X.Y.Z>-debian13-dev` (the latest image of a Python
  patch release), and every image keeps a tag that encodes all its inputs and never moves.
* **Pinning.** The upgrade check (`breeze ci upgrade`) pins the latest image of each Python patch
  release in `dev/breeze/src/airflow_breeze/files/hardened_os_deps_image_digests.json`, together
  with the base image pins, in the PR that has to pass the full CI. Only `main` carries these pins.
* **Using the pins.** `breeze ci-image build` and `breeze prod-image build` pass the pinned images
  unless the build uses another base image, Debian version or flavor, custom apt dependencies or
  custom database clients. `--no-use-pinned-os-deps-images` (`USE_PINNED_OS_DEPS_IMAGES=false`)
  turns them off. In CI, the "disable image cache" label turns them off, and so does a PR that
  changes the OS-dependency scripts or repository keys: installing on top of a pinned image would
  only test additions, as a package or database client the PR drops would still be there from the
  pinned layer. The automatic cache-disabled retry of a failed image build keeps them.
* **Provenance.** An image records the image its OS dependencies came from in
  `AIRFLOW_OS_DEPS_IMAGE`, and the base image they were installed on in
  `/usr/share/airflow/os-dependencies.base-image` - which can be an older digest than `BASE_IMAGE`.

To install the OS dependencies from the live repositories locally, for example to check that a
`dhi.io` change does not break the next pinned image, build with `--no-use-pinned-os-deps-images`.

# Dockerfile.PROD and the user Dockerfile

The PROD image has two Dockerfiles - see
[ADR 0023](../adr/0023-generate-user-dockerfile-from-dockerfile-prod.md) for the reasons:

- [Dockerfile.PROD](../../../../Dockerfile.PROD) is the source of truth. CI, Breeze
  (`breeze prod-image build`) and the release process (`breeze release-management release-prod-images`)
  build the images from it. Besides what users need, it covers the CI and development cases:
  installing Airflow and providers from the sources, the pinned OS-dependencies images, upgrading
  to the newest dependencies and pre-release builds.
- [Dockerfile](../../../../Dockerfile) is the file users download to build and customize the image
  (see the [Docker stack documentation](https://airflow.apache.org/docs/docker-stack/build.html)). It is
  generated from `Dockerfile.PROD` by the `generate-user-dockerfile` prek hook
  ([generate_user_dockerfile.py](../../../../scripts/ci/prek/generate_user_dockerfile.py)) and must not
  be edited by hand.

Change `Dockerfile.PROD` (and the scripts in `scripts/docker/`, which the
`update-inlined-dockerfile-scripts` hook inlines into it) and let the hooks regenerate `Dockerfile`.
CI runs the same hooks, so a `Dockerfile` that does not match `Dockerfile.PROD` fails the static checks.

## Markers

What the user `Dockerfile` leaves out or changes is marked in `Dockerfile.PROD` with comments. The
markers can also be used in the scripts in `scripts/docker/` - the inlining keeps them - and they may be
indented, but they cannot be nested.

```dockerfile
# [START user-dockerfile-skip]
ARG UPGRADE_RANDOM_INDICATOR_STRING=""
# [END user-dockerfile-skip]

# [START user-dockerfile-replace]
FROM ${DEV_OS_DEPS_IMAGE} as dev-os-deps
# [WITH user-dockerfile]
# FROM ${BASE_IMAGE} as dev-os-deps
# [END user-dockerfile-replace]
```

- Lines between the `user-dockerfile-skip` markers are left out of the user `Dockerfile`.
- In a `user-dockerfile-replace` block the lines before `[WITH user-dockerfile]` are left out, and the
  lines after it are uncommented into the user `Dockerfile`: one leading `#` and the space after it
  are removed, so write a
  comment as `# # comment`. The part before `[WITH user-dockerfile]` may be empty, which only adds lines.

## Invariants

The hook checks both Dockerfiles for two properties and fails when one of them is broken:

- **Standalone.** The default build needs no file from the build context: a user can download just the
  Dockerfile to an empty folder and run `docker build .` (`docker build -f Dockerfile.PROD .` for
  `Dockerfile.PROD`). Every `COPY` copies from a stage defined earlier in the file or from a heredoc -
  the scripts the build needs are inlined. The only exception are the two `COPY` instructions of
  `Dockerfile.PROD` that copy `DOCKER_CONTEXT_FILES` and `AIRFLOW_SOURCES_FROM`: both default to
  `Dockerfile.PROD` itself. The user `Dockerfile` does not install from `docker-context-files` at all,
  and fails when `DOCKER_CONTEXT_FILES` or `INSTALL_DISTRIBUTIONS_FROM_CONTEXT` is passed.
- **Multi-stage.** The build tools - compilers, Rust, development headers - are only installed in the
  `airflow-build-image` stage. The final `main` stage is not built on top of it, installs no build tools
  and copies only the installed packages (`~/.local`) and the constraints from it (plus, in
  `Dockerfile.PROD`, the Airflow sources for builds from sources).

The hook also checks that every script inlined into the user `Dockerfile` is valid bash, that it contains
only Dockerfile instructions and that both files start with the same `# syntax=` directive.
The tests are in [test_generate_user_dockerfile.py](../../../../scripts/tests/ci/prek/test_generate_user_dockerfile.py).

Canary runs also build the user `Dockerfile`, from an empty context, in the "Build the user Dockerfile"
job of [additional-prod-image-tests.yml](../../../../.github/workflows/additional-prod-image-tests.yml) -
one matrix job per option combination in `USER_DOCKERFILE_BUILDS` of
[test_examples_of_prod_image_building.py](../../../../docker-tests/tests/docker_tests/test_examples_of_prod_image_building.py).
Locally, run them with
`cd docker-tests && uv run pytest tests/docker_tests/test_examples_of_prod_image_building.py -k test_user_dockerfile_builds`.
When you add a combination, add its id to the job's matrix as well.

## What the user Dockerfile leaves out

- The pinned OS-dependencies images (`DEV_OS_DEPS_IMAGE`, `RUNTIME_OS_DEPS_IMAGE`) and the marker
  `install_os_dependencies.sh` writes for them - user builds install the OS dependencies on `BASE_IMAGE`.
- Installing Airflow from the sources (`AIRFLOW_INSTALLATION_METHOD="."`, `AIRFLOW_SOURCES_FROM`,
  `AIRFLOW_SOURCES_TO`).
- The CI-only build arguments `UPGRADE_RANDOM_INDICATOR_STRING`, `INCLUDE_PRE_RELEASE`,
  `USE_CONSTRAINTS_FOR_CONTEXT_DISTRIBUTIONS`, `VERSION_SUFFIX`, `AIRFLOW_REPO` and `AIRFLOW_BRANCH`.
- The CI image tools in `install_os_dependencies.sh` (Go, JDK and Node.js).
- Since Airflow 3.5.0, everything but the common changes, so that users can read and edit the file:
  - installing from `docker-context-files` - local packages, `requirements.txt`, `pip.conf` - and with it
    `install_airflow.py`, `get_distribution_specs.py`, `filter_ci_install_set.py`,
    `install_packaging_tools.sh`, `create_prod_venv.sh` and the packaging-tool functions of `common.sh`.
    The user `Dockerfile` installs Airflow with a single `uv pip install` in the build stage instead;
  - the MariaDB and PostgreSQL repositories (`install_mysql.sh`, `install_postgres.sh` and their keys):
    the user `Dockerfile` takes both clients from the base image's apt repositories. The MSSQL driver
    still comes from Microsoft's repository;
  - every build argument but the ones in the
    [build arguments reference](../../../../docker-stack-docs/build-arg-ref.rst) - they are listed
    [below](#build-arguments-only-in-dockerfileprod).

The default build of the user `Dockerfile` therefore installs the same Airflow, extras and constraints as
the default build of `Dockerfile.PROD`, but it is not the same image: its MariaDB and PostgreSQL clients
are Debian's (or the hardened image repository's), it records fewer labels and environment variables
(no `AIRFLOW_PYTHON_VERSION`, `AIRFLOW_USE_UV`, `AIRFLOW_IMAGE_TYPE`, build id or commit), and it has none
of the diagnostic files - no `/Dockerfile` copy, no `AIRFLOW_OS_DEPS_IMAGE` variable and no
`/usr/share/airflow/os-dependencies.*` files.

## Build arguments only in Dockerfile.PROD

| Build argument                               | Default           | Description                                                                                                                                                                   |
|----------------------------------------------|-------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `DEV_OS_DEPS_IMAGE`                          | `BASE_IMAGE`      | The image the build stage installs its OS dependencies on. CI and release builds pass a pinned image that already has them - see [Pinned OS-dependencies images](#pinned-os-dependencies-images). |
| `RUNTIME_OS_DEPS_IMAGE`                      | `BASE_IMAGE`      | The same for the `runtime-os-deps` stage of the final image.                                                                                                                  |
| `AIRFLOW_INSTALLATION_METHOD`                | `apache-airflow`  | `.` installs Airflow and the providers from the sources copied with `AIRFLOW_SOURCES_FROM` and `AIRFLOW_SOURCES_TO`.                                                           |
| `AIRFLOW_SOURCES_FROM`                       | `Dockerfile.PROD` | The sources of Airflow in the build context. Set it to `.` to install from local sources.                                                                                      |
| `AIRFLOW_SOURCES_TO`                         | `/Dockerfile`     | Where the sources are copied. Set it to `/opt/airflow` to install from local sources.                                                                                          |
| `DOCKER_CONTEXT_FILES`                       | `Dockerfile.PROD` | The folder in the build context copied to `/docker-context-files` of the build stage, for example `docker-context-files`.                                                     |
| `USE_CONSTRAINTS_FOR_CONTEXT_DISTRIBUTIONS`  | `false`           | Install the distributions in `docker-context-files` with constraints - CI builds them with the source constraints.                                                             |
| `UPGRADE_RANDOM_INDICATOR_STRING`            |                   | A random, non-empty value upgrades the dependencies to the newest versions. CI sets it to the build id, so that subsequent builds do not reuse cached layers.                   |
| `INCLUDE_PRE_RELEASE`                        | `false`           | Allow pre-release versions of the dependencies.                                                                                                                               |
| `VERSION_SUFFIX`, `AIRFLOW_REPO`, `AIRFLOW_BRANCH` |             | Not used by the scripts of the build.                                                                                                                                        |
| `INSTALL_DISTRIBUTIONS_FROM_CONTEXT`         | `false`           | Install Airflow, the providers and other packages from the `.whl`/`.tar.gz` files in `DOCKER_CONTEXT_FILES` - for example in air-gapped environments. A `requirements.txt`, `pip.conf` or `.piprc` there is used too. |
| `AIRFLOW_CONSTRAINTS_MODE`                   | `constraints`     | `constraints`, `constraints-no-providers` or `constraints-source-providers`.                                                                                                  |
| `AIRFLOW_CONSTRAINTS_REFERENCE`              |                   | The branch or tag of the constraints - auto-detected from `AIRFLOW_VERSION` if empty.                                                                                         |
| `AIRFLOW_CONSTRAINTS_LOCATION`               |                   | A URL or a file (in `DOCKER_CONTEXT_FILES`) to take the constraints from instead.                                                                                             |
| `CONSTRAINTS_GITHUB_REPOSITORY`, `DEFAULT_CONSTRAINTS_BRANCH` | `apache/airflow`, `constraints-main` | Where the constraints are downloaded from.                                                                                              |
| `AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION` | `false`         | Install without constraints when installing with them fails.                                                                                                                  |
| `AIRFLOW_VERSION_SPECIFICATION`              |                   | A version specifier for Airflow instead of `==AIRFLOW_VERSION`, for example `<3.6.0`.                                                                                         |
| `AIRFLOW_USE_UV`                             | `false`           | Install with `uv` instead of `pip`. The user `Dockerfile` always uses `uv`.                                                                                                   |
| `ADDITIONAL_PIP_INSTALL_FLAGS`, `PIP_PROGRESS_BAR` |   | Extra flags for the installation commands; the `pip` progress bar.                                                                                                              |
| `AIRFLOW_PYTHON_VERSION`                     |                   | Checked against the Python of `BASE_IMAGE` and recorded in the labels - Breeze passes the patch release.                                                                       |
| `AIRFLOW_IMAGE_TYPE`, `AIRFLOW_IMAGE_REPOSITORY`, `AIRFLOW_IMAGE_README_URL`, `AIRFLOW_IMAGE_DATE_CREATED`, `BUILD_ID`, `COMMIT_SHA` | | Recorded in the environment and the labels of the published images. |
| `DEV_APT_DEPS`, `RUNTIME_APT_DEPS`           | (the defaults in `install_os_dependencies.sh`) | Replace the apt dependencies of the build stage and the final image.                                                                             |
| `DEV_APT_COMMAND`, `ADDITIONAL_DEV_APT_COMMAND`, `RUNTIME_APT_COMMAND`, `ADDITIONAL_RUNTIME_APT_COMMAND` | | Commands run before the apt dependencies are installed - for example to add an apt repository.                         |
| `ADDITIONAL_DEV_APT_ENV`, `ADDITIONAL_RUNTIME_APT_ENV` |         | Environment variables set when the apt dependencies are installed.                                                                                                            |
| `INSTALL_MYSQL_CLIENT`, `INSTALL_MSSQL_CLIENT`, `INSTALL_POSTGRES_CLIENT` | `true` | Install the database clients. Without the MySQL or Postgres client, the `mysql` or `postgres` extra is dropped.                                                |
| `INSTALL_MYSQL_CLIENT_TYPE`                  | `mariadb`         | Only `mariadb` is supported.                                                                                                                                                  |
| `INSTALL_POSTGRES_CLIENT_SOURCE`             | `hardened`        | `hardened` takes the newest client of the hardened image's repository and falls back to PGDG; `pgdg` always installs from PGDG.                                              |
| `DEPENDENCY_CACHE_EPOCH`                     | `11`              | Part of the id of the dependency cache - a new value starts with an empty cache.                                                                                              |

Air-gapped builds - installing from packages downloaded beforehand - need `Dockerfile.PROD` with
`--build-arg DOCKER_CONTEXT_FILES=<folder>` and `--build-arg INSTALL_DISTRIBUTIONS_FROM_CONTEXT="true"`,
and usually `--build-arg AIRFLOW_CONSTRAINTS_LOCATION=/docker-context-files/<constraints file>`.

To build the PROD image from local sources without Breeze (Breeze passes these arguments for you):

```bash
docker build . -f Dockerfile.PROD \
  --build-arg AIRFLOW_INSTALLATION_METHOD="." \
  --build-arg AIRFLOW_SOURCES_FROM="." \
  --build-arg AIRFLOW_SOURCES_TO="/opt/airflow" \
  --tag my-airflow-from-sources
```

An image built on a pinned OS-dependencies image names the image its OS dependencies came from in the
`AIRFLOW_OS_DEPS_IMAGE` environment variable, and the base image they were installed on - which can be an
older digest than `BASE_IMAGE` - in `/usr/share/airflow/os-dependencies.base-image`.

# Naming conventions

By default images we are using cache for images in GitHub Container
registry. We are using GitHub Container Registry as development image
cache and CI registry for build images. The images are all in
organization wide "apache/" namespace. We are adding "airflow-" as
prefix for the image names of all Airflow images. The images are linked
to the repository via `org.opencontainers.image.source` label in the
image.

See
<https://docs.github.com/en/packages/learn-github-packages/connecting-a-repository-to-a-package>

Naming convention for the GitHub packages.

``` bash
ghcr.io/apache/airflow/<BRANCH>/ci/python<X.Y>         - for CI images
ghcr.io/apache/airflow/<BRANCH>/prod/python<X.Y>       - for production images
```

You can see all the current GitHub images at <https://github.com/apache/airflow/packages>

Note that you need to be committer and have the right to refresh the
images in the GitHub Registry with latest sources from main via
(./dev/refresh_images.sh). Only committers can push images directly. You
need to login with your Personal Access Token with "packages" write
scope to be able to push to those repositories or pull from them in case
of GitHub Packages.

You need to login to GitHub Container Registry with your API token
if you want to interact with the GitHub Registry for writing (only
committers).

``` bash
docker login ghcr.io
```

Note that when your token is expired and you are still
logged in, you are not able to interact even with read-only operations
like pulling images. You need to logout and login again to refresh the
token.

``` bash
docker logout ghcr.io
```

Since there are different naming conventions used for Airflow images and
there are multiple images used, [Breeze](../README.rst)
provides easy to use management interface for the images. The CI
is designed in the way that it should automatically
refresh caches, rebuild the images periodically and update them whenever
new version of base Python is released. However, occasionally, you might
need to rebuild images locally and push them directly to the registries
to refresh them.

Every contributor can also pull and run images being result of a specific
CI run in GitHub Actions. This is a powerful tool that allows to
reproduce CI failures locally, enter the images and fix them much
faster. It is enough to download and uncompress the artifact that stores the
image and run ``breeze ci-image load -i <path-to-image.tar>`` to load the
image and mark the image as refreshed in the local cache.

You can see more details and examples in [Breeze](../06_managing_docker_images.rst).

# Customizing the CI image

Customizing the CI image allows to add your own dependencies to the
image.

The easiest way to build the customized image is to use `breeze` script,
but you can also build such customized image by running appropriately
crafted docker build in which you specify all the `build-args` that you
need to add to customize it. You can read about all the args and ways
you can build the image in the
[\#ci-image-build-arguments](#ci-image-build-arguments) chapter below.

Here just a few examples are presented which should give you general
understanding of what you can customize.

This builds the production image in version 3.11 with additional airflow
extras from 2.0.0 PyPI package and additional apt dev and runtime
dependencies.

As of Airflow 2.3.0, it is required to build images with
`DOCKER_BUILDKIT=1` variable (Breeze sets `DOCKER_BUILDKIT=1` variable
automatically) or via `docker buildx build` command if you have `buildx`
plugin installed.

``` bash
DOCKER_BUILDKIT=1 docker build . -f Dockerfile.ci \
  --pull \
  --build-arg BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.11-debian13-dev" \
  --build-arg ADDITIONAL_AIRFLOW_EXTRAS="jdbc" \
  --build-arg ADDITIONAL_PYTHON_DEPS="pandas" \
  --build-arg ADDITIONAL_DEV_APT_DEPS="gcc g++" \
  --tag my-image:0.0.1
```

the same image can be built using `breeze` (it supports auto-completion
of the options):

``` bash
breeze ci-image build --python 3.11 --additional-airflow-extras=jdbc --additional-python-deps="pandas" \
    --additional-dev-apt-deps="gcc g++"
```

You can customize more aspects of the image - such as additional
commands executed before apt dependencies are installed, or adding extra
sources to install your dependencies from. You can see all the arguments
described below but here is an example of rather complex command to
customize the image based on example in [this
comment](https://github.com/apache/airflow/issues/8605#issuecomment-690065621):

``` bash
DOCKER_BUILDKIT=1 docker build . -f Dockerfile.ci \
  --pull \
  --build-arg BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.11-debian13-dev" \
  --build-arg AIRFLOW_INSTALLATION_METHOD="apache-airflow" \
  --build-arg ADDITIONAL_AIRFLOW_EXTRAS="slack" \
  --build-arg ADDITIONAL_PYTHON_DEPS="apache-airflow-providers-odbc \
      azure-storage-blob \
      sshtunnel \
      google-api-python-client \
      oauth2client \
      beautifulsoup4 \
      dateparser \
      rocketchat_API \
      typeform" \
  --build-arg ADDITIONAL_DEV_APT_DEPS="msodbcsql17 unixodbc-dev g++" \
  --build-arg ADDITIONAL_DEV_APT_COMMAND="curl https://packages.microsoft.com/keys/microsoft.asc | apt-key add --no-tty - && curl https://packages.microsoft.com/config/debian/12/prod.list > /etc/apt/sources.list.d/mssql-release.list" \
  --build-arg ADDITIONAL_DEV_ENV_VARS="ACCEPT_EULA=Y"
  --tag my-image:0.0.1
```

## CI image build arguments

The following build arguments (`--build-arg` in docker build command)
can be used for CI images:

| Build argument                    | Default value               | Description                                                                                                       |
|-----------------------------------|-----------------------------|-------------------------------------------------------------------------------------------------------------------|
| `BASE_IMAGE`                      | `ghcr.io/apache/airflow/base/python:<X.Y.Z>-debian13-dev@<digest>`                  | Mirror of the hardened base image Python comes from, pinned to a digest by `breeze ci upgrade` |
| `CI_OS_DEPS_IMAGE`                | `BASE_IMAGE`                | Image the OS dependencies are installed on; breeze passes the pinned OS-dependencies image (see [Pinned OS-dependencies images](#pinned-os-dependencies-images)) |
| `PYTHON_MAJOR_MINOR_VERSION`      | `3.11`                      | major/minor version of Python (should match base image)                                                           |
| `DEPENDENCIES_EPOCH_NUMBER`       | `2`                         | increasing this number will reinstall all apt dependencies                                                        |
| `ADDITIONAL_PIP_INSTALL_FLAGS`    |                             | additional `pip` flags passed to the installation commands (except when reinstalling `pip` itself)                |
| `HOME`                            | `/root`                     | Home directory of the root user (CI image has root user as default)                                               |
| `AIRFLOW_HOME`                    | `/root/airflow`             | Airflow's HOME (that's where logs and sqlite databases are stored)                                                |
| `AIRFLOW_SOURCES`                 | `/opt/airflow`              | Mounted sources of Airflow                                                                                        |
| `AIRFLOW_REPO`                    | `apache/airflow`            | the repository from which PIP dependencies are pre-installed                                                      |
| `AIRFLOW_BRANCH`                  | `main`                      | the branch from which PIP dependencies are pre-installed                                                          |
| `AIRFLOW_CI_BUILD_EPOCH`          | `1`                         | increasing this value will reinstall PIP dependencies from the repository from scratch                            |
| `AIRFLOW_CONSTRAINTS_LOCATION`    |                             | If not empty, it will override the source of the constraints with the specified URL or file.                      |
| `AIRFLOW_CONSTRAINTS_REFERENCE`   | `constraints-main`          | reference (branch or tag) from GitHub repository from which constraints are used.                                 |
| `AIRFLOW_EXTRAS`                  | `all`                       | extras to install                                                                                                 |
| `UPGRADE_RANDOM_INDICATOR_STRING` |                             | If set to any random value the dependencies are upgraded to newer versions. In CI it is set to build id.          |
| `ADDITIONAL_AIRFLOW_EXTRAS`       |                             | additional extras to install                                                                                      |
| `ADDITIONAL_PYTHON_DEPS`          |                             | additional Python dependencies to install                                                                         |
| `DEV_APT_COMMAND`                 |                             | Dev apt command executed before dev deps are installed in the first part of image                                 |
| `ADDITIONAL_DEV_APT_COMMAND`      |                             | Additional Dev apt command executed before dev dep are installed in the first part of the image                   |
| `DEV_APT_DEPS`                    |                             | Dev APT dependencies installed in the first part of the image (default empty means default dependencies are used) |
| `ADDITIONAL_DEV_APT_DEPS`         |                             | Additional apt dev dependencies installed in the first part of the image                                          |
| `ADDITIONAL_DEV_APT_ENV`          |                             | Additional env variables defined when installing dev deps                                                         |
| `AIRFLOW_PIP_VERSION`             | `26.3`                      | `pip` version used.                                                                                               |
| `AIRFLOW_UV_VERSION`              | `0.13.13`                   | `uv` version used.                                                                                                |
| `AIRFLOW_PREK_VERSION`            | `0.6.0`                     | `prek` version used.                                                                                              |
| `AIRFLOW_USE_UV`                  | `true`                      | Whether to use UV for installation.                                                                               |
| `PIP_PROGRESS_BAR`                | `on`                        | Progress bar for PIP installation                                                                                 |


Here are some examples of how CI images can built manually. CI is always
built from local sources.

This builds the CI image in version 3.11 with default extras ("all").

``` bash
DOCKER_BUILDKIT=1 docker build . -f Dockerfile.ci \
   --pull \
   --build-arg BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.11-debian13-dev" --tag my-image:0.0.1
```

This builds the CI image in version 3.11 with "gcp" extra only.

``` bash
DOCKER_BUILDKIT=1 docker build . -f Dockerfile.ci \
  --pull \
  --build-arg BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.11-debian13-dev" \
  --build-arg AIRFLOW_EXTRAS=gcp --tag my-image:0.0.1
```

This builds the CI image in version 3.11 with "apache-beam" extra added.

``` bash
DOCKER_BUILDKIT=1 docker build . -f Dockerfile.ci \
  --pull \
  --build-arg BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.11-debian13-dev" \
  --build-arg ADDITIONAL_AIRFLOW_EXTRAS="apache-beam" --tag my-image:0.0.1
```

This builds the CI image in version 3.11 with "mssql" additional package
added.

``` bash
DOCKER_BUILDKIT=1 docker build . -f Dockerfile.ci \
  --pull \
  --build-arg BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.11-debian13-dev" \
  --build-arg ADDITIONAL_PYTHON_DEPS="mssql" --tag my-image:0.0.1
```

This builds the CI image in version 3.11 with "gcc" and "g++" additional
apt dev dependencies added.

```
DOCKER_BUILDKIT=1 docker build . -f Dockerfile.ci \
  --pull
  --build-arg BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.11-debian13-dev" \
  --build-arg ADDITIONAL_DEV_APT_DEPS="gcc g++" --tag my-image:0.0.1
```

This builds the CI image in version 3.11 with "jdbc" extra and
"default-jre-headless" additional apt runtime dependencies added.

```
DOCKER_BUILDKIT=1 docker build . -f Dockerfile.ci \
  --pull \
  --build-arg BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.11-debian13-dev" \
  --build-arg AIRFLOW_EXTRAS=jdbc \
  --tag my-image:0.0.1
```

## Running the CI image

The entrypoint in the CI image contains all the initialisation needed
for tests to be immediately executed. It is copied from
`scripts/docker/entrypoint_ci.sh`.

The default behaviour is that you are dropped into bash shell. However
if RUN_TESTS variable is set to "true", then tests passed as arguments
are executed

The entrypoint performs those operations:

- checks if the environment is ready to test (including database and all
  integrations). It waits until all the components are ready to work
- removes and re-installs another version of Airflow (if another version
  of Airflow is requested to be reinstalled via
  `USE_AIRFLOW_PYPI_VERSION` variable.
- Sets up Kerberos if Kerberos integration is enabled (generates and
  configures Kerberos token)
- Sets up ssh keys for ssh tests and restarts the SSH server
- Sets all variables and configurations needed for unit tests to run
- Reads additional variables set in
  `files/airflow-breeze-config/environment_variables.env` by sourcing that file
- In case of CI run sets parallelism to 2 to avoid excessive number of
  processes to run
- In case of CI run sets default parameters for pytest
- In case of running integration/long_running/quarantined tests - it
  sets the right pytest flags
- Sets default "tests" target in case the target is not explicitly set
  as additional argument
- Runs system tests if TEST_GROUP is "system-core" or "system-providers"
  otherwise runs regular unit and integration tests


# Naming conventions for stored images

The images produced during the `Build Images` workflow of CI jobs are
stored in the [GitHub Container
Registry](https://github.com/orgs/apache/packages?repo_name=airflow)

The image names follow the patterns (except the Python image, all the
images are stored in <https://ghcr.io/> in `apache` organization.

The packages are available under (CONTAINER_NAME is url-encoded name of
the image). Note that "/" are supported now in the `ghcr.io` as a part
of the image name within the `apache` organization, but they have to be
percent-encoded when you access them via UI (/ = %2F)

`https://github.com/apache/airflow/pkgs/container/<CONTAINER_NAME>`

| Image                    | Name                                   | Description                                                   |
|--------------------------|----------------------------------------|---------------------------------------------------------------|
| Hardened Python base     | base/python:\<X.Y.Z\>-debian13-dev     | Mirror of the Docker Hardened Python image that the CI image and the default PROD image are built on. |
| OS-dependencies images   | base/os-deps:\<TYPE\>-\<X.Y.Z\>-debian13-dev | The hardened base image with the OS dependencies of the `ci`, `dev` or `runtime` installation already installed; CI and release builds start from their pinned digests. |
| CI image                 | airflow/\<BRANCH\>/ci/python\<X.Y\>    | CI image - this is the image used for most of the tests.      |
| PROD image               | airflow/\<BRANCH\>/prod/python\<X.Y\>  | faster to build or pull. Production image optimized for size. |

- \<BRANCH\> might be either "main" or "v2-\*-test"
- \<X.Y\> - Python version (Major + Minor).Should be one of \["3.11", "3.12", "3.13", "3.14" \].


----

Read next about [GitHub Variables](03_github_variables.md)
