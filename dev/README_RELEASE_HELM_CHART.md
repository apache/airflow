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
**Table of contents**

- [Collect ambiguities during the release (for a follow-up doc PR)](#collect-ambiguities-during-the-release-for-a-follow-up-doc-pr)
- [Perform review of security issues that are marked for the release](#perform-review-of-security-issues-that-are-marked-for-the-release)
- [Prepare the Apache Airflow Helm Chart Release Candidate](#prepare-the-apache-airflow-helm-chart-release-candidate)
  - [Pre-requisites](#pre-requisites)
  - [Set environment variables](#set-environment-variables)
  - [Setup k8s environment (mainly helm chart)](#setup-k8s-environment-mainly-helm-chart)
  - [Build Release Notes](#build-release-notes)
  - [Update minimum version of Kubernetes](#update-minimum-version-of-kubernetes)
  - [Build RC artifacts](#build-rc-artifacts)
  - [Publish rc documentation](#publish-rc-documentation)
  - [Prepare issue for testing status of rc](#prepare-issue-for-testing-status-of-rc)
  - [Prepare Vote email on the Apache Airflow release candidate](#prepare-vote-email-on-the-apache-airflow-release-candidate)
- [Verify the release candidate by PMC members](#verify-the-release-candidate-by-pmc-members)
  - [SVN check](#svn-check)
  - [Source tarball reproducibility check](#source-tarball-reproducibility-check)
  - [Licence check](#licence-check)
  - [Signature check](#signature-check)
  - [SHA512 sum check](#sha512-sum-check)
- [Verify the release candidates by Contributors](#verify-the-release-candidates-by-contributors)
  - [End-to-end verification with Breeze and KinD](#end-to-end-verification-with-breeze-and-kind)
- [Publish the final release](#publish-the-final-release)
  - [Summarize the voting for the release](#summarize-the-voting-for-the-release)
  - [Publish release to SVN](#publish-release-to-svn)
  - [Publish release tag](#publish-release-tag)
  - [Publish final documentation](#publish-final-documentation)
  - [Update `index.yaml` in airflow-site](#update-indexyaml-in-airflow-site)
  - [Wait for ArtifactHUB to discover new release](#wait-for-artifacthub-to-discover-new-release)
  - [Notify developers of release](#notify-developers-of-release)
  - [Send announcements about security issues fixed in the release](#send-announcements-about-security-issues-fixed-in-the-release)
  - [Add the security issues to the Airflow website](#add-the-security-issues-to-the-airflow-website)
  - [Add release data to Apache Committee Report Helper](#add-release-data-to-apache-committee-report-helper)
  - [Update Announcements page](#update-announcements-page)
  - [Create release on GitHub](#create-release-on-github)
  - [Close the milestone](#close-the-milestone)
  - [Close the testing status issue](#close-the-testing-status-issue)
  - [Update issue template with the new release](#update-issue-template-with-the-new-release)
  - [Announce the release on the community slack](#announce-the-release-on-the-community-slack)
  - [Announce about the release in social media](#announce-about-the-release-in-social-media)
  - [Bump chart version in Chart.yaml](#bump-chart-version-in-chartyaml)
  - [Remove old releases](#remove-old-releases)
- [Additional processes](#additional-processes)
  - [Fixing released documentation](#fixing-released-documentation)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

You can find the prerequisites to release Apache Airflow in [README.md](README.md). This document
details the steps for releasing Helm Chart.

# Collect ambiguities during the release (for a follow-up doc PR)

These instructions are imperfect. Every release uncovers at least one command
that has drifted, one step that is under-documented, or one automation that
silently did the wrong thing. As you run through this document, jot down any
such observations in a scratch file kept **outside** the repo (anywhere that
is not tracked by git — a note in your home directory, a scratchpad, a
gist). Once the release has landed, turn those notes into a follow-up PR
against this document.

Keeping the scratch file out of the repo avoids accidentally committing
release-manager notes along with the release-prep PR, and makes it obvious
that the notes are input to the next doc PR rather than something to keep
around long-term.

# Perform review of security issues that are marked for the release

We are keeping track of security issues in the [Security Issues](https://github.com/airflow-s/airflow-s/issues)
repository currently. As a release manager, you should have access to the repository.
Please review and ensure that all security issues marked for the release have been
addressed and resolved. Ping security team (comment in the issues) if anything missing or
the issue does not seem to be addressed.

Additionally, the [dependabot alerts](https://github.com/apache/airflow/security/dependabot) and
code [scanning alerts](https://github.com/apache/airflow/security/code-scanning) should be reviewed
and security team should be pinged to review and resolve them.

# Prepare the Apache Airflow Helm Chart Release Candidate

## Pre-requisites

- Helm version == 3.14.0
- towncrier version == 23.11.0
- The `helm gpg` plugin to sign the chart. It can be found at: https://github.com/technosophos/helm-gpg

Instructions for installing the pre-requisites are explained in the steps below.

## Set environment variables

- Set environment variables

```shell
# Set Version
export VERSION=1.1.0
export VERSION_SUFFIX=rc1

# Set AIRFLOW_REPO_ROOT to the path of your git repo
export AIRFLOW_REPO_ROOT=$(pwd -P)

# Example after cloning
git clone https://github.com/apache/airflow.git airflow
cd airflow
export AIRFLOW_REPO_ROOT=$(pwd -P)
```

## Setup k8s environment (mainly helm chart)

This will install Helm in the recent version and enter the environment where you can run `helm` commands
and installs the necessary python dependencies (including `towncrier` in the k8s virtual environment).

```shell
breeze k8s setup-env
breeze k8s shell
```

Install the helm-gpg plugin, if you have not installed it already. This command will install the plugin
using commit sha of version of the plugin that is known to work with latest openssl and reviewed by us.

```shell
helm plugin install https://github.com/technosophos/helm-gpg --version 6303407eb63deaeb1b2f24de611e3468a27ec05b
```

You can also update/uninstall/list the plugin with other `helm plugin` commands. For more information, run:

```shell
helm plugin --help
```

## Build Release Notes

Before creating the RC, you need to build and commit the release notes for the release:

Preview with:

```shell script
towncrier build --draft --version=${VERSION} --date=2021-12-15 --dir chart --config chart/newsfragments/config.toml
```

Then remove the `--draft` flag to have towncrier build the release notes for real.

The significant changes section does require some reformatting - look at prior releases as an example.

If no significant changes where added in this release, add the header and put "No significant changes.".

Then, get the rest of the entries, categorize them into the appropriate sections, and add it to the release notes.

``` shell script
git log --oneline helm-chart/1.1.0..main --pretty='format:- %s' -- chart/ docs/helm-chart/
```

### Add changelog annotations to `Chart.yaml`

Once the release notes have been built, run the script to generate the changelog annotations.

```shell
./dev/chart/build_changelog_annotations.py
```

Verify the output looks right (only entries from this release), then put them below `artifacthub.io/changes` in `Chart.yaml`,
replace previous change logs if a new release, append if another RC. Should look like for example:

```yaml
annotations:
  artifacthub.io/changes: |
    - kind: added
      description: Add resources for `cleanup` and `createuser` jobs
      links:
        - name: "#19263"
          url: https://github.com/apache/airflow/pull/19263
```

Make sure that all the release notes changes are submitted as PR and merged. Changes in release notes should
also automatically (via `prek` trigger updating of the [reproducible_build.yaml](../chart/reproducible_build.yaml))
file which is uses to reproducibly build the chart package and source tarball.

You can leave the k8s environment now:

```shell
exit
```

## Update minimum version of Kubernetes

The minimum version of Kubernetes should be updated according to
https://github.com/apache/airflow/blob/main/README.md#requirements in two places:

* [../../helm-chart/README.md](../chart/README.md)
* [../chart/docs/index.rst](../chart/docs/index.rst)


## Build RC artifacts

The Release Candidate artifacts we vote upon should be the exact ones we vote against,
without any modification than renaming – i.e. the contents of the files must be
the same between voted release candidate and final release.
Because of this the version in the built artifacts that will become the
official Apache releases must not include the rcN suffix.

Make sure you have the `upstream` remote set up pointing to the apache git repo
(per the standard convention `upstream` → `apache/airflow`, `origin` → your fork —
see
[`contributing-docs/10_working_with_git.rst`](../contributing-docs/10_working_with_git.rst#git-remote-naming-conventions)).
If needed, add it with:

```shell
git remote add upstream git@github.com:apache/airflow.git
git fetch upstream
```

- We currently release Helm Chart from `main` branch:

For releasing 1.2x.0

```shell
git checkout apache/chart/v1-2x-test
```

For releasing 2.x.x and onwards

```shell
git checkout upstream/main
```

- Clean the checkout: (note that this step will also clean any IDE settings you might have so better to
  do it in a checked out version you only use for releasing)

```shell
git clean -fxd
rm -rf dist/*
```

- Verify your GPG signing key is ready.

  Before you spend 10+ minutes building artifacts only to discover that signing
  fails, run these checks once:

  ```shell
  # 1. The apache.org key has a secret signing subkey available locally.
  gpg --list-secret-keys apache.org

  # 2. Signing actually works (exits 0, writes a .asc, verifies cleanly).
  echo test > /tmp/sign-check && \
      gpg --yes --armor --local-user apache.org \
          --output /tmp/sign-check.asc --detach-sig /tmp/sign-check && \
      gpg --verify /tmp/sign-check.asc /tmp/sign-check && \
      rm -f /tmp/sign-check /tmp/sign-check.asc && \
      echo "GPG signing OK"

  # 3. The fingerprint of your signing (sub)key appears in the Airflow KEYS file.
  #    Without this, PMC verifiers cannot validate the release.
  FINGERPRINT=$(gpg --list-keys --with-colons apache.org | awk -F: '/^fpr:/ {print $10; exit}')
  curl -fsS https://dist.apache.org/repos/dist/release/airflow/KEYS | \
      grep -q "${FINGERPRINT}" && echo "Key ${FINGERPRINT} is in KEYS" || \
      echo "MISSING: add your key to KEYS before releasing"
  ```

  If any of these fail, fix them before the build step. For first-time release
  managers, adding your key to the `KEYS` file is a separate PR against
  `https://dist.apache.org/repos/dist/release/airflow/` (SVN).

  `sign.sh` defaults to `SIGN_WITH=apache.org`. If your `apache.org` uid resolves
  to multiple keys (rare), set `SIGN_WITH` explicitly to the fingerprint of the
  key you want to use.

- Generate the source tarball:

```shell
breeze release-management prepare-helm-chart-tarball --version ${VERSION}
```

Note: The version suffix is only used for the RC tag and tag message. The version in the tarball is without the suffix, so the tarball can be released as-is when the vote passes.

- Generate the binary Helm Chart release:

```shell
VERSION_SUFFIX= breeze release-management prepare-helm-chart-package --sign-email jedcunningham@apache.org
```

Note: we temporarily unset VERSION_SUFFIX when preparing the package, as we do not want it set and the flag defaults to the env var

Warning: you need the `helm gpg` plugin to sign the chart (instructions to install it above)

This should generate two files:

- `dist/airflow-${VERSION}.tgz`
- `dist/airflow-${VERSION}.tgz.prov`

The second one is a provenance file as described in
https://helm.sh/docs/topics/provenance/. It can be used to verify integrity of the Helm chart.

- Generate SHA512/ASC

```shell
pushd ${AIRFLOW_REPO_ROOT}/dist
${AIRFLOW_REPO_ROOT}/dev/sign.sh airflow-*.tgz airflow-*-source.tar.gz
popd
```

- Move the artifacts to ASF dev dist repo, Generate convenience `index.yaml` & Publish them

  ```shell
  # First clone the repo
  cd ${AIRFLOW_REPO_ROOT}/..
  [ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
  svn update --set-depth=infinity asf-dist/dev/airflow

  # Create new folder for the release
  cd asf-dist/dev/airflow/helm-chart
  svn mkdir ${VERSION}${VERSION_SUFFIX}

  # Move the artifacts to svn folder
  mv ${AIRFLOW_REPO_ROOT}/dist/airflow-${VERSION}.tgz* ${VERSION}${VERSION_SUFFIX}/
  mv ${AIRFLOW_REPO_ROOT}/dist/airflow-chart-${VERSION}-source.tar.gz* ${VERSION}${VERSION_SUFFIX}/
  cd ${VERSION}${VERSION_SUFFIX}

  ###### Generate index.yaml file - Start
  # Download the latest index.yaml on Airflow Website
  curl https://airflow.apache.org/index.yaml --output index.yaml

  # Replace the URLs from "https://downloads.apache.org" to "https://archive.apache.org"
  # as the downloads.apache.org only contains latest releases.
  sed -i 's|https://downloads.apache.org/airflow/helm-chart/|https://archive.apache.org/dist/airflow/helm-chart/|' index.yaml

  # Generate / Merge the new version with existing index.yaml
  helm repo index --merge ./index.yaml . --url "https://dist.apache.org/repos/dist/dev/airflow/helm-chart/${VERSION}${VERSION_SUFFIX}"

  ###### Generate index.yaml file - End

  # Commit the artifacts
  svn add *
  svn commit -m "Add artifacts for Helm Chart ${VERSION}${VERSION_SUFFIX}"
  ```

- Remove old Helm Chart versions from the dev repo

  ```shell
  cd ..
  export PREVIOUS_VERSION_WITH_SUFFIX=1.0.0rc1
  svn rm ${PREVIOUS_VERSION_WITH_SUFFIX}
  svn commit -m "Remove old Helm Chart release: ${PREVIOUS_VERSION_WITH_SUFFIX}"
  ```

- Push Tag for the release candidate

  ```shell
  cd ${AIRFLOW_REPO_ROOT}
  git push upstream tag helm-chart/${VERSION}${VERSION_SUFFIX}
  ```

## Publish rc documentation

Documentation is an essential part of the product and should be made available to users.
In our cases, documentation for the released versions is published in S3 bucket, and the site is
kept in a separate repository - [`apache/airflow-site`](https://github.com/apache/airflow-site),
but the documentation source code and build tools are available in the `apache/airflow` repository, so
you need to run several workflows to publish the documentation. More details about it can be found in
[Docs README](../docs/README.md) showing the architecture and workflows including manual workflows for
emergency cases.


### Sync staging with main (skip if another vote is in progress)

Before publishing the staging docs, reset the `staging` branches of
[`apache/airflow-site`](https://github.com/apache/airflow-site) and
[`apache/airflow-site-archive`](https://github.com/apache/airflow-site-archive) to `main`, so the staging
site starts from the current live site rather than from whatever an earlier release left there:

```shell script
breeze workflow-run sync-staging-to-main
```

It triggers the `Reset staging to main` workflow in
[`airflow-site`](https://github.com/apache/airflow-site/actions/workflows/reset-staging.yml) and in
[`airflow-site-archive`](https://github.com/apache/airflow-site-archive/actions/workflows/reset-staging.yml).
Each force-updates its repository's `staging` branch to the current `main` commit (`main` itself is not
changed); in `airflow-site` it also rebuilds the staging site.

> [!WARNING]
> **Skip this step if a vote for any other release (Airflow, Providers, Helm Chart, airflowctl, ...) is
> in progress.** Its release candidate docs are on the `staging` branches, and resetting `staging` to `main`
> would overwrite the staging docs prepared for that vote. The command asks for confirmation before it
> does anything; answer `n` to skip it.

### Publish the docs

You should use the `breeze` command to publish the documentation.
The command does the following:

1. Triggers [Publish Docs to S3](https://github.com/apache/airflow/actions/workflows/publish-docs-to-s3.yml).
2. Triggers workflow in apache/airflow-site to refresh
3. Triggers S3 to GitHub Sync

```shell script
breeze workflow-run publish-docs --ref helm-chart/${VERSION}${VERSION_SUFFIX} --site-env staging helm-chart
```

> [!NOTE]
> `breeze workflow-run publish-docs` runs the publishing workflows of the ref you pass. Refs created
> before the docs upload moved to the workflows of `main` (#78517), such as older tags or `-docs` fix
> branches made from them, have workflows that upload with AWS keys that are being retired. For such a
> ref, add `--workflow-branch main`. A ref old enough to lack Breeze options or scripts that the workflows
> of `main` use cannot be built that way: make a `-docs` branch from it with those backported first.

## Prepare issue for testing status of rc

Create an issue for testing status of the RC (PREVIOUS_RELEASE should be the previous release version
(for example 1.4.0).

```shell script
cat <<EOF
Status of testing of Apache Airflow Helm Chart ${VERSION}${VERSION_SUFFIX}
EOF
```

Content is generated with:

```shell
breeze release-management generate-issue-content-helm-chart \
--previous-release helm-chart/${PREVIOUS_VERSION_WITH_SUFFIX} --current-release helm-chart/${VERSION}${VERSION_SUFFIX}
```

Copy the URL of the issue.

## Prepare Vote email on the Apache Airflow release candidate

- Send out a vote to the dev@airflow.apache.org mailing list:

Subject:

```shell
cat <<EOF
[VOTE] Release Apache Airflow Helm Chart ${VERSION} based on ${VERSION}${VERSION_SUFFIX}
EOF
```

```shell
if [ "$OS" = "Darwin" ]; then  # MacOS (BSD date)
  export VOTE_END_TIME=$(date -u -v "+${VOTE_DURATION_IN_HOURS}H" -v "+10M" +'%Y-%m-%d %H:%M')
else  # Linux
  export VOTE_END_TIME=$(date --utc -d "now + $VOTE_DURATION_IN_HOURS hours + 10 minutes" +'%Y-%m-%d %H:%M')
fi
export TIME_DATE_URL="to?iso=$(date --utc -d "now + 72 hours + 10 minutes" +'%Y%m%dT%H%M')&p0=136&font=cursive"
```

Body:

```shell
cat <<EOF
Hello Apache Airflow Community,

This is a call for the vote to release Helm Chart version ${VERSION}.

The release candidate is available at:
https://dist.apache.org/repos/dist/dev/airflow/helm-chart/${VERSION}${VERSION_SUFFIX}/

airflow-chart-${VERSION}-source.tar.gz - is the "main source release" that comes with INSTALL instructions.
airflow-${VERSION}.tgz - is the binary Helm Chart release.

Public keys are available at: https://www.apache.org/dist/airflow/KEYS

For convenience "index.yaml" has been uploaded (though excluded from voting), so you can also run the below commands.

helm repo add apache-airflow-dev https://dist.apache.org/repos/dist/dev/airflow/helm-chart/${VERSION}${VERSION_SUFFIX}/
helm repo update
helm install airflow apache-airflow-dev/airflow

airflow-${VERSION}.tgz.prov - is also uploaded for verifying Chart Integrity, though not strictly required for releasing the artifact based on ASF Guidelines.

$ helm gpg verify airflow-${VERSION}.tgz
gpg: Signature made Thu Jan  6 21:33:35 2022 MST
gpg:                using RSA key E1A1E984F55B8F280BD9CBA20BB7163892A2E48E
gpg: Good signature from "Jed Cunningham <jedcunningham@apache.org>" [ultimate]
plugin: Chart SHA verified. sha256:b33eac716e0416a18af89fb4fa1043fcfcf24f9f903cda3912729815213525df

The documentation is available at https://airflow.staged.apache.org/docs/helm-chart/${VERSION}/index.html.

The vote will be open for at least 72 hours ($VOTE_END_TIME UTC) or until the necessary number of votes is reached.

https://www.timeanddate.com/countdown/$TIME_DATE_URL

Please vote accordingly:

[ ] +1 approve
[ ] +0 no opinion
[ ] -1 disapprove with the reason

Only votes from PMC members are binding, but members of the community are
encouraged to test the release and vote with "(non-binding)".

The test procedure for PMC members is described in:
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_HELM_CHART.md#verify-the-release-candidate-by-pmc-members

The test procedure for contributors and members of the community who would like to test this RC is described in:
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_HELM_CHART.md#verify-the-release-candidates-by-contributors

Consider this my (binding) +1.

For license checks, the .rat-excludes files are included, so you can run the following to verify licenses (just update your path to rat):

tar -xvf airflow-chart-${VERSION}-source.tar.gz
cd airflow-chart-${VERSION}
java -jar apache-rat-0.18.jar chart -E .rat-excludes

Please note that the version number excludes the \`rcX\` string, so it's now
simply ${VERSION}. This will allow us to rename the artifact without modifying
the artifact checksums when we actually release it.

The status of testing the Helm Chart by the community is kept here:

<TODO COPY LINK TO THE ISSUE CREATED>

Thanks,
<your name>
EOF
```

Note, you need to update the `helm gpg verify` output and verify the end of the voting period in the body.

Note, For RC2/3 you may refer to shorten vote period as agreed in mailing list [thread](https://lists.apache.org/thread/cv194w1fqqykrhswhmm54zy9gnnv6kgm).

# Verify the release candidate by PMC members

The PMC members should verify the releases in order to make sure the release is following the
[Apache Legal Release Policy](http://www.apache.org/legal/release-policy.html).

At least 3 (+1) votes should be recorded in accordance to
[Votes on Package Releases](https://www.apache.org/foundation/voting.html#ReleaseVotes)

The legal checks include:

* checking if the packages are present in the right dist folder on svn
* verifying if all the sources have correct licences
* verifying if release manager signed the releases with the right key
* verifying if all the checksums are valid for the release

## SVN check

The files should be present in the sub-folder of
[Airflow dist - helm-chart](https://dist.apache.org/repos/dist/dev/airflow/helm-chart/)

The following files should be present (7 files):

* `airflow-chart-${VERSION}-source.tar.gz` + .asc + .sha512
* `airflow-{VERSION}.tgz` + .asc + .sha512
* `airflow-{VERSION}.tgz.prov`

## Source tarball reproducibility check

The source tarball should be reproducible. This means that if you build it twice, you should get
the same result. This is important for security reasons, as it ensures that the source code
has not been tampered with.

1. Go to airflow repository root (for example if you cloned it to `../airflow` then `cd ../airflow`)

```shell
cd ../airflow
AIRFLOW_REPO_ROOT=$(pwd -P)
```

2. Set the version of the release you are checking

```shell
VERSION=12.0.1
VERSION_SUFFIX=rc1
VERSION_RC=${VERSION}${VERSION_SUFFIX}
```

3. Check-out the branch from which the release was made and cleanup dist folder:

```shell
git checkout helm-chart/${VERSION_RC}
rm -rf dist/*
```

4. Build the source tarball and package. Since you are not releasing the package, you should ignore version
   check and skip tagging. There is no need to specify version as it is stored in Chart.yaml of the rc tag.

```shell
breeze release-management prepare-helm-chart-tarball --version-suffix ${VERSION_SUFFIX} --ignore-version-check --skip-tagging
VERSION_SUFFIX= breeze release-management prepare-helm-chart-package
```

> [!NOTE]
> In case VERSION_SUFFIX is `exported`, we temporarily unset VERSION_SUFFIX when preparing the package,
> as we do not want it set and the flag defaults to the env var.

5. Compare the produced tarball binary with ones in SVN:
As a PMC member, you should be able to clone the SVN repository:

```shell script
cd ${AIRFLOW_REPO_ROOT}/..
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
svn update --set-depth=infinity asf-dist/dev/airflow
```

Or update it if you already checked it out:

```shell script
cd asf-dist/dev/airflow
svn update .
```

Set an environment variable: SVN_REPO_ROOT to the root of folder where you have asf-dist checked out:

```shell script
cd asf-dist/
export SVN_REPO_ROOT=$(pwd -P)
```

```shell

diff ${AIRFLOW_REPO_ROOT}/dist/airflow-chart-${VERSION}-source.tar.gz ${SVN_REPO_ROOT}/dev/airflow/helm-chart/${VERSION_RC}/airflow-chart-${VERSION}-source.tar.gz
diff ${AIRFLOW_REPO_ROOT}/dist/airflow-${VERSION}.tgz ${SVN_REPO_ROOT}/dev/airflow/helm-chart/${VERSION_RC}/airflow-${VERSION}.tgz
```

There should be no differences reported. If you see "binary files differ" message, it means that
the source tarball is not reproducible. This is not a blocker for the release, you can unpack the sources
of the tarball and compare the two tarballs and check the differences for example
with `diff -R <DIR1> <DIR2>`. It could be that our reproducible build script is not working correctly yet,
and we need to fix it (so checking the differences would be helpful also to find out what is wrong).

Before proceeding next you want to go to the SVN directory

```shell
cd ${SVN_REPO_ROOT}/dev/airflow/helm-chart/${VERSION_RC}
```

## Licence check

You can run this command to do it for you (including checksum verification for your own security):

```shell script
# Checksum value is taken from https://downloads.apache.org/creadur/apache-rat-0.18/apache-rat-0.18-bin.tar.gz.sha512
wget -q https://archive.apache.org/dist/creadur/apache-rat-0.18/apache-rat-0.18-bin.tar.gz -O /tmp/apache-rat-0.18-bin.tar.gz
echo "315b16536526838237c42b5e6b613d29adc77e25a6e44a866b2b7f8b162e03d3629d49c9faea86ceb864a36b2c42838b8ce43d6f2db544e961f2259e242748f4  /tmp/apache-rat-0.18-bin.tar.gz" | sha512sum -c -
tar -xzf /tmp/apache-rat-0.18-bin.tar.gz -C /tmp
```

* Unpack the release source archive (the `<package + version>-source.tar.gz` file) to a folder
* Enter the sources folder run the check

```shell
rm -rf /tmp/apache/airflow-helm-chart-src && mkdir -p /tmp/apache/airflow-helm-chart-src && tar -xzf ${SVN_REPO_ROOT}/dev/airflow/helm-chart/${VERSION_RC}/airflow-chart-*-source.tar.gz --strip-components 1 -C /tmp/apache/airflow-helm-chart-src
```

```shell
cp ${AIRFLOW_REPO_ROOT}/.rat-excludes /tmp/apache/airflow-helm-chart-src/.rat-excludes
java -jar /tmp/apache-rat-0.18/apache-rat-0.18.jar --input-exclude-file /tmp/apache/airflow-helm-chart-src/.rat-excludes /tmp/apache/airflow-helm-chart-src/ | grep -E "! |INFO: "
```

where `.rat-excludes` is the file in the root of Chart source code.

You should see no files reported as Unknown or with wrong licence and summary of the check similar to:

```
INFO: Apache Creadur RAT 0.18 (Apache Software Foundation)
INFO: Excluding patterns: .git-blame-ignore-revs, .github/*, .git ...
INFO: Excluding MISC collection.
INFO: Excluding HIDDEN_DIR collection.
SLF4J(W): No SLF4J providers were found.
SLF4J(W): Defaulting to no-operation (NOP) logger implementation
SLF4J(W): See https://www.slf4j.org/codes.html#noProviders for further details.
INFO: RAT summary:
INFO:   Approved:  15615
INFO:   Archives:  2
INFO:   Binaries:  813
INFO:   Document types:  5
INFO:   Ignored:  2392
INFO:   License categories:  2
INFO:   License names:  2
INFO:   Notices:  216
INFO:   Standards:  15609
INFO:   Unapproved:  0
INFO:   Unknown:  0
```

There should be no files reported as Unknown or Unapproved. The files that are unknown or unapproved should be shown with a line starting with `!`.

For example:

```
! Unapproved:         1    A count of unapproved licenses.
! /CODE_OF_CONDUCT.md
```

## Signature check

Make sure you have imported into your GPG the PGP key of the person signing the release. You can find the valid keys in
[KEYS](https://dist.apache.org/repos/dist/release/airflow/KEYS).

You can import the whole KEYS file:

```shell script
wget https://dist.apache.org/repos/dist/release/airflow/KEYS
gpg --import KEYS
```

You can also import the keys individually from a keyserver. The below one uses Kaxil's key and
retrieves it from the default GPG keyserver
[OpenPGP.org](https://keys.openpgp.org):

```shell script
gpg --keyserver keys.openpgp.org --receive-keys CDE15C6E4D3A8EC4ECF4BA4B6674E08AD7DE406F
```

You should choose to import the key when asked.

Note that by being default, the OpenPGP server tends to be overloaded often and might respond with
errors or timeouts. Many of the release managers also uploaded their keys to the
[GNUPG.net](https://keys.gnupg.net) keyserver, and you can retrieve it from there.

```shell script
gpg --keyserver keys.gnupg.net --receive-keys CDE15C6E4D3A8EC4ECF4BA4B6674E08AD7DE406F
```

Once you have the keys, the signatures can be verified by running this:

```shell script
for i in *.asc
do
   echo -e "Checking $i\n"; gpg --verify $i
done
```

This should produce results similar to the below. The "Good signature from ..." is indication
that the signatures are correct. Do not worry about the "not certified with a trusted signature"
warning. Most of the certificates used by release managers are self-signed, and that's why you get this
warning. By importing the key either from the server in the previous step or from the
[KEYS](https://dist.apache.org/repos/dist/release/airflow/KEYS) page, you know that
this is a valid key already.  To suppress the warning you may edit the key's trust level
by running `gpg --edit-key <key id> trust` and entering `5` to assign trust level `ultimate`.

```
Checking airflow-1.0.0.tgz.asc
gpg: assuming signed data in 'airflow-1.0.0.tgz'
gpg: Signature made Sun 16 May 01:25:24 2021 BST
gpg:                using RSA key CDE15C6E4D3A8EC4ECF4BA4B6674E08AD7DE406F
gpg:                issuer "kaxilnaik@apache.org"
gpg: Good signature from "Kaxil Naik <kaxilnaik@apache.org>" [unknown]
gpg:                 aka "Kaxil Naik <kaxilnaik@gmail.com>" [unknown]
gpg: WARNING: The key's User ID is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: CDE1 5C6E 4D3A 8EC4 ECF4  BA4B 6674 E08A D7DE 406F

Checking airflow-chart-1.0.0-source.tar.gz.asc
gpg: assuming signed data in 'airflow-chart-1.0.0-source.tar.gz'
gpg: Signature made Sun 16 May 02:24:09 2021 BST
gpg:                using RSA key CDE15C6E4D3A8EC4ECF4BA4B6674E08AD7DE406F
gpg:                issuer "kaxilnaik@apache.org"
gpg: Good signature from "Kaxil Naik <kaxilnaik@apache.org>" [unknown]
gpg:                 aka "Kaxil Naik <kaxilnaik@gmail.com>" [unknown]
gpg: WARNING: The key's User ID is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: CDE1 5C6E 4D3A 8EC4 ECF4  BA4B 6674 E08A D7DE 406F
```

## SHA512 sum check

Run this:

```shell
for i in *.sha512
do
    echo "Checking $i"; shasum -a 512 `basename $i .sha512 ` | diff - $i
done
```

You should get output similar to:

```
Checking airflow-1.0.0.tgz.sha512
Checking airflow-chart-1.0.0-source.tar.gz.sha512
```

# Verify the release candidates by Contributors

Contributors can run below commands to test the Helm Chart against any
Kubernetes cluster they already have configured. Replace the version
with the one being voted on:

```shell
helm repo add apache-airflow-dev https://dist.apache.org/repos/dist/dev/airflow/helm-chart/1.1.0rc1/
helm repo update
helm install airflow apache-airflow-dev/airflow
```

You can then perform any other verifications to check that it works as you expected by
upgrading the Chart or installing by overriding default of `values.yaml`.

## End-to-end verification with Breeze and KinD

If you don't already have a Kubernetes cluster handy, the `breeze k8s`
commands give you a clean room: a fresh KinD cluster plus the chart
deployed from your local checkout. This runs the same chart files that
were packaged into the RC tarball, so it doubles as a chart-content
sanity check.

1. Check out the RC tag so the local `chart/` directory is the candidate
   under vote:

   ```shell
   git checkout helm-chart/${VERSION_RC}
   ```

2. Create the cluster, configure namespaces, build a k8s-ready airflow
   image, and load it into KinD. On main these are bundled into a single
   `breeze k8s deploy-cluster` (which also installs the shared k8s
   tooling — kind, kubectl, helm — into Breeze's pinned virtualenv,
   i.e. it includes the work `breeze k8s setup-env` would do); on older
   tags, run `setup-env` plus the constituent commands in sequence:

   ```shell
   breeze k8s deploy-cluster --rebuild-base-image                  # main
   # or, on older tags:
   breeze k8s setup-env
   breeze k8s create-cluster
   breeze k8s configure-cluster
   breeze ui compile-assets  # ensures the UI is built so the API server can serve index.html
   breeze k8s build-k8s-image --rebuild-base-image
   breeze k8s upload-k8s-image
   ```

3. Helm-install the chart into the cluster:

   ```shell
   breeze k8s deploy-airflow
   ```

   The command prints the forwarded `localhost:<port>` URL of the
   airflow API server (default credentials `admin` / `admin`).

4. Confirm the deployment is healthy:

   ```shell
   breeze k8s status                            # cluster + connection
   curl -s http://localhost:<port>/api/v2/monitor/health
   curl -s http://localhost:<port>/api/v2/version
   ```

   You want all four `metadatabase`, `scheduler`, `triggerer`,
   `dag_processor` health entries to be `healthy`, and the version
   endpoint to report the airflow version pinned by the chart's
   `values.yaml`.

5. Open the forwarded URL in your browser and poke around the UI —
   automated health checks pass even when the UI assets fail to load
   or auth is broken, so a human eyeball over the running deployment
   is worth the 30 seconds. The URL `breeze k8s deploy-airflow`
   printed in step 3 (`http://localhost:<port>`) lands on the login
   page; sign in with `admin` / `admin`. Suggested manual sanity
   checks:

   - the login page renders (UI assets served correctly);
   - after login, the Dags list loads and shows the example Dags
     bundled with the image;
   - open one example Dag, trigger a run, and watch a task instance
     reach `success` (exercises scheduler → triggerer → executor and
     log retrieval end-to-end);
   - the `Admin → Connections` and `Admin → Variables` pages render
     without backend errors.

   If the forwarded port has been reclaimed (e.g. you re-ran the
   deploy or your shell rotated), `breeze k8s status` re-prints the
   current URL.

6. Tear down the cluster when you're done:

   ```shell
   breeze k8s delete-cluster
   ```

Switch back to your working branch (`git checkout <branch>`) before
running any other release-prep commands.

# Publish the final release

Re-establish your shell like when prepared

```shell
# Set Version
export VERSION=1.1.0
export VERSION_SUFFIX=rc1

# Set AIRFLOW_REPO_ROOT to the path of your git repo
export AIRFLOW_REPO_ROOT=$(pwd -P)

breeze k8s setup-env
breeze k8s shell
```

## Summarize the voting for the release

Once the vote has been passed, you will need to send a result vote to dev@airflow.apache.org:

Subject:

```
[RESULT][VOTE] Release Apache Airflow Helm Chart 1.1.0 based on 1.1.0rc1
```

Message:

```
Hello all,

The vote to release Apache Airflow Helm Chart version 1.1.0 based on 1.1.0rc1 is now closed.

The vote PASSED with 4 binding "+1", 4 non-binding "+1" and 0 "-1" votes:

"+1" Binding votes:

  - Kaxil Naik
  - Jarek Potiuk
  - Ash Berlin-Taylor
  - Xiaodong Deng

"+1" Non-Binding votes:

  - Jed Cunningham
  - Ephraim Anierobi
  - Dennis Akpenyi
  - Ian Stanton

Vote thread:
https://lists.apache.org/thread.html/r865f041e491a2a7a52e17784abf0d0f2e35c3bac5ae8a05927285558%40%3Cdev.airflow.apache.org%3E

I'll continue with the release process and the release announcement will follow shortly.

Thanks,
<your name>
```

## Publish release to SVN

You need to migrate the RC artifacts that passed to this repository:
https://dist.apache.org/repos/dist/release/airflow/helm-chart/
(The migration should include renaming the files so that they no longer have the RC number in their filenames.)

The best way of doing this is to svn cp between the two repos (this avoids having to upload
the binaries again, and gives a clearer history in the svn commit logs):

```shell
# First clone the repo
cd ${AIRFLOW_REPO_ROOT}/..
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
svn update --set-depth=infinity asf-dist/release/airflow

# Create new folder for the release
cd asf-dist/release/airflow/helm-chart
export AIRFLOW_SVN_RELEASE_HELM=$(pwd -P)
svn mkdir ${VERSION}
cd ${VERSION}

# Move the artifacts to svn folder & commit (don't copy or copy & remove - index.yaml)
for f in ../../../../dev/airflow/helm-chart/${VERSION}${VERSION_SUFFIX}/*; do svn cp $f $(basename $f); done
svn rm index.yaml
svn commit -m "Release Airflow Helm Chart Check ${VERSION} from ${VERSION}${VERSION_SUFFIX}"
```

Verify that the packages appear in [Airflow Helm Chart](https://dist.apache.org/repos/dist/release/airflow/helm-chart/).

## Publish release tag

Create and push the release tag:

```shell
cd "${AIRFLOW_REPO_ROOT}"
git checkout helm-chart/${VERSION}${VERSION_SUFFIX}
git tag -s helm-chart/${VERSION} -m "Apache Airflow Helm Chart ${VERSION}"
git push upstream helm-chart/${VERSION}
```

## Publish final documentation

Documentation is an essential part of the product and should be made available to users.
In our cases, documentation for the released versions is published in S3 bucket, and the site is
kept in a separate repository - [`apache/airflow-site`](https://github.com/apache/airflow-site),
but the documentation source code and build tools are available in the `apache/airflow` repository, so
you need to run several workflows to publish the documentation. More details about it can be found in
[Docs README](../docs/README.md) showing the architecture and workflows including manual workflows for
emergency cases.

You should use the `breeze` command to publish the documentation.
The command does the following:

1. Triggers [Publish Docs to S3](https://github.com/apache/airflow/actions/workflows/publish-docs-to-s3.yml).
2. Triggers workflow in apache/airflow-site to refresh
3. Triggers S3 to GitHub Sync. For the `live` bucket, the sync does not push to `main` of
   [`apache/airflow-site-archive`](https://github.com/apache/airflow-site-archive) directly: it pushes to
   the `sync-s3-to-github` branch and opens (or updates) a pull request with auto-merge enabled, and posts
   its link to the `#release-management` channel of the Airflow Slack. Watch for that message and get the
   linked [pull request](https://github.com/apache/airflow-site-archive/pulls?q=is%3Apr+is%3Aopen+head%3Async-s3-to-github)
   approved by a maintainer; it merges itself once approved.

```shell script
breeze workflow-run publish-docs --ref helm-chart/${VERSION} --site-env live helm-chart
```

## Update `index.yaml` in airflow-site

The `index.yaml` file on the Airflow website allows users to easily add the Apache Airflow Helm repository with:

```shell
helm repo add apache-airflow https://airflow.apache.org
```

The index points **every** version -- including the one just released -- at
`archive.apache.org`, never `downloads.apache.org`. `downloads.apache.org` keeps only the
latest release and is fronted by a CDN (Fastly) whose cache can serve a stale `200` that turns
into a real `404` once a version is removed -- exactly the failure that strands users on
removed-version URLs. `archive.apache.org` is append-only: once a version lands there it is
never removed, so those URLs resolve forever, no matter how stale a cached copy of `index.yaml`
is.

This matters because `index.yaml` is itself served from `airflow.apache.org`, which is *also*
behind Fastly, so a freshly published index can be served stale for the cache TTL. That is
harmless **as long as every URL the index has ever contained stays resolvable** -- which the
archive-only policy guarantees for every superseded version. The one case it does not cover
automatically is the **just-released** version: `archive.apache.org` lags `downloads.apache.org`
(the archive sync is [documented](https://infra.apache.org/release-distribution.html) as
happening "about a day" after a release first appears on downloads -- but that is the worst
case; in practice the sync is usually within minutes, at most a few hours), so its archive URL
can 404 during that window.
**Do not publish the index entry for the new version until that version is live on archive** --
the steps below block until it is. (Removing superseded versions from `dist/release`, by
contrast, needs no waiting -- they have been on archive since their own release.)

To update `index.yaml` for the newly released chart version, follow these steps:

```shell
git clone https://github.com/apache/airflow-site.git airflow-site
cd airflow-site

# archive.apache.org lags the release (worst case ~1 day; usually minutes, at most hours). Block until the
# new version is actually downloadable from archive before referencing it in the index --
# otherwise the index could advertise an archive URL that 404s until the sync catches up.
until curl -fsI "https://archive.apache.org/dist/airflow/helm-chart/${VERSION}/airflow-${VERSION}.tgz" >/dev/null; do
  echo "airflow-${VERSION}.tgz not on archive.apache.org yet; waiting 10 min..."
  sleep 600
done
echo "airflow-${VERSION}.tgz is live on archive.apache.org -- proceeding to publish the index."

curl https://dist.apache.org/repos/dist/dev/airflow/helm-chart/${VERSION}${VERSION_SUFFIX}/index.yaml -o index.yaml
cp ${AIRFLOW_SVN_RELEASE_HELM}/${VERSION}/airflow-${VERSION}.tgz .
# Point the new entry at archive.apache.org (see rationale above) -- never downloads.apache.org.
helm repo index --merge ./index.yaml . --url "https://archive.apache.org/dist/airflow/helm-chart/${VERSION}"
rm airflow-${VERSION}.tgz
mv index.yaml landing-pages/site/static/index.yaml
git checkout -b feature/new-chart-release-${VERSION}
git add .
# Note: commit will re-add the license at the top, need to add another time
git commit -m "Add Apache Airflow Helm Chart Release ${VERSION} to chart index file"
git add .
git commit -m "Add Apache Airflow Helm Chart Release ${VERSION} to chart index file"
git push
# and finally open a PR
```

When the PR is merged, the [Build docs](https://github.com/apache/airflow-site/actions/workflows/build.yml)
workflow in `airflow-site` is triggered automatically by the push to `main` and will deploy the updated site.

You can check the latest chart version that is in the `index.yaml` with:

```shell
curl -s https://airflow.apache.org/index.yaml | yq '.entries.airflow[0].version' -
```

You can see when ArtifactHUB will next check for a new version by logging in and going to the [ArtifactHUB control panel](https://artifacthub.io/control-panel/repositories).

## Wait for ArtifactHUB to discover new release

As we link out to ArtifactHUB in all of our release communications, we now wait until ArtifactHUB has discovered the new release. This can take 60 minutes or longer to happen after the index change PR from above is merged.

## Notify developers of release

- Notify users@airflow.apache.org (cc'ing dev@airflow.apache.org) that
the artifacts have been published:

Subject:

```shell
cat <<EOF
[ANNOUNCE] Apache Airflow Helm Chart version ${VERSION} Released
EOF
```

Body:

```shell
cat <<EOF
Dear Airflow community,

I am pleased to announce that we have released Apache Airflow Helm chart ${VERSION} 🎉 🎊

The source release, as well as the "binary" Helm Chart release, are available:

📦   Official Sources: https://airflow.apache.org/docs/helm-chart/${VERSION}/installing-helm-chart-from-sources.html
📦   ArtifactHub: https://artifacthub.io/packages/helm/apache-airflow/airflow
📚   Docs: https://airflow.apache.org/docs/helm-chart/${VERSION}/
🚀   Quick Start Installation Guide: https://airflow.apache.org/docs/helm-chart/${VERSION}/quick-start.html
🛠️   Release Notes: https://airflow.apache.org/docs/helm-chart/${VERSION}/release_notes.html

Thanks to all the contributors who made this possible.

Cheers,
<your name>
EOF
```

Send the same email to announce@apache.org, except change the opening line to `Dear community,`.
It is more reliable to send it via the web ui at https://lists.apache.org/list.html?announce@apache.org
(press "c" to compose a new thread)

## Send announcements about security issues fixed in the release

The release manager should review and mark as READY all the security issues fixed in the release.
Such issues are marked as affecting `< <JUST_RELEASED_VERSION>` in the CVE management tool
at https://cveprocess.apache.org/. Then the release manager should announced the issues via the tool.

Once announced, each of the issue should be linked with a 'reference' with tag 'vendor advisory' with the
URL to the announcement published automatically by the CVE management tool.
Note that the announce@apache.org is moderated, and the link to the email thread will not be published
immediately, that's why it is recommended to add the link to users@airflow.apache.org which takes usually
few seconds to be published after the CVE tool sends them.

The ASF Security will be notified and will submit to the CVE project and will set the state to 'PUBLIC'.

## Add the security issues to the Airflow website

Every CVE fixed in the release must also be listed on the
[security pages](https://airflow.apache.org/security/) of the Airflow website.
Announcing the CVE does not add it there.

Normally you do not need to do this yourself: the security team member who runs the security
issue sync for the CVE opens the apache/airflow-site pull request once the CVE is published.
Use the steps below as a fallback, when the sync is delayed or when you want to add the CVEs
yourself. Before you start, check the
[apache/airflow-site pull requests](https://github.com/apache/airflow-site/pulls?q=is%3Apr+CVE),
open and merged, for one that already adds the CVE, so that you do not open a duplicate.

1. Wait until each CVE is published on cve.org. Open `https://www.cve.org/CVERecord?id=<CVE-ID>`:
   the record must show as published. ASF Security publishes it some time after the announcement.

2. In your clone of [apache/airflow-site](https://github.com/apache/airflow-site), download the
   record of each CVE from cve.org into `landing-pages/site/data/security/cves/`:

   ```bash
   cd landing-pages/site/data/security/cves
   for CVE_ID in CVE-YYYY-NNNNN CVE-YYYY-MMMMM; do
     curl -sSf "https://cveawg.mitre.org/api/cve/${CVE_ID}" \
       | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin), indent=2, sort_keys=True, ensure_ascii=False))' \
       > "${CVE_ID}.json"
   done
   ```

   Use the record from cve.org, not the JSON from the CVE management tool or from the security
   tracker. Those have no publication date (`datePublished`), so the website would show the CVE as
   published on 0001-01-01 and list it last.

3. Open one pull request in apache/airflow-site with all the new files, for example
   [apache/airflow-site#1828](https://github.com/apache/airflow-site/pull/1828).
   You do not need to change any page or template.

4. After the pull request is merged, check that each CVE has its own page at
   `https://airflow.apache.org/security/<cve-id>/`, with the id in lower case
   (for example `https://airflow.apache.org/security/cve-2026-140280/`).

## Add release data to Apache Committee Report Helper

Add the release data (version and date) at: https://reporter.apache.org/addrelease.html?airflow

## Update Announcements page

Update "Announcements" page at the [Official Airflow website](https://airflow.apache.org/announcements/)

## Create release on GitHub

Create a new release on GitHub with the release notes and assets from the release svn.

- Create a new release in https://github.com/apache/airflow/releases/new ("Draft new release" button)
- Select the tag, e.g. `helm-chart/1.20.0`
- Use title: Apache Airflow Helm Chart 1.20.0
- Copy the release notes RST from the release. Need to convert all headings with `^^^^^` as underline to H1 in markdown with a `#` as prefix and all headings with `"""""` as underline to H2 in markdown with a `##` prefix.
- Use binaries (all chart files, signatures and source tar) from the SVN
- Click on "Publish release"

## Close the milestone

Use: https://github.com/apache/airflow/milestones

Before closing the milestone on GitHub, make sure that all PR marked for it are either part of the release (was cherry picked) or
postponed to the next release, then close the milestone. Create the next one if it hasn't been already (it probably has been).

## Close the testing status issue

Don't forget to thank the folks who tested and close the issue tracking the testing status.

```
Thank you everyone. New Helm-Chart is released.

I invite everyone to help improve the chart for the next release, a list of open issues can be found [here](https://github.com/apache/airflow/issues?q=is%3Aissue%20state%3Aopen%20label%3Aarea%3Ahelm-chart).
```

## Update issue template with the new release

Updating issue templates in `.github/ISSUE_TEMPLATE/1-airflow_bug_report.yml.yml` with the new version

## Announce the release on the community slack

Post this in the #announce channel:

```shell
cat <<EOF
We've just released Apache Airflow Helm Chart ${VERSION} 🎉

📦 ArtifactHub: https://artifacthub.io/packages/helm/apache-airflow/airflow
📚 Docs: https://airflow.apache.org/docs/helm-chart/${VERSION}/
🚀 Quick Start Installation Guide: https://airflow.apache.org/docs/helm-chart/${VERSION}/quick-start.html
🛠 Release Notes: https://airflow.apache.org/docs/helm-chart/${VERSION}/release_notes.html

Thanks to all the contributors who made this possible.
EOF
```

## Announce about the release in social media

------------------------------------------------------------------------------------------------------------
Announcement is done from official Apache-Airflow accounts.

* LinkedIn: https://www.linkedin.com/company/apache-airflow/
* Fosstodon: https://fosstodon.org/@airflow
* Bluesky: https://bsky.app/profile/apache-airflow.bsky.social

Make sure attach the release image generated with Figma to the post.
If you don't have access to the account ask a PMC member to post.

------------------------------------------------------------------------------------------------------------

Tweet and post on Linkedin about the release:

```shell
cat <<EOF
We've just released Apache Airflow Helm chart ${VERSION} 🎉

📦 ArtifactHub: https://artifacthub.io/packages/helm/apache-airflow/airflow
📚 Docs: https://airflow.apache.org/docs/helm-chart/${VERSION}/
🛠️ Release Notes: https://airflow.apache.org/docs/helm-chart/${VERSION}/release_notes.html

Thanks to all the contributors who made this possible.
EOF
```

## Bump chart version in Chart.yaml

Bump the chart version to the next version in `chart/Chart.yaml` in main.
Do not add `-dev` suffix to the version.

## Remove old releases

ASF release policy requires that the distribution area (``dist/release``) holds only the
latest release; every superseded version must be removed from ``dist/release`` once a new
version is published. The removed releases are not lost -- they remain permanently available
from the archive at https://archive.apache.org/dist/airflow/helm-chart/. See
http://www.apache.org/legal/release-policy.html#when-to-archive

By this point the published ``index.yaml`` already points every version at the archive, and it
was published *only after* the newly released version was confirmed live on archive (the
"Update ``index.yaml``" step blocks until then). The superseded versions have been on archive
even longer -- since their own release -- so removing them from ``dist/release`` is safe
immediately: there is no need to wait for ``index.yaml`` to propagate or for any CDN cache to
expire. The archive-availability wait lives at the index step, keyed on the new version; once
that has passed, no version this snippet removes can still be missing from archive.

The snippet below removes every version except the one you just released (``${VERSION}``):

```shell
# http://www.apache.org/legal/release-policy.html#when-to-archive
cd "${AIRFLOW_SVN_RELEASE_HELM}"
svn update
for old_version in $(svn ls | sed 's:/$::' | grep -vx "${VERSION}"); do
  svn rm "${old_version}"
done
svn commit -m "Remove superseded Helm Chart releases"
```

# Additional processes

## Fixing released documentation

Sometimes we want to rebuild the documentation with some fixes that were merged in main
branch, for example when there are html layout changes or typo fixes, or formatting issue fixes.

In this case the process is as follows:

* When you want to re-publish `helm-chart/X.Y.Z` docs, create (or pull if already created)
  `helm-chart/X.Y.Z-docs` branch
* Cherry-pick changes you want to add and push to the main `apache/airflow` repo
* Run the publishing workflow.

In case you are releasing latest released version of helm-chart (which should be most of the cases), run this:

```bash
breeze workflow-run publish-docs --site-env live --ref helm-chart/X.Y.Z-docs \
   --skip-tag-validation \
   helm-chart
```

In case you are releasing an older version of helm-chart, you should skip writing to the stable folder

```bash
breeze workflow-run publish-docs --site-env live --ref helm-chart/X.Y.Z-docs \
   --skip-tag-validation \
   --skip-write-to-stable-folder \
   helm-chart
```
