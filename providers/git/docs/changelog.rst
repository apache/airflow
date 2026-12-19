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


Changelog
---------

1.1.1
.....

Bug Fixes
~~~~~~~~~

* ``Stage the Git bundle working clone so an interrupted clone cannot poison it (#72923)``

Misc
~~~~

* ``Use the shared Dag bundle logging context in Git Dag bundles (#69859)``

Doc-only
~~~~~~~~

* ``Normalize the license header format in the provider documentation files (#75838)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare providers release 2026-12-01 (#77912)``

1.1.0
.....

Features
~~~~~~~~

* ``Keep the previous Dag source when a GitDagBundle refresh fails, on Airflow 3.5+ (#74789)``

Bug Fixes
~~~~~~~~~

* ``Fix GitDagBundle source link for SSH repos with .git in the name (#76949)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] Upgrade important CI environment (#76278)``

1.0.1
.....

Bug Fixes
~~~~~~~~~

* ``Back off between GitDagBundle bare clone attempts so a fresh GitHub App token can propagate (#73878)``
* ``Close the ssh askpass helper in GitHook before ssh executes it (#73427)``

Misc
~~~~

* ``Drop support for Python 3.10 (#74157)``

Doc-only
~~~~~~~~

* ``Update provider READMEs for the Python 3.11 baseline (#74158)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Apply ruff Python 3.11 fixes to providers (#74155)``
   * ``[main] Upgrade important CI environment (#73629)``

1.0.0
.....

.. warning::
  Token authentication over ``http(s)`` now hands the credential to git through a credential
  helper configured with ``GIT_CONFIG_COUNT``, which requires git 2.31 or newer. On git 2.31+, a
  token connection also resets any deployment-wide ``credential.helper`` for that host, so a
  deployment previously relying on its global helper switches to the connection's token and can
  start failing auth if that token is stale. On older git the helper is never configured: the
  clone then fails with git's generic ``could not read Username ... terminal prompts disabled``,
  or, where the deployment configures its own credential helper, authenticates with that
  helper's credential instead of the connection's token. Upgrade git on the Dag processor and on
  workers before upgrading this provider, or switch the connection to SSH key authentication.

Breaking changes
~~~~~~~~~~~~~~~~

* ``Prevent cleartext credential storage in Git Dag bundles (#64105)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "[main] Upgrade important CI environment (#73308)" (#73621)``
   * ``[main] Upgrade important CI environment (#73308)``

0.5.0
.....

Features
~~~~~~~~

* ``Add GitHub App authentication for git Dag bundles (#64422)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Sync connection UI metadata in provider.yaml with hook definitions (#72087)``

0.4.3
.....

Bug Fixes
~~~~~~~~~

* ``Fix malformed GitDagBundle error message for missing repository path (#70622)``

Doc-only
~~~~~~~~

* ``Document commit SHA support for GitDagBundle tracking_ref (#69735)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Adopt flit 4 as the provider distribution build backend (#71186)``


0.4.2
.....

Bug Fixes
~~~~~~~~~

* ``Use private key when pulling submodules (#62938)``

Misc
~~~~

* ``Use ValueError for conflicting Git connection key arguments (#70538)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.4.1
.....

Bug Fixes
~~~~~~~~~

* ``Verify SSH host keys by default in the Git provider hook (#69103)``

Misc
~~~~

* ``Correct README.rst common compat version reference inconsistency (#67554)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix inconsistency between generated provider docs and pyproject.toml (#68991)``
   * ``Prepare provider documentation 2026-06-16 (#68642)``
   * ``Prepare provider documentation 2026-06-02 (#67920)``

0.4.0
.....

Features
~~~~~~~~

* ``Add Git Sparse Checkout to Git Dag Bundle (#67047)``
* ``Add BundleVersion dataclass and version_data persistence to DagVersion (#66491)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.3.2
.....

Bug Fixes
~~~~~~~~~

* ``Add skip on git clone when local version matches bundle version (#63814)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add explicit [tool.flit.sdist] sections to flit-based pyproject.tomls (#65861)``
   * ``Add tests for git bundle force-push resilience, error recovery, etc. (#65750)``

0.3.1
.....

Misc
~~~~

* ``Harden GitHook SSH command building and URL construction (#64756)``
* ``Load hook metadata from YAML without importing Hook class (#63826)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.3.0
.....

Features
~~~~~~~~

* ``Add SSH auth parameters to GitHook for bastion hosts, custom ports, and passphrases (#63942)``

Bug Fixes
~~~~~~~~~

* ``Fix shell injection in GitHook SSH passphrase askpass script (#64126)``

Misc
~~~~

* ``Add Python 3.14 Support (#63520)``

Doc-only
~~~~~~~~

* ``Docs: Fix Git connection docs to match actual GitHook parameters (#63265)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add *.iml to .gitignore in all distributions (#63636)``
   * ``Prepare providers release 2026-03-09 (#63198)``
   * ``Add Apache Airflow Provider Registry (#62261)``

0.2.4
.....

Bug Fixes
~~~~~~~~~

* ``Fix GitDagBundle re-cloning on every task when prune_dotgit_folder is True (#61847)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add 'lifecycle' field to provider.yaml schema and all providers per AIP-95 (#62190)``
   * ``[Part 2] Migrate connection UI metadata to YAML for more providers (#62109)``

0.2.3
.....

Bug Fixes
~~~~~~~~~

* ``Fix public repository access in GitDagBundle (#61343)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.2.2
.....

Misc
~~~~

* ``Git provider should require common-compat >=1.12.0 (#60985)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.2.1
.....

Misc
~~~~

* ``New year means updated Copyright notices (#60344)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.2.0
.....

Features
~~~~~~~~

* ``Add submodules to GitDagBundle (#59911)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.1.1
.....

Misc
~~~~

* ``Fix misleading error message when GitHook creation fails (#59084)``
* ``Add backcompat for exceptions in providers (#58727)``

Doc-only
~~~~~~~~

* ``Updates to release process of providers (#58316)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.1.0
.....

Features
~~~~~~~~

* ``Add HTTP URL authentication support to GitHook (#58194)``

Bug Fixes
~~~~~~~~~

* ``Remove '.git' folder from versions in GitDagBundle (#57069)``
* ``Fix Git corruption recovery by moving fetch into retry context (#56913)``

Misc
~~~~

* ``Convert all airflow distributions to be compliant with ASF requirements (#58138)``

Doc-only
~~~~~~~~

* ``Fixing some typos and spelling errors (#57186)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Delete all unnecessary LICENSE Files (#58191)``
   * ``Fix the '__init__.py' for tests (#58211)``
   * ``Enable PT006 rule to 6 files in providers (edge3,git) (#58018)``
   * ``Fix documentation/provider.yaml consistencies (#57283)``

0.0.9
.....

Bug Fixes
~~~~~~~~~

* ``Fix corrupted bare Git repository recovery in DAG bundles (#56206)``

Misc
~~~~

* ``Migrate git provider to ''common.compat'' (#57008)``

Doc-only
~~~~~~~~

* ``Remove placeholder Release Date in changelog and index files (#56056)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.0.8
.....


Bug Fixes
~~~~~~~~~

* ``Fix https access token repo url (#54643)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.0.7
.....


Bug Fixes
~~~~~~~~~

* ``Catch Exception in git hook instantiation (#55079)``
* ``Fix process leaks in 'GitDagBundle' repository management (#54997)``

Doc-only
~~~~~~~~

* ``Add missing changelog provider for Git (#54496)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix git connection test by adding required conn_type field (#54681)``
   * ``Replace API server's direct Connection access workaround in BaseHook (#54083)``
   * ``Switch pre-commit to prek (#54258)``
   * ``Fix Airflow 2 reference in README/index of providers (#55240)``

0.0.6
.....

Misc
~~~~

* ``Refactor bundle view_url to not instantiate bundle on server components (#52876)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.0.5
.....

Bug Fixes
~~~~~~~~~

* ``fix: always create GitHook even when 'repo_url' is provided (#52897)``

Misc
~~~~

* ``Add Python 3.13 support for Airflow. (#46891)``
* ``Remove type ignore across codebase after mypy upgrade (#53243)``
* ``Remove upper-binding for "python-requires" (#52980)``
* ``Temporarily switch to use >=,< pattern instead of '~=' (#52967)``
* ``Moving BaseHook usages to version_compat for git (#52944)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.0.4
.....

Misc
~~~~

* ``Move 'BaseHook' implementation to task SDK (#51873)``
* ``Drop support for Python 3.9 (#52072)``

Doc-only
~~~~~~~~

* ``Minor pre-commit fixes (#51769)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove pytest.mark.db_test: Git (#52035)``
   * ``Introducing fixture to create 'Connections' without DB in provider tests (#51930)``

0.0.3
.....

Bug Fixes
~~~~~~~~~

* ``add user_name to http git (#51256)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare release for providers May 2025 (#50531)``
   * ``Update description of provider.yaml dependencies (#50231)``
   * ``Avoid committing history for providers (#49907)``

0.0.2
.....

Bug Fixes
~~~~~~~~~

* ``Don't log repo_url in git dag bundle (#48909)``
* ``Make git connection optional for git dag bundle (#49270)``
* ``Use 'git_default' if the user defines nothing (#49359)``

Misc
~~~~

* ``Include subdir in Gitbundle view url (#49239)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare docs for Apr 3rd wave of providers (#49338)``
   * ``Update documentation for edge3 and git provider (#49365)``

0.0.1
.....

.. note::
  Provider is still WIP. It can be used with production but we may introduce breaking changes without following semver until version 1.0.0

* ``Initial version of git provider (#47636)``
