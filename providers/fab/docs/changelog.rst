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

``apache-airflow-providers-fab``

Changelog
---------

3.12.2
......

.. note::
    Changing a password with ``PATCH /auth/fab/v1/users/{username}`` now requires ``can edit`` on
    ``Passwords`` in addition to ``can edit`` on ``Users``, the same permission as the Reset Password
    page. ``Admin`` has both by default. Add it to custom roles that change passwords through this
    endpoint.

.. note::
    OAuth logins now require an exact match between the Airflow username and the username
    returned by the provider, including case. If a login fails because the names differ, the
    API server logs both names. Update the Airflow username to match the provider's value.
    LDAP and ``REMOTE_USER`` logins still ignore case.

Bug Fixes
~~~~~~~~~

* ``Require an exact username match for FAB OAuth logins (#79953)``
* ``Only update stored FAB sessions on save (#79815)``
* ``Use the Passwords permission for password changes in FAB users API (#79631)``

Misc
~~~~

* ``Bump @babel/core to 8.1.9 and webpack to 5.114.1 (#79704)``
* ``Bump webpack to 5.114.0 (#79621)``
* ``Bump @babel/core and @babel/eslint-parser to 8.1.8 (#79550)``

Doc-only
~~~~~~~~

* ``Document the permission required to pause asset watchers (#77465)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Use autospec for method mocks in FAB login tests (#80178)``

    This release includes a database migration that removes, from the default roles, permissions the
    provider's role lists no longer include. Run ``airflow db migrate`` after upgrading the provider.
    If you granted one of these permissions to a default role on purpose, check it after the upgrade,
    preferably granting it on a custom role. Custom roles are not changed.

3.12.1
......

Bug Fixes
~~~~~~~~~

* ``Fix DetachedInstanceError in FAB update_user for detached User instances (#78632)``
* ``Delete a user's database sessions however large the session table is (#78269)``
* ``Keep the FAB Security pages in sync with the UI theme (#78983)``

Misc
~~~~

* ``Bump prettier to 3.10.3 (#79364)``
* ``Bump eslint to 10.17.0 (#79192)``
* ``Bump @babel/core and @babel/eslint-parser to 8.1.7 (#79089)``
* ``Declare the 'msgspec' dependency the provider imports directly (#78925)``
* ``Bump @babel/plugin-transform-runtime to 8.1.6 and webpack-cli to 7.3.3 (#78989)``
* ``Bump @babel packages to 8.1.5, prettier to 3.10.2, stylelint to 18.2.0 and webpack-cli to 7.3.2 (#78709)``
* ``Bump @babel/core and @babel/preset-env to 8.1.4 (#78052)``

Doc-only
~~~~~~~~

* ``Test and document the OAuth redirect URI scheme behind a reverse proxy (#70029)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare providers release 2026-12-18 (#79320)``
   * ``Sync pnpm to 10.34.9 everywhere it is pinned (#77219)``
   * ``[main] CI: Upgrade important CI environment (#78151)``

3.12.0
......

.. note::
    This release includes a database migration that adds a ``token_generation`` column to the
    ``ab_user`` table. Run ``airflow db migrate`` after upgrading the provider.

    Changing or resetting a password now ends the API tokens and UI sessions issued before the
    change, and deactivating or deleting a user in the UI, or deleting one through the API, now
    ends their API tokens. API servers cache users for up to ``[fab] cache_ttl`` seconds, so for a
    change made from another process, such as ``airflow users reset-password``,
    ``airflow users delete`` or another API server, the earlier API tokens stop working there once
    its cached user expires.

Features
~~~~~~~~

* ``Invalidate a user's existing API tokens and web sessions when their password changes, using a new 'token_generation' column on the user table (#77138)``
* ``Add 'deserialize_user_async' to 'FabAuthManager' so JWT user lookup no longer blocks the API server event loop (#76748)``

Bug Fixes
~~~~~~~~~

* ``Apply the FAB login rate limit to the API login endpoints (#77931)``
* ``Check permissions in FAB auth manager get_authorized_* methods (#77922)``
* ``Hide the Required Actions menu from FAB users without Task Instance read (#77876)``
* ``End the FAB auth manager session on logout (#77619)``
* ``Reject empty-like passwords in FAB auth manager (#77660)``
* ``Apply the FAB session settings to the Airflow 2 plugins web app when plugins are enabled (#77620)``
* ``Keep FAB public user lookup off the API server event loop (#77599)``
* ``Fix FAB public access in the API server without a Flask app context (#77538)``
* ``Evict FAB cached users when they are deactivated or deleted (#77559)``
* ``Fix FAB public user seeing no Dags with per-Dag permissions (#77311)``
* ``Fix FAB PATCH users rejecting a user's own username (#77234)``

Misc
~~~~

* ``Bump eslint to 10.16.0 in the FAB web UI (#77903)``
* ``Check existing Dag permissions with one query instead of one per permission when syncing Dag permissions (#77673)``
* ``Bump @babel/core to 8.1.3 in the FAB web UI (#77601)``
* ``Bump stylelint to 18.1.0, webpack to 5.113.0 (#77555)``
* ``Override 'iconv-lite' to 0.7.3 in the FAB UI JavaScript dependencies (#77470)``
* ``Bump eslint to 10.15.0 in the FAB web UI (#77251)``

Doc-only
~~~~~~~~

* ``Document the permissions for reading a trigger's logs by trigger id (#76560)``
* ``Require task instance read on the HITL detail read routes (#77794)``
* ``Normalize the license header format in the provider documentation files (#75838)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Test FAB PATCH users against the real database (#77445)``

3.11.1
......

Bug Fixes
~~~~~~~~~

* ``Fix FAB role rename to an existing name returning 200 (#76972)``
* ``Fix FAB userinfo page breaking after viewing a user (#76473)``
* ``Fix FAB user auto-registration failing with a 500 when add_user fails; add_user now returns None instead of raising FabException (#76746)``
* ``Release the scoped session on the handler thread in the FAB FastAPI routes (#76403)``

Misc
~~~~

* ``Bump @babel/core, @babel/eslint-parser and @babel/plugin-transform-runtime to 8.1.2, prettier to 3.10.1 (#77170)``
* ``Bump @babel/core to 8.1.0, eslint to 10.14.0, stylelint to 18.0.0, webpack-cli to 7.3.1, moment-timezone to 0.6.6 (#76764)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.11.0
......

.. note::
    Airflow 3.4.1 gives Dag bundles their own ``Dag Bundles`` resource, which only ``Op`` and
    ``Admin`` get by default, so ``Viewer`` and ``User`` lose the Dag bundle pages and API they
    reached through Dag read access. Upgrade this provider together with Airflow 3.4.1: older
    releases deny the Dag bundle pages and API to every role, including ``Admin``, while still
    showing the Browse menu entry. Custom roles need ``can read`` and ``menu access`` on
    ``Dag Bundles`` added by hand.

    ``POST /auth/token`` and ``POST /auth/token/cli`` now check a username and password only against
    the configured ``AUTH_TYPE``: with ``AUTH_LDAP`` they no longer fall back to database passwords, and
    with other authentication types (OAuth, remote user) they no longer issue tokens for a username and
    password; use that type's own login flow instead. Passwords made only of NUL bytes are rejected.

Features
~~~~~~~~

* ``Give Dag bundles their own read permission, on Airflow 3.4.1+ (#76329)``

Bug Fixes
~~~~~~~~~

* ``Keep the Dag bundles menu entry on Dag access on Airflow 3.4.0 (#76474)``
* ``Use only the configured auth type when creating tokens in the FAB auth manager (#76231)``
* ``Honor next when an authenticated user reaches the FAB login page (#75665)``

Misc
~~~~

* ``Bump @babel/core to 8.0.9 and webpack to 5.112.2 in the FAB UI (#75807)``

Doc-only
~~~~~~~~

* ``Document the permissions for GET /api/v2/triggers (#76260)``
* ``Document the public GET /api/v2/auth/cli/metadata endpoint (#75672)``
* ``Document the permission for GET /api/v2/providers/{provider_name} (#68854)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] Upgrade important CI environment (#76278)``
   * ``[main] Upgrade important CI environment (#75270)``
   * ``Add unit tests for auth manager login datamodels (#72265) (#75544)``
   * ``Remove unused FAB test log assertion helpers (#75876)``

3.10.2
......

Bug Fixes
~~~~~~~~~

* ``Distinguish invalid Dag access control from FAB backend failures (#74788)``
* ``Check all names before airflow roles import writes anything (#74711)``
* ``Keep the /auth mount path when ProxyFix applies X-Forwarded-Prefix (#74603)``
* ``Sync Dag permissions for CustomAuthManager (#74022)``

Misc
~~~~

* ``Bump eslint to 10.13.0 and webpack to 5.112.0 (#75234)``
* ``Support SQLAlchemy 2.1 typing in permission sorting (#75075)``
* ``Bump prettier to 3.9.10 (#74765)``
* ``Bump @babel/core, @babel/eslint-parser and @babel/preset-env to 8.0.7 (#74670)``

Doc-only
~~~~~~~~

* ``Fix missing and incorrect endpoints in the API permission reference (#74871)``
* ``Remove the asset-wide queued event deletion row from the API permission reference (#74839)``
* ``Update remaining FAB Website permissions rows for Airflow 3 (#74653)``
* ``Update FAB Website permissions rows for Airflow 3 views (#74630)``
* ``Fix FAB Website permissions rows for the Grid and Graph views (#74599)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Stop parallel prek hooks racing on __pycache__ cleanup (#73823)``
   * ``Require Python 3.11+ for permission doc generators and fail on parse errors (#74654)``

3.10.1
......

Bug Fixes
~~~~~~~~~

* ``Stop rebuilding the FAB app on every users and roles API call (#73104)``
* ``Set 'SameSite' on the fab auth manager session cookie (#73894)``

Misc
~~~~

* ``Update eslint to 10.12.0 and moment-timezone to 0.6.5 (#74418)``
* ``Drop support for Python 3.10 (#74157)``
* ``Bump stylelint to 17.16.0 (#74252)``
* ``Bump prettier to 3.9.9 (#73857)``

Doc-only
~~~~~~~~

* ``Update provider READMEs for the Python 3.11 baseline (#74158)``
* ``Add an API endpoint and UI tab comparing two stored Dag versions (#73322)``
* ``Use "Airflow versions" in user-facing docs, not "cores" (#74045)``
* ``UI: Add bulk pause, drain and unpause actions to the Dags list (#73055)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Apply ruff Python 3.11 fixes to providers (#74155)``
   * ``[main] Upgrade important CI environment (#73629)``

3.10.0
......

Features
~~~~~~~~

* ``Add Reset Password button to Edit User view (#70243)``
* ``Add REPARSE_ALL permission for reparsing files with no registered Dag (#73274)``
* ``Gate the Dag Bundles menu entry on the FAB DAGs resource so it appears for FAB deployments (#72909)``
* ``Add FAB option to log users out after a maximum session lifetime (#72825)``
* ``Add declarative configuration for FAB custom roles (#72820)``

Bug Fixes
~~~~~~~~~

* ``Keep sync-perm going when a Dag has bad access_control (#71798)``
* ``Fix FAB migration failing on MySQL under the pymysql driver (#73220)``
* ``Fix airflow roles import crash on a role without permissions (#72796)``
* ``Fix FabAuthManager.get_url_login() dropping next_url (#73134)``
* ``Fix FAB FastAPI PATCH users to respect FAB_PASSWORD_HASH_METHOD (#73110)``
* ``Fix invalid command path in permissions-cleanup help examples (#73028)``
* ``Close the session after the FAB permissions collection read (#72950)``

Misc
~~~~

* ``Bump eslint to 10.11.0 (#73630)``
* ``Bump the @babel packages to 8.0.6, prettier to 3.9.8, webpack to 5.111.1, moment to 2.31.0 and moment-timezone to 0.6.4 (#73207, #73467, #73566)``

Doc-only
~~~~~~~~

* ``Document the permissions for the Dag bundle detail and bundle files API endpoints (#73009)``
* ``Render the database ERD as a searchable Mermaid diagram instead of an image (#72006)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "[main] Upgrade important CI environment (#73308)" (#73621)``
   * ``[main] Upgrade important CI environment (#73308)``
   * ``Add TypedDict type hints for AirflowPlugin list fields (#69761)``

3.9.0
.....

Features
~~~~~~~~

* ``Scope asset API responses to the assets a user may read (#72682)``

Bug Fixes
~~~~~~~~~

* ``Fix FAB ignoring create_metadata_engine from local settings (#71674)``
* ``Close database sessions after users and roles collection reads (#72578)``
* ``Validate id_token issuer and audience in the FAB Authentik provider (#72645)``
* ``Invalidate a user's sessions when their password is changed through the API (#72657)``
* ``Compare session and user identifiers consistently when resetting a password (#72198)``
* ``Reject tokens naming a deactivated account in the FAB auth manager (#72199)``
* ``Use secrets for fab users '--use-random-password' generation (#72092)``

Misc
~~~~

* ``Bump FAB UI JavaScript dependencies (#72726)``
* ``Remove unused FAB app-init helpers that could never run (#72610)``
* ``Bump webpack in the FAB UI (#72653)``
* ``Bump webpack in the FAB UI (#72490)``
* ``Pin pnpm version for FAB and Edge3 UI so bumps keep security overrides (#72390)``
* ``Bump FAB UI JavaScript dependencies (#72383)``
* ``Bump eslint from 10.8.1 to 10.9.0 in the FAB UI (#72065)``

Doc-only
~~~~~~~~

* ``Generate fab permission table (#72230)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.8.1
.....

Bug Fixes
~~~~~~~~~

* ``Validate issuer and audience of Azure AD id_tokens in FAB auth manager (#71735)``
* ``Support Azure national clouds in FAB Azure AD id_token validation (#72010)``
* ``Fix Azure AD tenant identifier canonicalization in FAB auth manager (#71920)``
* ``Fix FAB SSO guide's non-working OAuth configuration instructions (#71852)``
* ``Make the FAB roles PATCH endpoint replace permissions, not just add them (#71933)``

Misc
~~~~

* ``Bump eslint to 10.8.1 (#71508)``
* ``Add pnpm overrides after audit review in fab provider (#71448)``
* ``Bump webpack to 5.109.2 and webpack-cli to 7.2.2 (#71005)``

Doc-only
~~~~~~~~

* ``Fix SSO docs pointing at the pre-Airflow 3 OAuth redirect path (#71624)``
* ``Document API token response details (#71583)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] CI: Upgrade important CI environment (#70501)``
   * ``[main] Upgrade important CI environment (#71590)``
   * ``Prepare providers release 2026-08-18 (#71794)``


3.8.0
.....

Features
~~~~~~~~

* ``Gate audit log rows not tied to a Dag on a dedicated AccessView (#70759)``
* ``Add IMPORT_ERRORS_ALL permission for import errors of files with no registered Dag (#69790)``
* ``Add 'get_display_name' to 'BaseUser' interface (#70583)``

Bug Fixes
~~~~~~~~~

* ``Fix asset state store writes forbidden under FAB auth manager (#70478)``
* ``Stop dumping every Dag to stdout when syncing FAB permissions (#70939)``

Misc
~~~~

* ``Bump eslint to 10.8.0 (#70697)``
* ``Bump prettier to 3.9.6, stylelint to 17.14.1, webpack to 5.109.0 (#70604)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.7.3
.....

.. note::
    The Azure AD OAuth provider in the FAB auth manager now verifies the ``id_token``
    signature by default: ``verify_signature`` now defaults to ``True`` (previously
    ``False``), consistent with the Authentik provider. Deployments that intentionally
    relied on skipping signature verification must set ``verify_signature: False``
    explicitly in the Azure provider ``client_kwargs`` to keep the previous behaviour.

Bug Fixes
~~~~~~~~~

* ``Fix AUTH_ROLE_PUBLIC returning 401 in FastAPI API server (#69773)``
* ``Verify Azure AD OAuth id_token signatures by default in FAB auth manager (#69374)``

Misc
~~~~

* ``Bump flask-appbuilder to 5.2.2 in FAB provider (#69730)``

Doc-only
~~~~~~~~

* ``Clarify FAB and Auth documentation regarding external_db_managers (#69929)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix flaky static checks caused by migration-reference hook race (#70170)``
   * ``[main] Upgrade important CI environment (#69694)``
   * ``Bump eslint (#69932)``
   * ``Bump prettier (#69835)``
   * ``Add upgrade-fab-provider skill and FAB contributing doc (#69729)``
   * ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#69664)``
   * ``Bump moment-timezone from 0.6.2 to 0.6.3 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#70308)``


3.7.2
.....

Bug Fixes
~~~~~~~~~

* ``Fix DAG named "DAGs" colliding with the global DAGs permission resource (#69106)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Document each provider's optional extras in its docs index (#69478)``
   * ``Fix inconsistency between generated provider docs and pyproject.toml (#68991)``
   * ``Prepare ad-hoc provider documentation 2026-06-26 (#69022)``
   * ``Prepare ad-hoc provider documentation 2026-06-26``
   * ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#69344)``
   * ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#69210)``
   * ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#69186)``
   * ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#69133)``

3.7.1
.....

.. note::
    The ``get_cli_user`` method added to the FAB auth manager in 3.7.0 has been removed
    together with the revert of the airflowctl CLI client integration in Airflow core.
    If you relied on ``airflowctl`` CLI authentication through the FAB auth manager,
    provide an API token via the ``AIRFLOW_CLI_TOKEN`` environment variable instead.

Misc
~~~~

* ``Revert airflowctl dependency from airflow-core (#68856)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.7.0
.....

Features
~~~~~~~~

* ``Implement 'get_cli_user' in the FAB auth manager so airflowctl CLI commands can authenticate (#68175)``
* ``Add Browse > Deadlines menu item for compatibility with Airflow 3.3.0 (#67586)``

Bug Fixes
~~~~~~~~~

* ``Fix fab deserialize user session leak (#68100)``
* ``Import ldap.filter in security_manager override (#68226)``
* ``Add defensive validation for LDAP search filter configuration (#67630)``

Doc-only
~~~~~~~~

* ``Update FAB auth manager Flask config wording for Airflow 3 (#68162)``
* ``Fix removed webserver command in FAB SSO guide for Airflow 3 (#68166)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#67928)``
   * ``[main] Upgrade important CI environment (#68163)``
   * ``Bump stylelint (#68347)``
   * ``Bump prettier (#68576)``
   * ``Bump eslint (#68681)``
   * ``Load example DAGs from providers via ProvidersManager (continuation of #57320) (#66161)``

3.6.5
.....

Misc
~~~~

* ``Bump the fab-ui-package-updates group across 1 directory with 5 updates (#67733)``
* ``Remove further findings from positional session check (#67712)``
* ``Replace Sphinx Redoc with Swagger API Docs (#67390)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#67512)``
* ``Add prek hook to enforce HTTPException is imported from fastapi (#67367)``
* ``Remove exclusion of yanked version dependencies from providers (#66857)``
* ``Bump eslint (via audit fix) (#67220)``

Doc-only
~~~~~~~~

* ``Auto-sync provider README.rst Requirements with pyproject.toml (#67669)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove findings from positional session check in Core Utils (#67777)``
   * ``[main] CI: Upgrade important CI environment (#67593)``
   * ``[main] CI: Upgrade important CI environment (#67313)``


3.6.4
.....

Bug Fixes
~~~~~~~~~

* ``Fix provider DB upgrades with existing tables (#66883)``
* ``Clean up FK associations before deleting role (#65375) (#66686)``
* ``Fix session cookie serialization when using securecookie backend (#66565)``
* ``Fix escape special characters in LDAP authentication filter (#66417)``

Misc
~~~~

* ``Bump flask-appbuilder to 5.2.1 and mirror new auth event hooks (#66841)``
* ``Bump terser-webpack-plugin (#66834)``
* ``Pin pyjwt>=2.11.0 in FAB provider and stabilise JWT tests under PyJWT 2.12 (#66840)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#66742)``
* ``Bump stylelint (#66528)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#66429)``
* ``Bump stylelint (#67148)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "Remove global variables in airflow.settings (#67070)" (#67099)``
   * ``Remove global variables in airflow.settings (#67070)``
   * ``Enable ruff B008 (function-call-in-default-argument) and fix violations (#66979)``
   * ``[main] CI: Upgrade important CI environment (#66843)``

3.6.3
.....

Bug Fixes
~~~~~~~~~

* ``Fix NPM security vulnerabilities in fab provider (#66031)``
* ``Fix FAB password hashing to respect FAB_PASSWORD_HASH_METHOD config (#65735)``
* ``Fix fab mysql migration error caused by pre defiend fk name in orm create (#65831)``
* ``Fix '/auth/token' 500 when FAB auth manager is recreated (#65710)``
* ``Honor AUTH_ROLE_PUBLIC in FastAPI API server (#65685)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] CI: Upgrade important CI environment (#66068)``
   * ``Bump stylelint (#66224)``
   * ``Bump moment-timezone from 0.6.1 to 0.6.2 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#66166)``
   * ``Bump terser-webpack-plugin (#66033)``
   * ``Bump stylelint (#65979)``
   * ``Dispose flask_sqlalchemy + airflow ORM engines in fab test fixtures (#65941)``
   * ``[main] CI: Upgrade important CI environment (#65933)``
   * ``Revert "Remove global variables in airflow.settings (#61917)" (#65718)``
   * ``Remove global variables in airflow.settings (#61917)``
   * ``Providers wave 2026-04-21 (#65614)``
   * ``Providers wave 2026-04-21``

3.6.2
.....

Bug Fixes
~~~~~~~~~

* ``Fix SQLite migration 02ca36b0235b to use naming_convention for batch_alter_table (#65540)``
* ``Invalidate cached user permissions after LDAP role sync to prevent intermittent 403 errors (#64539)``
* ``Lazily initialize flask_app in FastAPI routes (#64908)``
* ``Fix duplicate Date headers in Flask WSGI responses (#64726)``

Misc
~~~~

* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#65567)``
* ``Bump stylelint (#65380)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#65234)``
* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#65145)``
* ``Bump eslint (#65681)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``[main] CI: Upgrade important CI environment (#65521)``
   * ``Isolate non-provider mypy hooks per distribution with dedicated .build/ venvs (#65492)``

3.6.1
.....

Bug Fixes
~~~~~~~~~

* ``Add authlib as optional oauth extra in fab provider (#64457)``
* ``Prevent AppBuilder re-initialization race in FastAPI login (#64151) (#64418)``

Misc
~~~~

* ``Remove dependabot alarms in fab provider npm dependencies (#64789)``
* ``Add 4-day cooldown for pnpm dependency resolution (#64337)``
* ``Fix dependabot alarms in FAB provider (#64369)``
* ``Fix NPM security issues in FAB provider (#64308)``
* ``chore(deps-dev): bump eslint (#64171)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``CI: Upgrade important CI environment (#64451)``
   * ``Compat sdk conf follow-up: Celery, Common AI, FAB, Edge3 (#64292)``
   * ``[main] Upgrade important CI environment (#64239)``
   * ``Add 4-day cooldown for uv dependency resolution (#64249)``

3.6.0
.....

Features
~~~~~~~~

* ``Add order_by parameter to GET /permissions for pagination consistency (#63418)``

Bug Fixes
~~~~~~~~~

* ``Fix 403 from roles endpoint despite admin rights (#64097)``
* ``Fix dependabot alarms for Flatted in Fab (#63956)``
* ``Fix race condition in FabAuthManager when workers concurrently create permissions, roles, and resources (#63842)``
* ``Pass role name string to delete_role instead of Role object (#63337)``
* ``Recover from first idle MySQL disconnect in token auth (#62919)``

Misc
~~~~

* ``Add Python 3.14 Support (#63520)``
* ``Fix mypy errors in kubernetes, fab, google, and amazon providers (#63947)``
* ``Remove various upper version bounds in the FAB provider (#63868)``
* ``Bump webpack-cli (#63892)``
* ``Add marshmallow to fab provider dependencies (#63896)``
* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#63743)``
* ``Re-introducing '--use-migration-files' and fix inconsistences between ORM/migration files (#62234)``
* ``Fix dependabot warning regarding flatten lib - providers (#63586)``
* ``Bump eslint (#63361)``
* ``Bump babel-loader (#63283)``
* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#64111)``
* ``UpdateConfImports (#64165)``

Doc-only
~~~~~~~~

* ``Generate ERD diagrams at doc build time instead of committing them (#63402)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add *.iml to .gitignore in all distributions (#63636)``

3.5.0
.....

Features
~~~~~~~~

* ``Replace connexion with FastAPI for FAB provider (#62664)``

Bug Fixes
~~~~~~~~~

* ``Add missing HTTP timeout to FAB JWKS fetching (#63058)``
* ``Fix race condition in auth manager initialization (#62431)``
* ``Fix/FabAuthManager race condition on startup with multiple workers (#62737)``
* ``Scope session token in cookie to base_url (#62771)``

Misc
~~~~

* ``Remove dependency limitations related to FAB's py3.13 incompatibility (#62924)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``chore(deps-dev): bump the fab-ui-package-updates group across 1 directory with 3 updates (#63067)``
   * ``chore(deps-dev): bump copy-webpack-plugin (#63004)``
   * ``Upgrade 'sgvo' (#62941)``
   * ``chore(deps-dev): bump the fab-ui-package-updates group across 1 directory with 3 updates (#62719)``
   * ``Update dependencies for TS code in Fab Provider (#62679)``
   * ``CI: Upgrade important CI environment (#62610)``
   * ``Fix all build-system/requires including transitive dependencies (#62570)``

3.4.0
.....

Features
~~~~~~~~

* ``Auto-discover DB managers from provider.yaml (#62308)``
* ``Feature/enable dynamic build of fab UI assets (#61959)``
* ``feat(fab): Add configurable role key for Azure OAuth groups (#61585)``

Bug Fixes
~~~~~~~~~

* ``providers-fab: Handle database errors in cleanup_session_middleware Session.remove() (#62336)``
* ``Fix 500 Error in FAB API Users endpoint by allowing naive datetimes i… (#62327)``
* ``fix(providers/fab): restore OAuth callback route exposure (#62151)``
* ``fix: fab deserialize issue (#62153)``
* ``Fix FAB auth_manager load_user causing PendingRollbackError and Inter… (#61943)``
* ``fix(api): unify get_permissions pagination with other list endpoints (#61726)``

Misc
~~~~

* ``chore(deps-dev): bump eslint (#62418)``
* ``Remove unused dependencies from FAB provider (#62382)``
* ``Bump css-loader (#62235)``
* ``fab: centralize FastAPI auth manager routing (#61647)``
* ``Change FAB asset compilation from yarn to pnpm (#61958)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#62039)``
* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#61779)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "Fix race condition in auth manager initialization (#62214)" (#62404)``
   * ``Fix race condition in auth manager initialization (#62214)``
   * ``Add comment to remove 'get_db_manager' method from FAB provider (#62361)``
   * ``Add 'lifecycle' field to provider.yaml schema and all providers per AIP-95 (#62190)``
   * ``Remove duplicated import in roles.py (#61896)``
   * ``YAML first discovery for connection form metadata (#60410)``

3.3.0
.....

Features
~~~~~~~~

* ``Support string update_mask in FABAuthManagerRoles.patch_role (#61507)``

Bug Fixes
~~~~~~~~~

* ``Add session cleanup middleware to FAB FastAPI app (#61480)``
* ``Prevent 500 error when JWT user is missing in FabAuthManager (#61517)``
* ``Add session rollback in FAB find_user to clear invalid transactions (#61374)``
* ``Use correct PUT permission for /roles/{name} endpoint (#61462)``
* ``Fix OAuth session race condition causing false 401 errors during login (#61287)``

Misc
~~~~

* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#61500)``
* ``Deprecate 'is_authorized_backfill' in FAB auth manager (#61402)``
* ``Upgrade fastapi and conform openapi schema changes (#61476)``
* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#61404)``
* ``Migrate Flask based role_and_permission_endpoint APIs to Fastapi (#60977)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#61134)``

Doc-only
~~~~~~~~

* ``Remove duplicate task failure permission entry (#61215)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.2.0
.....

Features
~~~~~~~~

* ``Cache user object fetched per request in FAB auth manager for improved performance. (#60274)``

Bug Fixes
~~~~~~~~~

* ``(bugfix): Add dark theme support for FAB Security pages (#60908)``
* ``fix(fab): Align ORM column sizes with migration definitions (#60869)``

Misc
~~~~

* ``Migrate Flask based user APIs to Fastapi (#60973)``
* ``Improve typing in Fab (#61001)``
* ``Bump lodash from 4.17.21 to 4.17.23 in /providers/fab/src/airflow/providers/fab/www (#60911)``
* ``Bump mini-css-extract-plugin from 2.9.4 to 2.10.0 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#60831)``
* ``Remove non-logic redundant selection and query in FAB (#60807)``
* ``Bump the fab-ui-package-updates group across 1 directory with 5 updates (#60791)``
* ``Migrate FAB POST /users to FastAPI (#60523)``

Doc-only
~~~~~~~~

* ``Add Azure AD OAuth webserver authentication example with role mapping (#60756)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.1.2
.....

Bug Fixes
~~~~~~~~~

* ``Fab Auth Manager add xcom missing perms (#60315)``
* ``Fix typos in CLI commands (#60227)``
* ``Hide Groups field from User edit form in FAB Auth Manager (#60019)``
* ``Fix user creation in FAB fails when no role specified (#60015)``

Misc
~~~~

* ``Change starlette import to fastapi (#60382)``
* ``New year means updated Copyright notices (#60344)``
* ``rename names of data models related to roles for consistency across requests and responses (#60312)``
* ``Introduce a "cli" section in provider metadata (#59805)``
* ``Move over plugins_manager to a shared library (#59956)``
* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#59717)``
* ``Make FAB AirflowAppBuilder use scoped_session (#59953)``
* ``Upgrade SQLAlchemy (SQLA) to 2.0 (#59218)``

Doc-only
~~~~~~~~

* ``Clarify note re: webserver_config.py deprecation (#59529)``
* ``#59475 (docs): added few clarification docs for OAuth Authentication type (#60109)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.1.1
.....

Misc
~~~~

* ``Remove global from plugins_manager (#59851)``
* ``Replace imports from airflow.security.permissions module in fab provider due to future deprecation of the module. (#59755)``
* ``Split SerializedBaseOperator from serde logic (#59627)``
* ``Adaptions for custom auth manager example in documentation (#59355)``
* ``Pnpm upgrade to 10.x and prevent script execution (#59466)``
* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#59242)``

Doc-only
~~~~~~~~

* ``Add hints for claim validation to auth manager documentation (#59320)``
* ``Fix release process issues after going through 2025-12-09 release (#59261)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.1.0
.....

Features
~~~~~~~~

* ``Create 'create_token' method in FAB auth manager (#59245)``

Bug Fixes
~~~~~~~~~

* ``Permit 'airflow db migrate -r' with an empty database (#59205)``

Misc
~~~~

* ``Add backcompat for exceptions in providers (#58727)``
* ``Remove global statement from Fab provider (#59018)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#58954)``
* ``Bump minimum prek version to 0.2.0 (#58952)``
* ``Use 'HTTP_422_UNPROCESSABLE_CONTENT' instead of 'HTTP_422_UNPROCESSABLE_ENTITY' (#58828)``

Doc-only
~~~~~~~~

* ``docs: adjust misleading docs (#59228)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):


3.0.3
.....

Misc
~~~~

* ``Bump stylelint from 16.25.0 to 16.26.0 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#58678)``
* ``Remove deprecation warning in Fab provider (#58686)``
* ``Fix mypy errors in providers (#58644)``
* ``Bump webpack from 5.102.1 to 5.103.0 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#58634)``
* ``Upgrade js-yaml to 4.1.1 in FAB (#58501)``
* ``Migrate FAB PATCH /roles/{name} to FastAPI (#58023)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Updates to release process of providers (#58316)``

3.0.2
.....

Bug Fixes
~~~~~~~~~

* ``Fix duplicated SQLAlchemy sessions caused transactions fail to close (#58196)``
* ``Fix logout in Fab and Keycloak auth managers (#57992)``
* ``Fix double redirection while authenticating in Fab auth manager (#57993)``
* ``Fix remote user authentication in Fab auth manager (#57775)``
* ``Fix Fab auth manager with 'securecookie' as session backend (#57578)``

Misc
~~~~

* ``Convert all airflow distributions to be compliant with ASF requirements (#58138)``
* ``Migrate FAB GET /roles/{name} to FastAPI (#58009)``
* ``Migrate FAB DELETE /roles to FastAPI (#57780)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#57760)``
* ``Migrate FAB GET /roles to FastAPI (#57411)``
* ``Synchronize boto3 and sqlalchemy dependency lower-binds (#57385)``
* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#57160)``
* ``Migrate FAB POST /roles to FastAPI (#57199)``
* ``Upgrade 'flask-appbuilder' to 5.0.1 (#57170)``
* ``refactor: migrate models to use mapped_column for SQLAlchemy 2.0 compatibility (#56827)``

Doc-only
~~~~~~~~

* ``Fixing some typos and spelling errors (#57186)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Delete all unnecessary LICENSE Files (#58191)``
   * ``Enable pt006 rule and fix new generate errors (#58238)``
   * ``Enable ruff PLW2101,PLW2901,PLW3301 rule (#57700)``
   * ``Revert "Fix duplicated SQLAlchemy sessions caused transactions fail to close (#57815)" (#58097)``
   * ``Fix duplicated SQLAlchemy sessions caused transactions fail to close (#57815)``
   * ``Synchronize default versions in all split .pre-commit-config.yaml (#57851)``
   * ``Fix mypy static errors in fab provider (#57761)``
   * ``Fix mypy static errors in main (#57755)``
   * ``Fix mypy type errors in providers/standard/ in external_task.py for SQLAlchemy 2 migration (#57369)``
   * ``Enable ruff PLW1641 rule (#57679)``
   * ``Extract prek hooks for FAB provider (#57181)``

3.0.1
.....

Bug Fixes
~~~~~~~~~

* ``Update authentication to handle JWT token in backend (#56633)``
* ``Add Werkzeug version check (#56398)``

Misc
~~~~

* ``SQLA2/FAB: fix some type hints (#56928)``
* ``FAB: reuse ORM type hints from common-compat (#56903)``
* ``Bump eslint from 9.37.0 to 9.38.0 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#56847)``
* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#56436)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

3.0.0
.....

Breaking changes
~~~~~~~~~~~~~~~~

Migrated to Flask-appbuilder 5 which removed the authentication type ``AUTH_OID``.
Using the authentication type ``AUTH_OID`` in fab provider is no longer possible.
Applications using ``AUTH_TYPE = AUTH_OID`` must migrate to ``AUTH_OAUTH``.

* ``Upgrade flask-appbuilder to version 5 (#50960)``

Features
~~~~~~~~

* ``Support nested groups resolution for LDAP authentication in Fab auth manager``

Bug Fixes
~~~~~~~~~

* ``Add 'if_not_exists=True' to FAB migration (#56100)``
* ``Add if_not_exists to index creation in migrations (#56328)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Fix static check error resulting from not rebased change in FAB5 (#56178)``
   * ``Remove placeholder Release Date in changelog and index files (#56056)``
   * ``Prepare fab and amazon providers to release (September 2025) (#56241)``

2.4.4
.....

Bug Fixes
~~~~~~~~~

* ``Override 'get_authorized_connections', 'get_authorized_pools' and 'get_authorized_variables' in Fab auth manager (#55682)``

Misc
~~~~

* ``Bump eslint from 9.35.0 to 9.36.0 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#55895)``
* ``Move DagBag to airflow/dag_processing (#55139)``

Doc-only
~~~~~~~~

* ``Add SSO integration guide for Apache Airflow (#55281)``
* ``Remove useless Airflow version compatibility checks (#55852)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

2.4.3
.....


Bug Fixes
~~~~~~~~~

* ``Fix: Clean up FAB permissions when deleting DAGs (#54528)``

Misc
~~~~

* ``Bump stylelint from 16.23.1 to 16.24.0 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#55382)``
* ``Remove SDK dependency from SerializedDAG (#55538)``
* ``Set flask_limiter>3,<4,!=3.13 (#55592)``
* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#55302)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

2.4.2
.....


Bug Fixes
~~~~~~~~~

* ``Remove query obj from providers fab (#53953)``
* ``fix: Add cookies options into FAB provider.yaml (#54995)``
* ``To fix Fab auth manager returns get_id of integer type where str is expected  (#54384)``
* ``Potential fix for code scanning alert no. 519: Clear-text logging of sensitive information (#54742)``
* ``Create FAB's user/role tables on migration, not only on initdb (#54227)``

Misc
~~~~

* ``Bump the fab-ui-package-updates group across 1 directory with 8 updates (#54517)``
* ``Move DagBag to SDK and make it return SDK DAG objects (#53918)``
* ``Update 'is_authorized_dag' method in 'FabAuthManager' (#54926)``

Doc-only
~~~~~~~~

* ``Make term Dag consistent in providers docs (#55101)``
* ``Fix Airflow 2 reference in README/index of providers (#55240)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove airflow.models.DAG (#54383)``
   * ``Move secrets_masker over to airflow_shared distribution (#54449)``
   * ``Switch pre-commit to prek (#54258)``
   * ``make bundle_name not nullable (#47592)``

2.4.1
.....

Bug Fixes
~~~~~~~~~

* ``Fix 'get_authorized_dag_ids' in 'FabAuthManager' (#54276)``
* ``Allow downgrading to 2.11 from 3.x (#54371)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Revert "Allow downgrading to 2.11 from 3.x (#54231)" (#54367)``
   * ``Allow downgrading to 2.11 from 3.x (#54231)``

2.4.0
.....

Features
~~~~~~~~

* ``Create HITL specific permission for core-API (#54043)``

Bug Fixes
~~~~~~~~~

* ``fix: Add FAB configs for cookie security (#53542)``
* ``Fig 'Config' menu item missing in 'FabAuthManager' (#53944)``

Misc
~~~~

* ``Bump the fab-ui-package-updates group across 1 directory with 3 updates (#53941)``
* ``Add UI for human in the loop operators (#53035)``
* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#53503)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

2.3.1
.....

Bug Fixes
~~~~~~~~~

* ``Remove 'MENU' from 'ResourceMethod' in auth manager (#52731)``

Misc
~~~~

* ``Fix FAB provider in unreachable code (#53436)``
* ``Add Python 3.13 support for Airflow. (#46891)``
* ``Cleanup mypy ignore for fab provider in init_jinja_globals (#53328)``
* ``Remove type ignore across codebase after mypy upgrade (#53243)``
* ``Remove upper-binding for "python-requires" (#52980)``
* ``Remove unused batch methods from auth manager (#52883)``
* ``Temporarily switch to use >=,< pattern instead of '~=' (#52967)``
* ``Bump the fab-ui-package-updates group across 1 directory with 7 updates (#52807)``

Doc-only
~~~~~~~~

* ``Remove extra slash from endpoint URL (#53755)``
* ``Fix spelling of GitHub brand name (#53735)``
* ``Clarify FAB auth provider versioning and webserver_config.py deprecation for Airflow 3.x (#53606)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Cleanup mypy ignore in fab provider where possible (#53282)``

2.3.0
.....

Features
~~~~~~~~

* ``[AIP-68] Support pluginv2 views (#52582)``

Bug Fixes
~~~~~~~~~

* ``Set prefix to generate correctly the FAB Auth Manager API ref (#52329)``
* ``Fix airflow pin for fab provider (#52351)``
* ``Sanitize Username (#52419)``

Misc
~~~~

* ``Drop support for Python 3.9 (#52072)``
* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#52108)``

Doc-only
~~~~~~~~

* ``Enable LDAP users to generate an Airflow token with 'FabAuthManager' (#52295)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``remove pytest db_test marker where unnecessary (#52171)``

2.2.1
.....

Bug Fixes
~~~~~~~~~

* ``Fix: allow users with specific DAG permissions to access DAGs when no specific DAG is requested (#51462)``
* ``Fix fab asset compilation hashing script (#51446)``
* ``Fix default setting for hash algorithm for FAB password hash (#51858)``

Misc
~~~~

* ``Add back security api in FAB auth manager (#51578)``
* ``Bump @babel/eslint-parser from 7.27.1 to 7.27.5 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#51375)``

Doc-only
~~~~~~~~

* ``Fix docstring in 'FabAuthManager' (#51892)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare release for June 2025 provider wave (#51724)``

2.2.0
.....

Features
~~~~~~~~

* ``Add 'airflow db-manager' CLI for managing external databases (#50657)``
* ``Add support for unknown OIDC providers (#50921)``
* ``Move enable_swagger_ui config to api (#50896)``
* ``Move secret_key config to api section (#50839)``
* ``Move webserver config to fab provider (#50774)``
* ``Move webserver config options to api (#50693)``

Misc
~~~~

* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#51312)``
* ``Remove unused entries from 'DagAccessEntity' (#51174)``
* ``Bump moment-timezone from 0.5.48 to 0.6.0 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#51087)``
* ``Bump webpack from 5.99.8 to 5.99.9 in /providers/fab/src/airflow/providers/fab/www in the fab-ui-package-updates group across 1 directory (#50847)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#50783)``
* ``Change v1 to v2 in generated OpenAPI schema files (#50705)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Compile FAB assets (#51113)``
   * ``Stabilize FAB asset compilation (#50829)``
   * ``Fixing fab assets generation (#50664)``

2.1.0
.....

Features
~~~~~~~~

* ``Add back ProxyFix Middleware for flask app builder (#49942)``
* ``Move access_denied_message webserver config to fab (#50208)``
* ``Move webserver expose_hostname config to fab (#50269)``

Misc
~~~~

* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#50312)``
* ``Bump the fab-ui-package-updates group across 1 directory with 4 updates (#50035)``
* ``Upgrade 'flask-appbuilder' to 4.6.3 in FAB provider (#50513)``

Doc-only
~~~~~~~~

* ``docs: Update oauth keycloak example with new security manager (#50284)``
* ``docs: conditionally render section‐move links in sections‐and‐options include (#50582)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Update description of provider.yaml dependencies (#50231)``
   * ``Avoid committing history for providers (#49907)``
   * ``Fix main - Generate FAB assets (#50546)``
   * ``Fix Fab docs (#50594)``

2.0.2
.....

Bug Fixes
~~~~~~~~~

* ``Add read config permission to viewer role in 'FabAuthManager' (#49581)``
* ``Fix infinite redirect in FAB AuthManager caused by mistakenly setting token cookie as secure (#49724)``

Misc
~~~~

* ``Remove some lingering subdag references (#49663)``
* ``Bump stylelint (#49638)``
* ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#49511)``
* ``Remove old dynamic attr accessing re dag resource in FAB provider (#49669)``

Doc-only
~~~~~~~~

* ``Adding flask app configuration docs to FAB provider (#49492)``
* ``Add note in FAB migration doc (#49423)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``capitalize the term airflow (#49450)``
   * ``Bump the fab-ui-package-updates group across 1 directory with 2 updates (#49792)``
   * ``Prepare docs for Apr ad hoc release of fab and common.compat providers (#49690)``

2.0.1
.....

Bug Fixes
~~~~~~~~~

* ``Fix fab auth manager login (#49292)``

Misc
~~~~
* ``Bump eslint-config-prettier (#49077)``
* ``remove superfluous else block (#49199)``
* ``Change default page_size from 100 to 50 (#49243)``
* ``Make sure all openapi schemes have distinct names (#49290)``
* ``Remove 'STATE_COLORS' from Airflow Local Setting (#49228)``
* ``AIP-38: remove 'default_ui_timezone' (#49176)``
* ``Remove FAB entry from 'NOTICE' (#49063)``
* ``refactor: remove 'navbar_logo_text_color' (#49161)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Use contextlib.suppress(exception) instead of try-except-pass and add SIM105 ruff rule (#49251)``
   * ``Add possibility to have extra project metadata in providers (#49306)``
   * ``Quickly bumpv FAB version to 2.0.1 (#49308)``
   * ``Update FAB changelog (#49069)``

2.0.0
.....

Breaking changes
~~~~~~~~~~~~~~~~

.. warning::
  The new version of the Fab provider is only compatible with Airflow 3.
  It is impossible to use ``apache-airflow-providers-fab`` >= 2.0 with Airflow 2.X.
  If you use Airflow 2.X, please use ``apache-airflow-providers-fab`` 1.X.

.. warning::
  All deprecated classes, parameters and features have been removed from the Fab provider package.
  The following breaking changes were introduced:

* Removed ``is_authorized_dataset`` method from ``FabAuthManager``. Use ``is_authorized_asset`` instead
* Removed the authentication type ``AUTH_OID``
* Removed ``get_readable_dags`` method from the security manager override
* Removed ``get_editable_dags`` method from the security manager override
* Removed ``get_accessible_dags`` method from the security manager override
* Removed ``get_accessible_dag_ids`` method from the security manager override
* Removed ``prefixed_dag_id`` method from the security manager override
* Removed ``init_role`` method from the security manager override

* ``Prepare FAB provider to set next version as major version (#43939)``
* ``Remove deprecations from fab provider (#44198)``
* ``Rename 'get_permitted_dag_ids' and 'filter_permitted_dag_ids' to 'get_authorized_dag_ids' and 'filter_authorized_dag_ids' (#47640)``
* ``Set simple auth manager as default (#47691)``

Features
~~~~~~~~

* ``Set up JWT token authentication in Fast APIs (#42634)``
* ``AIP-79 Support Airflow 2.x plugins in fast api. Embed a minimal version of the Flask application in fastapi application (#44464)``
* ``AIP 84 - Add auth for asset alias (#47241)``
* ``AIP-81 | AIP-84 | Include Token Generation Endpoints in FAB (#47043)``
* ``AIP-84 Add Auth for DAG Versioning (#47553)``
* ``AIP-84 Add Auth for backfill (#47482)``

Misc
~~~~

* ``Expose security views in Flask application in FAB provider (#46203)``
* ``Fix and simplify 'get_permitted_dag_ids' in auth manager (#47458)``
* ``Get rid of google-re2 as dependency (#47493)``
* ``Introduce 'filter_authorized_menu_items' to filter menu items based on permissions (#47681)``
* ``Remove links to x/twitter.com (#47801)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prevent __init__.py in providers from being modified (#44713)``
   * ``Use Python 3.9 as target version for Ruff & Black rules (#44298)``
   * ``Prepare docs for Mar 2nd wave of providers (#48383)``
   * ``Prepare docs for Nov 1st wave of providers Dec 2024 (#45042)``
   * ``Prepare documentation for FAB 2.0.0rc2 release (#48745)``
   * ``Remove dev0 suffix from Airflow version (#48934)``
   * ``Improve documentation building iteration (#48760)``
   * ``Prepare docs for Apr 1st wave of providers (#48828)``
   * ``Fix default base value (#49013)``
   * ``(Re)move old dependencies from the old FAB UI (#48007)``
   * ``AIP-38 Fix safari login loop in dev mode (#47859)``
   * ``AIP-38 Move token handling to axios interceptor (#47562)``
   * ``AIP-72: Handle Custom XCom Backend on Task SDK (#47339)``
   * ``AIP-79 Generate assets for Flask application in FAB provider (#44744) (#45060)``
   * ``AIP-81: Flatten core CLI commands (#48224)``
   * ``AIP-83 amendment: Add logic for generating run_id when logical date is None. (#46616)``
   * ``Add 'get_additional_menu_items' in auth manager interface to extend the menu (#47468)``
   * ``Add 'logout' method in auth manager interface (#47573)``
   * ``Add authentication section in FAB auth manager API documentation (#48455)``
   * ``Add back 'get_url_logout' in auth managers but make it optional (#47729)``
   * ``Add legacy namespace packages to airflow.providers (#47064)``
   * ``Add missing methods in fab provider's AirflowAppBuilder class (#45611)``
   * ``Add option in auth manager interface to define FastAPI api (#45009)``
   * ``Add option in auth managers to specify DB manager (#48196)``
   * ``Add run_after column to DagRun model (#45732)``
   * ``Add some typing and require kwargs for auth manager (#47455)``
   * ``Avoid imports from "providers" (#46801)``
   * ``Bump dompurify in /providers/fab/src/airflow/providers/fab/www (#46798)``
   * ``Bump eslint in /providers/fab/src/airflow/providers/fab/www (#48143)``
   * ``Bump eslint-config-prettier (#48206)``
   * ``Bump serialize-javascript, copy-webpack-plugin and terser-webpack-plugin (#46698)``
   * ``Bump the fab-ui-package-updates group across 1 directory with 21 updates (#48414)``
   * ``Bump various providers in preparation for Airflow 3.0.0b4 (#48013)``
   * ``Call 'init' from auth managers only once (#47869)``
   * ``Clean Leftovers of RemovedInAirflow3Warning (#47264)``
   * ``Clean up simple auth and fab provider package json files (#47516)``
   * ``Cleanup leftovers from api connexion (#47490)``
   * ``Convert exceptions raised in Flask application to fastapi exceptions (#45625)``
   * ``Cookies in non TLS mode (#48453)``
   * ``Disable Flask-SQLAlchemy modification tracking in FAB provider (#46249)``
   * ``Do not use FAB auth manager methods in views (#47747)``
   * ``Do not use core Airflow Flask related resources in FAB provider (#45441)``
   * ``Do not use core Airflow Flask related resources in FAB provider (package 'api_connexion') (#45473)``
   * ``Do not use core Airflow Flask related resources in FAB provider (package 'security') (#45471)``
   * ``FAB login. Fix asset URLs and missing alert (#47586)``
   * ``Fix 'conf.get_boolean("api", "ssl_cert")' (#48465)``
   * ``Fix 'get_menu_items' in FAB auth manager (#47688)``
   * ``Fix 'sync-perm' CLI command (#47626)``
   * ``Fix FAB static asset (#46727)``
   * ``Fix new UI when running outside of breeze (#46991)``
   * ``Fix section for base_url in FAB auth manager (#47173)``
   * ``Handle user deletion while being logged in in FAB auth manager (#48754)``
   * ``Implement 'simple_auth_manager_all_admins' in simple auth manager with new auth flow (#47514)``
   * ``Improve documentation for updating provider dependencies (#47203)``
   * ``Make FAB auth manager login process compatible with Airflow 3 UI (#45765)``
   * ``Make parameter 'user' mandatory for all methods in the auth manager interface (#45986)``
   * ``Marking fab and common messaging as not ready (#47581)``
   * ``Move "create db from orm" to be a public method in db manager interface (#48000)``
   * ``Move 'airflow.www.auth' to 'airflow.providers.fab.www.auth' (#47307)``
   * ``Move 'airflow/api_fastapi/auth/managers/utils/fab' to FAB provider (#47571)``
   * ``Move 'fastapi-api' command to 'api-server' (#47076)``
   * ``Move FAB session table creation to FAB provider (#47969)``
   * ``Move Literal alias into TYPE_CHECKING block (#45345)``
   * ``Move airflow sources to airflow-core package (#47798)``
   * ``Move api-server to port 8080 (#47310)``
   * ``Move fab provider to new structure (#46144)``
   * ``Move flask-based tests of providers manager to FAB provider tests (#48113)``
   * ``Move provider_tests to unit folder in provider tests (#46800)``
   * ``Move tests_common package to devel-common project (#47281)``
   * ``Moving EmptyOperator to standard provider (#46231)``
   * ``Prepare fab ad-hoc release December 2024 (#45218)``
   * ``Add AWS SageMaker Unified Studio Workflow Operator (#45726)``
   * ``Re-work JWT Validation and Generation to use public/private key and official claims (#46981)``
   * ``Rebuild FAB assets (#48116)``
   * ``Relocate airflow.auth to airflow.api_fastapi.auth (#47492)``
   * ``Remove '/webapp' prefix from new UI (#47041)``
   * ``Remove 'airflow.www' module (#47318)``
   * ``Remove 'api_connexion' (#47171)``
   * ``Remove 'is_in_fab' in FAB auth manager (#47465)``
   * ``Remove auth backends from core Airflow (#47399)``
   * ``Remove extra whitespace in provider readme template (#46975)``
   * ``Remove old UI and webserver (#46942)``
   * ``Remove old provider references and replace "new" with just providers (#46810)``
   * ``Remove references of "airflow.www" in FAB provider (#46914)``
   * ``Remove unused code in Fab provider (#47510)``
   * ``Remove unused methods from auth managers (#47316)``
   * ``Remove unused webserver configs (#48066)``
   * ``Removed the unused provider's distribution (#46608)``
   * ``Set JWT token to localStorage from cookies (#47432)``
   * ``Simplify tooling by switching completely to uv (#48223)``
   * ``Stop reserializing DAGs during db migration (#45362)``
   * ``Update FAB auth manager 'get_url_login' method to handle AF2 and AF3 (#46527)``
   * ``Update FAB provider documentation (#48247)``
   * ``Update create token apis in simple auth manager (#48498)``
   * ``Update docstring for users param in auth managers (#47334)``
   * ``Update fast-api generated code after Pydantic upgrade (#48484)``
   * ``Update simple auth manager documentation to include token API (#48454)``
   * ``Upgrade 'copy-webpack-plugin' to latest version in FAB provider (#48399)``
   * ``Upgrade flit to 3.11.0 (#46938)``
   * ``Upgrade providers flit build requirements to 3.12.0 (#48362)``
   * ``Upgrade ruff to latest version (#48553)``
   * ``Upgrade to FAB 4.5.3 (#45874)``
   * ``Use SimpleAuthManager for standalone (#48036)``
   * ``Use a single http tag to report the server's location to front end, not two (#47572)``
   * ``Use different default algorithms for different werkzeug versions (#46384)``
   * ``feat(AIP-84): add auth to /ui/backfills (#47657)``
   * ``forward port fab 1.5.2 to main branch (#45377)``
   * ``move standard, alibaba and common.sql provider to the new structure (#45964)``
   * Removed ``oauth_whitelists`` property from the security manager override. Use ``oauth_allow_list`` instead
   * ``AIP-81 Move CLI Commands to directories according to Hybrid, Local and Remote (#44538)``


1.5.3
.....

Bug Fixes
~~~~~~~~~

* ``[providers-fab/v1-5] Use different default algorithms for different werkzeug versions (#46384) (#46392)``

Misc
~~~~

* ``[providers-fab/v1-5] Upgrade to FAB 4.5.3 (#45874) (#45918)``


1.5.2
.....

Misc
~~~~

* ``Correctly import isabs from os.path (#45178)``
* ``Invalidate user session on password reset (#45139)``

1.5.1
.....

Bug Fixes
~~~~~~~~~

* ``fab_auth_manager: allow get_user method to return the user authenticated via Kerberos (#43662)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Expand and improve the kerberos api authentication documentation (#43682)``

1.5.0
.....

Features
~~~~~~~~

* ``feat(providers/fab): Use asset in common provider (#43112)``

Bug Fixes
~~~~~~~~~

* ``fix revoke Dag stale permission on airflow < 2.10 (#42844)``
* ``fix(providers/fab): alias is_authorized_dataset to is_authorized_asset (#43469)``
* ``fix: Change CustomSecurityManager method name (#43034)``

Misc
~~~~

* ``Upgrade Flask-AppBuilder to 4.5.2 (#43309)``
* ``Upgrade Flask-AppBuilder to 4.5.1 (#43251)``
* ``Move user and roles schemas to fab provider (#42869)``
* ``Move the session auth backend to FAB auth manager (#42878)``
* ``Add logging to the migration commands (#43516)``
* ``DOC fix documentation error in 'apache-airflow-providers-fab/access-control.rst' (#43495)``
* ``Rename dataset as asset in UI (#43073)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Split providers out of the main "airflow/" tree into a UV workspace project (#42505)``
   * ``Start porting DAG definition code to the Task SDK (#43076)``
   * ``Prepare docs for Oct 2nd wave of providers (#43409)``
   * ``Prepare docs for Oct 2nd wave of providers RC2 (#43540)``

1.4.1
.....

Misc
~~~~

* ``Update Rest API tests to no longer rely on FAB auth manager. Move tests specific to FAB permissions to FAB provider (#42523)``
* ``Rename dataset related python variable names to asset (#41348)``
* ``Simplify expression for get_permitted_dag_ids query (#42484)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.4.0
.....

Features
~~~~~~~~

* ``Add FAB migration commands (#41804)``
* ``Separate FAB migration from Core Airflow migration (#41437)``

Misc
~~~~

* ``Deprecated kerberos auth removed (#41693)``
* ``Deprecated configuration removed (#42129)``
* ``Move 'is_active' user property to FAB auth manager (#42042)``
* ``Move 'register_views' to auth manager interface (#41777)``
* ``Revert "Provider fab auth manager deprecated methods removed (#41720)" (#41960)``
* ``Provider fab auth manager deprecated methods removed (#41720)``
* ``Make kerberos an optional and devel dependency for impala and fab (#41616)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Add TODOs in providers code for Subdag code removal (#41963)``
   * ``Add fixes by breeze/precommit-lint static checks (#41604) (#41618)``
   * ``Fix pre-commit for auto update of fab migration versions (#42382)``
   * ``Handle 'AUTH_ROLE_PUBLIC' in FAB auth manager (#42280)``

1.3.0
.....

Features
~~~~~~~~

* ``Feature: Allow set Dag Run resource into Dag Level permission (#40703)``

Misc
~~~~

* ``Remove deprecated SubDags (#41390)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.2.2
.....

Bug Fixes
~~~~~~~~~

* ``Bug fix: sync perm command not able to use custom security manager (#41020)``
* ``Bump version checked by FAB provider on logout CSRF protection to 2.10.0 (#40784)``

Misc
~~~~

* ``AIP-44 make database isolation mode work in Breeze (#40894)``


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

1.2.1
.....

Bug Fixes
~~~~~~~~~

* ``Add backward compatibility to CSRF protection of '/logout' method (#40479)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Enable enforcing pydocstyle rule D213 in ruff. (#40448)``

1.2.0
.....

Features
~~~~~~~~

* ``Add CSRF protection to "/logout" (#40145)``

Misc
~~~~

* ``implement per-provider tests with lowest-direct dependency resolution (#39946)``
* ``Upgrade to FAB 4.5.0 (#39851)``
* ``fix: sqa deprecations for airflow providers (#39293)``
* ``Add '[webserver]update_fab_perms' to deprecated configs (#40317)``

1.1.1
.....

Misc
~~~~

* ``Faster 'airflow_version' imports (#39552)``
* ``Simplify 'airflow_version' imports (#39497)``
* ``Simplify action name retrieval in FAB auth manager (#39358)``
* ``Add 'jmespath' as an explicit dependency (#39350)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Reapply templates for all providers (#39554)``

1.1.0
.....

.. note::
  This release of provider is only available for Airflow 2.7+ as explained in the
  `Apache Airflow providers support policy <https://github.com/apache/airflow/blob/main/PROVIDERS.rst#minimum-supported-version-of-airflow-for-community-managed-providers>`_.

Bug Fixes
~~~~~~~~~

* ``Remove plugins permissions from Viewer role (#39254)``
* ``Update 'is_authorized_custom_view' from auth manager to handle custom actions (#39167)``

Misc
~~~~

* ``Bump minimum Airflow version in providers to Airflow 2.7.0 (#39240)``

1.0.4
.....

Bug Fixes
~~~~~~~~~

* ``Remove button for reset my password when we have reset password (#38957)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Activate RUF019 that checks for unnecessary key check (#38950)``


1.0.3
.....

Bug Fixes
~~~~~~~~~

* ``Rename 'allowed_filter_attrs' to 'allowed_sort_attrs' (#38626)``
* ``Fix azure authentication when no email is set (#38872)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``fix: try002 for provider fab (#38801)``

1.0.2
.....

First stable release for the provider


.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Upgrade FAB to 4.4.1 (#38319)``
   * ``Bump ruff to 0.3.3 (#38240)``
   * ``Make the method 'BaseAuthManager.is_authorized_custom_view' abstract (#37915)``
   * ``Avoid use of 'assert' outside of the tests (#37718)``
   * ``Resolve G004: Logging statement uses f-string (#37873)``
   * ``Remove useless methods from security manager (#37889)``
   * ``Use 'next' when redirecting (#37904)``
   * ``Add "MENU" permission in auth manager (#37881)``
   * ``Avoid to use too broad 'noqa' (#37862)``
   * ``Add post endpoint for dataset events (#37570)``
   * ``Add "queuedEvent" endpoint to get/delete DatasetDagRunQueue (#37176)``
   * ``Add swagger path to FAB Auth manager and Internal API (#37525)``
   * ``Revoking audit_log permission from all users except admin (#37501)``
   * ``Enable the 'Is Active?' flag by default in user view (#37507)``
   * ``Add comment about versions updated by release manager (#37488)``
   * ``Until we release 2.9.0, we keep airflow >= 2.9.0.dev0 for FAB provider (#37421)``
   * ``Improve suffix handling for provider-generated dependencies (#38029)``

1.0.0 (YANKED)
..............

Initial version of the provider (beta).
