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

JWT Token Authentication
========================

This document describes how JWT (JSON Web Token) authentication works in Apache Airflow
for both the public REST API (Core API) and the internal Execution API used by workers.

.. contents::
   :local:
   :depth: 2

Overview
--------

Airflow uses JWT tokens as the primary authentication mechanism for its APIs. There are two
distinct JWT authentication flows:

1. **REST API (Core API)** — used by UI users, CLI tools, and external clients to interact
   with the Airflow public API.
2. **Execution API** — used internally by workers, the Dag File Processor, and the Triggerer
   to communicate task state and retrieve runtime data (connections, variables, XComs).

Both flows share the same underlying JWT infrastructure (``JWTGenerator`` and ``JWTValidator``
classes in ``airflow.api_fastapi.auth.tokens``) but differ in audience, token lifetime, subject
claims, and scope semantics.

.. mermaid::

    flowchart LR
        subgraph Clients
            UI[UI / browser]
            CLI[CLI]
            EXT[External REST clients]
        end
        subgraph Internal["Internal Airflow components"]
            WORKER[Worker / Task]
            DFP[Dag File Processor]
            TRG[Triggerer]
        end
        APISVR[API Server]
        EXECAPI[Execution API]
        UI -->|JWT cookie / Bearer| APISVR
        CLI -->|Bearer| APISVR
        EXT -->|Bearer| APISVR
        WORKER -->|Bearer<br/>workload &rarr; execution| EXECAPI
        DFP -. in-process by default<br/>JWT bypassed .-> EXECAPI
        TRG -. in-process<br/>JWT bypassed .-> EXECAPI

        classDef internal fill:#bbdefb,stroke:#1565c0,stroke-width:2px,color:#000
        class WORKER,DFP,TRG internal


Signing and Cryptography
------------------------

Airflow supports two mutually exclusive signing modes:

**Symmetric (shared secret)**
   Uses a pre-shared secret key (``[api_auth] jwt_secret``) with the **HS512** algorithm.
   All components that generate or validate tokens must share the same secret. If no secret
   is configured, Airflow auto-generates a random 64-character key (48 random bytes,
   base64-encoded) at startup — but this key is
   ephemeral and different across processes, which will cause authentication failures in
   multi-component deployments. Deployment Managers must explicitly configure this value.

**Asymmetric (public/private key pair)**
   Uses a PEM-encoded private key (``[api_auth] jwt_private_key_path``) for signing and
   the corresponding public key for validation. Supported algorithms: **RS256** (``RSA``) and
   **EdDSA** (``Ed25519``). The algorithm is auto-detected from the key type when
   ``[api_auth] jwt_algorithm`` is set to ``GUESS`` (the default).

   Validation can use either:

   - A JWKS (JSON Web Key Set) endpoint configured via ``[api_auth] trusted_jwks_url``
     (local file or remote HTTP/HTTPS URL, polled periodically for updates).
   - The public key derived from the configured private key (automatic fallback when
     ``trusted_jwks_url`` is not set).

.. mermaid::

    flowchart TB
        subgraph Sym["Symmetric (HS512)"]
            direction LR
            S1[Scheduler / API Server]
            S2[Shared secret<br/>jwt_secret]
            S3[Token validator]
            S1 -->|sign| S2 -->|same secret<br/>also validates| S3
        end
        subgraph Asym["Asymmetric (RS256 / EdDSA)"]
            direction LR
            A1[Scheduler / API Server]
            A2[Private key<br/>jwt_private_key_path]
            A3[Public key /<br/>JWKS endpoint]
            A4[Token validator]
            A1 -->|sign| A2
            A2 -. derives or<br/>publishes .-> A3
            A3 -->|verify only| A4
        end

        classDef secret fill:#ffcdd2,stroke:#c62828,stroke-width:2px,color:#000
        classDef pub fill:#c8e6c9,stroke:#2e7d32,stroke-width:2px,color:#000
        class S2 secret
        class A2 secret
        class A3 pub

In asymmetric mode, validators (workers, downstream services) need only the public key — the
private signing key can be tightly scoped to the issuing components (API Server, Scheduler).
In symmetric mode, any component that can validate tokens can also forge them, because there
is only one key. See :ref:`jwt-authentication-and-workload-isolation` for the deployment
implications.

REST API Authentication Flow
-----------------------------

Token acquisition
^^^^^^^^^^^^^^^^^

1. A client sends a ``POST`` request to ``/auth/token`` with credentials (e.g., username
   and password in JSON body).
2. The auth manager validates the credentials and creates a user object.
3. The auth manager serializes the user into JWT claims and calls ``JWTGenerator.generate()``.
4. The generated token is returned in the response as ``access_token``.

For UI-based authentication, the token is stored in a secure, HTTP-only cookie (``_token``)
with ``SameSite=Lax``.

The CLI uses a separate endpoint (``/auth/token/cli``) with a different (shorter) expiration
time.

Command-line clients can also obtain the CLI token through the browser, without a password ever
reaching the client. The API server advertises this login to clients through
``GET /api/v2/auth/cli/metadata`` as an ``authorization_code`` grant (see
:ref:`auth-manager-cli-login`), and ``airflowctl auth login --sso`` uses it. It is the recommended way
to log in interactively with any auth manager, and the only one when the auth manager has no password
to accept, for example with SSO; the password endpoint remains for non-interactive use. The flow is the
OAuth 2.0 authorization code grant with PKCE and a loopback redirect, with Airflow acting as its own
authorization server:

1. The client listens on a loopback port and opens ``/cli/authorize`` in the UI with its
   ``redirect_uri`` (``http://127.0.0.1:<port>/callback`` or ``http://[::1]:<port>/callback``), a
   ``state`` value and an S256 code challenge. The page requires a session, so the UI's usual redirect
   takes the user through the auth manager's login first.
2. On **Approve**, the UI calls ``POST /ui/auth/cli/authorize`` (session authenticated, audit
   logged), which returns a one-time code: a JWT signed with the same key as other tokens, valid for
   60 seconds, carrying the identity of the user as ``serialize_user`` renders it, the challenge and
   the redirect URI, and a dedicated ``aud`` claim (``urn:airflow.apache.org:cli-authorization-code``)
   so it is never accepted as an API token. The browser is redirected to the ``redirect_uri`` with the
   code. No token travels through the browser: a code that ends up in its history is useless without
   the verifier, and after its single use.
3. The client calls ``POST /api/v2/auth/cli/token`` (unauthenticated) with the code, the PKCE
   verifier and the redirect URI. The server verifies the signature, audience, expiry, redirect URI
   and verifier, records the code's ``jti`` in the ``revoked_token`` table so it works only once,
   restores the user with ``deserialize_user`` and mints the CLI token with
   ``auth_manager.generate_api_jwt()`` and ``[api_auth] jwt_cli_expiration_time``.

The approval page is served with ``X-Frame-Options: DENY`` and ``Content-Security-Policy:
frame-ancestors 'none'``. The flow grants nothing beyond the **Generate Token** dialog in the UI
and cannot be disabled separately from it; an auth manager that overrides ``get_cli_login_methods``
decides what it advertises instead.

Token structure (REST API)
^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Claim
     - Description
   * - ``jti``
     - Unique token identifier (UUID4 hex). Used for token revocation.
   * - ``iss``
     - Issuer (from ``[api_auth] jwt_issuer``).
   * - ``aud``
     - Audience (from ``[api_auth] jwt_audience``).
   * - ``sub``
     - User identifier (serialized by the auth manager).
   * - ``iat``
     - Issued-at timestamp (Unix epoch seconds).
   * - ``nbf``
     - Not-before timestamp (same as ``iat``).
   * - ``exp``
     - Expiration timestamp (``iat + jwt_expiration_time``).

Token validation (REST API)
^^^^^^^^^^^^^^^^^^^^^^^^^^^

On each API request, the token is extracted in this order of precedence:

1. ``Authorization: Bearer <token>`` header.
2. OAuth2 query parameter.
3. ``_token`` cookie.

The ``JWTValidator`` verifies the signature, expiry (``exp``), not-before (``nbf``),
issued-at (``iat``), audience, and issuer claims. A configurable leeway
(``[api_auth] jwt_leeway``, default 10 seconds) accounts for clock skew.

Token revocation (REST API only)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Token revocation applies only to REST API and UI tokens — it is **not** used for Execution API
tokens issued to workers.

Revoked tokens are tracked in the ``revoked_token`` database table by their ``jti`` claim.
On logout or explicit revocation, the token's ``jti`` and ``exp`` are inserted into this
table. Expired entries are automatically cleaned up at a cadence of ``2× jwt_expiration_time``.

The ``/auth/logout`` endpoint always invokes ``auth_manager.revoke_token()`` before any
redirect or cookie deletion. This includes deployments where the configured auth manager
(for example ``FabAuthManager`` or ``KeycloakAuthManager``) redirects the user to an external
logout URL — the JWT is invalidated in Airflow's ``revoked_token`` table regardless of what
the external Identity Provider does with its own session. The ``revoke_token`` call is
unconditional; auth managers that do not implement server-side revocation can keep the
default no-op implementation.

Token refresh (REST API)
^^^^^^^^^^^^^^^^^^^^^^^^

The ``JWTRefreshMiddleware`` runs on UI requests. When the middleware detects that the
current token's ``_token`` cookie is approaching expiry, it calls
``auth_manager.refresh_user()`` to generate a new token and sets it as the updated cookie.

Default timings (REST API)
^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Setting
     - Default
   * - ``[api_auth] jwt_expiration_time``
     - 86400 seconds (24 hours)
   * - ``[api_auth] jwt_cli_expiration_time``
     - 3600 seconds (1 hour)
   * - ``[api_auth] jwt_leeway``
     - 10 seconds


Execution API Authentication Flow
----------------------------------

The Execution API is an  API used for use by Airflow itself (not third party callers)
to report and set task state transitions, send heartbeats, and to retrieve connections,
variables, and XComs at task runtime, trigger execution and Dag parsing.

Token generation (Execution API)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

1. The **Scheduler** generates a JWT for each task instance before
   dispatching it (via the executor) to a worker. The executor's
   ``jwt_generator`` property creates a ``JWTGenerator`` configured with the ``[execution_api]`` settings.
2. The token's ``sub`` (subject) claim is set to the **task instance UUID**.
3. The token is embedded in the workload JSON payload (``BaseWorkloadSchema.token`` field)
   that is sent to the worker process.

Token structure (Execution API)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Claim
     - Description
   * - ``jti``
     - Unique token identifier (UUID4 hex).
   * - ``iss``
     - Issuer (from ``[api_auth] jwt_issuer``).
   * - ``aud``
     - Audience (from ``[execution_api] jwt_audience``, default: ``urn:airflow.apache.org:task``).
   * - ``sub``
     - UUID identifying the task instance, callback, processor session, or parsing attempt, depending on the scope.
   * - ``scope``
     - Token scope: ``"execution"``, ``"workload"``, ``"callback"``, ``"dag_processor_session"``,
       ``"dag_processor"``, or ``"dag_parse"``.
   * - ``iat``
     - Issued-at timestamp.
   * - ``nbf``
     - Not-before timestamp.
   * - ``exp``
     - Expiration timestamp, determined by the scope's lifetime and any parent credential's expiry.

Token scopes (Execution API)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The Execution API uses the following token scopes. Each endpoint accepts only its declared scopes:

**workload**
   A token embedded in the workload JSON payload when the Scheduler
   dispatches a task. The longer lifetime
   allows tasks to remain valid while waiting in executor queues before execution
   begins. When a worker calls the ``/run`` endpoint with a ``workload`` token, the
   server issues a fresh ``execution``-scoped token in the ``Refreshed-API-Token``
   response header. Lifetime equals ``[scheduler] task_queued_timeout`` (default
   600 seconds) — the same timeout the scheduler uses to reap queue-starved tasks —
   so tuning ``task_queued_timeout`` also widens the window a task can wait in a
   backed-up queue before its workload token expires.

**execution**
   A short-lived token (default 10 minutes) accepted by endpoints that allow task or callback execution.
   This is the standard scope for worker communication during task execution. Issued
   by the server when the worker transitions to running via the ``/run`` endpoint.
   The ``JWTReissueMiddleware`` refreshes ``execution`` tokens transparently,
   so the worker maintains access for the duration of the task.

**callback**
   A single-use token exchanged at ``/callbacks/{callback_id}/run`` for an ``execution``
   token when a queued callback starts.

**dag_processor_session**
   A provisioned credential accepted only by ``POST /jobs`` for Job registration and renewal.

**dag_processor**
   A Job credential for heartbeats, completion, Connection and Variable reads for granted bundles,
   and parsing-token exchange.

**dag_parse**
   A credential for one parsing attempt, granting parse-time access within its signed bundle.

See `Dag processor HTTP client credentials`_ for provisioning, lifetime limits, and authorization details.

Tokens without a ``scope`` claim default to ``"execution"`` for backwards compatibility.

Token delivery to workers
^^^^^^^^^^^^^^^^^^^^^^^^^

The token flows through the execution stack as follows:

1. **Scheduler** generates a ``workload``-scoped token (lifetime equals
   ``[scheduler] task_queued_timeout``, default 600 seconds) and embeds it in the workload
   JSON payload that it passes to **Executor**.
2. The workload JSON is passed to the worker process (via the executor-specific mechanism:
   Celery message, Kubernetes Pod spec, local subprocess arguments, etc.).
3. The worker's ``execute_workload()`` function reads the workload JSON and extracts the token.
4. The ``supervise_task()`` function receives the token and creates an ``httpx2.Client`` instance
   with ``BearerAuth(token)`` for all Execution API HTTP requests.
5. The worker calls the ``/run`` endpoint with the ``workload``-scoped token to mark the task
   as running. The server responds with a fresh ``execution``-scoped token in the
   ``Refreshed-API-Token`` header.
6. The client's ``_update_auth()`` hook detects the header and transparently updates
   the ``BearerAuth`` instance to use the new ``execution`` token for all subsequent requests.

.. mermaid::

    sequenceDiagram
        autonumber
        participant SCH as Scheduler
        participant EXE as Executor<br/>(Celery / K8s / Local)
        participant WRK as Worker
        participant API as Execution API

        Note over SCH: Task ready to dispatch
        SCH->>SCH: generate workload token<br/>scope=workload<br/>exp = task_queued_timeout
        SCH->>EXE: workload JSON<br/>(includes token)
        Note over EXE: Task waits in queue<br/>(can be minutes)
        EXE->>WRK: dispatch (workload JSON)
        WRK->>API: PATCH /run<br/>Bearer: workload token
        Note over API: validates workload scope<br/>checks TI in QUEUED/RESTARTING<br/>409 if not
        API-->>WRK: 200 OK<br/>Refreshed-API-Token: execution token<br/>(scope=execution, ~10 min)
        WRK->>WRK: BearerAuth swaps to<br/>execution token
        loop For all subsequent calls (heartbeats, XComs, ...)
            WRK->>API: Bearer: execution token
            alt token expiring (less than 20% left)
                API-->>WRK: 200 OK<br/>Refreshed-API-Token: new execution token
                WRK->>WRK: BearerAuth swaps again
            end
        end

Even if a workload token is intercepted in transit, it can only call ``/run``. That endpoint
rejects re-runs (``409 Conflict`` unless the task instance is in ``QUEUED`` or ``RESTARTING``),
and every other endpoint rejects workload tokens. A workload token is still a credential: whoever
presents it to ``/run`` while its task instance is queued receives that task instance's
``execution`` token, so protect it like one until it expires.

Token validation (Execution API)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The ``JWTBearer`` security dependency validates the token once per request:

1. Extracts the token from the ``Authorization: Bearer`` header.
2. Performs cryptographic signature validation via ``JWTValidator``.
3. Verifies standard claims (``exp``, ``iat``, ``aud`` — ``nbf`` and ``iss`` if configured).
4. Defaults the ``scope`` claim to ``"execution"`` if absent.
5. **Validates the identity and its scope-specific claims against typed Pydantic schemas.**
   ``ExecutionToken`` (in ``airflow.api_fastapi.execution_api.datamodels.token``) parses ``sub``
   as a UUID. Its claims form a discriminated union selected by ``scope``: ``TIClaims`` for
   ``"execution"``, ``"workload"``, and ``"callback"``; ``DagProcessorSessionClaims`` for
   provisioning; ``DagProcessorClaims`` for a registered Job; and ``DagParseClaims`` for a
   parsing attempt. Each processor claim type requires expiry and its scope-specific grants
   and identity fields. Unknown scopes, invalid subjects, or missing required claims return
   ``403 Forbidden`` even when cryptographic validation succeeds. All claim types allow extra
   fields so auth managers can attach deployment-specific claims.
6. Constructs the corresponding token object: ``TIToken``, ``DagProcessorSessionToken``,
   ``DagProcessorToken``, or ``DagParseToken``.
7. Caches the validated token on the ASGI request scope for the duration of the request.

Route-level enforcement is handled by ``require_auth``:

- Checks the token's ``scope`` against the route's ``allowed_token_types`` (precomputed
  by ``ExecutionAPIRoute`` from ``token:*`` Security scopes at route registration time).
- Enforces ``ti:self`` scope — verifies that the token's ``sub`` claim matches the
  ``{task_instance_id}`` path parameter, preventing a worker from accessing another task's
  endpoints.

The task-only, processor-session, and processor-Job dependencies additionally reject tokens of
the wrong principal type. Endpoints shared by tasks and parsing attempts use the general
``CurrentExecutionToken`` dependency with their declared route scopes.

.. mermaid::

    flowchart TD
        REQ([Incoming request<br/>Authorization: Bearer ...])
        REQ --> CACHE{Cached on<br/>request.scope?}
        CACHE -->|yes| RET([Return cached token])
        CACHE -->|no| SIG[JWTValidator:<br/>verify signature]
        SIG -->|fail| F1([403 Forbidden])
        SIG -->|ok| STD[Verify exp / iat / nbf<br/>aud / iss]
        STD -->|fail| F1
        STD -->|ok| SCOPE[Default scope to<br/>'execution' if absent]
        SCOPE --> SCHEMA[ExecutionToken:<br/>UUID identity and<br/>scope-discriminated claims]
        SCHEMA -->|ValidationError| F1
        SCHEMA -->|ok| TYP{require_auth:<br/>scope in<br/>route.allowed_token_types?}
        TYP -->|no| F1
        TYP -->|yes| SELF{ti:self scope<br/>declared?}
        SELF -->|no| PRINCIPAL{Typed dependency:<br/>principal type matches?}
        SELF -->|yes| MATCH{token.sub ==<br/>task_instance_id?}
        MATCH -->|no| F1
        MATCH -->|yes| PRINCIPAL
        PRINCIPAL -->|no| F1
        PRINCIPAL -->|yes or general dependency| OK([Return validated token])

        classDef fail fill:#ffcdd2,stroke:#c62828,stroke-width:2px,color:#000
        classDef pass fill:#c8e6c9,stroke:#2e7d32,stroke-width:2px,color:#000
        class F1 fail
        class OK,RET pass

Token refresh (Execution API)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The ``JWTReissueMiddleware`` automatically refreshes valid tokens that are approaching
expiry. The token must be valid at the start of the request for refresh to occur:

1. After each response, the middleware checks the token's remaining validity.
2. If less than **20%** of the total validity remains (minimum 30 seconds), the server
   generates a new token preserving all original claims (including ``scope`` and ``sub``).
3. The refreshed token is returned in the ``Refreshed-API-Token`` response header.
4. The client's ``_update_auth()`` hook detects this header and transparently updates
   the ``BearerAuth`` instance for subsequent requests.

The middleware only refreshes ``execution``-scoped tokens. ``workload``-scoped tokens are
sized to span the queued-timeout window and are explicitly skipped by the middleware —
they are designed to survive executor queue wait times without needing refresh. This
ensures long-running tasks do not lose API access without requiring the worker to
re-authenticate.

Task-token revocation (Execution API)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Task Execution API tokens are not subject to revocation. ``execution``-scoped tokens are short-lived
(default 10 minutes) and automatically refreshed by the ``JWTReissueMiddleware``.
``workload``-scoped tokens (tracking ``[scheduler] task_queued_timeout``) are not refreshed —
they expire naturally after their validity period. Processor and parsing credentials additionally
require an open, owning Job, as described under "Dag processor HTTP client credentials" below.



Default timings (Execution API)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Setting
     - Default
   * - ``[execution_api] jwt_expiration_time``
     - 600 seconds (10 minutes)
   * - Workload token lifetime (derived)
     - ``[scheduler] task_queued_timeout`` (default 600 seconds)
   * - ``[execution_api] jwt_audience``
     - ``urn:airflow.apache.org:task``
   * - Token refresh threshold
     - 20% of validity remaining (minimum 30 seconds)


Dag File Processor and Triggerer
---------------------------------

The **Dag File Processor** and **Triggerer** are internal Airflow components that also
interact with the Execution API, but by default they do so via an **in-process** transport
(``InProcessExecutionAPI``) rather than over the network. A Dag File Processor can instead use
authenticated HTTP without database access; see `Dag processor HTTP client credentials`_. This
in-process API:

- Runs the Execution API application directly within the same process, using an ASGI/WSGI
  bridge.
- **Potentially bypasses JWT authentication** — the JWT bearer dependency is overridden to
  always return a synthetic ``TIToken`` with the ``"execution"`` scope, effectively bypassing
  token validation.
- Also potentially bypasses per-resource access controls (connection, variable, and XCom access
  checks are overridden to always allow).

Airflow implements software guards that prevent accidental direct database access from Dag
author code in these components. However, because the child processes that parse Dag files and
execute trigger code run as the **same Unix user** as their parent processes, these guards do
not protect against intentional access. A deliberately malicious Dag author can potentially
retrieve the parent process's database credentials (via ``/proc/<PID>/environ``, configuration
files, or secrets manager access) and gain full read/write access to the metadata database and
all Execution API operations — without needing a valid JWT token.

This is in contrast to workers/task execution, where the isolation is implemented ad deployment
level - where sensitive configuration of database credentials is not available to Airflow
processes because they are not set in their deployment configuration at all, and communicate
exclusively through the Execution API.

In the default deployment, a **single Dag File Processor instance** parses Dag files for all
teams and a **single Triggerer instance** handles all triggers across all teams. This means
that Dag author code from different teams executes within the same process, with potentially
shared access to the in-process Execution API and the metadata database.

For multi-team deployments that require isolation, Deployment Managers must run **separate
Dag File Processor and Triggerer instances per team** as a deployment-level measure — Airflow
does not provide built-in support for per-team DFP or Triggerer instances. Even with separate
instances, each retains the same Unix user as the parent process. To prevent credential
retrieval, Deployment Managers must implement Unix user-level isolation (running child
processes as a different, low-privilege user) or network-level restrictions.

See :doc:`/security/security_model` for the full security implications, deployment hardening
guidance, and the planned strategic and tactical improvements.


.. _dag-processor-api-credentials:

Dag processor HTTP client credentials
-------------------------------------

Set ``[dag_processor] use_execution_api = True`` to run ``airflow dag-processor`` without metadata
database access. Job registration, heartbeats, completion, bundle secrets and metadata, result
publication, and delivery of callback and priority requests then use the Execution API. The
setting defaults to ``False``. Configure the credential with
``[dag_processor] execution_api_token_file``; setting a token file alone does not enable API mode.

Provisioning
^^^^^^^^^^^^

Run catalog synchronization and token provisioning on a trusted host, and provision a separate
token file for each processor::

    airflow dag-processor-sync-bundles
    airflow dag-processor-token --token-file /run/airflow/processor.jwt --bundle-name dags-folder --rotate

Catalog synchronization needs database access, and the deployment's Fernet key when it signs
bundle URLs. Repeat it when bundle configuration changes. It deactivates catalog entries for
bundles that are no longer configured; on a host that configures only some of the deployment's
bundles, pass ``--keep-unconfigured-bundles``. It exits with an error naming any configured bundle
it could not provision, and processors refuse to start without it.

Token provisioning needs the API's JWT signing keys but not the metadata database. The command
writes the token atomically and keeps an existing file's mode and group, so grant the processor
read access once. Keep the provisioner running and mount its directory rather than a single file,
so token replacement stays visible. Each processor process needs its own session.

Point the processor at the API server with ``[core] execution_api_server_url`` and start it::

    AIRFLOW__DAG_PROCESSOR__USE_EXECUTION_API=True \
    AIRFLOW__DAG_PROCESSOR__EXECUTION_API_TOKEN_FILE=/run/airflow/processor.jwt \
        airflow dag-processor --bundle-name dags-folder

The processor does not need metadata database credentials, the Fernet key, or API signing keys.
Enabling the setting does not remove them: take them out of its environment and mounted
configuration, and block its database network path. With the standard image, also set
``CONNECTION_CHECK_MAX_COUNT=0`` and leave ``_AIRFLOW_DB_MIGRATE``, its deprecated alias
``_AIRFLOW_DB_UPGRADE``, and ``_AIRFLOW_WWW_USER_CREATE`` unset, so the entrypoint does not check
or change the database.

Credentials
^^^^^^^^^^^

The three credentials have different issuers and permissions:

- ``dag_processor_session`` is issued by trusted provisioning. It can only register a
  Job or renew that Job's credential through ``POST /jobs``.
- ``dag_processor`` is returned by Job registration. It can heartbeat and complete that
  Job, read Connections and Variables for a granted bundle, publish parsing results and
  bundle inventories, claim requested work, and exchange a parsing credential through
  ``POST /jobs/{job_id}/parse-token``. It cannot outlive the session token used to obtain it.
- ``dag_parse`` is returned by the parsing-token exchange for one attempt, bundle, and
  relative file location. It permits parse-time requests, including callback-context reads,
  but cannot manage Jobs or exchange tokens. It cannot outlive its parent Job credential.

Ending or replacing the Job invalidates its runtime credentials. A request header cannot override
the parsing token's signed bundle. Connection and Variable access uses the bundle's current team,
so the API server needs the same ``[dag_processor] dag_bundle_config_list`` as the processor. A
``dag_parse`` token can also write and delete Variables, as a parsing subprocess can without this
client. ``Variable.set`` upserts on the key alone, so in multi-team mode a write can overwrite
another team's Variable with the same key, as it can with task tokens.

The processor does not use the shared SDK secret cache in this mode, even when
``[secrets] use_cache`` is enabled, because SDK cache lookups do not include the bundle identity
that the API uses for authorization.

Operating the processor
^^^^^^^^^^^^^^^^^^^^^^^

- Set ``[dag_processor] job_heartbeat_timeout`` above ``[scheduler] job_heartbeat_sec`` plus the
  longest single bundle operation: constructing all configured bundles at startup; initializing,
  refreshing, listing or warming the importers of one bundle; or preparing one callback's bundle
  version. Set it for the scheduler as well as the processor: once a Job goes that long without a
  heartbeat, the scheduler's next cleanup ends it and releases its claimed work, and a processor
  that could not reach the API for that long stops.
- Keep ``[dag_processor] health_check_threshold`` the same for the API server and the processor.
  The processor does not update its health file during a bundle operation, so the threshold and
  the probe's failure budget must cover the longest one above. Keep it above five times
  ``[workers] execution_api_timeout`` plus three seconds, with scheduling margin, and no higher
  than ``job_heartbeat_timeout``: a higher value stops the processor from starting and makes the
  API server refuse its registration.
- ``airflow dag-processor --check-health`` checks local liveness and ``--check-ready`` also
  requires a recent API heartbeat. Both work only with ``use_execution_api`` enabled and read
  ``[dag_processor] health_check_file`` without querying the database. Processors that share an
  ``AIRFLOW_HOME`` need distinct health files.
- A restart request, a replaced Job or a retired registration stops parsing. The deployment's
  process supervisor must restart the command.

Callbacks are delivered at least once. An acknowledgment confirms delivery, not successful
execution of user code, so a crash after a callback's side effect can repeat it. So can a
``--num-runs`` processor that fails its Job while finishing because it delivered none of its
remaining acknowledgments for ``job_heartbeat_timeout``.

The API checks bundle access and Dag ownership before accepting a result and never reads the
processor's source paths. Publication and inventory bodies are limited to 16 MiB. When the API
refuses a result for its content or size, the processor publishes an import error for the file
instead.

Isolated deployment example
^^^^^^^^^^^^^^^^^^^^^^^^^^^

The :download:`standalone processor definition <dag-processor-api/docker-compose.yaml>` runs only
the processor next to an existing trusted deployment, serving ``dags-folder`` from its own
``./dags`` directory. Run it as its own Compose project, not merged with the quick-start file.
Stop the trusted deployment's processor for the bundles being moved, or restrict it with
``--bundle-name`` to the others: processors that reconcile different file sets for the same bundle
mark each other's missing Dags stale. Provision ``tokens/processor.jwt``, set
``AIRFLOW_IMAGE_NAME`` to an image with processor API support, and attach only the API server and
the processor to an internal network::

    docker network create --internal dag-processor-api
    docker network connect --alias airflow-apiserver dag-processor-api <api-server-container>
    docker compose -p dag-processor-api -f docker-compose.yaml up -d

Verify readiness with ``docker compose -p dag-processor-api -f docker-compose.yaml exec
dag-processor airflow dag-processor --check-ready``.

Limitations
^^^^^^^^^^^

The token carries file and attempt identity, but the API does not currently use them for access
checks or request attribution. Connection and Variable permissions remain bundle and team based.
This exchange does not isolate hostile code from credentials accessible on the processor host;
the process and deployment limitations described above still apply.


Workload Isolation and Current Limitations
------------------------------------------

For a detailed discussion of workload isolation protections, current limitations, and planned
improvements, see :ref:`workload-isolation`.


Configuration Reference
------------------------

All JWT-related configuration parameters:

.. list-table::
   :header-rows: 1
   :widths: 40 15 45

   * - Parameter
     - Default
     - Description
   * - ``[api_auth] jwt_secret``
     - Auto-generated if missing
     - Symmetric secret key for signing tokens. Must be the same across all components. Mutually exclusive with ``jwt_private_key_path``.
   * - ``[api_auth] jwt_private_key_path``
     - None
     - Path to PEM-encoded private key (``RSA`` or ``Ed25519``). Mutually exclusive with ``jwt_secret``.
   * - ``[api_auth] jwt_algorithm``
     - ``GUESS``
     - Signing algorithm. Auto-detected from key type: ``HS512`` for symmetric, ``RS256`` for ``RSA``, ``EdDSA`` for ``Ed25519``.
   * - ``[api_auth] jwt_kid``
     - Auto (``RFC 7638`` thumbprint)
     - Key ID placed in token header. Ignored for symmetric keys.
   * - ``[api_auth] jwt_issuer``
     - None
     - Issuer claim (``iss``). Recommended to be unique per deployment.
   * - ``[api_auth] jwt_audience``
     - None
     - Audience claim (``aud``) for REST API tokens.
   * - ``[api_auth] jwt_expiration_time``
     - 86400 (24h)
     - REST API token lifetime in seconds.
   * - ``[api_auth] jwt_cli_expiration_time``
     - 3600 (1h)
     - CLI token lifetime in seconds.
   * - ``[api_auth] jwt_leeway``
     - 10
     - Clock skew tolerance in seconds for token validation.
   * - ``[api_auth] trusted_jwks_url``
     - None
     - JWKS endpoint URL or local file path for token validation. Mutually exclusive with ``jwt_secret``.
   * - ``[execution_api] jwt_expiration_time``
     - 600 (10 min)
     - Execution API ``execution``-scoped token lifetime in seconds. Also the default lifetime of the Dag processor session credential from ``airflow dag-processor-token``, and the longest lifetime of the Job and parsing credentials, which cannot outlive the credential they were obtained with.
   * - ``[scheduler] task_queued_timeout``
     - 600.0 (10 min)
     - Queue-starvation timeout. Also sets the ``workload``-scoped token lifetime to the same value.
   * - ``[execution_api] jwt_audience``
     - ``urn:airflow.apache.org:task``
     - Audience claim for Execution API tokens.
   * - ``[dag_processor] use_execution_api``
     - ``False``
     - Run the Dag processor through the Execution API instead of the metadata database.
   * - ``[dag_processor] execution_api_token_file``
     - None
     - Path to the Dag processor's session credential from ``airflow dag-processor-token``. Required when ``use_execution_api`` is enabled.

.. important::

   Time synchronization across all Airflow components is critical. Use NTP (e.g., ``ntpd`` or
   ``chrony``) to keep clocks in sync. Clock skew beyond the configured ``jwt_leeway`` will cause
   authentication failures.
