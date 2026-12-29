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

FAB auth manager authentication
===============================

.. note::

   While this documentation refers to authentication using the ``apache-airflow-providers-fab`` package, please note:

   - The **FAB auth provider** is actively maintained and compatible with the latest versions of Airflow.
   - It is preferred to configure supported authentication options using the new ``auth_manager`` framework configured in ``airflow.cfg``.
   - The ``webserver_config.py`` file is still used for more advanced options,
     such as Single Sign-On with OAuth.

   For more, see the :doc:`token`.

By default, FAB auth manager requires users to specify a password prior to login. You can use the
following CLI commands to create an account:

.. code-block:: bash

    # create an admin user
    airflow users create \
        --username admin \
        --firstname Peter \
        --lastname Parker \
        --role Admin \
        --email spiderman@superhero.org

To deactivate the authentication and allow users to be identified as Anonymous, set
``[fab] auth_role_public`` to the role that the Anonymous user will have by default:

.. code-block:: ini

    [fab]
    auth_role_public = Viewer

The legacy ``AUTH_ROLE_PUBLIC`` entry in ``$AIRFLOW_HOME/webserver_config.py`` is still honored,
but ``[fab] auth_role_public`` takes precedence when both are set:

.. code-block:: python

    AUTH_ROLE_PUBLIC = "Viewer"

.. note::

   Airflow uses the config parser of Python. This config parser interpolates
   '%'-signs.  Make sure escape any ``%`` signs in your config file (but not
   environment variables) as ``%%``, otherwise Airflow might leak these
   passwords on a config parser exception to a log.

Password
''''''''

One of the simplest mechanisms for authentication is requiring users to specify a password before logging in.

Please use command line interface ``airflow users create`` to create accounts, or do that in the UI.

Other Methods
'''''''''''''

A ``webserver_config.py`` configuration file is automatically generated and can be used to configure FAB auth manager to support authentication
methods like OAuth, OpenID, LDAP and REMOTE_USER. It should be noted that due to the limitation of Flask AppBuilder
and Authlib, some OAuth2 providers may not be supported. Currently supported providers include ``github``, ``githublocal``, ``twitter``,
``linkedin``, ``google``, ``azure``, ``openshift``, ``okta``, ``auth0``, ``keycloak``, ``keycloak_before_17`` and ``authentik``.
If your provider is not on the list, you may need to adjust the ``remote_app`` configuration to match your provider's OAuth2 specification.

.. note::

    When using the ``authentik`` provider, the ``id_token`` is checked against the issuer
    and the audience of the configured application. The issuer is normally discovered from
    the provider's OpenID metadata, so configuring ``server_metadata_url`` is sufficient.
    If the metadata does not publish an ``issuer``, login fails with a clear error rather
    than skipping the check; set ``issuer`` in the provider's ``client_kwargs`` to supply
    it explicitly:

    .. code-block:: python

        {
            "name": "authentik",
            "client_id": "airflow-client-id",
            "client_kwargs": {
                "issuer": "https://authentik.example.com/application/o/airflow/",
            },
        }

By default, the following entry in the ``$AIRFLOW_HOME/webserver_config.py`` is used.

.. code-block:: ini

    AUTH_TYPE = AUTH_DB

A WSGI middleware could be used to manage very specific forms of authentication
(e.g. `SPNEGO <https://www.ibm.com/docs/en/was-liberty/core?topic=authentication-single-sign-http-requests-using-spnego-web>`_)
and leverage the REMOTE_USER method:

.. code-block:: python

    from typing import Any, Callable

    from flask import current_app
    from flask_appbuilder.const import AUTH_REMOTE_USER


    class CustomMiddleware:
        def __init__(self, wsgi_app: Callable) -> None:
            self.wsgi_app = wsgi_app

        def __call__(self, environ: dict, start_response: Callable) -> Any:
            # Custom authenticating logic here
            # ...
            environ["REMOTE_USER"] = "username"
            return self.wsgi_app(environ, start_response)


    current_app.wsgi_app = CustomMiddleware(current_app.wsgi_app)

    AUTH_TYPE = AUTH_REMOTE_USER

Another way to create users is in the UI login page, allowing user self registration through a "Register" button.
The following entries in the ``$AIRFLOW_HOME/webserver_config.py`` can be edited to make it possible:

.. code-block:: ini

    AUTH_USER_REGISTRATION = True
    AUTH_USER_REGISTRATION_ROLE = "Desired Role For The Self Registered User"
    RECAPTCHA_PRIVATE_KEY = 'private_key'
    RECAPTCHA_PUBLIC_KEY = 'public_key'

    MAIL_SERVER = 'smtp.gmail.com'
    MAIL_USE_TLS = True
    MAIL_USERNAME = 'yourappemail@gmail.com'
    MAIL_PASSWORD = 'passwordformail'
    MAIL_DEFAULT_SENDER = 'sender@gmail.com'

The package ``Flask-Mail`` needs to be installed through pip to allow user self registration since it is a
feature provided by the framework Flask-AppBuilder.

To support authentication through a third-party provider, the ``AUTH_TYPE`` entry needs to be updated with the
desired option like OAuth, OpenID, LDAP, and the lines with references for the chosen option need to have
the comments removed and configured in the ``$AIRFLOW_HOME/webserver_config.py``.

For more details, please refer to
`Security section of FAB documentation <https://flask-appbuilder.readthedocs.io/en/latest/security.html>`_.

Example using team based Authorization with GitHub OAuth
''''''''''''''''''''''''''''''''''''''''''''''''''''''''
There are a few steps required in order to use team-based authorization with GitHub OAuth.

* configure OAuth through the FAB config in webserver_config.py
* create a custom security manager class and supply it to FAB in webserver_config.py
* map the roles returned by your security manager class to roles that FAB understands.

Here is an example of what you might have in your webserver_config.py:

.. code-block:: python

    from airflow.providers.fab.auth_manager.security_manager.override import FabAirflowSecurityManagerOverride
    from flask_appbuilder.security.manager import AUTH_OAUTH
    import os

    AUTH_TYPE = AUTH_OAUTH
    AUTH_ROLES_SYNC_AT_LOGIN = True  # Checks roles on every login
    AUTH_USER_REGISTRATION = True  # allow users who are not already in the FAB DB to register

    AUTH_ROLES_MAPPING = {
        "Viewer": ["Viewer"],
        "Admin": ["Admin"],
    }
    # If you wish, you can add multiple OAuth providers.
    OAUTH_PROVIDERS = [
        {
            "name": "github",
            "icon": "fa-github",
            "token_key": "access_token",
            "remote_app": {
                "client_id": os.getenv("OAUTH_APP_ID"),
                "client_secret": os.getenv("OAUTH_APP_SECRET"),
                "api_base_url": "https://api.github.com",
                "client_kwargs": {"scope": "read:user, read:org"},
                "access_token_url": "https://github.com/login/oauth/access_token",
                "authorize_url": "https://github.com/login/oauth/authorize",
                "request_token_url": None,
            },
        },
    ]


    class CustomSecurityManager(FabAirflowSecurityManagerOverride):
        pass


    # Make sure to replace this with your own implementation of AirflowSecurityManager class
    SECURITY_MANAGER_CLASS = CustomSecurityManager

Here is an example of defining a custom security manager.
This class must be available in Python's path, and could be defined in
webserver_config.py itself if you wish.

.. code-block:: python

    from airflow.providers.fab.auth_manager.security_manager.override import FabAirflowSecurityManagerOverride
    import logging
    from typing import Any, List, Union
    import os

    log = logging.getLogger(__name__)
    log.setLevel(os.getenv("AIRFLOW__LOGGING__FAB_LOGGING_LEVEL", "INFO"))

    FAB_ADMIN_ROLE = "Admin"
    FAB_VIEWER_ROLE = "Viewer"
    FAB_PUBLIC_ROLE = "Public"  # The "Public" role is given no permissions
    TEAM_ID_A_FROM_GITHUB = 123  # Replace these with real team IDs for your org
    TEAM_ID_B_FROM_GITHUB = 456  # Replace these with real team IDs for your org


    def team_parser(team_payload: dict[str, Any]) -> list[int]:
        # Parse the team payload from GitHub however you want here.
        return [team["id"] for team in team_payload]


    def map_roles(team_list: list[int]) -> list[str]:
        # Associate the team IDs with Roles here.
        # The expected output is a list of roles that FAB will use to Authorize the user.

        team_role_map = {
            TEAM_ID_A_FROM_GITHUB: FAB_ADMIN_ROLE,
            TEAM_ID_B_FROM_GITHUB: FAB_VIEWER_ROLE,
        }
        return list(set(team_role_map.get(team, FAB_PUBLIC_ROLE) for team in team_list))


    class GithubTeamAuthorizer(FabAirflowSecurityManagerOverride):
        # In this example, the oauth provider == 'github'.
        # If you ever want to support other providers, see how it is done here:
        # https://github.com/dpgaspar/Flask-AppBuilder/blob/master/flask_appbuilder/security/manager.py#L550
        def get_oauth_user_info(self, provider: str, resp: Any) -> dict[str, Union[str, list[str]]]:
            # Creates the user info payload from GitHub.
            # The user previously allowed your app to act on their behalf,
            #   so now we can query the user and teams endpoints for their data.
            # Username and team membership are added to the payload and returned to FAB.

            remote_app = self.appbuilder.sm.oauth_remotes[provider]
            me = remote_app.get("user")
            user_data = me.json()
            team_data = remote_app.get("user/teams")
            teams = team_parser(team_data.json())
            roles = map_roles(teams)
            log.debug(f"User info from GitHub: {user_data}\nTeam info from GitHub: {teams}")
            return {"username": "github_" + user_data.get("login"), "role_keys": roles}

Example using role / group based Authorization with Azure Active Directory
'''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''

Here is an example of what you might have in your ``webserver_config.py``:

.. code-block:: python

    from airflow.providers.fab.auth_manager.security_manager.override import FabAirflowSecurityManagerOverride
    from flask_appbuilder.security.manager import AUTH_OAUTH

    AUTH_TYPE = AUTH_OAUTH
    AUTH_USER_REGISTRATION = True
    AUTH_ROLES_SYNC_AT_LOGIN = True

    AUTH_ROLES_MAPPING = {
        "Azure-Admins": ["Admin"],
        "Azure-Users": ["User"],
        "Azure-Viewers": ["Viewer"],
    }

    OAUTH_PROVIDERS = [
        {
            "name": "azure",
            "icon": "fa-windows",
            "token_key": "access_token",
            "remote_app": {
                "client_id": "<your-client-id>",
                "client_secret": "<your-client-secret>",
                "api_base_url": "https://graph.microsoft.com/v1.0/",
                "client_kwargs": {"scope": "openid email profile"},
                "access_token_url": "https://login.microsoftonline.com/<your-tenant-id>/oauth2/v2.0/token",
                "authorize_url": "https://login.microsoftonline.com/<your-tenant-id>/oauth2/v2.0/authorize",
                "request_token_url": None,
            },
        }
    ]


    class AzureAdSecurityManager(FabAirflowSecurityManagerOverride):
        def get_oauth_user_info(self, provider, response):
            if provider != "azure":
                return {}

            groups = response.get("groups", [])
            roles = response.get("roles", [])

            return {
                "username": response.get("preferred_username"),
                "email": response.get("email"),
                "first_name": response.get("given_name"),
                "last_name": response.get("family_name"),
                "role_keys": groups or roles,
            }


    SECURITY_MANAGER_CLASS = AzureAdSecurityManager

.. note::

   * Azure AD group or role claims must be explicitly enabled in the application
     registration (for example via ``groupMembershipClaims``).
   * Depending on tenant configuration, group claims may be returned as IDs
     rather than display names.
   * For large group memberships, querying Microsoft Graph may be required
     instead of relying solely on token claims.

.. figure:: /img/azure-ad-authentication.jpeg
   :alt: Azure AD app registration authentication settings

   Azure AD app registration authentication configuration showing the redirect URI
   (``http://localhost:8080/auth/oauth-authorized/azure``) required for Airflow OAuth
   integration.

Airflow builds the redirect URI from the request it receives. When a reverse proxy terminates TLS, that
request uses ``http``, so the redirect URI starts with ``http://`` and does not match an ``https://`` URI
registered with the provider. Make the proxy send ``X-Forwarded-Proto``, then do one of the following:

* Run the API server with ``--proxy-headers``. If the proxy runs on another host, also set the
  ``FORWARDED_ALLOW_IPS`` environment variable to the proxy addresses, because the API server trusts these
  headers only from ``127.0.0.1`` by default. See :doc:`apache-airflow:howto/run-behind-proxy`.
* Set ``[fab] enable_proxy_fix`` to ``True``. ``[fab] proxy_fix_x_proto`` must match the number of values
  in the ``X-Forwarded-Proto`` header that reaches Airflow, not the number of proxies: when the header has
  fewer values, it is ignored. Keep the default of ``1`` when the front proxy overwrites the header, as
  ``proxy_set_header X-Forwarded-Proto $scheme`` does in nginx. Set it to the number of proxies only when
  every proxy appends to the header.

  ``[fab] proxy_fix_x_port`` defaults to ``0``, so ``ProxyFix`` keeps any port from the ``Host`` header
  and ignores ``X-Forwarded-Port``. Set it to ``1`` only when the proxy sends the public port clients use
  in ``X-Forwarded-Port``. Some gateways, such as Kubernetes Gateway API implementations, send their
  internal listener port instead; trusting it makes ``Host`` differ from the browser's URL, and Flask-WTF
  rejects POST requests such as login with ``The referrer does not match the host``. Leaving the default
  of ``0`` lets the public port from ``Host`` or the browser's referrer take precedence.

.. figure:: /img/azure-ad-token-claims.jpeg
   :alt: Azure AD token configuration with group or role claims enabled

   Azure AD app registration token configuration showing the ``groups`` optional claim
   enabled, which allows Azure AD group or role information to be included in the token
   and mapped to Airflow RBAC roles.

Example using team based Authorization with KeyCloak
''''''''''''''''''''''''''''''''''''''''''''''''''''''''
Here is an example of what you might have in your webserver_config.py:

.. code-block:: python

  import logging
  from base64 import b64decode

  import jwt
  import requests
  from cryptography.hazmat.primitives import serialization
  from flask_appbuilder.security.manager import AUTH_OAUTH

  from airflow.providers.fab.auth_manager.security_manager.override import FabAirflowSecurityManagerOverride

  log = logging.getLogger(__name__)

  AUTH_TYPE = AUTH_OAUTH
  AUTH_USER_REGISTRATION = True
  AUTH_ROLES_SYNC_AT_LOGIN = True
  AUTH_USER_REGISTRATION_ROLE = "Viewer"
  OIDC_ISSUER = "https://sso.keycloak.me/realms/airflow"

  # Make sure you create these role on Keycloak
  AUTH_ROLES_MAPPING = {
      "Viewer": ["Viewer"],
      "Admin": ["Admin"],
      "User": ["User"],
      "Public": ["Public"],
      "Op": ["Op"],
  }

  OAUTH_PROVIDERS = [
      {
          "name": "keycloak",
          "icon": "fa-key",
          "token_key": "access_token",
          "remote_app": {
              "client_id": "airflow",
              "client_secret": "xxx",
              "server_metadata_url": "https://sso.keycloak.me/realms/airflow/.well-known/openid-configuration",
              "api_base_url": "https://sso.keycloak.me/realms/airflow/protocol/openid-connect",
              "client_kwargs": {"scope": "email profile"},
              "access_token_url": "https://sso.keycloak.me/realms/airflow/protocol/openid-connect/token",
              "authorize_url": "https://sso.keycloak.me/realms/airflow/protocol/openid-connect/auth",
              "request_token_url": None,
          },
      }
  ]

  # Fetch public key
  req = requests.get(OIDC_ISSUER)
  key_der_base64 = req.json()["public_key"]
  key_der = b64decode(key_der_base64.encode())
  public_key = serialization.load_der_public_key(key_der)


  class CustomSecurityManager(FabAirflowSecurityManagerOverride):
      def get_oauth_user_info(self, provider, response):
          if provider == "keycloak":
              token = response["access_token"]
              me = jwt.decode(token, public_key, algorithms=["HS256", "RS256"], audience="account")

              # Extract roles from resource access
              realm_access = me.get("realm_access", {})
              groups = realm_access.get("roles", [])

              log.info("groups: {0}".format(groups))

              if not groups:
                  groups = ["Viewer"]

              userinfo = {
                  "username": me.get("preferred_username"),
                  "email": me.get("email"),
                  "first_name": me.get("given_name"),
                  "last_name": me.get("family_name"),
                  "role_keys": groups,
              }

              log.info("user info: {0}".format(userinfo))

              return userinfo
          else:
              return {}


  # Make sure to replace this with your own implementation of AirflowSecurityManager class
  SECURITY_MANAGER_CLASS = CustomSecurityManager
