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

FAB auth manager UI security options
====================================

.. note::
    This guide only applies to FAB auth manager UI pages. These pages are accessible under category "Security" in the
    menu.

Sensitive Variable fields
-------------------------

Variable values that are deemed "sensitive" based on the variable name will be masked in the UI automatically.
See :ref:`security:mask-sensitive-values` for more details.

SSL
---

SSL can be enabled by providing a certificate and key. Once enabled, be sure to use
"https://" in your browser.

.. code-block:: ini

    [webserver]
    web_server_ssl_cert = <path to cert>
    web_server_ssl_key = <path to key>

Enabling SSL will not automatically change the web server port. If you want to use the
standard port 443, you'll need to configure that too. Be aware that super user privileges
(or cap_net_bind_service on Linux) are required to listen on port 443.

.. code-block:: ini

    # Optionally, set the server to listen on the standard SSL port.
    web_server_port = 443
    base_url = http://<hostname or IP>:443

Enable CeleryExecutor with SSL. Ensure you properly generate client and server
certs and keys.

.. code-block:: ini

    [celery]
    ssl_active = True
    ssl_key = <path to key>
    ssl_cert = <path to cert>
    ssl_cacert = <path to cacert>

Rate limiting
-------------

The FAB auth manager limits the number of login attempts from one client address in a given time window,
using `Flask-Limiter <https://flask-limiter.readthedocs.io/en/stable/>`_. ``[fab] auth_rate_limited`` turns
it on or off (on by default), and ``[fab] auth_rate_limit`` sets the limit (by default 5 requests per 40 second
fixed window). If ``[fab] auth_rate_limit`` is not a valid limit, the API server does not start. The limit
applies to the ``POST`` requests of:

* the login form, ``/auth/login/``, where every request counts;
* the token endpoints, ``/auth/token`` and ``/auth/token/cli``, which share one counter and count only failed
  logins;
* the Flask-AppBuilder security API login, ``/auth/api/v1/security/login``, which counts only failed logins.

Each of these three has its own counter, so a client can make up to the limit in each of them. Scripts that
log in to the API often are not limited as long as their logins succeed. The API logins are checked against
the limit before the password is, and counted once they fail, so logins sent at the same time can together go
over the limit, up to the number of requests the API server handles at once.

By default the counters are kept in the memory of each API server process, so with ``[api] workers`` set to 4
and requests spread randomly across them, the effective limit is about 5 x 4 = 20 requests per 40 second
window, and it grows again with each API server. You can share the counters between the processes by
setting the ``RATELIMIT_*`` configuration settings in ``webserver_config.py``.
For example, to use Redis as a rate limit storage you can use the following configuration (you need
to set ``redis_host`` to your Redis instance)

.. code-block:: python

    RATELIMIT_STORAGE_URI = "redis://redis_host:6379/0"

You can also configure other rate limit settings in ``webserver_config.py`` - for more details, see the
`Flask Limiter rate limit configuration <https://flask-limiter.readthedocs.io/en/stable/configuration.html>`_.
The token endpoints use ``RATELIMIT_STORAGE_URI``, ``RATELIMIT_STORAGE_OPTIONS``, ``RATELIMIT_KEY_PREFIX`` and
``RATELIMIT_SWALLOW_ERRORS``, but not ``RATELIMIT_KEY_FUNC``: they always count by the client address the API
server sees. They fail when the storage is unreachable unless ``RATELIMIT_SWALLOW_ERRORS`` is set, and such an
error does not switch them to the in-memory fallback storage.

Behind a reverse proxy, the API server sees the address of the proxy for every request, so all clients share
one counter. Run the API server with ``--proxy-headers`` and set the ``FORWARDED_ALLOW_IPS`` environment
variable to the addresses of your proxies, as described in :doc:`apache-airflow:howto/run-behind-proxy`. The
API server then counts by the client address that your proxies send in ``X-Forwarded-For``.

Any client can send ``X-Forwarded-For``, so trust it only from your proxies. A client whose header is trusted
can send a different address with each login and is never limited. With ``FORWARDED_ALLOW_IPS`` set to ``*``,
or not set while ``[api] server_type`` is ``gunicorn``, the API server takes the first address in the header,
which a client can choose unless your proxies replace the header rather than add to it, or the client can
reach the API server directly. Before Airflow 3.3.2, ``gunicorn`` trusts every client when ``--proxy-headers``
is set, whatever ``FORWARDED_ALLOW_IPS`` is.

This limit makes password guessing slower, but it is not a replacement for the rate limiting that the
Deployment Manager applies in front of Airflow, as described in
:doc:`apache-airflow:security/security_model`.
