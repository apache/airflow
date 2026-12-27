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

Email backend
=============

:mod:`airflow.providers.smtp.utils.emailer` sends email over SMTP. SMTP server
settings are read from the ``[smtp]`` configuration section, unless the Airflow
Connection given by ``conn_id`` (``smtp_default`` by default) sets a host: then the
Connection's host, port and ``disable_tls``/``disable_ssl``/``timeout``/``retry_limit``
extras take precedence, as they do for
:class:`~airflow.providers.smtp.hooks.smtp.SmtpHook`, so a missing ``disable_ssl``
means SSL is on and STARTTLS on port 587 needs ``disable_ssl: true``. The login and
password always come from the Connection; a Connection without a host only supplies
credentials and leaves the ``[smtp]`` transport settings in place. If that Connection
does not exist, the email is sent without authentication.

To send Airflow's email notifications through this module, set:

.. code-block:: ini

    [email]
    email_backend = airflow.providers.smtp.utils.emailer.send_email_smtp

Like :class:`~airflow.providers.smtp.hooks.smtp.SmtpHook`, this module prefers the
SMTP Connection's server settings when the Connection sets a host, and otherwise
falls back to the ``[smtp]`` configuration section.
