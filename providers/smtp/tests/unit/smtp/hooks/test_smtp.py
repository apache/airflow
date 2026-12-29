#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import asyncio
import json
import os
import smtplib
import ssl
import tempfile
from contextlib import nullcontext
from email.mime.application import MIMEApplication
from unittest import mock
from unittest.mock import AsyncMock, Mock, call, patch

import aiosmtplib
import pytest

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.smtp.hooks.smtp import SmtpHook, build_xoauth2_string

from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS

if AIRFLOW_V_3_1_PLUS:
    from airflow.sdk import Connection
else:
    from airflow.models.connection import Connection  # type: ignore[assignment]

smtplib_string = "airflow.providers.smtp.hooks.smtp.smtplib"

FROM_EMAIL = "from@example.com"
TO_EMAIL = "to@example.com"
TEST_EMAILS = [FROM_EMAIL, TO_EMAIL]

CONN_TYPE = "smtp"
SMTP_HOST = "smtp.example.com"
SMTP_LOGIN = "smtp_user"
SMTP_PASSWORD = "smtp_password"
ACCESS_TOKEN = "test-token"

CONN_ID_DEFAULT = "smtp_default"
CONN_ID_NONSSL = "smtp_nonssl"
CONN_ID_0_RETRIES = "smtp_0_retries"
CONN_ID_SSL_EXTRA = "smtp_ssl_extra"
CONN_ID_OAUTH = "smtp_oauth2"

DEFAULT_PORT = 465
NONSSL_PORT = 587

DEFAULT_TIMEOUT = 30
DEFAULT_RETRY_LIMIT = 5

TEST_SUBJECT = "test subject"
TEST_BODY = "<html>Test</html>"

SERVER_DISCONNECTED_ERROR = aiosmtplib.errors.SMTPServerDisconnected("Server disconnected")


def _create_fake_smtp(mock_smtplib, use_ssl=True):
    if use_ssl:
        mock_conn = Mock(spec=smtplib.SMTP_SSL)
        mock_smtplib.SMTP_SSL.return_value = mock_conn
    else:
        mock_conn = Mock(spec=smtplib.SMTP)
        mock_smtplib.SMTP.return_value = mock_conn

    mock_conn.close.return_value = ("OK", [])

    return mock_conn


class TestSmtpHook:
    @pytest.mark.parametrize("close_fails", [False, True])
    @patch("smtplib.SMTP_SSL", autospec=True)
    def test_reconnect_after_context_exit(self, mock_smtp_ssl, close_fails):
        clients = [mock.create_autospec(smtplib.SMTP, instance=True) for _ in range(2)]
        mock_smtp_ssl.side_effect = clients
        if close_fails:
            clients[0].close.side_effect = OSError("Close failed")
        hook = SmtpHook()

        with pytest.raises(OSError, match="Close failed") if close_fails else nullcontext():
            with hook:
                hook.send_email_smtp(to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY)

        with hook:
            hook.send_email_smtp(to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY)

        assert mock_smtp_ssl.call_count == 2
        for client in clients:
            client.sendmail.assert_called_once()
            client.close.assert_called_once()

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_DEFAULT,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=DEFAULT_PORT,
                extra=json.dumps(dict(from_email=FROM_EMAIL)),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_NONSSL,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=NONSSL_PORT,
                extra=json.dumps(dict(disable_ssl=True, from_email=FROM_EMAIL)),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_0_RETRIES,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=NONSSL_PORT,
                extra=json.dumps(dict(from_email=FROM_EMAIL, retry_limit=0, disable_ssl=True)),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_OAUTH,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=NONSSL_PORT,
                extra=json.dumps(dict(disable_ssl=True, from_email=FROM_EMAIL, access_token=ACCESS_TOKEN)),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_SSL_EXTRA,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=None,
                password="None",
                port=DEFAULT_PORT,
                extra=json.dumps(dict(use_ssl=True, ssl_context="none", from_email=FROM_EMAIL)),
            )
        )

    @pytest.mark.parametrize(
        ("conn_id", "use_ssl", "expected_port", "create_context"),
        [
            pytest.param(CONN_ID_DEFAULT, True, DEFAULT_PORT, True, id="ssl-connection"),
            pytest.param(CONN_ID_NONSSL, False, NONSSL_PORT, False, id="non-ssl-connection"),
            pytest.param(CONN_ID_0_RETRIES, False, NONSSL_PORT, False, id="0-retries-connection"),
        ],
    )
    @patch(smtplib_string)
    @patch("ssl.create_default_context")
    def test_connect_and_disconnect(
        self, create_default_context, mock_smtplib, conn_id, use_ssl, expected_port, create_context
    ):
        """Test sync connection with different configurations."""
        mock_conn = _create_fake_smtp(mock_smtplib, use_ssl=use_ssl)

        smtp_hook = SmtpHook(smtp_conn_id=conn_id)
        assert smtp_hook._smtp_client is None
        with smtp_hook:
            assert smtp_hook._smtp_client is not None

        if create_context:
            assert create_default_context.called
            mock_smtplib.SMTP_SSL.assert_called_once_with(
                host=SMTP_HOST,
                port=expected_port,
                timeout=DEFAULT_TIMEOUT,
                context=create_default_context.return_value,
            )
        else:
            mock_smtplib.SMTP.assert_called_once_with(
                host=SMTP_HOST,
                port=expected_port,
                timeout=DEFAULT_TIMEOUT,
            )

        mock_conn.login.assert_called_once_with(SMTP_LOGIN, SMTP_PASSWORD)
        assert mock_conn.close.call_count == 1

    @pytest.mark.parametrize("failed_step", ["starttls", "ehlo", "login", "auth"])
    @pytest.mark.parametrize("cleanup_fails", [False, True])
    def test_discards_failed_setup(self, failed_step, cleanup_fails):
        failed_client = mock.create_autospec(smtplib.SMTP, instance=True)
        healthy_client = mock.create_autospec(smtplib.SMTP, instance=True)
        setup_error = OSError("setup failed")
        getattr(failed_client, failed_step).side_effect = setup_error
        if cleanup_fails:
            failed_client.close.side_effect = OSError("cleanup failed")
        hook = SmtpHook(CONN_ID_NONSSL, auth_type="oauth2" if failed_step == "auth" else "basic")
        hook._access_token = ACCESS_TOKEN

        with mock.patch.object(
            SmtpHook, "_build_client", autospec=True, side_effect=[failed_client, healthy_client]
        ) as build_client:
            with pytest.raises(OSError, match="setup failed") as exc:
                hook.get_conn()

            assert exc.value is setup_error
            assert hook._smtp_client is None
            failed_client.close.assert_called_once_with()
            assert hook.get_conn() is hook
            assert hook._smtp_client is healthy_client
            assert hook.get_conn() is hook
            assert build_client.call_count == 2
            healthy_client.close.assert_not_called()
            healthy_client.starttls.assert_called_once()
            healthy_client.ehlo.assert_called_once_with()
            if failed_step == "auth":
                healthy_client.auth.assert_called_once()
            else:
                healthy_client.login.assert_called_once_with(SMTP_LOGIN, SMTP_PASSWORD)

    @pytest.mark.parametrize(
        ("port", "query", "use_ssl", "use_starttls"),
        [
            pytest.param(465, "disable_ssl=false&disable_tls=false", True, False, id="both-false"),
            pytest.param(587, "disable_ssl=true&disable_tls=false", False, True, id="starttls-only"),
            pytest.param(465, "disable_ssl=False&disable_tls=True", True, False, id="ssl-only-capitalized"),
            pytest.param(587, "disable_ssl=1&disable_tls=0", False, True, id="numeric"),
            pytest.param(465, "disable_ssl=unknown", True, False, id="unknown-keeps-ssl"),
            pytest.param(
                587, "disable_ssl=true&disable_tls=unknown", False, True, id="unknown-keeps-starttls"
            ),
        ],
    )
    @patch(smtplib_string, autospec=True)
    def test_encryption_extras_from_uri(self, mock_smtplib, monkeypatch, port, query, use_ssl, use_starttls):
        monkeypatch.setenv("AIRFLOW_CONN_SMTP_URI", f"smtp://user:password@{SMTP_HOST}:{port}/?{query}")
        mock_conn = _create_fake_smtp(mock_smtplib, use_ssl=use_ssl)

        with SmtpHook("smtp_uri"):
            assert mock_smtplib.SMTP_SSL.called is use_ssl
            assert mock_smtplib.SMTP.called is not use_ssl
            assert mock_conn.starttls.called is use_starttls

    @patch(smtplib_string)
    def test_get_email_address_single_email(self, mock_smtplib):
        with SmtpHook() as smtp_hook:
            assert smtp_hook._get_email_address_list(FROM_EMAIL) == [FROM_EMAIL]

    @pytest.mark.parametrize(
        "email_input",
        [
            pytest.param(f"{FROM_EMAIL}, {TO_EMAIL}", id="comma_separated"),
            pytest.param(f"{FROM_EMAIL}; {TO_EMAIL}", id="semicolon_separated"),
            pytest.param([FROM_EMAIL, TO_EMAIL], id="list_input"),
            pytest.param((FROM_EMAIL, TO_EMAIL), id="tuple_input"),
        ],
    )
    @patch(smtplib_string)
    def test_get_email_address_parsing(self, mock_smtplib, email_input):
        with SmtpHook() as smtp_hook:
            assert smtp_hook._get_email_address_list(email_input) == TEST_EMAILS

    @pytest.mark.parametrize(
        "invalid_input",
        [
            pytest.param(1, id="invalid_scalar_type"),
            pytest.param([FROM_EMAIL, 2], id="invalid_type_in_list"),
        ],
    )
    @patch(smtplib_string)
    def test_get_email_address_invalid_types(self, mock_smtplib, invalid_input):
        with pytest.raises(TypeError):
            with SmtpHook() as smtp_hook:
                smtp_hook._get_email_address_list(invalid_input)

    @patch(smtplib_string)
    def test_build_mime_message(self, mock_smtplib):
        mail_from = FROM_EMAIL
        mail_to = TO_EMAIL
        subject = TEST_SUBJECT
        html_content = TEST_BODY
        custom_headers = {"Reply-To": "reply_to@example.com"}
        with SmtpHook() as smtp_hook:
            msg, recipients = smtp_hook._build_mime_message(
                mail_from=mail_from,
                to=mail_to,
                subject=subject,
                html_content=html_content,
                custom_headers=custom_headers,
            )

        assert "From" in msg
        assert "To" in msg
        assert "Subject" in msg
        assert "Reply-To" in msg
        assert [mail_to] == recipients
        assert msg["To"] == ",".join(recipients)

    @patch(smtplib_string)
    def test_build_mime_message_escapes_attachment_filename(self, mock_smtplib, tmp_path):
        # A quote in the filename must not break out of the quoted
        # Content-Disposition value and inject extra parameters.
        malicious = 'report.txt"; x-evil="1'
        attachment = tmp_path / malicious
        attachment.write_bytes(b"data")
        with SmtpHook() as smtp_hook:
            msg, _ = smtp_hook._build_mime_message(
                mail_from=FROM_EMAIL,
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                files=[os.fspath(attachment)],
            )

        part = msg.get_payload()[-1]
        assert part.get_filename() == malicious
        assert "x-evil" not in dict(part.get_params(header="Content-Disposition"))

    @patch(smtplib_string)
    def test_send_smtp(self, mock_smtplib):
        mock_send_mime = mock_smtplib.SMTP_SSL().sendmail
        with SmtpHook() as smtp_hook, tempfile.NamedTemporaryFile() as attachment:
            attachment.write(b"attachment")
            attachment.seek(0)
            smtp_hook.send_email_smtp(
                to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY, files=[attachment.name]
            )
            assert mock_send_mime.called
            _, call_args = mock_send_mime.call_args
            assert call_args["from_addr"] == FROM_EMAIL
            assert call_args["to_addrs"] == [TO_EMAIL]
            msg = call_args["msg"]
            assert f"Subject: {TEST_SUBJECT}" in msg
            assert f"From: {FROM_EMAIL}" in msg
            filename = 'attachment; filename="' + os.path.basename(attachment.name) + '"'
            assert filename in msg
            mimeapp = MIMEApplication("attachment")
            assert mimeapp.get_payload() in msg

    @patch("airflow.providers.smtp.hooks.smtp.SmtpHook.get_connection")
    @patch(smtplib_string)
    def test_hook_conn(self, mock_smtplib, mock_hook_conn):
        mock_conn = Mock()
        mock_conn.login = SMTP_LOGIN
        mock_conn.password = SMTP_PASSWORD
        mock_conn.extra_dejson = {"disable_ssl": False}
        mock_hook_conn.return_value = mock_conn
        smtp_client_mock = mock_smtplib.SMTP_SSL()
        with SmtpHook() as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                from_email=FROM_EMAIL,
            )

            mock_hook_conn.assert_called_with(CONN_ID_DEFAULT)
            smtp_client_mock.login.assert_called_once_with(SMTP_LOGIN, SMTP_PASSWORD)
            smtp_client_mock.sendmail.assert_called_once()
        assert smtp_client_mock.close.called

    @pytest.mark.parametrize(
        ("conn_id", "ssl_context", "create_context_called", "use_default_context"),
        [
            pytest.param(CONN_ID_DEFAULT, "default", True, True, id="default_context"),
            pytest.param(CONN_ID_SSL_EXTRA, "none", False, False, id="none_context"),
            pytest.param(CONN_ID_DEFAULT, "default", True, True, id="explicit_default_context"),
        ],
    )
    @patch("smtplib.SMTP_SSL")
    @patch("smtplib.SMTP")
    @patch("ssl.create_default_context")
    def test_send_mime_ssl_context(
        self,
        create_default_context,
        mock_smtp,
        mock_smtp_ssl,
        conn_id,
        ssl_context,
        create_context_called,
        use_default_context,
    ):
        mock_smtp_ssl.return_value = Mock()

        with SmtpHook(conn_id) as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY, from_email=FROM_EMAIL
            )

        assert not mock_smtp.called
        if use_default_context:
            assert create_default_context.called
            expected_context = create_default_context.return_value
        else:
            create_default_context.assert_not_called()
            expected_context = None

        mock_smtp_ssl.assert_called_once_with(
            host=SMTP_HOST, port=DEFAULT_PORT, timeout=DEFAULT_TIMEOUT, context=expected_context
        )

    @patch("smtplib.SMTP_SSL")
    @patch("smtplib.SMTP")
    @patch("ssl.create_default_context")
    def test_send_mime_ssl(self, create_default_context, mock_smtp, mock_smtp_ssl):
        mock_smtp_ssl.return_value = Mock()

        with SmtpHook() as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                from_email=FROM_EMAIL,
            )

        assert not mock_smtp.called
        assert create_default_context.called
        mock_smtp_ssl.assert_called_once_with(
            host=SMTP_HOST,
            port=DEFAULT_PORT,
            timeout=DEFAULT_TIMEOUT,
            context=create_default_context.return_value,
        )

    @patch("smtplib.SMTP_SSL")
    @patch("smtplib.SMTP")
    def test_send_mime_nossl(self, mock_smtp, mock_smtp_ssl):
        mock_smtp.return_value = Mock()

        with SmtpHook(smtp_conn_id=CONN_ID_NONSSL) as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY, from_email=FROM_EMAIL
            )

        assert not mock_smtp_ssl.called
        mock_smtp.assert_called_once_with(host=SMTP_HOST, port=NONSSL_PORT, timeout=DEFAULT_TIMEOUT)

    @patch("smtplib.SMTP")
    def test_send_mime_noauth(self, mock_smtp, create_connection_without_db):
        mock_smtp.return_value = Mock()
        conn = Connection(
            conn_id="smtp_noauth",
            conn_type=CONN_TYPE,
            host=SMTP_HOST,
            login=None,
            password="None",
            port=NONSSL_PORT,
            extra=json.dumps(dict(disable_ssl=True, from_email=FROM_EMAIL)),
        )
        create_connection_without_db(conn)
        with SmtpHook(smtp_conn_id="smtp_noauth") as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                from_email=FROM_EMAIL,
            )
        mock_smtp.assert_called_once_with(host=SMTP_HOST, port=NONSSL_PORT, timeout=DEFAULT_TIMEOUT)
        assert not mock_smtp.login.called

    @patch("smtplib.SMTP_SSL")
    @patch("smtplib.SMTP")
    def test_send_mime_dryrun(self, mock_smtp, mock_smtp_ssl):
        with SmtpHook() as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                dryrun=True,
            )

        assert not mock_smtp.sendmail.called
        assert not mock_smtp_ssl.sendmail.called

    @patch("smtplib.SMTP_SSL")
    def test_send_mime_ssl_complete_failure(self, mock_smtp_ssl):
        mock_smtp_ssl().sendmail.side_effect = smtplib.SMTPServerDisconnected()

        with SmtpHook() as smtp_hook:
            with pytest.raises(smtplib.SMTPServerDisconnected):
                smtp_hook.send_email_smtp(
                    to=TO_EMAIL,
                    subject=TEST_SUBJECT,
                    html_content=TEST_BODY,
                )

        assert mock_smtp_ssl().sendmail.call_count == DEFAULT_RETRY_LIMIT + 1

    @patch("email.message.Message.as_string")
    @patch("smtplib.SMTP_SSL")
    def test_send_mime_partial_failure(self, mock_smtp_ssl, mime_message_mock):
        mime_message_mock.return_value = "msg"
        final_mock = Mock()
        side_effects = [smtplib.SMTPServerDisconnected(), smtplib.SMTPServerDisconnected(), final_mock]
        mock_smtp_ssl.side_effect = side_effects
        with SmtpHook() as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
            )
        assert mock_smtp_ssl.call_count == side_effects.index(final_mock) + 1
        assert not final_mock.starttls.called
        final_mock.sendmail.assert_called_once_with(from_addr=FROM_EMAIL, to_addrs=[TO_EMAIL], msg="msg")
        assert final_mock.close.called

    @patch("smtplib.SMTP_SSL")
    @patch("ssl.create_default_context")
    def test_send_mime_custom_timeout_retrylimit(
        self, create_default_context, mock_smtp_ssl, create_connection_without_db
    ):
        mock_smtp_ssl().sendmail.side_effect = smtplib.SMTPServerDisconnected()
        custom_retry_limit = 10
        custom_timeout = 60
        fake_conn = Connection(
            conn_id="mock_conn",
            conn_type=CONN_TYPE,
            host=SMTP_HOST,
            login=SMTP_LOGIN,
            password=SMTP_PASSWORD,
            port=DEFAULT_PORT,
            extra=json.dumps(
                dict(from_email=FROM_EMAIL, timeout=custom_timeout, retry_limit=custom_retry_limit)
            ),
        )
        create_connection_without_db(fake_conn)

        with SmtpHook(smtp_conn_id="mock_conn") as smtp_hook:
            with pytest.raises(smtplib.SMTPServerDisconnected):
                smtp_hook.send_email_smtp(to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY)

        expected_call = call(
            host=fake_conn.host,
            port=fake_conn.port,
            timeout=fake_conn.extra_dejson["timeout"],
            context=create_default_context.return_value,
        )
        assert expected_call in mock_smtp_ssl.call_args_list
        assert create_default_context.called
        assert mock_smtp_ssl().sendmail.call_count == custom_retry_limit + 1

    @patch(smtplib_string)
    def test_oauth2_auth_called(self, mock_smtplib):
        mock_conn = _create_fake_smtp(mock_smtplib, use_ssl=False)

        with SmtpHook(smtp_conn_id=CONN_ID_OAUTH, auth_type="oauth2") as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                from_email=FROM_EMAIL,
            )

        assert mock_conn.auth.called
        args, _ = mock_conn.auth.call_args
        assert args[0] == "XOAUTH2"
        assert build_xoauth2_string(SMTP_LOGIN, ACCESS_TOKEN) == args[1]()

    @patch(smtplib_string)
    def test_oauth2_missing_token_raises(self, mock_smtplib, create_connection_without_db):
        mock_conn = _create_fake_smtp(mock_smtplib, use_ssl=False)

        create_connection_without_db(
            Connection(
                conn_id="smtp_oauth2_empty",
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=NONSSL_PORT,
                extra=json.dumps(dict(disable_ssl=True, from_email=FROM_EMAIL)),
            )
        )

        with pytest.raises(AirflowException):
            with SmtpHook(smtp_conn_id="smtp_oauth2_empty", auth_type="oauth2") as h:
                h.send_email_smtp(
                    to=TO_EMAIL,
                    subject=TEST_SUBJECT,
                    html_content=TEST_BODY,
                    from_email=FROM_EMAIL,
                )

        assert not mock_conn.auth.called

    @patch(smtplib_string)
    def test_oauth2_uses_auth_type_property(self, mock_smtplib, create_connection_without_db):
        """Test that get_conn reads auth_type from connection extras, not just __init__ arg."""
        mock_conn = _create_fake_smtp(mock_smtplib, use_ssl=False)

        create_connection_without_db(
            Connection(
                conn_id="smtp_oauth2_extra",
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=NONSSL_PORT,
                extra=json.dumps(
                    dict(
                        disable_ssl=True,
                        from_email=FROM_EMAIL,
                        auth_type="oauth2",
                        access_token=ACCESS_TOKEN,
                    )
                ),
            )
        )

        # Note: auth_type NOT passed to constructor -- should be read from extras
        with SmtpHook(smtp_conn_id="smtp_oauth2_extra") as smtp_hook:
            smtp_hook.send_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                from_email=FROM_EMAIL,
            )

        assert mock_conn.auth.called
        args, _ = mock_conn.auth.call_args
        assert args[0] == "XOAUTH2"

    @patch(smtplib_string)
    def test_ehlo_called_after_starttls(self, mock_smtplib):
        """Test that ehlo() is called after starttls() to re-establish session state."""
        mock_conn = _create_fake_smtp(mock_smtplib, use_ssl=False)
        manager = Mock()
        mock_conn.starttls = manager.starttls
        mock_conn.ehlo = manager.ehlo
        mock_conn.login = manager.login

        with SmtpHook(smtp_conn_id=CONN_ID_NONSSL):
            pass

        # Verify ehlo is called after starttls and before login,
        # and starttls is invoked with an SSL context so certificate validation
        # happens on the TLS upgrade.
        assert len(manager.mock_calls) == 3
        starttls_call, ehlo_call, login_call = manager.mock_calls
        assert starttls_call[0] == "starttls"
        assert isinstance(starttls_call.kwargs.get("context"), ssl.SSLContext)
        assert ehlo_call == call.ehlo()
        assert login_call == call.login(SMTP_LOGIN, SMTP_PASSWORD)

    @pytest.mark.parametrize(
        ("noop_response", "expected_result"),
        [
            pytest.param(
                (250, b"2.0.0 Ok"),
                (True, "Connection successfully tested"),
                id="success",
            ),
            pytest.param(
                (421, b"4.3.0 Service not available"),
                (False, "Failed to establish connection"),
                id="failure",
            ),
        ],
    )
    @patch(smtplib_string)
    def test_test_connection_handles_noop_responses(self, mock_smtplib, noop_response, expected_result):
        mock_conn = _create_fake_smtp(mock_smtplib)
        mock_conn.noop.return_value = noop_response
        hook = SmtpHook()

        assert hook.test_connection() == expected_result
        mock_conn.noop.assert_called_once_with()
        mock_conn.close.assert_called_once_with()
        assert hook._smtp_client is None

    @patch(smtplib_string, autospec=True)
    def test_test_connection_closes_client_after_noop_error(self, mock_smtplib):
        mock_conn = _create_fake_smtp(mock_smtplib)
        mock_conn.noop.side_effect = OSError("NOOP failed")
        hook = SmtpHook()

        assert hook.test_connection() == (False, "NOOP failed")
        mock_conn.close.assert_called_once_with()
        assert hook._smtp_client is None

    @patch(smtplib_string, autospec=True)
    def test_test_connection_keeps_already_open_connection_usable(self, mock_smtplib):
        mock_conn = _create_fake_smtp(mock_smtplib)
        mock_conn.noop.return_value = (250, b"2.0.0 Ok")
        hook = SmtpHook()

        with hook:
            assert hook.test_connection() == (True, "Connection successfully tested")
            mock_conn.close.assert_not_called()
            hook.send_email_smtp(to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY)
            mock_conn.sendmail.assert_called_once()

        mock_conn.noop.assert_called_once_with()
        mock_conn.close.assert_called_once_with()
        assert hook._smtp_client is None

    def test_test_connection_does_not_disturb_open_async_connection(self):
        client = mock.create_autospec(aiosmtplib.SMTP, instance=True)
        hook = SmtpHook()
        hook._smtp_client = client

        assert hook.test_connection() == (
            False,
            "An async SMTP connection is already open; use atest_connection() to test it",
        )
        client.noop.assert_not_called()
        assert hook._smtp_client is client


@pytest.mark.asyncio
@pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="Async support was added to BaseNotifier in 3.1.0")
class TestSmtpHookAsync:
    """Tests for async functionality in SmtpHook."""

    @pytest.mark.parametrize(
        ("response_code", "noop_error", "expected_result"),
        [
            pytest.param(250, None, (True, "Async connection successfully tested"), id="success"),
            pytest.param(421, None, (False, "Connection test failed with code: 421"), id="failure"),
            pytest.param(250, OSError("NOOP failed"), (False, "NOOP failed"), id="noop-error"),
        ],
    )
    @patch.object(SmtpHook, "_abuild_client", autospec=True)
    async def test_atest_connection_closes_client(
        self, build_client, mock_get_connection, response_code, noop_error, expected_result
    ):
        client = mock.create_autospec(aiosmtplib.SMTP, instance=True)
        client.noop.return_value = aiosmtplib.response.SMTPResponse(response_code, "response")
        client.noop.side_effect = noop_error
        build_client.return_value = client
        hook = SmtpHook()

        assert await hook.atest_connection() == expected_result
        client.noop.assert_awaited_once_with()
        client.quit.assert_awaited_once_with()
        assert hook._smtp_client is None

    @patch.object(SmtpHook, "_abuild_client", autospec=True)
    async def test_atest_connection_keeps_already_open_connection_usable(
        self, build_client, mock_get_connection
    ):
        client = mock.create_autospec(aiosmtplib.SMTP, instance=True)
        client.noop.return_value = aiosmtplib.response.SMTPResponse(250, "response")
        build_client.return_value = client
        hook = SmtpHook()

        async with hook:
            assert await hook.atest_connection() == (True, "Async connection successfully tested")
            client.quit.assert_not_awaited()
            await hook.asend_email_smtp(to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY)
            client.sendmail.assert_awaited_once()

        client.noop.assert_awaited_once_with()
        client.quit.assert_awaited_once_with()
        assert hook._smtp_client is None

    async def test_atest_connection_does_not_disturb_open_sync_connection(self):
        client = Mock(spec=smtplib.SMTP)
        hook = SmtpHook()
        hook._smtp_client = client

        assert await hook.atest_connection() == (
            False,
            "A sync SMTP connection is already open; use test_connection() to test it",
        )
        client.noop.assert_not_called()
        assert hook._smtp_client is client

    @pytest.mark.parametrize("quit_fails", [False, True])
    async def test_reconnect_after_context_exit(self, mock_get_connection, mocker, quit_fails):
        clients = [self._create_fake_async_smtp(Mock()) for _ in range(2)]
        mock_smtp = mocker.patch("airflow.providers.smtp.hooks.smtp.aiosmtplib.SMTP", side_effect=clients)
        if quit_fails:
            clients[0].quit.side_effect = OSError("Quit failed")
        hook = SmtpHook()

        with pytest.raises(OSError, match="Quit failed") if quit_fails else nullcontext():
            async with hook:
                await hook.asend_email_smtp(to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY)

        async with hook:
            await hook.asend_email_smtp(to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY)

        assert mock_smtp.call_count == 2
        for client in clients:
            client.sendmail.assert_awaited_once()
            client.quit.assert_awaited_once()

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_DEFAULT,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=DEFAULT_PORT,
                extra=json.dumps(dict(from_email=FROM_EMAIL, ssl_context="default")),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_NONSSL,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=NONSSL_PORT,
                extra=json.dumps(dict(disable_ssl=True, from_email=FROM_EMAIL)),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_0_RETRIES,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=NONSSL_PORT,
                extra=json.dumps(dict(from_email=FROM_EMAIL, retry_limit=0, disable_ssl=True)),
            )
        )

    @pytest.fixture
    def mock_smtp_client(self):
        """Create a mock SMTP client with async capabilities."""
        mock_client = AsyncMock(spec=aiosmtplib.SMTP)
        mock_client.starttls = AsyncMock()
        mock_client.auth_login = AsyncMock()
        mock_client.auth_xoauth2 = AsyncMock()
        mock_client.sendmail = AsyncMock()
        mock_client.quit = AsyncMock()
        return mock_client

    @pytest.fixture
    def mock_smtp(self, mock_smtp_client):
        """Set up the SMTP mock with context manager."""
        with mock.patch("airflow.providers.smtp.hooks.smtp.aiosmtplib.SMTP") as mock_smtp:
            mock_smtp.return_value = mock_smtp_client
            yield mock_smtp

    @pytest.fixture
    def mock_get_connection(self):
        """Mock the async connection retrieval."""
        with mock.patch("airflow.sdk.bases.hook.BaseHook.aget_connection") as mock_conn:

            async def async_get_connection(conn_id):
                from airflow.sdk.definitions.connection import Connection

                return Connection.from_json(os.environ[f"AIRFLOW_CONN_{conn_id.upper()}"])

            mock_conn.side_effect = async_get_connection
            yield mock_conn

    @staticmethod
    def _create_fake_async_smtp(mock_smtp):
        mock_client = AsyncMock(spec=aiosmtplib.SMTP)
        mock_client.starttls = AsyncMock()
        mock_client.auth_login = AsyncMock()
        mock_client.auth_xoauth2 = AsyncMock()
        mock_client.sendmail = AsyncMock()
        mock_client.quit = AsyncMock()
        mock_smtp.return_value = mock_client
        return mock_client

    @pytest.mark.parametrize(
        ("conn_id", "expected_port", "expected_ssl"),
        [
            pytest.param(CONN_ID_NONSSL, NONSSL_PORT, False, id="non-ssl-connection"),
            pytest.param(CONN_ID_DEFAULT, DEFAULT_PORT, True, id="ssl-connection"),
            pytest.param(CONN_ID_0_RETRIES, NONSSL_PORT, False, id="0-retries-connection"),
        ],
    )
    async def test_async_connection(
        self, mock_smtp, mock_smtp_client, mock_get_connection, conn_id, expected_port, expected_ssl
    ):
        """Test async connection with different configurations."""
        smtp_hook = SmtpHook(smtp_conn_id=conn_id)
        assert smtp_hook._smtp_client is None
        async with smtp_hook:
            assert smtp_hook._smtp_client is not None

        mock_smtp.assert_called_once()
        call_kwargs = mock_smtp.call_args.kwargs
        assert call_kwargs["hostname"] == SMTP_HOST
        assert call_kwargs["port"] == expected_port
        assert call_kwargs["timeout"] == DEFAULT_TIMEOUT
        assert call_kwargs["use_tls"] == expected_ssl
        assert call_kwargs["start_tls"] == (None if expected_ssl else True)
        assert isinstance(call_kwargs["tls_context"], ssl.SSLContext)
        mock_smtp_client.starttls.assert_not_awaited()

        assert mock_smtp_client.auth_login.await_count == 1
        mock_smtp_client.auth_login.assert_awaited_once_with(SMTP_LOGIN, SMTP_PASSWORD)

    @pytest.mark.parametrize("failed_step", ["auth_login", "auth_xoauth2"])
    @pytest.mark.parametrize("cleanup_fails", [False, True])
    @pytest.mark.parametrize("setup_error_type", [OSError, asyncio.CancelledError])
    async def test_discards_failed_setup(
        self, mock_get_connection, failed_step, cleanup_fails, setup_error_type
    ):
        failed_client = mock.create_autospec(aiosmtplib.SMTP, instance=True)
        healthy_client = mock.create_autospec(aiosmtplib.SMTP, instance=True)
        setup_error = setup_error_type("setup failed")
        getattr(failed_client, failed_step).side_effect = setup_error
        if cleanup_fails:
            failed_client.close.side_effect = OSError("cleanup failed")
        hook = SmtpHook(CONN_ID_NONSSL, auth_type="oauth2" if failed_step == "auth_xoauth2" else "basic")
        hook._access_token = ACCESS_TOKEN

        with mock.patch.object(
            SmtpHook, "_abuild_client", autospec=True, side_effect=[failed_client, healthy_client]
        ) as build_client:
            with pytest.raises(setup_error_type, match="setup failed") as exc:
                await hook.aget_conn()

            assert exc.value is setup_error
            assert hook._smtp_client is None
            failed_client.close.assert_called_once_with()
            assert await hook.aget_conn() is hook
            assert hook._smtp_client is healthy_client
            assert await hook.aget_conn() is hook
            assert build_client.await_count == 2
            healthy_client.close.assert_not_called()
            if failed_step == "auth_xoauth2":
                healthy_client.auth_xoauth2.assert_awaited_once_with(SMTP_LOGIN, ACCESS_TOKEN)
            else:
                healthy_client.auth_login.assert_awaited_once_with(SMTP_LOGIN, SMTP_PASSWORD)

    @pytest.mark.parametrize("failed_step", ["connect", "ehlo"])
    @pytest.mark.parametrize("cleanup_fails", [False, True])
    @pytest.mark.parametrize("setup_error_type", [OSError, asyncio.CancelledError])
    @patch("airflow.providers.smtp.hooks.smtp.aiosmtplib.SMTP", autospec=True)
    async def test_abuild_client_closes_failed_setup(
        self, smtp, mock_get_connection, failed_step, cleanup_fails, setup_error_type
    ):
        failed_client = smtp.return_value
        setup_error = setup_error_type("setup failed")
        getattr(failed_client, failed_step).side_effect = setup_error
        if cleanup_fails:
            failed_client.close.side_effect = OSError("cleanup failed")
        hook = SmtpHook(CONN_ID_NONSSL)
        hook.smtp_connection = await hook.aget_connection(CONN_ID_NONSSL)

        with pytest.raises(setup_error_type, match="setup failed") as exc:
            await hook._abuild_client()

        assert exc.value is setup_error
        assert hook._smtp_client is None
        failed_client.close.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_async_send_email(self, mock_smtp, mock_smtp_client, mock_get_connection):
        """Test async email sending functionality."""
        async with SmtpHook() as hook:
            await hook.asend_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
            )

        assert mock_smtp_client.sendmail.called
        #  The async version of sendmail only supports positional arguments
        #  for some reason, so we have to check these by positional args
        call_args = mock_smtp_client.sendmail.await_args.args
        assert call_args[0] == FROM_EMAIL  # sender is first positional arg
        assert call_args[1] == [TO_EMAIL]  # recipients is the second positional arg
        assert f"Subject: {TEST_SUBJECT}" in call_args[2]  # message is the third positional arg

    @pytest.mark.parametrize(
        ("side_effect", "expected_calls", "should_raise"),
        [
            pytest.param(
                [SERVER_DISCONNECTED_ERROR, SERVER_DISCONNECTED_ERROR, None],
                3,
                False,
                id="success_after_retries",
            ),
            pytest.param(SERVER_DISCONNECTED_ERROR, DEFAULT_RETRY_LIMIT + 1, True, id="max_retries_exceeded"),
        ],
    )
    @pytest.mark.asyncio
    async def test_async_send_email_retries(
        self, mock_smtp, mock_smtp_client, mock_get_connection, side_effect, expected_calls, should_raise
    ):
        mock_smtp_client.sendmail.side_effect = side_effect

        if should_raise:
            with pytest.raises(aiosmtplib.errors.SMTPServerDisconnected):
                async with SmtpHook() as hook:
                    await hook.asend_email_smtp(
                        to=TO_EMAIL,
                        subject=TEST_SUBJECT,
                        html_content=TEST_BODY,
                    )
        else:
            async with SmtpHook() as hook:
                await hook.asend_email_smtp(
                    to=TO_EMAIL,
                    subject=TEST_SUBJECT,
                    html_content=TEST_BODY,
                )

        assert mock_smtp_client.sendmail.call_count == expected_calls

    async def test_async_send_email_dryrun(self, mock_smtp, mock_smtp_client, mock_get_connection):
        """Test async email sending in dryrun mode."""
        async with SmtpHook() as hook:
            await hook.asend_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                dryrun=True,
            )

        mock_smtp_client.sendmail.assert_not_awaited()

    async def test_async_starttls_not_repeated_after_connect(
        self, mock_smtp, mock_smtp_client, mock_get_connection
    ):
        """Test that aget_conn does not repeat the STARTTLS upgrade aiosmtplib already did in connect()."""
        # Like aiosmtplib, reject STARTTLS on a connection that already uses TLS.
        mock_smtp_client.starttls.side_effect = aiosmtplib.errors.SMTPException(
            "Connection already using TLS"
        )

        async with SmtpHook(smtp_conn_id=CONN_ID_NONSSL) as hook:
            await hook.asend_email_smtp(to=TO_EMAIL, subject=TEST_SUBJECT, html_content=TEST_BODY)

        assert mock_smtp.call_args.kwargs["start_tls"] is True
        mock_smtp_client.starttls.assert_not_awaited()
        mock_smtp_client.sendmail.assert_awaited_once()

    async def test_async_ehlo_called_after_starttls(self, mock_smtp, mock_smtp_client, mock_get_connection):
        """Test that ehlo() is called after connect(), which does the STARTTLS upgrade, and before login."""
        manager = AsyncMock()
        mock_smtp_client.connect = manager.connect
        mock_smtp_client.ehlo = manager.ehlo
        mock_smtp_client.auth_login = manager.auth_login

        async with SmtpHook(smtp_conn_id=CONN_ID_NONSSL):
            pass

        assert manager.mock_calls == [call.connect(), call.ehlo(), call.auth_login(SMTP_LOGIN, SMTP_PASSWORD)]

    async def test_async_oauth2_auth(
        self, mock_smtp, mock_smtp_client, mock_get_connection, create_connection_without_db
    ):
        """Test that async path supports OAuth2 authentication."""
        create_connection_without_db(
            Connection(
                conn_id=CONN_ID_OAUTH,
                conn_type=CONN_TYPE,
                host=SMTP_HOST,
                login=SMTP_LOGIN,
                password=SMTP_PASSWORD,
                port=NONSSL_PORT,
                extra=json.dumps(
                    dict(
                        disable_ssl=True,
                        from_email=FROM_EMAIL,
                        auth_type="oauth2",
                        access_token=ACCESS_TOKEN,
                    )
                ),
            )
        )

        async with SmtpHook(smtp_conn_id=CONN_ID_OAUTH) as hook:
            await hook.asend_email_smtp(
                to=TO_EMAIL,
                subject=TEST_SUBJECT,
                html_content=TEST_BODY,
                from_email=FROM_EMAIL,
            )

        assert mock_smtp_client.auth_xoauth2.called
        mock_smtp_client.auth_xoauth2.assert_awaited_once_with(SMTP_LOGIN, ACCESS_TOKEN)
