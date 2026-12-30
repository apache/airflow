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

import copy
import json
import os
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from smtplib import SMTPAuthenticationError, SMTPServerDisconnected
from types import SimpleNamespace
from unittest import mock

import pytest

from airflow.providers.common.compat.sdk import conf
from airflow.providers.smtp.utils import emailer

from tests_common.test_utils.config import conf_vars

EMAILS = ["test1@example.com", "test2@example.com"]

send_email_test = mock.MagicMock()


class TestEmailer:
    def setup_method(self):
        conf.remove_option("email", "EMAIL_BACKEND")
        conf.remove_option("email", "EMAIL_CONN_ID")

    def test_get_email_address_single_email(self):
        emails_string = "test1@example.com"

        assert emailer.get_email_address_list(emails_string) == [emails_string]

    def test_get_email_address_comma_sep_string(self):
        emails_string = "test1@example.com, test2@example.com"

        assert emailer.get_email_address_list(emails_string) == EMAILS

    def test_get_email_address_colon_sep_string(self):
        emails_string = "test1@example.com; test2@example.com"

        assert emailer.get_email_address_list(emails_string) == EMAILS

    def test_get_email_address_list(self):
        emails_list = ["test1@example.com", "test2@example.com"]

        assert emailer.get_email_address_list(emails_list) == EMAILS

    def test_get_email_address_tuple(self):
        emails_tuple = ("test1@example.com", "test2@example.com")

        assert emailer.get_email_address_list(emails_tuple) == EMAILS

    def test_get_email_address_invalid_type(self):
        emails_string = 1

        with pytest.raises(TypeError):
            emailer.get_email_address_list(emails_string)

    def test_get_email_address_invalid_type_in_iterable(self):
        emails_list = ["test1@example.com", 2]

        with pytest.raises(TypeError):
            emailer.get_email_address_list(emails_list)

    @mock.patch("airflow.providers.smtp.utils.emailer.send_email")
    def test_default_backend(self, mock_send_email):
        res = emailer.send_email("to", "subject", "content")
        mock_send_email.assert_called_once_with("to", "subject", "content")
        assert mock_send_email.return_value == res

    @mock.patch("airflow.providers.smtp.utils.emailer.send_email_smtp")
    def test_custom_backend(self, mock_send_email):
        with conf_vars(
            {
                ("email", "email_backend"): "unit.smtp.utils.test_emailer.send_email_test",
                ("email", "email_conn_id"): "smtp_default",
            }
        ):
            emailer.send_email("to", "subject", "content")
        send_email_test.assert_called_once_with(
            "to",
            "subject",
            "content",
            files=None,
            dryrun=False,
            cc=None,
            bcc=None,
            mime_charset="utf-8",
            mime_subtype="mixed",
            conn_id="smtp_default",
            from_email=None,
            custom_headers=None,
        )
        assert not mock_send_email.called

    @mock.patch("airflow.providers.smtp.utils.emailer.send_email_smtp")
    @conf_vars(
        {
            ("email", "email_backend"): "unit.smtp.utils.test_emailer.send_email_test",
            ("email", "email_conn_id"): "smtp_default",
            ("email", "from_email"): "from@test.com",
        }
    )
    def test_custom_backend_sender(self, mock_send_email_smtp):
        emailer.send_email("to", "subject", "content")
        _, call_kwargs = send_email_test.call_args
        assert call_kwargs["from_email"] == "from@test.com"
        assert not mock_send_email_smtp.called

    def test_build_mime_message(self):
        mail_from = "from@example.com"
        mail_to = "to@example.com"
        subject = "test subject"
        html_content = "<html>Test</html>"
        custom_headers = {"Reply-To": "reply_to@example.com"}

        msg, recipients = emailer.build_mime_message(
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

    def test_build_mime_message_escapes_attachment_filename(self, tmp_path):
        # A quote in the filename must not break out of the quoted
        # Content-Disposition value and inject extra parameters.
        malicious = 'report.txt"; x-evil="1'
        attachment = tmp_path / malicious
        attachment.write_bytes(b"data")

        msg, _ = emailer.build_mime_message(
            mail_from="from@example.com",
            to="to@example.com",
            subject="subject",
            html_content="<html></html>",
            files=[os.fspath(attachment)],
        )

        part = msg.get_payload()[-1]
        assert part.get_filename() == malicious
        assert "x-evil" not in dict(part.get_params(header="Content-Disposition"))

    def test_build_mime_message_cc_in_headers_bcc_only_in_recipients(self):
        msg, recipients = emailer.build_mime_message(
            mail_from="from@example.com",
            to="to1@example.com; to2@example.com",
            subject="subject",
            html_content="content",
            cc=["cc@example.com"],
            bcc="bcc@example.com",
        )

        assert recipients == ["to1@example.com", "to2@example.com", "cc@example.com", "bcc@example.com"]
        assert msg["To"] == "to1@example.com, to2@example.com"
        assert msg["CC"] == "cc@example.com"
        assert "Bcc" not in msg

    def test_build_mime_message_without_sender_omits_from_header(self):
        msg, _ = emailer.build_mime_message(
            mail_from=None, to="to@example.com", subject="s", html_content="c"
        )

        assert "From" not in msg

    def test_build_mime_message_missing_attachment_raises(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            emailer.build_mime_message(
                mail_from="from@example.com",
                to="to@example.com",
                subject="s",
                html_content="c",
                files=[os.fspath(tmp_path / "missing")],
            )

    @mock.patch("airflow.providers.smtp.utils.emailer.send_email_smtp")
    def test_send_email_joins_recipients_and_prefers_conn_id_argument(self, mock_send_email_smtp):
        with conf_vars(
            {
                ("email", "email_backend"): "airflow.providers.smtp.utils.emailer.send_email_smtp",
                ("email", "email_conn_id"): "config_conn",
            }
        ):
            emailer.send_email(["a@example.com", "b@example.com"], "subject", "content", conn_id="arg_conn")

        args, kwargs = mock_send_email_smtp.call_args
        assert args[0] == "a@example.com, b@example.com"
        assert kwargs["conn_id"] == "arg_conn"


class TestEmailerSmtp:
    @pytest.fixture(autouse=True)
    def setup_test_cases(self, monkeypatch):
        monkeypatch.setenv(  # Set the default smtp connection for all test cases
            "AIRFLOW_CONN_SMTP_DEFAULT",
            json.dumps({"conn_type": "smtp", "login": "user", "password": "p@$$word"}),
        )

    @mock.patch("airflow.providers.smtp.utils.emailer.send_mime_email")
    def test_send_smtp(self, mock_send_mime, tmp_path):
        path = tmp_path / "testfile"
        path.write_text("attachment")
        emailer.send_email_smtp("to", "subject", "content", files=[os.fspath(path)])
        assert mock_send_mime.called
        _, call_args = mock_send_mime.call_args
        assert call_args["e_from"] == "airflow@example.com"
        assert call_args["e_to"] == ["to"]
        msg = call_args["mime_msg"]
        assert msg["Subject"] == "subject"
        assert msg["From"] == "airflow@example.com"
        assert len(msg.get_payload()) == 2
        filename = f'attachment; filename="{path.name}"'
        assert filename == msg.get_payload()[-1].get("Content-Disposition")
        mimeapp = MIMEApplication("attachment")
        assert mimeapp.get_payload() == msg.get_payload()[-1].get_payload()

    @mock.patch("airflow.providers.smtp.utils.emailer.send_mime_email")
    def test_send_smtp_with_multibyte_content(self, mock_send_mime):
        emailer.send_email_smtp("to", "subject", "🔥", mime_charset="utf-8")
        assert mock_send_mime.called
        _, call_args = mock_send_mime.call_args
        msg = call_args["mime_msg"]
        mimetext = MIMEText("🔥", "mixed", "utf-8")
        assert mimetext.get_payload() == msg.get_payload()[0].get_payload()

    @mock.patch("airflow.providers.smtp.utils.emailer.send_mime_email")
    def test_send_bcc_smtp(self, mock_send_mime, tmp_path):
        path = tmp_path / "testfile"
        path.write_text("attachment")
        emailer.send_email_smtp(
            "to",
            "subject",
            "content",
            files=[os.fspath(path)],
            cc="cc",
            bcc="bcc",
            custom_headers={"Reply-To": "reply_to@example.com"},
        )
        assert mock_send_mime.called
        _, call_args = mock_send_mime.call_args
        assert call_args["e_from"] == "airflow@example.com"
        assert call_args["e_to"] == ["to", "cc", "bcc"]
        msg = call_args["mime_msg"]
        assert msg["Subject"] == "subject"
        assert msg["From"] == "airflow@example.com"
        assert len(msg.get_payload()) == 2
        assert f'attachment; filename="{path.name}"' == msg.get_payload()[-1].get("Content-Disposition")
        mimeapp = MIMEApplication("attachment")
        assert mimeapp.get_payload() == msg.get_payload()[-1].get_payload()
        assert msg["Reply-To"] == "reply_to@example.com"

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    def test_send_mime_airflow_config(self, mock_smtp, mock_smtp_ssl, monkeypatch):
        monkeypatch.delenv("AIRFLOW_CONN_SMTP_DEFAULT", raising=False)
        mock_smtp.return_value = mock.Mock()
        msg = MIMEMultipart()
        emailer.send_mime_email("from", "to", msg, dryrun=False)
        mock_smtp.assert_called_once_with(
            host="localhost",
            port=25,
            timeout=30,
        )
        assert not mock_smtp_ssl.called
        assert mock_smtp.return_value.starttls.called
        mock_smtp.return_value.sendmail.assert_called_once_with("from", "to", msg.as_string())
        assert mock_smtp.return_value.quit.called

    @mock.patch("smtplib.SMTP")
    def test_send_mime_conn_id(self, mock_smtp, monkeypatch):
        monkeypatch.setenv(
            "AIRFLOW_CONN_SMTP_TEST_CONN",
            json.dumps({"conn_type": "smtp", "login": "test-user", "password": "test-p@$$word"}),
        )
        msg = MIMEMultipart()
        emailer.send_mime_email("from", "to", msg, dryrun=False, conn_id="smtp_test_conn")
        mock_smtp.return_value.login.assert_called_once_with("test-user", "test-p@$$word")
        mock_smtp.return_value.sendmail.assert_called_once_with("from", "to", msg.as_string())
        assert mock_smtp.return_value.quit.called

    @mock.patch("smtplib.SMTP_SSL", autospec=True)
    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_connection_settings_take_precedence_over_config(
        self, mock_smtp, mock_smtp_ssl, monkeypatch
    ):
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host="smtp.example.com",
            port=2525,
            extra_dejson={"disable_tls": True, "disable_ssl": True, "timeout": 7, "retry_limit": 2},
        )
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        with conf_vars(
            {
                ("smtp", "smtp_host"): "config.example.com",
                ("smtp", "smtp_port"): "465",
                ("smtp", "smtp_starttls"): "True",
                ("smtp", "smtp_ssl"): "True",
                ("smtp", "smtp_timeout"): "30",
            }
        ):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        mock_smtp.assert_called_once_with(host="smtp.example.com", port=2525, timeout=7)
        assert not mock_smtp_ssl.called
        assert not mock_smtp.return_value.starttls.called
        mock_smtp.return_value.login.assert_called_once_with("test-user", "test-p@$$word")

    @mock.patch("smtplib.SMTP_SSL", autospec=True)
    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_connection_string_disable_ssl_false_uses_ssl(
        self, mock_smtp, mock_smtp_ssl, monkeypatch
    ):
        # Connections created from a URI or the CLI can carry extras as strings.
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host="smtp.example.com",
            port=465,
            extra_dejson={"disable_ssl": "false", "disable_tls": "true"},
        )
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        assert not mock_smtp.called
        assert mock_smtp_ssl.call_args.kwargs["host"] == "smtp.example.com"
        assert mock_smtp_ssl.call_args.kwargs["port"] == 465
        assert not mock_smtp_ssl.return_value.starttls.called

    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_credentials_only_connection_keeps_config_settings(self, mock_smtp, monkeypatch):
        conn = SimpleNamespace(
            login="test-user", password="test-p@$$word", host=None, port=None, extra_dejson={}
        )
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        mock_smtp.assert_called_once_with(host="localhost", port=25, timeout=30)
        assert mock_smtp.return_value.starttls.called

    @mock.patch("smtplib.SMTP_SSL", autospec=True)
    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_credentials_only_connection_ignores_disable_extras(
        self, mock_smtp, mock_smtp_ssl, monkeypatch
    ):
        # The connection form declares false as the default for disable_ssl
        # and disable_tls, so a credentials-only connection can carry both
        # without the user choosing them. They must not turn SSL on over a
        # working [smtp] STARTTLS setup.
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host=None,
            port=None,
            extra_dejson={"disable_ssl": False, "disable_tls": False},
        )
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        with conf_vars(
            {
                ("smtp", "smtp_host"): "smtp.example.com",
                ("smtp", "smtp_port"): "587",
                ("smtp", "smtp_starttls"): "True",
                ("smtp", "smtp_ssl"): "False",
            }
        ):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        mock_smtp.assert_called_once_with(host="smtp.example.com", port=587, timeout=30)
        assert not mock_smtp_ssl.called
        assert mock_smtp.return_value.starttls.called

    @mock.patch("smtplib.SMTP_SSL", autospec=True)
    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_hostless_connection_ignores_port_timeout_retry_and_extras(
        self, mock_smtp, mock_smtp_ssl, monkeypatch
    ):
        # A connection without a host only supplies credentials: its port,
        # timeout and retry_limit must not override the [smtp] settings, and
        # its extras are not even parsed, so an invalid boolean cannot raise.
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host=None,
            port=9999,
            extra_dejson={"disable_ssl": "not-a-boolean", "timeout": 7, "retry_limit": 0},
        )
        mock_smtp.side_effect = SMTPServerDisconnected()
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        with (
            conf_vars(
                {
                    ("smtp", "smtp_host"): "smtp.example.com",
                    ("smtp", "smtp_port"): "587",
                    ("smtp", "smtp_timeout"): "30",
                    ("smtp", "smtp_retry_limit"): "2",
                    ("smtp", "smtp_ssl"): "False",
                }
            ),
            pytest.raises(SMTPServerDisconnected),
        ):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        # The configured retry limit (2) wins over the connection's 0.
        assert mock_smtp.call_count == 2 + 1
        for call in mock_smtp.call_args_list:
            assert call == mock.call(host="smtp.example.com", port=587, timeout=30)
        assert not mock_smtp_ssl.called

    @mock.patch("smtplib.SMTP_SSL", autospec=True)
    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_connection_host_uses_smtp_hook_ssl_tls_defaults(
        self, mock_smtp, mock_smtp_ssl, monkeypatch
    ):
        # A connection that sets a host was made for SmtpHook, where a missing
        # disable_ssl/disable_tls means SSL/STARTTLS are on. It must not fall
        # back to [smtp] smtp_ssl (off by default) and send a plain connection
        # to an SSL port.
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host="smtp.example.com",
            port=465,
            extra_dejson={"disable_tls": True},
        )
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        with conf_vars({("smtp", "smtp_ssl"): "False", ("smtp", "smtp_starttls"): "True"}):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        assert not mock_smtp.called
        assert mock_smtp_ssl.call_args.kwargs["host"] == "smtp.example.com"
        assert mock_smtp_ssl.call_args.kwargs["port"] == 465
        assert not mock_smtp_ssl.return_value.starttls.called

    @mock.patch("smtplib.SMTP_SSL", autospec=True)
    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_connection_host_without_disable_extras_enables_ssl_without_starttls(
        self, mock_smtp, mock_smtp_ssl, monkeypatch
    ):
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host="smtp.example.com",
            port=465,
            extra_dejson={},
        )
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        with conf_vars({("smtp", "smtp_ssl"): "False", ("smtp", "smtp_starttls"): "False"}):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        assert not mock_smtp.called
        assert mock_smtp_ssl.called
        # An SSL connection is already encrypted; its port offers no STARTTLS.
        assert not mock_smtp_ssl.return_value.starttls.called

    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_connection_empty_timeout_and_retry_limit_are_unset(self, mock_smtp, monkeypatch):
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host="smtp.example.com",
            port=587,
            extra_dejson={"disable_ssl": True, "timeout": "", "retry_limit": "  "},
        )
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        mock_smtp.assert_called_once_with(host="smtp.example.com", port=587, timeout=30)

    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_connection_retry_limit(self, mock_smtp, monkeypatch):
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host="smtp.example.com",
            port=2525,
            extra_dejson={"disable_ssl": True, "retry_limit": 2},
        )
        mock_smtp.side_effect = SMTPServerDisconnected()
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        with pytest.raises(SMTPServerDisconnected):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        assert mock_smtp.call_count == 2 + 1

    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_connection_negative_retry_limit_raises(self, mock_smtp, monkeypatch):
        # A negative limit would make the attempt loop empty and silently
        # drop the email, so it is rejected before any connection is made.
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host="smtp.example.com",
            port=2525,
            extra_dejson={"disable_ssl": True, "retry_limit": -1},
        )
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        with pytest.raises(ValueError, match="retry limit must not be negative"):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        assert not mock_smtp.called

    @mock.patch("smtplib.SMTP", autospec=True)
    def test_send_mime_connection_zero_retry_limit_is_one_attempt(self, mock_smtp, monkeypatch):
        conn = SimpleNamespace(
            login="test-user",
            password="test-p@$$word",
            host="smtp.example.com",
            port=2525,
            extra_dejson={"disable_ssl": True, "retry_limit": 0},
        )
        mock_smtp.side_effect = SMTPServerDisconnected()
        monkeypatch.setattr(emailer.BaseHook, "get_connection", classmethod(lambda cls, conn_id: conn))
        with pytest.raises(SMTPServerDisconnected):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False, conn_id="smtp_test_conn")
        assert mock_smtp.call_count == 1

    @mock.patch("smtplib.SMTP")
    def test_send_mime_missing_conn_id_sends_without_auth(self, mock_smtp):
        msg = MIMEMultipart()
        emailer.send_mime_email("from", "to", msg, dryrun=False, conn_id="smtp_missing_conn")
        assert not mock_smtp.return_value.login.called
        mock_smtp.return_value.sendmail.assert_called_once_with("from", "to", msg.as_string())

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    def test_send_mime_ssl_none_context(self, mock_smtp, mock_smtp_ssl):
        mock_smtp_ssl.return_value = mock.Mock()
        with conf_vars({("smtp", "smtp_ssl"): "True", ("email", "ssl_context"): "none"}):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False)
        assert not mock_smtp.called
        mock_smtp_ssl.assert_called_once_with(
            host="localhost",
            port=25,
            timeout=30,
            context=None,
        )

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    @mock.patch("ssl.create_default_context")
    def test_send_mime_ssl_default_context_if_not_set(self, create_default_context, mock_smtp, mock_smtp_ssl):
        mock_smtp_ssl.return_value = mock.Mock()
        with conf_vars({("smtp", "smtp_ssl"): "True"}):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False)
        assert not mock_smtp.called
        assert create_default_context.called
        mock_smtp_ssl.assert_called_once_with(
            host="localhost",
            port=25,
            timeout=30,
            context=create_default_context.return_value,
        )

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    @mock.patch("ssl.create_default_context")
    def test_send_mime_ssl_default_context_with_value_set_to_default(
        self, create_default_context, mock_smtp, mock_smtp_ssl
    ):
        mock_smtp_ssl.return_value = mock.Mock()
        with conf_vars({("smtp", "smtp_ssl"): "True", ("email", "ssl_context"): "default"}):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False)
        assert not mock_smtp.called
        assert create_default_context.called
        mock_smtp_ssl.assert_called_once_with(
            host="localhost",
            port=25,
            timeout=30,
            context=create_default_context.return_value,
        )

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    def test_send_mime_noauth(self, mock_smtp, mock_smtp_ssl):
        mock_smtp.return_value = mock.Mock()
        with conf_vars(
            {
                ("smtp", "smtp_user"): None,
                ("smtp", "smtp_password"): None,
            }
        ):
            emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=False)
        assert not mock_smtp_ssl.called
        mock_smtp.assert_called_once_with(
            host="localhost",
            port=25,
            timeout=30,
        )
        assert not mock_smtp.login.called

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    def test_send_mime_dryrun(self, mock_smtp, mock_smtp_ssl):
        emailer.send_mime_email("from", "to", MIMEMultipart(), dryrun=True)
        assert not mock_smtp.called
        assert not mock_smtp_ssl.called

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    def test_send_mime_complete_failure(self, mock_smtp: mock.Mock, mock_smtp_ssl: mock.Mock):
        mock_smtp.side_effect = SMTPServerDisconnected()
        msg = MIMEMultipart()
        with pytest.raises(SMTPServerDisconnected):
            emailer.send_mime_email("from", "to", msg, dryrun=False)
        mock_smtp.assert_any_call(
            host="localhost",
            port=25,
            timeout=30,
        )
        assert mock_smtp.call_count == 5 + 1
        assert not mock_smtp_ssl.called
        assert not mock_smtp.return_value.starttls.called
        assert not mock_smtp.return_value.login.called
        assert not mock_smtp.return_value.sendmail.called
        assert not mock_smtp.return_value.quit.called

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    @mock.patch("ssl.create_default_context")
    def test_send_mime_ssl_complete_failure(self, create_default_context, mock_smtp, mock_smtp_ssl):
        mock_smtp_ssl.side_effect = SMTPServerDisconnected()
        msg = MIMEMultipart()
        with conf_vars({("smtp", "smtp_ssl"): "True"}):
            with pytest.raises(SMTPServerDisconnected):
                emailer.send_mime_email("from", "to", msg, dryrun=False)

        mock_smtp_ssl.assert_any_call(
            host="localhost",
            port=25,
            timeout=30,
            context=create_default_context.return_value,
        )
        assert create_default_context.called
        assert mock_smtp_ssl.call_count == 5 + 1
        assert not mock_smtp.called
        assert not mock_smtp_ssl.return_value.starttls.called
        assert not mock_smtp_ssl.return_value.login.called
        assert not mock_smtp_ssl.return_value.sendmail.called
        assert not mock_smtp_ssl.return_value.quit.called

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    def test_send_mime_custom_timeout_retrylimit(self, mock_smtp, mock_smtp_ssl):
        mock_smtp.side_effect = SMTPServerDisconnected()
        msg = MIMEMultipart()

        custom_retry_limit = 10
        custom_timeout = 60

        with conf_vars(
            {
                ("smtp", "smtp_retry_limit"): str(custom_retry_limit),
                ("smtp", "smtp_timeout"): str(custom_timeout),
            }
        ):
            with pytest.raises(SMTPServerDisconnected):
                emailer.send_mime_email("from", "to", msg, dryrun=False)

        mock_smtp.assert_any_call(host="localhost", port=25, timeout=custom_timeout)
        assert not mock_smtp_ssl.called
        assert mock_smtp.call_count == custom_retry_limit + 1

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    def test_send_mime_partial_failure(self, mock_smtp, mock_smtp_ssl):
        final_mock = mock.Mock()
        side_effects = [SMTPServerDisconnected(), SMTPServerDisconnected(), final_mock]
        mock_smtp.side_effect = side_effects
        msg = MIMEMultipart()

        emailer.send_mime_email("from", "to", msg, dryrun=False)

        mock_smtp.assert_any_call(
            host="localhost",
            port=25,
            timeout=30,
        )
        assert mock_smtp.call_count == side_effects.index(final_mock) + 1
        assert not mock_smtp_ssl.called
        assert final_mock.starttls.called
        final_mock.sendmail.assert_called_once_with("from", "to", msg.as_string())
        assert final_mock.quit.called

    @mock.patch("airflow.providers.smtp.utils.emailer.send_mime_email")
    def test_send_smtp_mail_from_config_takes_precedence_over_from_email(self, mock_send_mime):
        with conf_vars({("smtp", "smtp_mail_from"): "config@example.com"}):
            emailer.send_email_smtp("to", "subject", "content", from_email="argument@example.com")

        _, call_args = mock_send_mime.call_args
        assert call_args["e_from"] == "config@example.com"
        assert call_args["mime_msg"]["From"] == "config@example.com"

    @mock.patch("smtplib.SMTP")
    def test_send_mime_conn_id_none_skips_connection_lookup(self, mock_smtp):
        with mock.patch.object(emailer.BaseHook, "get_connection") as mock_get_connection:
            emailer.send_mime_email("from", "to", MIMEMultipart(), conn_id=None)
        assert not mock_get_connection.called
        assert not mock_smtp.return_value.login.called
        assert mock_smtp.return_value.sendmail.called

    @mock.patch("smtplib.SMTP")
    def test_send_mime_login_without_password_skips_auth(self, mock_smtp, monkeypatch):
        monkeypatch.setenv("AIRFLOW_CONN_SMTP_DEFAULT", json.dumps({"conn_type": "smtp", "login": "user"}))
        emailer.send_mime_email("from", "to", MIMEMultipart())
        assert not mock_smtp.return_value.login.called
        assert mock_smtp.return_value.sendmail.called

    @mock.patch("smtplib.SMTP")
    @mock.patch("ssl.create_default_context")
    def test_send_mime_starttls_uses_configured_ssl_context(self, create_default_context, mock_smtp):
        with conf_vars({("smtp", "smtp_starttls"): "True", ("email", "ssl_context"): "default"}):
            emailer.send_mime_email("from", "to", MIMEMultipart())
        mock_smtp.return_value.starttls.assert_called_once_with(context=create_default_context.return_value)

    @mock.patch("smtplib.SMTP_SSL")
    def test_send_mime_invalid_ssl_context_raises(self, mock_smtp_ssl):
        with conf_vars({("smtp", "smtp_ssl"): "True", ("email", "ssl_context"): "bogus"}):
            with pytest.raises(RuntimeError, match="must be set to 'default' or 'none'"):
                emailer.send_mime_email("from", "to", MIMEMultipart())
        assert not mock_smtp_ssl.called

    @mock.patch("smtplib.SMTP")
    def test_send_mime_failure_after_connect_is_not_retried(self, mock_smtp):
        mock_smtp.return_value.login.side_effect = SMTPAuthenticationError(535, b"bad credentials")
        with pytest.raises(SMTPAuthenticationError):
            emailer.send_mime_email("from", "to", MIMEMultipart())
        assert mock_smtp.call_count == 1
        assert not mock_smtp.return_value.sendmail.called

    @mock.patch("smtplib.SMTP")
    def test_send_mime_without_starttls(self, mock_smtp):
        with conf_vars({("smtp", "smtp_starttls"): "False"}):
            emailer.send_mime_email("from", "to", MIMEMultipart())
        assert not mock_smtp.return_value.starttls.called
        assert mock_smtp.return_value.sendmail.called

    @pytest.fixture
    def core_without_smtp_section(self, monkeypatch):
        """Drop core's ``[smtp]`` defaults, like a core release that no longer defines the section."""
        defaults = copy.deepcopy(conf._default_values)
        defaults.remove_section("smtp")
        monkeypatch.setattr(conf, "_default_values", defaults)
        monkeypatch.delenv("AIRFLOW_CONN_SMTP_DEFAULT", raising=False)
        with conf_vars({("smtp", "smtp_mail_from"): None}):
            yield

    @mock.patch("smtplib.SMTP_SSL")
    @mock.patch("smtplib.SMTP")
    def test_send_without_core_smtp_section_uses_built_in_defaults(
        self, mock_smtp, mock_smtp_ssl, core_without_smtp_section
    ):
        emailer.send_email_smtp("to", "subject", "content")
        mock_smtp.assert_called_once_with(host="localhost", port=25, timeout=30)
        assert not mock_smtp_ssl.called
        assert mock_smtp.return_value.starttls.called
        assert mock_smtp.return_value.sendmail.call_args.args[0] == "airflow@example.com"

    @mock.patch("smtplib.SMTP")
    def test_retry_without_core_smtp_section_uses_built_in_limit(self, mock_smtp, core_without_smtp_section):
        mock_smtp.side_effect = SMTPServerDisconnected()
        with pytest.raises(SMTPServerDisconnected):
            emailer.send_mime_email("from", "to", MIMEMultipart())
        assert mock_smtp.call_count == 5 + 1

    @mock.patch("smtplib.SMTP")
    @conf_vars(
        {
            ("smtp", "smtp_host"): "smtp.example.com",
            ("smtp", "smtp_port"): "2525",
            ("smtp", "smtp_mail_from"): "sender@example.com",
        }
    )
    def test_send_without_core_smtp_section_uses_configured_values(
        self, mock_smtp, core_without_smtp_section
    ):
        emailer.send_email_smtp("to", "subject", "content")
        mock_smtp.assert_called_once_with(host="smtp.example.com", port=2525, timeout=30)
        assert mock_smtp.return_value.sendmail.call_args.args[0] == "sender@example.com"
