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

import imaplib
import json
import os
from unittest.mock import ANY, Mock, mock_open, patch

import pytest

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.imap.hooks.imap import ImapHook

from tests_common.test_utils.config import conf_vars

imaplib_string = "airflow.providers.imap.hooks.imap.imaplib"
open_string = "airflow.providers.imap.hooks.imap.open"


def _create_fake_imap(mock_imaplib, with_mail=False, attachment_name="test1.csv", use_ssl=True):
    if use_ssl:
        mock_conn = Mock(spec=imaplib.IMAP4_SSL)
        mock_imaplib.IMAP4_SSL.return_value = mock_conn
    else:
        mock_conn = Mock(spec=imaplib.IMAP4)
        mock_imaplib.IMAP4.return_value = mock_conn

    mock_conn.login.return_value = ("OK", [])

    if with_mail:
        mock_conn.select.return_value = ("OK", [])
        mock_conn.search.return_value = ("OK", [b"1"])
        mail_string = (
            f"Content-Type: multipart/mixed; "
            f"boundary=123\r\n--123\r\n"
            f"Content-Disposition: attachment; "
            f'filename="{attachment_name}";'
            f"Content-Transfer-Encoding: base64\r\nSWQsTmFtZQoxLEZlbGl4\r\n--123--"
        )
        mock_conn.fetch.return_value = ("OK", [(b"", mail_string.encode("utf-8"))])
        mock_conn.close.return_value = ("OK", [])

    mock_conn.logout.return_value = ("OK", [])

    return mock_conn


class TestImapHook:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="imap_default",
                conn_type="imap",
                host="imap_server_address",
                login="imap_user",
                password="imap_password",
                port=1993,
            )
        )
        create_connection_without_db(
            Connection(
                conn_id="imap_nonssl",
                conn_type="imap",
                host="imap_server_address",
                login="imap_user",
                password="imap_password",
                port=1143,
                extra=json.dumps(dict(use_ssl=False)),
            )
        )

    @patch(imaplib_string, autospec=True)
    @patch("ssl.create_default_context", autospec=True)
    def test_connect_and_disconnect(self, create_default_context, mock_imaplib):
        mock_conn = _create_fake_imap(mock_imaplib)

        with ImapHook():
            pass

        assert create_default_context.called
        mock_imaplib.IMAP4_SSL.assert_called_once_with(
            "imap_server_address", 1993, ssl_context=create_default_context.return_value
        )
        mock_conn.login.assert_called_once_with("imap_user", "imap_password")
        assert mock_conn.logout.call_count == 1

    @patch(imaplib_string, autospec=True)
    @patch("ssl.create_default_context", autospec=True)
    def test_connect_and_disconnect_imap_ssl_context_none(self, create_default_context, mock_imaplib):
        mock_conn = _create_fake_imap(mock_imaplib)

        with conf_vars({("imap", "ssl_context"): "none"}):
            with ImapHook():
                pass

        assert not create_default_context.called
        mock_imaplib.IMAP4_SSL.assert_called_once_with("imap_server_address", 1993, ssl_context=None)
        mock_conn.login.assert_called_once_with("imap_user", "imap_password")
        assert mock_conn.logout.call_count == 1

    @patch(imaplib_string, autospec=True)
    @patch("ssl.create_default_context", autospec=True)
    def test_connect_and_disconnect_imap_ssl_context_from_extra(
        self, create_default_context, mock_imaplib, create_connection_without_db
    ):
        mock_conn = _create_fake_imap(mock_imaplib)
        create_connection_without_db(
            Connection(
                conn_id="imap_ssl_context_from_extra",
                conn_type="imap",
                host="imap_server_address",
                login="imap_user",
                password="imap_password",
                port=1993,
                extra=json.dumps(dict(use_ssl=True, ssl_context="default")),
            )
        )

        with conf_vars({("imap", "ssl_context"): "none"}):
            with ImapHook(imap_conn_id="imap_ssl_context_from_extra"):
                pass

        assert create_default_context.called
        mock_imaplib.IMAP4_SSL.assert_called_once_with(
            "imap_server_address", 1993, ssl_context=create_default_context.return_value
        )
        mock_conn.login.assert_called_once_with("imap_user", "imap_password")
        assert mock_conn.logout.call_count == 1

    @patch(imaplib_string, autospec=True)
    @patch("ssl.create_default_context", autospec=True)
    def test_connect_and_disconnect_imap_ssl_context_default(self, create_default_context, mock_imaplib):
        mock_conn = _create_fake_imap(mock_imaplib)

        with conf_vars({("imap", "ssl_context"): "default"}):
            with ImapHook():
                pass

        assert create_default_context.called
        mock_imaplib.IMAP4_SSL.assert_called_once_with(
            "imap_server_address", 1993, ssl_context=create_default_context.return_value
        )
        mock_conn.login.assert_called_once_with("imap_user", "imap_password")
        assert mock_conn.logout.call_count == 1

    @patch(imaplib_string, autospec=True)
    @patch("ssl.create_default_context", autospec=True)
    def test_connect_and_disconnect_email_ssl_context_none(self, create_default_context, mock_imaplib):
        mock_conn = _create_fake_imap(mock_imaplib)

        with conf_vars({("email", "ssl_context"): "none"}):
            with ImapHook():
                pass

        assert not create_default_context.called
        mock_imaplib.IMAP4_SSL.assert_called_once_with("imap_server_address", 1993, ssl_context=None)
        mock_conn.login.assert_called_once_with("imap_user", "imap_password")
        assert mock_conn.logout.call_count == 1

    @patch(imaplib_string, autospec=True)
    @patch("ssl.create_default_context", autospec=True)
    def test_connect_and_disconnect_imap_ssl_context_override(self, create_default_context, mock_imaplib):
        mock_conn = _create_fake_imap(mock_imaplib)

        with conf_vars({("email", "ssl_context"): "none", ("imap", "ssl_context"): "default"}):
            with ImapHook():
                pass

        assert create_default_context.called
        mock_imaplib.IMAP4_SSL.assert_called_once_with(
            "imap_server_address", 1993, ssl_context=create_default_context.return_value
        )
        mock_conn.login.assert_called_once_with("imap_user", "imap_password")
        assert mock_conn.logout.call_count == 1

    @patch(imaplib_string, autospec=True)
    def test_connect_and_disconnect_via_nonssl(self, mock_imaplib):
        mock_conn = _create_fake_imap(mock_imaplib, use_ssl=False)

        with ImapHook(imap_conn_id="imap_nonssl"):
            pass

        mock_imaplib.IMAP4.assert_called_once_with("imap_server_address", 1143)
        mock_conn.login.assert_called_once_with("imap_user", "imap_password")
        assert mock_conn.logout.call_count == 1

    @patch(imaplib_string, autospec=True)
    def test_has_mail_attachment_found(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            has_attachment_in_inbox = imap_hook.has_mail_attachment("test1.csv")

        assert has_attachment_in_inbox

    @patch(imaplib_string, autospec=True)
    def test_has_mail_attachment_not_found(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            has_attachment_in_inbox = imap_hook.has_mail_attachment("test1.txt")

        assert not has_attachment_in_inbox

    @patch(imaplib_string, autospec=True)
    def test_has_mail_attachment_with_regex_found(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            has_attachment_in_inbox = imap_hook.has_mail_attachment(name=r"test(\d+).csv", check_regex=True)

        assert has_attachment_in_inbox

    @patch(imaplib_string, autospec=True)
    def test_has_mail_attachment_with_regex_not_found(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            has_attachment_in_inbox = imap_hook.has_mail_attachment(name=r"test_(\d+).csv", check_regex=True)

        assert not has_attachment_in_inbox

    @patch(imaplib_string, autospec=True)
    def test_has_mail_attachment_with_mail_filter(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)
        mail_filter = '(SINCE "01-Jan-2019")'

        with ImapHook() as imap_hook:
            imap_hook.has_mail_attachment(name="test1.csv", mail_filter=mail_filter)

        mock_imaplib.IMAP4_SSL.return_value.search.assert_called_once_with(None, mail_filter)

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_found(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            attachments_in_inbox = imap_hook.retrieve_mail_attachments("test1.csv")

        assert attachments_in_inbox == [("test1.csv", b"SWQsTmFtZQoxLEZlbGl4")]

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_not_found(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            with pytest.raises(AirflowException):
                imap_hook.retrieve_mail_attachments("test1.txt")

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_regex_found(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            attachments_in_inbox = imap_hook.retrieve_mail_attachments(
                name=r"test(\d+).csv", check_regex=True
            )

        assert attachments_in_inbox == [("test1.csv", b"SWQsTmFtZQoxLEZlbGl4")]

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_regex_not_found(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            with pytest.raises(AirflowException):
                imap_hook.retrieve_mail_attachments(
                    name=r"test_(\d+).csv",
                    check_regex=True,
                )

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_latest_only(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            attachments_in_inbox = imap_hook.retrieve_mail_attachments(name="test1.csv", latest_only=True)

        assert attachments_in_inbox == [("test1.csv", b"SWQsTmFtZQoxLEZlbGl4")]

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_mail_filter(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)
        mail_filter = '(SINCE "01-Jan-2019")'

        with ImapHook() as imap_hook:
            imap_hook.retrieve_mail_attachments(name="test1.csv", mail_filter=mail_filter)

        mock_imaplib.IMAP4_SSL.return_value.search.assert_called_once_with(None, mail_filter)

    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_found(self, mock_imaplib, mock_open_method):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments("test1.csv", "test_directory")

        mock_open_method.assert_called_once_with("test_directory/test1.csv", "wb", opener=ANY)
        mock_open_method.return_value.write.assert_called_once_with(b"SWQsTmFtZQoxLEZlbGl4")

    @patch("airflow.providers.imap.hooks.imap.os.path.exists", autospec=True)
    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_overwrite_true(self, mock_imaplib, mock_open_method, mock_exists):
        _create_fake_imap(mock_imaplib, with_mail=True)
        mock_exists.return_value = True  # pretend file already exists

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments("test1.csv", "test_directory", overwrite=True)

        # with overwrite=True, it should still write to the original filename
        mock_open_method.assert_called_once_with("test_directory/test1.csv", "wb", opener=ANY)

    @patch("airflow.providers.imap.hooks.imap.os.path.exists", autospec=True)
    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_overwrite_false(self, mock_imaplib, mock_open_method, mock_exists):
        _create_fake_imap(mock_imaplib, with_mail=True)
        # first call (checking original) returns True, second call (checking _1) returns False
        mock_exists.side_effect = [True, False]

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments("test1.csv", "test_directory", overwrite=False)

        # with overwrite=False, it should write to a renamed file
        mock_open_method.assert_called_once_with("test_directory/test1_1.csv", "wb", opener=ANY)

    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_not_found(self, mock_imaplib, mock_open_method):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            with pytest.raises(AirflowException):
                imap_hook.download_mail_attachments("test1.txt", "test_directory")

        mock_open_method.assert_not_called()
        mock_open_method.return_value.write.assert_not_called()

    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_with_regex_found(self, mock_imaplib, mock_open_method):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments(
                name=r"test(\d+).csv", local_output_directory="test_directory", check_regex=True
            )

        mock_open_method.assert_called_once_with("test_directory/test1.csv", "wb", opener=ANY)
        mock_open_method.return_value.write.assert_called_once_with(b"SWQsTmFtZQoxLEZlbGl4")

    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_with_regex_not_found(self, mock_imaplib, mock_open_method):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            with pytest.raises(AirflowException):
                imap_hook.download_mail_attachments(
                    name=r"test_(\d+).csv",
                    local_output_directory="test_directory",
                    check_regex=True,
                )

        mock_open_method.assert_not_called()
        mock_open_method.return_value.write.assert_not_called()

    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_with_latest_only(self, mock_imaplib, mock_open_method):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments(
                name="test1.csv", local_output_directory="test_directory", latest_only=True
            )

        mock_open_method.assert_called_once_with("test_directory/test1.csv", "wb", opener=ANY)
        mock_open_method.return_value.write.assert_called_once_with(b"SWQsTmFtZQoxLEZlbGl4")

    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_with_escaping_chars(self, mock_imaplib, mock_open_method):
        _create_fake_imap(mock_imaplib, with_mail=True, attachment_name="../test1.csv")

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments(name="../test1.csv", local_output_directory="test_directory")

        mock_open_method.assert_not_called()
        mock_open_method.return_value.write.assert_not_called()

    @patch("airflow.providers.imap.hooks.imap.os.altsep", None)
    @patch("airflow.providers.imap.hooks.imap.os.sep", "/")
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("../test1.csv", True),
            ("subdir/../../test1.csv", True),
            ("..", True),
            ("test1.csv", False),
            ("report..final.csv", False),
            # On POSIX a backslash is an ordinary filename character, not a separator.
            ("..\\..\\test1.csv", False),
        ],
    )
    def test_is_escaping_current_directory_on_posix(self, name, expected):
        assert ImapHook()._is_escaping_current_directory(name) is expected

    @patch("airflow.providers.imap.hooks.imap.os.altsep", "/")
    @patch("airflow.providers.imap.hooks.imap.os.sep", "\\")
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("..\\..\\test1.csv", True),
            ("../../test1.csv", True),
            ("subdir\\..\\..\\test1.csv", True),
            ("..", True),
            ("test1.csv", False),
            ("report..final.csv", False),
        ],
    )
    def test_is_escaping_current_directory_on_windows(self, name, expected):
        assert ImapHook()._is_escaping_current_directory(name) is expected

    @patch("airflow.providers.imap.hooks.imap.os.path.islink", return_value=True, autospec=True)
    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_with_symlink(self, mock_imaplib, mock_open_method, mock_is_symlink):
        _create_fake_imap(mock_imaplib, with_mail=True, attachment_name="symlink")

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments(name="symlink", local_output_directory="test_directory")

        mock_is_symlink.assert_called_once_with("test_directory/symlink")
        mock_open_method.assert_not_called()
        mock_open_method.return_value.write.assert_not_called()

    @patch("airflow.providers.imap.hooks.imap.os.open", autospec=True)
    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_opens_without_following_symlink(
        self, mock_imaplib, mock_open_method, mock_os_open
    ):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments("test1.csv", "test_directory")

        opener = mock_open_method.call_args.kwargs["opener"]
        opener("test_directory/test1.csv", os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
        flags = mock_os_open.call_args.args[1]
        assert flags & getattr(os, "O_NOFOLLOW", 0) == getattr(os, "O_NOFOLLOW", 0)

    @patch(open_string, new_callable=mock_open)
    @patch(imaplib_string, autospec=True)
    def test_download_mail_attachments_with_mail_filter(self, mock_imaplib, mock_open_method):
        _create_fake_imap(mock_imaplib, with_mail=True)
        mail_filter = '(SINCE "01-Jan-2019")'

        with ImapHook() as imap_hook:
            imap_hook.download_mail_attachments(
                name="test1.csv", local_output_directory="test_directory", mail_filter=mail_filter
            )

        mock_imaplib.IMAP4_SSL.return_value.search.assert_called_once_with(None, mail_filter)
        assert mock_open_method.call_count == 1

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_max_mails(self, mock_imaplib):
        mock_conn = _create_fake_imap(mock_imaplib, with_mail=True)
        mock_conn.search.return_value = ("OK", [b"1 2 3"])

        with ImapHook() as imap_hook:
            attachments = imap_hook.retrieve_mail_attachments(
                name="test1.csv",
                max_mails=1,
            )

        assert attachments == [("test1.csv", b"SWQsTmFtZQoxLEZlbGl4")]
        mock_conn.fetch.assert_called_once()

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_max_mails_zero(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            with pytest.raises(ValueError, match="max_mails must be a positive integer"):
                imap_hook.retrieve_mail_attachments(
                    name="test1.csv",
                    max_mails=0,
                )

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_max_mails_negative(self, mock_imaplib):
        _create_fake_imap(mock_imaplib, with_mail=True)

        with ImapHook() as imap_hook:
            with pytest.raises(ValueError, match="max_mails must be a positive integer"):
                imap_hook.retrieve_mail_attachments(
                    name="test1.csv",
                    max_mails=-5,
                )

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_rfc2047_encoded_filename(self, mock_imaplib):
        encoded_name = (
            "=?UTF-8?B?0J/QtdGA0LXRh9C10L3RjCDRgtC+0YfQtdC6INC/0YDQvtC00LDQtl8yMDI2LTA0LTIxLnhsc3g=?="
        )
        decoded_name = "Перечень точек продаж_2026-04-21.xlsx"
        _create_fake_imap(mock_imaplib, with_mail=True, attachment_name=encoded_name)

        with ImapHook() as imap_hook:
            attachments = imap_hook.retrieve_mail_attachments(name=decoded_name)

        assert len(attachments) == 1
        assert attachments[0][0] == decoded_name

    @patch(imaplib_string, autospec=True)
    def test_has_mail_attachment_with_rfc2047_encoded_filename(self, mock_imaplib):
        encoded_name = "=?UTF-8?B?0YLQtdGB0YIuY3N2?="
        _create_fake_imap(mock_imaplib, with_mail=True, attachment_name=encoded_name)

        with ImapHook() as imap_hook:
            has_attachment = imap_hook.has_mail_attachment("тест.csv")

        assert has_attachment

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_rfc2047_encoded_filename_regex(self, mock_imaplib):
        encoded_name = "=?UTF-8?B?0YLQtdGB0YIuY3N2?="
        _create_fake_imap(mock_imaplib, with_mail=True, attachment_name=encoded_name)

        with ImapHook() as imap_hook:
            attachments = imap_hook.retrieve_mail_attachments(name=r".*\.csv", check_regex=True)

        assert len(attachments) == 1
        assert attachments[0][0] == "тест.csv"

    @patch(imaplib_string, autospec=True)
    def test_retrieve_mail_attachments_with_plaintext_rfc2047_encoded_filename(self, mock_imaplib):

        # Filename contains a mix of plain text and RFC 2047 encoded text.
        # Example: 'bar =?utf-8?B?ZsOzbw==?=' decodes to 'bar fóo'
        encoded_name = "bar =?utf-8?B?ZsOzbw==?="
        decoded_name = "bar fóo"

        _create_fake_imap(mock_imaplib, with_mail=True, attachment_name=encoded_name)

        with ImapHook() as imap_hook:
            attachments = imap_hook.retrieve_mail_attachments(decoded_name)

        assert len(attachments) == 1
        assert attachments[0][0] == decoded_name

    @patch(imaplib_string, autospec=True)
    def test_has_mail_attachment_with_max_mails(self, mock_imaplib):
        mock_conn = _create_fake_imap(mock_imaplib, with_mail=True)

        mock_conn.search.return_value = ("OK", [b"1 2 3 4"])

        with ImapHook() as imap_hook:
            result = imap_hook.has_mail_attachment(
                name="test1.csv",
                max_mails=2,
            )

        assert result is True
        assert 1 <= mock_conn.fetch.call_count <= 2

    @pytest.mark.parametrize("value", ["true", "True", "1", "", "unknown"])
    @patch(imaplib_string, autospec=True)
    def test_use_ssl_stays_on_for_other_string_extra(
        self, mock_imaplib, value, create_connection_without_db
    ):
        _create_fake_imap(mock_imaplib)
        create_connection_without_db(
            Connection(
                conn_id="imap_string_extra",
                conn_type="imap",
                host="host",
                port=1993,
                extra=json.dumps({"use_ssl": value}),
            )
        )

        with ImapHook(imap_conn_id="imap_string_extra"):
            pass

        mock_imaplib.IMAP4_SSL.assert_called_once()
        mock_imaplib.IMAP4.assert_not_called()

    @pytest.mark.parametrize("value", ["false", "False", "0", "no", "off"])
    @patch(imaplib_string, autospec=True)
    def test_use_ssl_false_string_extra(self, mock_imaplib, value, create_connection_without_db):
        _create_fake_imap(mock_imaplib, use_ssl=False)
        create_connection_without_db(
            Connection(
                conn_id="imap_string_extra",
                conn_type="imap",
                host="host",
                port=1143,
                extra=json.dumps({"use_ssl": value}),
            )
        )

        with ImapHook(imap_conn_id="imap_string_extra"):
            pass

        mock_imaplib.IMAP4.assert_called_once_with("host", 1143)
        mock_imaplib.IMAP4_SSL.assert_not_called()
