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

import contextlib
import inspect
import logging
import logging.config
import os
import sys
import textwrap
from enum import Enum
from io import StringIO
from unittest.mock import patch

import pytest

from airflow_shared.secrets_masker.secrets_masker import (
    DEFAULT_SENSITIVE_FIELDS,
    MaskedValueMergeError,
    RedactedIO,
    SecretsMasker,
    mask_secret,
    redact,
    reset_secrets_masker,
)

from tests_common.test_utils.config import env_vars

pytestmark = pytest.mark.enable_redact
PASSWORD = "password"


def configure_secrets_masker_for_test(
    masker: SecretsMasker, min_length: int = 5, sensitive_fields: list[str] | None = None
):
    """Helper function to configure a SecretsMasker instance for testing."""
    masker.min_length_to_mask = min_length
    if sensitive_fields is None:
        masker.sensitive_variables_fields = list(DEFAULT_SENSITIVE_FIELDS)
    else:
        masker.sensitive_variables_fields = sensitive_fields


def lineno():
    """Returns the current line number in our program."""
    return inspect.currentframe().f_back.f_lineno


class MyEnum(str, Enum):
    testname = "testvalue"
    testname2 = "testvalue2"


@pytest.fixture
def logger(caplog):
    logging.config.dictConfig(
        {
            "version": 1,
            "handlers": {
                __name__: {
                    # Reset later
                    "class": "logging.StreamHandler",
                    "stream": "ext://sys.stdout",
                }
            },
            "loggers": {
                __name__: {
                    "handlers": [__name__],
                    "level": logging.INFO,
                    "propagate": False,
                }
            },
            "disable_existing_loggers": False,
        }
    )
    formatter = ShortExcFormatter("%(levelname)s %(message)s")
    logger = logging.getLogger(__name__)

    caplog.handler.setFormatter(formatter)
    logger.handlers = [caplog.handler]
    filt = SecretsMasker()
    configure_secrets_masker_for_test(filt)
    SecretsMasker.enable_log_masking()
    logger.addFilter(filt)

    filt.add_mask("password")
    return logger


class TestSecretsMasker:
    def test_message(self, logger, caplog):
        logger.info("XpasswordY")
        assert caplog.text == "INFO X***Y\n"

    def test_args(self, logger, caplog):
        logger.info("Cannot connect to %s", "user:password")

        assert caplog.text == "INFO Cannot connect to user:***\n"

    def test_extra(self, logger, caplog):
        with patch.object(
            logger.handlers[0], "formatter", ShortExcFormatter("%(levelname)s %(message)s %(conn)s")
        ):
            logger.info("Cannot connect", extra={"conn": "user:password"})

            assert caplog.text == "INFO Cannot connect user:***\n"

    def test_exception(self, logger, caplog):
        try:
            conn = "user:password"
            raise RuntimeError("Cannot connect to " + conn)
        except RuntimeError:
            logger.exception("Err")

        line = lineno() - 4

        assert caplog.text == textwrap.dedent(
            f"""\
            ERROR Err
            Traceback (most recent call last):
              File ".../test_secrets_masker.py", line {line}, in test_exception
                raise RuntimeError("Cannot connect to " + conn)
            RuntimeError: Cannot connect to user:***
            """
        )

    def test_exception_not_raised(self, logger, caplog):
        """
        Test that when ``logger.exception`` is called when there is no current exception we still log.

        (This is a "bug" in user code, but we shouldn't die because of it!)
        """
        logger.exception("Err")

        assert caplog.text == textwrap.dedent(
            """\
            ERROR Err
            NoneType: None
            """
        )

    @pytest.mark.xfail(reason="Cannot filter secrets in traceback source")
    def test_exc_tb(self, logger, caplog):
        """
        Show it is not possible to filter secrets in the source.

        It is not possible to (regularly/reliably) filter out secrets that
        appear directly in the source code. This is because the formatting of
        exc_info is not done in the filter, it is done after the filter is
        called, and fixing this "properly" is hard/impossible.

        (It would likely need to construct a custom traceback that changed the
        source. I have no idea if that is even possible)

        This test illustrates that, but ix marked xfail in case someone wants to
        fix this later.
        """
        try:
            raise RuntimeError("Cannot connect to user:password")
        except RuntimeError:
            logger.exception("Err")

        line = lineno() - 4

        assert caplog.text == textwrap.dedent(
            f"""\
            ERROR Err
            Traceback (most recent call last):
              File ".../test_secrets_masker.py", line {line}, in test_exc_tb
                raise RuntimeError("Cannot connect to user:***)
            RuntimeError: Cannot connect to user:***
            """
        )

    def test_masking_in_implicit_context_exceptions(self, logger, caplog):
        """
        Show that redacting password works in context exceptions.
        """
        try:
            try:
                try:
                    raise RuntimeError(f"Cannot connect to user:{PASSWORD}")
                except RuntimeError as ex1:
                    raise RuntimeError(f"Exception: {ex1}")
            except RuntimeError as ex2:
                raise RuntimeError(f"Exception: {ex2}")
        except RuntimeError:
            logger.exception("Err")

        assert "user:password" not in caplog.text
        assert caplog.text.count("user:***") >= 2

    def test_masking_in_explicit_context_exceptions(self, logger, caplog):
        """
        Show that redacting password works in context exceptions.
        """
        exception = None
        try:
            raise RuntimeError(f"Cannot connect to user:{PASSWORD}")
        except RuntimeError as ex:
            exception = ex
        try:
            raise RuntimeError(f"Exception: {exception}") from exception
        except RuntimeError:
            logger.exception("Err")

        line = lineno() - 8

        assert caplog.text == textwrap.dedent(
            f"""\
            ERROR Err
            Traceback (most recent call last):
              File ".../test_secrets_masker.py", line {line}, in test_masking_in_explicit_context_exceptions
                raise RuntimeError(f"Cannot connect to user:{{PASSWORD}}")
            RuntimeError: Cannot connect to user:***

            The above exception was the direct cause of the following exception:

            Traceback (most recent call last):
              File ".../test_secrets_masker.py", line {line + 4}, in test_masking_in_explicit_context_exceptions
                raise RuntimeError(f"Exception: {{exception}}") from exception
            RuntimeError: Exception: Cannot connect to user:***
            """
        )

    def test_redact_exception_with_context_simple(self):
        """
        Test _redact_exception_with_context_or_cause with a simple exception without context or cause.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        exc = RuntimeError(f"Cannot connect to user:{PASSWORD}")
        masker._redact_exception_with_context_or_cause(exc)

        assert "password" not in str(exc.args[0])
        assert "user:***" in str(exc.args[0])

    def test_redact_exception_with_implicit_context(self):
        """
        Test _redact_exception_with_context with exception __context__ (implicit chaining).
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        try:
            try:
                raise RuntimeError(f"Inner error with {PASSWORD}")
            except RuntimeError:
                raise RuntimeError(f"Outer error with {PASSWORD}")
        except RuntimeError as exc:
            captured_exc = exc

        masker._redact_exception_with_context_or_cause(captured_exc)
        assert "password" not in str(captured_exc.args[0])
        assert "password" not in str(captured_exc.__context__.args[0])

    def test_redact_exception_with_explicit_cause(self):
        """
        Test _redact_exception_with_context with exception __cause__ (explicit chaining).
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        try:
            inner = RuntimeError(f"Cause error: {PASSWORD}")
            raise RuntimeError(f"Main error: {PASSWORD}") from inner
        except RuntimeError as exc:
            captured_exc = exc

        masker._redact_exception_with_context_or_cause(captured_exc)
        assert "password" not in str(captured_exc.args[0])
        assert "password" not in str(captured_exc.__cause__.args[0])

    def test_redact_exception_with_circular_context_reference(self):
        """
        Test _redact_exception_with_context handles circular references without infinite recursion.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        exc1 = RuntimeError(f"Error with {PASSWORD}")
        exc2 = RuntimeError(f"Another error with {PASSWORD}")
        # Create circular reference
        exc1.__context__ = exc2
        exc2.__context__ = exc1

        # Should not raise RecursionError
        masker._redact_exception_with_context_or_cause(exc1)

        assert "password" not in str(exc1.args[0])
        assert "password" not in str(exc2.args[0])

    def test_redact_exception_with_max_context_recursion_depth(self):
        """
        Test _redact_exception_with_context respects MAX_RECURSION_DEPTH.
        Once the depth limit is reached, the remaining exception chain is not traversed;
        instead, it is truncated and replaced with a sentinel exception indicating the
        recursion limit was hit, and further chaining is dropped.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        # Create a long chain of exceptions
        exc_chain = RuntimeError(f"Error 0 with {PASSWORD}")
        current = exc_chain
        for i in range(1, 10):
            new_exc = RuntimeError(f"Error {i} with {PASSWORD}")
            current.__context__ = new_exc
            current = new_exc

        masker._redact_exception_with_context_or_cause(exc_chain)

        # Verify redaction happens up to MAX_RECURSION_DEPTH
        # The check is `len(visited) >= MAX_RECURSION_DEPTH` before adding current exception
        # So it processes exactly MAX_RECURSION_DEPTH exceptions (0 through MAX_RECURSION_DEPTH-1)
        current = exc_chain
        for i in range(10):
            assert current, "We should always get some exception here"
            if i < masker.MAX_RECURSION_DEPTH:
                # Should be redacted within the depth limit
                assert "password" not in str(current.args[0]), f"Exception {i} should be redacted"
            else:
                assert "hit recursion limit" in str(current.args[0]), (
                    f"Exception {i} should indicate recursion depth limit hit"
                )
                assert "password" not in str(current.args[0]), f"Exception {i} should not be present"
                assert current.__context__ is None, (
                    f"Exception {i} should not have a context due to depth limit"
                )
                break
            current = current.__context__

    def test_redact_exception_with_circular_cause_reference(self):
        """
        Test _redact_exception_with_context_or_cause handles circular __cause__ references without infinite recursion.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        exc1 = RuntimeError(f"Error with {PASSWORD}")
        exc2 = RuntimeError(f"Another error with {PASSWORD}")
        # Create circular reference using __cause__
        exc1.__cause__ = exc2
        exc2.__cause__ = exc1

        # Should not raise RecursionError
        masker._redact_exception_with_context_or_cause(exc1)

        assert "password" not in str(exc1.args[0])
        assert "password" not in str(exc2.args[0])

    def test_redact_exception_with_max_cause_recursion_depth(self):
        """
        Test _redact_exception_with_context_or_cause respects MAX_RECURSION_DEPTH for __cause__ chains.
        Exceptions beyond the depth limit should be skipped (not redacted).
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        # Create a long chain of exceptions using __cause__
        exc_chain = RuntimeError(f"Error 0 with {PASSWORD}")
        current = exc_chain
        for i in range(1, 10):
            new_exc = RuntimeError(f"Error {i} with {PASSWORD}")
            current.__cause__ = new_exc
            current = new_exc

        masker._redact_exception_with_context_or_cause(exc_chain)

        # Verify redaction happens up to MAX_RECURSION_DEPTH
        # The check is `len(visited) >= MAX_RECURSION_DEPTH` before adding current exception
        # So it processes exactly MAX_RECURSION_DEPTH exceptions (0 through MAX_RECURSION_DEPTH-1)
        current = exc_chain
        for i in range(10):
            assert current, "We should always get some exception here"
            if i < masker.MAX_RECURSION_DEPTH:
                # Should be redacted within the depth limit
                assert "password" not in str(current.args[0]), f"Exception {i} should be redacted"
            else:
                assert "hit recursion limit" in str(current.args[0]), (
                    f"Exception {i} should indicate recursion depth limit hit"
                )
                assert "password" not in str(current.args[0]), f"Exception {i} should not be present"
                assert current.__cause__ is None, f"Exception {i} should not have a cause due to depth limit"
                break
            current = current.__cause__

    def test_redact_exception_with_mixed_cause_and_context_linear(self):
        """
        Test _redact_exception_with_context_or_cause with mixed __cause__ and __context__ in a linear chain.
        This simulates: exception with cause, which has context, which has cause, etc.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        # Build a chain: exc1 -> (cause) -> exc2 -> (context) -> exc3 -> (cause) -> exc4
        exc4 = RuntimeError(f"Error 4 with {PASSWORD}")
        exc3 = RuntimeError(f"Error 3 with {PASSWORD}")
        exc3.__cause__ = exc4
        exc2 = RuntimeError(f"Error 2 with {PASSWORD}")
        exc2.__context__ = exc3
        exc1 = RuntimeError(f"Error 1 with {PASSWORD}")
        exc1.__cause__ = exc2

        masker._redact_exception_with_context_or_cause(exc1)

        # All exceptions should be redacted
        assert "password" not in str(exc1.args[0])
        assert "password" not in str(exc2.args[0])
        assert "password" not in str(exc3.args[0])
        assert "password" not in str(exc4.args[0])

    def test_redact_exception_with_mixed_cause_and_context_branching(self):
        """
        Test with an exception that has both __cause__ and __context__ pointing to different exceptions.
        This creates a branching structure.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        # Create branching structure:
        #     exc1
        #    /    \
        # cause  context
        #  |       |
        # exc2   exc3
        exc2 = RuntimeError(f"Cause error with {PASSWORD}")
        exc3 = RuntimeError(f"Context error with {PASSWORD}")
        exc1 = RuntimeError(f"Main error with {PASSWORD}")
        exc1.__cause__ = exc2
        exc1.__context__ = exc3

        masker._redact_exception_with_context_or_cause(exc1)

        # All three should be redacted
        assert "password" not in str(exc1.args[0])
        assert "password" not in str(exc2.args[0])
        assert "password" not in str(exc3.args[0])

    def test_redact_exception_with_mixed_circular_reference(self):
        """
        Test with circular references involving both __cause__ and __context__.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        # Create circular mixed reference: exc1 -cause-> exc2 -context-> exc1
        exc1 = RuntimeError(f"Error 1 with {PASSWORD}")
        exc2 = RuntimeError(f"Error 2 with {PASSWORD}")
        exc1.__cause__ = exc2
        exc2.__context__ = exc1

        # Should not raise RecursionError
        masker._redact_exception_with_context_or_cause(exc1)

        assert "password" not in str(exc1.args[0])
        assert "password" not in str(exc2.args[0])

    def test_redact_exception_with_mixed_deep_chain(self):
        """
        Test with a deep chain alternating between __cause__ and __context__.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        # Create alternating chain exceeding MAX_RECURSION_DEPTH
        exceptions = [RuntimeError(f"Error {i} with {PASSWORD}") for i in range(10)]

        # Link them: 0 -cause-> 1 -context-> 2 -cause-> 3 -context-> 4 ...
        for i in range(len(exceptions) - 1):
            if i % 2 == 0:
                exceptions[i].__cause__ = exceptions[i + 1]
            else:
                exceptions[i].__context__ = exceptions[i + 1]

        masker._redact_exception_with_context_or_cause(exceptions[0])

        # Check that first MAX_RECURSION_DEPTH are redacted, rest hit the limit
        for i in range(min(len(exceptions), masker.MAX_RECURSION_DEPTH)):
            assert "password" not in str(exceptions[i].args[0]), f"Exception {i} should be redacted"

    def test_redact_exception_with_mixed_diamond_structure(self):
        """
        Test with diamond structure: top exception has both cause and context that converge to same exception.
                exc1
               /    \
           cause  context
             |      |
           exc2   exc3
             \\     /
              exc4
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        exc4 = RuntimeError(f"Bottom error with {PASSWORD}")
        exc2 = RuntimeError(f"Left error with {PASSWORD}")
        exc2.__cause__ = exc4
        exc3 = RuntimeError(f"Right error with {PASSWORD}")
        exc3.__context__ = exc4
        exc1 = RuntimeError(f"Top error with {PASSWORD}")
        exc1.__cause__ = exc2
        exc1.__context__ = exc3

        masker._redact_exception_with_context_or_cause(exc1)

        # All should be redacted, exc4 should be visited only once
        assert "password" not in str(exc1.args[0])
        assert "password" not in str(exc2.args[0])
        assert "password" not in str(exc3.args[0])
        assert "password" not in str(exc4.args[0])

    def test_redact_exception_with_immutable_args(self):
        """
        Test _redact_exception_with_context handles exceptions with immutable args gracefully.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        class ImmutableException(Exception):
            @property
            def args(self):
                return (f"Immutable error with {PASSWORD}",)

        exc = ImmutableException()
        # Should not raise AttributeError
        masker._redact_exception_with_context_or_cause(exc)
        # Note: Since args is immutable, it won't be redacted, but the method shouldn't crash

    def test_redact_exception_with_same_cause_and_context(self):
        """
        Test _redact_exception_with_context when __cause__ is same as __context__.
        """
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        masker.add_mask(PASSWORD)

        try:
            inner = RuntimeError(f"Base error: {PASSWORD}")
            raise RuntimeError(f"Derived error: {PASSWORD}") from inner
        except RuntimeError as exc:
            # Make __context__ same as __cause__
            exc.__context__ = exc.__cause__
            captured_exc = exc

        masker._redact_exception_with_context_or_cause(captured_exc)
        assert "password" not in str(captured_exc.args[0])
        assert "password" not in str(captured_exc.__cause__.args[0])
        # Should only process __cause__ once (optimization check)

    @pytest.mark.parametrize(
        ("name", "value", "expected_mask"),
        [
            (None, "secret", {"secret"}),
            ("apikey", "secret", {"secret"}),
            # the value for "apikey", and "password" should end up masked
            (None, {"apikey": "secret", "other": {"val": "innocent", "password": "foo"}}, {"secret"}),
            (None, ["secret", "other"], {"secret", "other"}),
            # When the "sensitive value" is a dict, don't mask anything
            # (Or should this be mask _everything_ under it ?
            ("api_key", {"other": "innoent"}, set()),
            (None, {"password": ""}, set()),
            (None, "", set()),
        ],
    )
    def test_mask_secret(self, name, value, expected_mask):
        filt = SecretsMasker()
        configure_secrets_masker_for_test(filt)

        filt.add_mask(value, name)
        assert filt.patterns == expected_mask

    @pytest.mark.parametrize(
        ("patterns", "name", "value", "expected"),
        [
            ({"secret"}, None, "secret", "***"),
            (
                {"secret", "foo"},
                None,
                {"apikey": "secret", "other": {"val": "innocent", "password": "foo"}},
                {"apikey": "***", "other": {"val": "innocent", "password": "***"}},
            ),
            ({"secret", "other"}, None, ["secret", "other"], ["***", "***"]),
            # We don't mask dict _keys_.
            ({"secret", "other"}, None, {"data": {"secret": "secret"}}, {"data": {"secret": "***"}}),
            # Non string dict keys
            ({"secret", "other"}, None, {1: {"secret": "secret"}}, {1: {"secret": "***"}}),
            (
                # Since this is a sensitive name, all the values should be redacted!
                {"secret"},
                "api_key",
                {"other": "innoent", "nested": ["x", "y"]},
                {"other": "***", "nested": ["***", "***"]},
            ),
            (
                # Test that masking still works based on name even when no patterns given
                set(),
                "env",
                {"api_key": "masked based on key name", "other": "foo"},
                {"api_key": "***", "other": "foo"},
            ),
        ],
    )
    def test_redact(self, patterns, name, value, expected):
        filt = SecretsMasker()
        configure_secrets_masker_for_test(filt)
        for val in patterns:
            filt.add_mask(val)

        assert filt.redact(value, name) == expected

    def test_redact_masks_whole_secret_when_another_secret_is_its_prefix(self):
        secret = "hunter2-production-key"
        filt = SecretsMasker()
        configure_secrets_masker_for_test(filt)
        # ``patterns`` is a set, so every prefix is registered to make the result independent of its
        # iteration order.
        for length in range(5, len(secret) + 1):
            filt.add_mask(secret[:length])

        assert filt.redact(f"token={secret};") == "token=***;"

    @pytest.mark.parametrize(
        ("name", "value", "expected"),
        [
            ("api_key", "pass", "*️⃣*️⃣*️⃣"),
            ("api_key", ("pass",), ("*️⃣*️⃣*️⃣",)),
            (None, {"data": {"secret": "secret"}}, {"data": {"secret": "*️⃣*️⃣*️⃣"}}),
            # Non string dict keys
            (None, {1: {"secret": "secret"}}, {1: {"secret": "*️⃣*️⃣*️⃣"}}),
            (
                "api_key",
                {"other": "innoent", "nested": ["x", "y"]},
                {"other": "*️⃣*️⃣*️⃣", "nested": ["*️⃣*️⃣*️⃣", "*️⃣*️⃣*️⃣"]},
            ),
        ],
    )
    def test_redact_replacement(self, name, value, expected):
        filt = SecretsMasker()
        configure_secrets_masker_for_test(filt)

        assert filt.redact(value, name, replacement="*️⃣*️⃣*️⃣") == expected

    def test_redact_filehandles(self, caplog):
        filt = SecretsMasker()
        configure_secrets_masker_for_test(filt)
        with open("/dev/null", "w") as handle:
            assert filt.redact(handle, None) == handle

        # We shouldn't have logged a warning here
        assert caplog.messages == []

    @pytest.mark.parametrize(
        ("val", "expected", "max_depth"),
        [
            (["abcdef"], ["***"], None),
            (["abcdef"], ["***"], 1),
            ([[[["abcdef"]]]], [[[["***"]]]], None),
            ([[[[["abcdef"]]]]], [[[[["***"]]]]], None),
            # Registered secrets are redacted at any depth, whatever max_depth says
            ([[[[[["abcdef"]]]]]], [[[[[["***"]]]]]], None),
            ([["abcdef"]], [["***"]], 1),
            (
                {"a": {"b": {"c": {"d": {"e": {"f": {"g": "prefix-abcdef-suffix"}}}}}}},
                {"a": {"b": {"c": {"d": {"e": {"f": {"g": "prefix-***-suffix"}}}}}}},
                None,
            ),
        ],
    )
    def test_redact_max_depth(self, val, expected, max_depth):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)
        secrets_masker.add_mask("abcdef")
        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            got = redact(val, max_depth=max_depth)
            assert got == expected

    @pytest.mark.parametrize(
        ("val", "expected"),
        [
            # Sensitive key at exactly MAX_RECURSION_DEPTH (5) is redacted.
            (
                {"a": {"b": {"c": {"d": {"password": "leaked"}}}}},
                {"a": {"b": {"c": {"d": {"password": "***"}}}}},
            ),
            # Sensitive key one level past MAX_RECURSION_DEPTH is also redacted.
            (
                {"a": {"b": {"c": {"d": {"e": {"password": "leaked"}}}}}},
                {"a": {"b": {"c": {"d": {"e": {"password": "***"}}}}}},
            ),
            # Two levels past MAX_RECURSION_DEPTH, under a non-sensitive
            # intermediate key, still fails closed.
            (
                {"a": {"b": {"c": {"d": {"e": {"f": {"token": "leaked"}}}}}}},
                {"a": {"b": {"c": {"d": {"e": {"f": {"token": "***"}}}}}}},
            ),
            # Other sensitive key names recognised by should_hide_value_for_key.
            (
                {"a": {"b": {"c": {"d": {"e": {"secret": "leaked"}}}}}},
                {"a": {"b": {"c": {"d": {"e": {"secret": "***"}}}}}},
            ),
            (
                {"a": {"b": {"c": {"d": {"e": {"api_key": "leaked"}}}}}},
                {"a": {"b": {"c": {"d": {"e": {"api_key": "***"}}}}}},
            ),
            # A sensitive key wrapped in a list beyond MAX_RECURSION_DEPTH is
            # still redacted: the list is walked unconditionally, mirroring the
            # unbounded dict walk above. Here the list sits at depth 6 (one past
            # the cutoff), reached through the unbounded dict chain a..f.
            (
                {"a": {"b": {"c": {"d": {"e": {"f": [{"password": "leaked"}]}}}}}},
                {"a": {"b": {"c": {"d": {"e": {"f": [{"password": "***"}]}}}}}},
            ),
            # Same for a tuple-wrapped sensitive key past MAX_RECURSION_DEPTH
            # (a set cannot hold a dict, so only list/tuple are exercised here).
            (
                {"a": {"b": {"c": {"d": {"e": {"f": ({"token": "leaked"},)}}}}}},
                {"a": {"b": {"c": {"d": {"e": {"f": ({"token": "***"},)}}}}}},
            ),
        ],
    )
    def test_redact_sensitive_key_past_max_depth(self, val, expected):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)
        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            assert redact(val) == expected

    def test_redact_with_str_type(self, logger, caplog):
        """
        SecretsMasker's re replacer has issues handling a redactable item of type
        `str` with required constructor args. This test ensures there is a shim in
        place that avoids any issues.
        See: https://github.com/apache/airflow/issues/19816#issuecomment-983311373
        """

        class StrLikeClassWithRequiredConstructorArg(str):
            def __init__(self, required_arg):
                pass

        text = StrLikeClassWithRequiredConstructorArg("password")
        logger.info("redacted: %s", text)

        # we expect the object's __str__() output to be logged (no warnings due to a failed masking)
        assert caplog.messages == ["redacted: ***"]

    @pytest.mark.parametrize(
        ("state", "expected"),
        [
            (MyEnum.testname, "testvalue"),
        ],
    )
    def test_redact_state_enum(self, logger, caplog, state, expected):
        logger.info("State: %s", state)
        assert caplog.text == f"INFO State: {expected}\n"
        assert "TypeError" not in caplog.text

    def test_reset_secrets_masker(
        self,
    ):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)
        secrets_masker.add_mask("mask_this")
        secrets_masker.add_mask("and_this")
        secrets_masker.add_mask("maybe_this_too")

        val = ["mask_this", "and_this", "maybe_this_too"]

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            got = redact(val)
            assert got == ["***"] * 3

            reset_secrets_masker()

            got = redact(val)
            assert got == val

    def test_property_for_log_masking(self, monkeypatch):
        """Test that log masking enable/disable methods."""

        # store the original state before any patching
        state = SecretsMasker.mask_secrets_in_logs

        with monkeypatch.context() as mp:
            mp.setattr(SecretsMasker, "mask_secrets_in_logs", True)

            masker1 = SecretsMasker()
            masker2 = SecretsMasker()

            assert masker1.is_log_masking_enabled()
            assert masker2.is_log_masking_enabled()

            masker2.disable_log_masking()
            assert not masker1.is_log_masking_enabled()
            assert not masker2.is_log_masking_enabled()

            masker1.enable_log_masking()
            assert masker1.is_log_masking_enabled()
            assert masker2.is_log_masking_enabled()

        # assert we restored the original state
        assert SecretsMasker.mask_secrets_in_logs == state


class TestShouldHideValueForKey:
    @pytest.mark.parametrize(
        ("key", "expected_result"),
        [
            ("", False),
            (None, False),
            ("key", False),
            ("google_api_key", True),
            ("GOOGLE_API_KEY", True),
            ("GOOGLE_APIKEY", True),
            (1, False),
            # webhook_url / bearer / dsn / auth_header / service_key in DEFAULT_SENSITIVE_FIELDS.
            # Matching is case-insensitive substring on the normalised key, so
            # snake_case variants (and underscore-bearing prefixes/suffixes) are
            # covered; camelCase / PascalCase keys are split on word boundaries
            # first (see the camelCase cases below).
            ("webhook_url", True),
            ("WEBHOOK_URL", True),
            ("slack_webhook_url", True),
            ("bearer", True),
            ("Bearer", True),
            ("auth_bearer", True),
            ("dsn", True),
            ("DSN", True),
            ("auth_header", True),
            ("AUTH_HEADER", True),
            ("custom_auth_header", True),
            ("service_key", True),
            ("my_service_key", True),
            ("spark.hadoop.fs.s3a.bucket.spark.access.key", True),
            ("spark.hadoop.fs.s3a.bucket.spark.secret.key", True),
            ("spark.sql.catalog.kometa.token", True),
            ("my-access-key", True),
            ("auth.example.com/token", True),
            ("spark.executor.memory", False),
            ("spark.driver.cores", False),
            # camelCase / PascalCase keys matching multi-word default fields.
            ("privateKey", True),
            ("PrivateKey", True),
            ("privateKEY", True),
            ("sshPrivateKey", True),
            ("connectionString", True),
            ("webhookUrl", True),
            ("webhookURL", True),
            ("slackWebhookUrl", True),
            ("accessKey", True),
            ("accessKeyId", True),
            ("authHeader", True),
            ("keyfileDict", True),
            ("serviceAccount", True),
            ("serviceAccountName", True),
            ("serviceKey", True),
            ("apiKey", True),
            ("APIKey", True),
            ("accessToken", True),
            ("oauth2Token", True),
            ("proxyPassword", True),
            # camelCase keys that do not contain a sensitive field stay visible.
            ("primaryKey", False),
            ("connectionTimeout", False),
            ("serviceName", False),
            ("webhookName", False),
        ],
    )
    def test_hiding_defaults(self, key, expected_result):
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        assert expected_result == masker.should_hide_value_for_key(key)

    @pytest.mark.parametrize(
        ("key", "expected_result"),
        [
            ("account_key", True),
            ("app_key", True),
            ("certificate", True),
            ("certificate_data", True),
            ("credential", True),
            ("extra_credential", True),
            ("extra__trino__extra_credential", True),
            ("keytab", True),
            ("kube_config", True),
            ("KUBE_CONFIG", True),
            ("oauth", True),
            ("routing_key", True),
            ("session_key", True),
            ("thumbprint", True),
            ("webhook_endpoint", True),
            ("write_key", True),
            ("extra__kubernetes__kube_config", True),
            ("extra__wasb__account_key", True),
            ("kubeConfig", True),
            ("routingKey", True),
            ("kube_config_path", False),
            ("kubeConfigPath", False),
            ("extra__kubernetes__kube_config_path", False),
            ("credential_config_file", False),
            ("certificate_path", False),
            ("service_principal_oauth", False),
        ],
    )
    def test_hiding_whole_field_names(self, key, expected_result):
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)
        assert expected_result == masker.should_hide_value_for_key(key)

    @pytest.mark.parametrize(
        ("sensitive_variable_fields", "key", "expected_result"),
        [
            ("key", "TRELLO_KEY", True),
            ("key", "TRELLO_API_KEY", True),
            ("key", "GITHUB_APIKEY", True),
            ("key, token", "TRELLO_TOKEN", True),
            ("mysecretword, mysensitivekey", "GITHUB_mysecretword", True),
            ("mysensitivekey", "mySensitiveKey", True),
            ("my_sensitive_key", "mySensitiveKey", True),
            ("my_sensitive_key", "MySensitiveKey", True),
            (None, "TRELLO_API", False),
            ("token", "TRELLO_KEY", False),
            ("token, mysecretword", "TRELLO_KEY", False),
        ],
    )
    def test_hiding_config(self, sensitive_variable_fields, key, expected_result):
        env_value = str(sensitive_variable_fields) if sensitive_variable_fields is not None else ""
        with env_vars({"AIRFLOW__CORE__SENSITIVE_VAR_CONN_NAMES": env_value}):
            masker = SecretsMasker()
            sensitive_fields = list(DEFAULT_SENSITIVE_FIELDS)
            if sensitive_variable_fields:
                additional_fields = {
                    field.strip() for field in sensitive_variable_fields.split(",") if field.strip()
                }
                sensitive_fields = list(DEFAULT_SENSITIVE_FIELDS | additional_fields)

            configure_secrets_masker_for_test(masker, sensitive_fields=sensitive_fields)
            assert expected_result == masker.should_hide_value_for_key(key)

    @pytest.mark.parametrize("hide_sensitive_var_conn_fields", [True, False])
    def test_hiding_disabled(self, hide_sensitive_var_conn_fields):
        """Test that hiding can be disabled via hide_sensitive_var_conn_fields."""
        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)

        masker.hide_sensitive_var_conn_fields = hide_sensitive_var_conn_fields
        assert masker.should_hide_value_for_key("password") is hide_sensitive_var_conn_fields
        assert masker.should_hide_value_for_key("GOOGLE_API_KEY") is hide_sensitive_var_conn_fields


class ShortExcFormatter(logging.Formatter):
    """Don't include full path in exc_info messages"""

    def formatException(self, exc_info):
        formatted = super().formatException(exc_info)
        return formatted.replace(__file__, ".../" + os.path.basename(__file__))


class TestRedactedIO:
    @pytest.fixture(scope="class", autouse=True)
    def reset_secrets_masker(self):
        self.secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(self.secrets_masker)
        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker",
            return_value=self.secrets_masker,
        ):
            mask_secret(PASSWORD)
            yield

    def test_redacts_from_print(self, capsys):
        # Without redacting, password is printed.
        print(PASSWORD)
        stdout = capsys.readouterr().out
        assert stdout == f"{PASSWORD}\n"
        assert "***" not in stdout

        # With context manager, password is redacted.
        with contextlib.redirect_stdout(RedactedIO()):
            print(PASSWORD)
        stdout = capsys.readouterr().out
        assert stdout == "***\n"

    def test_write(self, capsys):
        RedactedIO().write(PASSWORD)
        stdout = capsys.readouterr().out
        assert stdout == "***"

    def test_writelines(self, capsys):
        RedactedIO().writelines([f"{PASSWORD}\n", f"and {PASSWORD}\n"])
        stdout = capsys.readouterr().out
        assert stdout == "***\nand ***\n"
        assert PASSWORD not in stdout

    def test_input_builtin(self, monkeypatch):
        """
        Test that when redirect is inplace the `input()` builtin works.

        This is used by debuggers!
        """
        monkeypatch.setattr(sys, "stdin", StringIO("a\n"))
        with contextlib.redirect_stdout(RedactedIO()):
            assert input() == "a"


class TestMaskSecretAdapter:
    @pytest.fixture(autouse=True)
    def reset_secrets_masker_and_skip_escape(self):
        self.secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(self.secrets_masker)
        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker",
            return_value=self.secrets_masker,
        ):
            with patch("airflow_shared.secrets_masker.secrets_masker.re.escape", lambda x: x):
                yield

    def test_calling_mask_secret_adds_adaptations_for_returned_str(self):
        import urllib.parse

        with env_vars({"AIRFLOW__LOGGING__SECRET_MASK_ADAPTER": "urllib.parse.quote"}):
            # Manually configure the adapter since we don't read from config anymore
            self.secrets_masker.secret_mask_adapter = urllib.parse.quote
            mask_secret("secret<>&", None)

        assert self.secrets_masker.patterns == {"secret%3C%3E%26", "secret<>&"}

    def test_calling_mask_secret_adds_adaptations_for_returned_iterable(self):
        import urllib.parse

        with env_vars({"AIRFLOW__LOGGING__SECRET_MASK_ADAPTER": "urllib.parse.urlparse"}):
            # Manually configure the adapter since we don't read from config anymore
            self.secrets_masker.secret_mask_adapter = urllib.parse.urlparse
            mask_secret("https://airflow.apache.org/docs/apache-airflow/stable", "password")

        assert self.secrets_masker.patterns == {
            "https",
            "airflow.apache.org",
            "/docs/apache-airflow/stable",
            "https://airflow.apache.org/docs/apache-airflow/stable",
        }

    def test_calling_mask_secret_not_set(self):
        with env_vars({"AIRFLOW__LOGGING__SECRET_MASK_ADAPTER": ""}):
            # Ensure no adapter is set
            self.secrets_masker.secret_mask_adapter = None
            mask_secret("a secret")

        assert self.secrets_masker.patterns == {"a secret"}

    @pytest.mark.parametrize(
        ("secret", "should_be_masked", "is_first_short", "comment"),
        [
            ("abc", False, True, "short secret with first warning"),
            ("def", False, False, "short secret with no warning"),
            ("airflow", False, False, "keyword that should be skipped"),
            ("valid_secret", True, False, "valid secret that should be masked"),
        ],
    )
    def test_add_mask_short_secrets_and_skip_keywords(
        self, caplog, secret, should_be_masked, is_first_short, comment
    ):
        if is_first_short:
            SecretsMasker._has_warned_short_secret = False
        else:
            SecretsMasker._has_warned_short_secret = True

        filt = SecretsMasker()
        configure_secrets_masker_for_test(filt, min_length=5)

        caplog.clear()

        filt.add_mask(secret)

        if is_first_short:
            assert "Skipping masking for a secret as it's too short" in caplog.text
            assert len(caplog.records) == 1
        else:
            assert "Skipping masking for a secret as it's too short" not in caplog.text

        if should_be_masked:
            assert secret in filt.patterns
        else:
            assert secret not in filt.patterns

        caplog.clear()

        if should_be_masked:
            assert filt.replacer is not None


class TestStructuredVsUnstructuredMasking:
    def test_structured_sensitive_fields_always_masked(self):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker, min_length=5)

        short_password = "pwd"
        short_token = "tk"
        short_api_key = "key"

        test_data = {
            "password": short_password,
            "api_key": short_token,
            "connection": {"secret": short_api_key},
        }

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            redacted_data = redact(test_data)

            assert redacted_data["password"] == "***"
            assert redacted_data["api_key"] == "***"
            assert redacted_data["connection"]["secret"] == "***"

    def test_unstructured_text_min_length_enforced(self):
        secrets_masker = SecretsMasker()
        min_length = 5
        configure_secrets_masker_for_test(secrets_masker, min_length=min_length)

        short_secret = "abc"
        long_secret = "abcdef"

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            secrets_masker.add_mask(short_secret)
            secrets_masker.add_mask(long_secret)

            assert short_secret not in secrets_masker.patterns
            assert long_secret in secrets_masker.patterns

            test_data = f"Containing {short_secret} and {long_secret}"
            redacted = secrets_masker.redact(test_data)

            assert short_secret in redacted
            assert long_secret not in redacted
            assert "***" in redacted


class TestContainerTypesRedaction:
    def test_kubernetes_env_var_redaction(self):
        class MockV1EnvVar:
            def __init__(self, name, value):
                self.name = name
                self.value = value

            def to_dict(self):
                return {"name": self.name, "value": self.value}

        secret_env_var = MockV1EnvVar("password", "secret_password")
        normal_env_var = MockV1EnvVar("app_name", "my_app")

        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            with patch(
                "airflow_shared.secrets_masker.secrets_masker._is_v1_env_var",
                side_effect=lambda a: isinstance(a, MockV1EnvVar),
            ):
                redacted_secret = redact(secret_env_var)
                redacted_normal = redact(normal_env_var)

                assert redacted_secret["value"] == "***"
                assert redacted_normal["value"] == "my_app"

    def test_deeply_nested_mixed_structures(self):
        nested_data = {
            "level1": {
                "normal_key": "normal_value",
                "password": "secret_pass",
                "level2": [
                    {"api_key": "secret_key", "user": "normal_user"},
                    ("token", "secret_token"),
                    {"nested_list": ["normal", "password=secret"]},
                ],
            }
        }

        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)

        secrets_masker.add_mask("secret_token")
        secrets_masker.add_mask("password=secret")

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            redacted_data = redact(nested_data)

            assert redacted_data["level1"]["normal_key"] == "normal_value"
            assert redacted_data["level1"]["password"] == "***"
            assert redacted_data["level1"]["level2"][0]["api_key"] == "***"
            assert redacted_data["level1"]["level2"][0]["user"] == "normal_user"
            assert redacted_data["level1"]["level2"][1][1] == "***"

            nested_list_str = str(redacted_data["level1"]["level2"][2]["nested_list"])
            assert "password=secret" not in nested_list_str
            assert "password=***" in nested_list_str or "***" in nested_list_str


class TestEdgeCases:
    def test_circular_references(self):
        circular_dict: dict[str, any] = {"key": "value", "password": "secret_password"}
        circular_dict["self_ref"] = circular_dict

        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            redacted_data = redact(circular_dict)

            assert redacted_data["key"] == "value"
            assert redacted_data["password"] == "***"

            assert isinstance(redacted_data["self_ref"], dict)

    def test_regex_special_chars_in_secrets(self):
        regex_secrets = ["password+with*chars", "token.with[special]chars", "api_key^that$needs(escaping)"]

        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)

        for secret in regex_secrets:
            secrets_masker.add_mask(secret)

        test_string = f"Contains {regex_secrets[0]} and {regex_secrets[1]} and {regex_secrets[2]}"

        redacted = secrets_masker.redact(test_string)

        for secret in regex_secrets:
            assert secret not in redacted

        assert redacted.count("***") == 3
        assert redacted.startswith("Contains ")
        assert " and " in redacted

    def test_multiline_secret_masked_when_split_into_adjacent_literals(self):
        secret = "-----BEGIN KEY-----\nabcDEF123\nxyz789\n-----END KEY-----"
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)
        secrets_masker.add_mask(secret)

        formatted = textwrap.dedent(
            r"""
            {'name': 'MULTI',
             'value': '-----BEGIN KEY-----\n'
                      'abcDEF123\n'
                      'xyz789\n'
                      '-----END KEY-----'}
            """
        )
        expected = textwrap.dedent(
            r"""
            {'name': 'MULTI',
             'value': '***\n'
                      '***\n'
                      '***\n'
                      '***'}
            """
        )

        assert secrets_masker.redact(formatted) == expected

    @pytest.mark.parametrize("newline", ["\n", "\r\n"])
    def test_multiline_secret_registers_stripped_lines(self, newline):
        secret = newline.join(["  first-line-1  ", "", "second-line-2"])
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)
        secrets_masker.add_mask(secret)

        assert {r"first\-line\-1", r"second\-line\-2"} <= secrets_masker.patterns
        assert secrets_masker.redact(f"x {secret} y") == "x *** y"

        single_line_masker = SecretsMasker()
        configure_secrets_masker_for_test(single_line_masker)
        single_line_masker.add_mask("  error  ")
        assert single_line_masker.patterns == {r"\ \ error\ \ "}

    @pytest.mark.parametrize(("newline", "escaped"), [("\n", r"\n"), ("\r\n", r"\r\n")])
    def test_secret_with_trailing_newline_registers_stripped_value(self, newline, escaped):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)
        secrets_masker.add_mask(f"token-value{newline}")

        assert r"token\-value" in secrets_masker.patterns
        assert secrets_masker.redact(f"{{'v': 'token-value{escaped}'}}") == f"{{'v': '***{escaped}'}}"


class TestDirectMethodCalls:
    def test_redact_all_directly(self):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)

        test_data = {
            "string": "should_be_masked",
            "number": 12345,
            "boolean": True,
            "list": ["item1", "item2"],
            "dict": {"k1": "v1", "k2": "v2"},
            "nested": {"tuple": ("a", "b", "c"), "set": {"x", "y", "z"}},
        }

        result = secrets_masker._redact_all(test_data, depth=0, replacement="***")

        assert result["string"] == "***"
        # Non-string scalars are redacted too -- _redact_all is the fail-closed
        # path taken once a key name is judged sensitive.
        assert result["number"] == "***"
        assert result["boolean"] == "***"
        assert all(val == "***" for val in result["list"])
        assert all(val == "***" for val in result["dict"].values())
        assert all(val == "***" for val in result["nested"]["tuple"])
        assert isinstance(result["nested"]["set"], tuple)
        assert all(val == "***" for val in result["nested"]["set"])


class TestNonStringRedactionForSensitiveKeys:
    """A sensitive key name must redact its value whatever the value's type."""

    @pytest.fixture
    def masker(self):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)
        return secrets_masker

    @pytest.mark.parametrize(
        "value",
        [
            pytest.param(1234, id="int"),
            pytest.param(1234.5, id="float"),
            pytest.param(True, id="bool-true"),
            pytest.param(False, id="bool-false"),
            pytest.param(0, id="int-zero"),
            pytest.param(None, id="none"),
            pytest.param(b"binary-secret", id="bytes"),
            pytest.param("12ab", id="str"),
        ],
    )
    def test_scalar_redacted_for_sensitive_key(self, masker, value):
        """Values of any type are masked once the key name is sensitive."""
        assert masker.redact(value, "test-password-a") == "***"

    def test_non_sensitive_key_leaves_scalars_alone(self, masker):
        """The fix must not start masking values under harmless key names."""
        assert masker.redact(1234, "some-count") == 1234
        assert masker.redact(True, "some-flag") is True
        assert masker.redact(None, "some-optional") is None

    def test_nested_non_string_values_are_redacted(self, masker):
        """Containers under a sensitive key are walked and every leaf replaced."""
        result = masker.redact({"pin": 1234, "nested": {"attempts": 3, "ok": False}}, "my_token")

        assert result == {"pin": "***", "nested": {"attempts": "***", "ok": "***"}}

    def test_non_string_under_nested_sensitive_key(self, masker):
        """A sensitive key nested inside a non-sensitive structure is still caught."""
        result = masker.redact({"conn": {"password": 12345, "port": 5432}})

        assert result == {"conn": {"password": "***", "port": 5432}}

    def test_merge_restores_original_non_string_value(self, masker):
        """
        Redacting non-strings must not break the merge() round trip.

        merge() restores the original whenever the redacted value is still the
        replacement sentinel, so an untouched numeric secret survives a
        read-modify-write cycle unchanged.
        """
        original = 1234
        redacted = masker.redact(original, "test-password-b")
        assert redacted == "***"
        assert masker.merge(redacted, original, "test-password-b") == original

    def test_merge_keeps_edited_non_string_value(self, masker):
        """A genuinely updated value still wins over the original."""
        assert masker.merge(5678, 1234, "test-password-b") == 5678


class TestMixedDataScenarios:
    def test_mixed_structured_unstructured_data(self):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)

        unstructured_secret = "this_is_a_secret_pattern"
        secrets_masker.add_mask(unstructured_secret)

        mixed_data = {
            "normal_field": "normal_value",
            "password": "short_pw",
            "description": f"Text containing {unstructured_secret} that should be masked",
            "nested": {"token": "tk", "info": "No secrets here"},
        }

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            redacted_data = redact(mixed_data)

            assert redacted_data["normal_field"] == "normal_value"
            assert redacted_data["password"] == "***"
            assert unstructured_secret not in redacted_data["description"]
            assert "***" in redacted_data["description"]
            assert redacted_data["nested"]["token"] == "***"
            assert redacted_data["nested"]["info"] == "No secrets here"

    def test_nested_camel_case_keys(self):
        secrets_masker = SecretsMasker()
        configure_secrets_masker_for_test(secrets_masker)

        data = {"connection": {"privateKey": "pk", "connectionString": "cs", "serviceName": "svc"}}

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._secrets_masker", return_value=secrets_masker
        ):
            redacted_data = redact(data)

        assert redacted_data == {
            "connection": {"privateKey": "***", "connectionString": "***", "serviceName": "svc"}
        }


def _user(name: str, password: str) -> dict[str, str]:
    return {"name": name, "password": password}


def _node(host: str, password: str) -> dict[str, str]:
    return {"host": host, "password": password}


ALICE, BOB, CAROL = _user("alice", "A"), _user("bob", "B"), _user("carol", "C")
ALICE_SHOWN, BOB_SHOWN, CAROL_SHOWN = _user("alice", "***"), _user("bob", "***"), _user("carol", "***")
STORED_USERS = {"users": [ALICE, BOB, CAROL]}
CLUSTERS = {
    "clusters": [
        {"name": "c1", "nodes": [_node("n1", "p1"), _node("n2", "p2")]},
        {"name": "c2", "nodes": [_node("n3", "p3")]},
    ]
}
C2_SHOWN = {"name": "c2", "nodes": [_node("n3", "***")]}


class TestSecretsMaskerMerge:
    """Test the merge functionality for restoring original values from redacted data."""

    def setup_method(self):
        self.masker = SecretsMasker()
        configure_secrets_masker_for_test(self.masker)

    @pytest.mark.parametrize(
        ("new_value", "old_value", "name", "expected"),
        [
            ("***", "original_secret", "password", "original_secret"),
            ("new_secret", "original_secret", "password", "new_secret"),
            ("***", "original_value", "normal_field", "***"),
            ("new_value", "original_value", "normal_field", "new_value"),
            ("***", "original_value", None, "***"),
            ("new_value", "original_value", None, "new_value"),
        ],
    )
    def test_merge_simple_strings(self, new_value, old_value, name, expected):
        result = self.masker.merge(new_value, old_value, name)
        assert result == expected

    @pytest.mark.parametrize(
        ("old_data", "new_data", "expected"),
        [
            (
                {
                    "password": "original_password",
                    "api_key": "original_api_key",
                    "normal_field": "original_normal",
                },
                {
                    "password": "***",
                    "api_key": "new_api_key",
                    "normal_field": "new_normal",
                },
                {
                    "password": "original_password",
                    "api_key": "new_api_key",
                    "normal_field": "new_normal",
                },
            ),
            (
                {
                    "config": {"password": "original_password", "host": "original_host"},
                    "credentials": {"api_key": "original_api_key", "username": "original_user"},
                },
                {
                    "config": {
                        "password": "***",
                        "host": "new_host",
                    },
                    "credentials": {
                        "api_key": "new_api_key",
                        "username": "new_user",
                    },
                },
                {
                    "config": {
                        "password": "original_password",
                        "host": "new_host",
                    },
                    "credentials": {
                        "api_key": "new_api_key",
                        "username": "new_user",
                    },
                },
            ),
        ],
    )
    def test_merge_dictionaries(self, old_data, new_data, expected):
        result = self.masker.merge(new_data, old_data)
        assert result == expected

    @pytest.mark.parametrize(
        ("old_data", "new_data", "name", "expected"),
        [
            # Lists
            (
                ["original_item1", "original_item2", "original_item3"],
                ["new_item1", "new_item2"],
                None,
                ["new_item1", "new_item2"],
            ),
            (
                ["original_item1", "original_item2"],
                ["new_item1", "new_item2", "new_item3", "new_item4"],
                None,
                ["new_item1", "new_item2", "new_item3", "new_item4"],
            ),
            (
                ["secret1", "secret2", "secret3"],
                ["***", "new_secret2", "***"],
                "password",
                ["secret1", "new_secret2", "secret3"],
            ),
            (
                ["value1", "value2", "value3"],
                ["***", "new_value2", "***"],
                "normal_list",
                ["***", "new_value2", "***"],
            ),
            # Tuples
            (
                ("original_item1", "original_item2", "original_item3"),
                ("new_item1", "new_item2"),
                None,
                ("new_item1", "new_item2"),
            ),
            (
                ("original_item1", "original_item2"),
                ("new_item1", "new_item2", "new_item3", "new_item4"),
                None,
                ("new_item1", "new_item2", "new_item3", "new_item4"),
            ),
            (
                ("secret1", "secret2", "secret3"),
                ("***", "new_secret2", "***"),
                "password",
                ("secret1", "new_secret2", "secret3"),
            ),
            (
                ("value1", "value2", "value3"),
                ("***", "new_value2", "***"),
                "normal_tuple",
                ("***", "new_value2", "***"),
            ),
            # Sets
            (
                {"original_item1", "original_item2", "original_item3"},
                {"new_item1", "new_item2"},
                None,
                {"new_item1", "new_item2"},
            ),
            (
                {"original_item1", "original_item2"},
                {"new_item1", "new_item2", "new_item3", "new_item4"},
                None,
                {"new_item1", "new_item2", "new_item3", "new_item4"},
            ),
            (
                {"secret1", "secret2", "secret3"},
                {"***", "new_secret2", "***"},
                "password",
                {"***", "new_secret2", "***"},
            ),
            (
                {"value1", "value2", "value3"},
                {"***", "new_value2", "***"},
                "normal_tuple",
                {"***", "new_value2", "***"},
            ),
        ],
    )
    def test_merge_collections(self, old_data, new_data, name, expected):
        result = self.masker.merge(new_data, old_data, name)
        assert result == expected

    @pytest.mark.parametrize(
        ("stored", "submitted", "expected"),
        [
            pytest.param(
                STORED_USERS, {"users": [ALICE_SHOWN, BOB_SHOWN, CAROL_SHOWN]}, STORED_USERS, id="unchanged"
            ),
            pytest.param(
                STORED_USERS,
                {"users": [_user("alice2", "***"), _user("bob2", "***"), CAROL_SHOWN]},
                {"users": [_user("alice2", "A"), _user("bob2", "B"), CAROL]},
                id="rename-two-in-place",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [ALICE_SHOWN, _user("bob", "B-new"), CAROL_SHOWN]},
                {"users": [ALICE, _user("bob", "B-new"), CAROL]},
                id="new-password-in-place",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [_user("dave", "D"), ALICE_SHOWN, BOB_SHOWN, CAROL_SHOWN]},
                {"users": [_user("dave", "D"), ALICE, BOB, CAROL]},
                id="insert-first",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [_user("alice2", "***"), _user("bob2", "***"), CAROL_SHOWN, _user("dave", "D")]},
                {"users": [_user("alice2", "A"), _user("bob2", "B"), CAROL, _user("dave", "D")]},
                id="rename-two-and-append",
            ),
            pytest.param(
                STORED_USERS, {"users": [BOB_SHOWN, CAROL_SHOWN]}, {"users": [BOB, CAROL]}, id="remove-first"
            ),
            pytest.param(
                STORED_USERS,
                {"users": [{"password": "***", "name": "bob"}, CAROL_SHOWN]},
                {"users": [BOB, CAROL]},
                id="remove-first-with-keys-reordered",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [BOB_SHOWN, ALICE_SHOWN, CAROL_SHOWN]},
                {"users": [BOB, ALICE, CAROL]},
                id="swap",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [_user("bob2", "***"), ALICE_SHOWN, CAROL_SHOWN]},
                {"users": [_user("bob2", "B"), ALICE, CAROL]},
                id="swap-and-rename-one",
            ),
            pytest.param(
                {"users": [_user("x", "1"), _user("y", "Y"), _user("x", "2")]},
                {"users": [_user("x", "***"), _user("x", "***")]},
                {"users": [_user("x", "1"), _user("x", "2")]},
                id="look-alikes-keep-order-when-another-is-removed",
            ),
            pytest.param(
                {"users": [{"password": "T1"}, {"password": "T2"}]},
                {"users": [{"password": "***"}, {"password": "T-new"}]},
                {"users": [{"password": "T1"}, {"password": "T-new"}]},
                id="secret-only-new-value-in-place",
            ),
            pytest.param(
                {"passwords": ["P1", "P2", "P3"]},
                {"passwords": ["***", "***", "***", "P4"]},
                {"passwords": ["P1", "P2", "P3", "P4"]},
                id="sensitive-values-append",
            ),
            pytest.param(
                CLUSTERS,
                {"clusters": [{"name": "c1", "nodes": [_node("n2", "***"), _node("n1", "***")]}, C2_SHOWN]},
                {
                    "clusters": [
                        {"name": "c1", "nodes": [_node("n2", "p2"), _node("n1", "p1")]},
                        CLUSTERS["clusters"][1],
                    ]
                },
                id="inner-list-reordered",
            ),
            pytest.param(
                {"items": [ALICE, "plain", BOB]},
                {"items": ["plain", BOB_SHOWN]},
                {"items": ["plain", BOB]},
                id="mixed-list-remove-record",
            ),
            pytest.param(
                {
                    "users": [
                        {"name": "alice", "password": "A", "token": "tA"},
                        {"name": "bob", "password": "B", "token": "tB"},
                    ]
                },
                {
                    "users": [
                        {"name": "bob", "password": "B2", "token": "***"},
                        {"name": "dave", "password": "D", "token": "tD"},
                    ]
                },
                {
                    "users": [
                        {"name": "bob", "password": "B2", "token": "tB"},
                        {"name": "dave", "password": "D", "token": "tD"},
                    ]
                },
                id="new-secret-next-to-a-masked-one-after-remove-and-add",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [_user("alice", "A2"), _user("bob2", "***"), CAROL_SHOWN]},
                {"users": [_user("alice", "A2"), _user("bob2", "B"), CAROL]},
                id="new-secret-and-rename-another-in-place",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [_user("bob2", "***"), _user("alice", "A2"), CAROL_SHOWN]},
                {"users": [_user("bob2", "B"), _user("alice", "A2"), CAROL]},
                id="new-secret-and-rename-another-swapped",
            ),
            pytest.param(
                {"items": [{"name": "no-secret"}, BOB]},
                {"items": [{"name": "edited"}, _user("bob2", "***")]},
                {"items": [{"name": "edited"}, _user("bob2", "B")]},
                id="edit-a-record-without-secrets-and-rename-another",
            ),
            pytest.param(
                {"secrets": [{"id": "i1", "key": "k1"}, {"id": "i2", "key": "k2", "salt": "s2"}]},
                {"secrets": [{"id": "***", "key": "k-new", "salt": "***"}]},
                {"secrets": [{"id": "i2", "key": "k-new", "salt": "s2"}]},
                id="sensitive-records-remove-one-and-new-secret",
            ),
            pytest.param(
                {"password": {"a": {"b": {"c": {"d": {"e": ["P1", "P2"]}}}}}},
                {"password": {"a": {"b": {"c": {"d": {"e": ["***", "P-new"]}}}}}},
                {"password": {"a": {"b": {"c": {"d": {"e": ["P1", "P-new"]}}}}}},
                id="list-shown-collapsed-into-the-mask",
            ),
        ],
    )
    def test_merge_restores_list_items_from_their_own_stored_item(self, stored, submitted, expected):
        assert self.masker.merge(submitted, stored) == expected

    def test_merge_keeps_an_edit_to_a_value_that_compares_equal(self):
        stored = {"users": [{"name": "alice", "enabled": 1, "password": "A"}, BOB]}
        submitted = {"users": [{"name": "alice", "enabled": True, "password": "***"}, BOB_SHOWN]}

        merged = self.masker.merge(submitted, stored)

        assert merged["users"][0]["enabled"] is True
        assert merged["users"][0]["password"] == "A"

    @pytest.mark.parametrize(
        ("stored", "submitted", "path"),
        [
            pytest.param(
                STORED_USERS,
                {"users": [_user("bob2", "***"), CAROL_SHOWN]},
                "users",
                id="remove-and-edit-another",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [_user("bob2", "***"), CAROL_SHOWN, _user("dave", "D")]},
                "users",
                id="remove-rename-and-add",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [ALICE_SHOWN, BOB_SHOWN, CAROL_SHOWN, _user("alice2", "***")]},
                "users",
                id="copy-renamed",
            ),
            pytest.param(
                STORED_USERS,
                {"users": [_user("dave", "D"), _user("alice2", "***"), _user("bob2", "***"), CAROL_SHOWN]},
                "users",
                id="insert-first-and-rename-two",
            ),
            pytest.param(
                {"users": [{"password": "T1"}, {"password": "T2"}]},
                {"users": [{"password": "***"}]},
                "users",
                id="secret-only-remove-one",
            ),
            pytest.param(
                {"passwords": ["P1", "P2", "P3"]},
                {"passwords": ["***", "***"]},
                "passwords",
                id="sensitive-values-remove-one",
            ),
            pytest.param(
                {"clusters": [{"name": "c1", "nodes": [_node("n", "p1"), _node("n", "p2")]}]},
                {"clusters": [{"name": "c1", "nodes": [_node("n", "***")]}]},
                "clusters[0].nodes",
                id="nested-path",
            ),
            pytest.param([ALICE, BOB], [_user("bob2", "***")], "", id="top-level-list"),
        ],
    )
    def test_merge_rejects_masked_values_it_cannot_place(self, stored, submitted, path):
        with pytest.raises(MaskedValueMergeError) as err:
            self.masker.merge(submitted, stored)
        assert err.value.path == path

    @pytest.mark.parametrize(("path", "where"), [("users", '"users"'), ("", "the top-level list")])
    def test_masked_value_merge_error_message(self, path, where):
        assert str(MaskedValueMergeError(path)) == (
            f"Cannot tell which stored item the masked values in {where} belong to after this edit. "
            "Re-enter those values to save this change."
        )

    def test_merge_mismatched_types(self):
        old_data = {"key": "value"}
        new_data = "some_string"  # Different type

        # When types don't match, prefer the new item
        expected = "some_string"

        result = self.masker.merge(new_data, old_data)
        assert result == expected

    def test_merge_with_missing_keys(self):
        old_data = {"password": "original_password", "old_only_key": "old_value", "common_key": "old_common"}

        new_data = {
            "password": "***",
            "new_only_key": "new_value",
            "common_key": "new_common",
        }

        expected = {
            "password": "original_password",
            "new_only_key": "new_value",
            "common_key": "new_common",
        }

        result = self.masker.merge(new_data, old_data)
        assert result == expected

    def test_merge_complex_redacted_structures(self):
        old_data = {
            "some_config": {
                "nested_password": "original_nested_password",
                "passwords": ["item1", "item2"],
            },
            "normal_field": "normal_value",
        }

        new_data = {
            "some_config": {"nested_password": "***", "passwords": ["***", "new_item2"]},
            "normal_field": "new_normal_value",
        }

        result = self.masker.merge(new_data, old_data)
        expected = {
            "some_config": {
                "nested_password": "original_nested_password",
                "passwords": ["item1", "new_item2"],
            },
            "normal_field": "new_normal_value",
        }
        assert result == expected

    def test_merge_partially_redacted_structures(self):
        old_data = {
            "config": {
                "password": "original_password",
                "host": "original_host",
                "nested": {"api_key": "original_api_key", "timeout": 30},
            }
        }

        new_data = {
            "config": {
                "password": "***",
                "host": "new_host",
                "nested": {
                    "api_key": "***",
                    "timeout": 60,
                },
            }
        }

        expected = {
            "config": {
                "password": "original_password",
                "host": "new_host",
                "nested": {
                    "api_key": "original_api_key",
                    "timeout": 60,
                },
            }
        }

        result = self.masker.merge(new_data, old_data)
        assert result == expected

    def test_merge_ignores_max_depth_when_walking(self):
        """redact() finds sensitive keys at any depth, so merge() has to restore them at any depth."""
        old_data = {"level1": {"level2": {"level3": {"password": "original_password"}}}}
        new_data = {"level1": {"level2": {"level3": {"password": "***"}}}}

        assert self.masker.merge(new_data, old_data, max_depth=1) == old_data
        assert self.masker.merge(new_data, old_data, max_depth=10) == old_data

    @pytest.mark.parametrize(
        "original",
        [
            {"clusters": [{"nodes": [{"conn": {"auth": {"password": "s"}}}]}]},
            {"a": {"b": {"c": {"d": {"e": {"f": {"token": "s"}}}}}}},
            {"a": {"b": {"c": {"d": {"password": {"e": {"f": {"g": "s", "h": ["t"]}}}}}}}},
        ],
        ids=["lists-of-dicts", "deeper-than-max-depth", "sensitive-subtree-cut-off-by-redact-all"],
    )
    def test_merge_round_trip_deeply_nested(self, original):
        redacted = self.masker.redact(original)
        assert redacted != original

        assert self.masker.merge(redacted, original) == original

    def test_merge_enum_values(self):
        old_enum = MyEnum.testname
        new_enum = MyEnum.testname2

        result = self.masker.merge(new_enum, old_enum)
        assert result == new_enum
        assert isinstance(result, MyEnum)

    def test_merge_round_trip_kubernetes_env_var(self):
        class MockV1EnvVar:
            def __init__(self, name, value, value_from=None):
                self.name = name
                self.value = value
                self.value_from = value_from

            def to_dict(self):
                return {"name": self.name, "value": self.value, "value_from": self.value_from}

        original_env_var = MockV1EnvVar("password", "original_password", "original_source")
        normal_env_var = MockV1EnvVar("app_name", "original_app")

        with patch(
            "airflow_shared.secrets_masker.secrets_masker._is_v1_env_var",
            side_effect=lambda item: isinstance(item, MockV1EnvVar),
        ):
            redacted_env_var = self.masker.redact(original_env_var)
            redacted_env_var["value_from"] = "***"

            merged = self.masker.merge(redacted_env_var, original_env_var)

            updated_env_var = {**redacted_env_var, "value": "updated_password"}
            merged_updated = self.masker.merge(updated_env_var, original_env_var)

            normal_merged = self.masker.merge({"name": "app_name", "value": "***"}, normal_env_var)

        assert merged == {
            "name": "password",
            "value": "original_password",
            "value_from": "***",
        }
        assert merged_updated["value"] == "updated_password"
        assert normal_merged["value"] == "***"

    def test_merge_round_trip(self):
        # Original data with sensitive information
        original_config = {
            "database": {"host": "db.example.com", "password": "super_secret_password", "username": "admin"},
            "api": {"api_key": "secret_api_key_12345", "endpoint": "https://api.example.com", "timeout": 30},
            "app_name": "my_application",
        }

        # Step 1: Redact the original data
        redacted_dict = self.masker.redact(original_config)

        # Verify sensitive fields are redacted
        assert redacted_dict["database"]["password"] == "***"
        assert redacted_dict["api"]["api_key"] == "***"
        assert redacted_dict["database"]["host"] == "db.example.com"

        # Step 2: User modifies some fields
        updated_dict = redacted_dict.copy()
        updated_dict["database"]["host"] = "new-db.example.com"
        updated_dict["api"]["timeout"] = 60
        updated_dict["api"]["api_key"] = "new_api_key_67890"
        # User left password as "***" (unchanged)

        # Step 3: Merge to restore unchanged sensitive values
        final_dict = self.masker.merge(updated_dict, original_config)

        # Verify the results
        assert final_dict["database"]["password"] == "super_secret_password"  # Restored
        assert final_dict["database"]["host"] == "new-db.example.com"  # User modification kept
        assert final_dict["api"]["api_key"] == "new_api_key_67890"  # User modification kept
        assert final_dict["api"]["timeout"] == 60  # User modification kept
        assert final_dict["app_name"] == "my_application"  # Unchanged


class TestKubernetesImportAvoidance:
    """Test that secrets masker doesn't import kubernetes unnecessarily."""

    def test_no_k8s_import_when_not_needed(self):
        """Ensure kubernetes is not imported when masking non-k8s secrets."""
        # Ensure kubernetes is not already imported
        k8s_modules = [m for m in sys.modules if m.startswith("kubernetes")]
        if k8s_modules:
            pytest.skip("Kubernetes already imported, cannot test import avoidance")

        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)

        masker.add_mask("test_secret", "password")
        redacted = masker.redact({"password": "test_secret", "user": "admin"})

        assert redacted["password"] == "***"
        assert redacted["user"] == "admin"

        assert "kubernetes.client" not in sys.modules

    def test_k8s_objects_still_detected_when_imported(self):
        """Ensure V1EnvVar objects are still properly detected when k8s is imported."""
        pytest.importorskip("kubernetes")

        from kubernetes.client import V1EnvVar

        # Create a V1EnvVar object with a sensitive name
        env_var = V1EnvVar(name="password", value="secret123")

        masker = SecretsMasker()
        configure_secrets_masker_for_test(masker)

        # Redact the V1EnvVar object - the name field is sensitive
        redacted = masker.redact(env_var)

        # Should be redacted since "password" is a sensitive field name
        assert redacted["value"] == "***"
        assert redacted["name"] == "password"
