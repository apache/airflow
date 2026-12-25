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

import gzip as gz
import inspect
import io
import logging
import os
import re
from collections.abc import AsyncIterable, Iterator
from datetime import UTC, datetime as std_datetime, timedelta
from pathlib import Path
from unittest import mock, mock as async_mock
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from urllib.parse import parse_qs

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.paginate import Paginator
from moto import mock_aws

from airflow.models import Connection
from airflow.providers.amazon.aws.assets.s3 import Asset
from airflow.providers.amazon.aws.exceptions import S3HookPathTraversalError, S3HookUriParseFailure
from airflow.providers.amazon.aws.hooks.s3 import (
    NO_ACL,
    S3Hook,
    provide_bucket_name,
    unify_bucket_name_and_key,
)
from airflow.providers.common.compat.sdk import AirflowException, timezone

from unit.amazon.aws.utils.boto_specs import get_client_class, get_resource_class

try:
    import importlib.util

    if not importlib.util.find_spec("airflow.sdk.bases.hook"):
        raise ImportError

    BASEHOOK_PATCH_PATH = "airflow.sdk.bases.hook.BaseHook"
except ImportError:
    BASEHOOK_PATCH_PATH = "airflow.hooks.base.BaseHook"

S3_OBJECT_CLASS = type(boto3.resource("s3", region_name="us-east-1").Object("bucket", "key"))

KEY_VALUE_SPECIFICATION_ERROR = "Key and Value must be specified as a pair. Only one of the two had a value"


@pytest.fixture
def mocked_s3_res():
    with mock_aws():
        yield boto3.resource("s3")


@pytest.fixture
def s3_client():
    with mock_aws():
        yield boto3.client("s3")


@pytest.fixture
def s3_bucket(mocked_s3_res):
    bucket = "airflow-test-s3-bucket"
    mocked_s3_res.create_bucket(Bucket=bucket)
    return bucket


class TestAwsS3Hook:
    @mock_aws
    def test_get_conn(self):
        hook = S3Hook()
        assert hook.get_conn() is not None

    def test_resource(self):
        hook = S3Hook()
        assert hook.resource is not None

    def test_use_threads_default_value(self):
        hook = S3Hook()
        assert hook.transfer_config.use_threads is True

    def test_use_threads_set_value(self):
        hook = S3Hook(transfer_config_args={"use_threads": False})
        assert hook.transfer_config.use_threads is False

    @pytest.mark.parametrize("transfer_config_args", [1, True, '{"use_threads": false}'])
    def test_transfer_config_args_invalid(self, transfer_config_args):
        with pytest.raises(TypeError, match="transfer_config_args expected dict, got .*"):
            S3Hook(transfer_config_args=transfer_config_args)

    @pytest.mark.parametrize(
        ("transfer_config_args", "service_config"),
        [
            pytest.param(
                {"use_threads": False},
                {"transfer_config_args": {"use_threads": True}},
                id="override_transfer_config_args",
            ),
            pytest.param(None, {"use_threads": True}, id="service_config_args"),
        ],
    )
    def test_transfer_config_args_from_service_config(self, transfer_config_args, service_config):
        conn = Connection(
            conn_id="s3_conn",
            conn_type="aws",
            extra={
                "service_config": {"s3": service_config},
            },
        )
        with mock.patch.dict("os.environ", values={f"AIRFLOW_CONN_{conn.conn_id.upper()}": conn.get_uri()}):
            hook = S3Hook(aws_conn_id=conn.conn_id, transfer_config_args=transfer_config_args)
            assert hook.transfer_config.use_threads is True

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            pytest.param(
                "s3://test/this/is/not/a-real-key.txt", ("test", "this/is/not/a-real-key.txt"), id="s3 style"
            ),
            pytest.param(
                "s3a://test/this/is/not/a-real-key.txt",
                ("test", "this/is/not/a-real-key.txt"),
                id="s3a style",
            ),
            pytest.param(
                "s3n://test/this/is/not/a-real-key.txt",
                ("test", "this/is/not/a-real-key.txt"),
                id="s3n style",
            ),
            pytest.param(
                "https://s3.us-west-2.amazonaws.com/DOC-EXAMPLE-BUCKET1/test.jpg",
                ("DOC-EXAMPLE-BUCKET1", "test.jpg"),
                id="path style",
            ),
            pytest.param(
                "https://DOC-EXAMPLE-BUCKET1.s3.us-west-2.amazonaws.com/test.png",
                ("DOC-EXAMPLE-BUCKET1", "test.png"),
                id="virtual hosted style",
            ),
            pytest.param(
                "s3://test/this/is/not/a-real-key #2.txt",
                ("test", "this/is/not/a-real-key #2.txt"),
                id="s3 style with #",
            ),
            pytest.param(
                "s3a://test/this/is/not/a-real-key #2.txt",
                ("test", "this/is/not/a-real-key #2.txt"),
                id="s3a style with #",
            ),
            pytest.param(
                "s3n://test/this/is/not/a-real-key #2.txt",
                ("test", "this/is/not/a-real-key #2.txt"),
                id="s3n style with #",
            ),
            pytest.param(
                "https://s3.us-west-2.amazonaws.com/DOC-EXAMPLE-BUCKET1/test #2.jpg",
                ("DOC-EXAMPLE-BUCKET1", "test #2.jpg"),
                id="path style with #",
            ),
            pytest.param(
                "https://DOC-EXAMPLE-BUCKET1.s3.us-west-2.amazonaws.com/test #2.png",
                ("DOC-EXAMPLE-BUCKET1", "test #2.png"),
                id="virtual hosted style with #",
            ),
            pytest.param(
                "s3://test/this/is/not/a-real-key?.txt",
                ("test", "this/is/not/a-real-key?.txt"),
                id="s3 style with ?",
            ),
            pytest.param(
                "s3://test/this/is/not/a-real-key?",
                ("test", "this/is/not/a-real-key?"),
                id="s3 style with trailing ?",
            ),
            pytest.param(
                "s3a://test/a?b=c/d.txt",
                ("test", "a?b=c/d.txt"),
                id="s3a style with ? and =",
            ),
            pytest.param(
                "s3://test/this/is/a-key.txt\n",
                ("test", "this/is/a-key.txt"),
                id="s3 style with trailing newline",
            ),
        ],
    )
    def test_parse_s3_url(self, url: str, expected: tuple[str, str]):
        assert S3Hook.parse_s3_url(url) == expected, "Incorrect parsing of the s3 url"

    @pytest.mark.parametrize(
        "url",
        [
            pytest.param("s3:/bucket//key", id="single slash after scheme"),
            pytest.param("s3:bucket/key//x", id="no slash after scheme"),
            pytest.param("s3:/bucket/key//x?y=1", id="single slash after scheme with ?"),
            pytest.param("s3:///key", id="empty bucket"),
            pytest.param("s3://", id="scheme only"),
        ],
    )
    def test_parse_invalid_s3_url_missing_bucket(self, url: str):
        with pytest.raises(S3HookUriParseFailure, match="Please provide a bucket name using a valid format"):
            S3Hook.parse_s3_url(url)

    def test_parse_invalid_s3_url_virtual_hosted_style(self):
        with pytest.raises(
            S3HookUriParseFailure,
            match=(
                "Please provide a bucket name using a valid virtually hosted format which should "
                "be of the form: https://bucket-name.s3.region-code.amazonaws.com/key-name but "
                'provided: "https://DOC-EXAMPLE-BUCKET1.us-west-2.amazonaws.com/test.png"'
            ),
        ):
            S3Hook.parse_s3_url("https://DOC-EXAMPLE-BUCKET1.us-west-2.amazonaws.com/test.png")

    def test_parse_s3_object_directory(self):
        parsed = S3Hook.parse_s3_url("s3://test/this/is/not/a-real-s3-directory/")
        assert parsed == ("test", "this/is/not/a-real-s3-directory/"), "Incorrect parsing of the s3 url"

    def test_get_s3_bucket_key_valid_full_s3_url(self):
        bucket, key = S3Hook.get_s3_bucket_key(None, "s3://test/test.txt", "", "")
        assert bucket == "test"
        assert key == "test.txt"

    def test_get_s3_bucket_key_valid_bucket_and_key(self):
        bucket, key = S3Hook.get_s3_bucket_key("test", "test.txt", "", "")
        assert bucket == "test"
        assert key == "test.txt"

    def test_get_s3_bucket_key_incompatible(self):
        with pytest.raises(TypeError):
            S3Hook.get_s3_bucket_key("test", "s3://test/test.txt", "", "")

    def test_check_for_bucket(self, s3_bucket):
        hook = S3Hook()
        assert hook.check_for_bucket(s3_bucket) is True
        assert hook.check_for_bucket("not-a-bucket") is False

    @mock_aws
    def test_get_bucket(self):
        hook = S3Hook()
        assert hook.get_bucket("bucket") is not None

    @mock_aws
    def test_create_bucket_default_region(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        assert hook.get_bucket("new_bucket") is not None

    @mock_aws
    def test_create_bucket_us_standard_region(self, monkeypatch):
        monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket", region_name="us-east-1")
        bucket = hook.get_bucket("new_bucket")
        assert bucket is not None
        region = bucket.meta.client.get_bucket_location(Bucket=bucket.name).get("LocationConstraint")
        # https://github.com/spulec/moto/pull/1961
        # If location is "us-east-1", LocationConstraint should be None
        assert region is None

    @mock_aws
    def test_create_bucket_other_region(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket", region_name="us-east-2")
        bucket = hook.get_bucket("new_bucket")
        assert bucket is not None
        region = bucket.meta.client.get_bucket_location(Bucket=bucket.name).get("LocationConstraint")
        assert region == "us-east-2"

    @mock_aws
    @pytest.mark.parametrize("region_name", ["eu-west-1", "us-east-1"])
    def test_create_bucket_regional_endpoint(self, region_name, monkeypatch):
        conn = Connection(
            conn_id="regional-endpoint",
            conn_type="aws",
            extra={
                "config_kwargs": {"s3": {"us_east_1_regional_endpoint": "regional"}},
            },
        )
        with mock.patch.dict("os.environ", values={f"AIRFLOW_CONN_{conn.conn_id.upper()}": conn.get_uri()}):
            monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
            hook = S3Hook(aws_conn_id=conn.conn_id)
            bucket_name = f"regional-{region_name}"
            hook.create_bucket(bucket_name, region_name=region_name)
            bucket = hook.get_bucket(bucket_name)
            assert bucket is not None
            assert bucket.name == bucket_name
            region = bucket.meta.client.get_bucket_location(Bucket=bucket.name).get("LocationConstraint")
            assert region == (region_name if region_name != "us-east-1" else None)

    @mock_aws
    def test_create_bucket_account_regional_namespace(self):
        hook = S3Hook()
        with mock.patch.object(hook, "get_conn", autospec=True) as mock_conn:
            hook.create_bucket(
                bucket_name="new_bucket",
                region_name="us-east-2",
                bucket_namespace="account-regional",
            )
            mock_conn().create_bucket.assert_called_once_with(
                Bucket="new_bucket",
                CreateBucketConfiguration={"LocationConstraint": "us-east-2"},
                BucketNamespace="account-regional",
            )

    @mock_aws
    def test_create_bucket_account_regional_namespace_us_east_1(self):
        hook = S3Hook()
        with mock.patch.object(hook, "get_conn", autospec=True) as mock_conn:
            hook.create_bucket(
                bucket_name="new_bucket",
                region_name="us-east-1",
                bucket_namespace="account-regional",
            )
            mock_conn().create_bucket.assert_called_once_with(
                Bucket="new_bucket",
                BucketNamespace="account-regional",
            )

    def test_create_bucket_no_region_regional_endpoint(self, monkeypatch):
        conn = Connection(
            conn_id="no-region-regional-endpoint",
            conn_type="aws",
            extra={"config_kwargs": {"s3": {"us_east_1_regional_endpoint": "regional"}}},
        )
        with mock.patch.dict("os.environ", values={f"AIRFLOW_CONN_{conn.conn_id.upper()}": conn.get_uri()}):
            monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
            hook = S3Hook(aws_conn_id=conn.conn_id)
            error_message = (
                "Unable to create bucket if `region_name` not set and boto3 "
                r"configured to use s3 regional endpoints\."
            )
            with pytest.raises(AirflowException, match=error_message):
                hook.create_bucket("unable-to-create")

    def test_check_for_prefix(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="a", Body=b"a")
        bucket.put_object(Key="dir/b", Body=b"b")

        assert hook.check_for_prefix(bucket_name=s3_bucket, prefix="dir/", delimiter="/") is True
        assert hook.check_for_prefix(bucket_name=s3_bucket, prefix="a", delimiter="/") is False

    def test_list_prefixes(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="a", Body=b"a")
        bucket.put_object(Key="dir/b", Body=b"b")
        bucket.put_object(Key="dir/sub_dir/c", Body=b"c")

        assert hook.list_prefixes(s3_bucket, prefix="non-existent/") == []
        assert hook.list_prefixes(s3_bucket) == []
        assert hook.list_prefixes(s3_bucket, delimiter="/") == ["dir/"]
        assert hook.list_prefixes(s3_bucket, prefix="dir/") == []
        assert hook.list_prefixes(s3_bucket, delimiter="/", prefix="dir/") == ["dir/sub_dir/"]
        assert hook.list_prefixes(s3_bucket, prefix="dir/sub_dir/") == []

    def test_list_prefixes_paged(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)

        # we don't need to test the paginator that's covered by boto tests
        keys = [f"{i}/b" for i in range(2)]
        dirs = [f"{i}/" for i in range(2)]
        for key in keys:
            bucket.put_object(Key=key, Body=b"a")

        assert sorted(dirs) == sorted(hook.list_prefixes(s3_bucket, delimiter="/", page_size=1))

    def test_list_prefixes_when_requester_pays(self, s3_bucket):
        hook = S3Hook(requester_pays=True)
        hook.get_conn = mock.create_autospec(hook.get_conn)
        hook.get_conn.return_value.get_paginator.return_value.paginate.return_value = []

        assert hook.list_prefixes(s3_bucket, prefix="non-existent/") == []

        hook.get_conn.return_value.get_paginator.return_value.paginate.assert_called_with(
            Bucket="airflow-test-s3-bucket",
            Delimiter="",
            PaginationConfig={
                "MaxItems": None,
                "PageSize": None,
            },
            Prefix="non-existent/",
            RequestPayer="requester",
        )

    def test_list_keys(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="a", Body=b"a")
        bucket.put_object(Key="ba", Body=b"ab")
        bucket.put_object(Key="bxa", Body=b"axa")
        bucket.put_object(Key="bxb", Body=b"axb")
        bucket.put_object(Key="dir/b", Body=b"b")

        from_datetime = timezone.datetime(1992, 3, 8, 18, 52, 51)
        to_datetime = timezone.datetime(1993, 3, 14, 21, 52, 42)

        def dummy_object_filter(keys, from_datetime=None, to_datetime=None):
            return []

        assert hook.list_keys(s3_bucket, prefix="non-existent/") == []
        assert hook.list_keys(s3_bucket) == ["a", "ba", "bxa", "bxb", "dir/b"]
        assert hook.list_keys(s3_bucket, delimiter="/") == ["a", "ba", "bxa", "bxb"]
        assert hook.list_keys(s3_bucket, prefix="dir/") == ["dir/b"]
        assert hook.list_keys(s3_bucket, start_after_key="a") == ["ba", "bxa", "bxb", "dir/b"]
        assert hook.list_keys(s3_bucket, from_datetime=from_datetime, to_datetime=to_datetime) == []
        assert (
            hook.list_keys(
                s3_bucket,
                from_datetime=from_datetime,
                to_datetime=to_datetime,
                object_filter=dummy_object_filter,
            )
            == []
        )
        assert hook.list_keys(s3_bucket, prefix="*a") == []
        assert hook.list_keys(s3_bucket, prefix="*a", apply_wildcard=True) == ["a", "ba", "bxa"]
        assert hook.list_keys(s3_bucket, prefix="b*a") == []
        assert hook.list_keys(s3_bucket, prefix="b*a", apply_wildcard=True) == ["ba", "bxa"]
        assert hook.list_keys(s3_bucket, prefix="b*") == []
        assert hook.list_keys(s3_bucket, prefix="b*", apply_wildcard=True) == ["ba", "bxa", "bxb"]

    def test_list_keys_when_requester_pays(self, s3_bucket):
        hook = S3Hook(requester_pays=True)
        hook.get_conn = mock.create_autospec(hook.get_conn)
        hook.get_conn.return_value.get_paginator.return_value.paginate.return_value = []

        assert hook.list_keys(s3_bucket, prefix="non-existent/") == []

        hook.get_conn.return_value.get_paginator.return_value.paginate.assert_called_with(
            Bucket="airflow-test-s3-bucket",
            Delimiter="",
            PaginationConfig={
                "MaxItems": None,
                "PageSize": None,
            },
            Prefix="non-existent/",
            RequestPayer="requester",
            StartAfter="",
        )

    def test_list_keys_paged(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)

        keys = [str(i) for i in range(2)]
        for key in keys:
            bucket.put_object(Key=key, Body=b"a")

        assert sorted(keys) == sorted(hook.list_keys(s3_bucket, delimiter="/", page_size=1))

    def test_iter_file_metadata(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="test", Body=b"a")

        assert isinstance(hook.iter_file_metadata("t", s3_bucket), Iterator)

        # Since iter_file_metadata now returns an Iterator, it will first be cast to a `list` before being
        # able to determine its length
        assert len(list(hook.iter_file_metadata("t", s3_bucket))) == 1
        assert next(hook.iter_file_metadata("t", s3_bucket))["Size"] is not None
        assert len(list(hook.iter_file_metadata("test", s3_bucket))) == 1
        assert len(list(hook.iter_file_metadata("a", s3_bucket))) == 0

    def test_iter_file_metadata_when_requester_pays(self, s3_bucket):
        hook = S3Hook(requester_pays=True)
        hook.get_conn = mock.create_autospec(hook.get_conn)
        hook.get_conn.return_value.get_paginator.return_value.paginate.return_value = []

        assert not any(hook.iter_file_metadata("test", s3_bucket))  # Empty Iterator

        hook.get_conn.return_value.get_paginator.return_value.paginate.assert_called_with(
            Bucket="airflow-test-s3-bucket",
            PaginationConfig={
                "MaxItems": None,
                "PageSize": None,
            },
            Prefix="test",
            RequestPayer="requester",
        )

    def test_head_object(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="a", Body=b"a")

        assert hook.head_object("a", s3_bucket) is not None
        assert hook.head_object(f"s3://{s3_bucket}//a") is not None
        assert hook.head_object("b", s3_bucket) is None
        assert hook.head_object(f"s3://{s3_bucket}//b") is None

    def test_head_object_when_requester_pays(self, s3_bucket):
        hook = S3Hook(requester_pays=True)
        hook.get_conn = mock.create_autospec(hook.get_conn)
        hook.get_conn.return_value.head_object.return_value = []

        assert hook.head_object("a", s3_bucket) == []

        hook.get_conn.return_value.head_object.assert_called_with(
            Bucket="airflow-test-s3-bucket",
            Key="a",
            RequestPayer="requester",
        )

    def test_check_for_key(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="a", Body=b"a")

        assert hook.check_for_key("a", s3_bucket) is True
        assert hook.check_for_key(f"s3://{s3_bucket}//a") is True
        assert hook.check_for_key("b", s3_bucket) is False
        assert hook.check_for_key(f"s3://{s3_bucket}//b") is False

    def test_check_for_key_with_question_mark_in_url(self, s3_bucket):
        hook = S3Hook()
        hook.get_bucket(s3_bucket).put_object(Key="dir/report?.csv", Body=b"a")

        assert hook.check_for_key(f"s3://{s3_bucket}/dir/report?.csv") is True
        assert hook.check_for_key(f"s3://{s3_bucket}/dir/report") is False

    def test_get_key(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="a", Body=b"a")

        assert hook.get_key("a", s3_bucket).key == "a"
        assert hook.get_key(f"s3://{s3_bucket}/a").key == "a"

    def test_get_key_when_requester_pays(self, s3_bucket):
        hook = S3Hook(requester_pays=True)
        hook.resource = MagicMock(spec=get_resource_class("s3"))

        hook.get_key("a", s3_bucket)

        hook.resource.Object.return_value.load.assert_called_with(
            RequestPayer="requester",
        )

    def test_read_key(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="my_key", Body=b"Cont\xc3\xa9nt")

        assert hook.read_key("my_key", s3_bucket) == "Contént"

    # As of 1.3.2, Moto doesn't support select_object_content yet.
    @mock.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook.get_client_type", autospec=True)
    def test_select_key(self, mock_get_client_type, s3_bucket):
        mock_get_client_type.return_value.select_object_content.return_value = {
            "Payload": [{"Records": {"Payload": b"Cont\xc3"}}, {"Records": {"Payload": b"\xa9nt"}}]
        }
        hook = S3Hook(requester_pays=False)
        assert hook.select_key("my_key", s3_bucket) == "Contént"
        mock_get_client_type.return_value.select_object_content.assert_called_with(
            Bucket="airflow-test-s3-bucket",
            Expression="SELECT * FROM S3Object",
            ExpressionType="SQL",
            InputSerialization={"CSV": {}},
            Key="my_key",
            OutputSerialization={"CSV": {}},
        )

    @mock.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook.get_client_type", autospec=True)
    def test_select_key_with_requester_pay(self, mock_get_client_type, s3_bucket):
        mock_get_client_type.return_value.select_object_content.return_value = {
            "Payload": [{"Records": {"Payload": b"Cont\xc3"}}, {"Records": {"Payload": b"\xa9nt"}}]
        }
        hook = S3Hook(requester_pays=True)
        with pytest.raises(ValueError, match="select_key cannot be used with requester_pays"):
            hook.select_key("my_key", s3_bucket)

    def test_check_for_wildcard_key(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="abc", Body=b"a")
        bucket.put_object(Key="a/b", Body=b"a")
        bucket.put_object(Key="foo_5.txt", Body=b"a")

        assert hook.check_for_wildcard_key("a*", s3_bucket) is True
        assert hook.check_for_wildcard_key("abc", s3_bucket) is True
        assert hook.check_for_wildcard_key(f"s3://{s3_bucket}//a*") is True
        assert hook.check_for_wildcard_key(f"s3://{s3_bucket}//abc") is True

        assert hook.check_for_wildcard_key("a", s3_bucket) is False
        assert hook.check_for_wildcard_key("b", s3_bucket) is False
        assert hook.check_for_wildcard_key(f"s3://{s3_bucket}//a") is False
        assert hook.check_for_wildcard_key(f"s3://{s3_bucket}//b") is False

        assert hook.get_wildcard_key("a?b", s3_bucket).key == "a/b"
        assert hook.get_wildcard_key("a?c", s3_bucket, delimiter="/").key == "abc"
        assert hook.get_wildcard_key("foo_[0-9].txt", s3_bucket, delimiter="/").key == "foo_5.txt"
        assert hook.get_wildcard_key(f"s3://{s3_bucket}/foo_[0-9].txt", delimiter="/").key == "foo_5.txt"

    def test_get_wildcard_key(self, s3_bucket):
        hook = S3Hook()
        bucket = hook.get_bucket(s3_bucket)
        bucket.put_object(Key="abc", Body=b"a")
        bucket.put_object(Key="a/b", Body=b"a")
        bucket.put_object(Key="foo_5.txt", Body=b"a")

        # The boto3 Class API is _odd_, and we can't do an isinstance check as
        # each instance is a different class, so lets just check one property
        # on S3.Object. Not great but...
        assert hook.get_wildcard_key("a*", s3_bucket).key == "a/b"
        assert hook.get_wildcard_key("a*", s3_bucket, delimiter="/").key == "abc"
        assert hook.get_wildcard_key("abc", s3_bucket, delimiter="/").key == "abc"
        assert hook.get_wildcard_key(f"s3://{s3_bucket}/a*").key == "a/b"
        assert hook.get_wildcard_key(f"s3://{s3_bucket}/a*", delimiter="/").key == "abc"
        assert hook.get_wildcard_key(f"s3://{s3_bucket}/abc", delimiter="/").key == "abc"

        assert hook.get_wildcard_key("a", s3_bucket) is None
        assert hook.get_wildcard_key("b", s3_bucket) is None
        assert hook.get_wildcard_key(f"s3://{s3_bucket}/a") is None
        assert hook.get_wildcard_key(f"s3://{s3_bucket}/b") is None

        assert hook.get_wildcard_key("a?b", s3_bucket).key == "a/b"
        assert hook.get_wildcard_key("a?c", s3_bucket, delimiter="/").key == "abc"
        assert hook.get_wildcard_key("foo_[0-9].txt", s3_bucket, delimiter="/").key == "foo_5.txt"
        assert hook.get_wildcard_key(f"s3://{s3_bucket}/foo_[0-9].txt", delimiter="/").key == "foo_5.txt"

    def test_load_string(self, s3_bucket):
        hook = S3Hook()
        hook.load_string("Contént", "my_key", s3_bucket)
        resource = boto3.resource("s3").Object(s3_bucket, "my_key")
        assert resource.get()["Body"].read() == b"Cont\xc3\xa9nt"

    def test_load_string_exposes_lineage(self, s3_bucket, hook_lineage_collector):
        hook = S3Hook()

        hook.load_string("Contént", "my_key", s3_bucket)
        assert len(hook_lineage_collector.collected_assets.outputs) == 1
        assert hook_lineage_collector.collected_assets.outputs[0].asset == Asset(
            uri=f"s3://{s3_bucket}/my_key"
        )

    def test_load_string_compress(self, s3_bucket):
        hook = S3Hook()
        hook.load_string("Contént", "my_key", s3_bucket, compression="gzip")
        resource = boto3.resource("s3").Object(s3_bucket, "my_key")
        data = gz.decompress(resource.get()["Body"].read())
        assert data == b"Cont\xc3\xa9nt"

    def test_load_string_compress_exception(self, s3_bucket):
        hook = S3Hook()
        with pytest.raises(NotImplementedError):
            hook.load_string("Contént", "my_key", s3_bucket, compression="bad-compression")

    def test_load_string_acl(self, s3_bucket):
        hook = S3Hook()
        hook.load_string("Contént", "my_key", s3_bucket, acl_policy="public-read")
        response = boto3.client("s3").get_object_acl(Bucket=s3_bucket, Key="my_key", RequestPayer="requester")
        assert response["Grants"][1]["Permission"] == "READ"
        assert response["Grants"][0]["Permission"] == "FULL_CONTROL"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "requester_pays",
        [False, True],
    )
    async def test_s3_key_hook_get_file_metadata_async_when_requester_pays_is(self, requester_pays):
        """
        Test check_wildcard_key for a valid response
        :return:
        """
        test_resp_iter = [
            {
                "Contents": [
                    {
                        "Key": "test_key",
                        "ETag": "etag1",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    },
                    {
                        "Key": "test_key2",
                        "ETag": "etag2",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    },
                ]
            }
        ]
        mock_paginator = mock.Mock(spec=Paginator)
        mock_paginate = mock.MagicMock(spec=AsyncIterable)
        mock_paginate.__aiter__.return_value = test_resp_iter
        mock_paginator.paginate.return_value = mock_paginate

        s3_hook_async = S3Hook(client_type="S3", requester_pays=requester_pays)
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.get_paginator.return_value = mock_paginator
        keys = [x async for x in s3_hook_async.get_file_metadata_async(mock_client, "test_bucket", "test*")]

        assert keys == [
            {"Key": "test_key", "ETag": "etag1", "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34)},
            {"Key": "test_key2", "ETag": "etag2", "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34)},
        ]
        extra_params = {}
        if requester_pays:
            extra_params["RequestPayer"] = "requester"
        mock_paginator.paginate.assert_called_with(
            Bucket="test_bucket",
            Delimiter="",
            Prefix="test",
            **extra_params,
        )

    @pytest.mark.asyncio
    async def test_get_head_object_async_does_not_print_to_stdout(self, capsys):
        """Async S3 calls must not emit debug output to stdout."""
        hook = S3Hook(aws_conn_id=None)
        client = AsyncMock(spec=["head_object"])
        client.head_object = AsyncMock(spec=["__call__"], return_value={"ContentLength": 10})

        result = await hook.get_head_object_async(client, "test-key", "test-bucket")

        assert result == {"ContentLength": 10}
        client.head_object.assert_awaited_once_with(Bucket="test-bucket", Key="test-key")
        assert capsys.readouterr().out == ""

    @pytest.mark.asyncio
    async def test_s3_key_hook_get_head_object_with_error_async(self):
        """
        Test for 404 error if key not found and assert based on response.
        :return:
        """
        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.head_object = AsyncMock(spec=["__call__"])
        mock_client.head_object.side_effect = ClientError(
            {
                "Error": {
                    "Code": "SomeServiceException",
                    "Message": "Details/context around the exception or error",
                },
                "ResponseMetadata": {
                    "RequestId": "1234567890ABCDEF",
                    "HostId": "host ID data will appear here as a hash",
                    "HTTPStatusCode": 404,
                    "HTTPHeaders": {"header metadata key/values will appear here"},
                    "RetryAttempts": 0,
                },
            },
            operation_name="s3",
        )
        response = await s3_hook_async.get_head_object_async(
            mock_client, "s3://test_bucket/file", "test_bucket"
        )
        assert response is None

    @pytest.mark.asyncio
    async def test_s3_key_hook_get_head_object_raise_exception_async(self):
        """
        Test for 500 error if key not found and assert based on response.
        :return:
        """
        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.head_object = AsyncMock(spec=["__call__"])
        mock_client.head_object.side_effect = ClientError(
            {
                "Error": {
                    "Code": "SomeServiceException",
                    "Message": "Details/context around the exception or error",
                },
                "ResponseMetadata": {
                    "RequestId": "1234567890ABCDEF",
                    "HostId": "host ID data will appear here as a hash",
                    "HTTPStatusCode": 500,
                    "HTTPHeaders": {"header metadata key/values will appear here"},
                    "RetryAttempts": 0,
                },
            },
            operation_name="s3",
        )
        with pytest.raises(ClientError) as err:
            await s3_hook_async.get_head_object_async(mock_client, "s3://test_bucket/file", "test_bucket")
        assert isinstance(err.value, ClientError)

    @pytest.mark.asyncio
    async def test_get_head_object_async_when_requester_pays(self, s3_bucket):
        s3_hook_async = S3Hook(client_type="S3", resource_type="S3", requester_pays=True)
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.head_object = AsyncMock(spec=["__call__"])
        mock_client.head_object.return_value = None

        await s3_hook_async.get_head_object_async(mock_client, "s3://test_bucket/file", "test_bucket")

        mock_client.head_object.assert_called_with(
            Key="s3://test_bucket/file",
            Bucket="test_bucket",
            RequestPayer="requester",
        )

    @pytest.mark.asyncio
    async def test_s3_key_hook_get_files_without_wildcard_async(self):
        """
        Test get_files for a valid response
        :return:
        """
        test_resp_iter = [
            {
                "Contents": [
                    {
                        "Key": "test_key",
                        "ETag": "etag1",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    },
                    {
                        "Key": "test_key2",
                        "ETag": "etag2",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    },
                ]
            }
        ]
        mock_paginator = mock.Mock(spec=Paginator)
        mock_paginate = mock.MagicMock(spec=AsyncIterable)
        mock_paginate.__aiter__.return_value = test_resp_iter
        mock_paginator.paginate.return_value = mock_paginate

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3", requester_pays=True)
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.get_paginator.return_value = mock_paginator
        response = await s3_hook_async.get_files_async(mock_client, "test_bucket", "test.txt", False)
        assert response == []
        mock_paginator.paginate.assert_called_with(
            Bucket="test_bucket",
            Delimiter="/",
            Prefix="test.txt",
            RequestPayer="requester",
        )

    @pytest.mark.asyncio
    async def test_s3_key_hook_get_files_with_wildcard_async(self):
        """
        Test get_files for a valid response
        :return:
        """
        test_resp_iter = [
            {
                "Contents": [
                    {
                        "Key": "test_key",
                        "ETag": "etag1",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    },
                    {
                        "Key": "test_key2",
                        "ETag": "etag2",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    },
                ]
            }
        ]
        mock_paginator = mock.Mock(spec=Paginator)
        mock_paginate = mock.MagicMock(spec=AsyncIterable)
        mock_paginate.__aiter__.return_value = test_resp_iter
        mock_paginator.paginate.return_value = mock_paginate

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.get_paginator.return_value = mock_paginator
        response = await s3_hook_async.get_files_async(mock_client, "test_bucket", "test.txt", True)
        assert response == []
        mock_paginator.paginate.assert_called_with(
            Bucket="test_bucket",
            Delimiter="/",
            Prefix="test.txt",
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("mock_bucket_keys", "mock_response_bucket_keys"),
        [
            (["test.txt"], ["test.txt"]),
            (["test_key"], ["test_key", "test_key2"]),
        ],
    )
    async def test_s3_key_hook_get_files_bucket_keys_list(self, mock_bucket_keys, mock_response_bucket_keys):
        test_resp_iter = [
            {
                "Contents": [
                    {
                        "Key": mock_response_bucket_key,
                        "Size": 0,
                        "ETag": "etag1",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    }
                    for mock_response_bucket_key in mock_response_bucket_keys
                ]
            }
        ]

        mock_paginator = mock.Mock(spec=Paginator)
        mock_paginate = mock.MagicMock(spec=AsyncIterable)
        mock_paginate.__aiter__.return_value = test_resp_iter
        mock_paginator.paginate.return_value = mock_paginate

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3", requester_pays=True)
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.get_paginator.return_value = mock_paginator
        response = await s3_hook_async.get_files_async(
            client=mock_client, bucket="test_bucket", bucket_keys=mock_bucket_keys, wildcard_match=False
        )

        assert response == mock_response_bucket_keys

        for test_bucket_key in mock_bucket_keys:
            mock_paginator.paginate.assert_called_with(
                Bucket="test_bucket",
                Delimiter="/",
                Prefix=test_bucket_key,
                RequestPayer="requester",
            )

    @pytest.mark.asyncio
    async def test_s3_key_hook_list_keys_async(self):
        """
        Test _list_keys for a valid response
        :return:
        """
        test_resp_iter = [
            {
                "Contents": [
                    {
                        "Key": "test_key",
                        "ETag": "etag1",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    },
                    {
                        "Key": "test_key2",
                        "ETag": "etag2",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                    },
                ]
            }
        ]
        mock_paginator = mock.Mock(spec=Paginator)
        mock_paginate = mock.MagicMock(spec=AsyncIterable)
        mock_paginate.__aiter__.return_value = test_resp_iter
        mock_paginator.paginate.return_value = mock_paginate

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.get_paginator.return_value = mock_paginator
        response = await s3_hook_async._list_keys_async(mock_client, "test_bucket", "test*")
        assert response == ["test_key", "test_key2"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("test_first_prefix", "test_second_prefix", "requester_pays"),
        [
            ("async-prefix1/", "async-prefix2/", False),
            ("async-prefix1/", "async-prefix2/", True),
        ],
    )
    async def test_s3_prefix_sensor_hook_list_prefixes_async(
        self, test_first_prefix, test_second_prefix, requester_pays
    ):
        """
        Test list_prefixes whether it returns a valid response
        """
        test_resp_iter = [{"CommonPrefixes": [{"Prefix": test_first_prefix}, {"Prefix": test_second_prefix}]}]
        mock_paginator = mock.Mock(spec=Paginator)
        mock_paginate = mock.MagicMock(spec=AsyncIterable)
        mock_paginate.__aiter__.return_value = test_resp_iter
        mock_paginator.paginate.return_value = mock_paginate

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3", requester_pays=requester_pays)
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.get_paginator.return_value = mock_paginator

        actual_output = await s3_hook_async.list_prefixes_async(mock_client, "test_bucket", "test")
        expected_output = [test_first_prefix, test_second_prefix]
        assert expected_output == actual_output
        extra_params = {}
        if requester_pays:
            extra_params["RequestPayer"] = "requester"
        mock_paginator.paginate.assert_called_with(
            Bucket="test_bucket",
            Delimiter="",
            PaginationConfig={
                "MaxItems": None,
                "PageSize": None,
            },
            Prefix="test",
            **extra_params,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("mock_prefix", "mock_bucket"),
        [
            ("async-prefix1", "test_bucket"),
        ],
    )
    @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_prefixes_async")
    async def test_s3_prefix_sensor_hook_check_for_prefix_async(
        self, mock_list_prefixes, mock_prefix, mock_bucket
    ):
        """
        Test that _check_for_prefix method returns True when valid prefix is used and returns False
        when invalid prefix is used
        """
        mock_list_prefixes.return_value = ["async-prefix1/", "async-prefix2/"]

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))

        response = await s3_hook_async._check_for_prefix_async(
            client=mock_client, prefix=mock_prefix, bucket_name=mock_bucket, delimiter="/"
        )

        assert response is True

        response = await s3_hook_async._check_for_prefix_async(
            client=mock_client,
            prefix="non-existing-prefix",
            bucket_name=mock_bucket,
            delimiter="/",
        )

        assert response is False

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_s3_bucket_key")
    async def test__check_key_async_without_wildcard_match(self, mock_get_bucket_key):
        """Test _check_key_async function without using wildcard_match"""
        mock_get_bucket_key.return_value = "test_bucket", "test.txt"
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.head_object = AsyncMock(spec=["__call__"], return_value={"ContentLength": 0})
        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        response = await s3_hook_async._check_key_async(
            mock_client, "test_bucket", False, "s3://test_bucket/file/test.txt"
        )
        assert response is True

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_s3_bucket_key")
    async def test_s3__check_key_async_without_wildcard_match_and_get_none(self, mock_get_bucket_key):
        """Test _check_key_async function when get head object returns none"""
        mock_get_bucket_key.return_value = "test_bucket", "test.txt"
        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))
        mock_client.head_object = AsyncMock(spec=["__call__"], return_value=None)
        response = await s3_hook_async._check_key_async(
            mock_client, "test_bucket", False, "s3://test_bucket/file/test.txt"
        )
        assert response is False

    # @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_s3_bucket_key")
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("contents", "result"),
        [
            (
                [
                    {
                        "Key": "test/example_s3_test_file.txt",
                        "ETag": "etag1",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                        "Size": 0,
                    },
                    {
                        "Key": "test_key2",
                        "ETag": "etag2",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                        "Size": 0,
                    },
                ],
                True,
            ),
            (
                [
                    {
                        "Key": "test/example_aeoua.txt",
                        "ETag": "etag1",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                        "Size": 0,
                    },
                    {
                        "Key": "test_key2",
                        "ETag": "etag2",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                        "Size": 0,
                    },
                ],
                False,
            ),
        ],
    )
    async def test_s3__check_key_async_with_wildcard_match(self, contents, result):
        """Test _check_key_async function"""
        client = Mock(spec=get_client_class("s3"))
        r = MagicMock(spec=AsyncIterable)
        r.__aiter__.return_value = [{"Contents": contents}]
        client.get_paginator.return_value.paginate.return_value = r
        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        response = await s3_hook_async._check_key_async(
            client=client,
            bucket_val="test_bucket",
            wildcard_match=True,
            key="test/example_s3_test_file.txt",
        )
        assert response is result

    @pytest.mark.parametrize(
        ("key", "pattern", "expected"),
        [
            ("test.csv", r"[a-z]+\.csv", True),
            ("test.txt", r"test/[a-z]+\.csv", False),
            ("test/test.csv", r"test/[a-z]+\.csv", True),
        ],
    )
    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_s3_bucket_key")
    async def test__check_key_async_with_use_regex(self, mock_get_bucket_key, key, pattern, expected):
        """Match AWS S3 key with regex expression"""
        mock_get_bucket_key.return_value = "test_bucket", pattern
        client = Mock(spec=get_client_class("s3"))
        r = MagicMock(spec=AsyncIterable)
        r.__aiter__.return_value = [
            {
                "Contents": [
                    {
                        "Key": key,
                        "ETag": "etag1",
                        "LastModified": timezone.datetime(2020, 8, 14, 17, 19, 34),
                        "Size": 0,
                    },
                ]
            }
        ]
        client.get_paginator.return_value.paginate.return_value = r

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        response = await s3_hook_async._check_key_async(
            client=client,
            bucket_val="test_bucket",
            wildcard_match=False,
            key=pattern,
            use_regex=True,
        )
        assert response is expected

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook._list_keys_async")
    async def test_s3_key_hook_is_keys_unchanged_false_async(self, mock_list_keys):
        """
        Test is_key_unchanged gives False response when the key value is unchanged in specified period.
        """

        mock_list_keys.return_value = ["test"]
        mock_client = MagicMock(spec=get_client_class("s3"))
        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        response = await s3_hook_async.is_keys_unchanged_async(
            client=mock_client,
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=1,
            min_objects=1,
            previous_objects=set(),
            inactivity_seconds=0,
            allow_delete=True,
            last_activity_time=None,
        )

        assert response.get("status") == "pending"

        # test for the case when current_objects < previous_objects
        mock_list_keys.return_value = []

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        response = await s3_hook_async.is_keys_unchanged_async(
            client=mock_client,
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=1,
            min_objects=1,
            previous_objects=set("test"),
            inactivity_seconds=0,
            allow_delete=True,
            last_activity_time=None,
        )

        assert response.get("status") == "pending"

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook._list_keys_async")
    async def test_s3_key_hook_is_keys_unchanged_exception_async(self, mock_list_keys):
        """
        Test is_key_unchanged gives AirflowException.
        """
        mock_list_keys.return_value = []

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))

        response = await s3_hook_async.is_keys_unchanged_async(
            client=mock_client,
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=1,
            min_objects=1,
            previous_objects=set("test"),
            inactivity_seconds=0,
            allow_delete=False,
            last_activity_time=None,
        )

        assert response == {"message": "test_bucket/test between pokes.", "status": "error"}

    @pytest.mark.asyncio
    @mock.patch.object(S3Hook, "_list_keys_async", autospec=True)
    async def test_s3_key_hook_is_keys_unchanged_success_async(self, mock_list_keys, time_machine):
        frozen_dt = std_datetime(2026, 1, 1, 12, 0, 5, tzinfo=UTC)
        time_machine.move_to(frozen_dt, tick=False)
        mock_list_keys.return_value = ["test"]

        s3_hook_async = S3Hook()
        mock_client = MagicMock(spec=get_client_class("s3"))

        response = await s3_hook_async.is_keys_unchanged_async(
            client=mock_client,
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=3,
            min_objects=1,
            previous_objects={"test"},
            inactivity_seconds=0,
            allow_delete=False,
            last_activity_time=frozen_dt - timedelta(seconds=5),
        )

        assert response == {
            "status": "success",
            "message": (
                "SUCCESS: Sensor found 1 objects at test_bucket/test. "
                "Waited at least 3 seconds, with no new objects uploaded."
            ),
        }

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook._list_keys_async")
    async def test_s3_key_hook_is_keys_unchanged_async_handle_tzinfo(self, mock_list_keys):
        """
        Test is_key_unchanged gives AirflowException.
        """
        mock_list_keys.return_value = []

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3", requester_pays=True)
        mock_client = MagicMock(spec=get_client_class("s3"))

        response = await s3_hook_async.is_keys_unchanged_async(
            client=mock_client,
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=1,
            min_objects=0,
            previous_objects=set(),
            inactivity_seconds=0,
            allow_delete=False,
            last_activity_time=None,
        )

        assert response.get("status") == "pending"

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook._list_keys_async")
    async def test_s3_key_hook_is_keys_unchanged_inactivity_async(self, mock_list_keys):
        """
        Test is_key_unchanged gives False response when the key value is unchanged in specified period
        and not enough objects found.
        """
        mock_list_keys.return_value = []

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))

        response = await s3_hook_async.is_keys_unchanged_async(
            client=mock_client,
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=0,
            min_objects=5,
            previous_objects=set(),
            inactivity_seconds=5,
            allow_delete=False,
            last_activity_time=None,
        )

        assert response.get("status") == "pending"

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook._list_keys_async")
    async def test_s3_key_hook_is_keys_unchanged_pending_async_without_tzinfo(self, mock_list_keys):
        """
        Test is_key_unchanged gives AirflowException.
        """
        mock_list_keys.return_value = []

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))

        response = await s3_hook_async.is_keys_unchanged_async(
            client=mock_client,
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=1,
            min_objects=0,
            previous_objects=set(),
            inactivity_seconds=0,
            allow_delete=False,
            last_activity_time=std_datetime.now(),
        )
        assert response.get("status") == "pending"

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook._list_keys_async")
    async def test_s3_key_hook_is_keys_unchanged_pending_async_with_tzinfo(self, mock_list_keys):
        """
        Test is_key_unchanged gives AirflowException.
        """
        mock_list_keys.return_value = []

        s3_hook_async = S3Hook(client_type="S3", resource_type="S3")
        mock_client = MagicMock(spec=get_client_class("s3"))

        response = await s3_hook_async.is_keys_unchanged_async(
            client=mock_client,
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=1,
            min_objects=0,
            previous_objects=set(),
            inactivity_seconds=0,
            allow_delete=False,
            last_activity_time=std_datetime.now(UTC),
        )
        assert response.get("status") == "pending"

    def test_load_bytes(self, s3_bucket):
        hook = S3Hook()
        hook.load_bytes(b"Content", "my_key", s3_bucket)
        resource = boto3.resource("s3").Object(s3_bucket, "my_key")
        assert resource.get()["Body"].read() == b"Content"

    def test_load_bytes_acl(self, s3_bucket):
        hook = S3Hook()
        hook.load_bytes(b"Content", "my_key", s3_bucket, acl_policy="public-read")
        response = boto3.client("s3").get_object_acl(Bucket=s3_bucket, Key="my_key", RequestPayer="requester")
        assert response["Grants"][1]["Permission"] == "READ"
        assert response["Grants"][0]["Permission"] == "FULL_CONTROL"

    @staticmethod
    def _mock_async_conn(mock_get_async_conn, head_object=None):
        """Make ``get_async_conn()`` yield an aiobotocore client mock, as ``async with await`` uses it."""

        class S3Client:
            """The aiobotocore S3 client methods aload_bytes calls."""

            async def head_object(self, **kwargs): ...

            async def put_object(self, **kwargs): ...

        client = AsyncMock(spec=S3Client)
        client.head_object.return_value = head_object

        class AsyncConn:
            async def __aenter__(self):
                return client

            async def __aexit__(self, *exc_info):
                return None

        mock_get_async_conn.return_value = AsyncConn()
        return client

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_async_conn", autospec=True)
    async def test_aload_bytes(self, mock_get_async_conn, hook_lineage_collector):
        client = self._mock_async_conn(mock_get_async_conn)
        hook = S3Hook(aws_conn_id=None)

        await hook.aload_bytes(b"Content", "my_key", "my_bucket")

        client.head_object.assert_awaited_once_with(Bucket="my_bucket", Key="my_key")
        client.put_object.assert_awaited_once_with(Bucket="my_bucket", Key="my_key", Body=b"Content")
        assert len(hook_lineage_collector.collected_assets.outputs) == 1
        assert hook_lineage_collector.collected_assets.outputs[0].asset == Asset(uri="s3://my_bucket/my_key")

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_async_conn", autospec=True)
    async def test_aload_bytes_takes_the_bucket_from_an_s3_url(self, mock_get_async_conn):
        client = self._mock_async_conn(mock_get_async_conn)

        await S3Hook(aws_conn_id=None).aload_bytes(b"Content", "s3://my_bucket/dir/my_key", replace=True)

        client.head_object.assert_not_called()
        client.put_object.assert_awaited_once_with(Bucket="my_bucket", Key="dir/my_key", Body=b"Content")

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_async_conn", autospec=True)
    async def test_aload_bytes_refuses_an_existing_key_without_replace(self, mock_get_async_conn):
        client = self._mock_async_conn(mock_get_async_conn, head_object={"ContentLength": 7})

        with pytest.raises(ValueError, match="The key my_key already exists."):
            await S3Hook(aws_conn_id=None).aload_bytes(b"Content", "my_key", "my_bucket")
        client.put_object.assert_not_called()

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_async_conn", autospec=True)
    async def test_aload_bytes_extra_args_do_not_leak_into_the_hook(self, mock_get_async_conn):
        client = self._mock_async_conn(mock_get_async_conn)
        hook = S3Hook(aws_conn_id=None, extra_args={"ContentType": "text/plain"}, requester_pays=True)

        await hook.aload_bytes(
            b"Content", "my_key", "my_bucket", replace=True, encrypt=True, acl_policy="public-read"
        )

        client.put_object.assert_awaited_once_with(
            Bucket="my_bucket",
            Key="my_key",
            Body=b"Content",
            ContentType="text/plain",
            ServerSideEncryption="AES256",
            ACL="public-read",
            RequestPayer="requester",
        )
        assert hook.extra_args == {"ContentType": "text/plain"}

    def test_load_fileobj(self, s3_bucket, tmp_path):
        hook = S3Hook()
        path = tmp_path / "testfile"
        path.write_text("Content")
        hook.load_file_obj(path.open("rb"), "my_key", s3_bucket)
        resource = boto3.resource("s3").Object(s3_bucket, "my_key")
        assert resource.get()["Body"].read() == b"Content"

    def test_load_fileobj_acl(self, s3_bucket, tmp_path):
        hook = S3Hook()
        path = tmp_path / "testfile"
        path.write_text("Content")
        hook.load_file_obj(path.open("rb"), "my_key", s3_bucket, acl_policy="public-read")
        response = boto3.client("s3").get_object_acl(Bucket=s3_bucket, Key="my_key", RequestPayer="requester")
        assert response["Grants"][1]["Permission"] == "READ"
        assert response["Grants"][0]["Permission"] == "FULL_CONTROL"

    def test_load_file_gzip(self, s3_bucket, tmp_path):
        hook = S3Hook(requester_pays=True)
        path = tmp_path / "testfile"
        path.write_text("Content")
        hook.load_file(path, "my_key", s3_bucket, gzip=True)
        resource = boto3.resource("s3").Object(s3_bucket, "my_key")
        assert gz.decompress(resource.get()["Body"].read()) == b"Content"

    def test_load_file_exposes_lineage(self, s3_bucket, tmp_path, hook_lineage_collector):
        hook = S3Hook()
        path = tmp_path / "testfile"
        path.write_text("Content")
        hook.load_file(path, "my_key", s3_bucket)
        assert len(hook_lineage_collector.collected_assets.outputs) == 1
        assert hook_lineage_collector.collected_assets.outputs[0].asset == Asset(
            uri=f"s3://{s3_bucket}/my_key"
        )

    def test_load_file_acl(self, s3_bucket, tmp_path):
        hook = S3Hook()
        path = tmp_path / "testfile"
        path.write_text("Content")
        hook.load_file(path, "my_key", s3_bucket, gzip=True, acl_policy="public-read")
        response = boto3.client("s3").get_object_acl(Bucket=s3_bucket, Key="my_key", RequestPayer="requester")
        assert response["Grants"][1]["Permission"] == "READ"
        assert response["Grants"][0]["Permission"] == "FULL_CONTROL"

    def test_copy_object_acl(self, s3_bucket, tmp_path):
        hook = S3Hook(requester_pays=True)
        path = tmp_path / "testfile"
        path.write_text("Content")
        hook.load_file_obj(path.open("rb"), "my_key", s3_bucket)
        hook.copy_object("my_key", "my_key2", s3_bucket, s3_bucket)
        response = boto3.client("s3").get_object_acl(
            Bucket=s3_bucket, Key="my_key2", RequestPayer="requester"
        )
        assert response["Grants"][0]["Permission"] == "FULL_CONTROL"
        assert len(response["Grants"]) == 1

    @mock_aws
    def test_copy_object_no_acl(
        self,
        s3_bucket,
    ):
        mock_hook = S3Hook()

        with mock.patch.object(
            S3Hook,
            "get_conn",
            autospec=True,
        ) as patched_get_conn:
            mock_hook.copy_object("my_key", "my_key3", s3_bucket, s3_bucket, acl_policy=NO_ACL)

            # Check we're not passing ACLs
            patched_get_conn.return_value.copy_object.assert_called_once_with(
                Bucket="airflow-test-s3-bucket",
                Key="my_key3",
                CopySource={"Bucket": "airflow-test-s3-bucket", "Key": "my_key", "VersionId": None},
            )
            patched_get_conn.reset_mock()

            mock_hook.copy_object(
                "my_key",
                "my_key3",
                s3_bucket,
                s3_bucket,
            )

            # Check the default is "private"
            patched_get_conn.return_value.copy_object.assert_called_once_with(
                Bucket="airflow-test-s3-bucket",
                Key="my_key3",
                CopySource={"Bucket": "airflow-test-s3-bucket", "Key": "my_key", "VersionId": None},
                ACL="private",
            )

    @mock_aws
    def test_copy_object_ol_instrumentation(self, s3_bucket, hook_lineage_collector):
        mock_hook = S3Hook(requester_pays=True)

        with mock.patch.object(
            S3Hook,
            "get_conn",
            autospec=True,
        ) as get_conn:
            mock_hook.copy_object("my_key", "my_key3", s3_bucket, s3_bucket)
            assert len(hook_lineage_collector.collected_assets.inputs) == 1
            assert hook_lineage_collector.collected_assets.inputs[0].asset == Asset(
                uri=f"s3://{s3_bucket}/my_key"
            )

            assert len(hook_lineage_collector.collected_assets.outputs) == 1
            assert hook_lineage_collector.collected_assets.outputs[0].asset == Asset(
                uri=f"s3://{s3_bucket}/my_key3"
            )
            get_conn.return_value.copy_object.assert_called_with(
                ACL="private",
                Bucket="airflow-test-s3-bucket",
                CopySource={
                    "Bucket": "airflow-test-s3-bucket",
                    "Key": "my_key",
                    "VersionId": None,
                },
                Key="my_key3",
                RequestPayer="requester",
            )

    @mock_aws
    def test_copy_object_with_kms_encryption(self, s3_bucket):
        mock_hook = S3Hook()
        with mock.patch.object(S3Hook, "get_conn", autospec=True) as get_conn:
            mock_hook.copy_object(
                "my_key",
                "my_key_encrypted",
                s3_bucket,
                s3_bucket,
                kms_key_id="arn:aws:kms:us-east-1:123456789012:key/abcd1234",
                kms_encryption_type="aws:kms",
            )
            get_conn.return_value.copy_object.assert_called_once_with(
                Bucket=s3_bucket,
                Key="my_key_encrypted",
                CopySource={"Bucket": s3_bucket, "Key": "my_key", "VersionId": None},
                ACL="private",
                SSEKMSKeyId="arn:aws:kms:us-east-1:123456789012:key/abcd1234",
                ServerSideEncryption="aws:kms",
            )

    @mock_aws
    def test_copy_object_with_kms_one_missing_raises(self, s3_bucket):
        hook = S3Hook()

        with pytest.raises(ValueError, match="kms_key_id and kms_encryption_type must both be specified"):
            hook.copy_object(
                source_bucket_key="my_key",
                dest_bucket_key="my_key_copy",
                source_bucket_name=s3_bucket,
                dest_bucket_name=s3_bucket,
                kms_key_id="arn:aws:kms:us-east-1:123456789012:key/abcd1234",
            )
        with pytest.raises(ValueError, match="kms_key_id and kms_encryption_type must both be specified"):
            hook.copy_object(
                source_bucket_key="my_key",
                dest_bucket_key="my_key_copy",
                source_bucket_name=s3_bucket,
                dest_bucket_name=s3_bucket,
                kms_encryption_type="aws:kms",
            )

    @mock_aws
    def test_delete_bucket_if_bucket_exist(self, s3_bucket):
        # assert if the bucket is created
        mock_hook = S3Hook()
        mock_hook.create_bucket(bucket_name=s3_bucket)
        assert mock_hook.check_for_bucket(bucket_name=s3_bucket)
        mock_hook.delete_bucket(bucket_name=s3_bucket, force_delete=True)
        assert not mock_hook.check_for_bucket(s3_bucket)

    @mock_aws
    def test_delete_bucket_if_bucket_not_exist(self, s3_bucket):
        # assert if exception is raised if bucket not present
        mock_hook = S3Hook(aws_conn_id=None)
        with pytest.raises(ClientError) as ctx:
            assert mock_hook.delete_bucket(bucket_name="not-exists-bucket-name", force_delete=True)
        assert ctx.value.response["Error"]["Code"] == "NoSuchBucket"

    @mock_aws
    @mock.patch("airflow.providers.amazon.aws.hooks.s3.time.sleep", autospec=True)
    def test_delete_bucket_force_delete_retries_after_late_write(self, mock_sleep, s3_bucket):
        hook = S3Hook()
        hook.load_string("data", key="key", bucket_name=s3_bucket)
        late_writes = []

        def put_late_object(**kwargs):
            if not late_writes:
                late_writes.append("late_key")
                hook.conn.put_object(Bucket=s3_bucket, Key="late_key", Body=b"late")

        hook.conn.meta.events.register("before-call.s3.DeleteBucket", put_late_object)
        hook.delete_bucket(bucket_name=s3_bucket, force_delete=True)

        assert late_writes == ["late_key"]
        assert not hook.check_for_bucket(s3_bucket)
        mock_sleep.assert_called_once_with(500)

    def test_provide_bucket_name(self):
        with mock.patch(
            "airflow.providers.common.compat.sdk.BaseHook.get_connection",
            return_value=Connection(extra={"service_config": {"s3": {"bucket_name": "bucket_name"}}}),
            autospec=True,
        ):

            class FakeS3Hook(S3Hook):
                @provide_bucket_name
                def test_function(self, bucket_name=None):
                    return bucket_name

            fake_s3_hook = FakeS3Hook()

            test_bucket_name = fake_s3_hook.test_function()
            assert test_bucket_name == "bucket_name"

            test_bucket_name = fake_s3_hook.test_function(bucket_name="bucket")
            assert test_bucket_name == "bucket"

            # Test: `bucket_name` should use the explicitly provided value over `service_config`
            test_bucket_name = fake_s3_hook.test_function(bucket_name="some_custom_bucket")
            assert test_bucket_name == "some_custom_bucket", (
                "Expected provided bucket_name to take precedence over fallback"
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("extra", "schema", "expected_bucket"),
        [
            (
                {"service_config": {"s3": {"bucket_name": "configured-bucket"}}},
                "schema-bucket",
                "configured-bucket",
            ),
            ({}, "schema-bucket", "schema-bucket"),
            ({}, None, None),
        ],
        ids=["configured-bucket", "schema-fallback", "no-config"],
    )
    @mock.patch(
        "airflow.providers.amazon.aws.hooks.s3.get_async_connection",
        autospec=True,
    )
    async def test_provide_bucket_name_async(self, mock_connection, extra, schema, expected_bucket):
        """Test async bucket resolution using configured and fallback values."""

        class FakeS3Hook(S3Hook):
            @provide_bucket_name
            async def test_function(self, bucket_name=None):
                return bucket_name

        mock_connection.return_value = Connection(
            conn_id="aws_default",
            conn_type="aws",
            schema=schema,
            extra=extra,
        )

        hook = FakeS3Hook(aws_conn_id="aws_default")

        assert await hook.test_function() == expected_bucket
        mock_connection.assert_awaited_once_with("aws_default")

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.amazon.aws.hooks.s3.get_async_connection",
        autospec=True,
    )
    async def test_provide_bucket_name_async_explicit(self, mock_connection):
        """An explicit bucket overrides connection configuration."""

        class FakeS3Hook(S3Hook):
            @provide_bucket_name
            async def test_function(self, bucket_name=None):
                return bucket_name

        hook = FakeS3Hook(aws_conn_id="aws_default")

        assert await hook.test_function(bucket_name="explicit-bucket") == "explicit-bucket"
        mock_connection.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.amazon.aws.hooks.s3.get_async_connection",
        autospec=True,
    )
    async def test_provide_bucket_name_async_without_connection(self, mock_connection):
        """No connection ID should not trigger connection lookups."""

        class FakeS3Hook(S3Hook):
            @provide_bucket_name
            async def test_function(self, bucket_name=None):
                return bucket_name

        hook = FakeS3Hook(aws_conn_id=None)

        assert await hook.test_function() is None
        mock_connection.assert_not_awaited()

    def test_delete_objects_key_does_not_exist(self, s3_bucket):
        # The behaviour of delete changed in recent version of s3 mock libraries.
        # It will succeed idempotently
        hook = S3Hook(requester_pays=True)
        hook.delete_objects(bucket=s3_bucket, keys=["key-1"])

    def test_delete_objects_one_key(self, mocked_s3_res, s3_bucket):
        key = "key-1"
        mocked_s3_res.Object(s3_bucket, key).put(Body=b"Data")
        hook = S3Hook()
        hook.delete_objects(bucket=s3_bucket, keys=[key])
        assert [o.key for o in mocked_s3_res.Bucket(s3_bucket).objects.all()] == []

    def test_delete_objects_many_keys(self, mocked_s3_res, s3_bucket):
        num_keys_to_remove = 1001
        keys = []
        for index in range(num_keys_to_remove):
            key = f"key-{index}"
            mocked_s3_res.Object(s3_bucket, key).put(Body=b"Data")
            keys.append(key)

        assert sum(1 for _ in mocked_s3_res.Bucket(s3_bucket).objects.all()) == num_keys_to_remove
        hook = S3Hook()
        hook.delete_objects(bucket=s3_bucket, keys=keys)
        assert [o.key for o in mocked_s3_res.Bucket(s3_bucket).objects.all()] == []

    def test_unify_bucket_name_and_key(self):
        class FakeS3Hook(S3Hook):
            @unify_bucket_name_and_key
            def test_function_with_wildcard_key(self, wildcard_key, bucket_name=None):
                return bucket_name, wildcard_key

            @unify_bucket_name_and_key
            def test_function_with_key(self, key, bucket_name=None):
                return bucket_name, key

            @unify_bucket_name_and_key
            def test_function_with_test_key(self, test_key, bucket_name=None):
                return bucket_name, test_key

        fake_s3_hook = FakeS3Hook()

        test_bucket_name_with_wildcard_key = fake_s3_hook.test_function_with_wildcard_key("s3://foo/bar*.csv")
        assert test_bucket_name_with_wildcard_key == ("foo", "bar*.csv")

        test_bucket_name_with_key = fake_s3_hook.test_function_with_key("s3://foo/bar.csv")
        assert test_bucket_name_with_key == ("foo", "bar.csv")

        with pytest.raises(ValueError, match="Missing key parameter!"):
            fake_s3_hook.test_function_with_test_key("s3://foo/bar.csv")

    @mock.patch("airflow.providers.amazon.aws.hooks.s3.NamedTemporaryFile", spec=True)
    def test_download_file(self, mock_temp_file, tmp_path):
        mock_file = mock_temp_file.return_value
        mock_file.name = str(tmp_path / "airflow_tmp_test_s3_hook")
        s3_hook = S3Hook(aws_conn_id="s3_test", requester_pays=True)
        s3_hook.check_for_key = mock.create_autospec(s3_hook.check_for_key, return_value=True)
        s3_obj = Mock(spec=S3_OBJECT_CLASS)
        s3_hook.get_key = mock.create_autospec(s3_hook.get_key, return_value=s3_obj)
        key = "test_key"
        bucket = "test_bucket"

        output_file = s3_hook.download_file(key=key, bucket_name=bucket)

        s3_hook.get_key.assert_called_once_with(key, bucket)
        s3_obj.download_fileobj.assert_called_once_with(
            mock_file,
            Config=s3_hook.transfer_config,
            ExtraArgs={"RequestPayer": "requester"},
        )

        assert mock_file.name == output_file

    @mock.patch("airflow.providers.amazon.aws.hooks.s3.NamedTemporaryFile", spec=True)
    def test_download_file_closes_handle_on_error(self, mock_temp_file, tmp_path):
        mock_file = mock_temp_file.return_value
        mock_file.name = str(tmp_path / "airflow_tmp_test_s3_hook")
        s3_hook = S3Hook(aws_conn_id="s3_test")
        s3_hook.check_for_key = mock.create_autospec(s3_hook.check_for_key, return_value=True)
        s3_obj = Mock(spec=S3_OBJECT_CLASS)
        s3_obj.download_fileobj.side_effect = OSError("download failed")
        s3_hook.get_key = mock.create_autospec(s3_hook.get_key, return_value=s3_obj)

        with pytest.raises(OSError, match="download failed"):
            s3_hook.download_file(key="test_key", bucket_name="test_bucket")

        mock_file.close.assert_called_once_with()

    @mock.patch("airflow.providers.amazon.aws.hooks.s3.NamedTemporaryFile", spec=True)
    def test_download_file_exposes_lineage(self, mock_temp_file, tmp_path, hook_lineage_collector):
        mock_file = mock_temp_file.return_value
        mock_file.name = str(tmp_path / "airflow_tmp_test_s3_hook")
        s3_hook = S3Hook(aws_conn_id="s3_test")
        s3_hook.check_for_key = mock.create_autospec(s3_hook.check_for_key, return_value=True)
        s3_obj = Mock(spec=S3_OBJECT_CLASS)
        s3_hook.get_key = mock.create_autospec(s3_hook.get_key, return_value=s3_obj)
        key = "test_key"
        bucket = "test_bucket"

        s3_hook.download_file(key=key, bucket_name=bucket)

        assert len(hook_lineage_collector.collected_assets.inputs) == 1
        assert hook_lineage_collector.collected_assets.inputs[0].asset == Asset(
            uri="s3://test_bucket/test_key"
        )

    @mock.patch("airflow.providers.amazon.aws.hooks.s3.open", new_callable=mock.mock_open)
    def test_download_file_with_preserve_name(self, mock_open, tmp_path):
        path = tmp_path / "test.log"
        bucket = "test_bucket"
        key = f"test_key/{path.name}"

        s3_hook = S3Hook(aws_conn_id="s3_test")
        s3_hook.check_for_key = mock.create_autospec(s3_hook.check_for_key, return_value=True)
        s3_obj = Mock(spec=S3_OBJECT_CLASS)
        s3_obj.key = f"s3://{bucket}/{key}"
        s3_hook.get_key = mock.create_autospec(s3_hook.get_key, return_value=s3_obj)
        local_path = os.fspath(path.parent)
        s3_hook.download_file(
            key=key,
            bucket_name=bucket,
            local_path=local_path,
            preserve_file_name=True,
            use_autogenerated_subdir=False,
        )

        mock_open.assert_called_once_with(path, "wb")

    @mock.patch("airflow.providers.amazon.aws.hooks.s3.open", new_callable=mock.mock_open)
    def test_download_file_with_preserve_name_exposes_lineage(
        self, mock_open, tmp_path, hook_lineage_collector
    ):
        path = tmp_path / "test.log"
        bucket = "test_bucket"
        key = f"test_key/{path.name}"

        s3_hook = S3Hook(aws_conn_id="s3_test")
        s3_hook.check_for_key = mock.create_autospec(s3_hook.check_for_key, return_value=True)
        s3_obj = Mock(spec=S3_OBJECT_CLASS)
        s3_obj.key = f"s3://{bucket}/{key}"
        s3_hook.get_key = mock.create_autospec(s3_hook.get_key, return_value=s3_obj)
        local_path = os.fspath(path.parent)
        s3_hook.download_file(
            key=key,
            bucket_name=bucket,
            local_path=local_path,
            preserve_file_name=True,
            use_autogenerated_subdir=False,
        )

        assert len(hook_lineage_collector.collected_assets.inputs) == 1
        assert hook_lineage_collector.collected_assets.inputs[0].asset == Asset(
            uri="s3://test_bucket/test_key/test.log", extra={}
        )

        assert len(hook_lineage_collector.collected_assets.outputs) == 1
        assert hook_lineage_collector.collected_assets.outputs[0].asset == Asset(
            uri=f"file://{local_path}/test.log", extra={}
        )

    @mock.patch("airflow.providers.amazon.aws.hooks.s3.open", new_callable=mock.mock_open)
    def test_download_file_with_preserve_name_with_autogenerated_subdir(self, mock_open, tmp_path):
        path = tmp_path / "test.log"
        bucket = "test_bucket"
        key = f"test_key/{path.name}"

        s3_hook = S3Hook(aws_conn_id="s3_test")
        s3_hook.check_for_key = mock.create_autospec(s3_hook.check_for_key, return_value=True)
        s3_obj = Mock(spec=S3_OBJECT_CLASS)
        s3_obj.key = f"s3://{bucket}/{key}"
        s3_hook.get_key = mock.create_autospec(s3_hook.get_key, return_value=s3_obj)
        result_file = s3_hook.download_file(
            key=key,
            bucket_name=bucket,
            local_path=os.fspath(path.parent),
            preserve_file_name=True,
            use_autogenerated_subdir=True,
        )

        assert result_file.rsplit("/", 1)[-2].startswith("airflow_tmp_dir_")

    def test_download_file_with_preserve_name_file_already_exists(self, tmp_path):
        path = tmp_path / "airflow_tmp_test_s3_hook"
        path.write_text("")
        bucket = "test_bucket"
        key = f"test_key/{path.name}"
        s3_hook = S3Hook(aws_conn_id="s3_test")
        s3_hook.check_for_key = mock.create_autospec(s3_hook.check_for_key, return_value=True)
        s3_obj = Mock(spec=S3_OBJECT_CLASS)
        s3_obj.key = f"s3://{bucket}/{key}"
        s3_hook.get_key = mock.create_autospec(s3_hook.get_key, return_value=s3_obj)
        with pytest.raises(FileExistsError):
            s3_hook.download_file(
                key=key,
                bucket_name=bucket,
                local_path=os.fspath(path.parent),
                preserve_file_name=True,
                use_autogenerated_subdir=False,
            )

    @mock.patch.object(S3Hook, "get_session", autospec=True)
    def test_download_file_with_extra_args_sanitizes_values(self, mock_session):
        bucket = "test_bucket"
        s3_key = "test_key"
        encryption_key = "abcd123"
        encryption_algorithm = "AES256"  # This is the only algorithm currently supported.

        s3_hook = S3Hook(
            extra_args={
                "SSECustomerKey": encryption_key,
                "SSECustomerAlgorithm": encryption_algorithm,
                "invalid_arg": "should be dropped",
            }
        )

        mock_obj = mock_session.return_value.resource.return_value.Object

        s3_hook.download_file(key=s3_key, bucket_name=bucket)

        mock_obj.assert_called_once_with(bucket, s3_key)
        mock_obj.return_value.load.assert_called_once_with(
            SSECustomerKey=encryption_key,
            SSECustomerAlgorithm=encryption_algorithm,
        )

    def test_generate_presigned_url(self, s3_bucket):
        hook = S3Hook()
        presigned_url = hook.generate_presigned_url(
            client_method="get_object", params={"Bucket": s3_bucket, "Key": "my_key"}
        )
        params = parse_qs(presigned_url.partition("?")[-1])
        assert {"AWSAccessKeyId", "Signature", "Expires"}.issubset(set(params.keys()))

    def test_should_throw_error_if_extra_args_is_not_dict(self):
        with pytest.raises(TypeError, match="extra_args expected dict, got .*"):
            S3Hook(extra_args=1)

    def test_should_throw_error_if_extra_args_contains_unknown_arg(self, s3_bucket, tmp_path):
        hook = S3Hook(extra_args={"unknown_s3_args": "value"})
        path = tmp_path / "testfile"
        path.write_text("Content")
        with pytest.raises(ValueError, match="Invalid extra_args key 'unknown_s3_args'"):
            hook.load_file_obj(path.open("rb"), "my_key", s3_bucket, acl_policy="public-read")

    def test_should_pass_extra_args(self, s3_bucket, tmp_path):
        hook = S3Hook(extra_args={"ContentLanguage": "value"})
        path = tmp_path / "testfile"
        path.write_text("Content")
        hook.load_file_obj(path.open("rb"), "my_key", s3_bucket, acl_policy="public-read")
        resource = boto3.resource("s3").Object(s3_bucket, "my_key")
        assert resource.get()["ContentLanguage"] == "value"

    def test_that_extra_args_not_changed_between_calls(self, s3_bucket):
        original = {
            "Metadata": {"metakey": "metaval"},
            "ACL": "private",
            "ServerSideEncryption": "aws:kms",
            "SSEKMSKeyId": "arn:aws:kms:region:acct-id:key/key-id",
        }
        s3_hook = S3Hook(aws_conn_id="s3_test", extra_args=original)
        # We're mocking all actual AWS calls and don't need a connection. This
        # avoids an Airflow warning about connection cannot be found.
        s3_hook.get_connection = lambda _: None
        assert s3_hook.extra_args == original
        assert s3_hook.extra_args is not original

        dummy = io.BytesIO(b"dummy")
        s3_hook.check_for_key = mock.create_autospec(s3_hook.check_for_key, return_value=False)
        mock_upload_fileobj = s3_hook.conn.upload_fileobj = mock.create_autospec(s3_hook.conn.upload_fileobj)
        mock_upload_file = s3_hook.conn.upload_file = mock.create_autospec(s3_hook.conn.upload_file)

        # First Call - load_file_obj.
        s3_hook.load_file_obj(dummy, "mock_key", s3_bucket, encrypt=True, acl_policy="public-read")
        first_call_extra_args = mock_upload_fileobj.call_args_list[0][1]["ExtraArgs"]
        assert s3_hook.extra_args == original
        assert first_call_extra_args is not s3_hook.extra_args

        # Second Call - load_bytes.
        s3_hook.load_string("dummy", "mock_key", s3_bucket, acl_policy="bucket-owner-full-control")
        second_call_extra_args = mock_upload_fileobj.call_args_list[1][1]["ExtraArgs"]
        assert s3_hook.extra_args == original
        assert second_call_extra_args is not s3_hook.extra_args
        assert second_call_extra_args != first_call_extra_args

        # Third Call - load_string.
        s3_hook.load_bytes(b"dummy", "mock_key", s3_bucket, encrypt=True)
        third_call_extra_args = mock_upload_fileobj.call_args_list[2][1]["ExtraArgs"]
        assert s3_hook.extra_args == original
        assert third_call_extra_args is not s3_hook.extra_args
        assert third_call_extra_args not in [first_call_extra_args, second_call_extra_args]

        # Fourth Call - load_file.
        s3_hook.load_file("/dummy.png", "mock_key", s3_bucket, encrypt=True, acl_policy="bucket-owner-read")
        fourth_call_extra_args = mock_upload_file.call_args_list[0][1]["ExtraArgs"]
        assert s3_hook.extra_args == original
        assert fourth_call_extra_args is not s3_hook.extra_args
        assert fourth_call_extra_args not in [
            third_call_extra_args,
            first_call_extra_args,
            second_call_extra_args,
        ]

    @mock_aws
    def test_get_bucket_tagging_no_tags_raises_error(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")

        with pytest.raises(ClientError, match=r".*NoSuchTagSet.*"):
            hook.get_bucket_tagging(bucket_name="new_bucket")

    @mock_aws
    def test_get_bucket_tagging_no_bucket_raises_error(self):
        hook = S3Hook()

        with pytest.raises(ClientError, match=r".*NoSuchBucket.*"):
            hook.get_bucket_tagging(bucket_name="new_bucket")

    @mock_aws
    def test_put_bucket_tagging_with_valid_set(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        tag_set = [{"Key": "Color", "Value": "Green"}]
        hook.put_bucket_tagging(bucket_name="new_bucket", tag_set=tag_set)

        assert hook.get_bucket_tagging(bucket_name="new_bucket") == tag_set

    @mock_aws
    def test_put_bucket_tagging_with_dict(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        tag_set = {"Color": "Green"}
        hook.put_bucket_tagging(bucket_name="new_bucket", tag_set=tag_set)

        assert hook.get_bucket_tagging(bucket_name="new_bucket") == [{"Key": "Color", "Value": "Green"}]

    @mock_aws
    def test_put_bucket_tagging_with_pair(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        tag_set = [{"Key": "Color", "Value": "Green"}]
        key = "Color"
        value = "Green"
        hook.put_bucket_tagging(bucket_name="new_bucket", key=key, value=value)

        assert hook.get_bucket_tagging(bucket_name="new_bucket") == tag_set

    @mock_aws
    def test_put_bucket_tagging_with_pair_and_set(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        expected = [{"Key": "Color", "Value": "Green"}, {"Key": "Fruit", "Value": "Apple"}]
        tag_set = [{"Key": "Color", "Value": "Green"}]
        key = "Fruit"
        value = "Apple"
        hook.put_bucket_tagging(bucket_name="new_bucket", tag_set=tag_set, key=key, value=value)

        result = hook.get_bucket_tagging(bucket_name="new_bucket")
        assert len(result) == 2
        assert result == expected

    @mock_aws
    def test_put_bucket_tagging_with_key_but_no_value_raises_error(self):
        hook = S3Hook()

        hook.create_bucket(bucket_name="new_bucket")
        key = "Color"
        with pytest.raises(ValueError, match=KEY_VALUE_SPECIFICATION_ERROR):
            hook.put_bucket_tagging(bucket_name="new_bucket", key=key)

    @mock_aws
    def test_put_bucket_tagging_with_value_but_no_key_raises_error(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        value = "Color"
        with pytest.raises(ValueError, match=KEY_VALUE_SPECIFICATION_ERROR):
            hook.put_bucket_tagging(bucket_name="new_bucket", value=value)

    @mock_aws
    def test_put_bucket_tagging_with_key_and_set_raises_error(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        tag_set = [{"Key": "Color", "Value": "Green"}]
        key = "Color"
        with pytest.raises(ValueError, match=KEY_VALUE_SPECIFICATION_ERROR):
            hook.put_bucket_tagging(bucket_name="new_bucket", key=key, tag_set=tag_set)

    @mock_aws
    def test_put_bucket_tagging_with_value_and_set_raises_error(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        tag_set = [{"Key": "Color", "Value": "Green"}]
        value = "Green"
        with pytest.raises(ValueError, match=KEY_VALUE_SPECIFICATION_ERROR):
            hook.put_bucket_tagging(bucket_name="new_bucket", value=value, tag_set=tag_set)

    @mock_aws
    def test_put_bucket_tagging_when_tags_exist_overwrites(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        initial_tag_set = [{"Key": "Color", "Value": "Green"}]
        hook.put_bucket_tagging(bucket_name="new_bucket", tag_set=initial_tag_set)
        assert len(hook.get_bucket_tagging(bucket_name="new_bucket")) == 1
        assert hook.get_bucket_tagging(bucket_name="new_bucket") == initial_tag_set

        new_tag_set = [{"Key": "Fruit", "Value": "Apple"}]
        hook.put_bucket_tagging(bucket_name="new_bucket", tag_set=new_tag_set)

        result = hook.get_bucket_tagging(bucket_name="new_bucket")
        assert len(result) == 1
        assert result == new_tag_set

    @mock_aws
    def test_delete_bucket_tagging(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")
        tag_set = [{"Key": "Color", "Value": "Green"}]
        hook.put_bucket_tagging(bucket_name="new_bucket", tag_set=tag_set)
        hook.get_bucket_tagging(bucket_name="new_bucket")

        hook.delete_bucket_tagging(bucket_name="new_bucket")
        with pytest.raises(ClientError, match=r".*NoSuchTagSet.*"):
            hook.get_bucket_tagging(bucket_name="new_bucket")

    @mock_aws
    def test_delete_bucket_tagging_with_no_tags(self):
        hook = S3Hook()
        hook.create_bucket(bucket_name="new_bucket")

        hook.delete_bucket_tagging(bucket_name="new_bucket")

        with pytest.raises(ClientError, match=r".*NoSuchTagSet.*"):
            hook.get_bucket_tagging(bucket_name="new_bucket")

    @mock.patch.object(S3Hook, "log", spec=logging.Logger)
    def test_sync_to_local_dir_behaviour(self, mock_log, s3_bucket, s3_client, tmp_path):
        def get_logs_string(call_args_list):
            return "".join([args[0][0] % args[0][1:] for args in call_args_list])

        s3_client.put_object(Bucket=s3_bucket, Key="dag_01.py", Body=b"test data")
        s3_client.put_object(Bucket=s3_bucket, Key="dag_02.py", Body=b"test data")
        s3_client.put_object(Bucket=s3_bucket, Key="subproject1/", Body=b"")
        s3_client.put_object(Bucket=s3_bucket, Key="subproject1/dag_a.py", Body=b"test data")
        s3_client.put_object(Bucket=s3_bucket, Key="subproject1/dag_b.py", Body=b"test data")

        sync_local_dir = tmp_path / "s3_sync_dir"
        hook = S3Hook()
        hook.sync_to_local_dir(
            bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix="", delete_stale=True
        )
        logs_string = get_logs_string(mock_log.debug.call_args_list)
        assert f"Downloading data from s3://{s3_bucket}" in logs_string
        assert "does not exist" in logs_string
        assert f"Downloaded dag_01.py to {sync_local_dir}/dag_01.py" in logs_string
        assert f"Downloaded subproject1/dag_a.py to {sync_local_dir}" in logs_string

        # add new file to bucket and sync
        mock_log.debug.reset_mock()
        s3_client.put_object(Bucket=s3_bucket, Key="dag_03.py", Body=b"test data")
        hook.sync_to_local_dir(
            bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix="", delete_stale=True
        )
        logs_string = get_logs_string(mock_log.debug.call_args_list)
        assert "is up-to-date with S3 object subproject1/dag_b.py" in logs_string
        assert "does not exist" in logs_string
        assert f"Downloaded dag_03.py to {sync_local_dir}/dag_03.py" in logs_string
        # read that file is donloaded and has same content
        assert Path(sync_local_dir).joinpath("dag_03.py").read_text() == "test data"

        local_file_that_should_be_deleted = Path(sync_local_dir).joinpath("file_that_should_be_deleted.py")
        local_file_that_should_be_deleted.write_text("test dag")
        local_folder_should_be_deleted = Path(sync_local_dir).joinpath("local_folder_should_be_deleted")
        local_folder_should_be_deleted.mkdir(exist_ok=True)
        nested_stale_file = Path(sync_local_dir).joinpath("subproject1", "stale_nested.py")
        nested_stale_file.write_text("stale nested file")
        deep_nested_dir = Path(sync_local_dir).joinpath("subproject1", "deep")
        deep_nested_dir.mkdir()
        deep_stale_file = deep_nested_dir.joinpath("stale_deep.py")
        deep_stale_file.write_text("stale deep file")
        mock_log.debug.reset_mock()
        hook.sync_to_local_dir(
            bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix="", delete_stale=True
        )
        logs_string = get_logs_string(mock_log.debug.call_args_list)
        assert f"Deleted stale local file: {local_file_that_should_be_deleted.as_posix()}" in logs_string
        assert f"Deleted stale local file: {nested_stale_file.as_posix()}" in logs_string
        assert f"Deleted stale local file: {deep_stale_file.as_posix()}" in logs_string

        assert f"Deleted stale empty directory: {local_folder_should_be_deleted.as_posix()}" in logs_string
        assert f"Deleted stale empty directory: {deep_nested_dir.as_posix()}" in logs_string
        assert not nested_stale_file.exists()
        assert not deep_stale_file.exists()
        assert not deep_nested_dir.exists()
        assert Path(sync_local_dir).joinpath("dag_01.py").exists()
        assert Path(sync_local_dir).joinpath("subproject1", "dag_a.py").exists()

        s3_client.put_object(Bucket=s3_bucket, Key="dag_03.py", Body=b"test data-changed")
        mock_log.debug.reset_mock()
        hook.sync_to_local_dir(
            bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix="", delete_stale=True
        )
        logs_string = get_logs_string(mock_log.debug.call_args_list)
        # When file size differs, we should see size difference message
        assert ("S3 object size" in logs_string and "differ" in logs_string) or (
            "S3 object last modified" in logs_string
        )
        assert "Downloaded dag_03.py to" in logs_string
        assert Path(sync_local_dir).joinpath("dag_03.py").read_text() == "test data-changed"

        local_file_same_size = Path(sync_local_dir).joinpath("dag_04.py")
        local_file_same_size.write_text("same size")

        s3_client.put_object(Bucket=s3_bucket, Key="dag_04.py", Body=b"same size")

        prev_ts = local_file_same_size.stat().st_mtime - 5
        os.utime(local_file_same_size, (prev_ts, prev_ts))

        mock_log.debug.reset_mock()
        hook.sync_to_local_dir(
            bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix="", delete_stale=True
        )
        logs_string = get_logs_string(mock_log.debug.call_args_list)
        # When file size is same but timestamp differs, we should see the timestamp difference message
        assert "S3 object last modified" in logs_string
        assert "local file last modified" in logs_string
        assert "Downloaded dag_04.py to" in logs_string

    @pytest.mark.parametrize(
        ("prefix", "key"),
        [
            pytest.param("dags/", "dags/.", id="prefix-dot"),
            pytest.param("dags/", "dags/./.", id="repeated-dot"),
            pytest.param("dags/", "dags/../s3_sync_dir", id="parent-directory"),
            pytest.param("", ".", id="bucket-root-dot"),
        ],
    )
    def test_sync_to_local_dir_skips_keys_mapping_to_root(self, s3_bucket, s3_client, tmp_path, prefix, key):
        s3_client.put_object(Bucket=s3_bucket, Key=key, Body=b"directory key")
        s3_client.put_object(Bucket=s3_bucket, Key=f"{prefix}nested/dag.py", Body=b"dag content")
        s3_client.put_object(Bucket=s3_bucket, Key=f"{prefix}.airflowignore", Body=b"ignore content")
        sync_local_dir = tmp_path / "s3_sync_dir"
        sync_local_dir.mkdir()
        stale_file = sync_local_dir / "stale.py"
        stale_file.write_bytes(b"stale")

        S3Hook().sync_to_local_dir(bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix=prefix)

        assert sync_local_dir.is_dir()
        assert (sync_local_dir / "nested/dag.py").read_bytes() == b"dag content"
        assert (sync_local_dir / ".airflowignore").read_bytes() == b"ignore content"
        assert not stale_file.exists()
        assert s3_client.get_object(Bucket=s3_bucket, Key=key)["Body"].read() == b"directory key"

    @pytest.mark.parametrize(
        ("key", "when_added"),
        [
            pytest.param("dags/nested/.", "before", id="fresh_sync_dot"),
            pytest.param("dags/nested/deep/..", "after", id="refresh_parent"),
        ],
    )
    def test_sync_to_local_dir_skips_keys_mapping_to_nested_directory(
        self, s3_bucket, s3_client, tmp_path, key, when_added
    ):
        if when_added == "before":
            s3_client.put_object(Bucket=s3_bucket, Key=key, Body=b"directory key")
        s3_client.put_object(Bucket=s3_bucket, Key="dags/nested/dag.py", Body=b"dag content")
        sync_local_dir = tmp_path / "s3_sync_dir"
        sync_local_dir.mkdir()

        hook = S3Hook()
        hook.sync_to_local_dir(bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix="dags/")
        assert (sync_local_dir / "nested/dag.py").read_bytes() == b"dag content"

        if when_added == "after":
            s3_client.put_object(Bucket=s3_bucket, Key=key, Body=b"directory key")
        hook.sync_to_local_dir(bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix="dags/")
        assert (sync_local_dir / "nested/dag.py").read_bytes() == b"dag content"

    def test_sync_to_local_dir_rejects_key_path_traversal(self, s3_bucket, s3_client, tmp_path):
        s3_client.put_object(Bucket=s3_bucket, Key="dags/../../outside.py", Body=b"test data")

        sync_local_dir = tmp_path / "s3_sync_dir"
        hook = S3Hook()

        with pytest.raises(S3HookPathTraversalError, match="resolves outside local directory"):
            hook.sync_to_local_dir(bucket_name=s3_bucket, local_dir=sync_local_dir, s3_prefix="dags/")

        assert not (tmp_path / "outside.py").exists()


@pytest.mark.parametrize(
    ("key_kind", "has_conn", "has_bucket", "precedence", "expected"),
    [
        ("full_key", "no_conn", "no_bucket", "unify", ["key_bucket", "key.txt"]),
        ("full_key", "no_conn", "no_bucket", "provide", ["key_bucket", "key.txt"]),
        ("full_key", "no_conn", "with_bucket", "unify", ["kwargs_bucket", "s3://key_bucket/key.txt"]),
        ("full_key", "no_conn", "with_bucket", "provide", ["kwargs_bucket", "s3://key_bucket/key.txt"]),
        ("full_key", "with_conn", "no_bucket", "unify", ["key_bucket", "key.txt"]),
        ("full_key", "with_conn", "no_bucket", "provide", ["conn_bucket", "s3://key_bucket/key.txt"]),
        ("full_key", "with_conn", "with_bucket", "unify", ["kwargs_bucket", "s3://key_bucket/key.txt"]),
        ("full_key", "with_conn", "with_bucket", "provide", ["kwargs_bucket", "s3://key_bucket/key.txt"]),
        ("rel_key", "no_conn", "no_bucket", "unify", [None, "key.txt"]),
        ("rel_key", "no_conn", "no_bucket", "provide", [None, "key.txt"]),
        ("rel_key", "no_conn", "with_bucket", "unify", ["kwargs_bucket", "key.txt"]),
        ("rel_key", "no_conn", "with_bucket", "provide", ["kwargs_bucket", "key.txt"]),
        ("rel_key", "with_conn", "no_bucket", "unify", ["conn_bucket", "key.txt"]),
        ("rel_key", "with_conn", "no_bucket", "provide", ["conn_bucket", "key.txt"]),
        ("rel_key", "with_conn", "with_bucket", "unify", ["kwargs_bucket", "key.txt"]),
        ("rel_key", "with_conn", "with_bucket", "provide", ["kwargs_bucket", "key.txt"]),
    ],
)
@patch(f"{BASEHOOK_PATCH_PATH}.get_connection", autospec=True)
def test_unify_and_provide_bucket_name_combination(
    mock_base, key_kind, has_conn, has_bucket, precedence, expected, caplog
):
    """
    Verify what is the outcome when the unify_bucket_name_and_key and provide_bucket_name
    decorators are combined.

    The one case (at least in this test) where the order makes a difference is when
    user provides a full s3 key, and also has a connection with a bucket defined,
    and does not provide a bucket in the method call.  In this case, if we unify
    first, then we (desirably) get the bucket from the key.  If we provide bucket first,
    something undesirable happens.  The bucket from the connection is used, which means
    we don't respect the full key provided. Further, the full key is not made relative,
    which would cause the actual request to fail. For this reason we want to put unify
    first.
    """
    if has_conn == "with_conn":
        c = Connection(extra={"service_config": {"s3": {"bucket_name": "conn_bucket"}}})
    else:
        c = Connection()
    key = "key.txt" if key_kind == "rel_key" else "s3://key_bucket/key.txt"
    if has_bucket == "with_bucket":
        kwargs = {"bucket_name": "kwargs_bucket", "key": key}
    else:
        kwargs = {"key": key}

    mock_base.return_value = c
    if precedence == "unify":  # unify to be processed before provide

        class MyHook(S3Hook):
            @unify_bucket_name_and_key
            @provide_bucket_name
            def do_something(self, bucket_name=None, key=None):
                return bucket_name, key

    else:
        with caplog.at_level("WARNING"):

            class MyHook(S3Hook):
                @provide_bucket_name
                @unify_bucket_name_and_key
                def do_something(self, bucket_name=None, key=None):
                    return bucket_name, key

        assert caplog.records[0].message == "`unify_bucket_name_and_key` should wrap `provide_bucket_name`."
    hook = MyHook()
    assert list(hook.do_something(**kwargs)) == expected


@pytest.mark.parametrize(
    ("key_kind", "has_conn", "has_bucket", "expected"),
    [
        ("full_key", "no_conn", "no_bucket", ["key_bucket", "key.txt"]),
        ("full_key", "no_conn", "with_bucket", ["kwargs_bucket", "s3://key_bucket/key.txt"]),
        ("full_key", "with_conn", "no_bucket", ["key_bucket", "key.txt"]),
        ("full_key", "with_conn", "with_bucket", ["kwargs_bucket", "s3://key_bucket/key.txt"]),
        ("rel_key", "no_conn", "no_bucket", [None, "key.txt"]),
        ("rel_key", "no_conn", "with_bucket", ["kwargs_bucket", "key.txt"]),
        ("rel_key", "with_conn", "no_bucket", ["conn_bucket", "key.txt"]),
        ("rel_key", "with_conn", "with_bucket", ["kwargs_bucket", "key.txt"]),
    ],
)
@patch(f"{BASEHOOK_PATCH_PATH}.get_connection", autospec=True)
def test_s3_head_object_decorated_behavior(mock_conn, has_conn, has_bucket, key_kind, expected):
    if has_conn == "with_conn":
        c = Connection(extra={"service_config": {"s3": {"bucket_name": "conn_bucket"}}})
    else:
        c = Connection()
    mock_conn.return_value = c
    key = "key.txt" if key_kind == "rel_key" else "s3://key_bucket/key.txt"
    if has_bucket == "with_bucket":
        kwargs = {"bucket_name": "kwargs_bucket", "key": key}
    else:
        kwargs = {"key": key}

    hook = S3Hook()
    m = mock.create_autospec(hook.get_conn)
    hook.get_conn = m
    hook.head_object(**kwargs)
    assert list(m.mock_calls[1][2].values()) == expected


def test_unify_and_provide_ordered_properly():
    """
    If we unify first, then we (desirably) get the bucket from the key.  If we provide bucket first,
    something undesirable happens.  The bucket from the connection is used, which means
    we don't respect the full key provided. Further, the full key is not made relative,
    which would cause the actual request to fail. For this reason we want to put unify
    first.
    """
    code = inspect.getsource(S3Hook)
    matches = re.findall(r"@provide_bucket_name\s+@unify_bucket_name_and_key", code, re.MULTILINE)
    if matches:
        pytest.fail("@unify_bucket_name_and_key should be applied before @provide_bucket_name in S3Hook")
