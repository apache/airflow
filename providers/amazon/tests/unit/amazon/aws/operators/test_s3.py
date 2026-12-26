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

import errno
import logging
import os
import shutil
import sys
from datetime import timedelta
from io import BufferedReader, BytesIO
from tempfile import mkdtemp
from unittest import mock
from unittest.mock import ANY

import boto3
import pytest
from moto import mock_aws

from airflow import DAG
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.s3 import (
    S3CopyObjectOperator,
    S3CopyPrefixOperator,
    S3CreateBucketOperator,
    S3CreateObjectOperator,
    S3DeleteBucketOperator,
    S3DeleteBucketTaggingOperator,
    S3DeleteObjectsOperator,
    S3FileTransformOperator,
    S3GetBucketTaggingOperator,
    S3ListOperator,
    S3ListPrefixesOperator,
    S3PutBucketTaggingOperator,
    S3ReadObjectOperator,
)
from airflow.providers.common.compat.openlineage.facet import (
    Dataset,
    LifecycleStateChange,
    LifecycleStateChangeDatasetFacet,
    PreviousIdentifier,
)
from airflow.providers.common.compat.sdk import AirflowException, timezone
from airflow.providers.openlineage.extractors import OperatorLineage
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunType

from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.taskinstance import create_task_instance, render_template_fields
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

BUCKET_NAME = os.environ.get("BUCKET_NAME", "test-airflow-bucket")
S3_KEY = "test-airflow-key"
TAG_SET = [{"Key": "Color", "Value": "Green"}]


class TestS3CreateBucketOperator:
    def setup_method(self):
        self.create_bucket_operator = S3CreateBucketOperator(
            task_id="test-s3-create-bucket-operator",
            bucket_name=BUCKET_NAME,
        )

    @mock_aws
    @mock.patch.object(S3Hook, "create_bucket", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_bucket_exist(self, mock_check_for_bucket, mock_create_bucket):
        mock_check_for_bucket.return_value = True
        # execute s3 bucket create operator
        self.create_bucket_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        mock_create_bucket.assert_not_called()

    @mock_aws
    @mock.patch.object(S3Hook, "create_bucket", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_not_bucket_exist(self, mock_check_for_bucket, mock_create_bucket):
        mock_check_for_bucket.return_value = False
        # execute s3 bucket create operator
        self.create_bucket_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        mock_create_bucket.assert_called_once_with(
            ANY, bucket_name=BUCKET_NAME, region_name=None, bucket_namespace=None
        )

    @mock_aws
    @mock.patch.object(S3Hook, "create_bucket", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_with_bucket_namespace(self, mock_check_for_bucket, mock_create_bucket):
        mock_check_for_bucket.return_value = False
        operator = S3CreateBucketOperator(
            task_id="test-s3-create-bucket-with-namespace",
            bucket_name=BUCKET_NAME,
            bucket_namespace="account-regional",
        )
        operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        mock_create_bucket.assert_called_once_with(
            ANY, bucket_name=BUCKET_NAME, region_name=None, bucket_namespace="account-regional"
        )

    def test_template_fields(self):
        validate_template_fields(self.create_bucket_operator)


class TestS3DeleteBucketOperator:
    def setup_method(self):
        self.delete_bucket_operator = S3DeleteBucketOperator(
            task_id="test-s3-delete-operator",
            bucket_name=BUCKET_NAME,
        )

    @mock_aws
    @mock.patch.object(S3Hook, "delete_bucket", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_bucket_exist(self, mock_check_for_bucket, mock_delete_bucket):
        mock_check_for_bucket.return_value = True
        # execute s3 bucket delete operator
        self.delete_bucket_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        mock_delete_bucket.assert_called_once_with(ANY, bucket_name=BUCKET_NAME, force_delete=False)

    @mock_aws
    @mock.patch.object(S3Hook, "delete_bucket", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_not_bucket_exist(self, mock_check_for_bucket, mock_delete_bucket):
        mock_check_for_bucket.return_value = False
        # execute s3 bucket delete operator
        self.delete_bucket_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        mock_delete_bucket.assert_not_called()

    def test_template_fields(self):
        validate_template_fields(self.delete_bucket_operator)


class TestS3GetBucketTaggingOperator:
    def setup_method(self):
        self.get_bucket_tagging_operator = S3GetBucketTaggingOperator(
            task_id="test-s3-get-bucket-tagging-operator",
            bucket_name=BUCKET_NAME,
        )

    @mock_aws
    @mock.patch.object(S3Hook, "get_bucket_tagging", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_bucket_exist(self, mock_check_for_bucket, get_bucket_tagging):
        mock_check_for_bucket.return_value = True
        # execute s3 get bucket tagging operator
        self.get_bucket_tagging_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        get_bucket_tagging.assert_called_once_with(ANY, BUCKET_NAME)

    @mock_aws
    @mock.patch.object(S3Hook, "get_bucket_tagging", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_not_bucket_exist(self, mock_check_for_bucket, get_bucket_tagging):
        mock_check_for_bucket.return_value = False
        # execute s3 get bucket tagging operator
        self.get_bucket_tagging_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        get_bucket_tagging.assert_not_called()

    def test_template_fields(self):
        validate_template_fields(self.get_bucket_tagging_operator)


class TestS3PutBucketTaggingOperator:
    def setup_method(self):
        self.put_bucket_tagging_operator = S3PutBucketTaggingOperator(
            task_id="test-s3-put-bucket-tagging-operator",
            tag_set=TAG_SET,
            bucket_name=BUCKET_NAME,
        )

    @mock_aws
    @mock.patch.object(S3Hook, "put_bucket_tagging", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_bucket_exist(self, mock_check_for_bucket, put_bucket_tagging):
        mock_check_for_bucket.return_value = True
        # execute s3 put bucket tagging operator
        self.put_bucket_tagging_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        put_bucket_tagging.assert_called_once_with(
            ANY, key=None, value=None, tag_set=TAG_SET, bucket_name=BUCKET_NAME
        )

    @mock_aws
    @mock.patch.object(S3Hook, "put_bucket_tagging", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_not_bucket_exist(self, mock_check_for_bucket, put_bucket_tagging):
        mock_check_for_bucket.return_value = False
        # execute s3 put bucket tagging operator
        self.put_bucket_tagging_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        put_bucket_tagging.assert_not_called()

    def test_template_fields(self):
        validate_template_fields(self.put_bucket_tagging_operator)


class TestS3DeleteBucketTaggingOperator:
    def setup_method(self):
        self.delete_bucket_tagging_operator = S3DeleteBucketTaggingOperator(
            task_id="test-s3-delete-bucket-tagging-operator",
            bucket_name=BUCKET_NAME,
        )

    @mock_aws
    @mock.patch.object(S3Hook, "delete_bucket_tagging", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_bucket_exist(self, mock_check_for_bucket, delete_bucket_tagging):
        mock_check_for_bucket.return_value = True
        # execute s3 delete bucket tagging operator
        self.delete_bucket_tagging_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        delete_bucket_tagging.assert_called_once_with(ANY, BUCKET_NAME)

    @mock_aws
    @mock.patch.object(S3Hook, "delete_bucket_tagging", autospec=True)
    @mock.patch.object(S3Hook, "check_for_bucket", autospec=True)
    def test_execute_if_not_bucket_exist(self, mock_check_for_bucket, delete_bucket_tagging):
        mock_check_for_bucket.return_value = False
        # execute s3 delete bucket tagging operator
        self.delete_bucket_tagging_operator.execute({})
        mock_check_for_bucket.assert_called_once_with(ANY, BUCKET_NAME)
        delete_bucket_tagging.assert_not_called()

    def test_template_fields(self):
        validate_template_fields(self.delete_bucket_tagging_operator)


class TestS3FileTransformOperator:
    def setup_method(self):
        self.content = b"input"
        self.bucket = "bucket"
        self.input_key = "foo"
        self.output_key = "bar"
        self.bio = BytesIO(self.content)
        self.tmp_dir = mkdtemp(prefix="test_tmpS3FileTransform_")
        self.transform_script = os.path.join(self.tmp_dir, "transform.py")
        os.mknod(self.transform_script)

    def teardown_method(self):
        try:
            shutil.rmtree(self.tmp_dir)
        except OSError as e:
            # ENOENT - no such file or directory
            if e.errno != errno.ENOENT:
                raise e

    @mock.patch("subprocess.Popen", autospec=True)
    @mock.patch.object(S3FileTransformOperator, "log", spec=logging.Logger)
    @mock_aws
    def test_execute_with_transform_script(self, mock_log, mock_popen):
        process_output = [b"Foo", b"Bar", b"Baz"]
        self.mock_process(mock_popen, process_output=process_output)
        input_path, output_path = self.s3_paths()

        op = S3FileTransformOperator(
            source_s3_key=input_path,
            dest_s3_key=output_path,
            transform_script=self.transform_script,
            replace=True,
            task_id="task_id",
        )
        op.execute(None)

        mock_log.info.assert_has_calls(
            [mock.call(line.decode(sys.getdefaultencoding())) for line in process_output]
        )

    @mock.patch("subprocess.Popen", autospec=True)
    @mock_aws
    def test_execute_with_failing_transform_script(self, mock_popen):
        self.mock_process(mock_popen, return_code=42)
        input_path, output_path = self.s3_paths()

        op = S3FileTransformOperator(
            source_s3_key=input_path,
            dest_s3_key=output_path,
            transform_script=self.transform_script,
            replace=True,
            task_id="task_id",
        )

        with pytest.raises(AirflowException) as ctx:
            op.execute(None)

        assert str(ctx.value) == "Transform script failed: 42"

    @mock.patch("subprocess.Popen", autospec=True)
    @mock_aws
    def test_execute_with_transform_script_args(self, mock_popen):
        self.mock_process(mock_popen, process_output=[b"Foo", b"Bar", b"Baz"])
        input_path, output_path = self.s3_paths()
        script_args = ["arg1", "arg2"]

        op = S3FileTransformOperator(
            source_s3_key=input_path,
            dest_s3_key=output_path,
            transform_script=self.transform_script,
            script_args=script_args,
            replace=True,
            task_id="task_id",
        )
        op.execute(None)

        assert script_args == mock_popen.call_args.args[0][3:]

    @mock.patch(
        "airflow.providers.amazon.aws.hooks.s3.S3Hook.select_key", return_value="input", autospec=True
    )
    @mock_aws
    def test_execute_with_select_expression(self, mock_select_key):
        input_path, output_path = self.s3_paths()
        select_expression = "SELECT * FROM s3object s"
        input_serialization = None
        output_serialization = None

        op = S3FileTransformOperator(
            source_s3_key=input_path,
            dest_s3_key=output_path,
            select_expression=select_expression,
            replace=True,
            task_id="task_id",
        )
        op.execute(None)

        mock_select_key.assert_called_once_with(
            ANY,
            key=input_path,
            expression=select_expression,
            input_serialization=input_serialization,
            output_serialization=output_serialization,
        )

        conn = boto3.client("s3")
        result = conn.get_object(Bucket=self.bucket, Key=self.output_key)
        assert self.content == result["Body"].read()

    @mock.patch(
        "airflow.providers.amazon.aws.hooks.s3.S3Hook.select_key", return_value="input", autospec=True
    )
    @mock_aws
    def test_execute_with_select_expression_and_serialization_config(self, mock_select_key):
        input_path, output_path = self.s3_paths()
        select_expression = "SELECT * FROM s3object s"
        select_expr_serialization_config = {
            "input_serialization": {"CSV": {}},
            "output_serialization": {"CSV": {}},
        }

        op = S3FileTransformOperator(
            source_s3_key=input_path,
            dest_s3_key=output_path,
            select_expression=select_expression,
            select_expr_serialization_config=select_expr_serialization_config,
            replace=True,
            task_id="task_id",
        )
        op.execute(None)

        input_serialization = select_expr_serialization_config.get("input_serialization")
        output_serialization = select_expr_serialization_config.get("output_serialization")
        mock_select_key.assert_called_once_with(
            ANY,
            key=input_path,
            expression=select_expression,
            input_serialization=input_serialization,
            output_serialization=output_serialization,
        )

        conn = boto3.client("s3")
        result = conn.get_object(Bucket=self.bucket, Key=self.output_key)
        assert self.content == result["Body"].read()

    def test_get_openlineage_facets_on_start(self):
        expected_input = Dataset(
            namespace=f"s3://{self.bucket}",
            name=self.input_key,
        )
        expected_output = Dataset(
            namespace=f"s3://{self.bucket}",
            name=self.output_key,
        )

        op = S3FileTransformOperator(
            task_id="test",
            source_s3_key=f"s3://{self.bucket}/{self.input_key}",
            dest_s3_key=f"s3://{self.bucket}/{self.output_key}",
        )

        lineage = op.get_openlineage_facets_on_start()
        assert len(lineage.inputs) == 1
        assert len(lineage.outputs) == 1
        assert lineage.inputs[0] == expected_input
        assert lineage.outputs[0] == expected_output

    @staticmethod
    def mock_process(mock_popen, return_code=0, process_output=None):
        mock_proc = mock_popen.return_value
        mock_proc.__enter__.return_value = mock_proc
        mock_proc.returncode = return_code
        mock_proc.stdout = mock.MagicMock(spec=BufferedReader)
        mock_proc.stdout.readline.side_effect = process_output or []
        mock_proc.wait.return_value = None

    def s3_paths(self):
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.bucket)
        conn.upload_fileobj(Bucket=self.bucket, Key=self.input_key, Fileobj=self.bio)

        s3_url = "s3://{0}/{1}"
        input_path = s3_url.format(self.bucket, self.input_key)
        output_path = s3_url.format(self.bucket, self.output_key)

        return input_path, output_path

    def test_template_fields(self):
        operator = S3FileTransformOperator(
            source_s3_key="test/key",
            dest_s3_key="test/key",
            transform_script=self.transform_script,
            replace=True,
            task_id="task_id",
        )
        validate_template_fields(operator)


class TestS3ListOperator:
    def test_execute(self):
        operator = S3ListOperator(
            task_id="test-s3-list-operator",
            bucket=BUCKET_NAME,
            prefix="TEST",
            delimiter=".csv",
        )
        operator.hook = mock.MagicMock(spec=S3Hook)
        operator.hook.list_keys.return_value = ["TEST1.csv", "TEST2.csv", "TEST3.csv"]

        files = operator.execute(None)

        operator.hook.list_keys.assert_called_once_with(
            bucket_name=BUCKET_NAME,
            prefix="TEST",
            delimiter=".csv",
            apply_wildcard=False,
        )
        assert sorted(files) == sorted(["TEST1.csv", "TEST2.csv", "TEST3.csv"])

    def test_template_fields(self):
        operator = S3ListOperator(
            task_id="test-s3-list-operator",
            bucket=BUCKET_NAME,
            prefix="TEST",
            delimiter=".csv",
        )
        validate_template_fields(operator)


class TestS3ListPrefixesOperator:
    def test_execute(self):
        operator = S3ListPrefixesOperator(
            task_id="test-s3-list-prefixes-operator", bucket=BUCKET_NAME, prefix="test/", delimiter="/"
        )
        operator.hook = mock.MagicMock(spec=S3Hook)
        operator.hook.list_prefixes.return_value = ["test/"]

        subfolders = operator.execute(None)

        operator.hook.list_prefixes.assert_called_once_with(
            bucket_name=BUCKET_NAME, prefix="test/", delimiter="/"
        )
        assert subfolders == ["test/"]

    def test_template_fields(self):
        operator = S3ListPrefixesOperator(
            task_id="test-s3-list-prefixes-operator", bucket=BUCKET_NAME, prefix="test/", delimiter="/"
        )
        validate_template_fields(operator)


class TestS3CopyObjectOperator:
    def setup_method(self):
        self.source_bucket = "bucket1"
        self.source_key = "path1/data.txt"
        self.dest_bucket = "bucket2"
        self.dest_key = "path2/data_copy.txt"

    @mock_aws
    def test_s3_copy_object_arg_combination_1(self):
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.source_bucket)
        conn.create_bucket(Bucket=self.dest_bucket)
        conn.upload_fileobj(Bucket=self.source_bucket, Key=self.source_key, Fileobj=BytesIO(b"input"))

        # there should be nothing found before S3CopyObjectOperator is executed
        assert "Contents" not in conn.list_objects(Bucket=self.dest_bucket, Prefix=self.dest_key)

        op = S3CopyObjectOperator(
            task_id="test_task_s3_copy_object",
            source_bucket_key=self.source_key,
            source_bucket_name=self.source_bucket,
            dest_bucket_key=self.dest_key,
            dest_bucket_name=self.dest_bucket,
        )
        op.execute(None)

        objects_in_dest_bucket = conn.list_objects(Bucket=self.dest_bucket, Prefix=self.dest_key)
        # there should be object found, and there should only be one object found
        assert len(objects_in_dest_bucket["Contents"]) == 1
        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.dest_key

    @mock_aws
    def test_s3_copy_object_arg_combination_2(self):
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.source_bucket)
        conn.create_bucket(Bucket=self.dest_bucket)
        conn.upload_fileobj(Bucket=self.source_bucket, Key=self.source_key, Fileobj=BytesIO(b"input"))

        # there should be nothing found before S3CopyObjectOperator is executed
        assert "Contents" not in conn.list_objects(Bucket=self.dest_bucket, Prefix=self.dest_key)

        source_key_s3_url = f"s3://{self.source_bucket}/{self.source_key}"
        dest_key_s3_url = f"s3://{self.dest_bucket}/{self.dest_key}"
        op = S3CopyObjectOperator(
            task_id="test_task_s3_copy_object",
            source_bucket_key=source_key_s3_url,
            dest_bucket_key=dest_key_s3_url,
        )
        op.execute(None)

        objects_in_dest_bucket = conn.list_objects(Bucket=self.dest_bucket, Prefix=self.dest_key)
        # there should be object found, and there should only be one object found
        assert len(objects_in_dest_bucket["Contents"]) == 1
        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.dest_key

    def test_get_openlineage_facets_on_start_combination_1(self):
        expected_input = Dataset(
            namespace=f"s3://{self.source_bucket}",
            name=self.source_key,
        )
        expected_output = Dataset(
            namespace=f"s3://{self.dest_bucket}",
            name=self.dest_key,
        )

        op = S3CopyObjectOperator(
            task_id="test",
            source_bucket_name=self.source_bucket,
            source_bucket_key=self.source_key,
            dest_bucket_name=self.dest_bucket,
            dest_bucket_key=self.dest_key,
        )

        lineage = op.get_openlineage_facets_on_start()
        assert len(lineage.inputs) == 1
        assert len(lineage.outputs) == 1
        assert lineage.inputs[0] == expected_input
        assert lineage.outputs[0] == expected_output

    def test_get_openlineage_facets_on_start_combination_2(self):
        expected_input = Dataset(
            namespace=f"s3://{self.source_bucket}",
            name=self.source_key,
        )
        expected_output = Dataset(
            namespace=f"s3://{self.dest_bucket}",
            name=self.dest_key,
        )

        source_key_s3_url = f"s3://{self.source_bucket}/{self.source_key}"
        dest_key_s3_url = f"s3://{self.dest_bucket}/{self.dest_key}"

        op = S3CopyObjectOperator(
            task_id="test",
            source_bucket_key=source_key_s3_url,
            dest_bucket_key=dest_key_s3_url,
        )

        lineage = op.get_openlineage_facets_on_start()
        assert len(lineage.inputs) == 1
        assert len(lineage.outputs) == 1
        assert lineage.inputs[0] == expected_input
        assert lineage.outputs[0] == expected_output

    def test_template_fields(self):
        operator = S3CopyObjectOperator(
            task_id="test_task_s3_copy_object",
            source_bucket_key=self.source_key,
            source_bucket_name=self.source_bucket,
            dest_bucket_key=self.dest_key,
            dest_bucket_name=self.dest_bucket,
        )
        validate_template_fields(operator)

    @mock_aws
    def test_s3_copy_object_with_kms(self, monkeypatch):
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.source_bucket)
        conn.create_bucket(Bucket=self.dest_bucket)
        conn.upload_fileobj(Bucket=self.source_bucket, Key=self.source_key, Fileobj=BytesIO(b"input"))
        kms_key_id = "arn:aws:kms:us-east-1:123456789012:key/abcd1234"

        def fake_copy_object(
            self_hook,
            source_bucket_key,
            dest_bucket_key,
            source_bucket_name=None,
            dest_bucket_name=None,
            source_version_id=None,
            acl_policy=None,
            meta_data_directive=None,
            kms_key_id=None,
            kms_encryption_type=None,
            **kwargs,
        ):
            copy_source = {"Bucket": source_bucket_name, "Key": source_bucket_key}
            self_hook.get_conn().copy_object(
                Bucket=dest_bucket_name,
                Key=dest_bucket_key,
                CopySource=copy_source,
                SSEKMSKeyId=kms_key_id,
                ServerSideEncryption=kms_encryption_type,
                **kwargs,
            )

        monkeypatch.setattr(S3Hook, "copy_object", fake_copy_object)
        op = S3CopyObjectOperator(
            task_id="test_task_s3_copy_object_kms",
            source_bucket_key=self.source_key,
            source_bucket_name=self.source_bucket,
            dest_bucket_key=self.dest_key,
            dest_bucket_name=self.dest_bucket,
            kms_key_id=kms_key_id,
            kms_encryption_type="aws:kms",
        )
        op.execute(None)

        objects_in_dest_bucket = conn.list_objects(Bucket=self.dest_bucket, Prefix=self.dest_key)
        assert len(objects_in_dest_bucket["Contents"]) == 1
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.dest_key


class TestS3CopyPrefixOperator:
    def setup_method(self):
        self.source_bucket = "source-bucket"
        self.source_prefix = "data/logs/"
        self.dest_bucket = "dest-bucket"
        self.dest_prefix = "backup/logs/"

        self.source_s3_url = f"s3://{self.source_bucket}/{self.source_prefix}"
        self.dest_s3_url = f"s3://{self.dest_bucket}/{self.dest_prefix}"

    @staticmethod
    def _create_s3_client():
        return boto3.client("s3", region_name="us-east-1")

    def _create_buckets(self, s3_client):
        s3_client.create_bucket(Bucket=self.source_bucket)
        s3_client.create_bucket(Bucket=self.dest_bucket)

    def _upload_test_objects(self, s3_client, keys):
        for key in keys:
            s3_client.upload_fileobj(Bucket=self.source_bucket, Key=key, Fileobj=BytesIO(b"test-content"))

    @mock_aws
    def test_s3_copy_prefix_basic(self):
        s3_client = self._create_s3_client()
        self._create_buckets(s3_client)
        self._upload_test_objects(
            s3_client,
            [
                f"{self.source_prefix}file1.txt",
                f"{self.source_prefix}file2.txt",
                f"{self.source_prefix}subdir/file3.txt",
            ],
        )

        dest_objects = s3_client.list_objects_v2(Bucket=self.dest_bucket, Prefix=self.dest_prefix)
        assert "Contents" not in dest_objects

        op = S3CopyPrefixOperator(
            task_id="test_copy_prefix",
            source_bucket_name=self.source_bucket,
            source_bucket_prefix=self.source_prefix,
            dest_bucket_name=self.dest_bucket,
            dest_bucket_prefix=self.dest_prefix,
        )

        op.execute(None)

        dest_objects = s3_client.list_objects_v2(Bucket=self.dest_bucket, Prefix=self.dest_prefix)
        assert len(dest_objects["Contents"]) == 3

        copied_keys = [obj["Key"] for obj in dest_objects["Contents"]]
        assert "backup/logs/file1.txt" in copied_keys
        assert "backup/logs/file2.txt" in copied_keys
        assert "backup/logs/subdir/file3.txt" in copied_keys

    @mock_aws
    def test_s3_copy_prefix_selective_copying(self):
        s3_client = self._create_s3_client()
        self._create_buckets(s3_client)
        self._upload_test_objects(
            s3_client,
            [
                f"{self.source_prefix}file1.txt",
                f"{self.source_prefix}subdir/file2.txt",
                "data/metrics/file3.txt",
                "other/logs/file4.txt",
                "archive/data/file5.txt",
            ],
        )

        op = S3CopyPrefixOperator(
            task_id="test_copy_prefix_selective",
            source_bucket_name=self.source_bucket,
            source_bucket_prefix=self.source_prefix,
            dest_bucket_name=self.dest_bucket,
            dest_bucket_prefix=self.dest_prefix,
        )

        op.execute(None)

        dest_objects = s3_client.list_objects_v2(Bucket=self.dest_bucket, Prefix=self.dest_prefix)
        assert len(dest_objects["Contents"]) == 2

        copied_keys = [obj["Key"] for obj in dest_objects["Contents"]]
        assert "backup/logs/file1.txt" in copied_keys
        assert "backup/logs/subdir/file2.txt" in copied_keys

    @mock_aws
    def test_s3_copy_prefix_s3_urls(self):
        s3_client = self._create_s3_client()
        self._create_buckets(s3_client)
        self._upload_test_objects(
            s3_client, [f"{self.source_prefix}file1.txt", f"{self.source_prefix}file2.txt"]
        )

        op = S3CopyPrefixOperator(
            task_id="test_copy_prefix_urls",
            source_bucket_prefix=self.source_s3_url,
            dest_bucket_prefix=self.dest_s3_url,
        )

        op.execute(None)

        dest_objects = s3_client.list_objects_v2(Bucket=self.dest_bucket, Prefix=self.dest_prefix)
        assert len(dest_objects["Contents"]) == 2

    def test_invalid_combination_bucket_with_s3_url(self):
        op = S3CopyPrefixOperator(
            task_id="test_invalid",
            source_bucket_name=self.source_bucket,
            source_bucket_prefix=f"s3://{self.source_bucket}/{self.source_prefix}",
            dest_bucket_name=self.dest_bucket,
            dest_bucket_prefix=self.dest_prefix,
        )

        with pytest.raises(TypeError, match="should be a relative path"):
            op.execute(None)

    @mock_aws
    def test_s3_copy_prefix_same_bucket(self):
        s3_client = self._create_s3_client()
        s3_client.create_bucket(Bucket=self.source_bucket)
        self._upload_test_objects(s3_client, [f"{self.source_prefix}file1.txt"])

        op = S3CopyPrefixOperator(
            task_id="test_copy_prefix_same_bucket",
            source_bucket_name=self.source_bucket,
            source_bucket_prefix=self.source_prefix,
            dest_bucket_name=self.source_bucket,
            dest_bucket_prefix="archive/logs/",
        )

        op.execute(None)

        all_objects = s3_client.list_objects_v2(Bucket=self.source_bucket)
        keys = [obj["Key"] for obj in all_objects["Contents"]]
        assert f"{self.source_prefix}file1.txt" in keys
        assert "archive/logs/file1.txt" in keys

    @mock_aws
    def test_s3_copy_prefix_empty_result(self):
        s3_client = self._create_s3_client()
        self._create_buckets(s3_client)

        op = S3CopyPrefixOperator(
            task_id="test_copy_prefix_empty",
            source_bucket_name=self.source_bucket,
            source_bucket_prefix=self.source_prefix,
            dest_bucket_name=self.dest_bucket,
            dest_bucket_prefix=self.dest_prefix,
        )

        op.execute(None)

        dest_objects = s3_client.list_objects_v2(Bucket=self.dest_bucket, Prefix=self.dest_prefix)
        assert "Contents" not in dest_objects

    @mock_aws
    def test_continue_on_failure_false(self):
        s3_client = self._create_s3_client()
        self._create_buckets(s3_client)
        self._upload_test_objects(s3_client, [f"{self.source_prefix}file1.txt"])

        op = S3CopyPrefixOperator(
            task_id="test_copy_prefix_fail_fast",
            source_bucket_name=self.source_bucket,
            source_bucket_prefix=self.source_prefix,
            dest_bucket_name=self.dest_bucket,
            dest_bucket_prefix=self.dest_prefix,
            continue_on_failure=False,
        )

        with mock.patch.object(op.hook, "copy_object", side_effect=Exception("Copy failed"), autospec=True):
            with pytest.raises(
                RuntimeError, match=f"Failed to copy {self.source_prefix}file1.txt: Copy failed"
            ):
                op.execute(None)

    @mock_aws
    def test_continue_on_failure_true(self):
        s3_client = self._create_s3_client()
        self._create_buckets(s3_client)
        self._upload_test_objects(
            s3_client, [f"{self.source_prefix}file1.txt", f"{self.source_prefix}file2.txt"]
        )

        op = S3CopyPrefixOperator(
            task_id="test_copy_prefix_continue",
            source_bucket_name=self.source_bucket,
            source_bucket_prefix=self.source_prefix,
            dest_bucket_name=self.dest_bucket,
            dest_bucket_prefix=self.dest_prefix,
            continue_on_failure=True,
        )

        def mock_copy_object(*args, **kwargs):
            if "file1.txt" in kwargs.get("source_bucket_key", ""):
                raise Exception("Copy failed for file1")
            return None

        with mock.patch.object(
            op.hook, "copy_object", side_effect=mock_copy_object, autospec=True
        ) as mock_copy:
            with pytest.raises(RuntimeError, match=r"Failed to copy 1 object\(s\)"):
                op.execute(None)

        attempted_keys = [call.kwargs["source_bucket_key"] for call in mock_copy.call_args_list]
        assert f"{self.source_prefix}file2.txt" in attempted_keys

    @pytest.mark.parametrize(
        "op_kwargs",
        [
            {
                "source_bucket_name": "source-bucket",
                "source_bucket_prefix": "data/logs/",
                "dest_bucket_name": "dest-bucket",
                "dest_bucket_prefix": "backup/logs/",
            },
            {
                "source_bucket_prefix": "s3://source-bucket/data/logs/",
                "dest_bucket_prefix": "s3://dest-bucket/backup/logs/",
            },
        ],
        ids=["bucket_and_prefix", "s3_urls"],
    )
    def test_get_openlineage_facets_on_start(self, op_kwargs):
        from airflow.providers.common.compat.openlineage.facet import Dataset

        op = S3CopyPrefixOperator(task_id="test", **op_kwargs)

        lineage = op.get_openlineage_facets_on_start()
        assert lineage.inputs == [Dataset(namespace="s3://source-bucket", name="data/logs/")]
        assert lineage.outputs == [Dataset(namespace="s3://dest-bucket", name="backup/logs/")]

    def test_template_fields(self):
        operator = S3CopyPrefixOperator(
            task_id="test_copy_prefix",
            source_bucket_name=self.source_bucket,
            source_bucket_prefix=self.source_prefix,
            dest_bucket_name=self.dest_bucket,
            dest_bucket_prefix=self.dest_prefix,
        )
        validate_template_fields(operator)


@mock_aws
class TestS3DeleteObjectsOperator:
    def test_s3_delete_single_object(self):
        bucket = "testbucket"
        key = "path/data.txt"

        conn = boto3.client("s3")
        conn.create_bucket(Bucket=bucket)
        conn.upload_fileobj(Bucket=bucket, Key=key, Fileobj=BytesIO(b"input"))

        # The object should be detected before the DELETE action is taken
        objects_in_dest_bucket = conn.list_objects(Bucket=bucket, Prefix=key)
        assert len(objects_in_dest_bucket["Contents"]) == 1
        assert objects_in_dest_bucket["Contents"][0]["Key"] == key

        op = S3DeleteObjectsOperator(task_id="test_task_s3_delete_single_object", bucket=bucket, keys=key)
        op.execute(None)

        # There should be no object found in the bucket created earlier
        assert "Contents" not in conn.list_objects(Bucket=bucket, Prefix=key)

    def test_s3_delete_multiple_objects(self):
        bucket = "testbucket"
        key_pattern = "path/data"
        n_keys = 3
        keys = [key_pattern + str(i) for i in range(n_keys)]

        conn = boto3.client("s3")
        conn.create_bucket(Bucket=bucket)
        for k in keys:
            conn.upload_fileobj(Bucket=bucket, Key=k, Fileobj=BytesIO(b"input"))

        # The objects should be detected before the DELETE action is taken
        objects_in_dest_bucket = conn.list_objects(Bucket=bucket, Prefix=key_pattern)
        assert len(objects_in_dest_bucket["Contents"]) == n_keys
        assert sorted(x["Key"] for x in objects_in_dest_bucket["Contents"]) == sorted(keys)

        op = S3DeleteObjectsOperator(task_id="test_task_s3_delete_multiple_objects", bucket=bucket, keys=keys)
        op.execute(None)

        # There should be no object found in the bucket created earlier
        assert "Contents" not in conn.list_objects(Bucket=bucket, Prefix=key_pattern)

    @pytest.mark.db_test
    def test_dates_from_template(self, session, testing_dag_bundle):
        """Specifically test for dates passed from templating that could be strings"""
        bucket = "testbucket"
        key_pattern = "path/data"
        n_keys = 3
        keys = [key_pattern + str(i) for i in range(n_keys)]

        conn = boto3.client("s3")
        conn.create_bucket(Bucket=bucket)
        for k in keys:
            conn.upload_fileobj(Bucket=bucket, Key=k, Fileobj=BytesIO(b"input"))

        logical_date = timezone.utcnow()
        dag = DAG("test_dag", start_date=timezone.datetime(2020, 1, 1), schedule=timedelta(days=1))
        # use macros.ds_add since it returns a string, not a date
        op = S3DeleteObjectsOperator(
            task_id="XXXXXXXXXXXXXXXXXXXXXXX",
            bucket=bucket,
            from_datetime="{{ macros.ds_add(ds, -1) }}",
            to_datetime="{{ macros.ds_add(ds, 1) }}",
            dag=dag,
        )
        if hasattr(DagRun, "execution_date"):  # Airflow 2.x.
            dag_run = DagRun(
                dag_id=dag.dag_id,
                execution_date=logical_date,
                run_id="test",
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
            )
        else:
            dag_run = DagRun(
                dag_id=dag.dag_id,
                logical_date=logical_date,
                run_id="test",
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
                run_after=timezone.utcnow(),
            )
        if AIRFLOW_V_3_0_PLUS:
            from airflow.models.dag_version import DagVersion

            sync_dag_to_db(dag)
            dag_version = DagVersion.get_latest_version(dag.dag_id)
            ti = create_task_instance(task=op, run_id="test", dag_version_id=dag_version.id)
        else:
            ti = TaskInstance(task=op)
        ti.dag_run = dag_run
        rendered = render_template_fields(ti, op)
        rendered.execute(None)
        assert "Contents" not in conn.list_objects(Bucket=bucket)

    def test_s3_delete_from_to_datetime(self):
        bucket = "testbucket"
        key_pattern = "path/data"
        n_keys = 3
        keys = [key_pattern + str(i) for i in range(n_keys)]

        conn = boto3.client("s3")
        conn.create_bucket(Bucket=bucket)
        for k in keys:
            conn.upload_fileobj(Bucket=bucket, Key=k, Fileobj=BytesIO(b"input"))

        # The objects should be detected before the DELETE action is taken
        objects_in_dest_bucket = conn.list_objects(Bucket=bucket)
        assert len(objects_in_dest_bucket["Contents"]) == n_keys
        assert sorted(x["Key"] for x in objects_in_dest_bucket["Contents"]) == sorted(keys)

        now = timezone.utcnow()
        from_datetime = now.replace(year=now.year - 1)
        to_datetime = now.replace(year=now.year + 1)

        op = S3DeleteObjectsOperator(
            task_id="test_task_s3_delete_prefix",
            bucket=bucket,
            from_datetime=from_datetime,
            to_datetime=to_datetime,
        )
        op.execute(None)

        # There should be no object found in the bucket created earlier
        assert "Contents" not in conn.list_objects(Bucket=bucket)

    def test_s3_delete_prefix(self):
        bucket = "testbucket"
        key_pattern = "path/data"
        n_keys = 3
        keys = [key_pattern + str(i) for i in range(n_keys)]

        conn = boto3.client("s3")
        conn.create_bucket(Bucket=bucket)
        for k in keys:
            conn.upload_fileobj(Bucket=bucket, Key=k, Fileobj=BytesIO(b"input"))

        # The objects should be detected before the DELETE action is taken
        objects_in_dest_bucket = conn.list_objects(Bucket=bucket, Prefix=key_pattern)
        assert len(objects_in_dest_bucket["Contents"]) == n_keys
        assert sorted(x["Key"] for x in objects_in_dest_bucket["Contents"]) == sorted(keys)

        op = S3DeleteObjectsOperator(task_id="test_task_s3_delete_prefix", bucket=bucket, prefix=key_pattern)
        op.execute(None)

        # There should be no object found in the bucket created earlier
        assert "Contents" not in conn.list_objects(Bucket=bucket, Prefix=key_pattern)

    def test_s3_delete_empty_list(self):
        bucket = "testbucket"
        key_of_test = "path/data.txt"
        keys = []

        conn = boto3.client("s3")
        conn.create_bucket(Bucket=bucket)
        conn.upload_fileobj(Bucket=bucket, Key=key_of_test, Fileobj=BytesIO(b"input"))

        # The object should be detected before the DELETE action is tested
        objects_in_dest_bucket = conn.list_objects(Bucket=bucket, Prefix=key_of_test)
        assert len(objects_in_dest_bucket["Contents"]) == 1
        assert objects_in_dest_bucket["Contents"][0]["Key"] == key_of_test

        op = S3DeleteObjectsOperator(task_id="test_s3_delete_empty_list", bucket=bucket, keys=keys)
        op.execute(None)

        # The object found in the bucket created earlier should still be there
        assert len(objects_in_dest_bucket["Contents"]) == 1
        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == key_of_test

    def test_s3_delete_empty_string(self):
        bucket = "testbucket"
        key_of_test = "path/data.txt"
        keys = ""

        conn = boto3.client("s3")
        conn.create_bucket(Bucket=bucket)
        conn.upload_fileobj(Bucket=bucket, Key=key_of_test, Fileobj=BytesIO(b"input"))

        # The object should be detected before the DELETE action is tested
        objects_in_dest_bucket = conn.list_objects(Bucket=bucket, Prefix=key_of_test)
        assert len(objects_in_dest_bucket["Contents"]) == 1
        assert objects_in_dest_bucket["Contents"][0]["Key"] == key_of_test

        op = S3DeleteObjectsOperator(task_id="test_s3_delete_empty_string", bucket=bucket, keys=keys)
        op.execute(None)

        # The object found in the bucket created earlier should still be there
        assert len(objects_in_dest_bucket["Contents"]) == 1
        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == key_of_test

    @pytest.mark.parametrize(
        ("keys", "prefix", "from_datetime", "to_datetime"),
        [
            pytest.param("path/data.txt", "path/data", None, None, id="single-key-and-prefix"),
            pytest.param(["path/data.txt"], "path/data", None, None, id="multiple-keys-and-prefix"),
            pytest.param(
                ["path/data.txt"],
                "path/data",
                timezone.datetime(1992, 3, 8, 18, 52, 51),
                None,
                id="keys-prefix-and-from_datetime",
            ),
            pytest.param(
                ["path/data.txt"],
                "path/data",
                timezone.datetime(1992, 3, 8, 18, 52, 51),
                timezone.datetime(1993, 3, 8, 18, 52, 51),
                id="keys-prefix-and-from-to_datetime",
            ),
            pytest.param(None, None, None, None, id="all-none"),
        ],
    )
    def test_validate_keys_and_filters_in_constructor(self, keys, prefix, from_datetime, to_datetime):
        with pytest.raises(
            ValueError,
            match=r"Either keys or at least one of prefix, from_datetime, to_datetime should be set.",
        ):
            S3DeleteObjectsOperator(
                task_id="test_validate_keys_and_prefix_in_constructor",
                bucket="foo-bar-bucket",
                keys=keys,
                prefix=prefix,
                from_datetime=from_datetime,
                to_datetime=to_datetime,
            )

    @pytest.mark.parametrize(
        ("keys", "prefix", "from_datetime", "to_datetime"),
        [
            pytest.param("path/data.txt", "path/data", None, None, id="single-key-and-prefix"),
            pytest.param(["path/data.txt"], "path/data", None, None, id="multiple-keys-and-prefix"),
            pytest.param(
                ["path/data.txt"],
                "path/data",
                timezone.datetime(1992, 3, 8, 18, 52, 51),
                None,
                id="keys-prefix-and-from_datetime",
            ),
            pytest.param(
                ["path/data.txt"],
                "path/data",
                timezone.datetime(1992, 3, 8, 18, 52, 51),
                timezone.datetime(1993, 3, 8, 18, 52, 51),
                id="keys-prefix-and-from-to_datetime",
            ),
            pytest.param(None, None, None, None, id="all-none"),
        ],
    )
    def test_validate_keys_and_prefix_in_execute(self, keys, prefix, from_datetime, to_datetime):
        bucket = "testbucket"
        key_of_test = "path/data.txt"

        conn = boto3.client("s3")
        conn.create_bucket(Bucket=bucket)
        conn.upload_fileobj(Bucket=bucket, Key=key_of_test, Fileobj=BytesIO(b"input"))

        # Set valid values for constructor, and change them later for emulate rendering template
        op = S3DeleteObjectsOperator(
            task_id="test_validate_keys_and_prefix_in_execute",
            bucket=bucket,
            keys="keys-exists",
            prefix=None,
        )
        op.keys = keys
        op.prefix = prefix
        op.from_datetime = from_datetime
        op.to_datetime = to_datetime

        # The object should be detected before the DELETE action is tested
        objects_in_dest_bucket = conn.list_objects(Bucket=bucket, Prefix=key_of_test)
        assert len(objects_in_dest_bucket["Contents"]) == 1
        assert objects_in_dest_bucket["Contents"][0]["Key"] == key_of_test

        with pytest.raises(
            AirflowException,
            match=r"Either keys or at least one of prefix, from_datetime, to_datetime should be set.",
        ):
            op.execute(None)

        # The object found in the bucket created earlier should still be there
        assert len(objects_in_dest_bucket["Contents"]) == 1
        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == key_of_test

    @pytest.mark.parametrize("keys", ("path/data.txt", ["path/data.txt"]))
    def test_get_openlineage_facets_on_complete_single_object(self, keys):
        bucket = "testbucket"
        expected_input = Dataset(
            namespace=f"s3://{bucket}",
            name="path/data.txt",
            facets={
                "lifecycleStateChange": LifecycleStateChangeDatasetFacet(
                    lifecycleStateChange=LifecycleStateChange.DROP.value,
                    previousIdentifier=PreviousIdentifier(
                        namespace=f"s3://{bucket}",
                        name="path/data.txt",
                    ),
                )
            },
        )

        op = S3DeleteObjectsOperator(task_id="test_task_s3_delete_single_object", bucket=bucket, keys=keys)
        op.hook = mock.MagicMock(spec=S3Hook)
        op.execute(None)

        lineage = op.get_openlineage_facets_on_complete(None)
        assert len(lineage.inputs) == 1
        assert lineage.inputs[0] == expected_input

    def test_get_openlineage_facets_on_complete_multiple_objects(self):
        bucket = "testbucket"
        keys = ["path/data1.txt", "path/data2.txt"]
        expected_inputs = [
            Dataset(
                namespace=f"s3://{bucket}",
                name="path/data1.txt",
                facets={
                    "lifecycleStateChange": LifecycleStateChangeDatasetFacet(
                        lifecycleStateChange=LifecycleStateChange.DROP.value,
                        previousIdentifier=PreviousIdentifier(
                            namespace=f"s3://{bucket}",
                            name="path/data1.txt",
                        ),
                    )
                },
            ),
            Dataset(
                namespace=f"s3://{bucket}",
                name="path/data2.txt",
                facets={
                    "lifecycleStateChange": LifecycleStateChangeDatasetFacet(
                        lifecycleStateChange=LifecycleStateChange.DROP.value,
                        previousIdentifier=PreviousIdentifier(
                            namespace=f"s3://{bucket}",
                            name="path/data2.txt",
                        ),
                    )
                },
            ),
        ]

        op = S3DeleteObjectsOperator(task_id="test_task_s3_delete_single_object", bucket=bucket, keys=keys)
        op.hook = mock.MagicMock(spec=S3Hook)
        op.execute(None)

        lineage = op.get_openlineage_facets_on_complete(None)
        assert len(lineage.inputs) == 2
        assert lineage.inputs == expected_inputs

    @pytest.mark.parametrize("keys", ("", []))
    @mock.patch("airflow.providers.amazon.aws.operators.s3.S3Hook", autospec=True)
    def test_get_openlineage_facets_on_complete_no_objects(self, mock_hook, keys):
        op = S3DeleteObjectsOperator(
            task_id="test_task_s3_delete_single_object", bucket="testbucket", keys=keys
        )
        op.execute(None)

        lineage = op.get_openlineage_facets_on_complete(None)
        assert lineage == OperatorLineage()

    def test_template_fields(self):
        operator = S3DeleteObjectsOperator(
            task_id="test_task_s3_delete_single_object", bucket="test-bucket", keys="test/file.csv"
        )
        validate_template_fields(operator)


class TestS3CreateObjectOperator:
    @mock.patch.object(S3Hook, "load_string", autospec=True)
    def test_execute_if_data_is_string(self, mock_load_string):
        data = "data"
        operator = S3CreateObjectOperator(
            task_id="test-s3-operator",
            s3_bucket=BUCKET_NAME,
            s3_key=S3_KEY,
            data=data,
        )
        operator.execute(None)

        mock_load_string.assert_called_once_with(
            ANY, data, S3_KEY, BUCKET_NAME, False, False, None, None, None
        )

    @mock.patch.object(S3Hook, "load_bytes", autospec=True)
    def test_execute_if_data_is_bytes(self, mock_load_bytes):
        data = b"data"
        operator = S3CreateObjectOperator(
            task_id="test-s3-create-object-operator",
            s3_bucket=BUCKET_NAME,
            s3_key=S3_KEY,
            data=data,
        )
        operator.execute(None)

        mock_load_bytes.assert_called_once_with(ANY, data, S3_KEY, BUCKET_NAME, False, False, None)

    @mock.patch.object(S3Hook, "load_string", autospec=True)
    def test_execute_if_s3_bucket_not_provided(self, mock_load_string):
        data = "data"
        operator = S3CreateObjectOperator(
            task_id="test-s3-create-object-operator",
            s3_key=f"s3://{BUCKET_NAME}/{S3_KEY}",
            data=data,
        )
        operator.execute(None)

        mock_load_string.assert_called_once_with(
            ANY, data, S3_KEY, BUCKET_NAME, False, False, None, None, None
        )

    @mock_aws
    @pytest.mark.parametrize(
        ("data", "extra_args"),
        [
            pytest.param("<h1>report</h1>", {"ContentType": "text/html"}, id="content-type-string"),
            pytest.param(b'{"status": "ok"}', {"ContentType": "application/json"}, id="content-type-bytes"),
            pytest.param("report", {"CacheControl": "max-age=3600"}, id="cache-control"),
            pytest.param("report", {"Metadata": {"team": "data"}}, id="metadata"),
        ],
    )
    def test_execute_with_extra_args(self, data, extra_args):
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=BUCKET_NAME)
        operator = S3CreateObjectOperator(
            task_id="test-s3-create-object-operator",
            s3_bucket=BUCKET_NAME,
            s3_key=S3_KEY,
            data=data,
            extra_args=extra_args,
        )
        operator.execute(None)

        head = conn.head_object(Bucket=BUCKET_NAME, Key=S3_KEY)
        assert {key: head[key] for key in extra_args} == extra_args

    @mock_aws
    def test_execute_with_templated_extra_args(self):
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=BUCKET_NAME)
        operator = S3CreateObjectOperator(
            task_id="test-s3-create-object-operator",
            s3_bucket=BUCKET_NAME,
            s3_key=S3_KEY,
            data="report",
            extra_args={"Metadata": {"run_id": "{{ run_id }}"}},
        )
        operator.render_template_fields({"run_id": "manual__2026-01-01"})
        operator.execute(None)

        assert conn.head_object(Bucket=BUCKET_NAME, Key=S3_KEY)["Metadata"] == {
            "run_id": "manual__2026-01-01"
        }

    @pytest.mark.parametrize(("bucket", "key"), (("bucket", "file.txt"), (None, "s3://bucket/file.txt")))
    def test_get_openlineage_facets_on_start(self, bucket, key):
        expected_output = Dataset(
            namespace="s3://bucket",
            name="file.txt",
        )

        op = S3CreateObjectOperator(task_id="test", s3_bucket=bucket, s3_key=key, data="test")

        lineage = op.get_openlineage_facets_on_start()
        assert len(lineage.inputs) == 0
        assert len(lineage.outputs) == 1
        assert lineage.outputs[0] == expected_output

    def test_template_fields(self):
        operator = S3CreateObjectOperator(task_id="test", s3_bucket="bucket", s3_key="key", data="test")
        validate_template_fields(operator)


class TestS3ReadObjectOperator:
    def setup_method(self):
        self.operator = S3ReadObjectOperator(
            task_id="test-s3-read-object",
            s3_bucket=BUCKET_NAME,
            s3_key=S3_KEY,
        )

    @mock_aws
    def test_execute_reads_object(self):
        conn = boto3.client("s3", region_name="us-east-1")
        conn.create_bucket(Bucket=BUCKET_NAME)
        conn.put_object(Bucket=BUCKET_NAME, Key=S3_KEY, Body=b"hello world from s3")

        result = self.operator.execute({})
        assert result == "hello world from s3"

    @mock_aws
    def test_execute_with_s3_url(self):
        conn = boto3.client("s3", region_name="us-east-1")
        conn.create_bucket(Bucket=BUCKET_NAME)
        conn.put_object(Bucket=BUCKET_NAME, Key=S3_KEY, Body=b"url-content")

        op = S3ReadObjectOperator(
            task_id="test-s3-url",
            s3_key=f"s3://{BUCKET_NAME}/{S3_KEY}",
        )
        result = op.execute({})
        assert result == "url-content"

    @mock_aws
    def test_execute_empty_object(self):
        conn = boto3.client("s3", region_name="us-east-1")
        conn.create_bucket(Bucket=BUCKET_NAME)
        conn.put_object(Bucket=BUCKET_NAME, Key=S3_KEY, Body=b"")

        result = self.operator.execute({})
        assert result == ""

    @pytest.mark.parametrize(("bucket", "key"), (("bucket", "file.txt"), (None, "s3://bucket/file.txt")))
    def test_get_openlineage_facets_on_start(self, bucket, key):
        expected_input = Dataset(
            namespace="s3://bucket",
            name="file.txt",
        )
        op = S3ReadObjectOperator(task_id="test", s3_bucket=bucket, s3_key=key)
        lineage = op.get_openlineage_facets_on_start()
        assert len(lineage.outputs) == 0
        assert len(lineage.inputs) == 1
        assert lineage.inputs[0] == expected_input

    def test_template_fields(self):
        validate_template_fields(self.operator)
