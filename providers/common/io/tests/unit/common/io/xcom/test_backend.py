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

import gzip
import io
import json
import uuid
from types import SimpleNamespace
from unittest.mock import patch

import fsspec.compression
import pytest

import airflow.models.xcom
from airflow.providers.common.io.xcom import backend as xcom_backend
from airflow.providers.common.io.xcom.backend import XComObjectStorageBackend
from airflow.providers.standard.operators.empty import EmptyOperator

from tests_common.test_utils import db
from tests_common.test_utils.compat import timezone
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_4_PLUS,
    AIRFLOW_V_3_5_PLUS,
    XCOM_RETURN_KEY,
)

pytestmark = [pytest.mark.db_test]

if AIRFLOW_V_3_1_PLUS:
    from airflow.models.xcom import XComModel
if AIRFLOW_V_3_4_PLUS:
    from airflow.sdk.bases.xcom import XComCoordinate
if AIRFLOW_V_3_5_PLUS:
    from airflow.sdk.execution_time.comms import XComSequenceSliceResult
if AIRFLOW_V_3_0_PLUS:
    from airflow.models.xcom import XComModel
    from airflow.sdk import ObjectStoragePath
    from airflow.sdk.execution_time.comms import XComResult
    from airflow.sdk.execution_time.xcom import resolve_xcom_backend
else:
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]
    from airflow.models.xcom import BaseXCom, resolve_xcom_backend  # type: ignore[no-redef]


@pytest.fixture(autouse=True)
def reset_db():
    """Reset XCom entries."""
    db.clear_db_runs()
    db.clear_db_xcom()
    yield
    db.clear_db_runs()
    db.clear_db_xcom()


@pytest.fixture(autouse=True)
def reset_cache():
    from airflow.providers.common.io.xcom import backend

    backend._get_base_path.cache_clear()
    backend._get_compression.cache_clear()
    backend._get_threshold.cache_clear()
    yield
    backend._get_base_path.cache_clear()
    backend._get_compression.cache_clear()
    backend._get_threshold.cache_clear()


@pytest.fixture
def task_instance(create_task_instance_of_operator, session):
    return create_task_instance_of_operator(
        EmptyOperator,
        dag_id="test-dag-id",
        task_id="test-task-id",
        logical_date=timezone.datetime(2021, 12, 3, 4, 56),
        session=session,
    )


class TestXComObjectStorageBackend:
    @pytest.fixture(autouse=True)
    def setup_test_cases(self, tmp_path):
        xcom_path = tmp_path / "xcom"
        xcom_path.mkdir()
        self.path = f"file://{xcom_path.as_posix()}"
        configuration = {
            ("core", "xcom_backend"): "airflow.providers.common.io.xcom.backend.XComObjectStorageBackend",
            ("common.io", "xcom_objectstorage_path"): self.path,
            ("common.io", "xcom_objectstorage_threshold"): "50",
        }
        with conf_vars(configuration):
            yield

    def test_value_db(self, task_instance, mock_supervisor_comms, session):
        session.add(task_instance)
        session.commit()
        XCom = resolve_xcom_backend()
        airflow.models.xcom.XCom = XCom

        XCom.set(
            key=XCOM_RETURN_KEY,
            value={"key": "value"},
            dag_id=task_instance.dag_id,
            task_id=task_instance.task_id,
            run_id=task_instance.run_id,
        )

        if AIRFLOW_V_3_0_PLUS:
            # When using XComObjectStorageBackend, the value is stored in the db is serialized with json dumps
            # so we need to mimic that same behavior below.
            mock_supervisor_comms.send.return_value = XComResult(key="return_value", value={"key": "value"})

        value = XCom.get_value(
            key=XCOM_RETURN_KEY,
            ti_key=task_instance.key,
        )
        assert value == {"key": "value"}

    def test_value_storage(self, task_instance, mock_supervisor_comms, session):
        session.add(task_instance)
        session.commit()
        XCom = resolve_xcom_backend()
        airflow.models.xcom.XCom = XCom

        XCom.set(
            key=XCOM_RETURN_KEY,
            value={"key": "bigvaluebigvaluebigvalue" * 100},
            dag_id=task_instance.dag_id,
            task_id=task_instance.task_id,
            run_id=task_instance.run_id,
        )

        if AIRFLOW_V_3_0_PLUS:
            XComModel.set(
                key=XCOM_RETURN_KEY,
                value=self.path,
                dag_id=task_instance.dag_id,
                task_id=task_instance.task_id,
                run_id=task_instance.run_id,
            )
            if AIRFLOW_V_3_4_PLUS:
                xcom_read = XComModel.get_many(
                    key=XCOM_RETURN_KEY,
                    dag_ids=task_instance.dag_id,
                    task_ids=task_instance.task_id,
                    run_id=task_instance.run_id,
                )
                entity = xcom_read.column_descriptions[0]["entity"]
                res = session.execute(xcom_read.with_only_columns(entity.value)).first()
            elif AIRFLOW_V_3_1_PLUS:
                res = session.execute(
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                    ).with_only_columns(XComModel.value)
                ).first()
            else:
                res = (
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                        session=session,
                    )
                    .with_entities(XComModel.value)
                    .first()
                )
            data = XComModel.deserialize_value(res)
        else:
            res = (
                XCom.get_many(
                    key=XCOM_RETURN_KEY,
                    dag_ids=task_instance.dag_id,
                    task_ids=task_instance.task_id,
                    run_id=task_instance.run_id,
                    session=session,
                )
                .with_entities(BaseXCom.value)
                .first()
            )
            data = BaseXCom.deserialize_value(res)

        p = XComObjectStorageBackend._get_full_path(data)
        assert p.exists() is True

        if AIRFLOW_V_3_0_PLUS:
            mock_supervisor_comms.send.return_value = XComResult(
                key=XCOM_RETURN_KEY, value={"key": "bigvaluebigvaluebigvalue" * 100}
            )

        value = XCom.get_value(
            key=XCOM_RETURN_KEY,
            ti_key=task_instance.key,
        )
        assert value == {"key": "bigvaluebigvaluebigvalue" * 100}

        if AIRFLOW_V_3_0_PLUS:
            if AIRFLOW_V_3_4_PLUS:
                xcom_read = XComModel.get_many(
                    key=XCOM_RETURN_KEY,
                    dag_ids=task_instance.dag_id,
                    task_ids=task_instance.task_id,
                    run_id=task_instance.run_id,
                )
                entity = xcom_read.column_descriptions[0]["entity"]
                value = session.execute(xcom_read.with_only_columns(entity.value)).first()
            elif AIRFLOW_V_3_1_PLUS:
                value = session.execute(
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                    ).with_only_columns(XComModel.value)
                ).first()
            else:
                value = (
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                        session=session,
                    )
                    .with_entities(XComModel.value)
                    .first()
                )
            assert str(p) == XComModel.deserialize_value(value)
        else:
            qry = XCom.get_many(
                key=XCOM_RETURN_KEY,
                dag_ids=task_instance.dag_id,
                task_ids=task_instance.task_id,
                run_id=task_instance.run_id,
                session=session,
            )
            assert str(p) == qry.first().value

    def test_clear(self, task_instance, session, mock_supervisor_comms):
        session.add(task_instance)
        session.commit()
        XCom = resolve_xcom_backend()
        airflow.models.xcom.XCom = XCom

        XCom.set(
            key=XCOM_RETURN_KEY,
            value={"key": "superlargevalue" * 100},
            dag_id=task_instance.dag_id,
            task_id=task_instance.task_id,
            run_id=task_instance.run_id,
        )

        if AIRFLOW_V_3_0_PLUS:
            if hasattr(mock_supervisor_comms, "send_request"):
                # Back-compat of task-sdk. Only affects us when we manually create these objects in tests.
                last_call = mock_supervisor_comms.send_request.call_args_list[-1]
            else:
                last_call = mock_supervisor_comms.send.call_args_list[-1]
            path = (last_call.kwargs.get("msg") or last_call.args[0]).value
            XComModel.set(
                key=XCOM_RETURN_KEY,
                value=path,
                dag_id=task_instance.dag_id,
                task_id=task_instance.task_id,
                run_id=task_instance.run_id,
            )
            if AIRFLOW_V_3_4_PLUS:
                xcom_read = XComModel.get_many(
                    key=XCOM_RETURN_KEY,
                    dag_ids=task_instance.dag_id,
                    task_ids=task_instance.task_id,
                    run_id=task_instance.run_id,
                )
                entity = xcom_read.column_descriptions[0]["entity"]
                res = session.execute(xcom_read.with_only_columns(entity.value)).first()
            elif AIRFLOW_V_3_1_PLUS:
                res = session.execute(
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                    ).with_only_columns(XComModel.value)
                ).first()
            else:
                res = (
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                        session=session,
                    )
                    .with_entities(XComModel.value)
                    .first()
                )
            data = XComModel.deserialize_value(res)
        else:
            res = (
                XCom.get_many(
                    key=XCOM_RETURN_KEY,
                    dag_ids=task_instance.dag_id,
                    task_ids=task_instance.task_id,
                    run_id=task_instance.run_id,
                    session=session,
                )
                .with_entities(BaseXCom.value)
                .first()
            )
            data = BaseXCom.deserialize_value(res)
        p = XComObjectStorageBackend._get_full_path(data)
        assert p.exists() is True

        if AIRFLOW_V_3_0_PLUS:
            mock_supervisor_comms.send.return_value = XComResult(
                key=XCOM_RETURN_KEY, value={"key": "superlargevalue" * 100}
            )
        value = XCom.get_value(
            key=XCOM_RETURN_KEY,
            ti_key=task_instance.key,
        )
        assert value

        if AIRFLOW_V_3_0_PLUS:
            mock_supervisor_comms.send.return_value = XComResult(key=XCOM_RETURN_KEY, value=path)
            XCom.delete(
                dag_id=task_instance.dag_id,
                task_id=task_instance.task_id,
                run_id=task_instance.run_id,
                key=XCOM_RETURN_KEY,
                map_index=task_instance.map_index,
            )
            XComModel.clear(
                dag_id=task_instance.dag_id,
                task_id=task_instance.task_id,
                run_id=task_instance.run_id,
                map_index=task_instance.map_index,
            )
            if AIRFLOW_V_3_4_PLUS:
                xcom_read = XComModel.get_many(
                    key=XCOM_RETURN_KEY,
                    dag_ids=task_instance.dag_id,
                    task_ids=task_instance.task_id,
                    run_id=task_instance.run_id,
                )
                entity = xcom_read.column_descriptions[0]["entity"]
                value = session.execute(xcom_read.with_only_columns(entity.value)).first()
            elif AIRFLOW_V_3_1_PLUS:
                value = session.execute(
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                    ).with_only_columns(XComModel.value)
                ).first()
            else:
                value = (
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                        session=session,
                    )
                    .with_entities(XComModel.value)
                    .first()
                )
        else:
            XCom.clear(
                dag_id=task_instance.dag_id,
                task_id=task_instance.task_id,
                run_id=task_instance.run_id,
                session=session,
            )
            value = XCom.get_value(
                key=XCOM_RETURN_KEY,
                ti_key=task_instance.key,
                session=session,
            )

        assert p.exists() is False
        assert not value

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="store_value is called from Airflow 3.4")
    @conf_vars({("common.io", "xcom_objectstorage_compression"): ""})
    @pytest.mark.parametrize("key", ["a/key", "k" * 300, ".", "report.gz", "data.zip"])
    @pytest.mark.parametrize("ti_id", [uuid.uuid4(), None], ids=["own-push", "another-tasks-xcom"])
    def test_store_value_writes_a_path_for_the_task_instance_or_for_the_write(self, ti_id, key):
        value = {"key": "bigvaluebigvaluebigvalue" * 100}
        coordinate = XComCoordinate("dag", "run", "task", ti_id)

        stored = XComObjectStorageBackend.store_value(coordinate, key, value)
        again = XComObjectStorageBackend.store_value(coordinate, key, value)

        assert stored.startswith(f"{self.path}/dag/run/task/{'ti' if ti_id else 'write'}-")
        assert (stored == again) == (ti_id is not None)
        assert XComObjectStorageBackend.load_value(stored) == value

    @pytest.mark.parametrize("compression", [None, "gzip"])
    def test_write_large_value_closes_the_underlying_file(self, compression, monkeypatch):
        class RecordingFile(io.BytesIO):
            written = b""

            def close(self):
                self.written = self.getvalue()
                super().close()

        opened = []

        def open_like_fsspec(self, mode="rb", compression=None, **kwargs):
            # fsspec wraps the file for compression and leaves the wrapped file open when it closes.
            raw = RecordingFile()
            opened.append(raw)
            return fsspec.compression.compr[compression](raw, mode=mode[0]) if compression else raw

        monkeypatch.setattr(ObjectStoragePath, "open", open_like_fsspec)
        value = {"key": "bigvaluebigvaluebigvalue" * 100}

        with conf_vars({("common.io", "xcom_objectstorage_compression"): compression or ""}):
            base = xcom_backend._get_base_path()
            XComObjectStorageBackend._write_large_value(value, lambda suffix: base / f"key.json{suffix}")

        (raw,) = opened
        assert raw.closed
        written = gzip.decompress(raw.written) if compression else raw.written
        assert json.loads(written) == value

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="store_value is called from Airflow 3.4")
    @conf_vars({("common.io", "xcom_objectstorage_compression"): ""})
    def test_store_value_keeps_a_small_value_in_the_database(self, tmp_path):
        coordinate = XComCoordinate("dag", "run", "task", uuid.uuid4())

        stored = XComObjectStorageBackend.store_value(coordinate, "key", "small")

        assert stored == "small"
        assert XComObjectStorageBackend.load_value(stored) == "small"
        assert not list((tmp_path / "xcom").iterdir())

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="store_value is called from Airflow 3.4")
    @conf_vars({("common.io", "xcom_objectstorage_compression"): "gzip"})
    def test_store_value_appends_the_compression_suffix(self):
        value = {"key": "bigvaluebigvaluebigvalue" * 100}
        coordinate = XComCoordinate("dag", "run", "task", uuid.uuid4())

        stored = XComObjectStorageBackend.store_value(coordinate, "key", value)

        assert stored.endswith("/key.json.gz")
        assert XComObjectStorageBackend.load_value(stored) == value

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="store_value is called from Airflow 3.4")
    @conf_vars({("common.io", "xcom_objectstorage_compression"): ""})
    def test_store_value_shortens_the_path_to_fit_the_key_limit(self, monkeypatch):
        value = {"key": "bigvaluebigvaluebigvalue" * 100}
        base = str(xcom_backend._get_base_path())
        monkeypatch.setattr(xcom_backend, "_MAX_PATH_LENGTH", len(base.encode()) + 1 + 200)
        coordinate = XComCoordinate("d" * 250, "r" * 250, "t" * 250, uuid.uuid4())

        stored = XComObjectStorageBackend.store_value(coordinate, "key", value)

        assert len(stored.removeprefix(f"{base}/").encode()) <= 200
        assert stored.endswith(f"/ti-{coordinate.ti_id}/key.json")
        assert XComObjectStorageBackend.load_value(stored) == value

    @conf_vars({("common.io", "xcom_objectstorage_compression"): "gzip"})
    def test_compression(self, task_instance, session, mock_supervisor_comms):
        session.add(task_instance)
        session.commit()

        XCom = resolve_xcom_backend()
        airflow.models.xcom.XCom = XCom

        XCom.set(
            key=XCOM_RETURN_KEY,
            value={"key": "superlargevalue" * 100},
            dag_id=task_instance.dag_id,
            task_id=task_instance.task_id,
            run_id=task_instance.run_id,
        )

        if AIRFLOW_V_3_0_PLUS:
            XComModel.set(
                key=XCOM_RETURN_KEY,
                value=self.path + ".gz",
                dag_id=task_instance.dag_id,
                task_id=task_instance.task_id,
                run_id=task_instance.run_id,
            )
            if AIRFLOW_V_3_4_PLUS:
                xcom_read = XComModel.get_many(
                    key=XCOM_RETURN_KEY,
                    dag_ids=task_instance.dag_id,
                    task_ids=task_instance.task_id,
                    run_id=task_instance.run_id,
                )
                entity = xcom_read.column_descriptions[0]["entity"]
                res = session.execute(xcom_read.with_only_columns(entity.value)).first()
            elif AIRFLOW_V_3_1_PLUS:
                res = session.execute(
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                    ).with_only_columns(XComModel.value)
                ).first()
            else:
                res = (
                    XComModel.get_many(
                        key=XCOM_RETURN_KEY,
                        dag_ids=task_instance.dag_id,
                        task_ids=task_instance.task_id,
                        run_id=task_instance.run_id,
                        session=session,
                    )
                    .with_entities(XComModel.value)
                    .first()
                )
            data = XComModel.deserialize_value(res)
        else:
            res = (
                XCom.get_many(
                    key=XCOM_RETURN_KEY,
                    dag_ids=task_instance.dag_id,
                    task_ids=task_instance.task_id,
                    run_id=task_instance.run_id,
                    session=session,
                )
                .with_entities(BaseXCom.value)
                .first()
            )
            data = BaseXCom.deserialize_value(res)

        assert data.endswith(".gz")

        if AIRFLOW_V_3_0_PLUS:
            mock_supervisor_comms.send.return_value = XComResult(
                key=XCOM_RETURN_KEY, value={"key": "superlargevalue" * 100}
            )

        value = XCom.get_value(
            key=XCOM_RETURN_KEY,
            ti_key=task_instance.key,
        )

        assert value == {"key": "superlargevalue" * 100}

    @pytest.mark.parametrize(
        ("value", "expected_value"),
        [
            pytest.param(
                "file://airflow/xcoms/non_existing_file.json",
                "file://airflow/xcoms/non_existing_file.json",
                id="str",
            ),
            pytest.param(1, 1, id="int"),
            pytest.param(1.0, 1.0, id="float"),
            pytest.param("string", "string", id="str"),
            pytest.param(True, True, id="bool"),
            pytest.param({"key": "value"}, {"key": "value"}, id="dict"),
            pytest.param({"key": {"key": "value"}}, {"key": {"key": "value"}}, id="nested_dict"),
            pytest.param([1, 2, 3], [1, 2, 3], id="list"),
            pytest.param((1, 2, 3), (1, 2, 3), id="tuple"),
            pytest.param(None, None, id="none"),
        ],
    )
    def test_serialization_deserialization_basic(self, value, expected_value):
        def conditional_side_effect(data) -> ObjectStoragePath:
            if isinstance(data, str) and data.startswith("file://"):
                return ObjectStoragePath(data)
            return original_get_full_path(data)

        original_get_full_path = XComObjectStorageBackend._get_full_path

        with patch.object(
            XComObjectStorageBackend, "_get_full_path", side_effect=conditional_side_effect, autospec=True
        ):
            XCom = resolve_xcom_backend()
            airflow.models.xcom.XCom = XCom

            serialized_data = XCom.serialize_value(value)
            mock_xcom_ser = SimpleNamespace(value=serialized_data)
            deserialized_data = XCom.deserialize_value(mock_xcom_ser)

            assert deserialized_data == expected_value

    def test_get_full_path_rejects_a_path_resolving_outside_the_base_path(self):
        with pytest.raises(ValueError, match="Invalid key"):
            XComObjectStorageBackend._get_full_path(f"{self.path}/../outside.json")

    def test_serialize_value_refuses_a_path_with_a_dot_dot_segment(self, tmp_path):
        value = {"key": "bigvaluebigvaluebigvalue" * 100}

        with pytest.raises(ValueError, match="the path has a '..' segment"):
            XComObjectStorageBackend.serialize_value(value, dag_id="dag", run_id="..", task_id="task")

        assert not list((tmp_path / "xcom").iterdir())

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="store_value is called from Airflow 3.4")
    def test_store_value_refuses_a_path_with_a_dot_dot_segment(self, tmp_path):
        value = {"key": "bigvaluebigvaluebigvalue" * 100}
        coordinate = XComCoordinate("dag", "..", "task", uuid.uuid4())

        with pytest.raises(ValueError, match="the path has a '..' segment"):
            XComObjectStorageBackend.store_value(coordinate, "key", value)

        assert not list((tmp_path / "xcom").iterdir())

    @pytest.mark.parametrize("path", ["", "relative/xcom", "/abs/xcom"])
    def test_serialize_value_rejects_a_path_without_a_scheme(self, path):
        with conf_vars(
            {
                ("common.io", "xcom_objectstorage_path"): path,
                ("common.io", "xcom_objectstorage_threshold"): "0",
            }
        ):
            with pytest.raises(ValueError, match="xcom_objectstorage_path must be a URL with a scheme"):
                XComObjectStorageBackend.serialize_value("value")

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="store_value is called from Airflow 3.4")
    @pytest.mark.parametrize("path", ["", "relative/xcom", "/abs/xcom"])
    def test_store_value_rejects_a_path_without_a_scheme(self, path):
        coordinate = XComCoordinate("dag", "run", "task", uuid.uuid4())
        with conf_vars(
            {
                ("common.io", "xcom_objectstorage_path"): path,
                ("common.io", "xcom_objectstorage_threshold"): "0",
            }
        ):
            with pytest.raises(ValueError, match="xcom_objectstorage_path must be a URL with a scheme"):
                XComObjectStorageBackend.store_value(coordinate, "key", "value")

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="store_value is called from Airflow 3.4")
    def test_store_value_without_a_path_keeps_values_in_the_database_when_nothing_is_offloaded(self):
        coordinate = XComCoordinate("dag", "run", "task", uuid.uuid4())
        with conf_vars(
            {
                ("common.io", "xcom_objectstorage_path"): "",
                ("common.io", "xcom_objectstorage_threshold"): "-1",
            }
        ):
            stored = XComObjectStorageBackend.store_value(coordinate, "key", "value")

            assert XComObjectStorageBackend.load_value(stored) == "value"

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Looking up the path requires Airflow 3")
    def test_get_path_returns_where_a_large_value_is_stored(self, mock_supervisor_comms):
        stored = f"{self.path}/test-dag-id/test-run/test-task-id/value.json"
        mock_supervisor_comms.send.return_value = XComResult(key=XCOM_RETURN_KEY, value=stored)

        path = XComObjectStorageBackend.get_path(
            key=XCOM_RETURN_KEY, dag_id="test-dag-id", task_id="test-task-id", run_id="test-run"
        )

        assert path == ObjectStoragePath(stored)
        request = mock_supervisor_comms.send.call_args.args[0]
        assert (request.dag_id, request.task_id, request.run_id, request.map_index) == (
            "test-dag-id",
            "test-task-id",
            "test-run",
            None,
        )

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Looking up the path requires Airflow 3")
    @pytest.mark.parametrize(
        "stored",
        [
            pytest.param({"key": "value"}, id="stored in the database"),
            pytest.param(None, id="no such XCom"),
        ],
    )
    def test_get_path_is_none_without_a_file(self, mock_supervisor_comms, stored):
        mock_supervisor_comms.send.return_value = XComResult(key=XCOM_RETURN_KEY, value=stored)

        path = XComObjectStorageBackend.get_path(
            key=XCOM_RETURN_KEY, dag_id="test-dag-id", task_id="test-task-id", run_id="test-run"
        )

        assert path is None

    @pytest.mark.skipif(not AIRFLOW_V_3_5_PLUS, reason="A mapped task's XComs are read as a list from 3.5")
    def test_get_path_asks_for_the_map_index_of_a_mapped_task(self, mock_supervisor_comms):
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(
            root=[
                f"{self.path}/test-dag-id/test-run/test-task-id/0.json",
                {"small": True},
            ]
        )

        with pytest.raises(ValueError, match="pass the map_index"):
            XComObjectStorageBackend.get_path(
                key=XCOM_RETURN_KEY, dag_id="test-dag-id", task_id="test-task-id", run_id="test-run"
            )

    @pytest.mark.skipif(not AIRFLOW_V_3_5_PLUS, reason="A mapped task's XComs are read as a list from 3.5")
    def test_get_path_is_none_for_a_mapped_task_with_every_value_in_the_database(self, mock_supervisor_comms):
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=[{"small": True}, [1, 2]])

        path = XComObjectStorageBackend.get_path(
            key=XCOM_RETURN_KEY, dag_id="test-dag-id", task_id="test-task-id", run_id="test-run"
        )

        assert path is None

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Looking up the path requires Airflow 3")
    def test_get_path_refuses_another_backend(self, mock_supervisor_comms):
        with conf_vars({("core", "xcom_backend"): "airflow.sdk.bases.xcom.BaseXCom"}):
            with pytest.raises(TypeError, match="does not store values in object storage"):
                XComObjectStorageBackend.get_path(
                    key=XCOM_RETURN_KEY, dag_id="test-dag-id", task_id="test-task-id", run_id="test-run"
                )

        mock_supervisor_comms.send.assert_not_called()
