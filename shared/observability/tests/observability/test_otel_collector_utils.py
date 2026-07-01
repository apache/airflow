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

import pytest

from tests_common.test_utils.otel.collector_utils import process_collector_metrics


class TestCollectorUtilsUnit:
    @pytest.mark.parametrize(
        ("collector_metrics", "expected_dict"),
        [
            pytest.param(
                'airflow_ti_successes_total{dag_id="dag_a",job="run-1"} 2\n'
                'airflow_ti_successes_total{dag_id="dag_b",job="run-1"} 1\n',
                {"airflow_ti_successes_total": [2.0, 1.0]},
                id="one_value_per_series",
            ),
            pytest.param(
                'airflow_ti_successes_total{dag_id="dag_a",job="run-1"} 2\n'
                'airflow_ti_successes_total{dag_id="dag_a",job="run-0"} 5\n',
                {"airflow_ti_successes_total": [2.0]},
                id="other_services_are_excluded",
            ),
            pytest.param(
                "# TYPE airflow_task_duration_milliseconds histogram\n"
                'airflow_task_duration_milliseconds_bucket{dag_id="dag_a",job="run-1",le="+Inf"} 2\n'
                'airflow_task_duration_milliseconds_sum{dag_id="dag_a",job="run-1"} 121.851\n'
                'airflow_task_duration_milliseconds_count{dag_id="dag_a",job="run-1"} 2\n',
                {
                    "airflow_task_duration_milliseconds_bucket": [2.0],
                    "airflow_task_duration_milliseconds_sum": [121.851],
                    "airflow_task_duration_milliseconds_count": [2.0],
                },
                id="histogram_parts_are_separate_names",
            ),
            pytest.param(
                "# HELP airflow_executor_open_slots\n"
                "# TYPE airflow_executor_open_slots gauge\n"
                'airflow_executor_open_slots{job="run-1"} 32\n'
                "unlabelled_metric 7\n",
                {"airflow_executor_open_slots": [32.0]},
                id="comments_and_lines_without_attributes_are_skipped",
            ),
            pytest.param(
                '    airflow_ti_successes_total{job="run-1"} 2\n',
                {"airflow_ti_successes_total": [2.0]},
                id="leading_whitespace_is_stripped",
            ),
        ],
    )
    def test_process_collector_metrics(self, collector_metrics: str, expected_dict: dict):
        assert process_collector_metrics(collector_metrics, service_name="run-1") == expected_dict
