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

from sqlalchemy import create_engine, text

from airflow.utils.orm_event_handlers import setup_event_handlers

from tests_common.test_utils.config import conf_vars


@conf_vars({("debug", "sqlalchemy_stats"): "True"})
def test_sqlalchemy_stats_does_not_accumulate_query_start_times():
    engine = create_engine("sqlite:///:memory:")
    setup_event_handlers(engine)
    try:
        for _ in range(5):
            with engine.connect() as conn:
                conn.execute(text("SELECT 1")).close()
                assert conn.info["query_start_time"] == []
    finally:
        engine.dispose()
