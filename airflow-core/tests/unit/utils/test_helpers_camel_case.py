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

from airflow.utils.helpers import convert_camel_to_snake


def test_convert_camel_to_snake_preserves_existing_cases():
    assert convert_camel_to_snake("LocalTaskJob") == "local_task_job"
    assert convert_camel_to_snake("somethingVeryRandom") == "something_very_random"


def test_convert_camel_to_snake_handles_acronyms():
    assert convert_camel_to_snake("HTTPServer") == "http_server"
    assert convert_camel_to_snake("XMLHttpRequest") == "xml_http_request"
