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

from functools import cache

import boto3


@cache
def _get_session() -> boto3.session.Session:
    # The specs are used in decorators, before the fixtures that set the AWS environment variables run.
    return boto3.session.Session(
        aws_access_key_id="airflow-testing",
        aws_secret_access_key="airflow-testing",
        region_name="us-east-1",
    )


@cache
def get_client_class(service_name: str) -> type:
    """Return the class that boto3 generates for the client of a service, to use as a mock spec."""
    return type(_get_session().client(service_name))


@cache
def get_resource_class(service_name: str) -> type:
    """Return the class that boto3 generates for the resource of a service, to use as a mock spec."""
    return type(_get_session().resource(service_name))
