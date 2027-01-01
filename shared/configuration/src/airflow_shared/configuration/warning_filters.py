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

import sys
import warnings


def show_deprecation_warnings(*categories: type[Warning]) -> None:
    """
    Show Airflow's deprecation warnings, which Python's default filters ignore.

    Does nothing when the user set warning options with ``-W`` or ``PYTHONWARNINGS``.

    :param categories: Shown whichever module they are attributed to. A deprecated operator argument
        or hook method is attributed to the code using it, usually a Dag file, which the
        ``airflow`` module filters do not match.
    """
    if sys.warnoptions:
        return
    warnings.filterwarnings(action="default", category=DeprecationWarning, module="airflow")
    warnings.filterwarnings(action="default", category=PendingDeprecationWarning, module="airflow")
    for category in categories:
        warnings.filterwarnings(action="default", category=category)
