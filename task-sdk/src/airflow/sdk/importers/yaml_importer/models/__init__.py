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
"""
Pydantic models for the YAML/JSON Dag format.

These are the single source of truth for the format; they validate an authored
document (rich Pydantic errors) and back the published JSON Schema. Only the
format skeleton and value grammar are described; operator ``with:`` args,
Dag- and task-level attributes pass through untyped because the Python
constructors validate those at import time.
"""

from __future__ import annotations

from airflow.sdk.importers.yaml_importer.models._document import (
    DAG_CALLBACK_KEYS as DAG_CALLBACK_KEYS,
    TASK_ASSET_IO_KEYS as TASK_ASSET_IO_KEYS,
    TASK_CALLBACK_KEYS as TASK_CALLBACK_KEYS,
    DagDocument as DagDocument,
    Group as Group,
    HandlerArgumentValue as HandlerArgumentValue,
    Task as Task,
    TimetableSchedule as TimetableSchedule,
)
from airflow.sdk.importers.yaml_importer.models._expansion import ExpansionHooks as ExpansionHooks
from airflow.sdk.importers.yaml_importer.models._mapping import (
    ExpandPlaceholder as ExpandPlaceholder,
    ExpandRef as ExpandRef,
    KwargsSource as KwargsSource,
)
from airflow.sdk.importers.yaml_importer.models._values import (
    ARG_KEY as ARG_KEY,
    CONST_KEY as CONST_KEY,
    ENVSUB_KEY as ENVSUB_KEY,
    EXPAND_KEY as EXPAND_KEY,
    IMPORT_KEY as IMPORT_KEY,
    KEYWORD_KEY as KEYWORD_KEY,
    XCOM_KEYS as XCOM_KEYS,
    ArgRef as ArgRef,
    FileRef as FileRef,
    ImportRef as ImportRef,
    MappedArgRef as MappedArgRef,
    Value as Value,
    XComRef as XComRef,
    is_marker_key as is_marker_key,
    resolve_untyped_argument as resolve_untyped_argument,
    resolve_untyped_markers as resolve_untyped_markers,
)
