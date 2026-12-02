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
Airflow internals that the tests touch and that moved between Airflow 3 releases (the plugin itself only uses the
public timetable API, which did not):

            DagBag                                   serialization        DagBag(include_examples=...)
  3.0, 3.1  airflow.models.dagbag                    SerializedDAG        yes
  3.2       airflow.dag_processing.dagbag            DagSerialization     yes
  3.3       airflow.dag_processing.dagbag            DagSerialization     no (examples follow AIRFLOW__CORE__LOAD_EXAMPLES)
"""

from __future__ import annotations

try:
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # Airflow 3.0 and 3.1
    from airflow.models.dagbag import DagBag  # type: ignore[no-redef]


def make_dagbag(dag_folder):
    try:
        return DagBag(dag_folder=str(dag_folder), include_examples=False)
    except TypeError:  # Airflow 3.3 dropped the argument
        return DagBag(dag_folder=str(dag_folder))


def serialization_round_trip(dag):
    try:
        from airflow.serialization.serialized_objects import DagSerialization as Serialization
    except ImportError:  # Airflow 3.0 and 3.1
        from airflow.serialization.serialized_objects import SerializedDAG as Serialization
    return Serialization.from_dict(Serialization.to_dict(dag))


def sync_dagbag(bag, bundle_name="testing"):
    """Write a parsed DagBag to the metadata database as the Dag processor does (the function moved in 3.1 and 3.2)."""
    from airflow.models.dagbundle import DagBundleModel
    from airflow.utils.session import create_session

    with create_session() as session:  # Dag rows have a foreign key to their bundle
        if session.get(DagBundleModel, bundle_name) is None:
            session.add(DagBundleModel(name=bundle_name))
    try:
        from airflow.dag_processing.dagbag import sync_bag_to_db
    except ImportError:
        try:
            from airflow.models.dagbag import sync_bag_to_db  # 3.1
        except ImportError:  # 3.0
            with create_session() as session:
                bag.sync_to_db(bundle_name, None, session=session)
            return
    with create_session() as session:
        sync_bag_to_db(bag, bundle_name, None, session=session)
