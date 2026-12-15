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
Database work of the harness that must run with the Airflow code of the calling test case.

``code_under_test`` runs it as a subprocess with that side's environment, so the ORM, the serializer and the
scheduler queries match the schema its ``airflow db migrate`` created. It may only use APIs that the base
commit has too.

Commands:

- ``create-runs``: serialize the Dags of ``--dag-folder`` and create the runs of ``--specs``, a JSON list of
  ``{"dag_id", "run_id_prefix", "dag_run_count", "run_conf", "unpause", "logical_date_base"}``, the last
  an ISO 8601 date (see ``create_queued_dag_runs``). Writes the ``(dag_id, run_id)`` pairs to ``--out``.

A scenario that needs more keeps it in its own script next to this one, run with ``run_with_code``.
"""

from __future__ import annotations

import argparse
import datetime
import json

from tests_common.test_utils.integration_setup import create_queued_dag_runs, serialize_and_get_dags


def create_runs(args: argparse.Namespace) -> list[tuple[str, str]]:
    dags = serialize_and_get_dags(dag_folder=args.dag_folder)
    runs: list[tuple[str, str]] = []
    for spec in json.loads(args.specs):
        dag_id = spec["dag_id"]
        if dag_id not in dags:
            raise SystemExit(f"Dag {dag_id!r} not found in {args.dag_folder}; found {sorted(dags)}")
        runs += create_queued_dag_runs(
            {dag_id: dags[dag_id]},
            run_id_prefix=spec["run_id_prefix"],
            dag_run_count=spec["dag_run_count"],
            run_conf=spec.get("run_conf", {}),
            unpause=spec.get("unpause", True),
            logical_date_base=(
                datetime.datetime.fromisoformat(spec["logical_date_base"])
                if "logical_date_base" in spec
                else None
            ),
        )
    return runs


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create-runs")
    create.add_argument("--dag-folder", required=True)
    create.add_argument("--specs", required=True)
    create.add_argument("--out", required=True)
    args = parser.parse_args()

    with open(args.out, "w") as out:
        json.dump(create_runs(args), out)


if __name__ == "__main__":
    main()
