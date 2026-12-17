<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Dag processing — Agent Instructions

## Runtime verification

A user saves a Dag file, sees the Dag appear, edits the file, sees the change, breaks the file, sees
the import error, and deletes the file, after which the Dag goes stale. A change to the Dag
processor shows on one of these steps. To prove that a parsed Dag also runs, follow the
[Task SDK section](../../../../task-sdk/AGENTS.md#runtime-verification) as well.

When you verify a change against a running Airflow, start it with the
[runtime verification skill](../../../../.agents/skills/airflow-runtime-verification/SKILL.md).
The skill defines the placeholders used below. Set the API root once:

```bash
API=http://localhost:<web>/api/v2
```

### A new file is parsed

`airflow standalone` looks for new files in the Dags folder every 5 seconds. Save a file such as
`files/dags/verify_parse.py`:

```python
from __future__ import annotations

from airflow.sdk import dag, task


@dag(schedule=None, tags=["v1"])
def verify_parse():
    @task
    def noop() -> None:
        pass

    noop()


verify_parse()
```

Poll until `GET $API/dags/verify_parse` returns `200`. The response holds `is_stale: false`,
`last_parsed_time`, `relative_fileloc` and `file_token`, which the next steps use.

### An edited file is parsed again

Change `tags=["v1"]` to `tags=["v2"]` in the file. The Dag processor parses a file whose
modification time is newer than its last parse at the next refresh. A file that did not change
waits for `[dag_processor] min_file_process_interval`, 30 seconds by default. To parse it at once,
ask for a parse with the `file_token` of the Dag. The call returns `201`:

```bash
token=$(curl -s "$API/dags/verify_parse" | python3 -c 'import json,sys; print(json.load(sys.stdin)["file_token"])')
curl -s -o /dev/null -w '%{http_code}\n' -X PUT "$API/parseDagFile/$token"
```

Poll `GET $API/dags/verify_parse` until `last_parsed_time` moves and `tags` holds `v2`. The source
the API server shows comes from the same parse: `GET $API/dagSources/verify_parse` with
`Accept: text/plain` returns the edited file.

### A broken file shows an import error

Add a line that fails at import time, for example `raise RuntimeError("VERIFY broken")`, at the
top of the file. After the next parse the error is listed with its traceback:

```bash
curl -s "$API/importErrors" | grep -o 'VERIFY broken'
```

The second surface is the CLI (see its [section](../cli/AGENTS.md#runtime-verification)):

```bash
breeze exec --project-name verify-<run> -- \
  -c "AIRFLOW__CORE__LOAD_EXAMPLES=False airflow dags list-import-errors -o plain"
```

Remove the line. After the next parse the error is gone from `GET $API/importErrors`.

### A deleted file makes its Dags stale

Delete the file. After the next refresh `GET $API/dags/verify_parse` still returns `200`, with
`is_stale: true`. `GET $API/dags?dag_id_pattern=verify_` no longer lists the Dag; add
`&exclude_stale=false` to list it again.

### Logs

The Dag processor writes one log per parsed file under
`logs/dag_processor/<date>/<bundle_name>/<relative_fileloc>.log` in the checkout. What a Dag file
prints at import time ends up there, not in `standalone.log`.

### What this instance cannot verify

- It runs one Dag processor with the `dags-folder` bundle. A change to several processors sharing
  bundles, to a Git bundle, or to bundle versioning needs its own setup; say so in the report.
- The Dag processor here talks to the database directly. With
  `[dag_processor] use_execution_api` it goes through the Execution API instead, and this start
  does not set that up.
