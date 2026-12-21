<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# CLI — Agent Instructions

## Runtime verification

When you verify a change against a running Airflow, start it with the
[runtime verification skill](../../../../.agents/skills/airflow-runtime-verification/SKILL.md).
The skill defines the placeholders used below.

Run a command in the running container of the instance:

```bash
breeze exec --project-name verify-<run> -- \
  -c "source /files/verify/<run>/airflow.env && airflow dags list -o plain"; echo "exit_code=$?"
```

`breeze exec` runs what follows `--` in a new Bash shell. Source the run's `airflow.env` in that
shell so the CLI uses the same Dag folder and bundle as `airflow standalone`, with examples off.
Breeze and the setup scripts in the container print their messages to standard error. When the
output is not a terminal, as in an agent's shell, standard output holds only the command's output.

Prove a CLI change with the command a user types and its exit code. Read the state it changed back
from the REST API, for example `GET http://localhost:<web>/api/v2/dags/<dag_id>` after
`airflow dags pause <dag_id>`.
