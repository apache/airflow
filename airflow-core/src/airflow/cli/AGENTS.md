<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# CLI — Agent Instructions

## Runtime verification

When you verify a change against a running Airflow, start it with the
[runtime verification skill](../../../../.agents/skills/airflow-runtime-verification/SKILL.md).
The skill defines the placeholders used below.

Run a command in the running container of the instance:

```bash
.agents/skills/airflow-runtime-verification/scripts/exec.sh <run> -- \
  -c "AIRFLOW__CORE__LOAD_EXAMPLES=False airflow dags list -o plain"; echo "exit_code=$?"
```

`exec.sh` checks the recorded project and runs what follows `--` with `bash` in the validated
container, using Breeze's initialization entrypoint to set up its environment and Dags folder.
The setup scripts in the container print their messages to
standard error. When the output is not a terminal, as in an agent's shell, standard output holds
only the output of the command. The CLI process reads its own configuration, so repeat
`AIRFLOW__CORE__LOAD_EXAMPLES=False` in every command.

Prove a CLI change with the command a user types and its exit code. Read the state it changed back
from the REST API, for example `GET http://127.0.0.1:<web>/api/v2/dags/<dag_id>` after
`airflow dags pause <dag_id>`.
