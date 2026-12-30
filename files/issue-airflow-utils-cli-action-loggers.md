CLI action logging commits unrelated work in a caller's session

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

`default_action_log()` in `airflow-core/src/airflow/utils/cli_action_loggers.py` calls `session.commit()` even when the caller supplies `session=`. This commits every pending write in that session along with the audit row. If the caller subsequently rolls back its transaction, those writes remain committed.

Reproduced at commit `4ab6f2e5f09ff44351a65e53be1233d727373588` using an isolated in-memory SQLite database. This example does not use an Airflow metadata database:

```python
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from airflow.models.log import Log
from airflow.utils.cli_action_loggers import default_action_log

engine = create_engine("sqlite:///:memory:")
try:
    Log.__table__.create(engine)
    with Session(engine) as session:
        session.execute(Log.__table__.insert().values(event="unrelated_pending_work"))
        default_action_log(
            sub_command="version",
            user="test-user",
            task_id=None,
            dag_id=None,
            logical_date=None,
            host_name="test-host",
            full_command="airflow version",
            session=session,
        )
        session.rollback()
        print(sorted(session.scalars(select(Log.event))))
finally:
    engine.dispose()
```

Expected output: `[]`. The caller owns the supplied transaction and should be able to roll back both its pending work and the audit row.

Actual output: `['cli_version', 'unrelated_pending_work']`. The logger has already committed both rows.

Remove the explicit commit and leave transaction completion to the caller or, when no session is supplied, to `provide_session`. The bulk insert already executes the audit write. A regression test should verify that the row is inserted and a subsequent caller rollback removes both rows.

---
Drafted-by: Codex (GPT-6) (no human review before posting)
