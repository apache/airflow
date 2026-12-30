Archive export and drop can select unrequested tables in other schemas

<!-- SPDX-License-Identifier: Apache-2.0 -->

`_get_archived_table_names()` in `airflow-core/src/airflow/utils/db_cleanup.py` collects selected schemas and bare table names separately, then matches every selected table name in every selected schema. The association between a source table and its schema is lost. Both `drop_archived_tables()` and `export_archived_records(..., drop_archives=True)` can consequently delete archives for tables outside the requested selection. Export also writes CSVs for those unselected archives.

This affects requests containing different tables from multiple schemas, including a mixture of default-schema and explicitly qualified tables. It was reproduced against base commit `4ab6f2e5f09ff44351a65e53be1233d727373588` using only SQLite databases in memory. The example registers qualified configs directly, as the existing schema-support tests do; it does not require a metadata database or provider changes.

Minimal reproduction in an Airflow development environment:

```python
from unittest.mock import patch

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import Session

from airflow.utils.db_cleanup import (
    ARCHIVE_TABLE_PREFIX,
    _TableConfig,
    _get_archived_table_names,
    config_dict,
    drop_archived_tables,
)

engine = create_engine("sqlite:///:memory:")
configs = {
    name: _TableConfig(table_name=name, recency_column_name="date_done")
    for name in ("first.celery_taskmeta", "second.celery_tasksetmeta")
}
with Session(engine) as session, patch.dict(config_dict, configs):
    for schema in ("first", "second"):
        session.execute(text(f"ATTACH DATABASE ':memory:' AS {schema}"))
        for source in ("celery_taskmeta", "celery_tasksetmeta"):
            archive = f"{schema}.{ARCHIVE_TABLE_PREFIX}{source}__20260101"
            session.execute(text(f"CREATE TABLE {archive} (id INTEGER)"))
    session.commit()
    print(sorted(_get_archived_table_names(list(configs), session)))
    drop_archived_tables(list(configs), needs_confirm=False, session=session)
    session.commit()
    print({s: inspect(engine).get_table_names(schema=s) for s in ("first", "second")})
engine.dispose()
```

Expected: only `first._airflow_deleted__celery_taskmeta__20260101` and `second._airflow_deleted__celery_tasksetmeta__20260101` are selected and dropped. The `celery_tasksetmeta` archive in `first` and the `celery_taskmeta` archive in `second` remain.

Actual: all four archives are selected and dropped; the final output is `{'first': [], 'second': []}`.

The fix computes archive sources and their legacy/cascade aliases separately for each schema. A regression test exercises drop and export-with-drop with both two explicit schemas and a default/explicit schema pair, checking that unselected archives and their rows survive and that CSVs are written only for selected archives.

Collision checks searched open and closed issues/PRs for `db_cleanup`, `_get_archived_table_names`, schema-qualified cleanup, archive/schema, cross-schema archives, and unselected archives. The discussion on [PR 70147](https://github.com/apache/airflow/pull/70147) concerns the original schema support and removal of provider configuration from Core. [PR 70639](https://github.com/apache/airflow/pull/70639) concerns provider registration of cleanup tables. Neither describes a fix for this loss of schema/table association.

---
Drafted-by: Codex (GPT-6) (no human review before posting)
