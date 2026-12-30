provide_session skips keyword-only session injection after varargs

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

At commit `4ab6f2e5f09ff44351a65e53be1233d727373588`, `provide_session` incorrectly treats positional values collected by `*args` as an explicitly supplied keyword-only `session`. Once enough positional values are passed, the decorator skips session creation. A required `session` then raises `TypeError`; a `session=NEW_SESSION` default instead reaches the wrapped function as `None`.

The decorator compares the index of `session` in `inspect.signature(func).parameters` with the number of positional arguments without checking the parameter kind. A keyword-only parameter cannot be supplied positionally.

Minimal reproduction (the session factory is mocked; no database is contacted):

```python
from unittest import mock

from airflow.utils.session import provide_session


@provide_session
def get_session(*values, session):
    return session


with mock.patch("airflow.utils.session.create_session", autospec=True) as create:
    try:
        get_session("first", "second")
    except TypeError as exc:
        print(f"{type(exc).__name__}: {exc}")
    print(f"Session factory calls: {create.call_count}")
```

Actual output:

```text
TypeError: get_session() missing 1 required keyword-only argument: 'session'
Session factory calls: 0
```

Expected behavior: the decorator creates a session and supplies it by keyword, regardless of how many values `*values` receives. The wrapped function returns that session and the factory call count is 1.

---
Drafted-by: Codex (GPT-6) (no human review before posting)
