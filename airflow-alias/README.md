<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# airflow

This package installs [Apache Airflow](https://airflow.apache.org/) core and its `airflow` command. It is
released together with `apache-airflow-core`, at the same version and in the same vote, and depends on
exactly that version of it. It contains no code of its own.

```bash
uvx airflow bootstrap demo    # create a project with a starter Dag, then: cd demo && uv run pipeline.py
pip install airflow           # the same as: pip install apache-airflow-core
```

To add Airflow to an existing project, depend on [`apache-airflow`](https://pypi.org/project/apache-airflow/),
which also installs the standard provider.

## Why a package that only depends on core

`uvx airflow ...` runs the command `airflow` from the package `airflow`. The command is declared by
`apache-airflow-core`, so without a command of its own this package would make uv warn that the command is
supplied by a dependency. This package therefore declares the same `airflow` command as core, and both
distributions install it.

Because they share the file, `pip uninstall airflow`, `uv pip uninstall airflow`, and `uv sync` in a project
that no longer lists `airflow` also remove the `airflow` command that core installed. Run
`pip install --force-reinstall --no-deps apache-airflow-core==<version>` (with uv:
`uv pip install --reinstall --no-deps apache-airflow-core==<version>`; in a uv project:
`uv sync --reinstall-package apache-airflow-core`) to restore it, or use `python -m airflow`, which does not
need the command.
