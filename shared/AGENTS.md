<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Shared libraries

Each directory here is a separate Python distribution with its own `pyproject.toml`, source and
tests. Consumers such as Airflow core and the Task SDK link to those sources under `_shared/`.
Edit the owning distribution. Keep imports between shared libraries relative in source and
absolute in tests. See [how sharing works](README.md#mechanics-of-sharing).

Run the owning distribution's tests and the affected consumer tests in their respective packages.
For example, for `shared/logging/`, use `uv run --project shared/logging pytest shared/logging/tests`
and `prek run mypy-shared-logging --all-files`.
