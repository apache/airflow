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

# Release and tests of the `airflow` distribution

Maintainers build and test this package with the Airflow core release:
see `dev/README_RELEASE_AIRFLOW.md` in the Airflow repository. This file is not part of the package: the
PyPI page of `airflow` is [../README.md](../README.md).

## Tests

The tests install, run, upgrade and remove the package in clean environments from the wheels of the release only,
never from PyPI, and run `uvx airflow bootstrap demo` as a new user would. From the root of the repository:

```bash
breeze testing airflow-alias-tests
# or, without Breeze (needs uv; the first run downloads the third-party dependencies once):
uv run --isolated --no-project --python 3.12 --with pytest pytest airflow-alias/tests
```

Pass pytest options to the Breeze command after `--`, for example `breeze testing airflow-alias-tests -- -k lifecycle`.
The tests and the smoke test read the `bin/` layout of a virtual environment, so on Windows run them in WSL2.
They expect the version numbers of the vote artifacts, built with `--version-suffix ""`: a release candidate
built with `--version-suffix rc1` would also need a Task SDK and providers of the same suffix, and `--pre`.

The smoke test alone, against the wheels in a directory or, after a release, against PyPI:

```bash
uv run dev/verify_airflow_alias.py --find-links ./dist
uv run dev/verify_airflow_alias.py --pypi --version <version>
```
