---
name: airflow-provider-tests
description: >-
  Write and review Apache Airflow provider tests. Use when a test may depend on another provider,
  when reduced provider sets break CI, or when deciding where unit and integration coverage belongs.
---

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Airflow provider tests

- Trace provider dependencies in the code under test, fixtures, fully qualified mock targets, and
  runtime registrations such as asset converters. Check the owning provider's `pyproject.toml` to
  see which dependencies are optional. A patch target can require an optional import even when the
  test case never calls it.
- Keep provider-local behavior such as host matching, filtering, and validation in unit tests.
  Cover collaboration with a second provider in separate integration cases that exercise both
  providers, with mocks at service or credential boundaries.
- Run service-free integration cases in the ordinary provider suite as in
  [Airflow #75642](https://github.com/apache/airflow/pull/75642). Use
  [`skip_if_not_installed`](../../../devel-common/src/tests_common/test_utils/markers.py)
  on the specific test, class, or parameter that needs the optional provider, for example
  `@skip_if_not_installed("airflow.providers.google")`. Defer imports and patches that run during
  collection or in fixtures used by unguarded cases. A `@mock.patch` decorator can stay on a guarded
  test because pytest evaluates the skip before calling the test. Missing required dependencies and
  broken imports in installed providers should surface as failures.
- Put cases that require a Breeze-managed service in the provider's `tests/integration/` suite and
  use its existing `pytest.mark.integration` service marker.
- Verify with and without the optional provider where practical. Use the reduced CI environment that
  exposed the issue, including the Python version if it determines which providers are installed.
  For lowest dependencies, run [the script](../../../scripts/tools/run-lowest-dependency-tests.sh)
  from the checkout root with the provider ID, for example `apache.kafka`.
  Check that the integration cases skip when the dependency is absent and the unit cases still run.
