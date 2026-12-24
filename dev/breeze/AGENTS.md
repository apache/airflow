<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Breeze](#breeze)
  - [Selective checks](#selective-checks)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Breeze

See the [Breeze guide](doc/README.rst) for development and testing commands.

## Selective checks

When changing a rule in [selective_checks.py](src/airflow_breeze/utils/selective_checks.py),
update the [tests](tests/test_selective_checks.py) and the [CI guide](doc/ci/04_selective_checks.md)
in the same PR. This includes file groups, full test and version matrix decisions, provider
and test selection, and skipped prek hooks.

Keep the affected decision rules, diagrams, output tables and worked examples in sync.
