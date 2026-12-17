#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""A circuit breaker that stops restarting something that keeps failing."""

from __future__ import annotations

import attrs


def _check_max_failures(instance: CircuitBreaker, attribute: attrs.Attribute, value: int) -> None:
    if value < 1:
        raise ValueError(f"max_failures must be at least 1, not {value}")


@attrs.define
class CircuitBreaker:
    """
    Opens after ``max_failures`` failures in a row, and then stays open.

    A success resets the count while the breaker is closed.
    """

    max_failures: int = attrs.field(validator=_check_max_failures)
    _failures: int = attrs.field(default=0, init=False)

    @property
    def is_open(self) -> bool:
        return self._failures >= self.max_failures

    def record_success(self) -> None:
        if not self.is_open:
            self._failures = 0

    def record_failure(self) -> None:
        if not self.is_open:
            self._failures += 1
