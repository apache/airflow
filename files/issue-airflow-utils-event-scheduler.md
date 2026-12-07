EventScheduler loops indefinitely with zero or negative intervals

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

`EventScheduler.call_regular_interval()` accepts zero and negative delays. Each successful action schedules its next invocation at the current time or in the past. Consequently, even `run(blocking=False)` keeps executing the action without returning control to its caller. With a successful action this continues indefinitely; with `non_fatal=True`, ordinary action exceptions also cannot break the loop.

Reproduced on commit `4ab6f2e5f09ff44351a65e53be1233d727373588`. This bounded reproduction uses a fixed clock and stops after five calls by raising an exception, so it does not hang or depend on elapsed-time assertions:

```python
from airflow.utils.event_scheduler import EventScheduler


class StopReproduction(Exception):
    pass


for delay in (0, -1):
    calls = []

    def action():
        calls.append(len(calls) + 1)
        if len(calls) == 5:
            raise StopReproduction

    timers = EventScheduler(timefunc=lambda: 0, delayfunc=lambda _: None)
    timers.call_regular_interval(delay, action)
    try:
        timers.run(blocking=False)
    except StopReproduction:
        print(
            f"delay={delay}: run(blocking=False) executed {len(calls)} cycles "
            "without returning; stopped only by the action raising"
        )
```

Actual output:

```text
delay=0: run(blocking=False) executed 5 cycles without returning; stopped only by the action raising
delay=-1: run(blocking=False) executed 5 cycles without returning; stopped only by the action raising
```

Expected behavior: reject a zero or negative periodic interval with `ValueError` when registering the action, before adding anything to the queue. This provides an immediate explanation of the invalid interval instead of trapping the scheduler's caller in repeated execution.

---
Drafted-by: Codex (GPT-6) (no human review before posting)
