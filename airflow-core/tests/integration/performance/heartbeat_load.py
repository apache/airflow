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
"""
Send task heartbeats to the Execution API at a fixed rate, the way running tasks do.

One process of ``running_tasks.HeartbeatLoad``. It cycles through the task instances in ``--targets`` (one
``<ti id> <token>`` per line) and sends ``PUT /execution/task-instances/{id}/heartbeat`` on a fixed schedule,
whether or not earlier requests have answered: a slow server builds up a backlog, as real tasks would, instead
of slowing the senders down. It runs for ``--duration`` seconds, or until SIGTERM when that is 0, then writes
its latencies and status counts to ``--out``. Requests still unanswered 10 seconds later count as
``unfinished``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import signal
import time
from collections import Counter

import httpx2


async def send_heartbeats(args: argparse.Namespace, targets: list[tuple[str, str]]) -> dict:
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    latencies_ms: list[float] = []
    statuses: Counter[str] = Counter()
    in_flight: set[asyncio.Task] = set()
    payload = {"hostname": args.hostname, "pid": args.pid}
    limits = httpx2.Limits(max_connections=args.concurrency, max_keepalive_connections=args.concurrency)

    async with httpx2.AsyncClient(base_url=args.url, limits=limits, timeout=60) as client:

        async def send(ti_id: str, token: str) -> None:
            started = time.monotonic()
            try:
                response = await client.put(
                    f"/execution/task-instances/{ti_id}/heartbeat",
                    json=payload,
                    headers={"Authorization": f"Bearer {token}"},
                )
                statuses[str(response.status_code)] += 1
            except httpx2.HTTPError as error:
                statuses[type(error).__name__] += 1
            latencies_ms.append((time.monotonic() - started) * 1000)

        started = time.monotonic()
        sent = 0
        while not stop.is_set():
            elapsed = time.monotonic() - started
            if args.duration and elapsed >= args.duration:
                break
            due = int(elapsed * args.rate) + 1
            while sent < due:
                ti_id, token = targets[sent % len(targets)]
                task = asyncio.create_task(send(ti_id, token))
                in_flight.add(task)
                task.add_done_callback(in_flight.discard)
                sent += 1
            await asyncio.sleep(0.005)
        sending_seconds = time.monotonic() - started
        # A short grace for the last answers; a backlog left by an overloaded server is cut off, not drained.
        if in_flight:
            await asyncio.wait(in_flight, timeout=10)
        for task in list(in_flight):
            task.cancel()
            statuses["unfinished"] += 1

    return {
        "sent": sent,
        "sending_seconds": sending_seconds,
        "statuses": dict(statuses),
        "latencies_ms": latencies_ms,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--targets", required=True)
    parser.add_argument("--rate", type=float, required=True, help="heartbeats per second for this process")
    parser.add_argument("--duration", type=float, default=0, help="seconds; 0 runs until SIGTERM")
    parser.add_argument("--concurrency", type=int, default=64)
    parser.add_argument("--hostname", required=True)
    parser.add_argument("--pid", type=int, required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    with open(args.targets) as targets_file:
        targets = []
        for line in targets_file:
            if line.strip():
                ti_id, token = line.split()
                targets.append((ti_id, token))
    result = asyncio.run(send_heartbeats(args, targets))
    with open(args.out, "w") as out:
        json.dump(result, out)


if __name__ == "__main__":
    main()
