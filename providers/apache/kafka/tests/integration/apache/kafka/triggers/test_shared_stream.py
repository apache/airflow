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
from __future__ import annotations

import asyncio
import json
import time
import uuid
from contextlib import suppress

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Kafka shared-stream triggers need Airflow 3.3+", allow_module_level=True)

from airflow.models import Connection
from airflow.providers.apache.kafka.triggers.shared_stream import (
    KafkaSharedStreamProducer,
    KafkaSharedStreamTrigger,
)
from airflow.triggers.shared_stream import AckTimeout, AdvanceItem, AdvanceOutcome, SharedStreamManager

BROKER = "broker:29092"


def _produce(topic: str, values: list[bytes], *, partition: int = 0) -> None:
    """Produce ``values`` to one partition of ``topic`` so offsets are deterministic (0, 1, ...)."""
    producer = Producer({"bootstrap.servers": BROKER})
    for value in values:
        producer.produce(topic, value=value, partition=partition)
    assert producer.flush(10) == 0


def _poll_one(consumer: Consumer, timeout: float):
    """Poll ``consumer`` until a non-error message arrives or ``timeout`` elapses."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = consumer.poll(1.0)
        if message is not None and message.error() is None:
            return message
    return None


async def _wait_until(condition, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.1)


async def _collect_into(stream, values: list) -> None:
    async for value in stream:
        values.append(value)


async def _cancel(task: asyncio.Task) -> None:
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


async def _take(stream, n: int) -> list:
    out = []
    async for item in stream:
        out.append(item)
        if len(out) >= n:
            break
    return out


@pytest.mark.integration("kafka")
class TestKafkaSharedStreamProducerIntegration:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        self.group = f"shared-stream-it-{uuid.uuid4().hex[:8]}"
        self.conn_id = "kafka_shared_stream_it"
        self.bad_conn_id = "kafka_shared_stream_it_autocommit"
        for conn_id, extra in (
            (
                self.conn_id,
                {
                    "bootstrap.servers": BROKER,
                    "group.id": self.group,
                    "enable.auto.commit": False,
                    "auto.offset.reset": "beginning",
                    "socket.timeout.ms": 10000,
                },
            ),
            (
                self.bad_conn_id,
                {
                    "bootstrap.servers": BROKER,
                    "group.id": f"{self.group}-bad",
                    "enable.auto.commit": True,
                    "auto.offset.reset": "beginning",
                },
            ),
        ):
            create_connection_without_db(
                Connection(
                    conn_id=conn_id,
                    conn_type="kafka",
                    extra=json.dumps(extra),
                )
            )

    @pytest.mark.asyncio
    async def test_open_stream_consumes_and_advance_commits_offsets(self):
        topic = f"shared-stream-it-commit-{uuid.uuid4().hex[:8]}"
        _produce(topic, [b"m0", b"m1", b"m2"])

        producer = KafkaSharedStreamProducer(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=1)
        try:
            stream = producer.open_stream()
            items = await asyncio.wait_for(_take(stream, 3), timeout=30)
            values = [value for value, _ in items]
            payloads = [payload for _, payload in items]
            assert values == [b"m0", b"m1", b"m2"]
            assert [p.offset for p in payloads] == [0, 1, 2]

            await producer.advance(
                [AdvanceItem(payload, AdvanceOutcome(acked=1, failed=0)) for payload in payloads]
            )
            await stream.aclose()
        finally:
            await producer.aclose()

        # The committed offset for the group must have advanced past the three messages.
        verifier = Consumer(
            {"bootstrap.servers": BROKER, "group.id": self.group, "enable.auto.commit": False}
        )
        try:
            committed = verifier.committed([TopicPartition(topic, 0)], timeout=10)
            assert committed[0].offset == 3
        finally:
            verifier.close()

    @pytest.mark.asyncio
    async def test_advance_dead_letters_rejected_message(self):
        topic = f"shared-stream-it-dlq-{uuid.uuid4().hex[:8]}"
        dlq_topic = f"{topic}.dlq"
        _produce(topic, [b"to-dlq"])

        producer = KafkaSharedStreamProducer(
            topics=[topic], kafka_config_id=self.conn_id, poll_timeout=1, dlq_topic=dlq_topic
        )
        try:
            stream = producer.open_stream()
            ((value, payload),) = await asyncio.wait_for(_take(stream, 1), timeout=30)
            assert value == b"to-dlq"
            await producer.advance([AdvanceItem(payload, AdvanceOutcome(acked=0, failed=0, rejected=1))])
            await stream.aclose()
        finally:
            await producer.aclose()

        # The rejected message must be readable from the dead-letter topic.
        dlq_consumer = Consumer(
            {
                "bootstrap.servers": BROKER,
                "group.id": f"{self.group}-dlq-verify",
                "enable.auto.commit": False,
                "auto.offset.reset": "beginning",
            }
        )
        try:
            dlq_consumer.subscribe([dlq_topic])
            message = _poll_one(dlq_consumer, timeout=30)
            assert message is not None, "expected the rejected message on the DLQ topic"
            assert message.value() == b"to-dlq"
        finally:
            dlq_consumer.close()

    @pytest.mark.asyncio
    async def test_open_stream_rejects_connection_with_auto_commit_enabled(self):
        topic = f"shared-stream-it-autocommit-{uuid.uuid4().hex[:8]}"
        producer = KafkaSharedStreamProducer(topics=[topic], kafka_config_id=self.bad_conn_id, poll_timeout=1)
        with pytest.raises(ValueError, match="enable.auto.commit=false"):
            await anext(producer.open_stream())

    @pytest.mark.asyncio
    async def test_advance_seeks_back_so_failed_message_is_redelivered(self):
        topic = f"shared-stream-it-seek-{uuid.uuid4().hex[:8]}"
        _produce(topic, [b"m0", b"m1", b"m2"])

        producer = KafkaSharedStreamProducer(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=1)
        try:
            stream = producer.open_stream()
            items = await asyncio.wait_for(_take(stream, 3), timeout=30)
            payloads = [payload for _, payload in items]
            assert [p.offset for p in payloads] == [0, 1, 2]

            # offset 0 acked, offset 1 failed: commit stops at 1 and the consumer
            # is sought back to 1 so the failed message is redelivered in-session.
            await producer.advance(
                [
                    AdvanceItem(payloads[0], AdvanceOutcome(acked=1, failed=0)),
                    AdvanceItem(payloads[1], AdvanceOutcome(acked=0, failed=1)),
                ]
            )

            # The next poll re-reads offset 1 (m1), proving the seek redelivered it.
            ((value, payload),) = await asyncio.wait_for(_take(stream, 1), timeout=30)
            assert payload.offset == 1
            assert value == b"m1"
            await stream.aclose()
        finally:
            await producer.aclose()

        # The committed offset advanced only to 1 (past the acked 0); it never
        # moved past the failed offset 1.
        verifier = Consumer(
            {"bootstrap.servers": BROKER, "group.id": self.group, "enable.auto.commit": False}
        )
        try:
            committed = verifier.committed([TopicPartition(topic, 0)], timeout=10)
            assert committed[0].offset == 1
        finally:
            verifier.close()

    @pytest.mark.asyncio
    async def test_advance_seeks_to_earliest_held_offset_across_batches(self):
        topic = f"shared-stream-it-floor-{uuid.uuid4().hex[:8]}"
        _produce(topic, [b"m0", b"m1", b"m2", b"m3"])

        producer = KafkaSharedStreamProducer(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=1)
        try:
            stream = producer.open_stream()
            items = await asyncio.wait_for(_take(stream, 4), timeout=30)
            payloads = [payload for _, payload in items]
            assert [p.offset for p in payloads] == [0, 1, 2, 3]

            # First batch: 0 acked, 1 failed -> floor 1. Second batch: 2 acked, 3
            # failed -> the floor must stay at the earliest held 1, not move to 3.
            await producer.advance(
                [
                    AdvanceItem(payloads[0], AdvanceOutcome(acked=1, failed=0)),
                    AdvanceItem(payloads[1], AdvanceOutcome(acked=0, failed=1)),
                ]
            )
            await producer.advance(
                [
                    AdvanceItem(payloads[2], AdvanceOutcome(acked=1, failed=0)),
                    AdvanceItem(payloads[3], AdvanceOutcome(acked=0, failed=1)),
                ]
            )

            # The next poll re-reads offset 1 (the earliest held), not 3 -- seeking
            # forward to 3 would have lost 1 and 2.
            ((value, payload),) = await asyncio.wait_for(_take(stream, 1), timeout=30)
            assert payload.offset == 1
            assert value == b"m1"
            await stream.aclose()
        finally:
            await producer.aclose()

        # The committed offset never moved past the earliest held offset 1.
        verifier = Consumer(
            {"bootstrap.servers": BROKER, "group.id": self.group, "enable.auto.commit": False}
        )
        try:
            committed = verifier.committed([TopicPartition(topic, 0)], timeout=10)
            assert committed[0].offset == 1
        finally:
            verifier.close()

    def _get_committed(self, topic: str, partition: int = 0) -> int:
        verifier = Consumer(
            {"bootstrap.servers": BROKER, "group.id": self.group, "enable.auto.commit": False}
        )
        try:
            return verifier.committed([TopicPartition(topic, partition)], timeout=10)[0].offset
        finally:
            verifier.close()

    @pytest.mark.asyncio
    async def test_watcher_coming_back_logs_offsets_committed_while_it_was_away(self, caplog):
        topic = f"shared-stream-it-away-{uuid.uuid4().hex[:8]}"
        _produce(topic, [b"m0"])
        staying = KafkaSharedStreamTrigger(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=1)
        key = staying.shared_stream_key()

        def make_leaving_trigger():
            # A different poll_timeout makes it a separate trigger on the same consumer.
            return KafkaSharedStreamTrigger(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=0.5)

        manager = SharedStreamManager()
        staying_values: list = []
        leaving_values: list = []
        staying_task = asyncio.create_task(
            _collect_into(manager.subscribe(trigger_id=1, trigger=staying, key=key), staying_values)
        )
        leaving_task = asyncio.create_task(
            _collect_into(
                manager.subscribe(trigger_id=2, trigger=make_leaving_trigger(), key=key), leaving_values
            )
        )
        try:
            await _wait_until(lambda: staying_values == [b"m0"] and leaving_values == [b"m0"])
            await _cancel(leaving_task)
            await manager.unsubscribe(2, key)

            _produce(topic, [b"m1", b"m2", b"m3"])
            await _wait_until(lambda: len(staying_values) == 4)
            # The record follows the advance that commits the offsets.
            group = manager._groups[key]
            await _wait_until(
                lambda: (
                    self._get_committed(topic) == 4
                    and not group._outstanding
                    and not getattr(group, "_advancing", ())
                )
            )
            manager.subscribe(trigger_id=3, trigger=make_leaving_trigger(), key=key)

            missed = [
                (
                    e["lane"],
                    e.get("consumed", e.get("broadcasts")),
                    e.get("unresolved"),
                    e["first_position"],
                    e["last_position"],
                )
                for e in caplog
                if e["event"]
                == "Shared stream subscriber missed events the other subscribers consumed while it was away"
            ]
            assert missed == [((topic, 0), 3, 0, 1, 3)]
        finally:
            await _cancel(leaving_task)
            await _cancel(staying_task)
            await manager.unsubscribe(2, key)
            await manager.unsubscribe(3, key)
            await manager.unsubscribe(1, key)

    @pytest.mark.asyncio
    async def test_watcher_coming_back_is_not_told_of_messages_held_for_it(self, caplog):
        topic = f"shared-stream-it-held-{uuid.uuid4().hex[:8]}"
        stuck = KafkaSharedStreamTrigger(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=1)
        key = stuck.shared_stream_key()

        def make_leaving_trigger():
            return KafkaSharedStreamTrigger(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=0.5)

        manager = SharedStreamManager(ack_timeout=2)
        # Takes m0 and never moves past it: it times out and is failed, so no subscriber is left to take m0.
        stuck_stream = manager.subscribe(trigger_id=1, trigger=stuck, key=key)
        manager.subscribe(trigger_id=2, trigger=make_leaving_trigger(), key=key)
        await manager.unsubscribe(2, key)
        returned_values: list = []
        returned_task: asyncio.Task | None = None
        try:
            _produce(topic, [b"m0"])
            assert await asyncio.wait_for(anext(stuck_stream), timeout=30) == b"m0"
            # Pulling again before the timeout would move past m0 and acknowledge it.
            await _wait_until(
                lambda: any(e["event"] == "Ack timeout; force-failing subscriber" for e in caplog)
            )
            with pytest.raises(AckTimeout):
                await asyncio.wait_for(anext(stuck_stream), timeout=30)
            assert self._get_committed(topic) < 0

            returned_task = asyncio.create_task(
                _collect_into(
                    manager.subscribe(trigger_id=3, trigger=make_leaving_trigger(), key=key), returned_values
                )
            )
            # Held, not committed: the broker delivers m0 to the watcher that came back.
            await _wait_until(lambda: b"m0" in returned_values)
            missed = [
                e
                for e in caplog
                if e["event"]
                == "Shared stream subscriber missed events the other subscribers consumed while it was away"
            ]
            assert missed == []
        finally:
            if returned_task is not None:
                await _cancel(returned_task)
            await manager.unsubscribe(3, key)
            await manager.unsubscribe(2, key)
            await manager.unsubscribe(1, key)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("resolution", "missed_count"),
        [
            pytest.param("discard-then-leave", 1, id="discard-then-leave"),
            pytest.param("leave-then-discard", 1, id="leave-then-discard"),
            pytest.param("persisted", 0, id="persisted"),
        ],
    )
    async def test_paused_watcher_is_told_of_the_message_whose_event_was_discarded(
        self, caplog, resolution, missed_count
    ):
        topic = f"shared-stream-it-paused-{uuid.uuid4().hex[:8]}"
        _produce(topic, [b"m0"])
        staying = KafkaSharedStreamTrigger(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=1)
        key = staying.shared_stream_key()

        def make_paused_trigger():
            return KafkaSharedStreamTrigger(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=0.5)

        manager = SharedStreamManager()
        staying_values: list = []
        staying_task = asyncio.create_task(
            _collect_into(manager.subscribe(trigger_id=1, trigger=staying, key=key), staying_values)
        )
        try:
            paused_stream = manager.subscribe(trigger_id=2, trigger=make_paused_trigger(), key=key)
            assert await asyncio.wait_for(anext(paused_stream), timeout=30) == b"m0"
            # The watcher derived a trigger event from m0 when its Dag was paused.
            seq = manager.bind_pending_event(trigger_id=2, key=key)
            assert seq is not None
            if resolution == "discard-then-leave":
                manager.mark_discarded([seq])
                await manager.unsubscribe(2, key)
            elif resolution == "leave-then-discard":
                await manager.unsubscribe(2, key)
                manager.mark_discarded([seq])
            else:
                manager.confirm_persisted([seq])
                await manager.unsubscribe(2, key)
            # The other watcher took m0, so it is committed either way; the record follows the advance.
            group = manager._groups[key]
            await _wait_until(
                lambda: (
                    self._get_committed(topic) == 1
                    and not group._outstanding
                    and not getattr(group, "_advancing", ())
                )
            )
            manager.subscribe(trigger_id=3, trigger=make_paused_trigger(), key=key)

            missed = [
                (
                    e["lane"],
                    e.get("consumed", e.get("broadcasts")),
                    e.get("unresolved"),
                    e["first_position"],
                    e["last_position"],
                )
                for e in caplog
                if e["event"]
                == "Shared stream subscriber missed events the other subscribers consumed while it was away"
            ]
            assert missed == [((topic, 0), 1, 0, 0, 0)] * missed_count
        finally:
            await _cancel(staying_task)
            await manager.unsubscribe(2, key)
            await manager.unsubscribe(3, key)
            await manager.unsubscribe(1, key)

    @pytest.mark.asyncio
    async def test_watcher_coming_back_is_told_per_partition(self, caplog):
        topic = f"shared-stream-it-partitions-{uuid.uuid4().hex[:8]}"
        (created,) = (
            AdminClient({"bootstrap.servers": BROKER})
            .create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])
            .values()
        )
        created.result(timeout=30)
        _produce(topic, [b"a0"], partition=0)
        staying = KafkaSharedStreamTrigger(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=1)
        key = staying.shared_stream_key()

        def make_leaving_trigger():
            return KafkaSharedStreamTrigger(topics=[topic], kafka_config_id=self.conn_id, poll_timeout=0.5)

        manager = SharedStreamManager()
        staying_values: list = []
        leaving_values: list = []
        staying_task = asyncio.create_task(
            _collect_into(manager.subscribe(trigger_id=1, trigger=staying, key=key), staying_values)
        )
        leaving_task = asyncio.create_task(
            _collect_into(
                manager.subscribe(trigger_id=2, trigger=make_leaving_trigger(), key=key), leaving_values
            )
        )
        try:
            await _wait_until(lambda: staying_values == [b"a0"] and leaving_values == [b"a0"])
            await _cancel(leaving_task)
            await manager.unsubscribe(2, key)

            _produce(topic, [b"a1", b"a2"], partition=0)
            _produce(topic, [b"b0", b"b1", b"b2"], partition=1)
            await _wait_until(lambda: len(staying_values) == 6)
            group = manager._groups[key]
            await _wait_until(
                lambda: (
                    self._get_committed(topic, 0) == 3
                    and self._get_committed(topic, 1) == 3
                    and not group._outstanding
                    and not getattr(group, "_advancing", ())
                )
            )
            manager.subscribe(trigger_id=3, trigger=make_leaving_trigger(), key=key)

            missed = sorted(
                (
                    e["lane"],
                    e.get("consumed", e.get("broadcasts")),
                    e.get("unresolved"),
                    e["first_position"],
                    e["last_position"],
                )
                for e in caplog
                if e["event"]
                == "Shared stream subscriber missed events the other subscribers consumed while it was away"
            )
            assert missed == [((topic, 0), 2, 0, 1, 2), ((topic, 1), 3, 0, 0, 2)]
        finally:
            await _cancel(leaving_task)
            await _cancel(staying_task)
            await manager.unsubscribe(2, key)
            await manager.unsubscribe(3, key)
            await manager.unsubscribe(1, key)
