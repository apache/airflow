 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Redis Sensors
=============

.. _howto/sensor:RedisKeySensor:

RedisKeySensor
--------------

Use the :class:`~airflow.providers.redis.sensors.redis_key.RedisKeySensor` to wait until a key
exists in Redis. On each poke it checks the key with the Redis ``EXISTS`` command and succeeds
as soon as the key is present. Unlike the operator, the sensor has no default connection, so
``redis_conn_id`` must be set.

.. exampleinclude:: /../tests/system/redis/example_redis_publish.py
    :language: python
    :dedent: 4
    :start-after: [START RedisKeySensor_DAG]
    :end-before: [END RedisKeySensor_DAG]

``key`` and ``redis_conn_id`` are templated. ``timeout`` and ``poke_interval`` work as for any
other sensor.

.. _howto/sensor:RedisPubSubSensor:

RedisPubSubSensor
-----------------

Use the :class:`~airflow.providers.redis.sensors.redis_pub_sub.RedisPubSubSensor` to wait for a
message on one or more Redis Pub/Sub channels. ``channels`` takes a channel name or a list of
names, and ``redis_conn_id`` must be set.

.. code-block:: python

    wait_for_message = RedisPubSubSensor(
        task_id="wait_for_message",
        redis_conn_id="redis_default",
        channels="your_channel",
        timeout=600,
        poke_interval=30,
    )

When a message arrives, the sensor pushes it to XCom under the key ``message`` and succeeds.
The value is the message as returned by the ``redis`` client, for example
``{'type': 'message', 'pattern': None, 'channel': b'your_channel', 'data': b'hello'}``, so
``channel`` and ``data`` are bytes.

The sensor subscribes to the channels the first time it pokes, and Redis Pub/Sub does not keep
messages for later subscribers. A message published before the sensor starts is never seen.
In ``reschedule`` mode each poke runs in a new process and subscribes again, so messages
published between pokes are also lost. Keep the default ``poke`` mode with this sensor.

To react to Pub/Sub messages without keeping a worker slot busy, use the
:class:`~airflow.providers.redis.triggers.redis_await_message.AwaitMessageTrigger`; see
:doc:`triggers`.
