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

Redis Operators
===============

.. _howto/operator:RedisPublishOperator:

RedisPublishOperator
--------------------

Use the :class:`~airflow.providers.redis.operators.redis_publish.RedisPublishOperator` to publish
a message to a Redis Pub/Sub channel. It connects with the Redis connection given in
``redis_conn_id`` (``redis_default`` by default); see :ref:`howto/connection:redis`.

.. exampleinclude:: /../tests/system/redis/example_redis_publish.py
    :language: python
    :dedent: 4
    :start-after: [START RedisPublishOperator_DAG]
    :end-before: [END RedisPublishOperator_DAG]

``channel``, ``message`` and ``redis_conn_id`` are templated, so you can build the message from
the run context, for example ``message="{{ ds }} load finished"``.

Redis Pub/Sub does not store messages. Only clients that are subscribed to the channel at the
moment the message is published receive it, so start any listener, such as the
:class:`~airflow.providers.redis.sensors.redis_pub_sub.RedisPubSubSensor`, before this task runs.
The operator logs the number of clients that received the message.
