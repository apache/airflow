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
"""
The Python sidecar of a language SDK runtime.

Some jobs of a language SDK task need Python code that the runtime cannot run, such as the configured XCom
backend. The supervisor runs them in a sidecar process of the task, so the long-lived supervisor process
keeps none of their state. The Dag processor runs a sidecar of its own while it parses a Dag file, for the
values that only Python can resolve, such as an asset URI.

- ``client``: the supervisor side, which queues the calls, and starts, watches and replaces the process.
- ``breaker``: the circuit breaker that stops the client restarting a sidecar that keeps failing.
- ``process``: the sidecar process, which runs the calls of its jobs, and the supervisor's handle on it.
- ``comms``: the messages between the two.
- ``app``: the router of each job, and the app that a sidecar builds from them.
- ``context``: what the sidecar hands each handler.
- ``jobs``: one module per job, each a set of calls and the handlers that run them.
- ``task``: the sidecar of a task, with the jobs it runs.
- ``parse``: the sidecar of a Dag file parse, with the jobs it runs.
"""
