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

Agent-assisted failure diagnosis
================================

A diagnosis workflow can use a structured-output LLM task with a bounded
collection of observations. Each observation has a stable evidence ID, a source
and a kind. The Dag author is responsible for collecting authorized and
sanitized observations from task logs, run history, dependencies and runbooks.
The helper masks registered secrets and rejects oversized input.

See the example Dag example_failure_diagnosis.py for a complete
recommendation-only workflow using sample evidence and an existing
pydanticai_default connection.

The model returns a suspected cause, confidence, cited evidence IDs and a
recommendation from a fixed vocabulary. A downstream task rejects unknown
citations and requires an escalation when no evidence is cited. Valid IDs do
not prove the model's interpretation is correct; a human should review it.
No recovery action is executed, and no scheduler or metadata database access
is added. This example does not collect live incidents automatically.
