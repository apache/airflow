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
"""The skill-eval harness that ``dev/skill-evals/eval.py`` runs.

- ``repo``: where the repository is, and running commands in it.
- ``runtimes``: the agent runtimes and the promptfoo provider each one gets.
- ``promptfoo``: the pinned promptfoo, the agent SDKs next to it, and its report.
- ``workspaces``: the folders the agents work in.
- ``hashing``: the hashes of the eval inputs, recorded by ``eval.py`` and checked by ``check_eval_hash.py``.
- ``report``: the text the eval prints.

The modules print nothing themselves. A problem that stops the eval raises
``exceptions.EvalSetupError`` with the message for the user, and ``eval.py`` prints it.
"""

from __future__ import annotations
