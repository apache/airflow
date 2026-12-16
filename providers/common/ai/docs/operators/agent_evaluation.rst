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

Evaluate candidate agent configurations
=======================================

Use paired held-out predictions to compare a baseline and a proposed
configuration. This operator is a deterministic regression gate for labeled
classification tasks. It does not execute or deploy a candidate itself.

.. code-block:: python

    from airflow.providers.common.ai.operators.agent_evaluation import (
        AgentCandidateEvaluationOperator,
        EvaluationPolicy,
    )

    compare = AgentCandidateEvaluationOperator(
        task_id="compare",
        expected={"case1": "valid", "case2": "invalid"},
        baseline={"case1": "valid", "case2": "valid"},
        candidate={"case1": "valid", "case2": "invalid"},
        baseline_config={"prompt": "classify"},
        candidate_config={"prompt": "classify using validation rules"},
        policy=EvaluationPolicy(min_accuracy_gain=0.1, max_regressions=0),
    )

In a recurring workflow, collect execution results and propose a new prompt
with an agent, run both configurations against held-out cases, then pass the
paired predictions to this operator. Use identical test cases for each.
Only non-secret configuration metadata should be passed in.

The report contains configuration digests, a dataset digest, accuracy,
regressions, improvements and rejection reasons. Pass the report to a branch
task, then an existing human approval task if it passes. Store approved
configurations in a user-managed versioned store; use its prior version for
rollback. An evaluation pass alone does not authorize promotion. Limit
candidate generation and model usage through the existing agent usage limits
and explicit Dag task bounds. Do not reuse the held-out dataset to generate
candidate prompts.

This is the evaluation-gate portion of a self-improvement workflow, not a
persistent configuration store or autonomous improvement controller.
