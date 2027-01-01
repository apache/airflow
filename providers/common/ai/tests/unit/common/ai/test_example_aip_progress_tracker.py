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

from unittest import mock

import pytest

from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS

if not AIRFLOW_V_3_1_PLUS:
    pytest.skip("The example's approval step needs Airflow 3.1+", allow_module_level=True)

from airflow.providers.common.ai.example_dags import example_aip_progress_tracker as tracker
from airflow.providers.common.ai.example_dags.example_aip_progress_tracker import AIP_SPEC, _read_aip_page

WORDS = "Why Airflow needs this change, and who has asked for it. " * 3
# A page as the wiki renders it, cut down: a status badge with a note after it, people as links, a
# date shown by a macro, code with a comment, and a heading the AIP template doesn't have.
PAGE = {
    "title": "AIP-105: Pluggable Retry Policies",
    "history": {"createdDate": "2026-04-17T21:40:26.000Z"},
    "body": {
        "view": {
            "value": f"""
<h2 id="s">Status</h2>
<table><tbody>
<tr><td><strong>State</strong></td><td><span class="status-macro aui-lozenge">COMPLETED</span> in 3.3</td></tr>
<tr><td>Discussion Thread</td><td><a href="https://lists.apache.org/thread/a">thread</a></td></tr>
<tr><td>Vote Thread</td><td><a href="https://lists.apache.org/thread/b">vote</a></td></tr>
<tr><td>Vote Result Thread</td><td><a href="https://lists.apache.org/thread/c">result</a></td></tr>
<tr><td>Progress Tracking (PR/GitHub Project/Issue Label)</td>
<td><a href="https://github.com/apache/airflow/pull/65474">core</a></td></tr>
<tr><td>Umbrella AIP</td><td><a href="/confluence/pages/1/AIP-72+Task+SDK">AIP-72 Task SDK</a></td></tr>
<tr><td>Date Created</td><td><span data-macro-name="timestamp">Apr 17, 2026</span></td></tr>
<tr><td>Version Released</td><td>3.3.0</td></tr>
<tr><td>Authors</td><td><a class="confluence-userlink user-mention" href="/confluence/display/~a">A Person</a>
<a class="confluence-userlink user-mention" href="/confluence/display/~b">B Person</a></td></tr>
</tbody></table>
<h1><span>Motivation</span></h1><p>{WORDS}</p>
<pre class="syntaxhighlighter-pre"># a comment, not a heading
policy = RetryPolicy()</pre>
<h2>Current workarounds</h2><p>{WORDS}</p>
<h1>Execution flow</h1><p>{WORDS}</p>
<h1>Considerations</h1><p>{WORDS}</p>
"""
        }
    },
}


def test_an_aip_page_is_read_for_the_spec():
    document = _read_aip_page(105, PAGE)

    assert document["metadata"] == {
        "aip_number": 105,
        "title": "AIP-105: Pluggable Retry Policies",
        "state": "Completed",
        "authors": ["A Person", "B Person"],
        "date_created": [],
        "page_created": "2026-04-17",
        "discussion_thread": ["https://lists.apache.org/thread/a"],
        "vote_thread": ["https://lists.apache.org/thread/b"],
        "vote_result_thread": ["https://lists.apache.org/thread/c"],
        "progress_tracking": ["https://github.com/apache/airflow/pull/65474"],
        "version_released": "3.3.0",
        "umbrella_aip": [72],
    }
    [result] = AIP_SPEC.check([document]).results
    assert [(p.kind, p.about) for p in result.problems] == [
        ("defaulted", "date_created"),
        ("count", 'What defines this AIP as "done"?'),
    ]
    assert [r.values for r in result.related if r.relation == "umbrella"] == [{"aip_number": 72}]
    [motivation] = AIP_SPEC.find_sections(document["text"])["Motivation"]
    assert "# a comment, not a heading" in motivation
    assert "## Current workarounds" in motivation
    assert "Execution flow" not in motivation


def test_an_aip_without_a_wiki_page_is_reported():
    gather = tracker.example_aip_progress_tracker().get_task("gather_aip_evidence").python_callable
    with (
        mock.patch.object(tracker, "_confluence_rest_get", autospec=True, return_value={"results": []}),
        mock.patch.object(tracker, "_github_api_get", autospec=True, return_value={}),
        mock.patch.object(tracker.time, "sleep", autospec=True),
    ):
        evidence = gather({"aip_number": 9999, "title": "AIP-9999"}, [])

    assert evidence["spec_text"] == ""
    assert evidence["spec_gaps"] == ["no wiki page found"]
