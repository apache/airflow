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

import jmespath
from chart_utils.helm_template_generator import render_chart


class TestPgbouncerServiceMonitor:
    """Tests PgBouncer ServiceMonitor."""

    TEMPLATE_FILE = "templates/pgbouncer/pgbouncer-servicemonitor.yaml"

    def test_servicemonitor_disabled_by_default(self):
        docs = render_chart(
            values={"pgbouncer": {"enabled": True}},
            show_only=[self.TEMPLATE_FILE],
        )
        assert docs == []

    def test_servicemonitor_not_created_when_pgbouncer_disabled(self):
        docs = render_chart(
            values={"pgbouncer": {"enabled": False, "serviceMonitor": {"enabled": True}}},
            show_only=[self.TEMPLATE_FILE],
        )
        assert docs == []

    def test_servicemonitor_enabled(self):
        docs = render_chart(
            namespace="airflow-ns",
            values={
                "pgbouncer": {
                    "enabled": True,
                    "serviceMonitor": {
                        "enabled": True,
                        "namespace": "monitoring",
                        "interval": "15s",
                        "scrapeTimeout": "5s",
                        "path": "/metrics",
                        "honorLabels": True,
                        "additionalLabels": {"prometheus": "kube-prometheus"},
                    },
                },
            },
            show_only=[self.TEMPLATE_FILE],
        )

        assert len(docs) == 1
        doc = docs[0]
        assert jmespath.search("kind", doc) == "ServiceMonitor"
        assert jmespath.search("metadata.name", doc) == "release-name-pgbouncer"
        assert jmespath.search("metadata.namespace", doc) == "monitoring"
        assert jmespath.search("metadata.labels.prometheus", doc) == "kube-prometheus"
        assert jmespath.search("spec.selector.matchLabels", doc) == {
            "tier": "airflow",
            "component": "pgbouncer",
            "release": "release-name",
        }
        assert jmespath.search("spec.namespaceSelector.matchNames", doc) == ["airflow-ns"]
        assert jmespath.search("spec.endpoints[0]", doc) == {
            "port": "pgb-metrics",
            "interval": "15s",
            "scrapeTimeout": "5s",
            "path": "/metrics",
            "honorLabels": True,
        }
