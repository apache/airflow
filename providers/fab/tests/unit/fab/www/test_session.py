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

import datetime

import pytest
import time_machine
from flask import Flask, session as flask_session
from flask_sqlalchemy import SQLAlchemy

from airflow.providers.fab.www.session import AirflowDatabaseSessionInterface

START_TIME = datetime.datetime(2026, 12, 1, 12, 0, tzinfo=datetime.UTC)


class TestAirflowDatabaseSessionInterface:
    @pytest.fixture(autouse=True)
    def setup_app(self):
        app = Flask(__name__)
        app.secret_key = "test-secret-key"
        app.config["SQLALCHEMY_DATABASE_URI"] = "sqlite://"
        app.config["PERMANENT_SESSION_LIFETIME"] = datetime.timedelta(minutes=30)
        self.db = SQLAlchemy(app)
        self.interface = app.session_interface = AirflowDatabaseSessionInterface(
            app=app, client=self.db, table="session", key_prefix="", use_signer=True
        )

        @app.route("/set/<value>")
        def set_value(value):
            flask_session["key"] = value
            return ""

        @app.route("/delete-row")
        def delete_row():
            flask_session["key"] = "changed"
            self.interface.sql_session_model.query.filter_by(session_id=flask_session.sid).delete()
            self.db.session.commit()
            return ""

        @app.route("/rotate")
        def rotate():
            flask_session.sid = "new-id"
            return ""

        self.app = app
        self.client = app.test_client()
        with time_machine.travel(START_TIME, tick=False):
            self.client.get("/set/initial")

    def get_stored_sessions(self) -> dict[str, tuple[str, datetime.datetime]]:
        with self.app.app_context():
            return {
                row.session_id: (self.interface.serializer.decode(row.data)["key"], row.expiry)
                for row in self.interface.sql_session_model.query.all()
            }

    def test_loaded_session_only_updates_its_own_row(self):
        with time_machine.travel(START_TIME, tick=False):
            self.app.test_client().get("/set/other")
        other = ("other", datetime.datetime(2026, 12, 1, 12, 30))

        with time_machine.travel(START_TIME + datetime.timedelta(minutes=10), tick=False):
            self.client.get("/set/changed")
            assert sorted(self.get_stored_sessions().values()) == [
                ("changed", datetime.datetime(2026, 12, 1, 12, 40)),
                other,
            ]

            self.client.get("/delete-row")
            assert list(self.get_stored_sessions().values()) == [other]

    @time_machine.travel(START_TIME, tick=False)
    def test_session_with_a_new_id_gets_a_new_row(self):
        self.client.get("/rotate")

        assert self.get_stored_sessions()["new-id"][0] == "initial"
