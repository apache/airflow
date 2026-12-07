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
"""The API of the Schedule calendar page: behaviour, permissions, and that it can never write outside the data dir."""

from __future__ import annotations

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from airflow.providers.calendarmanager.plugins.designer import api


class User:
    def __init__(self, name="test_user"):
        self._name = name

    def get_name(self):
        return self._name


@pytest.fixture
def client(volume, monkeypatch):
    """The app as an editor sees it (login and permission replaced; they are tested separately below)."""
    app = api.create_app()
    app.dependency_overrides[api.read_access] = lambda: User()
    app.dependency_overrides[api.write_access] = lambda: User()
    monkeypatch.setattr(api, "can_edit", lambda user: True)
    return TestClient(app)


WEEKDAYS = {
    "name": "weekdays",
    "timezone": "America/Chicago",
    "times": ["08:00"],
    "rule": {"type": "weekly", "days": [0, 1, 2, 3, 4]},
}
THANKSGIVING = {"name": "Thanksgiving", "rule": {"type": "nth_weekday", "month": 11, "weekday": 3, "nth": 4}}
CHRISTMAS = {
    "name": "Christmas",
    "rule": {"type": "fixed", "month": 12, "day": 25, "observance": "next_weekday"},
}


def test_info_says_where_things_are_saved_and_who_may_edit(client, volume):
    from airflow.providers.calendarmanager.timetables import store

    body = client.get("/api/info").json()
    assert body["user"] == "test_user"
    assert body["can_edit"] is True
    assert body["shared_storage"] is True
    assert body["storage"] == store.backend()
    expected = (
        str(volume)
        if store.backend() == "files"
        else "the table 'calendarmanager_schedule' in the Airflow metadata database"
    )
    assert body["stored_in"] == expected


def test_save_list_get_delete(client):
    assert client.get("/api/schedules").json() == {"schedules": []}
    saved = client.put("/api/schedules/weekdays", json=WEEKDAYS)
    assert saved.status_code == 200
    assert saved.json()["updated_by"] == "test_user"
    assert saved.json()["description_text"].startswith("every Monday")
    assert [s["name"] for s in client.get("/api/schedules").json()["schedules"]] == ["weekdays"]
    assert client.get("/api/schedules/weekdays").json()["times"] == ["08:00"]
    assert client.delete("/api/schedules/weekdays").json() == {"deleted": "weekdays"}
    assert client.get("/api/schedules/weekdays").status_code == 404
    assert client.delete("/api/schedules/weekdays").status_code == 404


def test_bad_input_is_a_422_with_the_reason(client):
    bad = {**WEEKDAYS, "times": ["8am"]}
    response = client.put("/api/schedules/weekdays", json=bad)
    assert response.status_code == 422
    assert "HH:MM" in response.json()["detail"]
    assert (
        client.put("/api/schedules/other_name", json=WEEKDAYS).status_code == 422
    )  # name must match the URL
    assert (
        client.put(
            "/api/schedules/weekdays", content="not json", headers={"content-type": "application/json"}
        ).status_code
        == 422
    )


def test_a_name_cannot_reach_outside_the_data_directory(client, volume, tmp_path):
    for hostile in ("../evil", "a/b", "..", ".hidden", "x;rm -rf"):
        response = client.put(f"/api/schedules/{hostile}", json={**WEEKDAYS, "name": hostile})
        assert response.status_code in (404, 405, 422)
    assert sorted(p.name for p in (tmp_path).iterdir()) == ["volume"]
    assert not (volume.parent / "evil").exists()


def test_holidays_can_be_saved_read_and_emptied(client):
    assert client.get("/api/holidays").json() == {"holidays": []}  # none until someone adds some
    saved = client.put("/api/holidays", json={"holidays": [THANKSGIVING, CHRISTMAS]}).json()["holidays"]
    assert [(h["name"], h["kind"], h["how"]) for h in saved] == [
        ("Thanksgiving", "Calculated", "Calculated: the 4th Thursday of November"),
        (
            "Christmas",
            "Fixed date",
            "Fixed date: December 25 every year; a weekend day moves to the following Monday",
        ),
    ]
    assert client.get("/api/holidays").json()["holidays"] == saved
    bad = client.put(
        "/api/holidays", json={"holidays": [{"name": "x", "rule": {"type": "fixed", "month": 2, "day": 30}}]}
    )
    assert bad.status_code == 422
    assert "has no day 30" in bad.json()["detail"]
    assert client.get("/api/holidays").json()["holidays"] == saved  # a bad list changes nothing
    assert client.put("/api/holidays", json={"holidays": []}).json() == {"holidays": []}


def test_preview_returns_the_run_days_and_next_runs_without_saving(client):
    body = {"definition": {**WEEKDAYS, "name": ""}, "start": "2026-12-01", "end": "2026-12-14", "count": 3}
    result = client.post("/api/preview", json=body).json()
    assert result["run_days"] == ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07", "2026-12-08",
                                  "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14"]  # fmt: skip
    assert len(result["next_runs"]) == 3
    assert result["next_runs"][0].endswith(("-06:00", "-05:00"))
    assert result["description_text"].startswith("every Monday")
    assert client.get("/api/schedules").json() == {"schedules": []}


def test_preview_of_picked_days_and_of_utc(client):
    body = {
        "definition": {"timezone": "UTC", "times": ["14:00"], "rule": {"type": "dates", "dates": ["2026-12-03", "2027-01-05"]}},
        "start": "2026-12-01", "end": "2026-12-31", "count": 2,
    }  # fmt: skip
    result = client.post("/api/preview", json=body).json()
    assert result["run_days"] == ["2026-12-03"]
    assert all(r.endswith("+00:00") for r in result["next_runs"])


@pytest.mark.parametrize(
    "body",
    [
        {"definition": WEEKDAYS, "start": "2026-12-14", "end": "2026-12-01"},
        {"definition": WEEKDAYS, "start": "2026-01-01", "end": "2028-01-01"},
        {"definition": WEEKDAYS, "start": "nope", "end": "2026-12-01"},
        {"start": "2026-12-01", "end": "2026-12-02"},
        {"definition": {**WEEKDAYS, "times": []}, "start": "2026-12-01", "end": "2026-12-02"},
        *(
            {"definition": WEEKDAYS, "start": "2026-12-01", "end": "2026-12-02", "count": bad}
            for bad in ("", "8", 1.5, None, True, [8])
        ),
    ],
)
def test_bad_preview_requests_are_refused(client, body):
    assert client.post("/api/preview", json=body).status_code == 422


def test_the_bundle_is_served_without_a_login_and_everything_else_needs_one(volume, monkeypatch):
    app = api.create_app()
    protected, public = [], []
    for route in app.routes:
        path = getattr(route, "path", "")
        if not path.startswith(("/api", "/static")):
            continue
        calls = {d.call for d in route.dependant.dependencies} if hasattr(route, "dependant") else set()
        (protected if calls & {api.read_access, api.write_access} else public).append(path)
    assert public == ["/static/main.js"]
    assert (
        len(protected) == 15
    )  # info, zones, list/get/put/delete, bulk delete, all timetables, holidays get/put, catalog, days, expand, describe, preview
    writers = {
        route.path
        for route in app.routes
        if hasattr(route, "dependant") and api.write_access in {d.call for d in route.dependant.dependencies}
    }
    assert writers == {
        "/api/schedules/{name}",
        "/api/schedules/delete",
        "/api/holidays",
    }  # PUT and DELETE, bulk delete


def test_changing_things_needs_the_variable_edit_permission(monkeypatch):
    class Manager:
        def __init__(self, allowed):
            self.allowed, self.calls = allowed, []

        def is_authorized_variable(self, *, method, user, details=None):
            self.calls.append(method)
            return self.allowed

    viewer = Manager(False)
    monkeypatch.setattr(api, "get_auth_manager", lambda: viewer)
    with pytest.raises(HTTPException) as denied:
        api.write_access(User("viewer"))
    assert denied.value.status_code == 403
    assert viewer.calls == ["PUT"]
    editor = Manager(True)
    monkeypatch.setattr(api, "get_auth_manager", lambda: editor)
    assert api.write_access(User("editor")).get_name() == "editor"

    class Broken:
        def is_authorized_variable(self, **_):
            raise RuntimeError("auth manager down")

    monkeypatch.setattr(api, "get_auth_manager", lambda: Broken())
    assert api.can_edit(User()) is False  # an auth manager that cannot answer never grants access


def test_a_missing_bundle_says_how_to_build_it(client, monkeypatch, tmp_path):
    monkeypatch.setattr(api, "BUNDLE", tmp_path / "nope.js")
    response = client.get("/static/main.js")
    assert response.status_code == 404
    assert "npm run build" in response.json()["detail"]


def test_the_plugin_registers_the_page_the_api_and_the_four_timetables():
    from airflow.providers.calendarmanager.plugins.timetable_designer import TimetableDesignerPlugin as Plugin

    assert Plugin.name == "Timetable designer"
    assert {t.__name__ for t in Plugin.timetables} == {
        "ValidDayTimetable",
        "WeekDayTimetable",
        "BusinessDayTimetable",
        "NamedScheduleTimetable",
    }
    assert Plugin.fastapi_apps[0]["url_prefix"] == "/timetable-designer"
    react = Plugin.react_apps[0]
    assert react["bundle_url"] == "/timetable-designer/static/main.js"
    assert react["url_route"] == "timetable-designer"


def test_the_time_zone_dropdown_lists_every_zone_and_whether_it_has_dst(client):
    zones = {z["name"]: z for z in client.get("/api/zones").json()["zones"]}
    assert len(zones) > 300
    assert "UTC" in zones
    assert zones["America/Chicago"] == {
        "name": "America/Chicago",
        "offset": "UTC-06:00",
        "observes_dst": True,
    }
    assert zones["Asia/Tokyo"] == {"name": "Asia/Tokyo", "offset": "UTC+09:00", "observes_dst": False}


def test_the_common_holiday_definitions_are_offered_but_not_applied(client):
    catalog = client.get("/api/holidays/catalog").json()["catalog"]
    thanksgiving = next(h for h in catalog if h["name"] == "Thanksgiving Day")
    assert thanksgiving["region"] == "United States"
    assert thanksgiving["kind"] == "Calculated"
    assert thanksgiving["how"] == "Calculated: the 4th Thursday of November"
    assert {h["kind"] for h in catalog} == {"Fixed date", "Calculated"}
    assert client.get("/api/holidays").json() == {"holidays": []}  # offering them added nothing


def test_the_days_the_holiday_rules_produce_in_a_range(client):
    client.put("/api/holidays", json={"holidays": [THANKSGIVING, CHRISTMAS]})
    days = client.get("/api/holidays/days", params={"start": "2026-11-01", "end": "2027-12-31"}).json()[
        "days"
    ]
    assert days == [
        {"date": "2026-11-26", "name": "Thanksgiving"}, {"date": "2026-12-25", "name": "Christmas"},
        {"date": "2027-11-25", "name": "Thanksgiving"}, {"date": "2027-12-27", "name": "Christmas"},  # 25 Dec 2027: a Saturday
    ]  # fmt: skip
    assert (
        client.get("/api/holidays/days", params={"start": "2026-12-01", "end": "2026-11-01"}).status_code
        == 422
    )
    assert (
        client.get("/api/holidays/days", params={"start": "2026-01-01", "end": "2029-01-01"}).status_code
        == 422
    )
    assert client.get("/api/holidays/days", params={"start": "x", "end": "2026-11-01"}).status_code == 422


def test_a_holiday_being_edited_is_explained_with_its_next_dates(client, monkeypatch):
    import datetime as dt

    class FixedToday(dt.date):
        @classmethod
        def today(cls):
            return cls(2026, 11, 20)

    monkeypatch.setattr(api.datetime, "date", FixedToday)
    good_friday = {"name": "Good Friday", "rule": {"type": "easter", "offset": -2}}
    result = client.post("/api/holidays/describe", json={"holiday": good_friday}).json()
    assert result["kind"] == "Calculated"
    assert result["how"] == "Calculated from Western Easter: 2 days before Easter Sunday"
    assert result["next_dates"][:2] == [
        {"date": "2027-03-26", "name": "Good Friday", "weekday": "Friday"},
        {"date": "2028-04-14", "name": "Good Friday", "weekday": "Friday"},
    ]
    bad = client.post(
        "/api/holidays/describe",
        json={"holiday": {"name": "x", "rule": {"type": "nth_weekday", "month": 1, "weekday": 0, "nth": 9}}},
    )
    assert bad.status_code == 422
    assert "nth must be" in bad.json()["detail"]
    assert client.get("/api/holidays").json() == {"holidays": []}  # explaining saves nothing


def test_preview_honours_the_zone_and_the_dst_choice(client):
    base = {
        "times": ["08:00"],
        "rule": {"type": "dates", "dates": ["2099-07-01"]},
        "timezone": "Europe/Berlin",
    }
    ask = lambda observe: client.post(
        "/api/preview",
        json={
            "definition": {**base, "observe_dst": observe},
            "start": "2099-06-01",
            "end": "2099-07-31",
            "count": 1,
        },
    ).json()
    with_dst, without = ask(True), ask(False)
    assert with_dst["run_days"] == without["run_days"] == ["2099-07-01"]
    assert with_dst["next_runs"] == ["2099-07-01T08:00:00+02:00"]  # summer time
    assert without["next_runs"] == ["2099-07-01T08:00:00+01:00"]  # standard time all year
    assert without["description_text"].endswith("Europe/Berlin (standard time all year, UTC+01:00)")


def test_preview_skips_holidays_from_the_rules(client):
    client.put("/api/holidays", json={"holidays": [THANKSGIVING]})
    body = {"definition": {"times": ["08:00"], "timezone": "UTC", "rule": {"type": "weekly", "days": [3]}, "skip_holidays": True},
            "start": "2026-11-01", "end": "2026-11-30"}  # fmt: skip
    assert client.post("/api/preview", json=body).json()["run_days"] == [
        "2026-11-05",
        "2026-11-12",
        "2026-11-19",
    ]


def test_an_unsaved_holiday_list_can_be_shown_on_the_calendar(client):
    body = {"holidays": [THANKSGIVING], "start": "2026-11-01", "end": "2026-11-30"}
    assert client.post("/api/holidays/expand", json=body).json() == {
        "days": [{"date": "2026-11-26", "name": "Thanksgiving"}]
    }
    assert client.get("/api/holidays").json() == {"holidays": []}  # nothing saved
    assert client.post("/api/holidays/expand", json={**body, "holidays": [{"name": "x"}]}).status_code == 422
    assert client.post("/api/holidays/expand", json={**body, "end": "2030-01-01"}).status_code == 422


def test_preview_of_business_hours(client):
    body = {"definition": {"timezone": "UTC", "times": [], "business_hours": {"start": "09:00", "end": "11:00", "every_minutes": 60},
                           "rule": {"type": "dates", "dates": ["2099-01-05"]}}, "start": "2099-01-01", "end": "2099-01-31", "count": 5}  # fmt: skip
    result = client.post("/api/preview", json=body).json()
    assert result["next_runs"] == [
        "2099-01-05T09:00:00+00:00",
        "2099-01-05T10:00:00+00:00",
        "2099-01-05T11:00:00+00:00",
    ]
    assert (
        result["description_text"]
        == "1 picked day, 2099-01-05 - every 60 minutes from 09:00 to 11:00 UTC (UTC+00:00, no daylight saving time)"
    )


# -- the "All timetables" tab -----------------------------------------------------------------------------------------


def test_several_timetables_are_deleted_together_or_not_at_all(client):
    for name in ("a_one", "b_two", "c_three"):
        client.put(f"/api/schedules/{name}", json={**WEEKDAYS, "name": name})
    refused = client.post("/api/schedules/delete", json={"names": ["a_one", "nope"]})
    assert refused.status_code == 404
    assert "'nope'" in refused.json()["detail"]
    assert [s["name"] for s in client.get("/api/schedules").json()["schedules"]] == [
        "a_one",
        "b_two",
        "c_three",
    ]  # none deleted
    assert client.post("/api/schedules/delete", json={"names": ["c_three", "a_one"]}).json() == {
        "deleted": ["a_one", "c_three"]
    }
    assert [s["name"] for s in client.get("/api/schedules").json()["schedules"]] == ["b_two"]
    for bad in ({}, {"names": []}, {"names": "b_two"}, {"names": [1]}):
        assert client.post("/api/schedules/delete", json=bad).status_code == 422


def test_deleting_needs_the_edit_permission():
    app = api.create_app()
    writers = {
        r.path
        for r in app.routes
        if hasattr(r, "dependant") and api.write_access in {d.call for d in r.dependant.dependencies}
    }
    assert "/api/schedules/delete" in writers
    readers = {
        r.path
        for r in app.routes
        if hasattr(r, "dependant") and api.read_access in {d.call for d in r.dependant.dependencies}
    }
    assert "/api/timetables" in readers


def test_all_timetables_names_only_the_dags_the_user_may_read(client, monkeypatch):
    client.put("/api/schedules/weekdays", json=WEEKDAYS)
    client.put("/api/schedules/unused", json={**WEEKDAYS, "name": "unused"})
    found = {
        "named": {
            "weekdays": [{"dag_id": "mine", "is_paused": False}, {"dag_id": "secret", "is_paused": True}],
            "deleted_one": [{"dag_id": "orphan", "is_paused": False}],
        },
        "code": [{"dag_id": "legacy", "is_paused": False, "timetable": "WeekDayTimetable", "summary": "s"},
                 {"dag_id": "secret_legacy", "is_paused": False, "timetable": "ValidDayTimetable", "summary": "s"}],
        "code_listed": True,
    }  # fmt: skip
    monkeypatch.setattr(api.usage, "timetable_usage", lambda: found)
    monkeypatch.setattr(api, "readable_dag_ids", lambda user: {"mine", "orphan", "legacy"})
    body = client.get("/api/timetables").json()
    by_name = {t["name"]: t for t in body["timetables"]}
    assert by_name["weekdays"]["dags"] == [{"dag_id": "mine", "is_paused": False}]
    assert by_name["weekdays"]["hidden_dags"] == 1
    assert by_name["unused"]["dags"] == []
    assert by_name["unused"]["hidden_dags"] == 0
    assert by_name["weekdays"]["description_text"].startswith("every Monday")
    assert body["missing"] == [
        {"name": "deleted_one", "dags": [{"dag_id": "orphan", "is_paused": False}], "hidden_dags": 0}
    ]
    assert [d["dag_id"] for d in body["code"]] == ["legacy"]
    assert body["usage_error"] is None


def test_all_timetables_still_lists_them_when_the_dag_table_cannot_be_read(client, monkeypatch):
    client.put("/api/schedules/weekdays", json=WEEKDAYS)

    def broken():
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(api.usage, "timetable_usage", broken)
    body = client.get("/api/timetables").json()
    assert [t["name"] for t in body["timetables"]] == ["weekdays"]
    assert "database unavailable" in body["usage_error"]


def test_a_user_whose_dag_permissions_cannot_be_read_sees_no_dag_names(monkeypatch):
    class Broken:
        def get_authorized_dag_ids(self, **_):
            raise RuntimeError("auth manager down")

    monkeypatch.setattr(api, "get_auth_manager", lambda: Broken())
    assert api.readable_dag_ids(User()) == set()


@pytest.mark.parametrize(
    ("summary", "name"),
    [
        ("month_end: the last business day of the month at 18:00 UTC", "month_end"),
        ("month_end (not saved)", "month_end"),
        ("0 8 * * 1-5", None),
        ("Weekdays [Mon] at [8:00]", None),
        ("At 08:00: on Monday", None),  # not a timetable name
        (None, None),
    ],
)
def test_the_timetable_name_is_read_from_the_summary_airflow_stores(summary, name):
    assert api.usage.name_in_summary(summary) == name
