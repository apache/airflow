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
The FastAPI app behind the Timetable designer page.

The API behind the Timetable designer page: list / save / delete named schedules, edit the holiday rules, look up time
zones and common holiday definitions, preview the run days of a schedule being edited, and serve the page's JavaScript.

Airflow does not authenticate FastAPI apps that plugins add, so every route here depends on the logged-in user:
reading needs any login, changing anything needs the editor permission (the one that allows editing Airflow
Variables). Everything is stored through store.py: in the provider's tables in the metadata database by default.
"""

from __future__ import annotations

import datetime
import functools
import logging
import pathlib
from typing import Annotated, Any

import pendulum
from fastapi import Body, Depends, FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.core_api.security import GetUserDep  # noqa: TC001 - FastAPI resolves it at run time
from airflow.providers.calendarmanager.plugins.designer import usage
from airflow.providers.calendarmanager.timetables import holiday_rules, settings, store, zones
from airflow.providers.calendarmanager.timetables.holiday_catalog import catalog
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable, upcoming_runs
from airflow.providers.calendarmanager.timetables.paths import scheduling_dir

log = logging.getLogger(__name__)

URL_PREFIX = "/timetable-designer"
BUNDLE = pathlib.Path(__file__).resolve().parents[1] / "www" / "dist" / "main.js"
MAX_PREVIEW_DAYS = 400
MAX_HOLIDAY_RANGE_DAYS = 800


def user_name(user: Any) -> str:
    try:
        return str(user.get_name() or "unknown")
    except Exception:
        return "unknown"


def can_edit(user: Any) -> bool:
    """Editing needs the editor level of Airflow's own permissions: the one that allows editing Airflow Variables."""
    try:
        return bool(get_auth_manager().is_authorized_variable(method="PUT", user=user))
    except Exception:  # an auth manager that cannot answer must not grant access
        log.exception("Could not check the edit permission")
        return False


def readable_dag_ids(user: Any) -> set[str]:
    """Return the Dags this user may read; none when the auth manager cannot answer."""
    try:
        return set(get_auth_manager().get_authorized_dag_ids(user=user, method="GET"))
    except Exception:
        log.exception("Could not read which Dags the user may see")
        return set()


def read_access(user: GetUserDep) -> Any:
    return user


def write_access(user: GetUserDep) -> Any:
    if not can_edit(user):
        raise HTTPException(
            403,
            "You need the editor permission (the one for editing Airflow Variables) to change schedules or holidays.",
        )
    return user


# FastAPI's recommended dependency style (as Airflow's own API uses): the dependency is part of the parameter's type.
Reader = Annotated[Any, Depends(read_access)]  # any logged-in user
Writer = Annotated[Any, Depends(write_access)]  # a user with the editor permission
JsonBody = Annotated[dict[str, Any], Body()]


@functools.lru_cache(maxsize=1)
def _zone_catalog_for(year: int) -> list[dict]:
    return zones.zone_catalog(year)


def _described(holiday: dict[str, Any]) -> dict[str, Any]:
    return {**holiday, "kind": holiday_rules.kind_label(holiday), "how": holiday_rules.describe(holiday)}


def _date(value: Any, what: str) -> datetime.date:
    try:
        return datetime.date.fromisoformat(str(value))
    except ValueError:
        raise HTTPException(422, f"{what} must be a date (YYYY-MM-DD).") from None


def create_app() -> FastAPI:
    app = FastAPI(title="Timetable designer", docs_url=None, redoc_url=None, openapi_url=None)

    @app.exception_handler(store.ScheduleError)
    async def _bad(_request, exc: store.ScheduleError):
        return JSONResponse({"detail": str(exc)}, status_code=422)

    @app.exception_handler(holiday_rules.HolidayError)
    async def _bad_holiday(_request, exc: holiday_rules.HolidayError):
        return JSONResponse({"detail": str(exc)}, status_code=422)

    @app.exception_handler(store.ScheduleNotFound)
    async def _missing(_request, exc: store.ScheduleNotFound):
        return JSONResponse({"detail": exc.args[0] if exc.args else "Not found"}, status_code=404)

    @app.get("/static/main.js", include_in_schema=False)
    def bundle():
        # no login: this is only the page's public code, loaded by a script tag; the data below needs a login
        if not BUNDLE.exists():
            raise HTTPException(404, "The page is not built: run `npm run build` in frontend/.")
        return FileResponse(BUNDLE, media_type="text/javascript", headers={"Cache-Control": "no-cache"})

    @app.get("/api/info")
    def info(user: Reader):
        storage = store.backend()
        return {
            "user": user_name(user),
            "can_edit": can_edit(user),
            "storage": storage,
            "stored_in": store.location("schedules") if storage == "database" else str(scheduling_dir()),
            # the database is shared by every Airflow component; a directory only when it was set to a shared volume
            "shared_storage": storage == "database" or bool(settings.data_dir()),
        }

    @app.get("/api/zones")
    def list_zones(_: Reader):
        return {"zones": _zone_catalog_for(datetime.date.today().year)}

    @app.get("/api/schedules")
    def list_schedules(_: Reader):
        return {"schedules": [{**s, "description_text": store.describe(s)} for s in store.list_schedules()]}

    @app.get("/api/schedules/{name}")
    def get_schedule(name: str, _: Reader):
        schedule = store.get_schedule(name)
        return {**schedule, "description_text": store.describe(schedule)}

    @app.put("/api/schedules/{name}")
    def put_schedule(name: str, body: JsonBody, user: Writer):
        if body.get("name") != name:
            raise HTTPException(422, "The name in the body must match the name in the URL.")
        saved = store.save_schedule(body, user=user_name(user))
        return {**saved, "description_text": store.describe(saved)}

    @app.delete("/api/schedules/{name}")
    def delete_schedule(name: str, user: Writer):
        store.delete_schedule(name, user=user_name(user))
        return {"deleted": name}

    @app.post("/api/schedules/delete")
    def delete_schedules(body: JsonBody, user: Writer):
        """Delete several saved timetables at once: all of them, or none if any is missing."""
        return {"deleted": store.delete_schedules(body.get("names"), user=user_name(user))}

    @app.get("/api/timetables")
    def all_timetables(user: Reader):
        """
        List saved timetables and the Dags that use them.

        Every saved timetable with the Dags that use it, Dags naming a timetable that is not saved, and Dags using the
        timetables defined in code. Only Dags the user may read are named; the others are counted.
        """
        store.reload()  # opening the tab reads the database again, not what this process remembers
        saved = store.list_schedules()
        try:
            found, usage_error = usage.timetable_usage(), None
        except Exception as e:  # the list of timetables never depends on the Dag table being readable
            log.exception("Could not read which Dags use which timetable")
            found, usage_error = (
                {"named": {}, "code": [], "code_listed": False},
                f"Could not read which Dags use them: {e}",
            )
        readable = readable_dag_ids(user)

        def split(dags: list[dict]) -> dict[str, Any]:
            shown = [d for d in dags if d["dag_id"] in readable]
            return {"dags": shown, "hidden_dags": len(dags) - len(shown)}

        names = {s["name"] for s in saved}
        return {
            "timetables": [
                {**s, "description_text": store.describe(s), **split(found["named"].get(s["name"], []))}
                for s in saved
            ],
            "missing": [{"name": n, **split(d)} for n, d in sorted(found["named"].items()) if n not in names],
            "code": [d for d in found["code"] if d["dag_id"] in readable],
            "code_listed": found["code_listed"],
            "usage_error": usage_error,
        }

    @app.get("/api/holidays")
    def get_holidays(_: Reader):
        return {"holidays": store.get_holidays()}

    @app.put("/api/holidays")
    def put_holidays(body: JsonBody, user: Writer):
        return {"holidays": store.save_holidays(body.get("holidays"), user=user_name(user))}

    @app.get("/api/holidays/catalog")
    def holiday_catalog(_: Reader):
        return {"catalog": [_described(h) for h in catalog()]}

    @app.get("/api/holidays/days")
    def holiday_days(start: str, end: str, _: Reader):
        """Return the days the saved holiday rules produce between two dates."""
        first, last = _date(start, "start"), _date(end, "end")
        if last < first or (last - first).days > MAX_HOLIDAY_RANGE_DAYS:
            raise HTTPException(422, f"The range must be 0 to {MAX_HOLIDAY_RANGE_DAYS} days.")
        return {"days": store.holidays_between(first, last)}

    @app.post("/api/holidays/expand")
    def expand_holidays(body: JsonBody, _: Reader):
        """Return the days an unsaved holiday list produces between two dates."""
        holidays = holiday_rules.validate_holidays(body.get("holidays"))
        first, last = _date(body.get("start"), "start"), _date(body.get("end"), "end")
        if last < first or (last - first).days > MAX_HOLIDAY_RANGE_DAYS:
            raise HTTPException(422, f"The range must be 0 to {MAX_HOLIDAY_RANGE_DAYS} days.")
        return {"days": holiday_rules.expand(holidays, first, last)}

    @app.post("/api/holidays/describe")
    def describe_holiday(body: JsonBody, _: Reader):
        """How a holiday being edited is found, in words, and its next dates, so the person can check it. Saves nothing."""
        holiday = holiday_rules.validate_holiday(body.get("holiday"))
        today = datetime.date.today()
        upcoming = holiday_rules.expand([holiday], today, today.replace(year=today.year + 6))[:5]
        return {
            **_described(holiday),
            "next_dates": [
                {**d, "weekday": holiday_rules.WEEKDAYS[datetime.date.fromisoformat(d["date"]).weekday()]}
                for d in upcoming
            ],
        }

    @app.post("/api/preview")
    def preview(body: JsonBody, _: Reader):
        """Preview the run days and next run times of an unsaved schedule."""
        draft = body.get("definition")
        if not isinstance(draft, dict):
            raise HTTPException(422, "definition is required.")
        start, end = _date(body.get("start"), "start"), _date(body.get("end"), "end")
        if end < start or (end - start).days > MAX_PREVIEW_DAYS:
            raise HTTPException(422, f"The range must be 0 to {MAX_PREVIEW_DAYS} days.")
        count = body.get("count", 8)
        if isinstance(count, bool) or not isinstance(count, int):
            raise HTTPException(422, "count must be a whole number (1 to 50).")
        count = max(1, min(count, 50))
        definition = store.validate_definition({**draft, "name": draft.get("name") or "preview"})
        timetable = NamedScheduleTimetable(definition["name"], definition=definition)
        run_days, day = [], pendulum.date(start.year, start.month, start.day)
        last = pendulum.date(end.year, end.month, end.day)
        while day <= last:
            found = timetable.get_next_valid_date(day)
            if found is None or found > last:
                break
            run_days.append(found.isoformat())
            day = found.add(days=1)
        return {
            "run_days": run_days,
            "next_runs": upcoming_runs(timetable, count),
            "description_text": store.describe(definition),
        }

    return app
