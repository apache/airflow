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
What the Timetable designer page saves: named schedules and the holiday list, two JSON documents.

  schedules   {"schedules": {name: {timezone, observe_dst, times, rule, skip_holidays, ...}}}
  holidays    {"holidays": [{name, rule}, ...]}      (rules, see holiday_rules.py)

Where they are kept (``[calendarmanager] store``):

  database (the default)  two Airflow Variables in the metadata database, `timetable_designer_schedules` and
                          `timetable_designer_holidays`. Nothing to mount and nothing in Git. The API server and the
                          scheduler read the Variable table directly. Airflow 3 blocks direct database access while
                          a Dag file is parsed (Dag processor) and in tasks (workers), so there the Variables are read
                          through the Task SDK, which asks the Dag processor or the execution API. Writes come only
                          from the page (API server), as one locked read-modify-write transaction.
  files                   custom_schedules.json / custom_holidays.json in the data directory (paths.py), written
                          atomically under a lock. Chosen when ``data_dir`` is set and ``store``
                          is not; every Airflow component must mount that directory.

A Dag refers to a schedule by name (`NamedScheduleTimetable("month_end_close")`); the timetable reads the saved definition
and holiday rules on every evaluation (a process re-reads the database at most every ``[calendarmanager] refresh_seconds``,
5 by default), so a change made in the UI reaches the Dag without deploying code.
"""

from __future__ import annotations

import calendar
import contextlib
import datetime
import json
import logging
import os
import re
import tempfile
import threading
import time
from collections.abc import Callable, Hashable
from typing import Any

from airflow.providers.calendarmanager.timetables import holiday_rules, settings, zones
from airflow.providers.calendarmanager.timetables.paths import scheduling_dir

log = logging.getLogger(__name__)

try:  # POSIX only; Airflow runs on Linux
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

SCHEDULES_FILE = "custom_schedules.json"
HOLIDAYS_FILE = "custom_holidays.json"
BACKENDS = ("database", "files")
FILES = {"schedules": SCHEDULES_FILE, "holidays": HOLIDAYS_FILE}
VARIABLES = {"schedules": "timetable_designer_schedules", "holidays": "timetable_designer_holidays"}
VARIABLE_DESCRIPTIONS = {
    "schedules": "Timetable designer: the saved schedules. Edit them on Browse > Timetable designer.",
    "holidays": "Timetable designer: the holiday rules. Edit them on Browse > Timetable designer.",
}
BLOCKED_DB_PREFIX = "airflow-db-not-allowed"  # what Airflow 3 sets the connection to where it blocks the ORM
NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$")
RULE_TYPES = ("dates", "weekly", "monthly", "business")
MAX_DATES = 3660
MAX_TIMES = 24
MAX_SLOTS_PER_DAY = 288  # every 5 minutes for 24 hours
DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


class ScheduleError(ValueError):
    """A schedule (or holiday list) that cannot be saved; the message says what is wrong."""


class ScheduleNotFound(KeyError):
    """No schedule of that name is saved."""

    pass


# -- files ------------------------------------------------------------------------------------------------------------


def write_json_atomic(path: str, doc: dict) -> None:
    """Write `doc` so that readers see either the old or the new content, never a partial file; keeps the permissions."""
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".tmp-", suffix=".json")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(doc, f, separators=(",", ":"), sort_keys=True)
        # mkstemp creates the file 0600; the scheduler and Dag processor may run as another user than the API server
        import stat

        os.chmod(tmp, stat.S_IMODE(os.stat(path).st_mode) if os.path.exists(path) else 0o644)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
        raise


@contextlib.contextmanager
def _locked(directory: str):
    """Serialise read-modify-write cycles (several API workers, or the API and a script)."""
    os.makedirs(directory, exist_ok=True)
    handle = open(os.path.join(directory, ".timetable-designer.lock"), "a")
    try:
        if fcntl:
            fcntl.flock(handle, fcntl.LOCK_EX)
        yield
    finally:
        if fcntl:
            fcntl.flock(handle, fcntl.LOCK_UN)
        handle.close()


def _read_doc(path: str) -> dict:
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def _now() -> str:
    return datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds")


# -- where the documents are kept -------------------------------------------------------------------------------------


def backend() -> str:
    """'database' or 'files' (see the module docstring)."""
    chosen = settings.store()
    if chosen:
        if chosen not in BACKENDS:
            raise ScheduleError(
                f"[calendarmanager] store must be one of {', '.join(BACKENDS)}; got {chosen!r}."
            )
        return chosen
    return "files" if settings.data_dir() else "database"


def location(kind: str) -> str:
    """Where a document is kept, in words, for messages."""
    if backend() == "files":
        return str(scheduling_dir() / FILES[kind])
    return f"the Airflow Variable {VARIABLES[kind]!r}"


def refresh_seconds() -> float:
    try:
        return max(0.0, float(settings.refresh_seconds()))
    except ValueError:
        return 5.0


def orm_allowed() -> bool:
    """Return whether this process may use the metadata database directly."""
    try:
        from airflow import settings
    except Exception:  # pragma: no cover - only the Task SDK is installed
        return False
    return not str(getattr(settings, "SQL_ALCHEMY_CONN", "") or "").startswith(BLOCKED_DB_PREFIX)


def _variable_row(session, key: str, *, for_update: bool = False):
    from sqlalchemy import select

    from airflow.models.variable import Variable

    query = select(Variable).where(Variable.key == key)
    if for_update:
        query = query.with_for_update()
    return session.scalars(query).first()


@contextlib.contextmanager
def _own_session():
    """
    Open a database session of the store's own.

    A database session of the store's own, on its own connection. Never Airflow's thread-scoped session
    (`create_session`): the timetable is called inside the scheduler's and the Dag processor's transactions, and
    committing or closing their session would detach the objects they are working on.
    """
    from sqlalchemy.orm import Session

    from airflow import settings

    if getattr(settings, "engine", None) is None:
        settings.configure_orm()
    session = Session(bind=settings.engine, expire_on_commit=False)
    try:
        yield session
        session.commit()
    except BaseException:
        session.rollback()
        raise
    finally:
        session.close()


def _variable_text(key: str) -> str | None:
    """Return the Variable's value (decrypted), or None when it does not exist."""
    if orm_allowed():
        with _own_session() as session:
            row = _variable_row(session, key)
            return None if row is None else row.val
    from airflow.sdk import Variable

    return Variable.get(key, default=None)


def _update_variable(kind: str, change: Callable[[dict], dict]) -> None:
    """Read-modify-write the Variable in one transaction, with its row locked (on PostgreSQL and MySQL)."""
    if not orm_allowed():
        raise ScheduleError("Schedules and holidays can only be changed from the Timetable designer page.")
    from sqlalchemy.exc import IntegrityError

    from airflow.models.variable import Variable

    key = VARIABLES[kind]
    for attempt in range(3):
        try:
            with _own_session() as session:
                row = _variable_row(session, key, for_update=True)
                document = _parse(row.val if row is not None else None, kind)
                text = json.dumps(change(document), separators=(",", ":"), sort_keys=True)
                if row is None:
                    session.add(Variable(key=key, val=text, description=VARIABLE_DESCRIPTIONS[kind]))
                else:
                    row.set_val(text)
            return
        except (
            IntegrityError
        ):  # another writer created the Variable first: read theirs and apply the change to it
            if attempt == 2:
                raise


def _parse(text: str | None, kind: str) -> dict:
    if not text:
        return {}
    try:
        document = json.loads(text)
    except ValueError:
        log.error("Ignoring %s: it is not valid JSON.", location(kind))
        return {}
    if not isinstance(document, dict):
        log.error("Ignoring %s: it is not a JSON object.", location(kind))
        return {}
    return document


_text_cache: dict[tuple, tuple[Hashable, str | None, float]] = {}


def _snapshot(kind: str) -> tuple[Hashable, str | None]:
    """Return the stored JSON text of a document and a token that changes with it."""
    if backend() == "files":
        path = str(scheduling_dir() / FILES[kind])
        try:
            token: Hashable = ("files", path, os.stat(path).st_mtime_ns)
        except FileNotFoundError:
            return ("files", path, None), None
        with _cache_lock:
            hit = _text_cache.get(("files", path))
        if hit and hit[0] == token:
            return token, hit[1]
        with open(path) as f:
            text = f.read()
        with _cache_lock:
            _text_cache[("files", path)] = (token, text, 0.0)
        return token, text
    key = VARIABLES[kind]
    now = time.monotonic()
    with _cache_lock:
        hit = _text_cache.get(("database", key))
    if hit and now - hit[2] < refresh_seconds():
        return hit[0], hit[1]
    variable_text = _variable_text(key)
    token = ("database", key, variable_text)
    with _cache_lock:
        _text_cache[("database", key)] = (token, variable_text, now)
    return token, variable_text


def version(kind: str) -> Hashable:
    """Return a token that changes whenever the saved document does."""
    return _snapshot(kind)[0]


def _forget(kind: str) -> None:
    """After a write in this process: read the new content at once instead of after the refresh interval."""
    with _cache_lock:
        _text_cache.pop(("database", VARIABLES[kind]), None)


def _update(kind: str, change: Callable[[dict], dict]) -> None:
    """
    Apply a change to a stored document, serialized against other writers.

    Apply `change` to the stored document, serialised against other writers: threads of this process by a lock,
    other processes by a file lock or the database row lock (`SELECT ... FOR UPDATE`).
    """
    with _write_lock:
        if backend() == "files":
            path = str(scheduling_dir() / FILES[kind])
            with _locked(os.path.dirname(path)):
                write_json_atomic(path, change(_read_doc(path)))
        else:
            _update_variable(kind, change)
        _forget(kind)


_write_lock = threading.Lock()


# -- validation -------------------------------------------------------------------------------------------------------


def _ints(value: Any, low: int, high: int, what: str, *, allow_empty: bool = False) -> list[int]:
    if not isinstance(value, list) or (not value and not allow_empty):
        raise ScheduleError(f"{what} must be a non-empty list.")
    out = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, int) or not low <= item <= high:
            raise ScheduleError(f"{what} must be whole numbers from {low} to {high}; got {item!r}.")
        out.append(item)
    return sorted(set(out))


def _iso_date(value: Any, what: str) -> str:
    try:
        return datetime.date.fromisoformat(str(value)).isoformat()
    except ValueError:
        raise ScheduleError(f"{what}: {value!r} is not a date (YYYY-MM-DD).") from None


def _time(value: Any) -> str:
    match = re.fullmatch(r"([01]\d|2[0-3]):([0-5]\d)", str(value))
    if not match:
        raise ScheduleError(f"Time {value!r} must be HH:MM, 24-hour.")
    return f"{match.group(1)}:{match.group(2)}"


def _minutes(hhmm: str) -> int:
    return int(hhmm[:2]) * 60 + int(hhmm[3:])


def _business_hours(value: Any) -> dict[str, Any] | None:
    """Validate the optional business hours of a schedule."""
    if value in (None, False):
        return None
    if not isinstance(value, dict):
        raise ScheduleError("business_hours must be an object with start, end and every_minutes.")
    start, end = _time(value.get("start")), _time(value.get("end"))
    if _minutes(start) >= _minutes(end):
        raise ScheduleError("Business hours must end after they start.")
    every = value.get("every_minutes")
    if isinstance(every, bool) or not isinstance(every, int) or not 5 <= every <= 720:
        raise ScheduleError("every_minutes must be a whole number from 5 to 720.")
    hours = {"start": start, "end": end, "every_minutes": every}
    if len(business_hour_times(hours)) > MAX_SLOTS_PER_DAY:
        raise ScheduleError(f"At most {MAX_SLOTS_PER_DAY} runs a day.")
    return hours


def business_hour_times(hours: dict[str, Any]) -> list[str]:
    """Return the times of day a business-hours schedule runs."""
    first, last, step = _minutes(hours["start"]), _minutes(hours["end"]), hours["every_minutes"]
    return [f"{m // 60:02d}:{m % 60:02d}" for m in range(first, last + 1, step)]


def run_times(definition: dict[str, Any]) -> list[str]:
    """Return the times of day a schedule runs on each of its days."""
    hours = definition.get("business_hours")
    return business_hour_times(hours) if hours else definition["times"]


def validate_definition(raw: Any) -> dict[str, Any]:
    """Check a schedule and return it in its canonical form. Raises ScheduleError, never anything else."""
    if not isinstance(raw, dict):
        raise ScheduleError("A schedule must be an object.")
    name = raw.get("name")
    if not isinstance(name, str) or not NAME_PATTERN.match(name):
        raise ScheduleError(
            "Name must start with a letter and use only letters, digits, underscore, dot or dash (64 characters at most)."
        )
    timezone = raw.get("timezone", "UTC")
    if not zones.is_valid_zone(timezone):
        raise ScheduleError(
            f"{timezone!r} is not a known time zone (use a name like Europe/Berlin or America/Chicago)."
        )
    observe_dst = raw.get("observe_dst", True)
    if not isinstance(observe_dst, bool):
        raise ScheduleError("observe_dst must be true or false.")
    business_hours = _business_hours(raw.get("business_hours"))
    times = raw.get("times") if business_hours is None else []
    if business_hours is None and (not isinstance(times, list) or not 1 <= len(times) <= MAX_TIMES):
        raise ScheduleError(f"Give 1 to {MAX_TIMES} times of day, or business hours.")
    description = raw.get("description", "")
    if not isinstance(description, str) or len(description) > 500:
        raise ScheduleError("Description must be text of at most 500 characters.")
    skip = raw.get("skip_holidays", False)
    if not isinstance(skip, bool):
        raise ScheduleError("skip_holidays must be true or false.")

    rule_in = raw.get("rule")
    if not isinstance(rule_in, dict) or rule_in.get("type") not in RULE_TYPES:
        raise ScheduleError(f"rule.type must be one of {', '.join(RULE_TYPES)}.")
    kind = rule_in["type"]
    rule: dict[str, Any] = {"type": kind}
    if kind == "dates":
        dates = rule_in.get("dates")
        if not isinstance(dates, list) or not dates:
            raise ScheduleError("Pick at least one day on the calendar.")
        if len(dates) > MAX_DATES:
            raise ScheduleError(f"At most {MAX_DATES} days can be picked.")
        rule["dates"] = sorted({_iso_date(d, "Day") for d in dates})
        if rule["dates"][0] < "2000-01-01" or rule["dates"][-1] > "2100-12-31":
            raise ScheduleError("Days must be between 2000 and 2100.")
    elif kind == "weekly":
        rule["days"] = _ints(rule_in.get("days"), 0, 6, "Days of the week (0 = Monday)")
        rule["week_interval"] = _ints([rule_in.get("week_interval", 1)], 1, 52, "week_interval")[0]
        rule["week_offset"] = _ints([rule_in.get("week_offset", 0)], 0, 51, "week_offset")[0]
    elif kind == "monthly":
        rule["days"] = _ints(rule_in.get("days"), 1, 31, "Days of the month")
        rule["from_end"] = bool(rule_in.get("from_end", False))
    else:  # business
        rule["index"] = _ints(rule_in.get("index"), 1, 23, "Business day numbers")
        rule["from_end"] = bool(rule_in.get("from_end", False))
    if kind in ("monthly", "business"):
        months = rule_in.get("months")
        rule["months"] = _ints(months, 1, 12, "Months", allow_empty=True) if months else []
        if kind == "monthly":
            longest = max(
                (calendar.monthrange(2024, m)[1] for m in (rule["months"] or range(1, 13))), default=31
            )
            if min(rule["days"]) > longest:
                raise ScheduleError(f"Day {min(rule['days'])} never occurs in the chosen months.")

    return {
        "name": name,
        "description": description.strip(),
        "timezone": timezone,
        "observe_dst": observe_dst,
        "times": sorted({_time(t) for t in times or []}),
        "business_hours": business_hours,
        "rule": rule,
        "skip_holidays": skip,
    }


def describe(definition: dict[str, Any]) -> str:
    """One line in words, shown in the UI and as the timetable's summary in the Airflow Dag list."""
    rule = definition["rule"]
    if rule["type"] == "dates":
        days = rule["dates"]
        text = f"{len(days)} picked day{'s' if len(days) != 1 else ''}, {days[0]}" + (
            f" to {days[-1]}" if len(days) > 1 else ""
        )
    elif rule["type"] == "weekly":
        text = "every " + ", ".join(DAY_NAMES[d] for d in rule["days"])
        if rule["week_interval"] > 1:
            text += f" of every {rule['week_interval']} weeks"
    else:
        numbers = rule["days" if rule["type"] == "monthly" else "index"]
        unit = "day" if rule["type"] == "monthly" else "business day"
        text = f"the {', '.join(holiday_rules._ordinal(n) for n in numbers)} {unit}{'s' if len(numbers) > 1 else ''}"
        text += " counted from the end of the month" if rule["from_end"] else " of the month"
        if rule["months"]:
            text += " in " + ", ".join(calendar.month_abbr[m] for m in rule["months"])
    hours = definition.get("business_hours")
    when = (
        f"- every {hours['every_minutes']} minutes from {hours['start']} to {hours['end']}"
        if hours
        else f"at {', '.join(definition['times'])}"
    )
    text += f" {when} {zones.describe_zone(definition['timezone'], definition['observe_dst'])}"
    return text + (", skipping holidays" if definition["skip_holidays"] else "")


# -- schedules --------------------------------------------------------------------------------------------------------

_cache: dict[tuple, Any] = {}
_cache_lock = threading.Lock()


def _cached(kind: str, build: Callable[[dict], Any], *extra: Hashable) -> Any:
    """`build(document)` for the stored document, remembered until the document changes."""
    token, text = _snapshot(kind)
    key = (kind, build.__name__, *extra)
    with _cache_lock:
        hit = _cache.get(key)
        if hit and hit[0] == token:
            return hit[1]
    value = build(_parse(text, kind))
    with _cache_lock:
        _cache[key] = (token, value)
    return value


def schedules_path() -> str:
    """Return the schedules file (files storage)."""
    return str(scheduling_dir() / SCHEDULES_FILE)


def holidays_path() -> str:
    """Return the holidays file (files storage)."""
    return str(scheduling_dir() / HOLIDAYS_FILE)


def _build_schedules(document: dict) -> dict[str, dict]:
    """Return the valid schedules of a document, logging and skipping invalid ones."""
    schedules = {}
    entries = document.get("schedules")
    for name, entry in entries.items() if isinstance(entries, dict) else ():
        try:
            if not isinstance(entry, dict):
                raise ScheduleError("it is not an object")
            definition = validate_definition({**entry, "name": name})
            definition.update(
                {k: entry[k] for k in ("updated_at", "updated_by") if isinstance(entry.get(k), str)}
            )
            schedules[name] = definition
        except ScheduleError as e:
            log.error("Ignoring schedule %r in %s: %s", name, location("schedules"), e)
    return schedules


def list_schedules() -> list[dict[str, Any]]:
    return [dict(d) for _, d in sorted(_cached("schedules", _build_schedules).items())]


def get_schedule(name: str) -> dict[str, Any]:
    try:
        return dict(_cached("schedules", _build_schedules)[name])
    except KeyError:
        shared = (
            "and make sure the scheduler and Dag processor read the same data directory"
            if backend() == "files"
            else "(Browse > Timetable designer in the Airflow UI)"
        )
        raise ScheduleNotFound(
            f"There is no saved schedule named {name!r} in {location('schedules')}. Create it on the Timetable designer "
            f"page {shared}."
        ) from None


def save_schedule(raw: dict[str, Any], user: str = "unknown") -> dict[str, Any]:
    definition = validate_definition(raw)
    stored = {k: v for k, v in definition.items() if k != "name"}
    stored.update(updated_at=_now(), updated_by=user)

    def change(document: dict) -> dict:
        if not isinstance(document.get("schedules"), dict):
            document["schedules"] = {}
        document["schedules"][definition["name"]] = stored
        return document

    _update("schedules", change)
    definition.update(updated_at=stored["updated_at"], updated_by=user)
    return definition


def delete_schedule(name: str) -> None:
    delete_schedules([name])


def delete_schedules(names: Any) -> list[str]:
    """Delete several saved schedules in one write: all of them, or none when any of them does not exist."""
    if (
        not isinstance(names, list)
        or not names
        or len(names) > 500
        or not all(isinstance(n, str) for n in names)
    ):
        raise ScheduleError("Give the names of 1 to 500 saved timetables to delete.")
    wanted = sorted(set(names))

    def change(document: dict) -> dict:
        schedules = document.get("schedules")
        missing = [n for n in wanted if not isinstance(schedules, dict) or n not in schedules]
        if missing:
            listed = ", ".join(repr(n) for n in missing)
            raise ScheduleNotFound(
                f"There is no saved schedule named {listed}."
                if len(missing) == 1
                else f"There are no saved schedules named {listed}."
            )
        if not isinstance(schedules, dict):  # cannot happen: every wanted name was found in it above
            raise ScheduleNotFound(listed)
        for n in wanted:
            del schedules[n]
        return document

    _update("schedules", change)
    return wanted


# -- holidays ---------------------------------------------------------------------------------------------------------


def _build_holidays(document: dict) -> list[dict]:
    try:
        return holiday_rules.validate_holidays(document.get("holidays") or [])
    except holiday_rules.HolidayError as e:
        log.error("Ignoring the holiday list in %s: %s", location("holidays"), e)
        return []


def get_holidays() -> list[dict[str, Any]]:
    """Return the holiday rules, each with how its day is found."""
    return [
        {**h, "kind": holiday_rules.kind_label(h), "how": holiday_rules.describe(h)}
        for h in _cached("holidays", _build_holidays)
    ]


def save_holidays(raw: Any) -> list[dict[str, Any]]:
    """Replace the whole holiday list. An empty list means no holidays: every Monday-Friday is a business day."""
    try:
        holidays = holiday_rules.validate_holidays(raw)
    except holiday_rules.HolidayError as e:
        raise ScheduleError(str(e)) from None
    _update("holidays", lambda _document: {"holidays": holidays})
    return get_holidays()


def _holiday_days_of(year: int) -> Callable[[dict], frozenset]:
    def holiday_days_in(document: dict) -> frozenset[datetime.date]:
        return frozenset(holiday_rules.holiday_dates(_build_holidays(document), year))

    return holiday_days_in


def holiday_days(year: int) -> frozenset[datetime.date]:
    """Return the holidays in `year`, calculated from the rules."""
    return _cached("holidays", _holiday_days_of(year), year)


def holidays_between(start: datetime.date, end: datetime.date) -> list[dict[str, str]]:
    return holiday_rules.expand(_cached("holidays", _build_holidays), start, end)
