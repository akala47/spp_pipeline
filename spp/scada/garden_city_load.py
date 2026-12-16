"""Garden City CITY load and its limits from KMEA Glance.

    GC_CITY_LOAD               current load            (green on the display)
    GC_CITY_LOAD_LIMIT         the absolute limit      (red)
    GC_CITY_LOAD_LIMIT_BUFFER  the limit with a buffer (yellow)

Not the site load: that is garden_city.py (GC_JAMESON, GC_LEWIS, GC_TOTAL),
which runs on the VPN device. KMEA Glance is on the internet, so this runs on
the VPS, from the Airflow DAG `scada_garden_city_load` (dags/scada.py).

One CYCLE is one login and GC_CITY_READS readings (default 15), one a minute,
as in sherburne_city.py. The DAG runs one cycle every 15 minutes. If Glance
logs the scraper out during a cycle, or three readings in a row fail, it logs
in again within the same cycle, up to MAX_RELOGINS times. Also runnable by
hand:

    python -m spp.scada.garden_city_load             # log in, one reading, written
    python -m spp.scada.garden_city_load --cycle     # one full cycle
    python -m spp.scada.garden_city_load --reads 3   # a cycle of 3 readings
    python -m spp.scada.garden_city_load --dry-run   # print only, no write
                                                     # (also with the others)

No browser. The Glance display draws its values on a <canvas>, so there is no
element to read; the page gets them as JSON from Data.svc/GetData, and so
does this scraper.

EXTRACT   GET the display page (redirects to Login.aspx), post the login form
          (GC_CITY_USER, GC_CITY_PWD), make sure that the display page comes
          back. For each reading, make sure that the session is still logged
          in, then POST to GetData. `refresh: true` makes the answer
          include each tag's description and unit.
TRANSFORM the three tags in TAGS (MW), half-up to 3 dp, range checked. Found
          by description, not by position. All get the same
          reading_timestamp: the time of the scrape, as in the other
          scrapers. Glance updates a tag only when its value changes, so the
          tag's own time can be old (the load: up to about an hour; the
          limits: weeks). It is used only to reject a load that stopped
          updating. Glance gives times as local wall clock in epoch ms;
          userEpoch is the UTC offset in ms.
LOAD      three rows in mw_updates (spp.scada.common), in one transaction. A
          limit that cannot be read is logged and skipped. Without the load,
          nothing is written and the reading fails. If the database cannot be
          reached, the readings are kept in memory and sent with the next
          write.

TLS: the certificate of glance.kmea.com expired on 2026-05-26. By default the
scraper accepts an expired certificate, for this host only; the issuer and
the host name are still checked, because the login goes over this connection.
When KMEA renews it, set GC_CITY_ALLOW_EXPIRED_CERT=0.

Environment (.env):
    GC_CITY_USER, GC_CITY_PWD    KMEA Glance login                 (required)
    GC_CITY_READS                readings per login              (default 15)
    GC_CITY_READ_INTERVAL        seconds between readings        (default 60)
    GC_CITY_MW_CEIL              upper sanity limit, MW         (default 100)
    GC_CITY_MAX_AGE_MINUTES      reject a load older than this   (default 90)
    GC_CITY_ALLOW_EXPIRED_CERT   1 or 0                            (default 1)
    SPP_DSN                      Postgres DSN            (unless --dry-run)
    SPP_HTTP_TIMEOUT             seconds for each request          (spp.http)
"""
from __future__ import annotations

import argparse
import os
import ssl
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from html.parser import HTMLParser
from urllib.parse import urlsplit

import requests
from requests.adapters import HTTPAdapter

from ..config import MissingConfiguration, settings
from ..logging_setup import get_logger
from .common import (Reading, ReadingRejected, ReadingUnavailable,
                     UnknownLocation, check_env, parse_mw_text, record_all)

log = get_logger("spp.scada.garden_city_load")

LOCATION = "GC_CITY_LOAD"
LIMIT = "GC_CITY_LOAD_LIMIT"
LIMIT_BUFFER = "GC_CITY_LOAD_LIMIT_BUFFER"
REQUIRED = ("GC_CITY_USER", "GC_CITY_PWD")

HOST = "glance.kmea.com"
BASE_URL = f"https://{HOST}/Glance"
VIEWER_URL = f"{BASE_URL}/Viewer.aspx?I=179&RP=1&HN=0"
DATA_URL = f"{BASE_URL}/Services/Data.svc/GetData"

# The request that the display page sends for display 179.
DATA_REQUEST = {"refresh": True, "display": "Garden City", "docID": 179,
                "docTitle": "Garden City", "offset": 0, "scale": 1}

# mw_updates.location -> description of the tag on the display.
TAGS = {
    LOCATION: "Garden City Total Load",
    LIMIT: "Garden City Load Threshold",
    LIMIT_BUFFER: "Garden City Load Alert Threshold",
}
TAG_UNIT = "MW"

USER_FIELD = "M$C$txtUsername"
PASSWORD_FIELD = "M$C$txtPassword"
LOGIN_BUTTON = ("M$C$btnLogin", "Login")

MAX_READ_FAILURES = 3      # failed readings in a row before logging in again
MAX_RELOGINS = 3           # logins after the first, within one cycle
SCHEDULED_CYCLE_SECONDS = 14 * 60 + 30   # no reading after this, per Airflow run

FUTURE_TOLERANCE = timedelta(minutes=2)
# OpenSSL X509_V_FLAG_NO_CHECK_TIME; the ssl module has no name for it.
_NO_CHECK_TIME = 0x200000


class LoginFailed(RuntimeError):
    """Glance did not accept the login, or its login page changed."""


class LoggedOut(RuntimeError):
    """Glance ended the session during a cycle."""


# --------------------------------------------------------------------------- #
# settings
# --------------------------------------------------------------------------- #
def _env(name: str, default: str) -> str:
    return (os.environ.get(name) or "").strip() or default


def reads_per_cycle() -> int:
    return int(_env("GC_CITY_READS", "15"))


def read_interval() -> float:
    return float(_env("GC_CITY_READ_INTERVAL", "60"))


def mw_ceiling() -> float:
    return float(_env("GC_CITY_MW_CEIL", "100"))


def max_age() -> timedelta:
    return timedelta(minutes=float(_env("GC_CITY_MAX_AGE_MINUTES", "90")))


def allow_expired_cert() -> bool:
    return _env("GC_CITY_ALLOW_EXPIRED_CERT", "1").lower() not in ("0", "false", "no")


# --------------------------------------------------------------------------- #
# EXTRACT
# --------------------------------------------------------------------------- #
def ssl_context(*, allow_expired: bool) -> ssl.SSLContext:
    """Normal verification; with allow_expired, only the dates are ignored."""
    ctx = ssl.create_default_context()
    if allow_expired:
        ctx.verify_flags |= _NO_CHECK_TIME
    return ctx


class _GlanceAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        kwargs["ssl_context"] = ssl_context(allow_expired=allow_expired_cert())
        return super().init_poolmanager(*args, **kwargs)


def new_session() -> requests.Session:
    """A session for one cycle. Not spp.http.session(): that one is shared, and
    this one holds login cookies and its own certificate rule."""
    s = requests.Session()
    s.mount(f"https://{HOST}/", _GlanceAdapter())
    return s


class _FormFields(HTMLParser):
    """Hidden inputs and selected <select> options of the login page."""

    def __init__(self) -> None:
        super().__init__()
        self.fields: dict[str, str] = {}
        self.names: set[str] = set()
        self._select: str | None = None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        name = a.get("name")
        if tag == "input" and name:
            self.names.add(name)
            if (a.get("type") or "").lower() == "hidden":
                self.fields[name] = a.get("value") or ""
        elif tag == "select":
            self._select = name
        elif tag == "option" and self._select:
            if "selected" in a or self._select not in self.fields:
                self.fields[self._select] = a.get("value") or ""

    def handle_endtag(self, tag):
        if tag == "select":
            self._select = None


def _is_page(url: str, page: str) -> bool:
    parts = urlsplit(url)
    return (parts.scheme == "https" and parts.hostname == HOST
            and parts.path.lower() == f"/glance/{page}".lower())


def login(s: requests.Session) -> None:
    """Log in; return only when Glance shows the display page.

    Starts from an empty session, so it also works to log in again.
    """
    s.cookies.clear()
    page = s.get(VIEWER_URL, timeout=settings.http_timeout)
    page.raise_for_status()
    form = _FormFields()
    form.feed(page.text)
    if (not _is_page(page.url, "Login.aspx")
            or not {USER_FIELD, PASSWORD_FIELD} <= form.names):
        raise LoginFailed("the Glance login page is not as expected")

    resp = s.post(page.url, timeout=settings.http_timeout, data={
        **form.fields,
        USER_FIELD: os.environ["GC_CITY_USER"],
        PASSWORD_FIELD: os.environ["GC_CITY_PWD"],
        LOGIN_BUTTON[0]: LOGIN_BUTTON[1],
    })
    resp.raise_for_status()
    if not _is_page(resp.url, "Viewer.aspx"):
        raise LoginFailed("Glance did not accept the login; check "
                          "GC_CITY_USER and GC_CITY_PWD")


def check_logged_in(s: requests.Session) -> None:
    """Raise LoggedOut when the display page now leads to the login page."""
    resp = s.get(VIEWER_URL, timeout=settings.http_timeout)
    resp.raise_for_status()
    if not _is_page(resp.url, "Viewer.aspx"):
        raise LoggedOut("Glance logged out (login page shown)")


def fetch_data(s: requests.Session) -> dict:
    resp = s.post(DATA_URL, json=DATA_REQUEST, timeout=settings.http_timeout,
                  headers={"X-Requested-With": "XMLHttpRequest"})
    resp.raise_for_status()
    return resp.json()


# --------------------------------------------------------------------------- #
# TRANSFORM
# --------------------------------------------------------------------------- #
def _tag_value(payload: dict, description: str) -> tuple[Decimal, datetime]:
    """MW value of one tag, and the (UTC) time that Glance last updated it."""
    tags = [t for t in payload.get("tags") or []
            if ((t.get("attributes") or {}).get("desc") or "").strip() == description]
    if not tags:
        raise ReadingUnavailable(f"no tag {description!r} on the Glance display")
    tag = tags[0]
    unit = tag["attributes"].get("engUnits")
    if unit != TAG_UNIT:
        raise ReadingRejected(f"{description!r} is in {unit!r}, expected {TAG_UNIT}")

    tv = tag.get("tagValue") or {}
    if tv.get("isGood") is not True or tv.get("value") is None:
        raise ReadingUnavailable(f"{description!r} has no good value")
    updated_at = (datetime(1970, 1, 1, tzinfo=timezone.utc)
                  + timedelta(milliseconds=tv["timeStamp"] - payload["userEpoch"]))
    # :f because str() of a very small float is '1e-05'.
    return parse_mw_text(f"{tv['value']:f}", floor=0, ceiling=mw_ceiling()), updated_at


def to_readings(payload: dict, *, read_at: datetime
                ) -> tuple[list[Reading], dict[str, Exception]]:
    """GetData JSON -> readings, all at read_at (aware), and the errors."""
    readings: list[Reading] = []
    errors: dict[str, Exception] = {}
    for location, description in TAGS.items():
        try:
            mw, updated_at = _tag_value(payload, description)
            age = read_at - updated_at
            if age < -FUTURE_TOLERANCE or (location == LOCATION and age > max_age()):
                raise ReadingRejected(
                    f"{description!r} was updated at {updated_at.isoformat()}, "
                    f"{age.total_seconds() / 60:.1f} minutes before the scrape")
        except ValueError as exc:       # ReadingUnavailable / ReadingRejected
            errors[location] = exc
            continue
        readings.append(Reading.from_aware(location, read_at, mw))
    return readings, errors


# --------------------------------------------------------------------------- #
# LOAD
# --------------------------------------------------------------------------- #
class Writer:
    """Writes readings; keeps them when the database cannot be reached."""

    def __init__(self, dry_run: bool = False) -> None:
        self.dry_run = dry_run
        self.pending: list[Reading] = []

    def add(self, readings: list[Reading]) -> None:
        if self.dry_run:
            for r in readings:
                print(f"{r.reading_timestamp:%Y-%m-%d %H:%M:%S} CT  {r.timestamp_id}  "
                      f"{r.location}  {r.mw_reading} MW  (dry run, not written)",
                      flush=True)
            return
        self.pending.extend(readings)
        self.flush()

    def flush(self) -> None:
        if not self.pending:
            return
        try:
            record_all(self.pending)
        except UnknownLocation:
            raise
        except Exception as exc:
            log.error(f"{len(self.pending)} reading(s) not written, kept for the "
                      f"next write: {exc}", extra={"event": "scada.write_error"})
            return
        self.pending.clear()


# --------------------------------------------------------------------------- #
# one cycle — same control flow as sherburne_city.run_cycle
# --------------------------------------------------------------------------- #
def read_once(s: requests.Session) -> list[Reading]:
    """The load and the limits that could be read. Raises without the load."""
    check_logged_in(s)
    payload = fetch_data(s)
    readings, errors = to_readings(payload, read_at=datetime.now(timezone.utc))
    for location, exc in errors.items():
        log.warning(f"{location} not read: {exc}",
                    extra={"event": "scada.reading_rejected",
                           "location": location, "error": str(exc)})
    if LOCATION in errors:
        raise errors[LOCATION]
    return readings


def _sleep_until(deadline: float) -> None:
    delay = deadline - time.monotonic()
    if delay > 0:
        time.sleep(delay)


# What one bad reading can raise. UnknownLocation is not here: it is a setup
# error that every reading would repeat.
_READ_ERRORS = (ValueError, KeyError, TypeError, requests.RequestException,
                LoggedOut)


def run_cycle(writer: Writer, *, reads: int | None = None,
              max_seconds: float | None = None) -> int:
    """Log in once, then take `reads` readings, one each interval.

    Logs in again when Glance logs out or MAX_READ_FAILURES readings in a row
    fail, up to MAX_RELOGINS times; the reading that found the problem is
    tried again after the login. With max_seconds, no reading is taken later
    than that many seconds after the start (the Airflow run must end before
    the next one is due).

    Returns the number of good readings. Raises when the first login fails or
    when no reading could be taken.
    """
    t0 = time.monotonic()
    reads = reads_per_cycle() if reads is None else reads
    interval = read_interval()
    good, failures_in_a_row, relogins = 0, 0, 0

    with new_session() as s:

        def log_in_again() -> bool:
            nonlocal relogins
            if relogins >= MAX_RELOGINS:
                return False
            relogins += 1
            log.warning(f"logging in again ({relogins} of {MAX_RELOGINS} this cycle)",
                        extra={"event": "scada.relogin"})
            try:
                login(s)
                return True
            except (LoginFailed, requests.RequestException) as exc:
                log.error(f"logging in again failed: {exc}",
                          extra={"event": "scada.error"})
                return False

        login(s)
        start = time.monotonic()
        for i in range(reads):
            due = start + i * interval
            if max_seconds is not None and due > t0 + max_seconds:
                log.info(f"stopping after {i} readings: the next one is past "
                         f"{max_seconds:g} s")
                break
            if i:
                _sleep_until(due)
            try:
                writer.add(read_once(s))
                good += 1
                failures_in_a_row = 0
                continue
            except _READ_ERRORS as exc:
                failures_in_a_row += 1
                log.error(f"reading {i + 1} of {reads} failed: {exc}",
                          extra={"event": "scada.error", "location": LOCATION})
                if not (isinstance(exc, LoggedOut)
                        or failures_in_a_row >= MAX_READ_FAILURES):
                    continue
            # Logged out, or too many failures: log in again and retry this one.
            if not log_in_again():
                log.error("could not log in again; ending this cycle",
                          extra={"event": "scada.error", "location": LOCATION})
                break
            failures_in_a_row = 0
            try:
                writer.add(read_once(s))
                good += 1
            except _READ_ERRORS as exc:
                failures_in_a_row += 1
                log.error(f"reading {i + 1} of {reads} failed after logging in "
                          f"again: {exc}",
                          extra={"event": "scada.error", "location": LOCATION})

    log.info(f"cycle done: {good} of {reads} readings, {relogins} extra login(s)",
             extra={"event": "scada.cycle", "good": good, "relogins": relogins})
    if not good:
        raise ReadingUnavailable(f"no reading in this cycle of {reads}")
    return good


def run_scheduled_cycle(max_seconds: float = SCHEDULED_CYCLE_SECONDS) -> dict:
    """One cycle for the Airflow DAG `scada_garden_city_load`.

    Writes each reading as it is taken, and ends before the next 15-minute
    run is due. Raises (the run turns red) when a setting is missing, no
    reading was taken, or readings could not be written.
    """
    check_env(*REQUIRED, "SPP_DSN")
    writer = Writer()
    good = run_cycle(writer, max_seconds=max_seconds)
    writer.flush()
    if writer.pending:
        raise RuntimeError(f"{len(writer.pending)} reading(s) not "
                           "written to the database")
    return {"locations": list(TAGS), "readings": good}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m spp.scada.garden_city_load")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--cycle", action="store_true",
                      help="one full cycle (GC_CITY_READS readings); "
                           "without it, one reading")
    mode.add_argument("--reads", type=int, help="a cycle of this many readings")
    ap.add_argument("--dry-run", action="store_true", help="read and print, no write")
    args = ap.parse_args(argv)
    reads = None if args.cycle else (args.reads or 1)
    writer = Writer(args.dry_run)
    try:
        check_env(*REQUIRED, *(() if args.dry_run else ("SPP_DSN",)))
        run_cycle(writer, reads=reads)
        writer.flush()
    except MissingConfiguration as exc:
        log.error(str(exc))
        return 2
    except Exception:
        log.exception("Garden City load scrape failed",
                      extra={"event": "scada.error", "location": LOCATION})
        return 1
    return 1 if writer.pending else 0


if __name__ == "__main__":
    sys.exit(main())
