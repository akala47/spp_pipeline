"""Sherburne site load (ValueHash, Classic St) from the Voltus telemetry API.

Runs once a minute from the Airflow DAG `scada_sherburne_site`
(dags/scada.py). No browser: one HTTPS GET per run. Also runnable by hand:

    python -m spp.scada.sherburne_site              # one pull, written to mw_updates
    python -m spp.scada.sherburne_site --dry-run    # pull and print, no write

EXTRACT   GET https://api.voltus.co/2022-04-15/telemetry/kw with header
          X-Voltus-API-Key and params site_id, start_time, end_time (UTC,
          start EXCLUSIVE, end INCLUSIVE). Voltus answers with 30-second kW
          intervals under data.sites[].meters[].telemetry[]; each timestamp
          is the interval beginning, and the interval still in progress
          comes back with value null.
TRANSFORM one reading per Central-wall-clock minute: the mean of that
          minute's intervals, kW / 1000 -> MW, half-up to 3 dp, range
          checked. reading_timestamp is the minute's beginning (hh:mm:00).
          A minute is written only once both of its 30-s intervals are in,
          or once it is older than SETTLE_MINUTES (then with what there is),
          so a half-reported minute is not frozen into the table.
LOAD      location SHERBURNE_SITE in mw_updates (spp.scada.common), with
          the idempotent insert. Each run re-reads the last LOOKBACK minutes,
          so a minute Voltus reports late, or a run that was missed, is
          filled in by a later run; minutes already stored are left alone.

Environment (.env):
    VOLTUS_API_KEY              API key                               (required)
    VOLTUS_SITE_ID              Voltus site id             (default 8wn7n5g)
    VOLTUS_METER_ID             only this meter's telemetry  (default: all
                                meters of the site, summed per interval)
    VOLTUS_LOOKBACK_MINUTES     window re-read each run             (default 60)
    VOLTUS_MW_CEIL              upper sanity limit, MW             (default 50)
    SPP_DSN                     Postgres DSN                 (unless --dry-run)
    SPP_HTTP_TIMEOUT / SPP_HTTP_RETRIES   as for the SPP feeds (spp.http)
"""
from __future__ import annotations

import argparse
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal

from ..config import MissingConfiguration, settings
from ..logging_setup import get_logger
from .common import (CENTRAL, Reading, ReadingRejected, check_env,
                     parse_mw_text, record_all)

log = get_logger("spp.scada.sherburne_site")

LOCATION = "SHERBURNE_SITE"
REQUIRED = ("VOLTUS_API_KEY",)

TELEMETRY_URL = "https://api.voltus.co/2022-04-15/telemetry/kw"
DEFAULT_SITE_ID = "8wn7n5g"
INTERVAL_SECONDS = 30           # Voltus telemetry interval for this site
SETTLE_MINUTES = 5              # after this, write a minute even if incomplete


# --------------------------------------------------------------------------- #
# settings
# --------------------------------------------------------------------------- #
def _env(name: str, default: str | None = None) -> str | None:
    value = (os.environ.get(name) or "").strip()
    return value or default


def site_id() -> str:
    return _env("VOLTUS_SITE_ID", DEFAULT_SITE_ID)


def meter_id() -> str | None:
    return _env("VOLTUS_METER_ID")


def lookback_minutes() -> int:
    return int(_env("VOLTUS_LOOKBACK_MINUTES", "60"))


def mw_ceiling() -> float:
    return float(_env("VOLTUS_MW_CEIL", "50"))


# --------------------------------------------------------------------------- #
# EXTRACT
# --------------------------------------------------------------------------- #
def _utc_param(ts: datetime) -> str:
    if ts.tzinfo is None:
        raise ValueError("Voltus times must be timezone-aware")
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fetch_telemetry(start_utc: datetime, end_utc: datetime) -> dict:
    """Raw telemetry JSON for (start_utc, end_utc]. Raises on HTTP errors."""
    from ..http import session

    resp = session().get(
        TELEMETRY_URL,
        headers={"X-Voltus-API-Key": os.environ["VOLTUS_API_KEY"]},
        params={"start_time": _utc_param(start_utc),
                "end_time": _utc_param(end_utc),
                "site_id": site_id()},
        timeout=settings.http_timeout,
    )
    resp.raise_for_status()
    return resp.json()


def parse_intervals(payload: dict, *, meter: str | None = None
                    ) -> dict[datetime, Decimal]:
    """Telemetry JSON -> {interval beginning (aware UTC): kW}.

    Null values (the interval in progress) are dropped. With `meter`, only
    that meter counts; otherwise the site's meters are summed per interval.
    """
    kw: dict[datetime, Decimal] = defaultdict(Decimal)
    for site in (payload.get("data") or {}).get("sites") or []:
        for m in site.get("meters") or []:
            if meter and m.get("meter_id") != meter:
                continue
            for point in m.get("telemetry") or []:
                value = point.get("value")
                if value is None:
                    continue
                units = (point.get("units") or "kw").lower()
                if units != "kw":
                    raise ValueError(f"Voltus telemetry in {units!r}, expected kw")
                ts = datetime.fromisoformat(point["timestamp"].replace("Z", "+00:00"))
                kw[ts.astimezone(timezone.utc)] += Decimal(str(value))
    return dict(kw)


# --------------------------------------------------------------------------- #
# TRANSFORM
# --------------------------------------------------------------------------- #
def to_minute_readings(intervals: dict[datetime, Decimal], *, now_utc: datetime,
                       ceiling: float | None = None) -> list[Reading]:
    """30-s kW intervals -> one MW reading per minute (mean of the minute).

    A minute is kept when all its intervals are in, or when it began at
    least SETTLE_MINUTES before now_utc. A value outside [0, ceiling] MW is
    logged and skipped.
    """
    per_minute: dict[datetime, list[Decimal]] = defaultdict(list)
    for ts, kw in intervals.items():
        per_minute[ts.replace(second=0, microsecond=0)].append(kw)

    full = 60 // INTERVAL_SECONDS
    settled_before = now_utc - timedelta(minutes=SETTLE_MINUTES)
    readings: list[Reading] = []
    for minute, values in sorted(per_minute.items()):
        if len(values) < full and minute > settled_before:
            continue        # the rest of this minute may still come
        mw_text = str(sum(values) / len(values) / 1000)
        try:
            mw = parse_mw_text(mw_text, floor=0, ceiling=ceiling)
        except ReadingRejected as exc:
            log.warning(f"{LOCATION} {minute.isoformat()} skipped: {exc}",
                        extra={"event": "scada.reading_rejected",
                               "location": LOCATION, "error": str(exc)})
            continue
        readings.append(Reading.from_aware(LOCATION, minute, mw))
    return readings


# --------------------------------------------------------------------------- #
# one run
# --------------------------------------------------------------------------- #
def pull(now_utc: datetime | None = None) -> list[Reading]:
    """Fetch the lookback window and return its per-minute readings."""
    now_utc = now_utc or datetime.now(timezone.utc)
    start = now_utc - timedelta(minutes=lookback_minutes())
    payload = fetch_telemetry(start, now_utc)
    intervals = parse_intervals(payload, meter=meter_id())
    return to_minute_readings(intervals, now_utc=now_utc, ceiling=mw_ceiling())


def run_once() -> dict:
    """One pull for the Airflow DAG. Raises when no reading came back."""
    check_env(*REQUIRED, "SPP_DSN")
    readings = pull()
    if not readings:
        raise RuntimeError(
            f"Voltus returned no Sherburne site load in the last "
            f"{lookback_minutes()} minutes (site {site_id()})")
    latest = readings[-1]
    inserted = record_all(readings)
    return {"location": LOCATION, "readings": len(readings), "inserted": inserted,
            "latest_reading_timestamp": latest.reading_timestamp.isoformat(),
            "latest_mw": str(latest.mw_reading)}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m spp.scada.sherburne_site")
    ap.add_argument("--dry-run", action="store_true", help="pull and print, no write")
    args = ap.parse_args(argv)
    try:
        if not args.dry_run:
            print(run_once())
            return 0
        check_env(*REQUIRED)
    except MissingConfiguration as exc:
        log.error(str(exc))
        return 2
    for r in pull():
        print(f"{r.reading_timestamp:%Y-%m-%d %H:%M} CT  {r.timestamp_id}  "
              f"{r.mw_reading} MW  (dry run, not written)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
