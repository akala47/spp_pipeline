"""Site load from the Voltus telemetry API: the code that the sites share.

Each site is a VoltusFeed with its own API key, site id and meter id:
spp.scada.sherburne_site and spp.scada.beatrice_site. No browser: one HTTPS
GET per run.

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
LOAD      the feed's location in mw_updates (spp.scada.common), with the
          idempotent insert. Each run re-reads the last LOOKBACK minutes, so
          a minute Voltus reports late, or a run that was missed, is filled
          in by a later run; minutes already stored are left alone.

Environment (.env), for each site (<SITE> = SHERBURNE, BEATRICE):
    VOLTUS_<SITE>_API_KEY       API key
    VOLTUS_<SITE>_SITE_ID       Voltus site id
    VOLTUS_<SITE>_METER_ID      only this meter's telemetry
For all sites:
    VOLTUS_LOOKBACK_MINUTES     window re-read each run             (default 60)
    VOLTUS_MW_CEIL              upper sanity limit, MW             (default 50)
    SPP_DSN                     Postgres DSN                 (unless --dry-run)
    SPP_HTTP_TIMEOUT / SPP_HTTP_RETRIES   as for the SPP feeds (spp.http)
"""
from __future__ import annotations

import argparse
import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from ..config import MissingConfiguration, settings
from ..logging_setup import get_logger
from .common import (Reading, ReadingRejected, check_env, parse_mw_text,
                     record_all)

log = get_logger("spp.scada.voltus")

TELEMETRY_URL = "https://api.voltus.co/2022-04-15/telemetry/kw"
INTERVAL_SECONDS = 30           # Voltus telemetry interval
SETTLE_MINUTES = 5              # after this, write a minute even if incomplete


# --------------------------------------------------------------------------- #
# settings
# --------------------------------------------------------------------------- #
def _env(name: str, default: str | None = None) -> str | None:
    value = (os.environ.get(name) or "").strip()
    return value or default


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


def fetch_telemetry(start_utc: datetime, end_utc: datetime, *,
                    api_key: str, site_id: str) -> dict:
    """Raw telemetry JSON for (start_utc, end_utc]. Raises on HTTP errors."""
    from ..http import session

    resp = session().get(
        TELEMETRY_URL,
        headers={"X-Voltus-API-Key": api_key},
        params={"start_time": _utc_param(start_utc),
                "end_time": _utc_param(end_utc),
                "site_id": site_id},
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
def to_minute_readings(intervals: dict[datetime, Decimal], *, location: str,
                       now_utc: datetime,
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
            log.warning(f"{location} {minute.isoformat()} skipped: {exc}",
                        extra={"event": "scada.reading_rejected",
                               "location": location, "error": str(exc)})
            continue
        readings.append(Reading.from_aware(location, minute, mw))
    return readings


# --------------------------------------------------------------------------- #
# one site
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class VoltusFeed:
    """One Voltus site: where its settings are and which location it writes."""
    location: str                       # scada_locations code
    name: str                           # for messages
    env_prefix: str                     # settings are <env_prefix>_API_KEY, ...
    legacy_prefix: str | None = None    # older names, read when the new are unset
    default_site_id: str | None = None  # None: <env_prefix>_SITE_ID is required
    meter_required: bool = True         # False: no meter id = sum all meters

    def _setting(self, suffix: str) -> str | None:
        value = _env(f"{self.env_prefix}_{suffix}")
        if value is None and self.legacy_prefix:
            value = _env(f"{self.legacy_prefix}_{suffix}")
        return value

    def api_key(self) -> str | None:
        return self._setting("API_KEY")

    def site_id(self) -> str | None:
        return self._setting("SITE_ID") or self.default_site_id

    def meter_id(self) -> str | None:
        return self._setting("METER_ID")

    def check_settings(self) -> None:
        """Raise MissingConfiguration if a required setting is missing."""
        missing = [f"{self.env_prefix}_{suffix}" for suffix, ok in (
            ("API_KEY", self.api_key()),
            ("SITE_ID", self.site_id()),
            ("METER_ID", self.meter_id() or not self.meter_required)) if not ok]
        if missing:
            raise MissingConfiguration(
                f"missing settings: {', '.join(missing)}. Set them in .env.")

    def pull(self, now_utc: datetime | None = None) -> list[Reading]:
        """Fetch the lookback window and return its per-minute readings."""
        self.check_settings()
        now_utc = now_utc or datetime.now(timezone.utc)
        start = now_utc - timedelta(minutes=lookback_minutes())
        payload = fetch_telemetry(start, now_utc, api_key=self.api_key(),
                                  site_id=self.site_id())
        intervals = parse_intervals(payload, meter=self.meter_id())
        return to_minute_readings(intervals, location=self.location,
                                  now_utc=now_utc, ceiling=mw_ceiling())

    def run_once(self) -> dict:
        """One pull for the Airflow DAG. Raises when no reading came back."""
        self.check_settings()
        check_env("SPP_DSN")
        readings = self.pull()
        if not readings:
            raise RuntimeError(
                f"Voltus returned no {self.name} site load in the last "
                f"{lookback_minutes()} minutes (site {self.site_id()}, "
                f"meter {self.meter_id() or 'all'})")
        latest = readings[-1]
        inserted = record_all(readings)
        return {"location": self.location, "readings": len(readings),
                "inserted": inserted,
                "latest_reading_timestamp": latest.reading_timestamp.isoformat(),
                "latest_mw": str(latest.mw_reading)}

    def main(self, prog: str, argv: list[str] | None = None) -> int:
        ap = argparse.ArgumentParser(prog=prog)
        ap.add_argument("--dry-run", action="store_true",
                        help="pull and print, no write")
        args = ap.parse_args(argv)
        try:
            if not args.dry_run:
                print(self.run_once())
                return 0
            readings = self.pull()
        except MissingConfiguration as exc:
            log.error(str(exc))
            return 2
        for r in readings:
            print(f"{r.reading_timestamp:%Y-%m-%d %H:%M} CT  {r.timestamp_id}  "
                  f"{r.mw_reading} MW  (dry run, not written)")
        return 0
