"""Beatrice site load from the Voltus telemetry API.

Runs once a minute from the Airflow DAG `scada_beatrice_site` (dags/scada.py).
Also runnable by hand:

    python -m spp.scada.beatrice_site              # one pull, written to mw_updates
    python -m spp.scada.beatrice_site --dry-run    # pull and print, no write

The extract, transform and load are in spp.scada.voltus. Only the settings
are here.

Environment (.env), with the shared settings listed in spp.scada.voltus:
    VOLTUS_BEATRICE_API_KEY     API key                               (required)
    VOLTUS_BEATRICE_SITE_ID     Voltus site id                        (required)
    VOLTUS_BEATRICE_METER_ID    only this meter's telemetry           (required)
Beatrice never uses the Sherburne settings or the older VOLTUS_API_KEY names.

Not the Beatrice CITY load (location BEATRICE), which is spp.scada.beatrice.
"""
from __future__ import annotations

import sys

from .voltus import VoltusFeed

FEED = VoltusFeed(
    location="BEATRICE_SITE",
    name="Beatrice",
    env_prefix="VOLTUS_BEATRICE",
)
LOCATION = FEED.location
run_once = FEED.run_once         # the Airflow task calls this

if __name__ == "__main__":
    sys.exit(FEED.main("python -m spp.scada.beatrice_site"))
