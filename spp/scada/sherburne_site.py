"""Sherburne site load (ValueHash, Classic St) from the Voltus telemetry API.

Runs once a minute from the Airflow DAG `scada_sherburne_site` (dags/scada.py).
Also runnable by hand:

    python -m spp.scada.sherburne_site              # one pull, written to mw_updates
    python -m spp.scada.sherburne_site --dry-run    # pull and print, no write

The extract, transform and load are in spp.scada.voltus. Only the settings
are here.

Environment (.env), with the shared settings listed in spp.scada.voltus:
    VOLTUS_SHERBURNE_API_KEY    API key                               (required)
    VOLTUS_SHERBURNE_SITE_ID    Voltus site id             (default 8wn7n5g)
    VOLTUS_SHERBURNE_METER_ID   only this meter's telemetry  (default: all
                                meters of the site, summed per interval)
The older names VOLTUS_API_KEY, VOLTUS_SITE_ID and VOLTUS_METER_ID are read
for each of these that is not set.
"""
from __future__ import annotations

import sys

from .voltus import VoltusFeed

FEED = VoltusFeed(
    location="SHERBURNE_SITE",
    name="Sherburne",
    env_prefix="VOLTUS_SHERBURNE",
    legacy_prefix="VOLTUS",
    default_site_id="8wn7n5g",
    meter_required=False,
)
LOCATION = FEED.location
run_once = FEED.run_once         # the Airflow task calls this

if __name__ == "__main__":
    sys.exit(FEED.main("python -m spp.scada.sherburne_site"))
