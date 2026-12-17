"""SCADA site load from the vendor HMIs, on the VPS.

scada_beatrice   Beatrice city load, scraped once a minute (below).
scada_sherburne  Sherburne city load: one login every 15 minutes, then a
                 reading of "Demand now" each minute (see the DAG's own doc).
scada_sherburne_site  Sherburne site load (ValueHash, Classic St) from the
                 Voltus API each minute; no browser (see the DAG's own doc).
scada_beatrice_site  Beatrice site load from the Voltus API each minute; no
                 browser (see the DAG's own doc).
scada_garden_city_load  Garden City CITY load and limits from KMEA Glance: one
                 login every 15 minutes, then a reading each minute; no
                 browser (see the DAG's own doc).

Each run starts headless Chrome, logs in to the Beatrice HMI, reads the MW
value from the one-line diagram and writes one row to `mw_updates` under the
spine id of the 5-minute interval it was read in (about 5 rows per id).

The Garden City SITE load is NOT here: its HMI is only reachable over the site VPN, so it
runs as a long-lived process on the VPN device (`python -m
spp.scada.garden_city`, see README → SCADA readings).

Live readings only: catchup is off, and a run that misses its minute is not
replayed (the reading would be for the wrong time). Credentials come from the
environment (.env): BEATRICE_USER, BEATRICE_PWD, BEATRICE_LOGIN_URL,
BEATRICE_SVG_URL. Chrome and chromedriver come from packages.txt.
"""
from __future__ import annotations

import pendulum
from airflow.sdk import dag, task

CENTRAL = pendulum.timezone("US/Central")


@dag(
    dag_id="scada_beatrice",
    description="Beatrice city load (MW) from the SCADA HMI, every minute",
    schedule="* * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz=CENTRAL),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        # One quick retry inside the same minute; after that, skip to the
        # next run rather than record a late reading.
        "retries": 1,
        "retry_delay": pendulum.duration(seconds=10),
        "execution_timeout": pendulum.duration(seconds=45),
    },
    tags=["scada", "mw"],
    doc_md=__doc__,
)
def scada_beatrice():
    @task(task_id="scrape")
    def scrape():
        from spp.scada.beatrice import run_once

        reading = run_once()
        return {"timestamp_id": reading.timestamp_id,
                "reading_timestamp": reading.reading_timestamp.isoformat(),
                "mw": str(reading.mw_reading)}

    scrape()


scada_beatrice()


SHERBURNE_DOC = """Sherburne Current Demand and Monthly Peak (SHERBURNE_CITY,
SHERBURNE_CITY_PEAK), every 15 minutes.

Each run is one cycle of spp/scada/sherburne_city.py: headless Chromium logs
in (SC_LOGIN_LINK, SC_USER, SC_PWD), lands on the Pulse Connex dashboard, and
once a minute reads Current Demand and Monthly Peak (kW, divided by 1000),
15 times. Each reading is written to `mw_updates` as soon as it is taken. If
the site logs out during the run, or three readings in a row fail, the task
logs in again in the same browser (up to 3 times) and carries on.

The task takes about 14.5 minutes and stops reading before the next run is
due. No retries: a retry would start late and overlap the next run, which
logs in again anyway. A run is red when no reading was taken or readings
could not be written; the task log shows each reading and each login.

The standalone copy of the script on the device is the standby: keep it
stopped while this DAG is on, or every reading is stored twice.
"""


@dag(
    dag_id="scada_sherburne",
    description="Sherburne city load (kW -> MW): one login, 15 readings, every 15 min",
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz=CENTRAL),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 0,
        "execution_timeout": pendulum.duration(minutes=16),
    },
    tags=["scada", "mw"],
    doc_md=SHERBURNE_DOC,
)
def scada_sherburne():
    @task(task_id="scrape_cycle")
    def scrape_cycle():
        from spp.scada.sherburne_city import run_scheduled_cycle

        return run_scheduled_cycle()

    scrape_cycle()


scada_sherburne()


SHERBURNE_SITE_DOC = """Sherburne site load (SHERBURNE_SITE): ValueHash, Classic St,
Voltus site 8wn7n5g / meter d0zw, every minute.

Each run is spp/scada/sherburne_site.py: one GET to the Voltus telemetry API
(VOLTUS_SHERBURNE_API_KEY) for the last VOLTUS_LOOKBACK_MINUTES (default 60). Voltus
reports kW in 30-second intervals; each Central-wall-clock minute becomes one
`mw_updates` row, the mean of its intervals in MW (kW / 1000, 3 dp), with
reading_timestamp at the start of the minute.

A minute is written once both its intervals are in (or after 5 minutes with
what there is). Re-reading the window each run fills in late data and missed
runs; rows already stored are left alone. A run is red when the API fails or
returns nothing for the whole window.
"""


@dag(
    dag_id="scada_sherburne_site",
    description="Sherburne site load (Voltus kW -> MW), every minute",
    schedule="* * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz=CENTRAL),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        # The next run re-reads the last hour, so one quick retry is enough.
        "retries": 1,
        "retry_delay": pendulum.duration(seconds=10),
        "execution_timeout": pendulum.duration(seconds=45),
    },
    tags=["scada", "mw", "voltus"],
    doc_md=SHERBURNE_SITE_DOC,
)
def scada_sherburne_site():
    @task(task_id="pull")
    def pull():
        from spp.scada.sherburne_site import run_once

        return run_once()

    pull()


scada_sherburne_site()


BEATRICE_SITE_DOC = """Beatrice site load (BEATRICE_SITE) from the Voltus API, every
minute. Not the city load (BEATRICE), which is scada_beatrice.

Each run is spp/scada/beatrice_site.py. It works as scada_sherburne_site
does, with its own API key, site and meter: VOLTUS_BEATRICE_API_KEY,
VOLTUS_BEATRICE_SITE_ID and VOLTUS_BEATRICE_METER_ID. A run is red when one
of these is not set, when the API fails, or when it returns nothing for the
whole window.
"""


@dag(
    dag_id="scada_beatrice_site",
    description="Beatrice site load (Voltus kW -> MW), every minute",
    schedule="* * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz=CENTRAL),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        # The next run re-reads the last hour, so one quick retry is enough.
        "retries": 1,
        "retry_delay": pendulum.duration(seconds=10),
        "execution_timeout": pendulum.duration(seconds=45),
    },
    tags=["scada", "mw", "voltus"],
    doc_md=BEATRICE_SITE_DOC,
)
def scada_beatrice_site():
    @task(task_id="pull")
    def pull():
        from spp.scada.beatrice_site import run_once

        return run_once()

    pull()


scada_beatrice_site()


GARDEN_CITY_LOAD_DOC = """Garden City city load and its limits (GC_CITY_LOAD,
GC_CITY_LOAD_LIMIT, GC_CITY_LOAD_LIMIT_BUFFER) from KMEA Glance, every 15
minutes. Not the site load, which runs on the VPN device.

Each run is one cycle of spp/scada/garden_city_load.py, as in
scada_sherburne: log in once (GC_CITY_USER, GC_CITY_PWD), then read the three
values (MW) once a minute, 15 times, from the JSON service of the Glance
display. No browser. Each reading is written to `mw_updates` as soon as it is
taken. If Glance logs out during the run, or three readings in a row fail,
the task logs in again (up to 3 times) and carries on.

The task takes about 14 minutes and stops reading before the next run is due.
Only one run is active at a time: when a run starts off the schedule (by
hand, or late), the scheduled run that comes due waits and starts when that
one ends.

No retries: a retry would start late and overlap the next run. A run is red
when the login fails, no reading was taken, or readings could not be written.
"""


@dag(
    dag_id="scada_garden_city_load",
    description="Garden City city load and limits (MW): one login, 15 readings, every 15 min",
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz=CENTRAL),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 0,
        "execution_timeout": pendulum.duration(minutes=16),
    },
    tags=["scada", "mw", "kmea"],
    doc_md=GARDEN_CITY_LOAD_DOC,
)
def scada_garden_city_load():
    @task(task_id="scrape_cycle")
    def scrape_cycle():
        from spp.scada.garden_city_load import run_scheduled_cycle

        return run_scheduled_cycle()

    scrape_cycle()


scada_garden_city_load()
