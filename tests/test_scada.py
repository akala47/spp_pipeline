"""SCADA readings: parsing, spine ids, legacy import, mw_updates writes.

Offline tests always run. Database tests need SPP_TEST_DSN (schema from
schema/01_schema.sql + 02_seed.sql) and are skipped otherwise. No browser is started anywhere.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from spp.scada.common import (Reading, ReadingRejected, ReadingUnavailable,
                              parse_mw_text)
from spp.scada.import_legacy import BadRow, parse_row
from spp.spine import interval_begin, spine_id_for

CENTRAL = ZoneInfo("America/Chicago")


# --------------------------------------------------------------------------- #
# parsing
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("text, want", [
    ("33.372", "33.372"),
    ("38.302937 MW", "38.303"),        # half-up to 3 dp
    ("7.2365", "7.237"),
    ("1,234.5", "1234.500"),
])
def test_parse_mw_text(text, want):
    assert parse_mw_text(text) == Decimal(want)


def test_hmi_placeholder_is_unavailable_not_an_error():
    with pytest.raises(ReadingUnavailable):
        parse_mw_text("###.#")          # 59 of these in the old GC log


@pytest.mark.parametrize("text", ["-0.5", "10.001"])
def test_sanity_check(text):
    with pytest.raises(ReadingRejected):
        parse_mw_text(text, floor=0, ceiling=10)


# --------------------------------------------------------------------------- #
# readings -> spine ids
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("ts, want", [
    (datetime(2026, 9, 3, 10, 47, 11, 300000), "20260903HB10MB45"),
    (datetime(2026, 9, 3, 10, 49, 59, 999999), "20260903HB10MB45"),
    (datetime(2026, 9, 3, 10, 50, 0), "20260903HB10MB50"),
    (datetime(2026, 9, 3, 0, 4, 59), "20260903HB00MB00"),
])
def test_reading_gets_its_interval_id(ts, want):
    r = Reading("BEATRICE", ts, Decimal("33.372"))
    assert r.timestamp_id == spine_id_for(ts) == want
    assert r.interval_central == interval_begin(ts)


def test_a_minute_cadence_gives_five_readings_per_id():
    start = datetime(2026, 9, 3, 10, 45, 11)
    ids = [Reading("BEATRICE", start + timedelta(minutes=i), Decimal(1)).timestamp_id
           for i in range(10)]
    assert ids == ["20260903HB10MB45"] * 5 + ["20260903HB10MB50"] * 5


def test_aware_read_time_becomes_central_wall_clock():
    from datetime import timezone

    # 15:47:11Z on Nov 2 2026 = 09:47:11 CST.
    r = Reading.from_aware("BEATRICE",
                           datetime(2026, 11, 2, 15, 47, 11, tzinfo=timezone.utc),
                           Decimal("33.372"))
    assert r.reading_timestamp == datetime(2026, 11, 2, 9, 47, 11)
    assert r.timestamp_id == "20261102HB09MB45"
    with pytest.raises(ValueError):
        Reading.from_aware("BEATRICE", datetime(2026, 11, 2, 9, 47), Decimal(1))


def test_chrome_paths_change_nothing_when_unset(monkeypatch):
    from spp.scada.common import chrome_kwargs

    class Opts:
        binary_location = ""

    monkeypatch.delenv("SCADA_CHROME_BINARY", raising=False)
    monkeypatch.delenv("SCADA_CHROMEDRIVER", raising=False)
    opts = Opts()
    assert chrome_kwargs(opts) == {} and opts.binary_location == ""
    monkeypatch.setenv("SCADA_CHROME_BINARY", "/usr/bin/chromium")
    chrome_kwargs(opts)
    assert opts.binary_location == "/usr/bin/chromium"


def test_scraper_codes_are_in_the_schema():
    """Every code a scraper writes is seeded in 01_schema.sql and the patch."""
    import re
    from pathlib import Path

    from spp.scada import (beatrice, beatrice_site, garden_city,
                           garden_city_load, sherburne_city, sherburne_site)

    root = Path(__file__).resolve().parent.parent / "schema"
    want = {beatrice.LOCATION, *garden_city.XPATHS, *sherburne_city.LOCATIONS,
            sherburne_site.LOCATION, beatrice_site.LOCATION,
            *garden_city_load.TAGS}
    assert want == {"BEATRICE", "GC_JAMESON", "GC_LEWIS", "GC_TOTAL",
                    "SHERBURNE_CITY", "SHERBURNE_CITY_PEAK", "SHERBURNE_SITE",
                    "GC_CITY_LOAD", "GC_CITY_LOAD_LIMIT",
                    "GC_CITY_LOAD_LIMIT_BUFFER", "BEATRICE_SITE"}

    def seeded(*files):
        text = "".join((root / f).read_text() for f in files)
        return set(re.findall(r"\('([A-Z][A-Z0-9_]*)',\s*'", text))

    assert want <= seeded("01_schema.sql")
    assert want <= seeded("patches/2026-11-06_scada_locations.sql",
                          "patches/2026-11-08_gc_total.sql",
                          "patches/2026-11-11_sherburne_city.sql",
                          "patches/2026-11-16_sherburne_city_peak.sql",
                          "patches/2026-12-06_sherburne_site.sql",
                          "patches/2026-12-16_gc_city_load.sql",
                          "patches/2026-12-17_beatrice_site.sql")


# --------------------------------------------------------------------------- #
# Garden City: three values from the load SVG page (no browser)
# --------------------------------------------------------------------------- #
def test_svg_xpath_rewrites_only_the_svg_steps():
    from spp.scada.garden_city import svg_xpath

    assert svg_xpath("/html/body/div[1]/div[2]/div/div[2]/svg/g/g[3]/text[14]/tspan") == (
        "/html/body/div[1]/div[2]/div/div[2]/*[local-name()='svg']"
        "/*[local-name()='g']/*[local-name()='g'][3]"
        "/*[local-name()='text'][14]/*[local-name()='tspan']")


def test_svg_xpath_selects_the_copied_nodes():
    lxml = pytest.importorskip("lxml.html")
    from spp.scada.garden_city import XPATHS, svg_xpath

    texts = "".join(f"<text><tspan>t{i}</tspan></text>" for i in range(1, 18))
    inner = "".join(f"<text><tspan>j{i}</tspan></text>" for i in range(1, 15))
    page = ("<html><body><div><div></div><div><div><div></div><div>"
            "<svg xmlns='http://www.w3.org/2000/svg'><g>"
            f"<g></g><g></g><g>{inner}</g>{texts}"
            "</g></svg></div></div></div></div></body></html>")
    doc = lxml.document_fromstring(page)
    got = {loc: doc.xpath(svg_xpath(xp))[0].text_content() for loc, xp in XPATHS.items()}
    assert got == {"GC_LEWIS": "t17", "GC_JAMESON": "j14", "GC_TOTAL": "t3"}


def test_to_readings_keeps_good_values_and_reports_bad_ones(monkeypatch):
    from datetime import timezone

    from selenium.common.exceptions import NoSuchElementException

    from spp.scada import garden_city
    from spp.scada.garden_city import to_readings

    monkeypatch.delenv("GC_MW_CEIL", raising=False)
    monkeypatch.delenv("GC_TOTAL_MW_CEIL", raising=False)
    at = datetime(2026, 11, 8, 16, 47, 11, tzinfo=timezone.utc)   # 10:47 CST
    readings, errors = to_readings(
        {"GC_LEWIS": "3.2105 MW", "GC_JAMESON": "###.#",
         "GC_TOTAL": NoSuchElementException("gone")}, at)
    assert [(r.location, r.mw_reading, r.timestamp_id) for r in readings] == [
        ("GC_LEWIS", Decimal("3.211"), "20261108HB10MB45")]
    assert isinstance(errors["GC_JAMESON"], garden_city.ReadingUnavailable)
    assert isinstance(errors["GC_TOTAL"], NoSuchElementException)


def test_total_has_its_own_ceiling(monkeypatch):
    from datetime import timezone

    from spp.scada import garden_city
    from spp.scada.garden_city import to_readings

    monkeypatch.setenv("GC_MW_CEIL", "10")
    monkeypatch.setenv("GC_TOTAL_MW_CEIL", "20")
    at = datetime(2026, 11, 8, 16, 47, tzinfo=timezone.utc)
    readings, errors = to_readings({"GC_JAMESON": "11", "GC_TOTAL": "15"}, at)
    assert [r.location for r in readings] == ["GC_TOTAL"]
    assert isinstance(errors["GC_JAMESON"], garden_city.ReadingRejected)


def test_check_total(monkeypatch):
    from spp.scada.garden_city import Reading as GcReading, check_total

    monkeypatch.delenv("GC_TOTAL_TOLERANCE", raising=False)
    t = datetime(2026, 11, 8, 10, 47)
    rs = [GcReading("GC_JAMESON", t, Decimal("4.1")), GcReading("GC_LEWIS", t, Decimal("3.2")),
          GcReading("GC_TOTAL", t, Decimal("7.5"))]
    assert check_total(rs) == Decimal("0.2")
    assert check_total(rs[:2]) is None


class _FakeElem:
    def __init__(self, text):
        self.text = text

    def get_attribute(self, name):
        return self.text


class _FakeDriver:
    """Answers find_element for the rewritten XPaths; no browser."""

    def __init__(self, values):
        from spp.scada.garden_city import XPATHS, svg_xpath

        self.by_xpath = {svg_xpath(XPATHS[k]): v for k, v in values.items()}
        self.visited = []

    def get(self, url):
        self.visited.append(url)

    def find_element(self, by, value):
        from selenium.common.exceptions import NoSuchElementException

        if value in self.by_xpath:
            return _FakeElem(self.by_xpath[value])
        raise NoSuchElementException(value)


def test_single_run_reads_three_values_from_the_svg_link(monkeypatch, capsys):
    from spp.scada import garden_city

    monkeypatch.setenv("GC_SVG_LINK", "https://hmi/load.svg")
    monkeypatch.setenv("GC_PAGE_WAIT", "0")
    monkeypatch.setattr(garden_city.time, "sleep", lambda s: None)
    driver = _FakeDriver({"GC_JAMESON": "4.100", "GC_LEWIS": "3.200", "GC_TOTAL": "7.300"})
    values, _ = garden_city.scrape_mw_single_run(driver, dry_run=True)
    assert driver.visited == ["https://hmi/load.svg"]      # no login page
    assert values == {"GC_LEWIS": Decimal("3.200"), "GC_JAMESON": Decimal("4.100"),
                      "GC_TOTAL": Decimal("7.300")}
    assert "not written" in capsys.readouterr().out


class _LoadingElem:
    """Shows the HMI placeholder for the first few reads, then the value."""

    def __init__(self, value, placeholder_reads):
        self.value, self.left = value, placeholder_reads

    @property
    def text(self):
        if self.left > 0:
            self.left -= 1
            return "###.#"
        return self.value

    def get_attribute(self, name):
        return self.text


def test_single_run_waits_for_values_not_placeholders(monkeypatch):
    from spp.scada import garden_city

    monkeypatch.setenv("GC_SVG_LINK", "https://hmi/load.svg")
    monkeypatch.setenv("GC_PAGE_WAIT", "5")
    driver = _FakeDriver({})
    elems = {garden_city.svg_xpath(garden_city.XPATHS[k]): _LoadingElem(v, 3)
             for k, v in {"GC_JAMESON": "8.136", "GC_LEWIS": "1.104",
                          "GC_TOTAL": "9.244"}.items()}
    driver.find_element = lambda by, value: elems[value]
    values, _ = garden_city.scrape_mw_single_run(driver, dry_run=True)
    assert values == {"GC_JAMESON": Decimal("8.136"), "GC_LEWIS": Decimal("1.104"),
                      "GC_TOTAL": Decimal("9.244")}


def test_single_run_fails_only_when_nothing_was_read(monkeypatch):
    from selenium.common.exceptions import NoSuchElementException

    from spp.scada import garden_city

    monkeypatch.setenv("GC_SVG_LINK", "https://hmi/load.svg")
    monkeypatch.setenv("GC_PAGE_WAIT", "0")
    monkeypatch.setattr(garden_city.time, "sleep", lambda s: None)
    with pytest.raises(NoSuchElementException):
        garden_city.scrape_mw_single_run(_FakeDriver({}), dry_run=True)


def test_standalone_copy_matches_the_pipeline():
    """garden_city.py carries its own copy of the spine id, the reading and
    the parser; they must give the same results as the pipeline's."""
    from spp import db, spine
    from spp.scada import common, garden_city as gc

    t = datetime(2019, 1, 1)
    while t < datetime(2028, 1, 1):
        for minute in (0, 4, 5, 47, 59):
            ts = t.replace(minute=minute, second=11, microsecond=300000)
            assert gc.interval_begin(ts) == spine.interval_begin(ts)
            assert gc.spine_id(gc.interval_begin(ts)) == spine.spine_id_for(ts)
            assert gc.central_to_utc(gc.interval_begin(ts)) == db._central_to_utc(
                spine.interval_begin(ts))
        t += timedelta(hours=7, minutes=13)
    for text in ("33.372", "38.302937 MW", "7.2365", "1,234.5", "0"):
        assert gc.parse_mw_text(text) == common.parse_mw_text(text)
    for exc in (gc.ReadingUnavailable, gc.ReadingRejected):
        assert issubclass(exc, ValueError)     # the loop counts these as failures
    assert gc.INSERT_SQL.split() == common.INSERT_SQL.split()


def test_garden_city_runs_outside_the_repository(tmp_path):
    """A copy of the file in an empty folder starts and checks its settings,
    so it imports nothing from this repository."""
    import shutil
    import subprocess
    import sys

    from spp.scada import garden_city

    script = tmp_path / "garden_city.py"
    shutil.copy(garden_city.__file__, script)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("GC_", "SPP_", "PYTHONPATH"))}
    proc = subprocess.run([sys.executable, "-I", str(script), "--once", "--dry-run"],
                          cwd=tmp_path, env=env, capture_output=True, text=True,
                          timeout=60)
    assert proc.returncode == 2, proc.stderr
    assert "missing settings: GC_SVG_LINK" in proc.stderr


# --------------------------------------------------------------------------- #
# legacy CSV rows
# --------------------------------------------------------------------------- #
def test_legacy_row_with_header():
    row = {"id": "188162", "location": "BEATRICE",
           "reading_timestamp": "2026-10-19 10:47:11.3", "mw_reading": "33.372"}
    r = parse_row(row, CENTRAL)
    assert (r.location, r.reading_timestamp, r.mw_reading, r.timestamp_id) == (
        "BEATRICE", datetime(2026, 10, 19, 10, 47, 11, 300000),
        Decimal("33.372"), "20261019HB10MB45")


def test_legacy_row_without_header_any_column_order():
    a = parse_row(["188162", "BEATRICE", "2026-10-19 10:47:11.3", "33.372"], CENTRAL)
    b = parse_row(["188162", "BEATRICE", "33.372", "2026-10-19 10:47:11.3"], CENTRAL)
    assert a == b


def test_excel_mangled_time_is_rejected():
    # What the sample looks like after Excel: minutes:seconds, no date.
    with pytest.raises(BadRow, match="no date"):
        parse_row(["188161", "GARDEN_CITY", "46:51.5", "7.236"], CENTRAL)


def test_legacy_garden_city_becomes_gc_jameson():
    a = parse_row(["188161", "GARDEN_CITY", "2026-10-19 10:46:51.5", "7.236"], CENTRAL)
    b = parse_row({"location": "GARDEN_CITY", "reading_timestamp": "2026-10-19 10:46:51.5",
                   "mw_reading": "7.236"}, CENTRAL)
    assert a.location == b.location == "GC_JAMESON"


def test_legacy_utc_timestamps_convert_to_central():
    r = parse_row(["1", "BEATRICE", "2025-08-22T16:57:47+00:00", "39.748"], CENTRAL)
    assert r.reading_timestamp == datetime(2025, 8, 22, 11, 57, 47)   # CDT


# --------------------------------------------------------------------------- #
# database
# --------------------------------------------------------------------------- #
DSN = os.environ.get("SPP_TEST_DSN")
db_only = pytest.mark.skipif(not DSN, reason="SPP_TEST_DSN not set")
if DSN:
    os.environ.setdefault("SPP_DSN", DSN)

LOC = "TEST_SITE"
TEST_LOCATIONS = (LOC, "TEST_OTHER_A", "TEST_OTHER_B", "TEST_OTHER_C")
T0 = datetime(2026, 7, 22, 10, 45, 11)


@pytest.fixture()
def conn():
    from spp import db

    with db.connect(DSN) as c:
        def wipe():
            with c.cursor() as cur:
                cur.execute("DELETE FROM mw_updates WHERE location LIKE 'TEST_%%'")
                cur.execute("DELETE FROM scada_locations WHERE location LIKE 'TEST_%%'")
            c.commit()
        wipe()
        with c.cursor() as cur:
            cur.executemany(
                "INSERT INTO scada_locations (location, site) VALUES (%s, 'Test')",
                [(code,) for code in TEST_LOCATIONS])
        c.commit()
        yield c
        c.rollback()
        wipe()


def _readings(n=5, start=T0, loc=LOC):
    return [Reading(loc, start + timedelta(minutes=i), Decimal("33.1") + i)
            for i in range(n)]


@db_only
def test_write_is_idempotent_and_groups_by_interval(conn):
    from spp.scada.common import write_readings

    rows = _readings(7)
    assert write_readings(rows, dsn=DSN) == 7
    assert write_readings(rows, dsn=DSN) == 0          # re-sent readings ignored
    with conn.cursor() as cur:
        cur.execute("SELECT timestamp_id, count(*) FROM mw_updates "
                    "WHERE location = %s GROUP BY 1 ORDER BY 1", (LOC,))
        assert cur.fetchall() == [("20260722HB10MB45", 5), ("20260722HB10MB50", 2)]


@db_only
def test_table_rejects_a_mismatched_timestamp_id(conn):
    import psycopg2

    with pytest.raises(psycopg2.errors.CheckViolation):
        with conn.cursor() as cur:
            cur.execute("INSERT INTO mw_updates VALUES (%s, %s, %s, %s)",
                        ("20260722HB10MB50", LOC, T0, 1))     # T0 is in MB45


@db_only
def test_unknown_location_is_rejected(conn):
    from spp.scada.common import UnknownLocation, write_readings

    with pytest.raises(UnknownLocation, match="TEST_NOT_REGISTERED"):
        write_readings(_readings(1, loc="TEST_NOT_REGISTERED"), dsn=DSN)


@db_only
def test_garden_city_writes_its_own_rows(conn):
    from spp.scada import garden_city as gc

    rows = [gc.Reading(loc, T0, Decimal("4.2")) for loc in TEST_LOCATIONS[:3]]
    assert gc.write_readings(rows, dsn=DSN) == 3
    assert gc.write_readings(rows, dsn=DSN) == 0          # re-sent: ignored
    with pytest.raises(gc.UnknownLocation):
        gc.write_readings([gc.Reading("TEST_NOT_REGISTERED", T0, Decimal(1))], dsn=DSN)


@db_only
def test_scraper_codes_are_registered(conn):
    from spp.scada import (beatrice, beatrice_site, garden_city,
                           garden_city_load, sherburne_city, sherburne_site)

    with conn.cursor() as cur:
        cur.execute("SELECT location FROM scada_locations")
        codes = {r[0] for r in cur.fetchall()}
    assert {beatrice.LOCATION, *garden_city.XPATHS, *sherburne_city.LOCATIONS,
            sherburne_site.LOCATION, beatrice_site.LOCATION,
            *garden_city_load.TAGS} <= codes


@db_only
def test_location_over_time_prunes_and_uses_the_index(conn):
    from spp.scada.common import write_readings
    from spp.spine import spine_id

    rows = _readings(288)
    for other in ("TEST_OTHER_A", "TEST_OTHER_B", "TEST_OTHER_C"):
        rows += _readings(288, loc=other)
    write_readings(rows, dsn=DSN)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("VACUUM ANALYZE mw_updates_y2026m07")
    conn.autocommit = False
    with conn.cursor() as cur:
        cur.execute("SET enable_seqscan = off")
        cur.execute("EXPLAIN (COSTS OFF) SELECT reading_timestamp, mw_reading "
                    "FROM mw_updates WHERE location = %s "
                    "AND timestamp_id BETWEEN %s AND %s",
                    (LOC, spine_id(datetime(2026, 7, 22)),
                     spine_id(datetime(2026, 7, 22, 23, 55))))
        plan = "\n".join(r[0] for r in cur.fetchall())
    assert "mw_updates_y2026m07" in plan and "mw_updates_y2026m06" not in plan
    assert "Index Only Scan" in plan and "location_timestamp_id" in plan


@db_only
def test_import_legacy_csv(conn, tmp_path):
    from spp.scada.import_legacy import import_csv

    dump = tmp_path / "dump.csv"
    dump.write_text(
        "id,location,reading_timestamp,mw_reading\n"
        f"1,{LOC},2026-07-22 10:46:51.5,7.236\n"
        f"2,{LOC},2026-07-22 10:48:13.3,7.236\n"
        f"3,{LOC},48:13.3,7.236\n"                    # Excel-mangled: rejected
    )
    stats = import_csv(str(dump))
    assert stats["inserted"] == 2 and stats["bad"] == 1
    assert import_csv(str(dump))["inserted"] == 0    # re-run is a no-op


# --------------------------------------------------------------------------- #
# Sherburne city: standalone, one login per 15 readings (no browser)
# --------------------------------------------------------------------------- #
def test_sherburne_kw_becomes_mw(monkeypatch):
    from spp.scada.sherburne_city import (ReadingRejected, ReadingUnavailable,
                                          parse_demand, value_unit)

    monkeypatch.delenv("SC_VALUE_UNIT", raising=False)
    assert value_unit() == "kW"                 # the page shows kW
    assert parse_demand("7,483.2", "kW", ceiling=100) == Decimal("7.483")
    assert parse_demand("7483.25", "kW", ceiling=100) == Decimal("7.483")
    assert parse_demand("7483.5", "kW", ceiling=100) == Decimal("7.484")   # half-up
    assert parse_demand("0", "kW", ceiling=100) == Decimal("0.000")
    assert parse_demand("12,345.6", "kW", ceiling=100) == Decimal("12.346")
    assert parse_demand("12.3456", "MW", ceiling=100) == Decimal("12.346")
    with pytest.raises(ReadingRejected):        # kW read as MW
        parse_demand("12345", "MW", ceiling=100)
    with pytest.raises(ReadingUnavailable):
        parse_demand("--", "kW", ceiling=100)


def test_sherburne_copy_matches_the_pipeline():
    from spp import db, spine
    from spp.scada import common, sherburne_city as sc

    t = datetime(2019, 1, 1)
    while t < datetime(2028, 1, 1):
        ts = t.replace(minute=47, second=11)
        assert sc.spine_id(sc.interval_begin(ts)) == spine.spine_id_for(ts)
        assert sc.central_to_utc(sc.interval_begin(ts)) == db._central_to_utc(
            spine.interval_begin(ts))
        t += timedelta(hours=7, minutes=13)
    for text in ("33.372", "38.302937 MW", "1,234.5", "0"):
        assert sc.parse_mw_text(text) == common.parse_mw_text(text)
    assert " ".join(sc.INSERT_SQL.split()) == " ".join(common.INSERT_SQL.split())


def test_sherburne_runs_outside_the_repository(tmp_path):
    import shutil
    import subprocess
    import sys

    from spp.scada import sherburne_city

    script = tmp_path / "sherburne_city.py"
    shutil.copy(sherburne_city.__file__, script)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SC_", "SPP_", "PYTHONPATH"))}
    proc = subprocess.run([sys.executable, "-I", str(script), "--once", "--dry-run"],
                          cwd=tmp_path, env=env, capture_output=True, text=True,
                          timeout=60)
    assert proc.returncode == 2, proc.stderr
    assert "missing settings: SC_LOGIN_LINK, SC_USER, SC_PWD" in proc.stderr


class _ScElem:
    def __init__(self, page, name):
        self.page, self.name = page, name

    @property
    def text(self):
        return self.page.text_of(self.name)

    def get_attribute(self, name):
        return self.text

    def clear(self):
        self.page.typed[self.name] = ""

    def send_keys(self, keys):
        self.page.typed[self.name] = self.page.typed.get(self.name, "") + keys
        if self.name == "password" and keys == "\ue006":       # Keys.RETURN
            self.page.submit()

    def click(self):
        pass


class _ScSwitch:
    def __init__(self, page):
        self.page = page

    def window(self, handle):
        self.page.current_window_handle = handle


class _ScDriver:
    """Login page -> Pulse Connex dashboard (Current Demand + Monthly Peak).

    logout_after: the site logs out after that many good readings, and again
    after every `logout_after` readings following each login. Each reading
    tick serves the same display text for demand and peak; the tick advances
    once both meters have been read.
    """

    def __init__(self, values, placeholder_reads=2, logout_after=None,
                 reject_login=False):
        from spp.scada.sherburne_city import XPATHS

        self.by_xpath = {v: k for k, v in XPATHS.items()}
        self.values = list(values)
        self.placeholder = placeholder_reads
        self.logout_after, self.reject_login = logout_after, reject_login
        self.reads_since_login = 0
        self.typed, self.visited = {}, []
        self.logged_in, self.page, self.logins = False, "blank", 0
        self.handles = ["main"]
        self.current_window_handle = "main"
        self.switch_to = _ScSwitch(self)
        self.quit_called = False
        self._tick_value = None
        self._served = set()

    window_handles = property(lambda self: list(self.handles))

    def get(self, url):
        self.visited.append(url)
        self.page = "dashboard" if self.logged_in else "login"

    def submit(self):
        if not self.reject_login:
            self.logged_in, self.page = True, "dashboard"
            self.logins += 1
            self.reads_since_login = 0

    def quit(self):
        self.quit_called = True

    def text_of(self, name):
        if name not in ("demand", "peak"):
            return ""
        if self.placeholder:
            self.placeholder -= 1
            return ""
        if self._tick_value is None:
            self._tick_value = (self.values.pop(0) if len(self.values) > 1
                                else self.values[0])
            self._served = set()
        self._served.add(name)
        value = self._tick_value
        if self._served >= {"demand", "peak"}:
            self._tick_value = None
            self._served = set()
            self.reads_since_login += 1
            if self.logout_after and self.reads_since_login >= self.logout_after:
                self.logged_in, self.page = False, "login"     # session ends
        return value

    def find_element(self, by, value):
        from selenium.common.exceptions import NoSuchElementException

        name = self.by_xpath.get(value)
        visible = {"login": {"email", "password"},
                   "dashboard": {"demand", "peak"}}.get(self.page, set())
        if name not in visible:
            raise NoSuchElementException(value)
        return _ScElem(self, name)


def _sc_env(monkeypatch):
    from spp.scada import sherburne_city

    monkeypatch.setenv("SC_LOGIN_LINK", "https://portal/login")
    monkeypatch.setenv("SC_USER", "ops@example.com")
    monkeypatch.setenv("SC_PWD", "pw")
    monkeypatch.setenv("SC_PAGE_WAIT", "5")
    monkeypatch.delenv("SC_VALUE_UNIT", raising=False)
    monkeypatch.delenv("SC_READ_INTERVAL", raising=False)
    # A fake clock: sleeping moves it forward, nothing waits.
    clock = [1000.0]
    monkeypatch.setattr(sherburne_city.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(sherburne_city.time, "sleep",
                        lambda s: clock.__setitem__(0, clock[0] + s))
    return sherburne_city


def _collect(sc, monkeypatch):
    writer = sc.Writer(dry_run=True)
    got = []
    monkeypatch.setattr(writer, "add", got.append)
    return writer, got


def test_sherburne_cycle_logs_in_once_and_reads_each_minute(monkeypatch):
    sc = _sc_env(monkeypatch)
    driver = _ScDriver(["21,500", "21,640", "21,700"])
    monkeypatch.setattr(sc, "create_driver", lambda headless: driver)
    writer, got = _collect(sc, monkeypatch)
    assert sc.run_cycle(writer, reads=3) == 3
    assert driver.visited == ["https://portal/login"] and driver.logins == 1
    assert driver.typed == {"email": "ops@example.com", "password": "pw\ue006"}
    assert driver.current_window_handle == "main"      # dashboard: no new tab
    # Each tick writes Current Demand and Monthly Peak (same kW display -> MW).
    assert [r.mw_reading for r in got] == [
        Decimal("21.500"), Decimal("21.500"),
        Decimal("21.640"), Decimal("21.640"),
        Decimal("21.700"), Decimal("21.700"),
    ]
    assert {r.location for r in got} == {"SHERBURNE_CITY", "SHERBURNE_CITY_PEAK"}
    assert driver.quit_called


def test_sherburne_logs_in_again_when_the_site_logs_out(monkeypatch):
    sc = _sc_env(monkeypatch)
    driver = _ScDriver(["1000", "2000", "3000", "4000"], placeholder_reads=0,
                       logout_after=2)
    monkeypatch.setattr(sc, "create_driver", lambda headless: driver)
    writer, got = _collect(sc, monkeypatch)
    assert sc.run_cycle(writer, reads=4) == 4         # no reading lost
    assert driver.logins == 2
    assert driver.visited == ["https://portal/login"] * 2
    assert [r.mw_reading for r in got] == [
        Decimal(x) for x in ("1.000", "1.000", "2.000", "2.000",
                             "3.000", "3.000", "4.000", "4.000")]
    assert {r.location for r in got} == {"SHERBURNE_CITY", "SHERBURNE_CITY_PEAK"}


def test_sherburne_gives_up_after_max_relogins(monkeypatch):
    sc = _sc_env(monkeypatch)
    driver = _ScDriver(["1000"], placeholder_reads=0, logout_after=1)
    monkeypatch.setattr(sc, "create_driver", lambda headless: driver)
    writer, got = _collect(sc, monkeypatch)
    sc.run_cycle(writer, reads=15)
    assert driver.logins == 1 + sc.MAX_RELOGINS
    # One tick (site + peak) per login before the site logs out again.
    assert len(got) == 2 * (1 + sc.MAX_RELOGINS)
    assert driver.quit_called


def test_sherburne_login_link_on_a_live_session_skips_the_form(monkeypatch):
    sc = _sc_env(monkeypatch)
    driver = _ScDriver(["1000"], placeholder_reads=0)
    driver.logged_in = True                           # session still valid
    driver.get("https://portal/login")
    sc.login(driver)
    assert driver.typed == {} and driver.page == "dashboard"


def test_sherburne_bad_login_is_reported(monkeypatch):
    sc = _sc_env(monkeypatch)
    monkeypatch.setenv("SC_PAGE_WAIT", "0")
    driver = _ScDriver(["1"], reject_login=True)
    monkeypatch.setattr(sc, "create_driver", lambda headless: driver)
    with pytest.raises(sc.LoginFailed):
        sc.run_cycle(sc.Writer(dry_run=True), reads=2)
    assert driver.quit_called


def test_sherburne_three_bad_reads_log_in_again(monkeypatch):
    sc = _sc_env(monkeypatch)
    monkeypatch.setenv("SC_PAGE_WAIT", "0")
    driver = _ScDriver(["1000"], placeholder_reads=0)
    monkeypatch.setattr(sc, "create_driver", lambda headless: driver)
    reads = []

    def read_once(d):
        reads.append(1)
        raise sc.ReadingRejected("too big")

    monkeypatch.setattr(sc, "read_once", read_once)
    with pytest.raises(sc.ReadingUnavailable):
        sc.run_cycle(sc.Writer(dry_run=True), reads=15)
    # Every 3 failures it opens the login link again (the session is still
    # valid, so no form) and retries; once MAX_RELOGINS are used, the next
    # 3 failures end the cycle.
    assert len(driver.visited) == 1 + sc.MAX_RELOGINS
    n = sc.MAX_READ_FAILURES
    assert len(reads) == (n + (n - 1) * sc.MAX_RELOGINS) + sc.MAX_RELOGINS


def test_sherburne_scheduled_cycle_ends_before_the_next_run(monkeypatch):
    sc = _sc_env(monkeypatch)
    driver = _ScDriver(["1000"], placeholder_reads=0)
    monkeypatch.setattr(sc, "create_driver", lambda headless: driver)
    writer, got = _collect(sc, monkeypatch)
    assert sc.run_cycle(writer, reads=15, max_seconds=sc.SCHEDULED_CYCLE_SECONDS) == 15
    writer, got = _collect(sc, monkeypatch)
    assert sc.run_cycle(writer, reads=15, max_seconds=150) == 3   # 0, 60, 120 s


def test_sherburne_scheduled_cycle_fails_when_rows_are_not_written(monkeypatch, tmp_path):
    sc = _sc_env(monkeypatch)
    monkeypatch.setenv("SPP_DSN", "postgresql://x/y")
    monkeypatch.setenv("SC_MW_LOG", str(tmp_path / "mw.log"))
    monkeypatch.setenv("SC_READS", "2")
    driver = _ScDriver(["1000"], placeholder_reads=0)
    monkeypatch.setattr(sc, "create_driver", lambda headless: driver)

    def down(readings):
        raise OSError("timed out")

    monkeypatch.setattr(sc, "write_readings", down)
    with pytest.raises(RuntimeError, match="4 reading"):
        sc.run_scheduled_cycle()
    monkeypatch.setattr(sc, "write_readings", lambda readings: len(readings))
    assert sc.run_scheduled_cycle() == {
        "locations": ["SHERBURNE_CITY", "SHERBURNE_CITY_PEAK"],
        "readings": 2,
    }


def test_sherburne_scheduled_cycle_needs_its_settings(monkeypatch):
    sc = _sc_env(monkeypatch)
    monkeypatch.delenv("SC_PWD")
    with pytest.raises(sc.MissingConfiguration, match="SC_PWD"):
        sc.run_scheduled_cycle()


def test_sherburne_writer_keeps_readings_when_the_database_is_down(monkeypatch, tmp_path):
    sc = _sc_env(monkeypatch)
    monkeypatch.setenv("SC_MW_LOG", str(tmp_path / "mw.log"))
    calls = []

    def write(readings):
        calls.append(list(readings))
        if len(calls) == 1:
            raise OSError("timed out")
        return len(readings)

    monkeypatch.setattr(sc, "write_readings", write)
    w = sc.Writer()
    r1 = sc.Reading("SHERBURNE_CITY", datetime(2026, 11, 11, 10, 1), Decimal("20"))
    r2 = sc.Reading("SHERBURNE_CITY", datetime(2026, 11, 11, 10, 2), Decimal("21"))
    w.add(r1)
    assert w.pending == [r1]
    w.add(r2)
    assert calls[-1] == [r1, r2] and w.pending == []
    assert len((tmp_path / "mw.log").read_text().splitlines()) == 2


# --------------------------------------------------------------------------- #
# Sherburne and Beatrice site load: Voltus telemetry API (no network)
# --------------------------------------------------------------------------- #
def _voltus(points, meter="d0zw", extra_meters=()):
    meters = [{"meter_id": meter, "telemetry": [
        {"interval_seconds": 30, "timestamp": ts, "value": v, "units": "kw"}
        for ts, v in points]}]
    meters += [{"meter_id": m, "telemetry": [
        {"interval_seconds": 30, "timestamp": ts, "value": v, "units": "kw"}
        for ts, v in pts]} for m, pts in extra_meters]
    return {"data": {"sites": [{"site_id": "8wn7n5g", "meters": meters}]}}


def test_voltus_intervals_drop_nulls_and_filter_the_meter():
    from datetime import timezone

    from spp.scada.voltus import parse_intervals

    payload = _voltus([("2026-12-07T05:28:30Z", None),       # in progress
                       ("2026-12-07T04:49:00Z", 3006.51),
                       ("2026-12-07T04:49:30Z", 3015.11)],
                      extra_meters=[("other", [("2026-12-07T04:49:00Z", 1000)])])
    t = datetime(2026, 12, 7, 4, 49, tzinfo=timezone.utc)
    assert parse_intervals(payload, meter="d0zw") == {
        t: Decimal("3006.51"), t + timedelta(seconds=30): Decimal("3015.11")}
    # Without a meter, the site's meters are summed per interval.
    assert parse_intervals(payload)[t] == Decimal("4006.51")


def test_voltus_rejects_other_units():
    from spp.scada.voltus import parse_intervals

    payload = _voltus([("2026-12-07T04:49:00Z", 3.0)])
    payload["data"]["sites"][0]["meters"][0]["telemetry"][0]["units"] = "mw"
    with pytest.raises(ValueError, match="mw"):
        parse_intervals(payload)


def test_voltus_minute_readings():
    from datetime import timezone

    from spp.scada.voltus import parse_intervals, to_minute_readings

    LOCATION = "SHERBURNE_SITE"

    payload = _voltus([
        ("2026-12-07T04:40:00Z", 2000),           # alone, but settled: kept
        ("2026-12-07T04:49:00Z", 3006.51),        # 23:49 CST: mean 3010.81 kW
        ("2026-12-07T04:49:30Z", 3015.11),
        ("2026-12-07T04:50:00Z", 3000.00),        # half a recent minute: wait
        ("2026-12-07T04:51:00Z", 999999),         # 1000 MW: over the ceiling
        ("2026-12-07T04:51:30Z", 999999),
    ])
    now = datetime(2026, 12, 7, 4, 50, 40, tzinfo=timezone.utc)
    got = to_minute_readings(parse_intervals(payload), location=LOCATION,
                             now_utc=now, ceiling=50)
    assert [(r.location, r.reading_timestamp, r.mw_reading, r.timestamp_id)
            for r in got] == [
        (LOCATION, datetime(2026, 12, 6, 22, 40), Decimal("2.000"), "20261206HB22MB40"),
        (LOCATION, datetime(2026, 12, 6, 22, 49), Decimal("3.011"), "20261206HB22MB45"),
    ]
    # Five minutes later the lone 04:50 interval is written as it is.
    later = to_minute_readings(parse_intervals(payload), location=LOCATION,
                               now_utc=now + timedelta(minutes=5), ceiling=50)
    assert datetime(2026, 12, 6, 22, 50) in {r.reading_timestamp for r in later}


def test_scada_dag_tasks_import_names_that_exist():
    """The DAGs import inside the task, so a DAG import check misses these."""
    import importlib
    import re
    from pathlib import Path

    dag = Path(__file__).resolve().parent.parent / "dags" / "scada.py"
    found = re.findall(r"from (spp\.scada\.\w+) import (\w+)", dag.read_text())
    assert ("spp.scada.beatrice_site", "run_once") in found
    for module, name in found:
        assert callable(getattr(importlib.import_module(module), name))


@pytest.fixture
def voltus_env(monkeypatch):
    """No Voltus settings, and a fake API that records each request."""
    import spp.http

    for name in list(os.environ):
        if name.startswith("VOLTUS_"):
            monkeypatch.delenv(name)
    seen = {}

    class Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return _voltus([("2026-12-07T04:48:00Z", 3000),
                            ("2026-12-07T04:48:30Z", 3002)],
                           extra_meters=[("bmeter", [
                               ("2026-12-07T04:48:00Z", 7000),
                               ("2026-12-07T04:48:30Z", 7002)])])

    class Session:
        def get(self, url, **kw):
            seen.update(url=url, **kw)
            return Resp()

    monkeypatch.setattr(spp.http, "session", lambda: Session())
    return seen


def _voltus_now():
    from datetime import timezone

    return datetime(2026, 12, 7, 4, 50, 5, tzinfo=timezone.utc)


# The old names are in the .env of the VPS: they must work for Sherburne.
@pytest.mark.parametrize("prefix", ["VOLTUS_SHERBURNE", "VOLTUS"])
def test_voltus_request(monkeypatch, voltus_env, prefix):
    from spp.scada import sherburne_site, voltus

    monkeypatch.setenv(f"{prefix}_API_KEY", "k")
    monkeypatch.setenv(f"{prefix}_METER_ID", "d0zw")
    monkeypatch.setenv("VOLTUS_LOOKBACK_MINUTES", "30")
    got = sherburne_site.FEED.pull(_voltus_now())
    assert voltus_env["url"] == voltus.TELEMETRY_URL
    assert voltus_env["headers"] == {"X-Voltus-API-Key": "k"}
    assert voltus_env["params"] == {"start_time": "2026-12-07T04:20:05Z",
                                    "end_time": "2026-12-07T04:50:05Z",
                                    "site_id": "8wn7n5g"}
    assert [(r.reading_timestamp, r.mw_reading) for r in got] == [
        (datetime(2026, 12, 6, 22, 48), Decimal("3.001"))]


def test_voltus_sites_use_their_own_settings(monkeypatch, voltus_env):
    from spp.scada import beatrice_site, sherburne_site

    monkeypatch.setenv("VOLTUS_API_KEY", "old")
    for site, key, sid, meter in (("SHERBURNE", "sk", "ssite", "d0zw"),
                                  ("BEATRICE", "bk", "bsite", "bmeter")):
        monkeypatch.setenv(f"VOLTUS_{site}_API_KEY", key)
        monkeypatch.setenv(f"VOLTUS_{site}_SITE_ID", sid)
        monkeypatch.setenv(f"VOLTUS_{site}_METER_ID", meter)
    for mod, key, sid, mw in ((sherburne_site, "sk", "ssite", "3.001"),
                              (beatrice_site, "bk", "bsite", "7.001")):
        got = mod.FEED.pull(_voltus_now())
        assert voltus_env["headers"] == {"X-Voltus-API-Key": key}
        assert voltus_env["params"]["site_id"] == sid
        assert [(r.location, r.mw_reading) for r in got] == [
            (mod.LOCATION, Decimal(mw))]


def test_voltus_beatrice_never_uses_the_sherburne_settings(monkeypatch, voltus_env):
    from spp.config import MissingConfiguration
    from spp.scada import beatrice_site

    for prefix in ("VOLTUS", "VOLTUS_SHERBURNE"):
        for suffix in ("API_KEY", "SITE_ID", "METER_ID"):
            monkeypatch.setenv(f"{prefix}_{suffix}", "sherburne")
    monkeypatch.setenv("VOLTUS_BEATRICE_API_KEY", "")      # blank placeholder
    with pytest.raises(MissingConfiguration) as exc:
        beatrice_site.FEED.pull(_voltus_now())
    for suffix in ("API_KEY", "SITE_ID", "METER_ID"):
        assert f"VOLTUS_BEATRICE_{suffix}" in str(exc.value)
    assert voltus_env == {}                                # no request was sent
    assert beatrice_site.FEED.main("x", ["--dry-run"]) == 2


def test_voltus_run_needs_its_settings_and_data(monkeypatch, voltus_env):
    from spp.config import MissingConfiguration
    from spp.scada import sherburne_site, voltus

    feed = sherburne_site.FEED
    monkeypatch.setenv("SPP_DSN", "postgresql://x")
    with pytest.raises(MissingConfiguration, match="VOLTUS_SHERBURNE_API_KEY"):
        feed.run_once()
    monkeypatch.setenv("VOLTUS_SHERBURNE_API_KEY", "k")
    monkeypatch.setattr(voltus.VoltusFeed, "pull", lambda self: [])
    with pytest.raises(RuntimeError, match="no Sherburne site load"):
        feed.run_once()
    r = Reading("SHERBURNE_SITE", datetime(2026, 12, 6, 22, 48), Decimal("3.001"))
    monkeypatch.setattr(voltus.VoltusFeed, "pull", lambda self: [r])
    monkeypatch.setattr(voltus, "record_all", lambda readings: len(readings))
    assert feed.run_once() == {"location": "SHERBURNE_SITE", "readings": 1,
                               "inserted": 1,
                               "latest_reading_timestamp": "2026-12-06T22:48:00",
                               "latest_mw": "3.001"}


# --------------------------------------------------------------------------- #
# Garden City city load: KMEA Glance (no network)
# --------------------------------------------------------------------------- #
CST_OFFSET_MS = -6 * 3600 * 1000


LOAD_TAG = "Garden City Total Load"
LIMIT_TAG = "Garden City Load Threshold"
GLANCE_READ_AT = datetime(2026, 12, 16, 16, 1, 8, tzinfo=CENTRAL)


def _glance(changes=(), *, epoch=CST_OFFSET_MS):
    """GetData answer as the site gave it on 2026-12-16; `changes` is
    {tag description: {field: value}}."""
    load_ts = 1797436860000                 # 16:01:00 local, as epoch ms
    limits_ts = load_ts - 15 * 86_400_000   # the limits change very seldom
    tags = []
    for desc, unit, value, ts in [
            (LOAD_TAG, "MW", 49.8241577, load_ts),
            ("GARDEN CITY LMP", "$", -11.9439, load_ts),
            ("Garden City Total Load MX", "MX", 3.582, load_ts),
            (LIMIT_TAG, "MW", 53.0, limits_ts),
            ("Garden City Load Alert Threshold", "MW", 50.5, limits_ts),
            ("GARDENCITY TOTAL LOAD - 24 HOURS", "MW", 48.951, load_ts)]:
        f = {"unit": unit, "value": value, "ts": ts, "good": True,
             **dict(changes).get(desc, {})}
        tags.append({"attributes": {"desc": desc, "engUnits": f["unit"]},
                     "tagValue": {"isGood": f["good"], "timeStamp": f["ts"],
                                  "type": 3, "value": f["value"]}})
    return {"hashcode": "A3507888", "userEpoch": epoch, "tags": tags}


@pytest.fixture
def glance_defaults(monkeypatch):
    for name in ("GC_CITY_MW_CEIL", "GC_CITY_MAX_AGE_MINUTES"):
        monkeypatch.delenv(name, raising=False)


def test_glance_readings(glance_defaults):
    from spp.scada.garden_city_load import to_readings

    readings, errors = to_readings(_glance(), read_at=GLANCE_READ_AT)
    assert errors == {}
    assert {r.location: r.mw_reading for r in readings} == {
        "GC_CITY_LOAD": Decimal("49.824"),
        "GC_CITY_LOAD_LIMIT": Decimal("53.000"),
        "GC_CITY_LOAD_LIMIT_BUFFER": Decimal("50.500")}
    # One read time for all three, though the limits were set weeks ago.
    assert {r.reading_timestamp for r in readings} == {datetime(2026, 12, 16, 16, 1, 8)}
    assert {r.timestamp_id for r in readings} == {"20261216HB16MB00"}


def test_glance_load_may_stay_the_same_for_an_hour(glance_defaults):
    from spp.scada.garden_city_load import to_readings

    _, errors = to_readings(_glance(), read_at=GLANCE_READ_AT + timedelta(minutes=60))
    assert errors == {}


@pytest.mark.parametrize("change, error", [
    ({"good": False}, ReadingUnavailable),
    ({"value": None}, ReadingUnavailable),
    ({"unit": "kW"}, ReadingRejected),
    ({"value": -1.0}, ReadingRejected),
    ({"value": 100.5}, ReadingRejected),
    ({"ts": 1797436860000 - 91 * 60_000}, ReadingRejected),     # stopped
    ({"ts": 1797436860000 + 60 * 60_000}, ReadingRejected),     # an hour ahead
])
def test_glance_bad_load_is_not_a_reading(glance_defaults, change, error):
    from spp.scada.garden_city_load import to_readings

    readings, errors = to_readings(_glance({LOAD_TAG: change}), read_at=GLANCE_READ_AT)
    assert isinstance(errors["GC_CITY_LOAD"], error)
    assert [r.location for r in readings] == ["GC_CITY_LOAD_LIMIT",
                                              "GC_CITY_LOAD_LIMIT_BUFFER"]


def test_glance_reading_needs_the_load_but_not_the_limits(glance_defaults, monkeypatch):
    from datetime import timezone

    from spp.scada import garden_city_load as gl

    class Now(datetime):
        @classmethod
        def now(cls, tz=None):
            return GLANCE_READ_AT.astimezone(timezone.utc)

    monkeypatch.setattr(gl, "datetime", Now)
    monkeypatch.setattr(gl, "check_logged_in", lambda s: None)
    monkeypatch.setattr(gl, "fetch_data", lambda s: _glance({LIMIT_TAG: {"good": False}}))
    assert [r.location for r in gl.read_once(None)] == ["GC_CITY_LOAD",
                                                "GC_CITY_LOAD_LIMIT_BUFFER"]
    monkeypatch.setattr(gl, "fetch_data", lambda s: _glance({LOAD_TAG: {"good": False}}))
    with pytest.raises(ReadingUnavailable):
        gl.read_once(None)


LOGIN_PAGE = """<form method="post" action="./Login.aspx">
<input type="hidden" name="__VIEWSTATE" value="a+b/c=" />
<select name="M$C$ddlDomain"><option value="1;AD">AD</option>
<option selected="selected" value="4;WEB">Glance Built-In</option></select>
<input name="M$C$txtUsername" type="text" />
<input name="M$C$txtPassword" type="password" />
<input type="checkbox" name="M$C$chkRemember" />
<input type="submit" name="M$C$btnLogin" value="Login" /></form>"""


class _GlanceSession:
    def __init__(self, after_login, login_page=LOGIN_PAGE):
        from types import SimpleNamespace

        self.after_login, self.login_page, self.posts = after_login, login_page, []
        self.cookies = SimpleNamespace(clear=lambda: None)

    def _resp(self, url, text=""):
        from types import SimpleNamespace

        return SimpleNamespace(url=url, text=text, raise_for_status=lambda: None)

    def get(self, url, **kw):
        return self._resp("https://glance.kmea.com/Glance/Login.aspx?ReturnUrl=x",
                          self.login_page)

    def post(self, url, **kw):
        self.posts.append((url, kw["data"]))
        return self._resp(self.after_login)


def test_glance_login_posts_the_form(monkeypatch):
    from spp.scada import garden_city_load as gl

    monkeypatch.setenv("GC_CITY_USER", "u")
    monkeypatch.setenv("GC_CITY_PWD", "p")
    s = _GlanceSession(gl.VIEWER_URL)
    gl.login(s)
    assert s.posts == [("https://glance.kmea.com/Glance/Login.aspx?ReturnUrl=x", {
        "__VIEWSTATE": "a+b/c=", "M$C$ddlDomain": "4;WEB",
        "M$C$txtUsername": "u", "M$C$txtPassword": "p", "M$C$btnLogin": "Login"})]


def test_glance_login_failures(monkeypatch):
    from spp.scada import garden_city_load as gl

    monkeypatch.setenv("GC_CITY_USER", "u")
    monkeypatch.setenv("GC_CITY_PWD", "wrong")
    with pytest.raises(gl.LoginFailed, match="did not accept"):
        gl.login(_GlanceSession("https://glance.kmea.com/Glance/Login.aspx"))
    # A page that is not the login form never gets the password.
    s = _GlanceSession(gl.VIEWER_URL, login_page="<h1>Maintenance</h1>")
    with pytest.raises(gl.LoginFailed, match="not as expected"):
        gl.login(s)
    assert s.posts == []


def test_glance_certificate_rule(monkeypatch):
    """The expiry exception never turns off issuer or host name checks."""
    import ssl

    from spp.scada import garden_city_load as gl

    for allow in (True, False):
        ctx = gl.ssl_context(allow_expired=allow)
        assert ctx.verify_mode == ssl.CERT_REQUIRED and ctx.check_hostname
        assert bool(ctx.verify_flags & 0x200000) is allow
    monkeypatch.delenv("GC_CITY_ALLOW_EXPIRED_CERT", raising=False)
    assert gl.allow_expired_cert()
    monkeypatch.setenv("GC_CITY_ALLOW_EXPIRED_CERT", "0")
    assert not gl.allow_expired_cert()


def _glance_cycle(monkeypatch, *, logout_after=None, bad_reads=(), login_error=None):
    """run_cycle() against a fake Glance and a fake clock.

    logout_after: Glance logs out after that many readings on each login.
    bad_reads: numbers (from 0) of the attempts that fail.
    """
    from types import SimpleNamespace

    from spp.scada import garden_city_load as gl

    for name in ("GC_CITY_READS", "GC_CITY_READ_INTERVAL"):
        monkeypatch.delenv(name, raising=False)
    st = SimpleNamespace(gl=gl, clock=1000.0, logins=0, attempts=0, since=0, at=[])
    monkeypatch.setattr(gl.time, "monotonic", lambda: st.clock)
    monkeypatch.setattr(gl.time, "sleep",
                        lambda s: setattr(st, "clock", st.clock + s))

    def login(s):
        if login_error and st.logins >= login_error[0]:
            raise login_error[1]
        st.logins += 1
        st.since = 0

    def check_logged_in(s):
        if logout_after is not None and st.since >= logout_after:
            raise gl.LoggedOut("login page shown")

    def fetch_data(s):
        st.attempts += 1
        if st.attempts - 1 in bad_reads:
            raise gl.requests.ConnectionError("reset")
        st.since += 1
        st.at.append(st.clock - 1000.0)
        return {}

    monkeypatch.setattr(gl, "login", login)
    monkeypatch.setattr(gl, "check_logged_in", check_logged_in)
    monkeypatch.setattr(gl, "fetch_data", fetch_data)
    monkeypatch.setattr(gl, "to_readings", lambda payload, read_at: (
        [gl.Reading(loc, datetime(2026, 12, 16, 16, 1), Decimal("50"))
         for loc in gl.TAGS], {}))
    return st


def test_glance_cycle_is_one_login_and_a_reading_each_minute(monkeypatch):
    st = _glance_cycle(monkeypatch)
    limit = st.gl.SCHEDULED_CYCLE_SECONDS
    assert st.gl.run_cycle(st.gl.Writer(dry_run=True), max_seconds=limit) == 15
    assert st.logins == 1
    assert st.at == [60.0 * i for i in range(15)]
    assert st.clock - 1000.0 < 15 * 60          # over before the next run is due


def test_glance_cycle_stops_before_the_next_run(monkeypatch):
    st = _glance_cycle(monkeypatch)
    assert st.gl.run_cycle(st.gl.Writer(dry_run=True), max_seconds=150) == 3


def test_glance_cycle_logs_in_again_after_a_logout(monkeypatch):
    st = _glance_cycle(monkeypatch, logout_after=2)
    assert st.gl.run_cycle(st.gl.Writer(dry_run=True), reads=4) == 4
    assert st.logins == 2 and st.at == [0.0, 60.0, 120.0, 180.0]    # none lost


def test_glance_cycle_gives_up_after_max_relogins(monkeypatch):
    st = _glance_cycle(monkeypatch, logout_after=1)
    assert st.gl.run_cycle(st.gl.Writer(dry_run=True)) == 1 + st.gl.MAX_RELOGINS
    assert st.logins == 1 + st.gl.MAX_RELOGINS


def test_glance_cycle_skips_one_bad_reading_and_relogs_after_three(monkeypatch):
    st = _glance_cycle(monkeypatch, bad_reads={1})
    assert st.gl.run_cycle(st.gl.Writer(dry_run=True), reads=4) == 3
    assert st.logins == 1
    st = _glance_cycle(monkeypatch, bad_reads={0, 1, 2})
    assert st.gl.run_cycle(st.gl.Writer(dry_run=True), reads=4) == 2
    assert st.logins == 2 and st.at == [120.0, 180.0]


def test_glance_cycle_fails_without_a_login_or_a_reading(monkeypatch):
    st = _glance_cycle(monkeypatch)
    st = _glance_cycle(monkeypatch, login_error=(0, st.gl.LoginFailed("no")))
    with pytest.raises(st.gl.LoginFailed):
        st.gl.run_cycle(st.gl.Writer(dry_run=True))
    st = _glance_cycle(monkeypatch, bad_reads=range(100))
    with pytest.raises(ReadingUnavailable, match="no reading"):
        st.gl.run_cycle(st.gl.Writer(dry_run=True))


def test_glance_logged_out_session_is_found(monkeypatch):
    """The display page leads to the login page when the session has ended."""
    from spp.scada import garden_city_load as gl

    with pytest.raises(gl.LoggedOut):
        gl.check_logged_in(_GlanceSession(gl.VIEWER_URL))   # GET -> Login.aspx
    s = _GlanceSession(gl.VIEWER_URL)
    s.get = lambda url, **kw: s._resp(gl.VIEWER_URL)
    gl.check_logged_in(s)


def test_glance_scheduled_cycle_keeps_readings_when_the_database_is_down(monkeypatch):
    st = _glance_cycle(monkeypatch)
    gl = st.gl
    for name in ("GC_CITY_USER", "GC_CITY_PWD", "SPP_DSN"):
        monkeypatch.setenv(name, "x")
    monkeypatch.setenv("GC_CITY_READS", "2")
    sent = []

    def record_all(readings):
        sent.append(len(readings))
        if len(sent) == 1:
            raise OSError("timed out")
        return len(readings)

    monkeypatch.setattr(gl, "record_all", record_all)
    assert gl.run_scheduled_cycle() == {"locations": list(gl.TAGS), "readings": 2}
    assert sent == [3, 6]                       # the first three were sent again

    def down(readings):
        raise OSError("timed out")

    monkeypatch.setattr(gl, "record_all", down)
    with pytest.raises(RuntimeError, match="6 reading"):
        gl.run_scheduled_cycle()


def test_glance_run_needs_its_settings(monkeypatch):
    from spp.config import MissingConfiguration
    from spp.scada import garden_city_load as gl

    monkeypatch.delenv("GC_CITY_USER", raising=False)
    monkeypatch.delenv("GC_CITY_PWD", raising=False)
    monkeypatch.setenv("SPP_DSN", "postgresql://x")
    with pytest.raises(MissingConfiguration, match="GC_CITY_USER"):
        gl.run_scheduled_cycle()
