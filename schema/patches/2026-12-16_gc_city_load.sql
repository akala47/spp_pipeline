-- 2026-12-16_gc_city_load.sql — add the Garden City city load and its two
-- limits (KMEA Glance) as locations. Not the site load (GC_JAMESON, GC_LEWIS, GC_TOTAL). Run after
-- 2026-12-06_sherburne_site.sql. A new database gets the rows from
-- 01_schema.sql. Safe to run again.
--
--     psql "$SPP_DSN" -v ON_ERROR_STOP=1 -f schema/patches/2026-12-16_gc_city_load.sql

INSERT INTO scada_locations (location, site, meter, description) VALUES
    ('GC_CITY_LOAD', 'Garden City', 'City', 'Garden City city load (KMEA Glance)'),
    ('GC_CITY_LOAD_LIMIT', 'Garden City', 'City limit', 'Garden City city load: absolute limit (KMEA Glance)'),
    ('GC_CITY_LOAD_LIMIT_BUFFER', 'Garden City', 'City limit with buffer', 'Garden City city load: limit with a buffer (KMEA Glance)')
ON CONFLICT (location) DO NOTHING;
