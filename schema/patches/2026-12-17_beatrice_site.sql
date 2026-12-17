-- 2026-12-17_beatrice_site.sql — add the Beatrice site load (Voltus) as a
-- location. Not the city load (BEATRICE). Run after
-- 2026-12-16_gc_city_load.sql. A new database gets the row from
-- 01_schema.sql. Safe to run again.
--
--     psql "$SPP_DSN" -v ON_ERROR_STOP=1 -f schema/patches/2026-12-17_beatrice_site.sql

INSERT INTO scada_locations (location, site, meter, description) VALUES
    ('BEATRICE_SITE', 'Beatrice', NULL, 'Beatrice site load (Voltus)')
ON CONFLICT (location) DO NOTHING;
