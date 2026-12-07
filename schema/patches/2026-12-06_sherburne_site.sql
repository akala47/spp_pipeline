-- 2026-12-06_sherburne_site.sql — add the Sherburne site load (ValueHash,
-- Classic St, Voltus meter d0zw) as a location. Run after
-- 2026-11-23_spine_id_yyyymmdd.sql. A new database gets the row from
-- 01_schema.sql. Safe to run again.
--
--     psql "$SPP_DSN" -v ON_ERROR_STOP=1 -f schema/patches/2026-12-06_sherburne_site.sql

INSERT INTO scada_locations (location, site, meter, description) VALUES
    ('SHERBURNE_SITE', 'Sherburne', 'd0zw', 'ValueHash Classic St site load (Voltus)')
ON CONFLICT (location) DO NOTHING;
