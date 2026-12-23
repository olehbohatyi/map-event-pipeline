-- The gate used to accept events at coordinates that do not exist (latitude 999). Reading such a row now fails, so
-- they are repaired first and then ruled out.

-- Infinite or not a number: there is no place to move the event to
DELETE FROM map_events
WHERE ST_X(geog::geometry) = 'NaN' OR ST_Y(geog::geometry) = 'NaN';

-- PostGIS wrapped the others into range when it generated geog (latitude 91 became 89, longitude 181 became -179),
-- and /nearby has been finding them there. lat and lon take that position over, and the region follows it, named as
-- RegionResolver would name it
UPDATE map_events e
SET lat = ST_Y(e.geog::geometry),
    lon = ST_X(e.geog::geometry),
    region = CASE WHEN e.region IS NOT NULL THEN COALESCE(
        (SELECT r.name FROM regions r WHERE ST_Covers(r.geom, e.geog::geometry) ORDER BY r.code LIMIT 1),
        'zone_' || floor(ST_Y(e.geog::geometry))::int || '_' || floor(ST_X(e.geog::geometry))::int
    ) END
WHERE e.lat NOT BETWEEN -90 AND 90 OR e.lon NOT BETWEEN -180 AND 180;

-- As in V4: statistics are rebuilt by the stat job; drop those of regions that no event has any more
DELETE FROM map_event_stats s
WHERE NOT EXISTS (SELECT 1 FROM map_events e WHERE e.region = s.region);

ALTER TABLE map_events
    ADD CONSTRAINT map_events_lat_range CHECK (lat BETWEEN -90 AND 90),
    ADD CONSTRAINT map_events_lon_range CHECK (lon BETWEEN -180 AND 180);
