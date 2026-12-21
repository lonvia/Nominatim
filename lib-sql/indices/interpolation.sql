-- SPDX-License-Identifier: GPL-2.0-only
--
-- This file is part of Nominatim. (https://nominatim.org)
--
-- Copyright (C) 2026 by the Nominatim developer community.
-- For a full list of authors see the git log.

CREATE UNIQUE INDEX IF NOT EXISTS idx_osmline_place_id ON location_property_osmline
  USING BTREE (place_id) {{db.tablespace.search_index}};
---
CREATE INDEX IF NOT EXISTS idx_osmline_geohash ON location_property_osmline
  USING BTREE (partition, (ST_GeoHash(linegeo, 5))) {{db.tablespace.address_index}}
  WHERE indexed_status > 0;
---
CREATE INDEX IF NOT EXISTS idx_osmline_linegeo ON location_property_osmline
  USING GIST (linegeo) {{db.tablespace.search_index}}
  WHERE startnumber is not null;
