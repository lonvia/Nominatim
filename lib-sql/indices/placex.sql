-- SPDX-License-Identifier: GPL-2.0-only
--
-- This file is part of Nominatim. (https://nominatim.org)
--
-- Copyright (C) 2026 by the Nominatim developer community.
-- For a full list of authors see the git log.

-- indexes for placex - the main table for searchable places

CREATE UNIQUE INDEX IF NOT EXISTS idx_place_id ON placex
  USING BTREE (place_id) {{db.tablespace.search_index}};
---
{% for osm_type in ('N', 'W', 'R') %}
CREATE INDEX IF NOT EXISTS idx_placex_osmid_{{osm_type | lower}} ON placex
  USING BTREE (osm_id) {{db.tablespace.search_index}}
  WHERE osm_type = '{{osm_type}}';
{% endfor %}
---
-- Usage: - removing linkage status on update
--        - lookup linked places for /details
CREATE INDEX IF NOT EXISTS idx_placex_linked_place_id ON placex
  USING BTREE (linked_place_id) {{db.tablespace.address_index}}
  WHERE linked_place_id IS NOT NULL;
---
-- Usage: - check that admin boundaries do not overtake each other rank-wise
--        - check that place node in a admin boundary with the same address level
--        - boundary is not completely contained in a place area
--        - parenting of large-area or unparentable features
CREATE INDEX IF NOT EXISTS idx_placex_geometry_address_area_candidates ON placex
  USING gist (geometry) {{db.tablespace.address_index}}
  WHERE rank_address between 1 and 25
        and ST_GeometryType(geometry) in ('ST_Polygon','ST_MultiPolygon');
---
-- Usage: - POI is within building with housenumber
CREATE INDEX IF NOT EXISTS idx_placex_geometry_buildings ON placex
  USING SPGIST (geometry) {{db.tablespace.address_index}}
  WHERE address is not null and rank_search = 30
        and ST_GeometryType(geometry) in ('ST_Polygon','ST_MultiPolygon');
---
-- Usage: - linking of similar named places to boundaries
--        - linking of place nodes with same type to boundaries
CREATE INDEX IF NOT EXISTS idx_placex_geometry_placenode ON placex
  USING SPGIST (geometry) {{db.tablespace.address_index}}
  WHERE osm_type = 'N' and rank_search < 26 and class = 'place';
---
-- Usage: - is node part of a way?
--        - find parent of interpolation spatially
CREATE INDEX IF NOT EXISTS idx_placex_geometry_lower_rank_ways ON placex
  USING SPGIST (geometry) {{db.tablespace.address_index}}
  WHERE osm_type = 'W' and rank_search >= 26;
---
-- Usage: - linking place nodes by wikidata tag to boundaries
CREATE INDEX IF NOT EXISTS idx_placex_wikidata on placex
  USING BTREE ((extratags -> 'wikidata')) {{db.tablespace.address_index}}
  WHERE extratags ? 'wikidata' and class = 'place'
        and osm_type = 'N' and rank_search < 26;

---
-- The following two indexes function as a todo list for indexing.
CREATE INDEX IF NOT EXISTS idx_placex_rank_address_geohash ON placex
  USING BTREE (rank_address, partition, (ST_Geohash(geometry, 6))) {{db.tablespace.address_index}}
  WHERE indexed_status > 0;
---
CREATE INDEX IF NOT EXISTS idx_placex_rank_boundaries ON placex
  USING BTREE (rank_search, partition, admin_level) {{db.tablespace.address_index}}
  WHERE class = 'boundary' and type = 'administrative'
        and indexed_status > 0;

