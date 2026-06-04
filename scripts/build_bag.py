"""Ingest the BAG residential building stock into the KG.

Streams the residential cohort out of the BAG-light geopackage (plain
SQLite, geometry ignored) and materialises the physical layer:

    (Verblijfsobject) -[:IN_PAND]->  (Pand) -[:LOCATED_IN]-> (Municipality)

The residential filter is identical to `scripts/profile_bag.py` so the
ingested cohort matches the profiled counts: woonfunctie use, in-use
status on both VBO and Pand, plausible bouwjaar and floor area.

Municipality attribution uses the VBO `bronhouder_identificatie`
(4-digit gemeentecode); `GM<bronhouder>` matches the CBS municipality
`code` built by `scripts/build_geography.py`, which must run first.

`bouwjaar` stored on the Pand is `COALESCE(vbo.bouwjaar, pand.bouwjaar)`,
matching the profiler - the VBO year is usually the cleaner cadastral
value and the filter guarantees it falls in a plausible range.

Per-Pand provenance is deliberately NOT edged to the Snapshot node (that
would build an 8M-edge supernode); the BAG Snapshot node is created as a
standalone provenance record.

    python -m scripts.build_bag --gpkg data/raw/bag/2026-05-17/bag-light.gpkg -v
    python -m scripts.build_bag --gpkg ... --limit 50000   # quick smoke test
"""

from __future__ import annotations

import argparse
import logging
import sqlite3
import sys
from pathlib import Path
from typing import Iterator

from scripts import neo4j_io

LOGGER = logging.getLogger(__name__)

SNAPSHOT_SOURCE = "BAG"

PAND_STATUS_KEEP = ("Pand in gebruik",)
VBO_STATUS_KEEP = (
    "Verblijfsobject in gebruik",
    "Verblijfsobject in gebruik (niet ingemeten)",
)
GEBRUIKSDOEL_KEEP = "woonfunctie"
BOUWJAAR_MIN, BOUWJAAR_MAX = 1800, 2030
OPP_MIN_M2, OPP_MAX_M2 = 10, 2000

COHORT_SQL = f"""
    SELECT
        p.identificatie                            AS pand_id,
        p.status                                   AS pand_status,
        COALESCE(v.bouwjaar, p.bouwjaar)           AS bouwjaar,
        v.identificatie                            AS vbo_id,
        v.oppervlakte                              AS oppervlakte,
        v.gebruiksdoel                             AS gebruiksdoel,
        v.status                                   AS vbo_status,
        v.bronhouder_identificatie                 AS bronhouder
    FROM verblijfsobject AS v
    JOIN pand AS p ON p.identificatie = v.pand_identificatie
    WHERE v.gebruiksdoel LIKE '%{GEBRUIKSDOEL_KEEP}%'
      AND v.status IN ({",".join("?" * len(VBO_STATUS_KEEP))})
      AND p.status IN ({",".join("?" * len(PAND_STATUS_KEEP))})
      AND COALESCE(v.bouwjaar, p.bouwjaar) BETWEEN {BOUWJAAR_MIN} AND {BOUWJAAR_MAX}
      AND v.oppervlakte BETWEEN {OPP_MIN_M2} AND {OPP_MAX_M2}
"""

INGEST_CYPHER = """
UNWIND $rows AS row
MERGE (p:Pand {pand_identificatie: row.pand_id})
  SET p.bouwjaar = row.bouwjaar, p.status = row.pand_status
MERGE (v:Verblijfsobject {vbo_identificatie: row.vbo_id})
  SET v.oppervlakte  = row.oppervlakte,
      v.gebruiksdoel = row.gebruiksdoel,
      v.status       = row.vbo_status
MERGE (v)-[:IN_PAND]->(p)
WITH p, row
MATCH (m:Municipality {code: row.gem_code})
MERGE (p)-[:LOCATED_IN]->(m)
"""


def _stream_cohort(conn: sqlite3.Connection, limit: int | None) -> Iterator[dict]:
    params = list(VBO_STATUS_KEEP) + list(PAND_STATUS_KEEP)
    sql = COHORT_SQL + (f" LIMIT {int(limit)}" if limit else "")
    for r in conn.execute(sql, params):
        yield {
            "pand_id":      r["pand_id"],
            "pand_status":  r["pand_status"],
            "bouwjaar":     r["bouwjaar"],
            "vbo_id":       r["vbo_id"],
            "oppervlakte":  float(r["oppervlakte"]),
            "gebruiksdoel": r["gebruiksdoel"],
            "vbo_status":   r["vbo_status"],
            "gem_code":     f"GM{r['bronhouder']}" if r["bronhouder"] else None,
        }


def build(gpkg: Path, snapshot_date: str, limit: int | None,
          driver, batch_size: int) -> None:
    neo4j_io.setup_constraints(driver)
    driver.execute_query(
        "MERGE (s:Snapshot {source: $source, snapshot_date: date($date)})",
        source=SNAPSHOT_SOURCE, date=snapshot_date, database_=neo4j_io.database(),
    )

    conn = sqlite3.connect(f"file:{gpkg}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    LOGGER.info("streaming residential cohort from %s%s",
                gpkg, f" (limit {limit})" if limit else "")
    try:
        sent = neo4j_io.run_batches(
            driver, INGEST_CYPHER, _stream_cohort(conn, limit),
            batch_size, label="vbo+pand",
        )
    finally:
        conn.close()

    counts, _, _ = driver.execute_query(
        """
        RETURN COUNT { (n:Pand)            } AS pand,
               COUNT { (n:Verblijfsobject) } AS vbo,
               COUNT { (:Pand)-[:LOCATED_IN]->() } AS located,
               COUNT { (p:Pand) WHERE NOT (p)-[:LOCATED_IN]->() } AS unlocated
        """,
        database_=neo4j_io.database(),
    )
    rec = counts[0]
    LOGGER.info("BAG loaded: %d rows streamed; %d Pand, %d VBO, "
                "%d Pand located, %d Pand without municipality match",
                sent, rec["pand"], rec["vbo"], rec["located"], rec["unlocated"])


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--gpkg", type=Path, required=True)
    p.add_argument("--snapshot-date", default="2026-05-17")
    p.add_argument("--limit", type=int, default=None,
                   help="cap rows for a quick smoke test")
    p.add_argument("-v", "--verbose", action="store_true")
    neo4j_io.add_connection_args(p)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    neo4j_io.configure_logging(args.verbose)
    driver = neo4j_io.connect(args.uri, args.user, args.password)
    try:
        build(args.gpkg, args.snapshot_date, args.limit, driver, args.batch_size)
    finally:
        driver.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
