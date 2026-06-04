"""Build the administrative-geography spine of the KG from CBS data.

Reads the tidy `gemeente_corop_<year>.csv` produced by
`scripts/fetch_corop.py` (one row per municipality, carrying its COROP
and province codes) and materialises three node tiers plus their
containment edges:

    Province  <-[:PART_OF_PROVINCE]-  COROP  <-[:PART_OF_COROP]-  Municipality

This is the smallest layer (~12 provinces, ~40 COROPs, ~340
municipalities) and the natural first ingest to confirm the pipeline end
to end. A CBS `Snapshot` node records provenance.

    python -m scripts.build_geography \
        --corop data/gemeente_corop_2026.csv --snapshot-date 2026-03-31 -v
"""

from __future__ import annotations

import argparse
import csv
import logging
import sys
from pathlib import Path

from scripts import neo4j_io

LOGGER = logging.getLogger(__name__)

SNAPSHOT_SOURCE = "CBS-86247NED"


def _load_rows(corop_csv: Path) -> list[dict]:
    with corop_csv.open(encoding="utf-8") as f:
        return [
            {k: (v.strip() if isinstance(v, str) else v) for k, v in row.items()}
            for row in csv.DictReader(f)
        ]


def build(corop_csv: Path, snapshot_date: str, driver, batch_size: int) -> None:
    rows = _load_rows(corop_csv)
    LOGGER.info("loaded %d municipality rows from %s", len(rows), corop_csv)

    neo4j_io.setup_constraints(driver)

    # Snapshot first, so the FROM_SNAPSHOT edges below have a target.
    driver.execute_query(
        "MERGE (s:Snapshot {source: $source, snapshot_date: date($date)})",
        source=SNAPSHOT_SOURCE, date=snapshot_date, database_=neo4j_io.database(),
    )

    # Provinces - dedup on code.
    provinces = {r["prov_code"]: r["prov_naam"] for r in rows if r.get("prov_code")}
    neo4j_io.run_batches(
        driver,
        """
        UNWIND $rows AS row
        MERGE (p:Province {code: row.code})
        SET   p.naam = row.naam
        """,
        ({"code": c, "naam": n} for c, n in provinces.items()),
        batch_size, label="provinces",
    )

    # COROPs - dedup on code, attach to province.
    corops = {
        r["corop_code"]: (r["corop_naam"], r["prov_code"])
        for r in rows if r.get("corop_code")
    }
    neo4j_io.run_batches(
        driver,
        """
        UNWIND $rows AS row
        MERGE (c:COROP {code: row.code})
        SET   c.naam = row.naam
        WITH c, row
        MATCH (p:Province {code: row.prov_code})
        MERGE (c)-[:PART_OF_PROVINCE]->(p)
        """,
        ({"code": c, "naam": n, "prov_code": pv} for c, (n, pv) in corops.items()),
        batch_size, label="corops",
    )

    # Municipalities - one per row, attach to COROP, tag provenance.
    def muni_rows():
        for r in rows:
            inw = r.get("inwoners")
            try:
                inw = int(inw) if inw not in (None, "") else None
            except (TypeError, ValueError):
                inw = None
            yield {
                "code": r["gem_code"], "naam": r["gem_naam"],
                "inwoners": inw, "corop_code": r["corop_code"],
            }

    neo4j_io.run_batches(
        driver,
        """
        UNWIND $rows AS row
        MERGE (m:Municipality {code: row.code})
        SET   m.naam = row.naam, m.inwoners = row.inwoners
        WITH m, row
        MATCH (c:COROP {code: row.corop_code})
        MERGE (m)-[:PART_OF_COROP]->(c)
        WITH m
        MATCH (s:Snapshot {source: $source, snapshot_date: date($date)})
        MERGE (m)-[:FROM_SNAPSHOT]->(s)
        """,
        muni_rows(),
        batch_size, label="municipalities",
        source=SNAPSHOT_SOURCE, date=snapshot_date,
    )

    # Report what landed.
    counts, _, _ = driver.execute_query(
        """
        RETURN COUNT { (n:Province)     } AS province,
               COUNT { (n:COROP)        } AS corop,
               COUNT { (n:Municipality) } AS municipality
        """,
        database_=neo4j_io.database(),
    )
    rec = counts[0]
    LOGGER.info("geography loaded: %d provinces, %d COROPs, %d municipalities",
                rec["province"], rec["corop"], rec["municipality"])


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--corop", type=Path, default=Path("data/gemeente_corop_2026.csv"))
    p.add_argument("--snapshot-date", default="2026-03-31",
                   help="ISO date pinned on the CBS Snapshot node")
    p.add_argument("-v", "--verbose", action="store_true")
    neo4j_io.add_connection_args(p)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    neo4j_io.configure_logging(args.verbose)
    driver = neo4j_io.connect(args.uri, args.user, args.password)
    try:
        build(args.corop, args.snapshot_date, driver, args.batch_size)
    finally:
        driver.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
