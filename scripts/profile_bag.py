"""Profile the BAG-light geopackage for the Group 7 datasheet.

BAG-light is the snapshot product distributed by PDOK - a single-file
SQLite (~7.4 GB) carrying the current, non-historical state of all
Dutch addressable buildings. We open it read-only as plain SQLite, no
GIS dependency, inspect the schema, filter to the residential housing
stock per the project rules, and write:

    data/processed/bag_inventory.csv           - per-table row counts
    data/processed/bag_status_distribution.csv
    data/processed/bag_gebruiksdoel_distribution.csv
    data/processed/bag_municipality_stats.csv  - per-municipality avg/median
        bouwjaar, avg oppervlakte, residential VBO count
    data/processed/bag_corop_heterogeneity.csv - per-COROP stddev of the
        municipality-level stats, the headline RQ1 figure

COROP attribution comes from joining against
`data/gemeente_corop_<year>.csv`, produced by `scripts/fetch_corop.py`.

SQLite over the geopackage handles the 10+M-row scans comfortably.
"""

from __future__ import annotations

import argparse
import csv
import logging
import sqlite3
import statistics
import sys
from dataclasses import dataclass
from pathlib import Path

LOGGER = logging.getLogger(__name__)

PAND_STATUS_KEEP = ("Pand in gebruik",)
VBO_STATUS_KEEP = (
    "Verblijfsobject in gebruik",
    "Verblijfsobject in gebruik (niet ingemeten)",
)
GEBRUIKSDOEL_KEEP = "woonfunctie"

# Hard guards on plausibility - reject values that are clearly placeholders
BOUWJAAR_MIN = 1800
BOUWJAAR_MAX = 2030
OPP_MIN_M2 = 10
OPP_MAX_M2 = 2000


@dataclass(frozen=True)
class TableSummary:
    name:    str
    n_rows:  int
    columns: tuple[str, ...]


def list_tables(conn: sqlite3.Connection) -> list[TableSummary]:
    """Discover the actual table set in the geopackage."""
    tables: list[TableSummary] = []
    cur = conn.execute(
        "SELECT name FROM sqlite_master "
        " WHERE type='table' AND name NOT LIKE 'gpkg_%' AND name NOT LIKE 'sqlite_%' "
        " AND name NOT LIKE 'rtree_%' AND name NOT LIKE 'sqlite_sequence%' "
        " ORDER BY name"
    )
    for (name,) in cur.fetchall():
        n = conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
        cols = tuple(r[1] for r in conn.execute(f'PRAGMA table_info("{name}")').fetchall())
        tables.append(TableSummary(name=name, n_rows=n, columns=cols))
        LOGGER.info("table %-30s rows=%d cols=%d", name, n, len(cols))
    return tables


def _detect_table(tables: list[TableSummary], wanted_substrings: tuple[str, ...]) -> str:
    """Pick the first table whose name contains any of `wanted_substrings`."""
    for t in tables:
        n = t.name.lower()
        for s in wanted_substrings:
            if s in n:
                return t.name
    raise LookupError(f"No table matching {wanted_substrings}; saw {[t.name for t in tables]}")


def _detect_col(table_columns: tuple[str, ...], candidates: tuple[str, ...]) -> str | None:
    """Resolve a column from a list of likely names (case-insensitive)."""
    lower = {c.lower(): c for c in table_columns}
    for cand in candidates:
        if cand.lower() in lower:
            return lower[cand.lower()]
    return None


def write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        LOGGER.warning("no rows for %s", path)
        path.write_text("")
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    LOGGER.info("wrote %d rows -> %s", len(rows), path)


def profile(gpkg_path: Path, corop_csv: Path, out_dir: Path) -> None:
    conn = sqlite3.connect(f"file:{gpkg_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row

    tables = list_tables(conn)
    write_csv(
        [{"table": t.name, "rows": t.n_rows, "n_cols": len(t.columns)} for t in tables],
        out_dir / "bag_inventory.csv",
    )

    pand_tbl = _detect_table(tables, ("pand",))
    vbo_tbl  = _detect_table(tables, ("verblijfsobject", "vbo"))
    LOGGER.info("using pand_tbl=%s vbo_tbl=%s", pand_tbl, vbo_tbl)

    pand_cols = next(t.columns for t in tables if t.name == pand_tbl)
    vbo_cols  = next(t.columns for t in tables if t.name == vbo_tbl)

    c_pand_status   = _detect_col(pand_cols, ("status",))
    c_pand_bouwjaar = _detect_col(pand_cols, ("bouwjaar", "oorspronkelijk_bouwjaar"))
    c_pand_id       = _detect_col(pand_cols, ("identificatie", "pand_identificatie"))

    c_vbo_status      = _detect_col(vbo_cols, ("status",))
    c_vbo_opp         = _detect_col(vbo_cols, ("oppervlakte", "oppervlakte_min", "gebruiksoppervlakte"))
    c_vbo_gebr        = _detect_col(vbo_cols, ("gebruiksdoel",))
    c_vbo_pand_ref    = _detect_col(vbo_cols, ("pand_identificatie", "pandref", "pand_id", "pandidentificatie"))
    c_vbo_postcode    = _detect_col(vbo_cols, ("postcode",))
    c_vbo_woonpl_naam = _detect_col(vbo_cols, ("woonplaats_naam", "woonplaatsnaam", "woonplaats"))
    c_vbo_gemeente    = _detect_col(vbo_cols, ("bronhouder_identificatie", "gemeente_id", "gemeentecode", "gemeente"))

    LOGGER.info("pand cols resolved: status=%s bouwjaar=%s id=%s",
                c_pand_status, c_pand_bouwjaar, c_pand_id)
    LOGGER.info("vbo  cols resolved: status=%s opp=%s gebr=%s pand_ref=%s postcode=%s woonplaats=%s gem=%s",
                c_vbo_status, c_vbo_opp, c_vbo_gebr, c_vbo_pand_ref,
                c_vbo_postcode, c_vbo_woonpl_naam, c_vbo_gemeente)

    # Emit a PC4 -> gemeentecode lookup straight from BAG - most-common
    # bronhouder per pc4
    if c_vbo_postcode and c_vbo_gemeente:
        LOGGER.info("building PC4 -> gemeente lookup from BAG")
        pc4_rows = conn.execute(f"""
            SELECT substr({c_vbo_postcode}, 1, 4) AS pc4,
                   {c_vbo_gemeente}              AS bronhouder,
                   COUNT(*)                      AS n
            FROM "{vbo_tbl}"
            WHERE {c_vbo_postcode} IS NOT NULL
              AND length({c_vbo_postcode}) >= 4
            GROUP BY pc4, bronhouder
        """).fetchall()
        # collapse to most-common bronhouder per pc4
        pc4_best: dict[str, tuple[str, int]] = {}
        pc4_total: dict[str, int] = {}
        for r in pc4_rows:
            pc4 = r["pc4"]
            br = r["bronhouder"]
            n = r["n"]
            if not pc4 or not br:
                continue
            pc4_total[pc4] = pc4_total.get(pc4, 0) + n
            cur = pc4_best.get(pc4)
            if cur is None or n > cur[1]:
                pc4_best[pc4] = (br, n)
        write_csv(
            [{"pc4":       pc4,
              "gemeente":  f"GM{br}",
              "n_addrs":   total,
              "n_top":     top_n,
              "share_pct": round(100.0 * top_n / total, 2)}
             for pc4, total in pc4_total.items()
             for br, top_n in [pc4_best[pc4]]],
            out_dir / "bag_pc4_to_gemeente.csv",
        )
        LOGGER.info("PC4 lookup: %d unique pc4 codes", len(pc4_total))

    # Status distributions
    status_rows = conn.execute(
        f'SELECT {c_pand_status} AS status, COUNT(*) AS n FROM "{pand_tbl}" '
        f'GROUP BY {c_pand_status} ORDER BY n DESC'
    ).fetchall()
    write_csv([{"entity": "Pand", "status": r["status"], "n": r["n"]} for r in status_rows]
              + [{"entity": "Verblijfsobject", "status": r["status"], "n": r["n"]}
                 for r in conn.execute(
                     f'SELECT {c_vbo_status} AS status, COUNT(*) AS n FROM "{vbo_tbl}" '
                     f'GROUP BY {c_vbo_status} ORDER BY n DESC').fetchall()],
              out_dir / "bag_status_distribution.csv")

    # Gebruiksdoel distribution
    g_rows = conn.execute(
        f'SELECT {c_vbo_gebr} AS gebruiksdoel, COUNT(*) AS n FROM "{vbo_tbl}" '
        f'GROUP BY {c_vbo_gebr} ORDER BY n DESC'
    ).fetchall()
    write_csv([{"gebruiksdoel": r["gebruiksdoel"], "n": r["n"]} for r in g_rows],
              out_dir / "bag_gebruiksdoel_distribution.csv")

    # Build the residential cohort and per-municipality aggregation in SQL -
    # the geometry column is ignored
    if c_vbo_gemeente and c_vbo_pand_ref:
        # gebruiksdoel can be a comma-joined list ("woonfunctie,kantoorfunctie"),
        # so we match by LIKE rather than equality. VBO bouwjaar is cleaner
        # than joining back to pand for it
        sql = f"""
            SELECT
                v.{c_vbo_gemeente}                          AS bronhouder,
                COALESCE(v.bouwjaar, p.{c_pand_bouwjaar})   AS bouwjaar,
                v.{c_vbo_opp}                               AS oppervlakte
            FROM "{vbo_tbl}" AS v
            JOIN "{pand_tbl}" AS p
              ON p.{c_pand_id} = v.{c_vbo_pand_ref}
            WHERE v.{c_vbo_gebr} LIKE '%{GEBRUIKSDOEL_KEEP}%'
              AND v.{c_vbo_status} IN ({",".join("?" * len(VBO_STATUS_KEEP))})
              AND p.{c_pand_status} IN ({",".join("?" * len(PAND_STATUS_KEEP))})
              AND COALESCE(v.bouwjaar, p.{c_pand_bouwjaar}) BETWEEN {BOUWJAAR_MIN} AND {BOUWJAAR_MAX}
              AND v.{c_vbo_opp} BETWEEN {OPP_MIN_M2} AND {OPP_MAX_M2}
        """
        params = list(VBO_STATUS_KEEP) + list(PAND_STATUS_KEEP)
        LOGGER.info("scanning residential cohort - this is the slow step")
        cohort: dict[str, list[tuple[int, float]]] = {}
        for row in conn.execute(sql, params):
            cohort.setdefault(row["bronhouder"], []).append(
                (row["bouwjaar"], row["oppervlakte"]))
        LOGGER.info("cohort built: %d municipalities (bronhouder codes), %d VBOs total",
                    len(cohort), sum(len(v) for v in cohort.values()))

        muni_rows: list[dict] = []
        for bronhouder, items in cohort.items():
            bouwjaren = [b for b, _ in items]
            opps      = [o for _, o in items]
            muni_rows.append({
                "gem_code":           f"GM{bronhouder}",
                "bronhouder":         bronhouder,
                "n_residential_vbo":  len(items),
                "avg_bouwjaar":       round(statistics.mean(bouwjaren), 2),
                "median_bouwjaar":    int(statistics.median(bouwjaren)),
                "avg_oppervlakte_m2": round(statistics.mean(opps), 2),
                "median_oppervlakte_m2": round(statistics.median(opps), 2),
            })
        muni_rows.sort(key=lambda r: -r["n_residential_vbo"])
        write_csv(muni_rows, out_dir / "bag_municipality_stats.csv")

        # Join to COROP via gemeentecode (GMxxxx) - the cleanest possible match
        corop_lookup: dict[str, dict] = {}
        with corop_csv.open() as f:
            for row in csv.DictReader(f):
                corop_lookup[row["gem_code"].strip()] = row

        by_corop: dict[str, list[dict]] = {}
        unmatched: list[dict] = []
        for m in muni_rows:
            mc = corop_lookup.get(m["gem_code"])
            if not mc:
                unmatched.append(m)
                continue
            by_corop.setdefault(mc["corop_code"], []).append({
                "corop_naam":   mc["corop_naam"],
                "gem_code":     m["gem_code"],
                "gem_naam":     mc["gem_naam"],
                "avg_bouwjaar": m["avg_bouwjaar"],
                "avg_opp":      m["avg_oppervlakte_m2"],
                "n":            m["n_residential_vbo"],
            })
        LOGGER.info("COROP-matched municipalities: %d; unmatched: %d "
                    "(unmatched gem_codes: %s)",
                    sum(len(v) for v in by_corop.values()), len(unmatched),
                    [u["gem_code"] for u in unmatched[:5]])

        corop_rows: list[dict] = []
        for code, ms in by_corop.items():
            if len(ms) < 2:
                continue
            by_year = [m["avg_bouwjaar"] for m in ms]
            by_opp  = [m["avg_opp"] for m in ms]
            corop_rows.append({
                "corop_code":            code,
                "corop_naam":            ms[0]["corop_naam"],
                "n_municipalities":      len(ms),
                "mean_avg_bouwjaar":     round(statistics.mean(by_year), 2),
                "stddev_avg_bouwjaar":   round(statistics.stdev(by_year), 2),
                "range_avg_bouwjaar":    round(max(by_year) - min(by_year), 2),
                "mean_avg_oppervlakte":  round(statistics.mean(by_opp), 2),
                "stddev_avg_oppervlakte": round(statistics.stdev(by_opp), 2),
                "range_avg_oppervlakte": round(max(by_opp) - min(by_opp), 2),
            })
        corop_rows.sort(key=lambda r: -r["stddev_avg_bouwjaar"])
        write_csv(corop_rows, out_dir / "bag_corop_heterogeneity.csv")

    conn.close()
    LOGGER.info("done")


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--gpkg",  type=Path, required=True)
    p.add_argument("--corop", type=Path, default=Path("data/gemeente_corop_2026.csv"))
    p.add_argument("--out",   type=Path, default=Path("data/processed"))
    p.add_argument("-v", "--verbose", action="store_true")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    profile(args.gpkg, args.corop, args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())