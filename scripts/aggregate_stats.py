"""Materialise the derived statistics layer of the KG.

After the physical (BAG), energy (EP-Online) and geography (CBS) layers
are loaded, this script computes per-municipality and per-COROP aggregates
and stores them as `MunicipalityStats` / `COROPStats` nodes wired to their
region with `STATS_OF`. Pre-materialising makes the RQ queries an
O(|region|) lookup instead of an O(|building|) rescan.

Energy figures apply the latest-valid-certificate-per-building rule here
(not at ingest): for each Pand we take the certificate with the greatest
`registratiedatum`, so the multi-certificate history stays in the graph
while the aggregate reflects the current label.

    python -m scripts.aggregate_stats --snapshot-date 2026-05-17 -v
"""

from __future__ import annotations

import argparse
import logging
import sys

from scripts import neo4j_io

LOGGER = logging.getLogger(__name__)

# Lower ordinal = better label; mirrors profile_ep_online.ENERGIEKLASSE_ORDINAL.
KLASSE_ORDINAL = {
    "A+++++": 1, "A++++": 2, "A+++": 3, "A++": 4, "A+": 5,
    "A": 6, "B": 7, "C": 8, "D": 9, "E": 10, "F": 11, "G": 12,
}

# The municipality aggregations are scoped to one `$code` and run in a loop
# over all municipalities. A single graph-wide aggregation would build
# multi-million-row intermediates in one transaction and exhaust the
# transaction memory pool; per-municipality each query touches ~1/342 of
# the graph and stays well within limits.

# 1) Building stats (Pand-level age, VBO-level area/count).
MUNI_BUILDING_CYPHER = """
MATCH (m:Municipality {code: $code})<-[:LOCATED_IN]-(p:Pand)
WITH m,
     count(p)                          AS residential_pand,
     avg(toFloat(p.bouwjaar))          AS avg_bouwjaar,
     percentileDisc(p.bouwjaar, 0.5)   AS median_bouwjaar
OPTIONAL MATCH (m)<-[:LOCATED_IN]-(:Pand)<-[:IN_PAND]-(v:Verblijfsobject)
WITH m, residential_pand, avg_bouwjaar, median_bouwjaar,
     count(v)            AS residential_count,
     avg(v.oppervlakte)  AS avg_oppervlakte
MERGE (st:MunicipalityStats {code: m.code})
SET   st.snapshot_date     = date($date),
      st.residential_pand  = residential_pand,
      st.residential_count = residential_count,
      st.avg_bouwjaar      = avg_bouwjaar,
      st.median_bouwjaar   = median_bouwjaar,
      st.avg_oppervlakte   = avg_oppervlakte
MERGE (st)-[:STATS_OF]->(m)
"""

# 2) Energy stats: latest valid cert per Pand, then aggregate.
MUNI_ENERGY_CYPHER = """
MATCH (m:Municipality {code: $code})<-[:LOCATED_IN]-(p:Pand)
CALL (p) {
    MATCH (p)<-[:FOR_PAND]-(c:EnergyCertificate)
    RETURN c
  UNION
    MATCH (p)<-[:IN_PAND]-(:Verblijfsobject)<-[:FOR_VBO]-(c:EnergyCertificate)
    RETURN c
}
WITH p, c ORDER BY c.registratiedatum DESC
WITH p, head(collect(c)) AS latest
WHERE latest IS NOT NULL
WITH count(p)                          AS pand_with_cert,
     avg($ord[latest.energieklasse])   AS klasse_ord_mean,
     avg(latest.berekende_co2_emissie) AS avg_co2
MATCH (st:MunicipalityStats {code: $code})
SET   st.pand_with_cert             = pand_with_cert,
      st.cert_coverage              = toFloat(pand_with_cert) / st.residential_pand,
      st.energieklasse_ordinal_mean = klasse_ord_mean,
      st.avg_berekende_co2          = avg_co2
"""

# 3) COROP stats: mean/stddev over the municipality stats in each region.
COROP_CYPHER = """
MATCH (st:MunicipalityStats)-[:STATS_OF]->(m:Municipality)-[:PART_OF_COROP]->(c:COROP)
WITH c,
     count(st)                              AS n_municipalities,
     avg(st.avg_bouwjaar)                   AS avg_bouwjaar_mean,
     stDev(st.avg_bouwjaar)                 AS avg_bouwjaar_stddev,
     avg(st.avg_oppervlakte)                AS avg_oppervlakte_mean,
     stDev(st.avg_oppervlakte)              AS avg_oppervlakte_stddev,
     avg(st.energieklasse_ordinal_mean)     AS klasse_ord_mean,
     stDev(st.energieklasse_ordinal_mean)   AS klasse_ord_std
MERGE (cs:COROPStats {code: c.code})
SET   cs.snapshot_date              = date($date),
      cs.n_municipalities           = n_municipalities,
      cs.avg_bouwjaar_mean          = avg_bouwjaar_mean,
      cs.avg_bouwjaar_stddev        = avg_bouwjaar_stddev,
      cs.avg_oppervlakte_mean       = avg_oppervlakte_mean,
      cs.avg_oppervlakte_stddev     = avg_oppervlakte_stddev,
      cs.energieklasse_ordinal_mean = klasse_ord_mean,
      cs.energieklasse_ordinal_std  = klasse_ord_std
MERGE (cs)-[:STATS_OF]->(c)
"""


def build(snapshot_date: str, driver) -> None:
    neo4j_io.setup_constraints(driver)
    db = neo4j_io.database()

    codes_res, _, _ = driver.execute_query(
        "MATCH (m:Municipality) RETURN m.code AS code ORDER BY code",
        database_=db,
    )
    codes = [r["code"] for r in codes_res]
    LOGGER.info("aggregating over %d municipalities", len(codes))

    for i, code in enumerate(codes, 1):
        driver.execute_query(MUNI_BUILDING_CYPHER, database_=db,
                             code=code, date=snapshot_date)
        driver.execute_query(MUNI_ENERGY_CYPHER, database_=db,
                             code=code, ord=KLASSE_ORDINAL)
        if i % 50 == 0 or i == len(codes):
            LOGGER.info("  municipality stats: %d/%d", i, len(codes))

    LOGGER.info("computing COROP stats")
    driver.execute_query(COROP_CYPHER, database_=db, date=snapshot_date)

    counts, _, _ = driver.execute_query(
        """
        RETURN COUNT { (n:MunicipalityStats) } AS muni,
               COUNT { (n:COROPStats)        } AS corop
        """,
        database_=db,
    )
    rec = counts[0]
    LOGGER.info("stats layer: %d MunicipalityStats, %d COROPStats",
                rec["muni"], rec["corop"])


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--snapshot-date", default="2026-05-17")
    p.add_argument("-v", "--verbose", action="store_true")
    neo4j_io.add_connection_args(p)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    neo4j_io.configure_logging(args.verbose)
    driver = neo4j_io.connect(args.uri, args.user, args.password)
    try:
        build(args.snapshot_date, driver)
    finally:
        driver.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
