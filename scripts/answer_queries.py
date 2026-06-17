"""Run the client-facing RQ queries and print report-ready tables.

Runs the queries from `queries/client_queries.cypher` against the live KG and
prints each result as a small fixed-width table, so the datasheet numbers (Ch2
instance counts, Ch5 RQ answers) reproduce from one command:

    python -m scripts.answer_queries          # all sections
    python -m scripts.answer_queries --rq 2   # just RQ2

Read-only - it never writes to the graph.
"""

from __future__ import annotations

import argparse
import sys

from scripts import neo4j_io

# --- instance counts for Ch2 (Dataset and Knowledge Graph Composition) -------

COUNTS_CYPHER = """
MATCH (n)
RETURN labels(n)[0] AS label, count(*) AS count
ORDER BY count DESC
"""

EDGE_COUNTS_CYPHER = """
MATCH ()-[r]->()
RETURN type(r) AS rel, count(*) AS count
ORDER BY count DESC
"""

# --- the RQ queries (kept in sync with queries/client_queries.cypher) --------

RQ1A = """
MATCH (cs:COROPStats)-[:STATS_OF]->(c:COROP)
RETURN c.naam AS corop, cs.n_municipalities AS n_muni,
       round(cs.avg_bouwjaar_mean, 1)   AS age_mean,
       round(cs.avg_bouwjaar_stddev, 1) AS age_stddev
ORDER BY age_stddev DESC LIMIT 10
"""

RQ2A = """
MATCH (ms:MunicipalityStats)-[:STATS_OF]->(m:Municipality)-[:PART_OF_COROP]->(c:COROP)<-[:STATS_OF]-(cs:COROPStats)
WHERE cs.avg_bouwjaar_stddev > 0
WITH m, c, ms, cs, (ms.avg_bouwjaar - cs.avg_bouwjaar_mean) / cs.avg_bouwjaar_stddev AS age_z
RETURN m.naam AS municipality, c.naam AS corop,
       round(ms.avg_bouwjaar, 1) AS muni_age,
       round(cs.avg_bouwjaar_mean, 1) AS corop_age,
       round(age_z, 2) AS age_z
ORDER BY abs(age_z) DESC LIMIT 15
"""

RQ2C = """
MATCH (ms:MunicipalityStats)-[:STATS_OF]->(m:Municipality)-[:PART_OF_COROP]->(c:COROP)
RETURN m.naam AS municipality, c.naam AS corop,
       round(ms.cert_coverage, 3) AS cert_coverage,
       ms.residential_pand AS pand, ms.pand_with_cert AS pand_with_cert
ORDER BY cert_coverage ASC LIMIT 15
"""

RQ3 = """
MATCH (ms:MunicipalityStats)
WHERE ms.energieklasse_ordinal_mean IS NOT NULL
WITH collect({x: ms.avg_bouwjaar, y: ms.energieklasse_ordinal_mean}) AS age_pairs,
     collect({x: ms.avg_oppervlakte, y: ms.energieklasse_ordinal_mean}) AS area_pairs
UNWIND [ {name: "age_vs_energy", pairs: age_pairs},
         {name: "area_vs_energy", pairs: area_pairs} ] AS series
WITH series.name AS relation, series.pairs AS pairs
WITH relation, size(pairs) AS n,
     reduce(s = 0.0, p IN pairs | s + p.x)       AS sx,
     reduce(s = 0.0, p IN pairs | s + p.y)       AS sy,
     reduce(s = 0.0, p IN pairs | s + p.x * p.y) AS sxy,
     reduce(s = 0.0, p IN pairs | s + p.x * p.x) AS sxx,
     reduce(s = 0.0, p IN pairs | s + p.y * p.y) AS syy
RETURN relation, n,
       round((n * sxy - sx * sy) /
             sqrt((n * sxx - sx * sx) * (n * syy - sy * sy)), 3) AS pearson_r
"""

RQ4A = """
MATCH (c:EnergyCertificate)
OPTIONAL MATCH (c)-[:FOR_PAND]->(rp:Pand) WHERE NOT rp:LabelledNull
WITH c, count(rp) AS np
OPTIONAL MATCH (c)-[:FOR_VBO]->(v) WITH c, np, count(v) AS nv
OPTIONAL MATCH (c)-[:FOR_PAND]->(ln:LabelledNull) WITH c, np, nv, count(ln) AS nn
RETURN
  sum(CASE WHEN np > 0 THEN 1 ELSE 0 END) AS via_real_pand,
  sum(CASE WHEN np = 0 AND nv > 0 THEN 1 ELSE 0 END) AS via_vbo,
  sum(CASE WHEN np = 0 AND nv = 0 AND nn > 0 THEN 1 ELSE 0 END) AS via_labelled_null,
  sum(CASE WHEN np = 0 AND nv = 0 AND nn = 0 THEN 1 ELSE 0 END) AS orphan,
  count(*) AS total
"""

RQ4C = """
MATCH (c:EnergyCertificate)-[:FOR_PAND]->(:Pand)
WITH c, count(*) AS n_pand
RETURN n_pand, count(*) AS n_certs
ORDER BY n_pand
"""

EXCERPT = """
MATCH (cert:EnergyCertificate)-[fp:FOR_PAND]->(p:Pand)-[:LOCATED_IN]->(m:Municipality)
      -[:PART_OF_COROP]->(co:COROP)-[:PART_OF_PROVINCE]->(prov:Province)
MATCH (v:Verblijfsobject)-[:IN_PAND]->(p)
WHERE NOT p:LabelledNull
RETURN p.pand_identificatie AS pand, p.bouwjaar AS bouwjaar, v.oppervlakte AS m2,
       cert.energieklasse AS label, cert.berekende_co2_emissie AS co2,
       round(fp.weight, 3) AS edge_weight,
       m.naam AS municipality, co.naam AS corop, prov.naam AS province
LIMIT 1
"""

SECTIONS = {
    "counts":  [("Node instances by type", COUNTS_CYPHER, {}),
                ("Relationship instances by type", EDGE_COUNTS_CYPHER, {})],
    "1":       [("RQ1a  COROPs by internal age spread", RQ1A, {})],
    "2":       [("RQ2a  Most age-deviant municipalities (z-score)", RQ2A, {}),
                ("RQ2c  Lowest certificate coverage", RQ2C, {})],
    "3":       [("RQ3  Pearson r over municipalities", RQ3, {})],
    "4":       [("RQ4a  Certificate linkage outcome", RQ4A, {}),
                ("RQ4c  Multi-Pand certificate distribution", RQ4C, {})],
    "excerpt": [("Graph excerpt: one resolved dwelling chain", EXCERPT, {})],
}
ORDER = ["counts", "1", "2", "3", "4", "excerpt"]


def _print_table(title: str, records: list) -> None:
    print(f"\n## {title}")
    if not records:
        print("(no rows)")
        return
    cols = list(records[0].keys())
    rows = [[("" if r[c] is None else str(r[c])) for c in cols] for r in records]
    widths = [max(len(cols[i]), *(len(row[i]) for row in rows)) for i in range(len(cols))]
    line = "  ".join(c.ljust(widths[i]) for i, c in enumerate(cols))
    print(line)
    print("  ".join("-" * widths[i] for i in range(len(cols))))
    for row in rows:
        print("  ".join(row[i].ljust(widths[i]) for i in range(len(cols))))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--rq", choices=ORDER, action="append",
                   help="run only these section(s); repeatable")
    neo4j_io.add_connection_args(p)
    args = p.parse_args(argv)

    sections = args.rq or ORDER
    driver = neo4j_io.connect(args.uri, args.user, args.password)
    try:
        for key in sections:
            for title, cypher, params in SECTIONS[key]:
                records, _, _ = driver.execute_query(
                    cypher, database_=neo4j_io.database(), **params)
                _print_table(title, [r.data() for r in records])
    finally:
        driver.close()
    print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
