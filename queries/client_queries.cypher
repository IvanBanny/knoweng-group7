// Client-facing queries for HousingKG-NL (Group 7)
// ===================================================
// Each query reads the materialized stats layer (MunicipalityStats /
// COROPStats), so it touches a few hundred region nodes instead of rescanning
// the 8.2M-dwelling base graph - an O(|region|) lookup. Run
// `python -m scripts.answer_queries` to print all of them, or paste one into
// Neo4j Browser / cypher-shell.
//
// Energy is summarised by an ordinal label score - 1 = A+++++ (best) to 12 = G
// (worst). Lower bouwjaar = older stock, higher ordinal = worse label.


// ----------------------------------------------------------------------------
// RQ1. To what extent do municipalities within the same COROP region differ in
//      housing stock characteristics and energy performance?
//      The COROP-internal spread (stddev over its municipalities) measures it
//      directly - large spread means the COROP average hides its members.
// ----------------------------------------------------------------------------

// RQ1a. COROPs ranked by internal spread of building age
MATCH (cs:COROPStats)-[:STATS_OF]->(c:COROP)
RETURN c.code AS corop, c.naam AS naam,
       cs.n_municipalities                AS n_muni,
       round(cs.avg_bouwjaar_mean, 1)     AS age_mean,
       round(cs.avg_bouwjaar_stddev, 1)   AS age_stddev
ORDER BY age_stddev DESC
LIMIT 10;

// RQ1b. COROPs ranked by internal spread of energy label
MATCH (cs:COROPStats)-[:STATS_OF]->(c:COROP)
WHERE cs.energieklasse_ordinal_std IS NOT NULL
RETURN c.code AS corop, c.naam AS naam,
       round(cs.energieklasse_ordinal_mean, 2) AS energy_mean,
       round(cs.energieklasse_ordinal_std, 2)  AS energy_stddev
ORDER BY energy_stddev DESC
LIMIT 10;

// RQ1c. Drill into one heterogeneous COROP - its municipalities, oldest first
//       (parameter $corop, e.g. "CR26" Agglomeratie 's-Gravenhage)
MATCH (ms:MunicipalityStats)-[:STATS_OF]->(m:Municipality)-[:PART_OF_COROP]->(c:COROP {code: $corop})
RETURN m.code AS gem, m.naam AS naam,
       round(ms.avg_bouwjaar, 1)   AS avg_bouwjaar,
       ms.residential_count        AS dwellings,
       round(ms.avg_oppervlakte, 1) AS avg_m2,
       round(ms.energieklasse_ordinal_mean, 2) AS energy_ord
ORDER BY avg_bouwjaar ASC;


// ----------------------------------------------------------------------------
// RQ2. Which municipalities are most at risk of being misrepresented by their
//      COROP-level context? The largest |z| from the COROP mean answers it.
// ----------------------------------------------------------------------------

// RQ2a. Most age-deviant municipalities - signed z, negative = older than region
MATCH (ms:MunicipalityStats)-[:STATS_OF]->(m:Municipality)-[:PART_OF_COROP]->(c:COROP)<-[:STATS_OF]-(cs:COROPStats)
WHERE cs.avg_bouwjaar_stddev > 0
WITH m, c, ms, cs,
     (ms.avg_bouwjaar - cs.avg_bouwjaar_mean) / cs.avg_bouwjaar_stddev AS age_z
RETURN m.naam AS municipality, c.naam AS corop,
       round(ms.avg_bouwjaar, 1)        AS muni_age,
       round(cs.avg_bouwjaar_mean, 1)   AS corop_age,
       round(age_z, 2)                  AS age_z
ORDER BY abs(age_z) DESC
LIMIT 15;

// RQ2b. Combined age and energy risk - municipalities far from their COROP on
//       either lens (the two outlier cohorts in the report)
MATCH (ms:MunicipalityStats)-[:STATS_OF]->(m:Municipality)-[:PART_OF_COROP]->(c:COROP)<-[:STATS_OF]-(cs:COROPStats)
WHERE cs.avg_bouwjaar_stddev > 0 AND cs.energieklasse_ordinal_std > 0
WITH m, c,
     (ms.avg_bouwjaar - cs.avg_bouwjaar_mean) / cs.avg_bouwjaar_stddev AS age_z,
     (ms.energieklasse_ordinal_mean - cs.energieklasse_ordinal_mean) / cs.energieklasse_ordinal_std AS energy_z,
     ms.cert_coverage AS coverage
RETURN m.naam AS municipality, c.naam AS corop,
       round(age_z, 2)    AS age_z,
       round(energy_z, 2) AS energy_z,
       round(coverage, 3) AS cert_coverage
ORDER BY (abs(age_z) + abs(energy_z)) DESC
LIMIT 15;

// RQ2c. Where the COROP energy aggregate is itself thin - lowest cert coverage,
//       so the aggregate rests on few certificates
MATCH (ms:MunicipalityStats)-[:STATS_OF]->(m:Municipality)-[:PART_OF_COROP]->(c:COROP)
RETURN m.naam AS municipality, c.naam AS corop,
       round(ms.cert_coverage, 3) AS cert_coverage,
       ms.residential_pand        AS pand,
       ms.pand_with_cert          AS pand_with_cert
ORDER BY cert_coverage ASC
LIMIT 15;


// ----------------------------------------------------------------------------
// RQ3. Do BAG housing characteristics relate to EP-Online energy performance?
//      Pearson r across municipalities, closed-form over the stats layer. A
//      negative r(age, ordinal) means newer stock carries a better label.
// ----------------------------------------------------------------------------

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
             sqrt((n * sxx - sx * sx) * (n * syy - sy * sy)), 3) AS pearson_r;


// ----------------------------------------------------------------------------
// RQ4. Integration challenges - how cleanly EP-Online links into BAG.
// ----------------------------------------------------------------------------

// RQ4a. Certificate linkage outcome (the record-linkage / data-exchange result)
MATCH (c:EnergyCertificate)
OPTIONAL MATCH (c)-[:FOR_PAND]->(rp:Pand) WHERE NOT rp:LabelledNull
WITH c, count(rp) AS np
OPTIONAL MATCH (c)-[:FOR_VBO]->(v) WITH c, np, count(v) AS nv
OPTIONAL MATCH (c)-[:FOR_PAND]->(ln:LabelledNull) WITH c, np, nv, count(ln) AS nn
RETURN
  sum(CASE WHEN np > 0 THEN 1 ELSE 0 END)                  AS via_real_pand,
  sum(CASE WHEN np = 0 AND nv > 0 THEN 1 ELSE 0 END)       AS via_vbo,
  sum(CASE WHEN np = 0 AND nv = 0 AND nn > 0 THEN 1 ELSE 0 END) AS via_labelled_null,
  sum(CASE WHEN np = 0 AND nv = 0 AND nn = 0 THEN 1 ELSE 0 END) AS orphan,
  count(*)                                                  AS total;

// RQ4b. Labelled-null Panden minted for unresolved certificates (data exchange)
MATCH (ln:LabelledNull)
RETURN count(ln)                                          AS labelled_null_pands,
       sum(CASE WHEN ln.addr_key IS NOT NULL THEN 1 ELSE 0 END) AS with_address_key,
       sum(CASE WHEN ln.addr_key IS NULL     THEN 1 ELSE 0 END) AS address_unknown;

// RQ4c. Multi-Pand certificates (the unbounded BAGPandIDs list), weighted 1/n
MATCH (c:EnergyCertificate)-[r:FOR_PAND]->(:Pand)
WITH c, count(*) AS n_pand
RETURN n_pand, count(*) AS n_certs
ORDER BY n_pand;


// ----------------------------------------------------------------------------
// Graph excerpt for the report - one resolved dwelling chain end to end.
// ----------------------------------------------------------------------------
MATCH (cert:EnergyCertificate)-[fp:FOR_PAND]->(p:Pand)-[:LOCATED_IN]->(m:Municipality)
      -[:PART_OF_COROP]->(co:COROP)-[:PART_OF_PROVINCE]->(prov:Province)
MATCH (v:Verblijfsobject)-[:IN_PAND]->(p)
WHERE NOT p:LabelledNull
RETURN p.pand_identificatie AS pand, p.bouwjaar AS bouwjaar,
       v.oppervlakte AS m2, cert.energieklasse AS label,
       cert.berekende_co2_emissie AS co2, round(fp.weight, 3) AS edge_weight,
       m.naam AS municipality, co.naam AS corop, prov.naam AS province
LIMIT 1;
