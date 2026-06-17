"""Ingest EP-Online energy certificates into the KG.

Streams the monthly totaalbestand (semicolon CSV inside the zip, 2-line
RVO preamble) and creates one `EnergyCertificate` event node per
certificate, linked to the building it describes.

Design choice (see d2 sec.7, L8 truthmaking): we do NOT deduplicate to
the latest certificate at ingest. Energy class is a weak truth maker - it
changes on renovation/re-registration - so every certificate is kept as a
dated event carrying `registratiedatum`/`geldig_tot`. The "latest valid
certificate per building" rule is applied downstream in
`aggregate_stats.py`, which keeps the multi-cert history queryable.

Linkage hierarchy (Clean-Clean ER, L7), first match wins:
    1. BAGPandIDs present and matched -> FOR_PAND to each matched Pand, weight 1/n
    2. else BAGVerblijfsobjectID matched -> FOR_VBO to the Verblijfsobject
    3. else -> mint a labelled-null Pand (`:Pand:LabelledNull`) keyed by the
               normalised address, linked by FOR_PAND. This is the canonical
               universal solution from data exchange (L4) - the cert stays
               queryable and the null carries the unresolved address as a
               forensic key, so a later BAG snapshot can re-link it. A cert with
               no usable address is keyed by its certificate id instead, so
               distinct unknowns stay distinct.
Step 1 matches real Panden only (`:LabelledNull` excluded), so a re-run fills
gaps and never chains a null onto a null. Steps 1-2 link to buildings already in
the residential cohort, so `scripts/build_bag.py` must run first.

Scope: residential certificates only (`Gebouwklasse = "W"`), matching the
woonfunctie BAG filter. Certificates without a valid `Energieklasse` are
skipped.

    python -m scripts.build_certificates \
        --zip data/raw/ep-online/2026-05-01/totaalbestand.zip -v
    python -m scripts.build_certificates --zip ... --limit 100000   # smoke test
"""

from __future__ import annotations

import argparse
import hashlib
import io
import logging
import re
import sys
import zipfile
from pathlib import Path
from typing import Iterator

from scripts import neo4j_io

LOGGER = logging.getLogger(__name__)

SNAPSHOT_SOURCE = "EP-Online"

VALID_KLASSE = {
    "A+++++", "A++++", "A+++", "A++", "A+",
    "A", "B", "C", "D", "E", "F", "G",
}

INGEST_CYPHER = """
UNWIND $rows AS row
MERGE (c:EnergyCertificate {certificate_id: row.cid})
  SET c.opnamedatum               = date(row.opnamedatum),
      c.registratiedatum          = date(row.registratiedatum),
      c.geldig_tot                = date(row.geldig_tot),
      c.energieklasse             = row.energieklasse,
      c.gebouwklasse              = row.gebouwklasse,
      c.berekeningstype           = row.berekeningstype,
      c.op_basis_van_referentie   = row.op_basis_van_referentie,
      c.energiebehoefte           = row.energiebehoefte,
      c.primaire_fossiele_energie = row.primaire_fossiele_energie,
      c.aandeel_hernieuwbare      = row.aandeel_hernieuwbare,
      c.berekende_co2_emissie     = row.berekende_co2_emissie,
      c.berekende_energieverbruik = row.berekende_energieverbruik,
      c.warmtebehoefte            = row.warmtebehoefte,
      c.thermische_oppervlakte    = row.thermische_oppervlakte
WITH c, row
// 1. Resolve to real residential Panden, never to a labelled null
CALL (c, row) {
    UNWIND row.pand_ids AS pid
    MATCH (p:Pand {pand_identificatie: pid})
    WHERE NOT p:LabelledNull
    MERGE (c)-[r:FOR_PAND]->(p)
    SET   r.weight = row.pand_weight
    RETURN count(p) AS np
}
// 2. VBO fallback when no real Pand resolved - covers a missing pand-id and a
//    pand-id sitting outside the residential cohort
CALL (c, row, np) {
    WITH c, row, np
    WHERE np = 0 AND row.vbo_id IS NOT NULL
    MATCH (v:Verblijfsobject {vbo_identificatie: row.vbo_id})
    MERGE (c)-[:FOR_VBO]->(v)
    RETURN count(v) AS nv
}
// 3. Otherwise mint or reuse the labelled-null Pand (canonical universal
//    solution) - the null carries the unresolved address as a forensic key
CALL (c, row, np, nv) {
    WITH c, row, np, nv
    WHERE np = 0 AND nv = 0
    MERGE (ln:Pand:LabelledNull {pand_identificatie: row.null_pand_id})
      ON CREATE SET ln.is_labelled_null = true,
                    ln.addr_key         = row.addr_key,
                    ln.addr_postcode    = row.addr_postcode,
                    ln.addr_huisnummer  = row.addr_huisnummer,
                    ln.addr_huisletter  = row.addr_huisletter,
                    ln.addr_toevoeging  = row.addr_toevoeging
    MERGE (c)-[r:FOR_PAND]->(ln)
      SET   r.weight = 1.0, r.labelled_null = true
}
"""


# ---------- field parsing ----------

def _date(s: str | None) -> str | None:
    """YYYYMMDD -> ISO YYYY-MM-DD; empty/invalid -> None (date(null)=null)."""
    s = (s or "").strip()
    if len(s) != 8 or not s.isdigit():
        return None
    return f"{s[0:4]}-{s[4:6]}-{s[6:8]}"


def _num(s: str | None) -> float | None:
    """Dutch decimal comma -> float; empty -> None."""
    s = (s or "").strip()
    if not s:
        return None
    try:
        return float(s.replace(",", "."))
    except ValueError:
        return None


def _bool(s: str | None) -> bool | None:
    s = (s or "").strip().lower()
    return {"ja": True, "nee": False}.get(s)


def _pand_ids(raw: str | None) -> list[str]:
    raw = (raw or "").strip()
    if not raw:
        return []
    return [p for p in raw.replace(",", " ").split() if p]


def _norm_addr(raw: dict) -> dict:
    """Normalise the EP address fields into a stable record-linkage key.

    Postcode is uppercased and stripped of all whitespace, huisnummer is
    integer-cast, letter and toevoeging are uppercased, empty becomes None.
    `addr_key` is the joined canonical form that keys the labelled-null Pand -
    None when no postcode plus number survives.
    """
    pc = re.sub(r"\s+", "", (raw.get("Postcode") or "").upper()) or None
    hn_raw = (raw.get("Huisnummer") or "").strip()
    try:
        hn = int(hn_raw)
    except ValueError:
        hn = None
    hl = (raw.get("Huisletter") or "").strip().upper() or None
    tv = (raw.get("Huisnummertoevoeging") or "").strip().upper() or None
    key = None
    if pc and hn is not None:
        key = "|".join(p for p in (pc, str(hn), hl or "", tv or "") if p is not None)
    return {
        "addr_key":        key,
        "addr_postcode":   pc,
        "addr_huisnummer": hn,
        "addr_huisletter": hl,
        "addr_toevoeging": tv,
    }


def _null_pand_id(addr_key: str | None, cid: str) -> str:
    """Stable id for the labelled-null Pand - shared per address, else per cert."""
    if addr_key:
        return "NULL-PC-" + hashlib.sha1(addr_key.encode("utf-8")).hexdigest()
    return "NULL-CID-" + cid


def _cert_id(row: dict) -> str:
    key = "|".join((
        row.get("Registratiedatum", ""), row.get("Opnamedatum", ""),
        row.get("Postcode", ""), row.get("Huisnummer", ""),
        row.get("Huisletter", ""), row.get("Huisnummertoevoeging", ""),
        row.get("BAGVerblijfsobjectID", ""), row.get("BAGPandIDs", ""),
    ))
    return hashlib.sha1(key.encode("utf-8")).hexdigest()


# ---------- streaming ----------

def _stream_certs(zip_path: Path, limit: int | None) -> Iterator[dict]:
    """Yield ingest-ready row dicts; tracks skip reasons on the function."""
    import csv as _csv

    skipped_klasse = skipped_klasse_invalid = skipped_nonres = 0
    kept = 0
    z = zipfile.ZipFile(zip_path, "r")
    for name in z.namelist():
        if not name.lower().endswith(".csv"):
            continue
        f = io.TextIOWrapper(z.open(name, "r"), encoding="utf-8",
                             errors="replace", newline="")
        for _ in range(2):           # peel RVO preamble
            f.readline()
        reader = _csv.DictReader(f, delimiter=";")
        for raw in reader:
            if (raw.get("Gebouwklasse") or "").strip() != "W":
                skipped_nonres += 1
                continue
            klasse = (raw.get("Energieklasse") or "").strip()
            if not klasse:
                skipped_klasse += 1
                continue
            if klasse not in VALID_KLASSE:
                skipped_klasse_invalid += 1
                continue
            reg = _date(raw.get("Registratiedatum"))
            opn = _date(raw.get("Opnamedatum"))
            if reg is None or opn is None:
                continue
            pids = _pand_ids(raw.get("BAGPandIDs"))
            vbo = (raw.get("BAGVerblijfsobjectID") or "").strip() or None
            cid = _cert_id(raw)
            addr = _norm_addr(raw)
            yield {
                "cid":                       cid,
                "opnamedatum":               opn,
                "registratiedatum":          reg,
                "geldig_tot":                _date(raw.get("GeldigTot")),
                "energieklasse":             klasse,
                "gebouwklasse":              "W",
                "berekeningstype":           (raw.get("Berekeningstype") or "").strip(),
                "op_basis_van_referentie":   _bool(raw.get("OpBasisVanReferentiegebouw")),
                "energiebehoefte":           _num(raw.get("Energiebehoefte")),
                "primaire_fossiele_energie": _num(raw.get("PrimaireFossieleEnergie")),
                "aandeel_hernieuwbare":      _num(raw.get("AandeelHernieuwbareEnergie")),
                "berekende_co2_emissie":     _num(raw.get("BerekendeCO2Emissie")),
                "berekende_energieverbruik": _num(raw.get("BerekendeEnergieverbruik")),
                "warmtebehoefte":            _num(raw.get("Warmtebehoefte")),
                "thermische_oppervlakte":    _num(raw.get("GebruiksoppervlakteThermischeZone")),
                "pand_ids":                  pids,
                "pand_weight":               (1.0 / len(pids)) if pids else None,
                "vbo_id":                    vbo,
                "null_pand_id":              _null_pand_id(addr["addr_key"], cid),
                **addr,
            }
            kept += 1
            if limit and kept >= limit:
                _stream_certs.stats = dict(  # type: ignore[attr-defined]
                    kept=kept, skipped_nonres=skipped_nonres,
                    skipped_klasse_missing=skipped_klasse,
                    skipped_klasse_invalid=skipped_klasse_invalid)
                return
    _stream_certs.stats = dict(  # type: ignore[attr-defined]
        kept=kept, skipped_nonres=skipped_nonres,
        skipped_klasse_missing=skipped_klasse,
        skipped_klasse_invalid=skipped_klasse_invalid)


def build(zip_path: Path, snapshot_date: str, limit: int | None,
          driver, batch_size: int) -> None:
    neo4j_io.setup_constraints(driver)
    driver.execute_query(
        "MERGE (s:Snapshot {source: $source, snapshot_date: date($date)})",
        source=SNAPSHOT_SOURCE, date=snapshot_date, database_=neo4j_io.database(),
    )

    LOGGER.info("streaming certificates from %s%s",
                zip_path, f" (limit {limit})" if limit else "")
    sent = neo4j_io.run_batches(
        driver, INGEST_CYPHER, _stream_certs(zip_path, limit),
        batch_size, label="certificates",
    )
    LOGGER.info("stream stats: %s", getattr(_stream_certs, "stats", {}))

    counts, _, _ = driver.execute_query(
        """
        RETURN COUNT { (n:EnergyCertificate) } AS certs,
               COUNT { (:EnergyCertificate)-[:FOR_PAND]->(p:Pand WHERE NOT p:LabelledNull) } AS for_real_pand,
               COUNT { (:EnergyCertificate)-[:FOR_VBO]->()  } AS for_vbo,
               COUNT { (:EnergyCertificate)-[:FOR_PAND]->(:LabelledNull) } AS for_null,
               COUNT { (n:LabelledNull) } AS null_pands,
               COUNT { (c:EnergyCertificate)
                       WHERE NOT (c)-[:FOR_PAND]->() AND NOT (c)-[:FOR_VBO]->()
                     } AS orphan
        """,
        database_=neo4j_io.database(),
    )
    rec = counts[0]
    LOGGER.info("EP loaded: %d rows streamed; %d cert nodes, %d FOR_PAND(real) "
                "edges, %d FOR_VBO edges, %d FOR_PAND(null) edges, "
                "%d labelled-null Pand nodes, %d orphan certs",
                sent, rec["certs"], rec["for_real_pand"], rec["for_vbo"],
                rec["for_null"], rec["null_pands"], rec["orphan"])


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--zip", type=Path, required=True)
    p.add_argument("--snapshot-date", default="2026-05-01")
    p.add_argument("--limit", type=int, default=None,
                   help="cap kept certs for a quick smoke test")
    p.add_argument("-v", "--verbose", action="store_true")
    neo4j_io.add_connection_args(p)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    neo4j_io.configure_logging(args.verbose)
    driver = neo4j_io.connect(args.uri, args.user, args.password)
    try:
        build(args.zip, args.snapshot_date, args.limit, driver, args.batch_size)
    finally:
        driver.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
