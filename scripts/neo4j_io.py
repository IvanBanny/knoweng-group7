"""Shared Neo4j plumbing for the Group 7 KG build scripts.

Every `build_*.py` and `aggregate_stats.py` talks to the database through
this module, so connection handling, batched writes and the schema-key
constraints live in exactly one place.

Connection defaults match the local Docker container
(`docker run ... neo4j:5.26`); override via environment:

    NEO4J_URI       (default "bolt://localhost:7687")
    NEO4J_USER      (default "neo4j")
    NEO4J_PASSWORD  (default "knoweng123")
    NEO4J_DATABASE  (default "neo4j")

The write path is a batched `UNWIND` - we hand the server a list of row
dicts per transaction and let one Cypher statement fan them out into
nodes/edges. This is the standard idiom for loading millions of rows over
Bolt without one network round-trip per row.
"""

from __future__ import annotations

import argparse
import logging
import os
from typing import Iterable, Iterator, Sequence

from neo4j import Driver, GraphDatabase

LOGGER = logging.getLogger(__name__)

DEFAULT_URI = "bolt://localhost:7687"
DEFAULT_USER = "neo4j"
DEFAULT_PASSWORD = "knoweng123"
DEFAULT_DATABASE = "neo4j"
DEFAULT_BATCH_SIZE = 10_000


# ---------- connection ----------

def connect(
    uri:      str | None = None,
    user:     str | None = None,
    password: str | None = None,
) -> Driver:
    """Open a verified driver, falling back to env then to local defaults."""
    uri = uri or os.environ.get("NEO4J_URI", DEFAULT_URI)
    user = user or os.environ.get("NEO4J_USER", DEFAULT_USER)
    password = password or os.environ.get("NEO4J_PASSWORD", DEFAULT_PASSWORD)
    driver = GraphDatabase.driver(uri, auth=(user, password))
    driver.verify_connectivity()
    LOGGER.info("connected to %s as %s", uri, user)
    return driver


def database() -> str:
    return os.environ.get("NEO4J_DATABASE", DEFAULT_DATABASE)


def add_connection_args(p: argparse.ArgumentParser) -> None:
    """Attach the standard --uri/--user/--password flags to a parser."""
    p.add_argument("--uri", default=None, help=f"bolt URI (default {DEFAULT_URI})")
    p.add_argument("--user", default=None, help=f"user (default {DEFAULT_USER})")
    p.add_argument("--password", default=None, help="password (default from env)")
    p.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)


# ---------- batched writes ----------

def _chunked(rows: Iterable[dict], size: int) -> Iterator[list[dict]]:
    batch: list[dict] = []
    for r in rows:
        batch.append(r)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def run_batches(
    driver:     Driver,
    cypher:     str,
    rows:       Iterable[dict],
    batch_size: int = DEFAULT_BATCH_SIZE,
    label:      str = "rows",
    **params,
) -> int:
    """Run `cypher` once per batch with the batch bound as `$rows`.

    `cypher` must consume the parameter list, e.g.

        UNWIND $rows AS row
        MERGE (m:Municipality {code: row.code})
        SET   m.naam = row.naam

    Any extra keyword args are passed as constant query parameters on
    every batch (e.g. a shared snapshot date).

    Returns the total number of rows sent.
    """
    total = 0
    db = database()
    for batch in _chunked(rows, batch_size):
        driver.execute_query(cypher, rows=batch, database_=db, **params)
        total += len(batch)
        LOGGER.info("  %s: %d sent", label, total)
    return total


# ---------- schema constraints ----------
#
# Mirrors the EXCLUSIVE MANDATORY SINGLETON keys in schema/kg_schema.pgs.
# Neo4j Community enforces uniqueness + existence natively; the richer
# GFD/GED/GDC rules in the schema stay spec-only (documented in d2).

CONSTRAINTS: Sequence[str] = (
    "CREATE CONSTRAINT province_code  IF NOT EXISTS FOR (n:Province)          REQUIRE n.code IS UNIQUE",
    "CREATE CONSTRAINT corop_code     IF NOT EXISTS FOR (n:COROP)             REQUIRE n.code IS UNIQUE",
    "CREATE CONSTRAINT muni_code      IF NOT EXISTS FOR (n:Municipality)      REQUIRE n.code IS UNIQUE",
    "CREATE CONSTRAINT pand_id        IF NOT EXISTS FOR (n:Pand)              REQUIRE n.pand_identificatie IS UNIQUE",
    "CREATE CONSTRAINT vbo_id         IF NOT EXISTS FOR (n:Verblijfsobject)   REQUIRE n.vbo_identificatie IS UNIQUE",
    "CREATE CONSTRAINT cert_id        IF NOT EXISTS FOR (n:EnergyCertificate) REQUIRE n.certificate_id IS UNIQUE",
    "CREATE CONSTRAINT mustat_code    IF NOT EXISTS FOR (n:MunicipalityStats) REQUIRE n.code IS UNIQUE",
    "CREATE CONSTRAINT corstat_code   IF NOT EXISTS FOR (n:COROPStats)        REQUIRE n.code IS UNIQUE",
    "CREATE CONSTRAINT snapshot_key   IF NOT EXISTS FOR (n:Snapshot)          REQUIRE (n.source, n.snapshot_date) IS UNIQUE",
)


def setup_constraints(driver: Driver) -> None:
    """Create all uniqueness constraints; idempotent (IF NOT EXISTS)."""
    db = database()
    for stmt in CONSTRAINTS:
        driver.execute_query(stmt, database_=db)
    LOGGER.info("ensured %d constraints", len(CONSTRAINTS))


def configure_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.INFO if verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    # The server echoes deprecation/schema notices on every batch; useful
    # once, deafening at 800 batches. Keep only genuine errors.
    logging.getLogger("neo4j.notifications").setLevel(logging.ERROR)
