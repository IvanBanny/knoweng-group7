"""Fetch the CBS municipality -> COROP region mapping for a given vintage.

The mapping is drawn from CBS open-data table `Gebieden in Nederland <YEAR>`,
exposed as OData v3 at https://opendata.cbs.nl/ODataApi/odata/<TABLE_ID>/.
Each annual vintage is its own table id.

Outputs a tidy CSV with one row per municipality, containing the BAG/CBS
`gemeentecode`, the COROP code/name, the province code/name and current
population.

Run as `python -m scripts.fetch_corop --year 2026 --out data/`.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import sys
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

LOGGER = logging.getLogger(__name__)

CBS_TABLE_FOR_YEAR: dict[int, str] = {
    2024: "85755NED",
    2025: "86059NED",
    2026: "86247NED",
}

CBS_ODATA_ROOT = "https://opendata.cbs.nl/ODataApi/odata"

# Column names in the CBS table - stable per-vintage. If a future vintage
# renames them, update this dict together with adding the new TABLE_ID above
CBS_COLUMNS = {
    "gem_code":   "Code_1",
    "gem_naam":   "Naam_2",
    "corop_code": "Code_10",
    "corop_naam": "Naam_11",
    "prov_code":  "Code_28",
    "prov_naam":  "Naam_29",
    "inwoners":   "Inwonertal_56",
}


@dataclass(frozen=True)
class MunicipalityRecord:
    gem_code:   str
    gem_naam:   str
    corop_code: str
    corop_naam: str
    prov_code:  str
    prov_naam:  str
    inwoners:   int | None


def _fetch_typed_dataset(table_id: str) -> list[dict]:
    """Return the full TypedDataSet rows for a CBS open-data table."""
    select = ",".join(CBS_COLUMNS.values())
    url = f"{CBS_ODATA_ROOT}/{table_id}/TypedDataSet?$select={select}"
    LOGGER.info("GET %s", url)
    with urllib.request.urlopen(url, timeout=60) as resp:
        payload = json.load(resp)
    return payload["value"]


def _normalize(raw: Iterable[dict]) -> list[MunicipalityRecord]:
    """Strip CBS's fixed-width padding and coerce types."""
    out: list[MunicipalityRecord] = []
    for r in raw:
        def s(key: str) -> str:
            return (r.get(key) or "").strip()

        inw_raw = r.get(CBS_COLUMNS["inwoners"])
        try:
            inw = int(inw_raw) if inw_raw is not None else None
        except (TypeError, ValueError):
            inw = None

        rec = MunicipalityRecord(
            gem_code=s(CBS_COLUMNS["gem_code"]),
            gem_naam=s(CBS_COLUMNS["gem_naam"]),
            corop_code=s(CBS_COLUMNS["corop_code"]),
            corop_naam=s(CBS_COLUMNS["corop_naam"]),
            prov_code=s(CBS_COLUMNS["prov_code"]),
            prov_naam=s(CBS_COLUMNS["prov_naam"]),
            inwoners=inw,
        )
        out.append(rec)
    return out


def _write_csv(records: list[MunicipalityRecord], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(MunicipalityRecord.__annotations__))
        w.writeheader()
        for rec in records:
            w.writerow(rec.__dict__)
    LOGGER.info("Wrote %d rows -> %s", len(records), path)


def fetch(year: int, out_dir: Path) -> Path:
    if year not in CBS_TABLE_FOR_YEAR:
        raise KeyError(
            f"No CBS table id known for vintage {year}.  Add it to CBS_TABLE_FOR_YEAR."
        )
    table_id = CBS_TABLE_FOR_YEAR[year]
    raw = _fetch_typed_dataset(table_id)
    records = _normalize(raw)
    out_path = out_dir / f"gemeente_corop_{year}.csv"
    _write_csv(records, out_path)
    return out_path


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--year", type=int, default=2026,
                   choices=sorted(CBS_TABLE_FOR_YEAR.keys()))
    p.add_argument("--out", type=Path, default=Path("data"),
                   help="Output directory for the CSV.")
    p.add_argument("--verbose", "-v", action="store_true")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    fetch(args.year, args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())