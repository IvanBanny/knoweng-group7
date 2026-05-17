"""Profile the EP-Online totaalbestand CSV for the Group 7 datasheet.

The totaalbestand is published monthly by RVO - we currently target the
2026-05-01 vintage, delivered as `v20260501_v4_csv.zip` (~200 MB). The
zip carries one semicolon-delimited CSV per gebouwklasse (woningbouw,
utiliteit).

We stream the CSV (no in-memory pandas materialisation) and emit the
profile artefacts that drop straight into d2:

    data/processed/ep_inventory.csv             - one row per source file in the zip
    data/processed/ep_field_missingness.csv     - per-field non-null counts
    data/processed/ep_energieklasse_dist.csv    - histogram of energy classes
    data/processed/ep_method_split.csv          - NTA8800 vs legacy
    data/processed/ep_municipality_coverage.csv - cert counts per gemeente,
                                                  matched via Pand_postcode prefix
                                                  against the BAG-derived
                                                  municipality lookup, if supplied
    data/processed/ep_bag_link_quality.csv      - distribution of BAG link types -
                                                  direct (Pand_bagpandid populated)
                                                  vs address-only vs unresolved

Reads the zip via `zipfile.ZipFile.open()`, so we never extract to disk.
"""

from __future__ import annotations

import argparse
import csv
import io
import logging
import statistics
import sys
import zipfile
from collections import Counter, defaultdict
from pathlib import Path

LOGGER = logging.getLogger(__name__)

# Field names as they appear in the actual EP-Online totaalbestand CSV
# header - these differ from the `Pand_*` names in the RVO handleiding's
# Bijlage 2 documentation, the wire format is shorter
F_BAGPAND  = "BAGPandIDs"             # semicolon-joined list when multiple
F_BAGVBO   = "BAGVerblijfsobjectID"
F_BAGLIG   = "BAGLigplaatsID"
F_BAGSTAND = "BAGStandplaatsID"
F_POSTCODE = "Postcode"
F_HNUM     = "Huisnummer"
F_HLET     = "Huisletter"
F_HTOEV    = "Huisnummertoevoeging"
F_KLAS     = "Energieklasse"
F_GBKLAS   = "Gebouwklasse"
F_BEREK    = "Berekeningstype"
F_OPN      = "Opnamedatum"
F_REGD     = "Registratiedatum"
F_GELDIG   = "GeldigTot"
F_BEHF     = "Energiebehoefte"
F_PFE      = "PrimaireFossieleEnergie"
F_HER      = "AandeelHernieuwbareEnergie"
F_CO2      = "BerekendeCO2Emissie"
F_VBR      = "BerekendeEnergieverbruik"
F_BOUWJAAR = "Bouwjaar"
F_GBTYPE   = "Gebouwtype"
F_OPP      = "GebruiksoppervlakteThermischeZone"
F_EIDX     = "EnergieIndex"
F_STATUS   = "Status"

# Columns to count missingness on - the subset that drives downstream RQs
MISSINGNESS_COLS = (
    F_BAGPAND, F_BAGVBO, F_BAGLIG, F_BAGSTAND, F_POSTCODE, F_KLAS, F_GBKLAS,
    F_BEREK, F_BEHF, F_PFE, F_HER, F_CO2, F_VBR, F_BOUWJAAR, F_OPP, F_EIDX,
)

# Energieklasse ordinal - lower number means better label
ENERGIEKLASSE_ORDINAL = {
    "A+++++": 1, "A++++": 2, "A+++": 3, "A++": 4, "A+": 5,
    "A": 6, "B": 7, "C": 8, "D": 9, "E": 10, "F": 11, "G": 12,
}


def _open_csvs_in_zip(zip_path: Path) -> list[tuple[str, io.TextIOWrapper, dict]]:
    """Open every CSV inside the zip, peel off the 2-line RVO preamble.

    The totaalbestand carries a two-line preamble before the header:
        PublicatieDatum;<DD-MM-YYYY>
        LaatstVerwerkteMutatievolgnummer;<int>
    We consume them, return the preamble metadata alongside the reader so
    callers can pin the snapshot date and last-processed mutation number.
    """
    z = zipfile.ZipFile(zip_path, "r")
    out = []
    for name in z.namelist():
        if not name.lower().endswith(".csv"):
            continue
        # CSVs are UTF-8 with CRLF line endings, RVO uses ';' as delimiter
        f = io.TextIOWrapper(z.open(name, "r"), encoding="utf-8",
                             errors="replace", newline="")
        meta: dict[str, str] = {}
        for _ in range(2):
            line = f.readline().strip()
            if ";" in line:
                k, v = line.split(";", 1)
                meta[k] = v
        out.append((name, f, meta))
    return out


def _norm_postcode(s: str | None) -> str:
    if not s:
        return ""
    return "".join(s.split()).upper()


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


def profile(zip_path: Path, postcode_to_gem: dict[str, str], out_dir: Path) -> None:
    inventory_rows: list[dict] = []

    total_count = 0
    klas_count: Counter[str] = Counter()
    klas_by_gbklas: dict[str, Counter[str]] = defaultdict(Counter)
    field_present: Counter[str] = Counter()
    link_class: Counter[str] = Counter()
    gem_count: Counter[str] = Counter()
    gem_class_ord: defaultdict[str, list[float]] = defaultdict(list)
    method_count: Counter[str] = Counter()
    bouwjaar_buckets: Counter[str] = Counter()
    pc4_unmatched: Counter[str] = Counter()
    snapshot_meta: dict[str, str] = {}
    bagpand_multi: Counter[int] = Counter()

    for file_name, handle, meta in _open_csvs_in_zip(zip_path):
        snapshot_meta.update(meta)
        LOGGER.info("opening %s (preamble: %s)", file_name, meta)
        reader = csv.DictReader(handle, delimiter=";")
        local_n = 0
        for row in reader:
            total_count += 1
            local_n += 1

            for col in MISSINGNESS_COLS:
                v = row.get(col, "")
                if v not in (None, "", " "):
                    field_present[col] += 1

            klas = (row.get(F_KLAS) or "").strip()
            gbklas = (row.get(F_GBKLAS) or "").strip()
            klas_count[klas] += 1
            if gbklas:
                klas_by_gbklas[gbklas][klas] += 1

            method = (row.get(F_BEREK) or "").strip() or "(unknown)"
            method_count[method] += 1

            bp_raw = (row.get(F_BAGPAND) or "").strip()
            bv = (row.get(F_BAGVBO) or "").strip()
            # BAGPandIDs may be a comma- or semicolon-joined list in the XSD,
            # but in the CSV (which is itself ';'-delimited) it appears as a
            # plain space- or comma-separated string - count distinct ids
            n_pand_ids = 0
            if bp_raw:
                parts = [p for p in bp_raw.replace(",", " ").split() if p]
                n_pand_ids = len(parts)
            bagpand_multi[n_pand_ids] += 1

            if n_pand_ids >= 1:
                link_class["direct_bagpandid"] += 1
            elif bv:
                link_class["direct_bagvboid"] += 1
            elif row.get(F_POSTCODE) and row.get(F_HNUM):
                link_class["address_only"] += 1
            else:
                link_class["unresolved"] += 1

            try:
                bj = int((row.get(F_BOUWJAAR) or "0").strip())
                if bj > 0:
                    decade = bj // 10 * 10
                    bouwjaar_buckets[str(decade)] += 1
            except ValueError:
                pass

            pc = _norm_postcode(row.get(F_POSTCODE))
            pc4 = pc[:4]
            gem = postcode_to_gem.get(pc4)
            if gem:
                gem_count[gem] += 1
                ord_ = ENERGIEKLASSE_ORDINAL.get(klas)
                if ord_ is not None:
                    gem_class_ord[gem].append(ord_)
            elif pc4:
                pc4_unmatched[pc4] += 1

        inventory_rows.append({"file": file_name, "rows": local_n,
                               **{f"preamble.{k}": v for k, v in meta.items()}})
        LOGGER.info("  -> %d rows", local_n)

    write_csv([{"key": k, "value": v} for k, v in snapshot_meta.items()],
              out_dir / "ep_snapshot_meta.csv")

    write_csv(
        [{"n_BAGPandIDs_per_cert": k, "n_certs": v,
          "share_pct": round(100.0 * v / max(total_count, 1), 3)}
         for k, v in sorted(bagpand_multi.items())],
        out_dir / "ep_bagpand_multiplicity.csv",
    )

    write_csv(
        [{"bouwjaar_decade": k, "n_certs": v}
         for k, v in sorted(bouwjaar_buckets.items(), key=lambda x: x[0])],
        out_dir / "ep_bouwjaar_decade.csv",
    )

    klas_by_gbklas_rows = []
    for g, c in klas_by_gbklas.items():
        for k, n in c.most_common():
            klas_by_gbklas_rows.append({"gebouwklasse": g, "energieklasse": k, "n": n})
    write_csv(klas_by_gbklas_rows, out_dir / "ep_klas_by_gebouwklasse.csv")

    write_csv(inventory_rows, out_dir / "ep_inventory.csv")

    miss_rows = [
        {
            "field": col,
            "present": field_present[col],
            "missing": total_count - field_present[col],
            "missing_pct": round(100.0 * (total_count - field_present[col]) / max(total_count, 1), 2),
        }
        for col in MISSINGNESS_COLS
    ]
    write_csv(miss_rows, out_dir / "ep_field_missingness.csv")

    klas_rows = [
        {"energieklasse": k, "n": n,
         "share_pct": round(100.0 * n / max(total_count, 1), 2)}
        for k, n in klas_count.most_common()
    ]
    write_csv(klas_rows, out_dir / "ep_energieklasse_dist.csv")

    method_rows = [
        {"berekeningstype": m, "n": n,
         "share_pct": round(100.0 * n / max(total_count, 1), 2)}
        for m, n in method_count.most_common()
    ]
    write_csv(method_rows, out_dir / "ep_method_split.csv")

    link_rows = [
        {"link_class": k, "n": n,
         "share_pct": round(100.0 * n / max(total_count, 1), 2)}
        for k, n in link_class.most_common()
    ]
    write_csv(link_rows, out_dir / "ep_bag_link_quality.csv")

    if gem_count:
        cov_rows = [
            {
                "gemeente":       gem,
                "n_certificates": n,
                "energieklasse_ordinal_mean":
                    round(statistics.mean(gem_class_ord[gem]), 3)
                    if gem_class_ord[gem] else None,
            }
            for gem, n in gem_count.most_common()
        ]
        write_csv(cov_rows, out_dir / "ep_municipality_coverage.csv")

    if pc4_unmatched:
        miss_pc_rows = [
            {"pc4": pc, "n_cert_unmatched": n}
            for pc, n in pc4_unmatched.most_common(50)
        ]
        write_csv(miss_pc_rows, out_dir / "ep_pc4_unmatched_top50.csv")

    LOGGER.info("done: %d certificates profiled", total_count)


def build_pc4_lookup(postcode_csv: Path | None) -> dict[str, str]:
    """Build a PC4 -> gemeente_naam lookup.

    The lookup is optional - if we don't have BAG yet to derive it,
    profiling proceeds without per-municipality coverage.
    """
    if postcode_csv is None or not postcode_csv.exists():
        LOGGER.warning("no postcode-to-gemeente lookup; per-municipality "
                       "coverage will be skipped")
        return {}
    out: dict[str, str] = {}
    with postcode_csv.open() as f:
        for row in csv.DictReader(f):
            pc4 = (row.get("pc4") or "").strip()
            gem = (row.get("gemeente") or "").strip()
            if pc4 and gem:
                out[pc4] = gem
    LOGGER.info("PC4 lookup: %d entries", len(out))
    return out


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--zip", type=Path, required=True,
                   help="Path to v<YYYYMMDD>_v4_csv.zip")
    p.add_argument("--pc4-lookup", type=Path, default=None,
                   help="Optional CSV with columns 'pc4,gemeente' (built from BAG)")
    p.add_argument("--out", type=Path, default=Path("data/processed"))
    p.add_argument("-v", "--verbose", action="store_true")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    pc4_lookup = build_pc4_lookup(args.pc4_lookup)
    profile(args.zip, pc4_lookup, args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())