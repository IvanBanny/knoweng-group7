"""Render the RQ2 choropleths: how far each municipality deviates from its COROP.

Two lenses on the same question, both as a COROP-relative z-score (units = the
spread of municipal means inside the municipality's own COROP):

    age_z    = (muni avg_bouwjaar         - COROP mean) / COROP stddev   (BAG)
    energy_z = (muni energieklasse ordinal - COROP mean) / COROP stddev  (EP-Online)

A large |z| means the COROP aggregate hides this municipality. The two panels
are oriented so that RED = worse than its region (older / less energy-efficient)
and BLUE = better, so the eye can confirm the two lenses pick out the same
places -- which they do (muni-level Pearson r between age and energy ordinal is
printed, ~-0.84: newer stock -> better label).

Inputs come from the deliverable KG - the materialized MunicipalityStats and
COROPStats that answer the RQs, so the map matches the graph rather than the
separate profiling CSVs:
    MunicipalityStats -[:STATS_OF]-> Municipality -[:PART_OF_COROP]-> COROP
    COROPStats        -[:STATS_OF]-> COROP  (region mean and stddev)
    municipal boundary GeoJSON (cartomap, cached under data/raw/geo/)

Outputs (figures/):
    choropleth_age_zscore.{pdf,svg,png}    single age map (kept for reference)
    choropleth_dual_zscore.{pdf,svg,png}   age | energy side-by-side (poster)
"""

import urllib.request
from pathlib import Path

import geopandas as gpd
import matplotlib as mpl
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.colors import TwoSlopeNorm

from scripts import neo4j_io

mpl.use("Agg")

ROOT = Path(__file__).resolve().parent.parent
GEO_URL = "https://cartomap.github.io/nl/wgs84/gemeente_2025.geojson"
GEO_CACHE = ROOT / "data" / "raw" / "geo" / "gemeente_2025.geojson"
OUT = ROOT / "figures"
VMAX = 3.0
NORM = TwoSlopeNorm(vmin=-VMAX, vcenter=0.0, vmax=VMAX)


def load_geo() -> gpd.GeoDataFrame:
    if not GEO_CACHE.exists():
        GEO_CACHE.parent.mkdir(parents=True, exist_ok=True)
        print(f"fetching {GEO_URL}")
        urllib.request.urlretrieve(GEO_URL, GEO_CACHE)
    gdf = gpd.read_file(GEO_CACHE)
    return gdf.rename(columns={"statcode": "gem_code", "statnaam": "gem_naam"})


# Each municipality's deviation in units of its own COROP's spread, read from
# the materialized stats layer
ZSCORE_CYPHER = """
MATCH (ms:MunicipalityStats)-[:STATS_OF]->(m:Municipality)
      -[:PART_OF_COROP]->(c:COROP)<-[:STATS_OF]-(cs:COROPStats)
RETURN m.code AS gem_code,
       m.naam AS gem_naam,
       ms.avg_bouwjaar               AS avg_bouwjaar,
       ms.energieklasse_ordinal_mean AS energy_ord,
       cs.avg_bouwjaar_mean          AS corop_age_mean,
       cs.avg_bouwjaar_stddev        AS corop_age_std,
       cs.energieklasse_ordinal_mean AS corop_energy_mean,
       cs.energieklasse_ordinal_std  AS corop_energy_std
"""


def build_zscores() -> pd.DataFrame:
    driver = neo4j_io.connect()
    try:
        records, _, _ = driver.execute_query(
            ZSCORE_CYPHER, database_=neo4j_io.database())
    finally:
        driver.close()
    df = pd.DataFrame([r.data() for r in records])

    # Lower bouwjaar = older = worse, higher energy ordinal = worse. A nonzero
    # COROP stddev is required - a singleton COROP has none, so z is undefined.
    df["age_z"] = (df["avg_bouwjaar"] - df["corop_age_mean"]) / df["corop_age_std"]
    df["energy_z"] = (df["energy_ord"] - df["corop_energy_mean"]) / df["corop_energy_std"]

    r = df["avg_bouwjaar"].corr(df["energy_ord"])
    print(f"muni-level Pearson r(avg_bouwjaar, energy ordinal) = {r:.3f}")
    for col in ("age_z", "energy_z"):
        n = df[col].notna().sum()
        print(f"  |{col}|>1.5: {(df[col].abs() > 1.5).sum()} of {n}")
    return df


def _draw(ax, gdf: gpd.GeoDataFrame, col: str, cmap: str, title: str,
          label_outliers: bool = False) -> None:
    gdf.plot(column=col, cmap=cmap, norm=NORM, linewidth=0.15, edgecolor="white",
             missing_kwds={"color": "#dddddd"}, ax=ax)
    ax.set_axis_off()
    ax.set_title(title, fontsize=11)
    if label_outliers:
        out = gdf.dropna(subset=[col]).copy()
        out["absz"] = out[col].abs()
        for _, r in out.nlargest(6, "absz").iterrows():
            c = r.geometry.representative_point()
            ax.annotate(f"{r['gem_naam']} ({r[col]:+.1f})", xy=(c.x, c.y),
                        fontsize=6, ha="center",
                        bbox=dict(boxstyle="round,pad=0.12", fc="white", ec="none", alpha=0.7))


def _save(fig, stem: str) -> None:
    for ext, kw in (("pdf", {}), ("svg", {}), ("png", {"dpi": 300})):
        p = OUT / f"{stem}.{ext}"
        fig.savefig(p, bbox_inches="tight", **kw)
        print(f"wrote {p}")


def main() -> None:
    gdf = load_geo()
    z = build_zscores()
    cols = ["gem_code", "age_z", "energy_z", "avg_bouwjaar", "energy_ord"]
    merged = gdf.merge(z[cols], on="gem_code", how="left")

    matched = merged["age_z"].notna().sum()
    print(f"geojson features: {len(gdf)}  matched: {matched}")
    miss = merged.loc[merged["age_z"].isna(), "gem_naam"].tolist()
    if miss:
        print(f"unmatched ({len(miss)}): {miss}")

    OUT.mkdir(exist_ok=True)

    # RED = worse than region in both panels. age: older = lower bouwjaar =
    # negative z -> RdBu maps negative to red. energy: worse = higher ordinal =
    # positive z -> RdBu_r maps positive to red.
    fig, axes = plt.subplots(1, 2, figsize=(11.0, 6.4))
    _draw(axes[0], merged, "age_z", "RdBu", "Building age (BAG)", label_outliers=True)
    _draw(axes[1], merged, "energy_z", "RdBu_r", "Energy label (EP-Online)")
    sm = plt.cm.ScalarMappable(cmap="RdBu", norm=NORM)
    cbar = fig.colorbar(sm, ax=axes, fraction=0.025, pad=0.01, extend="both")
    cbar.set_label(r"deviation from COROP mean ($\sigma$); red = worse than region")
    _save(fig, "choropleth_dual_zscore")

    # Single age map, kept for reference / fallback.
    figs, ax = plt.subplots(figsize=(7.2, 7.2))
    _draw(ax, merged, "age_z", "RdBu", "", label_outliers=True)
    sm2 = plt.cm.ScalarMappable(cmap="RdBu", norm=NORM)
    cb2 = figs.colorbar(sm2, ax=ax, fraction=0.03, pad=0.01, extend="both")
    cb2.set_label(r"deviation from COROP mean ($\sigma$)")
    _save(figs, "choropleth_age_zscore")


if __name__ == "__main__":
    main()
