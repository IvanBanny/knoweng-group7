"""Render the RQ2 choropleth: municipal building-age deviation from COROP mean.

For every municipality we compute the z-score

    z = (muni_avg_bouwjaar - corop_mean_avg_bouwjaar) / corop_stddev_avg_bouwjaar

i.e. how far a municipality's mean construction year sits from the mean of the
municipal means in its own COROP region (units = COROP-level sigma). This is the
RQ2 statistic ("which municipalities are misrepresented by their COROP
context"); a large |z| means the COROP aggregate hides this municipality.

Inputs:
    data/processed/bag_municipality_stats.csv   gem_code, avg_bouwjaar, n_residential_vbo
    data/processed/bag_corop_heterogeneity.csv  corop_code, mean/stddev_avg_bouwjaar
    data/gemeente_corop_2026.csv                gem_code -> corop_code mapping
    municipal boundary GeoJSON (cartomap, cached under data/raw/geo/)

Outputs:
    figures/choropleth_age_zscore.svg
    figures/choropleth_age_zscore.png
"""

import urllib.request
from pathlib import Path

import geopandas as gpd
import matplotlib as mpl
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.colors import TwoSlopeNorm

mpl.use("Agg")

ROOT = Path(__file__).resolve().parent.parent
PROC = ROOT / "data" / "processed"
GEO_URL = "https://cartomap.github.io/nl/wgs84/gemeente_2025.geojson"
GEO_CACHE = ROOT / "data" / "raw" / "geo" / "gemeente_2025.geojson"
OUT = ROOT / "figures"


def load_geo() -> gpd.GeoDataFrame:
    if not GEO_CACHE.exists():
        GEO_CACHE.parent.mkdir(parents=True, exist_ok=True)
        print(f"fetching {GEO_URL}")
        urllib.request.urlretrieve(GEO_URL, GEO_CACHE)
    gdf = gpd.read_file(GEO_CACHE)
    return gdf.rename(columns={"statcode": "gem_code", "statnaam": "gem_naam"})


def build_zscores() -> pd.DataFrame:
    muni = pd.read_csv(PROC / "bag_municipality_stats.csv")
    corop = pd.read_csv(PROC / "bag_corop_heterogeneity.csv")
    mapping = pd.read_csv(ROOT / "data" / "gemeente_corop_2026.csv")

    df = muni.merge(mapping[["gem_code", "corop_code"]], on="gem_code", how="left")
    df = df.merge(
        corop[["corop_code", "mean_avg_bouwjaar", "stddev_avg_bouwjaar"]],
        on="corop_code",
        how="left",
    )
    df["z"] = (df["avg_bouwjaar"] - df["mean_avg_bouwjaar"]) / df["stddev_avg_bouwjaar"]
    return df


def main() -> None:
    gdf = load_geo()
    z = build_zscores()
    merged = gdf.merge(z[["gem_code", "z", "avg_bouwjaar", "n_residential_vbo"]],
                       on="gem_code", how="left")

    matched = merged["z"].notna().sum()
    print(f"geojson features: {len(gdf)}  z-scores: {len(z)}  matched: {matched}")
    miss = merged.loc[merged["z"].isna(), "gem_naam"].tolist()
    if miss:
        print(f"unmatched ({len(miss)}): {miss}")

    OUT.mkdir(exist_ok=True)
    vmax = 3.0
    norm = TwoSlopeNorm(vmin=-vmax, vcenter=0.0, vmax=vmax)

    fig, ax = plt.subplots(figsize=(7.2, 7.2))
    merged.plot(
        column="z",
        cmap="RdBu",
        norm=norm,
        linewidth=0.15,
        edgecolor="white",
        missing_kwds={"color": "#dddddd", "label": "no data"},
        ax=ax,
    )
    ax.set_axis_off()
    # Title omitted: LaTeX caption describes the map

    sm = plt.cm.ScalarMappable(cmap="RdBu", norm=norm)
    cbar = fig.colorbar(sm, ax=ax, fraction=0.03, pad=0.01, extend="both")
    cbar.set_label(r"deviation from COROP mean ($\sigma$)")

    # Label the strongest outliers
    out = merged.dropna(subset=["z"]).copy()
    out["absz"] = out["z"].abs()
    for _, r in out.nlargest(6, "absz").iterrows():
        c = r.geometry.representative_point()
        ax.annotate(f"{r['gem_naam']} ({r['z']:+.1f})", xy=(c.x, c.y),
                    fontsize=6.5, ha="center",
                    bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.7))

    fig.tight_layout()
    for ext, kw in (("pdf", {}), ("svg", {}), ("png", {"dpi": 300})):
        p = OUT / f"choropleth_age_zscore.{ext}"
        fig.savefig(p, bbox_inches="tight", **kw)
        print(f"wrote {p}")


if __name__ == "__main__":
    main()
