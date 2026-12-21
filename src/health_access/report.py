"""Serve the gold layer: DuckDB queries over GeoParquet, a Markdown summary and two maps.

DuckDB reads the lake directly (no Spark, no server), which is how an analyst or a
dashboard would consume these tables. Geometry is WKB; shapely decodes it for the maps.
"""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path

from health_access.config import Config

log = logging.getLogger(__name__)

OUT = Path(os.environ.get("REPORT_DIR", "docs/results"))


def _tbl(cfg: Config, layer: str, name: str, partitioned: bool = True) -> str:
    pattern = "*/*.parquet" if partitioned else "*.parquet"
    return f"read_parquet('{cfg.table(layer, name)}/{pattern}', hive_partitioning = {str(partitioned).lower()})"


def _md(rows: list[tuple], headers: list[str]) -> str:
    def fmt(v):
        if isinstance(v, float):
            return f"{v:,.1f}" if abs(v) >= 100 else f"{v:.3g}"
        if isinstance(v, int):
            return f"{v:,}"
        return "" if v is None else str(v)

    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(fmt(v) for v in r) + " |" for r in rows]
    return "\n".join(lines)


def country_summary(con, cfg: Config) -> list[tuple]:
    k = f"{cfg.headline_km:g}"
    countries = ", ".join(f"'{c}'" for c in cfg.countries)
    return con.execute(f"""
        SELECT name, round(population / 1e6, 2) AS population_m,
               round(100 * share_within_2km, 1), round(100 * share_within_{k}km, 1), round(100 * share_within_10km, 1),
               round(median_dist_facility_km, 1), round(median_dist_hospital_km, 1),
               facilities, round(facilities_per_100k, 2)
        FROM {_tbl(cfg, 'gold', 'admin_access')}
        WHERE level = 0 AND country IN ({countries})
        ORDER BY population DESC
    """).fetchall()


def study_total(con, cfg: Config) -> tuple:
    countries = ", ".join(f"'{c}'" for c in cfg.countries)
    return con.execute(f"""
        SELECT sum(population), sum(pop_within_{cfg.headline_km:g}km), sum(pop_within_10km), sum(facilities)
        FROM {_tbl(cfg, 'gold', 'admin_access')} WHERE level = 0 AND country IN ({countries})
    """).fetchone()


def worst_counties(con, cfg: Config, n: int = 10) -> list[tuple]:
    countries = ", ".join(f"'{c}'" for c in cfg.countries)
    k = f"{cfg.headline_km:g}"
    return con.execute(f"""
        SELECT a.name, p.name AS region, a.country, round(a.population / 1e3) AS population_k,
               round(100 * a.share_within_{k}km, 1), round(a.median_dist_facility_km, 1), a.facilities
        FROM {_tbl(cfg, 'gold', 'admin_access')} a
        LEFT JOIN {_tbl(cfg, 'gold', 'admin_access')} p ON p.area_id = a.parent_id
        WHERE a.level = 2 AND a.population > 100000 AND a.country IN ({countries})
        ORDER BY (1 - a.share_within_{k}km) * a.population DESC LIMIT {n}
    """).fetchall()


def hotspots(con, cfg: Config, n: int = 10) -> list[tuple]:
    countries = ", ".join(f"'{c}'" for c in cfg.countries)
    return con.execute(f"""
        SELECT country, coalesce(admin2_name, admin1_name), admin1_name, round(underserved_population),
               round(mean_dist_km, 1)
        FROM {_tbl(cfg, 'gold', 'underserved_hotspots', partitioned=False)}
        WHERE country IN ({countries})
        ORDER BY underserved_population DESC LIMIT {n}
    """).fetchall()


def facility_sources(con, cfg: Config) -> tuple[list[tuple], list[tuple]]:
    kept = con.execute(f"""
        SELECT source, level, count(*) FROM {_tbl(cfg, 'silver', 'facilities')}
        WHERE in_study_area GROUP BY ALL ORDER BY ALL
    """).fetchall()
    rejected = con.execute(f"""
        SELECT reject_reason, count(*) FROM {_tbl(cfg, 'silver', 'facilities_rejected', partitioned=False)}
        GROUP BY ALL ORDER BY 2 DESC
    """).fetchall()
    return kept, rejected


def _polys(geom):
    import shapely

    if isinstance(geom, shapely.Polygon):
        return [geom]
    if isinstance(geom, shapely.MultiPolygon):
        return list(geom.geoms)
    return [g for g in getattr(geom, "geoms", []) if isinstance(g, shapely.Polygon)]


def _path(polygon):
    """matplotlib Path for a polygon with holes (exterior CCW, holes CW, non-zero fill)."""
    import numpy as np
    from matplotlib.path import Path as MplPath
    from shapely.geometry.polygon import orient

    p = orient(polygon, 1.0)
    verts, codes = [], []
    for ring in [p.exterior, *p.interiors]:
        xy = np.asarray(ring.coords)
        verts.append(xy)
        codes += [MplPath.MOVETO] + [MplPath.LINETO] * (len(xy) - 2) + [MplPath.CLOSEPOLY]
    return MplPath(np.concatenate(verts), codes)


def _draw(ax, geoms, values, cmap, norm, edge="none", lw=0.0):
    from matplotlib.collections import PatchCollection
    from matplotlib.patches import PathPatch

    patches, vals = [], []
    for g, v in zip(geoms, values, strict=True):
        for p in _polys(g):
            patches.append(PathPatch(_path(p)))
            vals.append(v)
    pc = PatchCollection(patches, cmap=cmap, norm=norm, edgecolor=edge, linewidths=lw)
    pc.set_array(vals)
    ax.add_collection(pc)
    return pc


def _outline(ax, geoms, color="#333333", lw=0.6):
    for g in geoms:
        for p in _polys(g):
            x, y = p.exterior.xy
            ax.plot(x, y, color=color, linewidth=lw)


def maps(con, cfg: Config, out: Path) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import shapely
    from matplotlib.colors import BoundaryNorm, ListedColormap

    countries = ", ".join(f"'{c}'" for c in cfg.countries)
    k = f"{cfg.headline_km:g}"
    grid = con.execute(f"""SELECT geometry, mean_dist_km FROM {_tbl(cfg, 'gold', 'access_grid')}
                       WHERE country IN ({countries}) AND population >= 50""").fetchall()
    level0 = con.execute(f"""SELECT geometry FROM {_tbl(cfg, 'gold', 'admin_access')}
                         WHERE level = 0 AND country IN ({countries})""").fetchall()
    # Finest level per country: counties, or regions where a country has no county level.
    level2 = con.execute(f"""
        WITH a AS (SELECT * FROM {_tbl(cfg, 'gold', 'admin_access')} WHERE country IN ({countries})),
             finest AS (SELECT country, max(level) AS lv FROM a GROUP BY country)
        SELECT geometry, share_within_{k}km, level FROM a JOIN finest USING (country)
        WHERE a.level = finest.lv AND a.population > 0""").fetchall()
    hs = con.execute(f"""SELECT geometry FROM {_tbl(cfg, 'gold', 'underserved_hotspots', partitioned=False)}
                     WHERE country IN ({countries})""").fetchall()
    outlines = [shapely.from_wkb(bytes(r[0])) for r in level0]
    paths = []

    bands = [0, *cfg.distance_bands_km, 1000]
    cmap = ListedColormap(["#1a9850", "#91cf60", "#fee08b", "#fc8d59", "#d73027"])
    norm = BoundaryNorm(bands, cmap.N)
    fig, ax = plt.subplots(figsize=(9, 9), dpi=130)
    pc = _draw(ax, [shapely.from_wkb(bytes(r[0])) for r in grid], [r[1] for r in grid], cmap, norm)
    _outline(ax, outlines)
    centres = [shapely.from_wkb(bytes(r[0])).centroid for r in hs]
    ax.scatter([c.x for c in centres], [c.y for c in centres], s=36, facecolors="none", edgecolors="black",
               linewidths=1.2, zorder=5)
    ax.autoscale()
    ax.set_aspect("equal")
    ax.set_axis_off()
    cb = fig.colorbar(pc, ax=ax, shrink=0.6, ticks=bands[:-1])
    cb.set_label("population-weighted mean distance to the nearest mapped facility (km)")
    ax.set_title("Distance to the nearest mapped health facility\nH3 resolution-6 cells; black circles: "
                 "largest underserved hotspots", fontsize=10)
    p = out / "distance_map.png"
    fig.savefig(p, bbox_inches="tight")
    plt.close(fig)
    paths.append(p)

    fig, ax = plt.subplots(figsize=(9, 9), dpi=130)
    pc = _draw(ax, [shapely.from_wkb(bytes(r[0])) for r in level2], [r[1] for r in level2], "RdYlGn",
               matplotlib.colors.Normalize(0, 1), edge="#ffffff", lw=0.2)
    _outline(ax, outlines)
    ax.autoscale()
    ax.set_aspect("equal")
    ax.set_axis_off()
    cb = fig.colorbar(pc, ax=ax, shrink=0.6)
    cb.set_label(f"share of people within {k} km of a mapped facility")
    ax.set_title(f"People within {k} km of a mapped health facility, by county / zone", fontsize=10)
    p = out / "county_share_map.png"
    fig.savefig(p, bbox_inches="tight")
    plt.close(fig)
    paths.append(p)
    return paths


def main(cfg: Config) -> None:
    import duckdb

    out = OUT
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    k = f"{cfg.headline_km:g}"
    pop, within_k, within_10, n_fac = study_total(con, cfg)
    summary = {"countries": cfg.countries, "population": pop, f"share_within_{k}km": within_k / pop,
               "share_within_10km": within_10 / pop, "facilities": n_fac}
    kept, rejected = facility_sources(con, cfg)
    parts = [
        f"# Results: {', '.join(cfg.countries)}",
        "",
        f"{pop / 1e6:,.1f} million people in {len(cfg.countries)} countries; "
        f"{100 * within_k / pop:.1f}% live within {k} km of a mapped health facility and "
        f"{100 * within_10 / pop:.1f}% within 10 km (straight-line distance).",
        "",
        "## By country",
        "",
        _md(country_summary(con, cfg), ["Country", "People (M)", "% ≤ 2 km", f"% ≤ {k} km", "% ≤ 10 km",
                                        "Median km", "Median km to hospital", "Facilities", "Per 100k"]),
        "",
        "## Counties and zones with the most people beyond the headline distance",
        "",
        _md(worst_counties(con, cfg), ["County / zone", "Region", "Country", "People (k)", f"% ≤ {k} km",
                                       "Median km", "Facilities"]),
        "",
        "## Largest underserved hotspots",
        "",
        _md(hotspots(con, cfg), ["Country", "County / zone", "Region", f"People > {cfg.underserved_km:g} km",
                                 "Mean km"]),
        "",
        "## Facilities by source",
        "",
        _md(kept, ["Source", "Level", "Kept"]),
        "",
        _md(rejected, ["Rejected because", "Records"]),
    ]
    (out / "summary.md").write_text("\n".join(parts) + "\n")
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    for p in maps(con, cfg, out):
        log.info("wrote %s", p)
    log.info("wrote %s", out / "summary.md")
    print("\n".join(parts))
