# East Africa health facility access: geospatial big data on Spark, Sedona and H3

By Matiwos Desalegn ([matidata.ethioneural.com](https://matidata.ethioneural.com/)). MIT licensed.

How far do people in East Africa live from a health facility? This project answers that for
**314 million people in 9 countries** (Ethiopia, Kenya, Tanzania, Uganda, Rwanda, Burundi,
South Sudan, Eritrea, Djibouti) by joining 30 m population grids with open maps of health
facilities and administrative areas, on a Spark cluster with Apache Sedona and H3. Every
component and dataset is open source or open data, and it runs on a laptop.

![Walkthrough](docs/images/walkthrough.gif)

[Watch the 1080p walkthrough (MP4)](docs/video/walkthrough.mp4) or [on YouTube](https://youtu.be/LcFGmdRldeQ). It is a captioned slideshow made
from saved maps and benchmark results, not a screen recording.

```
make build up
make extract download        # Overture Maps from S3, HRSL population tiles (~470 MB)
make pipeline report         # bronze -> silver -> gold on the cluster, then DuckDB + maps
```

![Distance to the nearest mapped health facility](docs/results/distance_map.png)

## Architecture

```mermaid
flowchart LR
  subgraph src[Open data on AWS]
    O[Overture Maps GeoParquet<br/>places 13 GB, divisions, base]
    H[Meta HRSL 30 m population<br/>Cloud Optimized GeoTIFFs]
  end
  subgraph land[landing zone]
    OE[study-area extract<br/>bbox pushdown]
    HT[11 tiles + manifest<br/>SHA-256]
  end
  subgraph spark[Spark 4.1 + Sedona 1.9 standalone cluster]
    B[bronze<br/>pixels as row/col integers<br/>Overture as published]
    S[silver<br/>H3 population cells, facilities,<br/>admin areas + pieces]
    G[gold<br/>cell access, admin access,<br/>hotspots, map grid]
    Q[(ops: dq_results,<br/>job_runs)]
  end
  D[DuckDB report<br/>summary + maps]
  O -->|pyarrow, row-group pruning| OE --> B
  H -->|idempotent download| HT -->|rasterio in mapInArrow| B
  B --> S --> G --> D
  B & S & G -.checks.-> Q
```

| Layer | Table | What it holds | Write pattern |
|---|---|---|---|
| bronze | `population_pixels` | every populated 30 m pixel: tile, row, col, people, overlap flag | partition overwrite per tile |
| bronze | `overture_divisions`, `overture_places`, `overture_land_use`, `hrsl_tiles` | sources as published, plus lineage | partition overwrite per Overture release |
| silver | `admin_areas`, `admin_area_pieces` | country / region / county polygons, valid, with parents; pieces of at most 256 vertices | partition overwrite per country |
| silver | `population_h3` | people per H3 resolution-8 cell, with country, region and county | per country, sorted by H3 |
| silver | `facilities`, `facilities_rejected` | hospitals and primary care, classified, de-duplicated, placed; rejects with a reason | per country |
| gold | `cell_access` | each populated cell: nearest facility, nearest hospital, distance band | per country, sorted by H3, 16 MB row groups |
| gold | `admin_access` | people within 2 / 5 / 10 / 20 km, weighted median distance, facility counts, per country, region and county | per country |
| gold | `underserved_hotspots`, `access_grid` | top underserved areas per country; resolution-6 grid for maps | overwrite |
| ops | `dq_results`, `job_runs` | every data quality check and job timing | append |

| Service | Role | UI |
|---|---|---|
| spark-master | standalone cluster manager | http://localhost:8080 |
| spark-worker-1, spark-worker-2 | 2 cores and 5 GB each | |
| job | driver: `make pipeline`, `make report`, `make bench` | http://localhost:4040 while a job runs |
| fetch | extract and download steps (internet, no Spark) | |
| history (profile `ui`) | Spark history server over `data/spark-events` | http://localhost:18080 |

## Results on real data

Measured on the Docker Compose cluster above (2 workers x 2 cores) in a 4-vCPU, 16 GB cloud
container, starting from an empty folder with `make up extract download pipeline report`. Overture release 2026-12-16.0, HRSL v1.5.

| Step | Input | Output | Time |
|---|---|---|---:|
| extract Overture | 13 GB places, 4.6 GB divisions, base land use (global) | 10,184 health places, 3,285 OSM medical areas, 1,159 admin areas | 63 s |
| download HRSL | 11 tiles, 470 MB | landing zone + manifest | 8 s here |
| bronze | 4.58 billion pixels read in 1,146 chunks (of 13.4 billion in the tiles) | 69,534,653 populated pixels, 88 MB | 95 s |
| silver | 69.5M pixels, 13,469 facility records, 1,159 polygons | 1,375,975 H3 cells (314.2M people), 9,744 facilities | 110 s |
| gold | 1.38M cells x 9,744 facilities | cell, admin, hotspot and grid tables | 39 s |
| whole pipeline, empty lake | | | **4 min 17 s** |
| report (DuckDB) | gold tables | summary + 2 maps | 4 s |

33 data quality checks ran; every error check passed. Two warnings are worth knowing:
283 pixels hold more than 1,000 people each (0.15% of the population: HRSL spreads census
counts over few detected buildings in some remote areas), and Somalia was dropped from the
study area because HRSL covers only 0.3 million people there (a density check now warns
about any study country like it).

### What the data shows

| Country | People (M) | % within 2 km | % within 5 km | % within 10 km | Median km | Mapped facilities |
|---|---:|---:|---:|---:|---:|---:|
| Ethiopia | 114.5 | 9.1 | 15.2 | 24.7 | 20.7 | 573 |
| Tanzania | 59.6 | 24.5 | 39.7 | 57.3 | 7.8 | 1,319 |
| Kenya | 53.9 | 30.1 | 50.9 | 73.8 | 4.9 | 2,980 |
| Uganda | 45.7 | 19.7 | 36.8 | 60.0 | 7.7 | 1,317 |
| Rwanda | 12.9 | 14.8 | 34.8 | 66.3 | 7.5 | 176 |
| Burundi | 11.9 | 38.9 | 83.5 | 98.9 | 2.6 | 541 |
| South Sudan | 11.2 | 18.1 | 28.7 | 37.2 | 18.8 | 203 |
| Eritrea | 3.5 | 12.0 | 22.0 | 32.4 | 17.6 | 22 |
| Djibouti | 0.95 | 57.5 | 71.7 | 76.1 | 1.5 | 31 |

The nine countries hold 7,162 of the 9,744 facilities. The rest are across a border and stay in,
because people near a border may use them.

**Read this as access to *mapped* facilities.** Open maps hold far fewer facilities than
exist: Ethiopia has thousands of health centres and health posts, the open sources 573. So
the shares above are low estimates of straight-line access, and the biggest gaps (Ethiopia, Rwanda, Eritrea) say as
much about where open maps need work as about where clinics are missing. Rwanda scoring
below Burundi reverses the real picture for exactly that reason. The pipeline takes a
national master facility list (`facilities.extra_facility_csv`) to fix this with official
data; see [docs/decisions.md](docs/decisions.md#3-facilities-open-maps-are-incomplete-so-the-pipeline-accepts-a-master-list).

The county view and the full tables (worst zones, hotspots, sources, rejects) are in
[docs/results/summary.md](docs/results/summary.md).

![Share of people within 5 km of a mapped facility, by county or zone](docs/results/county_share_map.png)

### Engineering experiments

`health-access-bench` runs each design question as A/B variants on the same data on the
cluster above, writes to Spark's `noop` sink so only the computation is timed, repeats each
variant twice and reports the median. Raw results: [benchmarks/results/](benchmarks/results/).
The benchmarks ran on an earlier build of the lake, which kept 9,808 facilities.

| Question | Variants | Result |
|---|---|---|
| Nearest facility, 1,375,975 cells x 9,808 facilities | exact spheroid KNN: 586 s · planar KNN: 3.1 s, 2,280 cells wrong (up to 2.45 km) · planar, 3 candidates re-ranked: 6.7 s, 17 cells wrong (up to 509 m) · **planar, 5 candidates re-ranked: 7.8 s, 0 wrong** · 10 candidates: 13.7 s, 0 wrong · broadcast BallTree: 10.4 s, 0 wrong | **75x faster than exact, same answer on every cell**; the pipeline uses 5 |
| Point in polygon: 1.38M cells into 9 countries | whole country polygons (up to tens of thousands of vertices): 75.8 s · pieces of at most 256 vertices: 0.8 s | **92x faster** after `ST_SubDivideExplode` |
| Point in polygon: 1.38M cells into 998 counties | broadcast index, whole polygons: 6.9 s · broadcast index, pieces: 6.8 s · partitioned spatial join: 11.2 s | county polygons are small enough; subdividing adds nothing here |
| Spatial index or not (19,756 sampled cells, 998 counties) | nested loop (Sedona optimiser off): 145.5 s · broadcast spatial index: 3.9 s | **37x faster**, and the index time is mostly fixed overhead |
| Tile overlaps (69.5M pixels, 115,569 in overlaps) | shuffle every pixel: 60.0 s · shuffle only flagged overlap pixels: 32.4 s | **1.9x faster**, identical population (difference 2e-12) |
| File layout: a 30 x 30 km query around Mekelle on Ethiopia's cells (1 MB row groups) | hash order (what a group-by leaves): 135 of 135 row groups read · sorted by H3: 11 of 135 | **12x fewer row groups** read from the same file |
| What H3 costs: share within 5 km, H3 resolution 8 vs exact distance for each of 69.5M pixels | pixel-level BallTree: 422 s · gold layer: seconds | within 0.21 points in 8 countries, 0.89 in Djibouti (Ethiopia 15.21% vs 15.24%) |

Three honest notes. The 3-candidate shortcut I started with was wrong for 17 cells, which is
why the benchmark compares against the exact answer on every cell instead of a sample.
Subdividing polygons matters for countries, not counties. And the BallTree is also exact and
close in speed; the Sedona KNN stays because it needs no driver-side collect and scales
with the facility table.

### Tuning I did along the way

- **A filter that cost 60 times the scan.** Finding pixels in tile overlaps with a 23-term
  SQL predicate took 240 s on a 4 s scan at full scale. The flag is now computed with numpy
  during the raster read, and only flagged pixels (about 1%) go through the resolving shuffle.
- **A hash join hiding a spatial join.** The facility de-duplication joined on
  `a.level = b.level AND ST_DWithin(...)`. Spark saw the equality and planned a hash join on
  level, evaluating the distance for every same-level pair. One distance-only join per level
  lets Sedona use its spatial index: 94 s down to 5 s.
- **`coalesce(1)` is not free.** Writing the small rejects table with `coalesce(1)` pulled the
  upstream joins into a single task. `repartition(1)` keeps them parallel.
- **A shortcut checked against the exact answer.** Re-ranking 3 planar KNN candidates was
  wrong for 17 of 1.38 million cells (up to 509 m); 5 candidates match the exact spheroid
  KNN everywhere for 1 s more.
- **Cache what a spatial join reads three times.** Assigning country, region and county
  re-read and re-joined the facilities each time. Caching, and computing the subdivided
  polygons once, took silver from 523 s to 110 s and the full run from 11 min 36 s to 4 min 17 s.

## Engineering practices

- Pinned, versioned sources (Overture release, HRSL file versions, SHA-256 in the manifest);
  no data in the repository.
- Landing zone written atomically (`.part` files, temp files then rename), idempotent
  (skip complete files and extracts), with manifests for lineage.
- Medallion layers with dynamic partition overwrite: re-running a country or a tile replaces
  only its partitions. The integration test runs the pipeline twice to prove it. The facilities
  table is the exception: it is rebuilt whole, so a changed study area leaves nothing behind.
- Data quality as code, persisted per run; error checks stop the run.
- Conservation checks: every person read from the rasters is either in a study-area cell or
  counted as outside, and gold matches silver to 1e-9.
- One Docker image for every Spark role, the driver, the tests and the extract steps.
- Unit tests for the raster, source, facility and distance logic; an end-to-end test on a
  synthetic country with overlapping tiles and one record per rejection rule. Both suites pass
  locally in the image. The CI workflow is set up to run lint, both suites and the real-data
  pipeline on Rwanda and Burundi; it has not run on GitHub yet.

Design choices are explained in [docs/decisions.md](docs/decisions.md).

## Quick start

Needs Docker with Compose, 4 cores and about 12 GB of free memory. The containers run as
uid 1000; if your user has another uid, run `chmod -R a+w data docs/results benchmarks/results`
after `make data`.

```bash
make build up                      # Spark master, 2 workers, job container
make sample                        # Rwanda + Burundi end to end (2 min 6 s here, empty folder)
make extract download              # all 9 countries (~470 MB of tiles)
make pipeline report               # writes docs/results/summary.md and the maps
make bench                         # experiments -> benchmarks/results
make test                          # unit + integration tests in the image
```

`SCOPE=--sample` limits any target to Rwanda and Burundi. To add a national facility list,
set `facilities.extra_facility_csv` in `config/pipeline.yaml` to a CSV with `id, name,
level, lon, lat` (level `hospital` or `primary_care`) inside `data/`.

Behind a TLS-inspecting proxy, give the image build your CA:
`docker build --secret id=extra_ca,src=/path/to/ca.pem -f docker/Dockerfile .`

## Project layout

```
config/pipeline.yaml        study area, pinned sources, H3, facility rules, distance bands
docker/                     Dockerfile (one image), entrypoint, spark-defaults.conf, jar fetcher
src/health_access/
  sources/                  Overture extract (pyarrow, bbox pushdown), HRSL download
  raster.py                 chunk planning, pixel extraction (pure functions)
  facilities.py             name normalisation and matching rules
  jobs/                     bronze, silver, gold
  quality.py                data quality checks
  report.py                 DuckDB summary and maps
  bench.py                  engineering experiments
tests/unit, tests/integration
docs/decisions.md           design decisions
docs/results/               summary and maps from the last full run
benchmarks/results/         measured experiment results (JSON + Markdown)
```

## Data and licences

- Code: MIT License, copyright (c) 2026 Matiwos Desalegn. You may reuse it if you keep the
  copyright and licence notice (see [LICENSE](LICENSE)).
- Population: [High Resolution Settlement Layer](https://dataforgood.facebook.com/dfg/tools/high-resolution-population-density-maps)
  by Data for Good at Meta and CIESIN, CC BY 4.0, read from the `dataforgood-fb-data`
  bucket on AWS Open Data.
- Places: [Overture Maps Foundation](https://overturemaps.org/) `places` theme,
  CDLA Permissive 2.0 (sources include Meta and Microsoft).
- Admin areas and OSM medical areas: Overture `divisions` and `base` themes, derived from
  OpenStreetMap, © OpenStreetMap contributors, ODbL 1.0.
- The maps in `docs/results` are derived from these datasets and carry the same attribution.
- Every component is open source: Apache Spark, Apache Sedona, H3, GDAL/rasterio, DuckDB,
  Apache Arrow, shapely, matplotlib.
