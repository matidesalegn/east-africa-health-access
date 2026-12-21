# Benchmark results

Each file is one run of `health-access-bench` on the full study area (9 countries) on the
Docker Compose cluster: 2 Spark workers x 2 cores, in a 4-vCPU, 16 GB cloud container.

| File | Experiments |
|---|---|
| `bench_all_20261221T0524_h3_error.*` | `h3_error`: H3 resolution 8 vs exact pixel-level distance |
| `bench_all_20261221T0551.*` | `overlap`, `layout`, `nearest` (with 3, 5 and 10 KNN candidates) |
| `bench_all_20261221T0610.*` | `admin_join` (countries and counties, pieces vs whole polygons, nested loop) |

Experiments were re-run when the code they measure changed; only the latest run of each is kept.
