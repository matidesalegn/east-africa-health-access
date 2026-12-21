"""Command line entry point: `health-access <step>`."""
from __future__ import annotations

import argparse
import logging
import sys
import time
import uuid
from datetime import UTC, datetime

from health_access import config as config_mod
from health_access import quality as dq

log = logging.getLogger("health_access")

SPARK_STEPS = ("bronze", "silver", "gold")


def _record_run(spark, cfg, run_id: str, step: str, started: datetime, seconds: float, status: str) -> None:
    row = [(run_id, step, started, round(seconds, 1), status, ",".join(cfg.countries))]
    spark.createDataFrame(row, "run_id STRING, step STRING, started_at TIMESTAMP, seconds DOUBLE, status STRING, "
                               "countries STRING").coalesce(1).write.mode("append").parquet(
        cfg.table("ops", "job_runs"))


def run_spark_steps(cfg, steps: list[str], run_id: str) -> None:
    from health_access.jobs import bronze, gold, silver
    from health_access.session import build_session

    jobs = {"bronze": bronze.run, "silver": silver.run, "gold": gold.run}
    spark = build_session(cfg, app=f"health-access-{'-'.join(steps)}")
    try:
        for step in steps:
            started, t0 = datetime.now(UTC).replace(tzinfo=None), time.time()
            log.info("=== %s (run %s, countries %s)", step, run_id, ",".join(cfg.countries))
            try:
                results = jobs[step](spark, cfg, run_id)
                dq.record(spark, results, run_id, cfg.table("ops", "dq_results"))
            except Exception:
                _record_run(spark, cfg, run_id, step, started, time.time() - t0, "failed")
                raise
            _record_run(spark, cfg, run_id, step, started, time.time() - t0, "succeeded")
            log.info("=== %s done in %.0f s", step, time.time() - t0)
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="health-access", description=__doc__)
    p.add_argument("step", choices=["extract-overture", "download-population", *SPARK_STEPS, "all", "report"])
    p.add_argument("--config", default=str(config_mod.DEFAULT_CONFIG))
    p.add_argument("--sample", action="store_true", help="use the sample countries from the config")
    p.add_argument("--countries", help="comma-separated ISO alpha-2 codes, overrides the config")
    p.add_argument("--force", action="store_true", help="re-extract even if the landing zone is complete")
    p.add_argument("--run-id", default=None)
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for noisy in ("py4j", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    cfg = config_mod.load(args.config)
    if args.sample:
        cfg = cfg.with_countries(cfg.sample_countries)
    if args.countries:
        cfg = cfg.with_countries([c.strip().upper() for c in args.countries.split(",")])
    config_mod.validate(cfg)
    run_id = args.run_id or f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"

    if args.step == "extract-overture":
        from health_access.sources import overture

        overture.extract(cfg, cfg.countries, force=args.force)
    elif args.step == "download-population":
        from health_access.sources import hrsl

        hrsl.fetch(cfg, cfg.countries)
    elif args.step == "report":
        from health_access import report

        report.main(cfg)
    else:
        run_spark_steps(cfg, list(SPARK_STEPS) if args.step == "all" else [args.step], run_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
