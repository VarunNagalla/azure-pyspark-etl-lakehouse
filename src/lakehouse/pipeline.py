"""Run the medallion pipeline for one or more batch dates.

    python -m lakehouse.pipeline --landing data/landing --lake data/lake \
        --batch-date 2025-01-01 --batch-date 2025-01-02

In Azure the same entry points are called by Data Factory (see adf/), one batch
per tumbling-window run.
"""
from __future__ import annotations

import argparse
import json
import logging

from . import bronze, gold, silver
from .config import LakeConfig
from .spark import get_spark

log = logging.getLogger("lakehouse")


LAYERS = ("bronze", "silver", "gold")


def run(cfg: LakeConfig, batch_dates: list[str], spark=None, layers=LAYERS) -> list[dict]:
    spark = spark or get_spark(table_format=cfg.table_format)
    results = []
    for bd in sorted(batch_dates):
        r = {"batch_date": bd}
        if "bronze" in layers:
            r["bronze"] = bronze.ingest(spark, cfg, bd)
        if "silver" in layers:
            r["silver"] = silver.run(spark, cfg, bd)
        if "gold" in layers:
            r["gold"] = gold.run(spark, cfg)
        log.info(json.dumps(r))
        results.append(r)
    return results


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", default="data/landing")
    ap.add_argument("--lake", default="data/lake")
    ap.add_argument("--format", default="parquet", choices=["parquet", "delta"])
    ap.add_argument("--batch-date", action="append", required=True)
    ap.add_argument("--layers", default="bronze,silver,gold",
                    help="comma-separated subset, e.g. 'bronze' (one ADF activity per layer)")
    a = ap.parse_args()
    run(LakeConfig(a.landing, a.lake, a.format), a.batch_date, layers=tuple(a.layers.split(",")))


if __name__ == "__main__":
    main()
