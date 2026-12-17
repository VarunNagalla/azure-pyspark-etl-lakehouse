#!/usr/bin/env bash
# Generate 3 days of synthetic landing files and run bronze -> silver -> gold locally.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=src
rm -rf data/landing data/lake
python -m lakehouse.generator --out data/landing --start 2025-01-01 --days 3
python -m lakehouse.pipeline --landing data/landing --lake data/lake \
  --batch-date 2025-01-01 --batch-date 2025-01-02 --batch-date 2025-01-03
python scripts/show_tables.py
