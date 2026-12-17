# Getting started — a beginner's step-by-step guide

**Project:** Azure PySpark ETL Lakehouse · **Author:** Varun Nagalla

This guide assumes you have never run this project before. It explains what the pipeline does, how to
download it, how to create the data, how to run it on your own laptop, and how it would run in Azure.
Everything uses **synthetic (fake) data**, so nothing here is real patient information.

---

## 1. What does this project do? (the big picture)

A health insurer receives new files every day: member lists, insurance claims, and clinic visit records.
The files are messy — duplicates, missing values, wrong amounts. This project is an **ETL pipeline**
(Extract, Transform, Load) that cleans them in three layers, called the **medallion architecture**:

```
Landing   raw files dropped each day (CSV and JSON)
   │
Bronze    copy of the files, unchanged, plus "where did this come from and when" columns
   │
Silver    cleaned: correct data types, bad rows moved to quarantine, duplicates removed,
   │      personal details hidden, member history tracked (SCD Type 2)
   │
Gold      business-ready summary tables for dashboards (Power BI, Snowflake, Synapse)
```

| Word | Plain meaning |
|---|---|
| **PySpark** | Python library for processing large data in parallel (Apache Spark) |
| **DataFrame** | A table in memory, like an Excel sheet you work with in code |
| **Parquet / Delta** | Efficient file formats for big tables (Delta adds history and safe updates) |
| **Quarantine** | A separate table where rows that failed a check are kept with the reason |
| **SCD Type 2** | "Slowly Changing Dimension": when a member changes plan, keep the old row (closed) and add a new row, so history is never lost |
| **De-identification** | Removing or hiding personal details (names, phone numbers) |
| **ADF** | Azure Data Factory — Azure's tool for scheduling and running pipelines |
| **ADLS Gen2** | Azure Data Lake Storage — cloud storage for the data files |

---

## 2. Install the tools (one time)

| Tool | Why you need it | Where to get it |
|---|---|---|
| **Git** | To download (clone) the project | https://git-scm.com/downloads |
| **Python 3.9 – 3.12** | Runs the pipeline | https://www.python.org/downloads/ (Windows: tick "Add Python to PATH") |
| **Java 17** | Spark runs on Java | https://adoptium.net (Temurin 17) |

Check in a terminal (Windows: *PowerShell*; Mac: *Terminal*):

```bash
git --version
python --version     # Mac/Linux may need python3
java -version        # should say 17
```

> **Windows note:** Spark runs most smoothly inside **WSL** (Windows Subsystem for Linux: run `wsl --install`
> in an admin PowerShell, restart, then follow the Linux commands below). It can also run natively, but you
> may need to set `HADOOP_HOME` with `winutils.exe`.

---

## 3. Download (clone) the project

```bash
git clone https://github.com/VarunNagalla/azure-pyspark-etl-lakehouse.git
cd azure-pyspark-etl-lakehouse
```

No Git? On the GitHub page click **Code → Download ZIP**, unzip it, and open a terminal in that folder.

### What's inside

| Folder / file | What it holds |
|---|---|
| `src/lakehouse/generator.py` | Makes the fake daily files |
| `src/lakehouse/bronze.py` | Step 1: load the raw files |
| `src/lakehouse/silver.py` | Step 2: clean, check, de-identify, build member history |
| `src/lakehouse/gold.py` | Step 3: business tables |
| `src/lakehouse/validation.py` | The data-quality rules |
| `src/lakehouse/privacy.py` | Hiding personal details |
| `src/lakehouse/scd2.py` | Member history (SCD Type 2) |
| `src/lakehouse/pipeline.py` | Runs the steps in order |
| `tests/` | Automatic checks |
| `adf/` | Azure Data Factory pipeline definition (JSON) |
| `snowflake/` | SQL to load the results into Snowflake |
| `docs/` | Storage layout, privacy safeguards, SCD2 explained, sample output |

---

## 4. Set up Python (one time)

```bash
python -m venv .venv
# Turn it on:
#   Windows PowerShell:  .venv\Scripts\Activate.ps1
#   Mac / Linux / WSL:   source .venv/bin/activate
pip install -r requirements-dev.txt
```

This installs PySpark, pytest and the plotting library. You'll see `(.venv)` in your terminal when it's on.

---

## 5. Get the data

The data is generated, not downloaded. Tell Python where the code is, then run the generator:

```bash
# Mac / Linux / WSL
export PYTHONPATH=src
# Windows PowerShell
$env:PYTHONPATH="src"

python -m lakehouse.generator --out data/landing --start 2025-01-01 --days 3
```

This creates three days of files, laid out the way they would land in cloud storage:

```
data/landing/members/2025/01/01/members_20250101.csv
data/landing/claims/2025/01/01/claims_20250101.csv
data/landing/encounters/2025/01/01/encounters_20250101.json
... and the same for 01/02 and 01/03
```

Open a claims CSV in Excel to look at it. Each day the generator adds **5 deliberately bad claim rows**
(duplicate, missing member, negative amount, unknown status, unknown member), and from day 2 some members
change plan or ZIP code — so there is something for the checks and the history tracking to do.

---

## 6. Run the pipeline

**One command (Mac/Linux/WSL, or Git Bash on Windows):**

```bash
bash scripts/run_local.sh
```

**Or step by step (works everywhere):**

```bash
python -m lakehouse.pipeline --landing data/landing --lake data/lake \
  --batch-date 2025-01-01 --batch-date 2025-01-02 --batch-date 2025-01-03
python scripts/show_tables.py
```

(In PowerShell, put the whole `pipeline` command on one line instead of using `\`.)

The first run takes a minute while Spark starts. `show_tables.py` then prints row counts, the data-quality
results, one member's history and the gold summary. An example is in
[`docs/sample_run_output.txt`](docs/sample_run_output.txt).

The results are written as Parquet files under `data/lake/bronze`, `data/lake/silver` and `data/lake/gold`.

---

## 7. How it works, step by step

### Bronze — `bronze.py`
1. Reads one day's folder for each source (CSV for members and claims, JSON for encounters).
2. Keeps every value as text, exactly as received.
3. Adds `_source_file`, `_ingest_ts` (load time) and `_batch_date`.
4. Saves the table split ("partitioned") by `_batch_date`. Rerunning a day replaces only that day.

### Silver — `silver.py`
1. **Members → de-identify** (`privacy.py`): names and phone are dropped; `member_id` becomes `member_key`,
   a salted SHA-256 hash; date of birth becomes birth year; ZIP becomes the first 3 digits.
2. **Members → history** (`scd2.py`): compares today's members with yesterday's. If a plan changed, the old row
   gets an end date and `is_current = false`, and a new current row is added.
3. **Claims → types**: text becomes dates and decimal amounts.
4. **Claims → rules** (`validation.py`): each row is checked (not empty, not negative, allowed ≤ billed, valid
   status, real 10-digit NPI, no duplicate, member exists). Failed rule names are collected in `_dq_errors`.
5. Good rows → `silver/claims`. Bad rows → `silver/quarantine_claims` with their reasons.
   Counts per rule → `silver/dq_metrics`.
6. **Encounters**: the nested JSON (a list of diagnoses inside each visit) is flattened into
   `silver/encounters` and `silver/encounter_diagnoses`.
7. A guard stops the job if a personal column (name, phone, raw ID) ever reaches silver or gold.

### Gold — `gold.py`
1. `fact_claim`: each claim joined to the member's plan **on the date of service** (using the SCD2 history).
2. `agg_claims_monthly_by_plan`: claims, members, billed/allowed/paid and denial rate by month and plan.
3. `agg_provider`: claim lines, paid amount and denial rate per provider.

---

## 8. Look at the results yourself

```bash
python
```

```python
from lakehouse.spark import get_spark
spark = get_spark()
spark.read.parquet("data/lake/silver/quarantine_claims").select("claim_id", "_dq_errors").show(truncate=False)
spark.read.parquet("data/lake/gold/agg_claims_monthly_by_plan").show()
spark.read.parquet("data/lake/silver/dim_member_scd2").filter("is_current = false").show(5)
```

Type `exit()` to leave Python.

---

## 9. Check everything works

```bash
pytest -q
```

You should see `12 passed`. The tests cover the history logic, every validation rule, the privacy functions,
a full two-day run, and that rerunning the latest day changes nothing. The same tests run on GitHub after
every change (the green **CI** badge on the README).

---

## 10. How it would run in Azure

| Piece | Local | Azure |
|---|---|---|
| Storage | `data/landing`, `data/lake` folders | ADLS Gen2 containers `landing` and `lakehouse` ([layout](docs/adls_layout.md)) |
| Compute | PySpark on your laptop | Azure Databricks (or Synapse / Fabric Spark) |
| File format | Parquet | Delta Lake (`--format delta`) |
| Scheduling | You run the command | Azure Data Factory pipeline `adf/pipeline/pl_claims_medallion.json`, triggered daily |
| Secrets | Default demo salt | `LAKEHOUSE_HASH_SALT` from Azure Key Vault |

The ADF pipeline: copy the day's files into `landing` → check claims arrived (fail if not) → run the same
code three times with `--layers bronze`, `--layers silver`, `--layers gold` → alert if silver fails.
To deploy it you would replace the `<placeholders>` in `adf/` with your own resource names and import the
JSON into a Data Factory. The [`snowflake/`](snowflake/) scripts show how gold tables are loaded into Snowflake.

---

## 11. Common problems

| Problem | Fix |
|---|---|
| `JAVA_GATEWAY_EXITED` or `JAVA_HOME is not set` | Install Java 17 and reopen the terminal; set `JAVA_HOME` to its folder if needed |
| `ModuleNotFoundError: lakehouse` | Set `PYTHONPATH=src` (step 5) and run commands from the project's top folder |
| `Path does not exist: data/landing/...` | Run the generator (step 5) first, with the same dates |
| Windows `winutils` / `HADOOP_HOME` errors | Use WSL (see step 2) |
| Very slow first run | Normal — Spark is starting up |

---

## 12. Ideas to extend it

- Generate more days (`--days 7`) and process them.
- Add a new rule in `silver.py` (for example, `cpt_code` must be 5 digits) and a test for it.
- Add a gold table for cost by diagnosis using `encounter_diagnoses`.
