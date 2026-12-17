# ADLS Gen2 layout

One storage account with hierarchical namespace enabled, two containers (file systems),
so landing can have a shorter retention and tighter write access than the lakehouse.

```
abfss://landing@<storage-account>.dfs.core.windows.net/
├── members/yyyy/MM/dd/members_yyyyMMdd.csv          full daily snapshot
├── claims/yyyy/MM/dd/claims_yyyyMMdd.csv            new claim lines
└── encounters/yyyy/MM/dd/encounters_yyyyMMdd.json   EHR-style JSON lines

abfss://lakehouse@<storage-account>.dfs.core.windows.net/
├── bronze/
│   ├── members/_batch_date=2025-01-01/part-*.parquet      (or Delta _delta_log/)
│   ├── claims/_batch_date=.../
│   └── encounters/_batch_date=.../
├── silver/
│   ├── claims/_batch_date=.../               valid, typed, de-identified rows
│   ├── quarantine_claims/_batch_date=.../    rejected rows + _dq_errors array
│   ├── dq_metrics/batch_date=.../            failed rows per rule per batch
│   ├── dim_member_scd2/                      full SCD Type 2 history
│   ├── encounters/_batch_date=.../
│   └── encounter_diagnoses/_batch_date=.../  exploded from nested JSON
└── gold/
    ├── fact_claim/
    ├── agg_claims_monthly_by_plan/
    └── agg_provider/
```

| Concern | Approach |
|---|---|
| Access | Azure RBAC + POSIX ACLs per container/folder. ADF managed identity: *Storage Blob Data Contributor* on `landing`; Databricks identity: contributor on `lakehouse`, reader on `landing`. Analysts: reader on `gold` only. |
| Network | Private endpoints for `dfs` and `blob`; public network access disabled. |
| Encryption | Encryption at rest (Microsoft- or customer-managed keys in Key Vault); TLS 1.2+ in transit. |
| Lifecycle | Lifecycle rule moves `landing` blobs to cool tier after 30 days and deletes after the retention period agreed with compliance. |
| Idempotency | Bronze/silver partitions are keyed by batch date and overwritten dynamically, so re-running a day replaces that day only. |
| Bronze contents | Bronze still holds identifiers exactly as they landed, so it gets the same tight ACLs as `landing`. De-identification happens on the way into silver. |
