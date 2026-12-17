# Validation & HIPAA-minded safeguards

This project uses **synthetic data only**. The controls below show how the same pipeline
would be built for real PHI; they are engineering controls, not a compliance certification.

## Data validation (silver)
| Rule type | Example | Implementation |
|---|---|---|
| Completeness | `claim_id`, `member_key`, `service_date` not null | `Rule.not_null` |
| Validity | amounts ≥ 0, `allowed ≤ billed`, NPI is 10 digits, status in allowed set, service date ≤ batch date | `Rule.non_negative`, `Rule.le`, `Rule.matches`, `Rule.allowed_values` |
| Uniqueness | one row per `claim_id + claim_line` (first ingested wins) | `flag_duplicates` (window `row_number`) |
| Referential integrity | every claim's member exists in the member dimension | `flag_orphans` (left join) |

Failing rows are **not dropped silently**: they land in `silver/quarantine_claims` with every
reason in `_dq_errors`, and `silver/dq_metrics` records failed/total rows per rule per batch
so trends can be alerted on.

## Privacy controls
| Control | Where |
|---|---|
| Minimum necessary: names and phone numbers are dropped before silver | `privacy.deidentify_members` |
| Pseudonymization: `member_id` → salted SHA-256 `member_key` (joinable, not reversible without the salt) | `privacy.pseudonymize` |
| Generalization: DOB → birth year, ZIP → 3-digit ZIP | `privacy.deidentify_members` |
| Guardrail: job fails if a direct identifier column reaches silver/gold | `privacy.assert_no_direct_identifiers` |
| Secrets: salt comes from `LAKEHOUSE_HASH_SALT` (Key Vault-backed secret scope in Azure); nothing secret is committed | `config.LakeConfig.hash_salt`, `adf/linkedService/ls_databricks.json` |
| Identity: managed identities for ADF, Databricks and storage; no account keys or SAS tokens | `adf/linkedService/*.json` |
| Least privilege, private endpoints, encryption, retention | [adls_layout.md](adls_layout.md) |
| Downstream masking for BI roles | `snowflake/01_gold_load.sql` (masking policy, secure view) |

Note: full HIPAA Safe Harbor de-identification also has rules on small ZIP3 populations,
dates other than year, and ages over 89; a real deployment would add those and get a formal
determination.
