# SCD Type 2 — member dimension

Tracked attributes: `plan_name`, `zip3`, `gender`, `birth_year` (hashed into `row_hash`).

| Case | Result |
|---|---|
| New member | insert version, `effective_from = batch_date`, `effective_to = 9999-12-31`, `is_current = true` |
| Tracked attribute changed | close current version (`effective_to = batch_date - 1`, `is_current = false`) and insert new current version |
| No change | keep as is |
| Re-run of the latest batch | no-op (hashes match) — covered by `tests/test_scd2.py` |

Batches must be applied in date order (ADF's tumbling window with `maxConcurrency: 1` enforces this).

`src/lakehouse/scd2.py` computes the new dimension with DataFrame joins, which works for both
Parquet and Delta. On Delta the same change can be written in place with `MERGE`:

```sql
MERGE INTO silver.dim_member_scd2 AS t
USING (
  -- changed rows appear twice: once to close the old version, once (merge_key NULL) to insert the new one
  SELECT s.member_key AS merge_key, s.* FROM snapshot s
  UNION ALL
  SELECT NULL AS merge_key, s.* FROM snapshot s
  JOIN silver.dim_member_scd2 d
    ON d.member_key = s.member_key AND d.is_current AND d.row_hash <> s.row_hash
) AS s
ON t.member_key = s.merge_key AND t.is_current
WHEN MATCHED AND t.row_hash <> s.row_hash THEN
  UPDATE SET t.is_current = false, t.effective_to = date_sub(s.batch_date, 1)
WHEN NOT MATCHED THEN
  INSERT (member_key, gender, birth_year, zip3, plan_name, row_hash, effective_from, effective_to, is_current)
  VALUES (s.member_key, s.gender, s.birth_year, s.zip3, s.plan_name, s.row_hash, s.batch_date, DATE'9999-12-31', true);
```

The Snowflake version (stream + task) is in `snowflake/02_scd2_stream_task.sql`.
