-- =====================================================================
-- Snowflake: load the gold layer from ADLS Gen2 and keep a member
-- dimension as SCD Type 2 with a stream + task.
-- Reference implementation of the concepts; placeholders in <angle brackets>.
-- =====================================================================
USE ROLE ANALYTICS_ENGINEER;
USE WAREHOUSE TRANSFORM_XS;
CREATE DATABASE IF NOT EXISTS HEALTHCARE_DEMO;
CREATE SCHEMA IF NOT EXISTS HEALTHCARE_DEMO.GOLD;
USE SCHEMA HEALTHCARE_DEMO.GOLD;

-- 1. Storage integration: Snowflake authenticates to Azure via a service principal
--    that an Azure admin consents to; no keys or SAS tokens live in SQL.
CREATE STORAGE INTEGRATION IF NOT EXISTS AZ_LAKEHOUSE_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'AZURE'
  ENABLED = TRUE
  AZURE_TENANT_ID = '<tenant-id>'
  STORAGE_ALLOWED_LOCATIONS = ('azure://<storage-account>.blob.core.windows.net/lakehouse/gold/');

CREATE FILE FORMAT IF NOT EXISTS FF_PARQUET TYPE = PARQUET;

CREATE STAGE IF NOT EXISTS STG_GOLD
  URL = 'azure://<storage-account>.blob.core.windows.net/lakehouse/gold/'
  STORAGE_INTEGRATION = AZ_LAKEHOUSE_INT
  FILE_FORMAT = FF_PARQUET;

-- 2. Target table (clustered by month for pruning)
CREATE TABLE IF NOT EXISTS FACT_CLAIM (
    CLAIM_ID         VARCHAR,
    CLAIM_LINE       INTEGER,
    MEMBER_KEY       VARCHAR(64),      -- salted SHA-256, never the source member ID
    PROVIDER_NPI     VARCHAR(10),
    SERVICE_DATE     DATE,
    SERVICE_MONTH    DATE,
    CPT_CODE         VARCHAR(5),
    ICD10_CODE       VARCHAR(8),
    PLACE_OF_SERVICE VARCHAR(2),
    BILLED_AMOUNT    NUMBER(12,2),
    ALLOWED_AMOUNT   NUMBER(12,2),
    PAID_AMOUNT      NUMBER(12,2),
    CLAIM_STATUS     VARCHAR(10),
    PLAN_AT_SERVICE  VARCHAR(40),
    LOADED_AT        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (SERVICE_MONTH);

-- 3. Bulk load Parquet written by the PySpark gold job
COPY INTO FACT_CLAIM (CLAIM_ID, CLAIM_LINE, MEMBER_KEY, PROVIDER_NPI, SERVICE_DATE, SERVICE_MONTH,
                      CPT_CODE, ICD10_CODE, PLACE_OF_SERVICE, BILLED_AMOUNT, ALLOWED_AMOUNT,
                      PAID_AMOUNT, CLAIM_STATUS, PLAN_AT_SERVICE)
FROM (
  SELECT $1:claim_id, $1:claim_line, $1:member_key, $1:provider_npi, $1:service_date::DATE,
         $1:service_month::DATE, $1:cpt_code, $1:icd10_code, $1:place_of_service,
         $1:billed_amount, $1:allowed_amount, $1:paid_amount, $1:claim_status, $1:plan_at_service
  FROM @STG_GOLD/fact_claim/
)
PATTERN = '.*[.]parquet'
ON_ERROR = 'ABORT_STATEMENT';

-- 4. Secure view for BI: column-level masking of the pseudonymous key for non-privileged roles
CREATE MASKING POLICY IF NOT EXISTS MASK_MEMBER_KEY AS (val STRING) RETURNS STRING ->
  CASE WHEN CURRENT_ROLE() IN ('ANALYTICS_ENGINEER') THEN val ELSE '***' END;
ALTER TABLE FACT_CLAIM MODIFY COLUMN MEMBER_KEY SET MASKING POLICY MASK_MEMBER_KEY;

CREATE OR REPLACE SECURE VIEW V_CLAIMS_MONTHLY AS
SELECT SERVICE_MONTH, PLAN_AT_SERVICE,
       COUNT(DISTINCT CLAIM_ID)                      AS CLAIMS,
       SUM(PAID_AMOUNT)                              AS PAID_AMOUNT,
       AVG(IFF(CLAIM_STATUS = 'DENIED', 1, 0))       AS DENIAL_RATE
FROM FACT_CLAIM
GROUP BY 1, 2;
