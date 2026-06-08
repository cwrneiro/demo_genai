-- ============================================================================
-- Governance: PII masking on cpf / cnpj in gold.dim_customers
-- ----------------------------------------------------------------------------
-- Target: ${catalog}.gold.dim_customers (cpf, cnpj columns)
-- Goal:   Only members of `pii_readers` see raw cpf/cnpj; everyone else sees a
--         masked value.
-- Owner:  governance. Masking function lives in governance-owned `metrics`.
--
-- ⚠️ HARD CONSTRAINT (learned the hard way, 2026-06-08):
--   gold.dim_customers is an SDP PIPELINE-MANAGED streaming table. Unity Catalog
--   does NOT allow ABAC column-mask POLICIES, nor external `ALTER TABLE … SET MASK`,
--   on tables defined within a pipeline. Attaching an ABAC policy to schema `gold`
--   (matching tagged columns) causes the pipeline update to FAIL with:
--     [ABAC_POLICIES_NOT_SUPPORTED] ABAC policies are not supported on tables
--     defined within a pipeline.
--   → Do NOT use the ABAC-policy approach on pipeline tables. Use Option A or B.
-- ============================================================================

-- Prereq: security group (admin/account console). Members see raw PII.
--   databricks groups create --display-name pii_readers -p <your-profile>

-- Group-aware masking function (self-contained: the function decides WHO, since
-- there is no ABAC policy controlling application). Lives in governance `metrics`.
CREATE OR REPLACE FUNCTION ${catalog}.metrics.mask_pii(val STRING)
RETURNS STRING
COMMENT 'PII mask: pii_readers see raw; everyone else gets ***<last 2 chars>.'
RETURN CASE
         WHEN is_account_group_member('pii_readers') THEN val
         WHEN val IS NULL THEN NULL
         ELSE CONCAT('***', RIGHT(val, 2))
       END;

-- ----------------------------------------------------------------------------
-- OPTION A (RECOMMENDED) — IN-PIPELINE column mask (data-eng applies in SDP).
-- Masking stays literally on gold.dim_customers; the supported way to mask a
-- pipeline-managed streaming table. In data-eng's 03_gold.py dim_customers
-- definition, declare the mask on the columns, e.g. (SQL-style equivalent):
--   cpf  STRING MASK ${catalog}.metrics.mask_pii,
--   cnpj STRING MASK ${catalog}.metrics.mask_pii
-- (For Python SDP, set the column masks in the streaming-table schema / table
-- spec.) Then redeploy + run the pipeline. No ABAC policy involved.
-- ----------------------------------------------------------------------------

-- ----------------------------------------------------------------------------
-- OPTION B — governance-owned SECURE VIEW (no pipeline change; deviation from
-- "mask on the base table"). Consumers query the view for customer PII.
-- ----------------------------------------------------------------------------
-- CREATE OR REPLACE VIEW ${catalog}.metrics.dim_customers_secure AS
-- SELECT
--   customer_id, customer_type,
--   ${catalog}.metrics.mask_pii(cpf)  AS cpf,
--   ${catalog}.metrics.mask_pii(cnpj) AS cnpj,
--   full_name, segment, home_region, __START_AT, __END_AT
-- FROM ${catalog}.gold.dim_customers;

-- Governed tag (optional, for classification/discovery — does NOT drive masking
-- in Option A/B, and tags alone do NOT break the pipeline):
--   ALTER TABLE ${catalog}.gold.dim_customers ALTER COLUMN cpf  SET TAGS ('remessa_pii'='cpf');
--   ALTER TABLE ${catalog}.gold.dim_customers ALTER COLUMN cnpj SET TAGS ('remessa_pii'='cnpj');

-- Verify (run as non-pii_readers → masked; as pii_readers → raw):
--   SELECT customer_id, cpf, cnpj FROM <table-or-secure-view> WHERE __END_AT IS NULL LIMIT 10;

-- ============================================================================
-- CLEANUP of the abandoned ABAC approach (must be run by an authorized session):
--   DROP POLICY IF EXISTS mask_pii_cpf  ON SCHEMA ${catalog}.gold;
--   DROP POLICY IF EXISTS mask_pii_cnpj ON SCHEMA ${catalog}.gold;
-- (Required — these policies break the SDP pipeline. Governed tag `remessa_pii`
--  and the column tags are harmless and may stay.)
-- ============================================================================
